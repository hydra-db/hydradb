use hydradb_cypher_ast::{
    BinaryOperator as AstBinaryOperator, Clause, DeleteClause, Direction as AstDirection, Document, Expression, ForeachClause, Literal,
    MatchClause, MatchMode, MergeClause, MutationClause, NodePattern, OrderDirection, PathPattern, PatternElement, ProjectionItems,
    PropertiesUpdate, Query, RemoveClause, RemoveItem, ReturnClause, SetClause, SetItem, SetQuantifier, SortItem, Statement,
    UnaryOperator as AstUnaryOperator, ValueKeyword,
};
use hydradb_graph_plan::{
    public_expression_name, AggregateCall, AggregateFunction, BoundSymbol, Direction, EffectClass, EntityKind, GraphBinaryOperator,
    GraphExpression, GraphIr, GraphIrKind, GraphSeekPredicate, MutationOperation, MutationPattern, MutationPolicy, MutationProgram,
    MutationRelationship, MutationStep, MutationUpdate, MutationVertex, Projection, RelationshipUniqueness, Scope, ScopeId, SortKey,
    Symbol, TraversalBounds, UnaryOperator,
};

use crate::error::{unsupported, DfError, DfResult};

/// Bind a typed AST into the backend-neutral graph IR without retaining any
/// request parameters, provider handles, or execution state.
pub fn bind_document(document: &Document, mutation_policy: MutationPolicy) -> DfResult<GraphIr> {
    bind_document_with_id_properties(document, mutation_policy, false)
}

pub(crate) fn bind_document_with_id_properties(
    document: &Document,
    mutation_policy: MutationPolicy,
    id_properties: bool,
) -> DfResult<GraphIr> {
    let [Statement::Query(query)] = document.statements.as_slice() else {
        return unsupported("the DataFusion route accepts one typed query statement");
    };
    if !query.unions.is_empty() {
        return unsupported("UNION lowering is not implemented in this vertical slice");
    }
    Binder::new(mutation_policy, id_properties).bind_query(query)
}

struct Binder {
    scope: Scope,
    current: GraphIr,
    mutation_policy: MutationPolicy,
    id_properties: bool,
    mutation_steps: Vec<MutationStep>,
    mutation_started: bool,
    next_ordinal: u64,
    next_synthetic: u64,
    order_aliases: Vec<(String, GraphExpression)>,
}

/// A bound RETURN clause: its output scope and items, the sort applied to
/// its input, and the result window applied to its output.
struct BoundReturn {
    scope: Scope,
    items: Vec<Projection>,
    order_by: Vec<SortKey>,
    skip: Option<GraphExpression>,
    limit: Option<GraphExpression>,
}

impl BoundReturn {
    /// A statement without RETURN: no output columns, no sort, no window.
    fn empty(scope: Scope) -> Self {
        Self {
            scope,
            items: Vec::new(),
            order_by: Vec::new(),
            skip: None,
            limit: None,
        }
    }
}

/// Grouping keys and aggregate calls collected while binding an aggregating
/// RETURN. Grouping keys are the bound expressions of the non-aggregate
/// items; every other reference to the input must go through one of them.
struct AggregationBinding {
    groups: Vec<(GraphExpression, BoundSymbol)>,
    aggregates: Vec<AggregateCall>,
}

impl AggregationBinding {
    fn is_output(&self, binding: &BoundSymbol) -> bool {
        self.groups.iter().any(|(_, symbol)| symbol == binding) || self.aggregates.iter().any(|call| &call.output == binding)
    }

    fn group_symbol(&self, binding: &BoundSymbol) -> bool {
        self.groups.iter().any(|(_, symbol)| symbol == binding)
    }

    /// Rewrite an expression over the aggregation's output: grouping keys and
    /// aggregate calls become references to their output columns. A
    /// property of a grouped node becomes a property of its output column,
    /// read after grouping.
    fn rewrite(&mut self, expression: &GraphExpression, scope: &mut Scope) -> DfResult<GraphExpression> {
        if let Some((_, symbol)) = self.groups.iter().find(|(group, _)| group == expression) {
            return Ok(GraphExpression::Binding(symbol.clone()));
        }
        Ok(match expression {
            GraphExpression::Binding(binding) if self.is_output(binding) => expression.clone(),
            GraphExpression::Binding(binding) => return Err(not_grouped(binding)),
            GraphExpression::Property { entity, .. } if self.group_symbol(entity) => expression.clone(),
            GraphExpression::Property { entity, property } => {
                let grouped = GraphExpression::Binding(entity.clone());
                match self.groups.iter().find(|(group, _)| *group == grouped) {
                    Some((_, symbol)) => GraphExpression::Property {
                        entity: symbol.clone(),
                        property: property.clone(),
                    },
                    None => return Err(not_grouped(entity)),
                }
            }
            GraphExpression::Parameter(_) | GraphExpression::Literal(_) => expression.clone(),
            GraphExpression::Function { name, arguments, distinct } if aggregate_function(name.as_str()).is_some() => {
                let function = aggregate_function(name.as_str()).expect("checked above");
                let argument = match arguments.as_slice() {
                    [] if function == AggregateFunction::Count => None,
                    [argument] => Some(argument.clone()),
                    _ => return Err(DfError::Invalid(format!("{} takes one argument", name.as_str()))),
                };
                if argument.as_ref().is_some_and(contains_aggregate) {
                    return Err(DfError::Invalid("aggregate functions cannot be nested".into()));
                }
                if let Some(call) = self
                    .aggregates
                    .iter()
                    .find(|call| call.function == function && call.distinct == *distinct && call.argument == argument)
                {
                    return Ok(GraphExpression::Binding(call.output.clone()));
                }
                let output = scope.bind(format!("__cypher_df_aggregate_{}", self.aggregates.len()), EntityKind::Scalar);
                self.aggregates.push(AggregateCall {
                    function,
                    argument,
                    distinct: *distinct,
                    output: output.clone(),
                });
                GraphExpression::Binding(output)
            }
            GraphExpression::Function { name, arguments, distinct } => GraphExpression::Function {
                name: name.clone(),
                arguments: arguments
                    .iter()
                    .map(|argument| self.rewrite(argument, scope))
                    .collect::<DfResult<_>>()?,
                distinct: *distinct,
            },
            GraphExpression::Binary { left, operator, right } => GraphExpression::Binary {
                left: Box::new(self.rewrite(left, scope)?),
                operator: *operator,
                right: Box::new(self.rewrite(right, scope)?),
            },
            GraphExpression::Unary { operator, expression } => GraphExpression::Unary {
                operator: *operator,
                expression: Box::new(self.rewrite(expression, scope)?),
            },
            GraphExpression::List(values) => {
                GraphExpression::List(values.iter().map(|value| self.rewrite(value, scope)).collect::<DfResult<_>>()?)
            }
            GraphExpression::Map(entries) => GraphExpression::Map(
                entries
                    .iter()
                    .map(|(key, value)| Ok((key.clone(), self.rewrite(value, scope)?)))
                    .collect::<DfResult<_>>()?,
            ),
            GraphExpression::Case { branches, fallback } => GraphExpression::Case {
                branches: branches
                    .iter()
                    .map(|(condition, value)| Ok((self.rewrite(condition, scope)?, self.rewrite(value, scope)?)))
                    .collect::<DfResult<_>>()?,
                fallback: fallback
                    .as_ref()
                    .map(|fallback| self.rewrite(fallback, scope).map(Box::new))
                    .transpose()?,
            },
        })
    }
}

fn binding_kind(expression: &GraphExpression) -> EntityKind {
    match expression {
        GraphExpression::Binding(binding) => binding.kind,
        _ => EntityKind::Scalar,
    }
}

fn not_grouped(binding: &BoundSymbol) -> DfError {
    DfError::Invalid(format!(
        "variable `{}` is not available after an aggregation or DISTINCT; return it as a grouping key or aggregate it",
        binding.symbol
    ))
}

/// The aggregate a function name denotes in a RETURN item.
impl Binder {
    fn new(mutation_policy: MutationPolicy, id_properties: bool) -> Self {
        let scope = Scope::new(ScopeId(0));
        let current = GraphIr::new(scope.clone(), GraphIrKind::SingleRow);
        Self {
            scope,
            current,
            mutation_policy,
            id_properties,
            mutation_steps: Vec::new(),
            mutation_started: false,
            next_ordinal: 0,
            next_synthetic: 0,
            order_aliases: Vec::new(),
        }
    }

    fn bind_query(mut self, query: &Query) -> DfResult<GraphIr> {
        let mut returned = None;
        for clause in &query.clauses {
            match clause {
                Clause::Match(matched) if !self.mutation_started => self.bind_match(matched)?,
                Clause::Filter(filter) if !self.mutation_started => {
                    let predicate = self.expression(&filter.predicate)?;
                    self.apply_match_predicates(vec![predicate]);
                }
                Clause::Create(create) => {
                    let pattern = self.mutation_pattern(&create.patterns.iter().collect::<Vec<_>>())?;
                    self.push_mutation(MutationOperation::Create { pattern });
                }
                Clause::Merge(merge) => {
                    let operation = self.merge_operation(merge)?;
                    self.push_mutation(operation);
                }
                Clause::Set(set) => {
                    let operation = self.set_operation(set)?;
                    self.push_mutation(operation);
                }
                Clause::Remove(remove) => {
                    let operation = self.remove_operation(remove)?;
                    self.push_mutation(operation);
                }
                Clause::Delete(delete) => {
                    let operation = self.delete_operation(delete)?;
                    self.push_mutation(operation);
                }
                Clause::Foreach(foreach) => {
                    let operation = self.foreach_operation(foreach)?;
                    self.push_mutation(operation);
                }
                Clause::Call(_) => return unsupported("CALL subquery lowering is not implemented"),
                Clause::OptionalBlock(_) => return unsupported("OPTIONAL block lowering is not implemented"),
                Clause::OrderByAndPage(_) => return unsupported("standalone ORDER BY, SKIP, and LIMIT clauses are not implemented"),
                Clause::Finish => return unsupported("FINISH omitted-result queries are not implemented"),
                Clause::Next => return unsupported("NEXT multi-statement queries are not implemented"),
                Clause::Return(return_clause) => {
                    if returned.is_some() {
                        return unsupported("multiple RETURN clauses");
                    }
                    returned = Some(return_clause);
                }
                Clause::Match(_) | Clause::Filter(_) => {
                    return unsupported("MATCH or FILTER after a write clause is not implemented");
                }
                Clause::With(with) if !self.mutation_started => {
                    let returned = ReturnClause {
                        quantifier: with.quantifier,
                        items: with.items.clone(),
                        group_by: with.group_by.clone(),
                        order_by: with.order_by.clone(),
                        skip: with.skip.clone(),
                        limit: with.limit.clone(),
                    };
                    let projection = self.projections(&returned)?;
                    self.scope = projection.scope.clone();
                    self.current = self.read_projection(projection);
                    if let Some(predicate) = &with.predicate {
                        let predicate = self.expression(predicate)?;
                        self.install_hydration(std::slice::from_ref(&predicate));
                        self.filter(predicate);
                    }
                }
                Clause::With(_) => return unsupported("WITH after a write is not implemented"),
                Clause::Unwind(unwind) if !self.mutation_started => {
                    if unwind.requires_list || unwind.position.is_some() {
                        return unsupported("GQL FOR lowering is not implemented");
                    }
                    let expression = self.expression(&unwind.expression)?;
                    self.install_hydration(std::slice::from_ref(&expression));
                    let binding = self.bind_name(unwind.variable.as_str(), EntityKind::Scalar)?;
                    self.current = self.node(GraphIrKind::Unwind {
                        input: Box::new(self.current.clone()),
                        expression,
                        binding,
                    });
                }
                Clause::Unwind(_) => return unsupported("UNWIND after a write clause is not implemented"),
                Clause::Let(_) => return unsupported("LET lowering is not implemented"),
                Clause::Syntax(fragment) => {
                    return unsupported(format!("untyped clause `{}`", fragment.text()));
                }
            }
        }
        let projection = match returned {
            Some(returned) => self.projections(returned)?,
            None if self.mutation_started => BoundReturn::empty(self.scope.clone()),
            None => return Err(DfError::Unsupported("a read query must end in RETURN".into())),
        };
        if self.mutation_started {
            let program = MutationProgram {
                policy: self.mutation_policy,
                steps: self.mutation_steps,
                returning: projection.items,
            };
            let effect = program.effect_class();
            debug_assert_eq!(effect, EffectClass::GraphWrite);
            Ok(GraphIr::new(
                projection.scope,
                GraphIrKind::MutationProgram {
                    input: Box::new(self.current),
                    program,
                },
            ))
        } else {
            Ok(self.read_projection(projection))
        }
    }

    fn read_projection(&self, projection: BoundReturn) -> GraphIr {
        let BoundReturn {
            scope,
            items,
            order_by,
            skip,
            limit,
        } = projection;
        let mut input = self.current.clone();
        if !order_by.is_empty() {
            input = GraphIr::new(
                self.scope.clone(),
                GraphIrKind::Sort {
                    input: Box::new(input),
                    keys: order_by,
                },
            );
        }
        let projected = GraphIr::new(
            scope.clone(),
            GraphIrKind::Project {
                input: Box::new(input),
                items,
            },
        );
        if skip.is_none() && limit.is_none() {
            return projected;
        }
        GraphIr::new(
            scope,
            GraphIrKind::ResultWindow {
                input: Box::new(projected),
                skip,
                limit,
            },
        )
    }

    fn bind_match(&mut self, matched: &MatchClause) -> DfResult<()> {
        if matched.optional {
            return unsupported("OPTIONAL MATCH lowering is not implemented");
        }
        if matched.keep.is_some() {
            return unsupported("MATCH KEEP path selection is not implemented");
        }
        if matched.yield_items.is_some() {
            return unsupported("MATCH YIELD is not implemented");
        }
        if matched.patterns.len() != 1 {
            if !self.id_properties
                || matched.patterns.is_empty()
                || !matched
                    .patterns
                    .iter()
                    .all(|pattern| matches!(pattern.elements.as_slice(), [PatternElement::Node(_)]))
            {
                return unsupported("one path pattern per MATCH is supported");
            }
            for (index, pattern) in matched.patterns.iter().enumerate() {
                let mut single = matched.clone();
                single.patterns = vec![pattern.clone()];
                if index + 1 < matched.patterns.len() {
                    single.predicate = None;
                }
                self.bind_match(&single)?;
            }
            return Ok(());
        }
        let pattern = &matched.patterns[0];
        validate_path_pattern(pattern, "MATCH")?;
        let elements = &pattern.elements;
        if let [PatternElement::Node(left), PatternElement::Relationship(relationship), PatternElement::Node(right)] = elements.as_slice() {
            if matches!(self.current.kind, GraphIrKind::SingleRow)
                && matched.predicate.is_none()
                && anonymous_node(left)
                && anonymous_node(right)
                && matches!(relationship.direction, AstDirection::Outgoing | AstDirection::Incoming)
                && relationship.length.is_none()
                && relationship.types.len() <= 1
                && relationship.properties.is_none()
                && relationship.predicate.is_none()
            {
                let binding = self.bind_relationship(relationship)?;
                self.current = self.node(GraphIrKind::RelationshipScan {
                    input: None,
                    binding,
                    types: relationship.types.iter().map(|ty| Symbol::from(ty.as_str())).collect(),
                    include_properties: true,
                });
                return Ok(());
            }
        }
        let uniqueness = match matched.mode {
            Some(MatchMode::RepeatableElements) => RelationshipUniqueness::None,
            Some(MatchMode::DifferentRelationships) | None => RelationshipUniqueness::RelationshipPerPath,
        };
        let Some(PatternElement::Node(first_node)) = elements.first() else {
            return unsupported("MATCH pattern must start with a node");
        };
        let (start, property_seek) = self.bind_start_node(first_node)?;

        let mut pending_predicates = Vec::new();
        self.add_node_predicates(first_node, &start, !property_seek, &mut pending_predicates)?;
        let mut last_node = start.clone();
        let mut prior_relationships = Vec::new();
        let (pairs, trailing_elements) = elements[1..].as_chunks::<2>();
        if !trailing_elements.is_empty() {
            return unsupported("MATCH pattern must end with a node");
        }
        for pair in pairs {
            let (PatternElement::Relationship(relationship), PatternElement::Node(target_node)) = (&pair[0], &pair[1]) else {
                return unsupported("MATCH patterns must be linear node-relationship paths");
            };
            let from = last_node.clone();
            let target_name = target_node.variable.as_ref().map_or("", |name| name.as_str());
            let existing_target = if target_name.is_empty() {
                None
            } else {
                self.lookup_optional(target_name)
            };
            if existing_target.as_ref().is_some_and(|binding| binding.kind != EntityKind::Node) {
                return Err(DfError::Invalid(format!("variable `{target_name}` is not a node")));
            }
            let target = match existing_target.clone() {
                Some(target) => target,
                None => self.bind_node(target_node)?,
            };
            if target_node.properties.is_some() {
                return unsupported("property constraints on expanded target nodes are not implemented");
            }
            if relationship.types.len() > 1 {
                return unsupported("multiple relationship types on one pattern are not implemented");
            }
            let types: Vec<_> = relationship.types.iter().map(|ty| Symbol::from(ty.as_str())).collect();
            let variable = self.bind_relationship(relationship)?;
            let direction = direction(relationship.direction)?;
            if let Some(length) = relationship.length {
                if !relationship
                    .properties
                    .as_ref()
                    .is_none_or(|properties| matches!(properties, Expression::Map(_)))
                {
                    return unsupported("variable-length relationship property maps are not implemented");
                }
                let min_hops = length.minimum.unwrap_or(1);
                let max_hops = length.maximum;
                self.current = self.node(GraphIrKind::VariableExpand {
                    input: Box::new(self.current.clone()),
                    from,
                    relationship: Some(variable.clone()),
                    to: target.clone(),
                    path: None,
                    types,
                    direction,
                    bounds: TraversalBounds {
                        minimum_hops: min_hops,
                        maximum_hops: max_hops,
                    },
                    uniqueness,
                    excluded_relationships: if uniqueness == RelationshipUniqueness::RelationshipPerPath {
                        prior_relationships.clone()
                    } else {
                        Vec::new()
                    },
                });
            } else {
                self.current = self.node(GraphIrKind::Expand {
                    input: Box::new(self.current.clone()),
                    from,
                    relationship: variable.clone(),
                    to: target.clone(),
                    types,
                    direction,
                    mode: if existing_target.is_some() {
                        hydradb_graph_plan::ExpansionMode::Into
                    } else {
                        hydradb_graph_plan::ExpansionMode::Expand
                    },
                    uniqueness,
                    excluded_relationships: if uniqueness == RelationshipUniqueness::RelationshipPerPath {
                        prior_relationships.clone()
                    } else {
                        Vec::new()
                    },
                });
            }
            if !target_node.labels.is_empty() {
                self.current = self.node(GraphIrKind::NodeScan {
                    input: Some(Box::new(self.current.clone())),
                    binding: target.clone(),
                    labels: target_node.labels.iter().map(|label| Symbol::from(label.as_str())).collect(),
                });
            }
            prior_relationships.push(variable.clone());
            last_node = target.clone();
            self.add_node_predicates(target_node, &target, true, &mut pending_predicates)?;
            self.add_relationship_predicates(relationship, &variable, &mut pending_predicates)?;
        }
        if elements.len().is_multiple_of(2) {
            return unsupported("MATCH pattern must end with a node");
        }
        if let Some(predicate) = &matched.predicate {
            pending_predicates.push(self.expression(predicate)?);
        }
        self.apply_match_predicates(pending_predicates);
        Ok(())
    }

    fn bind_start_node(&mut self, node: &NodePattern) -> DfResult<(BoundSymbol, bool)> {
        let input = (!matches!(&self.current.kind, GraphIrKind::SingleRow)).then(|| Box::new(self.current.clone()));
        if input.is_some() && !self.id_properties {
            return unsupported("additional or disconnected MATCH patterns are not implemented");
        }
        let binding = self.bind_node(node)?;
        let properties = node_properties(node)?;
        let [(property, expression)] = properties.as_slice() else {
            return self.start_node_scan(node, binding, input);
        };
        let value = self.expression(expression)?;
        let correlated = self.id_properties && input.as_deref().is_some_and(|input| is_input_seek_value(&value, input));
        let label = match node.labels.as_slice() {
            [] if correlated || matches!(expression, Expression::Literal(_)) => None,
            [label]
                if !label.as_str().is_empty()
                    && (self.id_properties || property.as_str() != "id")
                    && (correlated || matches!(expression, Expression::Literal(_) | Expression::Parameter(_))) =>
            {
                Some(Symbol::from(label.as_str()))
            }
            _ => return self.start_node_scan(node, binding, input),
        };
        let predicate = if !self.id_properties && property.as_str() == "id" {
            GraphSeekPredicate::Id(value)
        } else {
            GraphSeekPredicate::PropertyEquals {
                label,
                property: Symbol::from(property.as_str()),
                value,
            }
        };
        self.current = self.node(GraphIrKind::GraphSeek {
            input,
            binding: binding.clone(),
            predicate,
        });
        Ok((binding, true))
    }

    fn start_node_scan(&mut self, node: &NodePattern, binding: BoundSymbol, input: Option<Box<GraphIr>>) -> DfResult<(BoundSymbol, bool)> {
        self.current = self.node(GraphIrKind::NodeScan {
            input,
            binding: binding.clone(),
            labels: node.labels.iter().map(|label| Symbol::from(label.as_str())).collect(),
        });
        Ok((binding, false))
    }

    fn bind_node(&mut self, node: &NodePattern) -> DfResult<BoundSymbol> {
        if node.label_expression.is_some() {
            return unsupported("GQL node label expressions are not represented by this graph IR slice");
        }
        let name = node
            .variable
            .as_ref()
            .map_or_else(|| self.synthetic("node"), |name| name.as_str().to_owned());
        self.bind_name(&name, EntityKind::Node)
    }

    fn bind_mutation_node(&mut self, node: &NodePattern) -> DfResult<BoundSymbol> {
        if node.label_expression.is_some() {
            return unsupported("GQL node label expressions are not represented by this graph IR slice");
        }
        if let Some(name) = &node.variable {
            if let Some(binding) = self.lookup_optional(name.as_str()) {
                if binding.kind != EntityKind::Node {
                    return Err(DfError::Invalid(format!("variable `{name}` is not a node")));
                }
                return Ok(binding);
            }
        }
        self.bind_node(node)
    }

    fn bind_relationship(&mut self, relationship: &hydradb_cypher_ast::RelationshipPattern) -> DfResult<BoundSymbol> {
        if relationship.label_expression.is_some() {
            return unsupported("GQL relationship type expressions are not represented by this graph IR slice");
        }
        let name = relationship
            .variable
            .as_ref()
            .map_or_else(|| self.synthetic("relationship"), |name| name.as_str().to_owned());
        self.bind_name(
            &name,
            if relationship.length.is_some() {
                EntityKind::List
            } else {
                EntityKind::Relationship
            },
        )
    }

    fn bind_mutation_relationship(&mut self, relationship: &hydradb_cypher_ast::RelationshipPattern) -> DfResult<BoundSymbol> {
        if relationship.label_expression.is_some() {
            return unsupported("GQL relationship type expressions are not represented by this graph IR slice");
        }
        if let Some(name) = &relationship.variable {
            if let Some(binding) = self.lookup_optional(name.as_str()) {
                if !matches!(binding.kind, EntityKind::Relationship | EntityKind::List) {
                    return Err(DfError::Invalid(format!("variable `{name}` is not a relationship")));
                }
                return Ok(binding);
            }
        }
        self.bind_relationship(relationship)
    }

    fn bind_name(&mut self, name: &str, kind: EntityKind) -> DfResult<BoundSymbol> {
        if self.scope.bindings.iter().any(|binding| binding.symbol.as_str() == name) {
            return Err(DfError::Invalid(format!("variable `{name}` is bound more than once")));
        }
        Ok(self.scope.bind(name, kind))
    }

    fn add_node_predicates(
        &self,
        node: &NodePattern,
        binding: &BoundSymbol,
        include_properties: bool,
        predicates: &mut Vec<GraphExpression>,
    ) -> DfResult<()> {
        if include_properties {
            if let Some(properties) = node.properties.as_ref() {
                for (name, value) in expression_map(properties)? {
                    predicates.push(GraphExpression::Binary {
                        left: Box::new(GraphExpression::Property {
                            entity: binding.clone(),
                            property: Symbol::from(name.as_str()),
                        }),
                        operator: GraphBinaryOperator::Equal,
                        right: Box::new(self.expression(value)?),
                    });
                }
            }
        }
        if let Some(predicate) = &node.predicate {
            predicates.push(self.expression(predicate)?);
        }
        Ok(())
    }

    fn add_relationship_predicates(
        &self,
        relationship: &hydradb_cypher_ast::RelationshipPattern,
        binding: &BoundSymbol,
        predicates: &mut Vec<GraphExpression>,
    ) -> DfResult<()> {
        if let Some(properties) = relationship.properties.as_ref() {
            if relationship.length.is_some() {
                return unsupported("variable-length relationship property predicates are not implemented");
            }
            for (name, value) in expression_map(properties)? {
                predicates.push(GraphExpression::Binary {
                    left: Box::new(GraphExpression::Property {
                        entity: binding.clone(),
                        property: Symbol::from(name.as_str()),
                    }),
                    operator: GraphBinaryOperator::Equal,
                    right: Box::new(self.expression(value)?),
                });
            }
        }
        if let Some(predicate) = &relationship.predicate {
            predicates.push(self.expression(predicate)?);
        }
        Ok(())
    }

    fn install_hydration(&mut self, predicates: &[GraphExpression]) {
        let mut needed = Vec::<(BoundSymbol, Vec<Symbol>)>::new();
        for predicate in predicates {
            collect_properties(predicate, &mut needed);
        }
        for (entity, properties) in needed {
            self.current = self.node(GraphIrKind::GraphHydrate {
                input: Box::new(self.current.clone()),
                entity,
                properties,
            });
        }
    }

    fn pushdown_seek(&mut self, predicate: &GraphExpression) -> bool {
        let GraphIrKind::NodeScan { input, binding, labels } = &self.current.kind else {
            return false;
        };
        let eligible = |value| match input.as_deref() {
            None => is_seek_value(value),
            Some(input) => self.id_properties && is_input_seek_value(value, input),
        };
        let label = match labels.as_slice() {
            [] => None,
            [label] if !label.as_str().is_empty() => Some(label.clone()),
            _ => return false,
        };
        let (property, value) = match predicate {
            GraphExpression::Binary {
                left,
                operator: GraphBinaryOperator::Equal,
                right,
            } => match (left.as_ref(), right.as_ref()) {
                (GraphExpression::Property { entity, property }, value) if entity == binding && eligible(value) => {
                    (property.clone(), value.clone())
                }
                (value, GraphExpression::Property { entity, property }) if entity == binding && eligible(value) => {
                    (property.clone(), value.clone())
                }
                _ => return false,
            },
            _ => return false,
        };
        if !self.id_properties && label.is_some() && property.as_str() == "id" {
            return false;
        }
        let binding = binding.clone();
        let predicate = if !self.id_properties && property.as_str() == "id" {
            GraphSeekPredicate::Id(value)
        } else {
            GraphSeekPredicate::PropertyEquals { label, property, value }
        };
        self.current = self.node(GraphIrKind::GraphSeek {
            input: input.clone(),
            binding,
            predicate,
        });
        true
    }

    fn apply_match_predicates(&mut self, mut predicates: Vec<GraphExpression>) {
        if predicates.len() == 1 && self.pushdown_seek(&predicates[0]) {
            predicates.clear();
        }
        self.install_hydration(&predicates);
        for predicate in predicates {
            self.filter(predicate);
        }
    }

    fn filter(&mut self, predicate: GraphExpression) {
        self.current = self.node(GraphIrKind::Filter {
            input: Box::new(self.current.clone()),
            predicate,
        });
    }

    fn projections(&mut self, returned: &ReturnClause) -> DfResult<BoundReturn> {
        let ProjectionItems::Items(items) = &returned.items else {
            return unsupported("RETURN * lowering is not implemented");
        };
        if !returned.group_by.is_empty() {
            return unsupported("GQL GROUP BY is not implemented");
        }
        let pages = !returned.order_by.is_empty() || returned.skip.is_some() || returned.limit.is_some();
        if pages && self.mutation_started {
            return unsupported("ORDER BY, SKIP, and LIMIT after a write clause are not implemented");
        }
        let distinct = matches!(returned.quantifier, Some(SetQuantifier::Distinct));
        let bound = items
            .iter()
            .map(|item| self.expression(&item.expression))
            .collect::<DfResult<Vec<_>>>()?;
        if distinct || bound.iter().any(contains_aggregate) {
            if !self.mutation_started {
                return self.aggregated_return(returned, items, bound, distinct);
            }
            if distinct || bound.iter().any(|expression| {
                contains_aggregate(expression)
                    && !matches!(
                        expression, GraphExpression::Function { name, distinct: false, .. } if name.as_str().eq_ignore_ascii_case("count")
                    )
            }) {
                return unsupported("only count() is supported after BYOG writes");
            }
        }
        let (scope, items) = self.return_items(items)?;
        let (order_by, skip, limit) = self.order_and_window(returned, &items)?;
        if !self.mutation_started {
            self.select_relationship_properties(
                items
                    .iter()
                    .map(|projection| &projection.expression)
                    .chain(order_by.iter().map(|key| &key.expression)),
            );
            let mut needed = Vec::new();
            for projection in &items {
                collect_properties(&projection.expression, &mut needed);
            }
            for key in &order_by {
                collect_properties(&key.expression, &mut needed);
            }
            self.install_properties(needed);
        }
        Ok(BoundReturn {
            scope,
            items,
            order_by,
            skip,
            limit,
        })
    }

    /// The column names of a RETURN: each item's alias, or the expression as
    /// written. Names must be unique.
    fn output_names(items: &[hydradb_cypher_ast::Projection], bound: &[GraphExpression]) -> DfResult<Vec<String>> {
        let mut names = Vec::<String>::with_capacity(items.len());
        for (index, (item, expression)) in items.iter().zip(bound).enumerate() {
            let name = item
                .alias
                .as_ref()
                .map_or_else(|| public_expression_name(expression, index), |alias| alias.as_str().to_owned());
            if names.contains(&name) {
                return Err(DfError::Invalid(format!("output name `{name}` is bound more than once")));
            }
            names.push(name);
        }
        Ok(names)
    }

    /// Bind a RETURN that aggregates or is DISTINCT. The input is grouped by
    /// the non-aggregate items, or by every item for DISTINCT. ORDER BY then
    /// sees only the output: the RETURN's names, its grouping keys and
    /// aggregates, and properties of grouped nodes.
    fn aggregated_return(
        &mut self,
        returned: &ReturnClause,
        items: &[hydradb_cypher_ast::Projection],
        bound: Vec<GraphExpression>,
        distinct: bool,
    ) -> DfResult<BoundReturn> {
        let names = Self::output_names(items, &bound)?;
        let mut scope = Scope::nested(ScopeId(self.scope.id.0 + 1), self.scope.id);
        let mut aggregation = AggregationBinding {
            groups: Vec::new(),
            aggregates: Vec::new(),
        };
        for (index, expression) in bound.iter().enumerate() {
            if contains_aggregate(expression) {
                if distinct {
                    return unsupported("RETURN DISTINCT over aggregates is not implemented");
                }
                continue;
            }
            let kind = binding_kind(expression);
            aggregation
                .groups
                .push((expression.clone(), scope.bind(format!("__cypher_df_group_{index}"), kind)));
        }
        let rewritten = bound
            .iter()
            .map(|expression| aggregation.rewrite(expression, &mut scope))
            .collect::<DfResult<Vec<_>>>()?;
        let projections = rewritten
            .iter()
            .zip(&names)
            .map(|(expression, name)| {
                let kind = binding_kind(expression);
                Projection {
                    expression: expression.clone(),
                    alias: Some(scope.bind(name.as_str(), kind)),
                }
            })
            .collect::<Vec<_>>();

        let aggregating = !aggregation.aggregates.is_empty();
        let order_by = self.aggregated_order(returned, &names, &rewritten, &mut aggregation, &mut scope, aggregating)?;
        let skip = returned.skip.as_ref().map(|skip| self.page_expression(skip, "SKIP")).transpose()?;
        let limit = returned
            .limit
            .as_ref()
            .map(|limit| self.page_expression(limit, "LIMIT"))
            .transpose()?;

        // Properties read by grouping keys and aggregate arguments are
        // fetched before grouping; properties of grouped nodes after it.
        let mut before = Vec::new();
        for (expression, _) in &aggregation.groups {
            collect_properties(expression, &mut before);
        }
        for call in &aggregation.aggregates {
            if let Some(argument) = &call.argument {
                collect_properties(argument, &mut before);
            }
        }
        self.select_relationship_properties(bound.iter());
        self.install_properties(before);
        self.current = self.node(GraphIrKind::Aggregation {
            input: Box::new(self.current.clone()),
            group_by: aggregation
                .groups
                .iter()
                .map(|(expression, symbol)| Projection {
                    expression: expression.clone(),
                    alias: Some(symbol.clone()),
                })
                .collect(),
            aggregates: aggregation.aggregates,
        });
        let mut after = Vec::new();
        for projection in &projections {
            collect_properties(&projection.expression, &mut after);
        }
        for key in &order_by {
            collect_properties(&key.expression, &mut after);
        }
        self.install_properties(after);
        Ok(BoundReturn {
            scope,
            items: projections,
            order_by,
            skip,
            limit,
        })
    }

    /// Bind ORDER BY over an aggregation's output: RETURN names stand for
    /// their rewritten expressions, and every key is rewritten over the
    /// output. An aggregate in a key is allowed only when RETURN itself
    /// aggregates; after a plain DISTINCT there is nothing to aggregate over.
    fn aggregated_order(
        &mut self,
        returned: &ReturnClause,
        names: &[String],
        rewritten: &[GraphExpression],
        aggregation: &mut AggregationBinding,
        scope: &mut Scope,
        aggregating: bool,
    ) -> DfResult<Vec<SortKey>> {
        self.order_aliases = names.iter().cloned().zip(rewritten.iter().cloned()).collect();
        let order_by = returned
            .order_by
            .iter()
            .map(|item| {
                let key = self.sort_key(item)?;
                if !aggregating && contains_aggregate(&key.expression) {
                    return Err(DfError::Invalid(
                        "ORDER BY cannot aggregate after a RETURN DISTINCT that does not aggregate".into(),
                    ));
                }
                Ok(SortKey {
                    expression: aggregation.rewrite(&key.expression, scope)?,
                    ..key
                })
            })
            .collect::<DfResult<Vec<_>>>();
        self.order_aliases.clear();
        order_by
    }

    fn select_relationship_properties<'a>(&mut self, mut expressions: impl Iterator<Item = &'a GraphExpression>) {
        if let GraphIrKind::RelationshipScan {
            binding,
            include_properties,
            ..
        } = &mut self.current.kind
        {
            *include_properties = expressions.any(|expression| !relationship_metadata_only(expression, binding));
        }
    }

    fn install_properties(&mut self, needed: Vec<(BoundSymbol, Vec<Symbol>)>) {
        for (entity, properties) in needed {
            self.current = self.node(GraphIrKind::GraphHydrate {
                input: Box::new(self.current.clone()),
                entity,
                properties,
            });
        }
    }

    /// Bind RETURN items. Every expression resolves against the input scope;
    /// output names must neither collide with nor become visible to sibling
    /// expressions.
    fn return_items(&self, items: &[hydradb_cypher_ast::Projection]) -> DfResult<(Scope, Vec<Projection>)> {
        let mut output_scope = Scope::nested(ScopeId(self.scope.id.0 + 1), self.scope.id);
        let projections = items
            .iter()
            .map(|item| {
                let expression = self.expression(&item.expression)?;
                let alias_kind = binding_kind(&expression);
                let alias = item
                    .alias
                    .as_ref()
                    .map(|alias| {
                        if output_scope
                            .bindings
                            .iter()
                            .any(|binding| binding.symbol.as_str() == alias.as_str())
                        {
                            return Err(DfError::Invalid(format!("output name `{alias}` is bound more than once")));
                        }
                        Ok(output_scope.bind(alias.as_str(), alias_kind))
                    })
                    .transpose()?;
                if alias.is_none() {
                    if let GraphExpression::Binding(binding) = &expression {
                        output_scope.bind(binding.symbol.clone(), binding.kind);
                    }
                }
                Ok(Projection { expression, alias })
            })
            .collect::<DfResult<Vec<_>>>()?;
        Ok((output_scope, projections))
    }

    /// Bind ORDER BY against the projection's input, with RETURN aliases
    /// standing for their projected expressions, and SKIP and LIMIT.
    fn order_and_window(
        &mut self,
        returned: &ReturnClause,
        items: &[Projection],
    ) -> DfResult<(Vec<SortKey>, Option<GraphExpression>, Option<GraphExpression>)> {
        self.order_aliases = items
            .iter()
            .filter_map(|projection| {
                let alias = projection.alias.as_ref()?;
                Some((alias.symbol.as_str().to_owned(), projection.expression.clone()))
            })
            .collect();
        let order_by = returned
            .order_by
            .iter()
            .map(|item| {
                let key = self.sort_key(item)?;
                if contains_aggregate(&key.expression) {
                    return Err(DfError::Invalid("ORDER BY can aggregate only when RETURN aggregates".into()));
                }
                Ok(key)
            })
            .collect::<DfResult<Vec<_>>>();
        self.order_aliases.clear();
        let order_by = order_by?;
        let skip = returned.skip.as_ref().map(|skip| self.page_expression(skip, "SKIP")).transpose()?;
        let limit = returned
            .limit
            .as_ref()
            .map(|limit| self.page_expression(limit, "LIMIT"))
            .transpose()?;
        Ok((order_by, skip, limit))
    }

    fn sort_key(&self, item: &SortItem) -> DfResult<SortKey> {
        if item.nulls.is_some() {
            return unsupported("NULLS FIRST and NULLS LAST are not implemented");
        }
        let ascending = !matches!(item.direction, Some(OrderDirection::Descending));
        Ok(SortKey {
            expression: self.expression(&item.expression)?,
            ascending,
            // Cypher orders null after every value, so it comes last in an
            // ascending sort and first in a descending one.
            nulls_first: Some(!ascending),
        })
    }

    /// SKIP and LIMIT take a non-negative integer that does not depend on
    /// the row: an integer literal or a parameter, whose value is checked
    /// when the plan is lowered with the request's parameters.
    fn page_expression(&self, expression: &Expression, clause: &str) -> DfResult<GraphExpression> {
        match expression {
            Expression::Literal(Literal::Integer(value)) if *value >= 0 => self.expression(expression),
            Expression::Parameter(_) => self.expression(expression),
            Expression::Literal(_)
            | Expression::Unary {
                operator: AstUnaryOperator::Minus,
                ..
            } => Err(DfError::Invalid(format!("{clause} requires a non-negative integer"))),
            _ => unsupported(format!("{clause} accepts only an integer literal or a parameter")),
        }
    }

    fn expression(&self, expression: &Expression) -> DfResult<GraphExpression> {
        Ok(match expression {
            Expression::Identifier(identifier) => match self.order_alias(identifier.as_str()) {
                Some(aliased) => aliased.clone(),
                None => GraphExpression::Binding(self.lookup(identifier.as_str())?),
            },
            Expression::Parameter(parameter) => GraphExpression::Parameter(Symbol::from(parameter.as_str())),
            Expression::Literal(literal) => GraphExpression::Literal(match literal {
                Literal::Null => hydradb_graph_plan::ScalarValue::Null,
                Literal::Boolean(value) => hydradb_graph_plan::ScalarValue::Boolean(*value),
                Literal::Integer(value) => hydradb_graph_plan::ScalarValue::Integer(*value),
                Literal::Float(value) => hydradb_graph_plan::ScalarValue::Float(value.clone()),
                Literal::String(value) => hydradb_graph_plan::ScalarValue::String(value.clone()),
                Literal::Decimal(_) => return unsupported("decimal literals are not represented by this graph IR slice"),
                Literal::Bytes(_) => return unsupported("byte string literals are not represented by this graph IR slice"),
            }),
            Expression::Property { target, key } => {
                let Expression::Identifier(identifier) = target.as_ref() else {
                    return unsupported("property access must target a bound variable");
                };
                let entity = match self.order_alias(identifier.as_str()) {
                    Some(GraphExpression::Binding(binding)) => binding.clone(),
                    Some(_) => return unsupported("property access on a computed RETURN alias in ORDER BY is not implemented"),
                    None => self.lookup(identifier.as_str())?,
                };
                GraphExpression::Property {
                    entity,
                    property: Symbol::from(key.as_str()),
                }
            }
            // `list[index]` travels as an internal function, so everything
            // that walks GraphExpression already handles its two arguments.
            Expression::Index { target, index } => GraphExpression::Function {
                name: Symbol::from(hydradb_graph_datafusion::value_construction::LIST_ELEMENT_FUNCTION),
                arguments: vec![self.expression(target)?, self.expression(index)?],
                distinct: false,
            },
            Expression::Unary { operator, expression } => {
                let operator = match operator {
                    AstUnaryOperator::Not => UnaryOperator::Not,
                    AstUnaryOperator::Plus => return self.expression(expression),
                    AstUnaryOperator::Minus => UnaryOperator::Negate,
                    AstUnaryOperator::IsNull => UnaryOperator::IsNull,
                    AstUnaryOperator::IsNotNull => UnaryOperator::IsNotNull,
                    AstUnaryOperator::IsTrue => return unsupported("GQL IS TRUE predicates are not implemented"),
                    AstUnaryOperator::IsNotTrue => return unsupported("GQL IS NOT TRUE predicates are not implemented"),
                    AstUnaryOperator::IsFalse => return unsupported("GQL IS FALSE predicates are not implemented"),
                    AstUnaryOperator::IsNotFalse => return unsupported("GQL IS NOT FALSE predicates are not implemented"),
                    AstUnaryOperator::IsUnknown => return unsupported("GQL IS UNKNOWN predicates are not implemented"),
                    AstUnaryOperator::IsNotUnknown => return unsupported("GQL IS NOT UNKNOWN predicates are not implemented"),
                };
                GraphExpression::Unary {
                    operator,
                    expression: Box::new(self.expression(expression)?),
                }
            }
            Expression::Binary { left, operator, right } => GraphExpression::Binary {
                left: Box::new(self.expression(left)?),
                operator: binary_operator(*operator)?,
                right: Box::new(self.expression(right)?),
            },
            Expression::Function { name, distinct, arguments } => {
                let name = name.iter().map(|part| part.as_str()).collect::<Vec<_>>().join(".");
                // `count(*)` arrives as a `*` syntax fragment; it binds to a
                // count without arguments, which counts rows.
                let arguments = match arguments.as_slice() {
                    [Expression::Syntax(fragment)] if fragment.text() == "*" && name.eq_ignore_ascii_case("count") && !distinct => {
                        Vec::new()
                    }
                    _ if aggregate_function(&name).is_some() && arguments.len() != 1 => {
                        return Err(DfError::Invalid(format!("{name}() takes exactly one argument")));
                    }
                    _ => arguments
                        .iter()
                        .map(|argument| self.expression(argument))
                        .collect::<DfResult<_>>()?,
                };
                GraphExpression::Function {
                    name: Symbol::from(name),
                    arguments,
                    distinct: *distinct,
                }
            }
            Expression::List(values) => GraphExpression::List(values.iter().map(|value| self.expression(value)).collect::<DfResult<_>>()?),
            Expression::Map(entries) => GraphExpression::Map(
                entries
                    .iter()
                    .map(|(key, value)| Ok((Symbol::from(key.as_str()), self.expression(value)?)))
                    .collect::<DfResult<_>>()?,
            ),
            Expression::Case {
                operand,
                branches,
                default,
            } => {
                let branches = branches
                    .iter()
                    .map(|(condition, value)| {
                        let condition = self.expression(condition)?;
                        let condition = if let Some(operand) = operand {
                            GraphExpression::Binary {
                                left: Box::new(self.expression(operand)?),
                                operator: GraphBinaryOperator::Equal,
                                right: Box::new(condition),
                            }
                        } else {
                            condition
                        };
                        Ok((condition, self.expression(value)?))
                    })
                    .collect::<DfResult<_>>()?;
                GraphExpression::Case {
                    branches,
                    fallback: default.as_ref().map(|value| self.expression(value).map(Box::new)).transpose()?,
                }
            }
            Expression::Exists(_) => return unsupported("EXISTS subquery expressions are not implemented"),
            Expression::Value(_) => return unsupported("VALUE subquery expressions are not implemented"),
            Expression::Normalized { .. } => return unsupported("GQL NORMALIZED predicates are not implemented"),
            Expression::SessionUser => return unsupported("SESSION_USER requires a session value not available during binding"),
            Expression::ValueKeyword { keyword, spelling } => {
                let binding = self.lookup_optional(spelling.as_str()).or_else(|| {
                    self.scope
                        .bindings
                        .iter()
                        .rev()
                        .find(|binding| binding.symbol.as_str().eq_ignore_ascii_case(spelling.as_str()))
                        .cloned()
                });
                if let Some(binding) = binding {
                    GraphExpression::Binding(binding)
                } else {
                    match keyword {
                        ValueKeyword::Unknown => GraphExpression::Literal(hydradb_graph_plan::ScalarValue::Null),
                        ValueKeyword::SessionUser => {
                            return unsupported("SESSION_USER requires a session value not available during binding");
                        }
                        ValueKeyword::CurrentTemporal(_) => return unsupported("current temporal value keywords are not implemented"),
                    }
                }
            }
            Expression::Let { .. } => return unsupported("GQL LET expressions are not implemented"),
            Expression::PathConstructor(_) => return unsupported("GQL PATH constructors are not implemented"),
            Expression::TemporalLiteral { .. } => return unsupported("GQL temporal literals are not represented by this graph IR slice"),
            Expression::TypeTest { .. } => return unsupported("GQL type-test predicates are not implemented"),
            Expression::Cast { .. } => return unsupported("GQL CAST expressions are not implemented"),
            Expression::ElementTest { .. } => return unsupported("GQL element-test predicates are not implemented"),
            Expression::Syntax(fragment) => return unsupported(format!("untyped expression `{}`", fragment.text())),
        })
    }

    fn order_alias(&self, name: &str) -> Option<&GraphExpression> {
        self.order_aliases
            .iter()
            .find(|(alias, _)| alias == name)
            .map(|(_, expression)| expression)
    }

    fn lookup(&self, name: &str) -> DfResult<BoundSymbol> {
        self.lookup_optional(name)
            .ok_or_else(|| DfError::Invalid(format!("unknown variable `{name}`")))
    }

    fn lookup_optional(&self, name: &str) -> Option<BoundSymbol> {
        self.scope
            .bindings
            .iter()
            .rev()
            .find(|binding| binding.symbol.as_str() == name)
            .cloned()
    }

    fn node(&self, kind: GraphIrKind) -> GraphIr {
        GraphIr::new(self.scope.clone(), kind)
    }

    fn synthetic(&mut self, kind: &str) -> String {
        let id = self.next_synthetic;
        self.next_synthetic = self.next_synthetic.wrapping_add(1);
        format!("__cypher_df_{kind}_{id}")
    }

    fn push_mutation(&mut self, operation: MutationOperation) {
        self.mutation_started = true;
        self.mutation_steps.push(MutationStep {
            ordinal: self.next_ordinal,
            operation,
        });
        self.next_ordinal = self.next_ordinal.wrapping_add(1);
    }

    fn mutation_pattern(&mut self, patterns: &[&PathPattern]) -> DfResult<MutationPattern> {
        let mut output = MutationPattern::default();
        for path in patterns {
            validate_path_pattern(path, "mutation")?;
            let mut previous: Option<(BoundSymbol, (BoundSymbol, &hydradb_cypher_ast::RelationshipPattern))> = None;
            let mut last_node = None;
            for element in &path.elements {
                match element {
                    PatternElement::Node(node) => {
                        if node.predicate.is_some() {
                            return unsupported("node predicates are not valid in CREATE/MERGE pattern lowering");
                        }
                        let binding = self.bind_mutation_node(node)?;
                        output.vertices.push(MutationVertex {
                            binding: Some(binding.clone()),
                            labels: node.labels.iter().map(|label| Symbol::from(label.as_str())).collect(),
                            properties: node_properties(node)?
                                .iter()
                                .map(|(name, value)| Ok((Symbol::from(name.as_str()), self.expression(value)?)))
                                .collect::<DfResult<_>>()?,
                        });
                        if let Some((from, relationship)) = previous.take() {
                            output.relationships.push(MutationRelationship {
                                binding: Some(relationship.0),
                                from: Some(from),
                                to: Some(binding.clone()),
                                types: relationship.1.types.iter().map(|ty| Symbol::from(ty.as_str())).collect(),
                                direction: direction(relationship.1.direction)?,
                                properties: relationship_properties(relationship.1)?
                                    .iter()
                                    .map(|(name, value)| Ok((Symbol::from(name.as_str()), self.expression(value)?)))
                                    .collect::<DfResult<_>>()?,
                            });
                        }
                        last_node = Some(binding);
                    }
                    PatternElement::Relationship(relationship) => {
                        if relationship.predicate.is_some() {
                            return unsupported("relationship predicates are not valid in mutation pattern lowering");
                        }
                        if previous.is_some() {
                            return unsupported("adjacent relationships without a node are invalid");
                        }
                        if relationship.length.is_some() {
                            return unsupported("variable-length mutation patterns are not implemented");
                        }
                        let binding = self.bind_mutation_relationship(relationship)?;
                        let from = last_node
                            .clone()
                            .ok_or_else(|| DfError::Invalid("mutation relationship must follow a node".into()))?;
                        previous = Some((from, (binding, relationship)));
                    }
                }
            }
            if previous.is_some() {
                return Err(DfError::Invalid("mutation path must end in a node".into()));
            }
        }
        Ok(output)
    }

    fn merge_operation(&mut self, merge: &MergeClause) -> DfResult<MutationOperation> {
        if self.id_properties
            && merge
                .pattern
                .elements
                .iter()
                .any(|element| matches!(element, PatternElement::Relationship(_)))
        {
            if let [PatternElement::Node(from), PatternElement::Relationship(relationship), PatternElement::Node(to)] =
                merge.pattern.elements.as_slice()
            {
                for node in [from, to] {
                    let bound_node = node
                        .variable
                        .as_ref()
                        .and_then(|name| self.lookup_optional(name.as_str()))
                        .is_some_and(|binding| binding.kind == EntityKind::Node);
                    if !bound_node || !node.labels.is_empty() || node.properties.is_some() || node.label_expression.is_some() {
                        return unsupported("relationship MERGE requires two previously bound nodes without new constraints");
                    }
                }
                if relationship
                    .variable
                    .as_ref()
                    .is_some_and(|name| self.lookup_optional(name.as_str()).is_some())
                    || relationship.types.len() != 1
                    || matches!(relationship.direction, AstDirection::Undirected)
                {
                    return unsupported("relationship MERGE requires a new directed relationship with one type");
                }
            } else {
                return unsupported("MERGE supports one node or one relationship between bound nodes");
            }
        }
        let pattern = self.mutation_pattern(&[&merge.pattern])?;
        Ok(MutationOperation::Merge {
            pattern,
            on_match: merge
                .on_match
                .iter()
                .map(|item| self.mutation_update(item))
                .collect::<DfResult<_>>()?,
            on_create: merge
                .on_create
                .iter()
                .map(|item| self.mutation_update(item))
                .collect::<DfResult<_>>()?,
        })
    }

    fn set_operation(&self, set: &SetClause) -> DfResult<MutationOperation> {
        Ok(MutationOperation::Set {
            updates: set.items.iter().map(|item| self.mutation_update(item)).collect::<DfResult<_>>()?,
        })
    }

    fn mutation_update(&self, item: &SetItem) -> DfResult<MutationUpdate> {
        match item {
            SetItem::Property { target, property, value } => {
                let Expression::Identifier(entity) = target else {
                    return unsupported("SET property target must be a binding");
                };
                Ok(MutationUpdate {
                    target: GraphExpression::Property {
                        entity: self.lookup(entity.as_str())?,
                        property: Symbol::from(property.as_str()),
                    },
                    value: self.expression(value)?,
                })
            }
            SetItem::Properties { operator, .. } => match operator {
                PropertiesUpdate::Replace => unsupported("SET n = map needs a replace-properties mutation operator"),
                PropertiesUpdate::Merge => unsupported("SET n += map needs a merge-properties mutation operator"),
            },
            SetItem::Labels { .. } => unsupported("SET label mutations are not represented by this graph IR slice"),
        }
    }

    fn remove_operation(&self, remove: &RemoveClause) -> DfResult<MutationOperation> {
        let targets = remove
            .items
            .iter()
            .map(|item| match item {
                RemoveItem::Property { target, property } => {
                    let Expression::Identifier(entity) = target else {
                        return unsupported("REMOVE property target must be a binding");
                    };
                    Ok(GraphExpression::Property {
                        entity: self.lookup(entity.as_str())?,
                        property: Symbol::from(property.as_str()),
                    })
                }
                RemoveItem::Labels { .. } => unsupported("REMOVE label mutations are not implemented"),
            })
            .collect::<DfResult<_>>()?;
        Ok(MutationOperation::Remove { targets })
    }

    fn delete_operation(&self, delete: &DeleteClause) -> DfResult<MutationOperation> {
        Ok(MutationOperation::Delete {
            targets: delete
                .expressions
                .iter()
                .map(|target| self.expression(target))
                .collect::<DfResult<_>>()?,
            detach: delete.detach,
        })
    }

    fn foreach_operation(&mut self, foreach: &ForeachClause) -> DfResult<MutationOperation> {
        let list = self.expression(&foreach.expression)?;
        if self.lookup_optional(foreach.variable.as_str()).is_some() {
            return Err(DfError::Invalid(format!(
                "FOREACH variable `{}` shadows an existing binding",
                foreach.variable
            )));
        }
        let binding_count = self.scope.bindings.len();
        let variable = self.scope.bind(foreach.variable.as_str(), EntityKind::Scalar);
        let steps = foreach
            .clauses
            .iter()
            .map(|clause| match clause {
                MutationClause::Create(create) => Ok(MutationOperation::Create {
                    pattern: self.mutation_pattern(&create.patterns.iter().collect::<Vec<_>>())?,
                }),
                MutationClause::Merge(merge) => self.merge_operation(merge.as_ref()),
                MutationClause::Set(set) => self.set_operation(set),
                MutationClause::Remove(remove) => self.remove_operation(remove),
                MutationClause::Delete(delete) => self.delete_operation(delete),
                MutationClause::Foreach(inner) => self.foreach_operation(inner),
            })
            .collect::<DfResult<_>>()?;
        self.scope.bindings.truncate(binding_count);
        Ok(MutationOperation::Foreach { variable, list, steps })
    }
}

fn aggregate_function(name: &str) -> Option<AggregateFunction> {
    Some(match name.to_ascii_lowercase().as_str() {
        "count" => AggregateFunction::Count,
        "sum" => AggregateFunction::Sum,
        "avg" => AggregateFunction::Average,
        "min" => AggregateFunction::Minimum,
        "max" => AggregateFunction::Maximum,
        "collect" => AggregateFunction::Collect,
        _ => return None,
    })
}

fn contains_aggregate(expression: &GraphExpression) -> bool {
    expression
        .visit(&mut |expr| {
            if matches!(expr, GraphExpression::Function { name, .. } if aggregate_function(name.as_str()).is_some()) {
                std::ops::ControlFlow::Break(())
            } else {
                std::ops::ControlFlow::Continue(())
            }
        })
        .is_break()
}

fn direction(direction: AstDirection) -> DfResult<Direction> {
    Ok(match direction {
        AstDirection::Outgoing => Direction::Outgoing,
        AstDirection::Incoming => Direction::Incoming,
        AstDirection::Undirected => Direction::Undirected,
        AstDirection::Bidirectional => return unsupported("bidirectional relationship paths are not represented by this graph IR"),
        AstDirection::UndirectedEdge => return unsupported("GQL undirected-edge paths are not represented by this graph IR"),
        AstDirection::LeftOrUndirected => return unsupported("GQL left-or-undirected paths are not represented by this graph IR"),
        AstDirection::UndirectedOrRight => return unsupported("GQL undirected-or-right paths are not represented by this graph IR"),
    })
}

fn anonymous_node(node: &NodePattern) -> bool {
    node.variable.is_none()
        && node.labels.is_empty()
        && node.label_expression.is_none()
        && node.properties.is_none()
        && node.predicate.is_none()
}

fn relationship_metadata_only(expression: &GraphExpression, relationship: &BoundSymbol) -> bool {
    match expression {
        GraphExpression::Function { name, arguments, .. }
            if name.as_str().eq_ignore_ascii_case("type") || name.as_str().eq_ignore_ascii_case("count") =>
        {
            match arguments.as_slice() {
                [] => name.as_str().eq_ignore_ascii_case("count"),
                [GraphExpression::Binding(binding)] => binding == relationship,
                _ => false,
            }
        }
        GraphExpression::Literal(_) | GraphExpression::Parameter(_) => true,
        _ => false,
    }
}

fn validate_path_pattern(path: &PathPattern, context: &str) -> DfResult<()> {
    if path.binding.is_some() || !path.subpaths.is_empty() {
        return unsupported(format!("path and subpath bindings in {context} patterns are not implemented"));
    }
    if path.search.is_some() || path.search_prefix_written {
        return unsupported(format!("GQL path search in {context} patterns is not implemented"));
    }
    if !path.modes.is_empty() {
        return unsupported(format!("GQL path modes in {context} patterns are not implemented"));
    }
    if path.predicate.is_some() {
        return unsupported(format!("parenthesized path predicates in {context} patterns are not implemented"));
    }
    if path.alternatives.is_some() {
        return unsupported(format!(
            "path unions and multiset alternation in {context} patterns are not implemented"
        ));
    }
    Ok(())
}

fn binary_operator(operator: AstBinaryOperator) -> DfResult<GraphBinaryOperator> {
    Ok(match operator {
        AstBinaryOperator::Equal => GraphBinaryOperator::Equal,
        AstBinaryOperator::NotEqual => GraphBinaryOperator::NotEqual,
        AstBinaryOperator::LessThan => GraphBinaryOperator::LessThan,
        AstBinaryOperator::LessThanOrEqual => GraphBinaryOperator::LessThanOrEqual,
        AstBinaryOperator::GreaterThan => GraphBinaryOperator::GreaterThan,
        AstBinaryOperator::GreaterThanOrEqual => GraphBinaryOperator::GreaterThanOrEqual,
        AstBinaryOperator::And => GraphBinaryOperator::And,
        AstBinaryOperator::Or => GraphBinaryOperator::Or,
        AstBinaryOperator::Add => GraphBinaryOperator::Add,
        AstBinaryOperator::Subtract => GraphBinaryOperator::Subtract,
        AstBinaryOperator::Multiply => GraphBinaryOperator::Multiply,
        AstBinaryOperator::Divide => GraphBinaryOperator::Divide,
        AstBinaryOperator::In => GraphBinaryOperator::In,
        AstBinaryOperator::StartsWith => GraphBinaryOperator::StartsWith,
        AstBinaryOperator::EndsWith => return unsupported("ENDS WITH expressions are not implemented"),
        AstBinaryOperator::Contains => return unsupported("CONTAINS expressions are not implemented"),
        AstBinaryOperator::Xor => return unsupported("XOR expressions are not implemented"),
        AstBinaryOperator::Modulo => GraphBinaryOperator::Modulo,
        AstBinaryOperator::Power => GraphBinaryOperator::Power,
        AstBinaryOperator::Concatenate => return unsupported("list concatenation is not implemented"),
    })
}

fn node_properties(node: &NodePattern) -> DfResult<Vec<(hydradb_cypher_ast::Identifier, &Expression)>> {
    node.properties.as_ref().map_or(Ok(Vec::new()), expression_map)
}

fn relationship_properties(
    relationship: &hydradb_cypher_ast::RelationshipPattern,
) -> DfResult<Vec<(hydradb_cypher_ast::Identifier, &Expression)>> {
    relationship.properties.as_ref().map_or(Ok(Vec::new()), expression_map)
}

fn expression_map(expression: &Expression) -> DfResult<Vec<(hydradb_cypher_ast::Identifier, &Expression)>> {
    match expression {
        Expression::Map(entries) => Ok(entries.iter().map(|(key, value)| (key.clone(), value)).collect()),
        _ => unsupported("pattern property constraints must be a map literal"),
    }
}

fn is_seek_value(expression: &GraphExpression) -> bool {
    match expression {
        GraphExpression::Parameter(_) | GraphExpression::Literal(_) => true,
        GraphExpression::Unary {
            operator: UnaryOperator::Negate,
            expression,
        } => is_seek_value(expression),
        _ => false,
    }
}

fn is_input_seek_value(expression: &GraphExpression, input: &GraphIr) -> bool {
    let binding = match expression {
        GraphExpression::Binding(binding) | GraphExpression::Property { entity: binding, .. } => binding,
        _ => return false,
    };
    binding.kind == EntityKind::Scalar && input.scope.bindings.contains(binding)
}

fn collect_properties(expression: &GraphExpression, output: &mut Vec<(BoundSymbol, Vec<Symbol>)>) {
    let _ = expression.visit(&mut |expr| {
        if let GraphExpression::Property { entity, property } = expr {
            if matches!(entity.kind, EntityKind::Node | EntityKind::Relationship) {
                if let Some((_, properties)) = output.iter_mut().find(|(binding, _)| binding == entity) {
                    if !properties.contains(property) {
                        properties.push(property.clone());
                    }
                } else {
                    output.push((entity.clone(), vec![property.clone()]));
                }
            }
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
}
