use super::*;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SetExpression {
    Value(RowExpression),
    Coalesce(Vec<Self>),
    Binary {
        operator: Arithmetic,
        left: Box<Self>,
        right: Box<Self>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Arithmetic {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
}

pub(super) fn lower(expression: *const AstNode, parameters: &LoweringContext<'_>) -> Result<SetExpression> {
    unsafe {
        if is_instance(expression, AstKind::UnaryOperator) {
            if let Ok(value) = property_value(expression, parameters) {
                return Ok(SetExpression::Value(RowExpression::Literal(value)));
            }
            let operator = sys::cypher_ast_unary_operator_get_operator(expression);
            if operator != sys::CYPHER_OP_UNARY_PLUS && operator != sys::CYPHER_OP_UNARY_MINUS {
                return unsupported(QueryFailureReason::Mutation, "SET supports unary numeric operators");
            }
            return Ok(SetExpression::Binary {
                operator: if operator == sys::CYPHER_OP_UNARY_PLUS {
                    Arithmetic::Add
                } else {
                    Arithmetic::Subtract
                },
                left: Box::new(SetExpression::Value(RowExpression::Literal(VertexPropertyValue::Integer(0)))),
                right: Box::new(lower(
                    checked_node(sys::cypher_ast_unary_operator_get_argument(expression))?,
                    parameters,
                )?),
            });
        }
        if is_instance(expression, AstKind::ApplyOperator) {
            let function = function_name(checked_node(sys::cypher_ast_apply_operator_get_func_name(expression))?)?;
            if !function.eq_ignore_ascii_case("coalesce") {
                return property_value(expression, parameters).map(|value| SetExpression::Value(RowExpression::Literal(value)));
            }
            let count = sys::cypher_ast_apply_operator_narguments(expression);
            if count == 0 || sys::cypher_ast_apply_operator_get_distinct(expression) {
                return unsupported(QueryFailureReason::Mutation, "SET supports coalesce with at least one argument");
            }
            return (0..count)
                .map(|index| {
                    lower(
                        checked_node(sys::cypher_ast_apply_operator_get_argument(expression, index))?,
                        parameters,
                    )
                })
                .collect::<Result<Vec<_>>>()
                .map(SetExpression::Coalesce);
        }
        if is_instance(expression, AstKind::BinaryOperator) {
            let op = sys::cypher_ast_binary_operator_get_operator(expression);
            let operator = if op == sys::CYPHER_OP_PLUS {
                Arithmetic::Add
            } else if op == sys::CYPHER_OP_MINUS {
                Arithmetic::Subtract
            } else if op == sys::CYPHER_OP_MULT {
                Arithmetic::Multiply
            } else if op == sys::CYPHER_OP_DIV {
                Arithmetic::Divide
            } else if op == sys::CYPHER_OP_MOD {
                Arithmetic::Remainder
            } else {
                return unsupported(QueryFailureReason::Mutation, "SET supports arithmetic operators");
            };
            return Ok(SetExpression::Binary {
                operator,
                left: Box::new(lower(
                    checked_node(sys::cypher_ast_binary_operator_get_argument1(expression))?,
                    parameters,
                )?),
                right: Box::new(lower(
                    checked_node(sys::cypher_ast_binary_operator_get_argument2(expression))?,
                    parameters,
                )?),
            });
        }
    }
    if property_expression_binding(expression)?.is_some() || is_instance(expression, AstKind::Null) {
        return lower_row_expression(expression, parameters).map(SetExpression::Value);
    }
    property_value(expression, parameters).map(|value| SetExpression::Value(RowExpression::Literal(value)))
}

impl SetExpression {
    pub(super) fn validate_scope(&self, scope: &BTreeSet<String>) -> Result<()> {
        match self {
            Self::Value(RowExpression::Property { binding, .. } | RowExpression::NodeId { binding }) if !scope.contains(binding) => {
                unsupported(
                    QueryFailureReason::Mutation,
                    format!("SET expression references out-of-scope binding {binding}"),
                )
            }
            Self::Value(_) => Ok(()),
            Self::Coalesce(arguments) => arguments.iter().try_for_each(|argument| argument.validate_scope(scope)),
            Self::Binary { left, right, .. } => {
                left.validate_scope(scope)?;
                right.validate_scope(scope)
            }
        }
    }
    pub(crate) fn evaluate(
        &self,
        value: &mut impl FnMut(&RowExpression) -> Result<Option<VertexPropertyValue>>,
    ) -> Result<Option<VertexPropertyValue>> {
        match self {
            Self::Value(expression) => value(expression),
            Self::Coalesce(arguments) => {
                for argument in arguments {
                    if let Some(value) = argument.evaluate(value)? {
                        return Ok(Some(value));
                    }
                }
                Ok(None)
            }
            Self::Binary { operator, left, right } => {
                let left = left.evaluate(value)?;
                let right = right.evaluate(value)?;
                let (Some(left), Some(right)) = (left, right) else {
                    return Ok(None);
                };
                arithmetic(*operator, left, right).map(Some)
            }
        }
    }
}

fn arithmetic(operator: Arithmetic, left: VertexPropertyValue, right: VertexPropertyValue) -> Result<VertexPropertyValue> {
    let integer = |value: &VertexPropertyValue| match value {
        VertexPropertyValue::Integer(value) => Some(i128::from(*value)),
        VertexPropertyValue::SignedInteger(value) => Some(i128::from(*value)),
        _ => None,
    };
    if let (Some(left), Some(right)) = (integer(&left), integer(&right)) {
        let result = match operator {
            Arithmetic::Add => left.checked_add(right),
            Arithmetic::Subtract => left.checked_sub(right),
            Arithmetic::Multiply => left.checked_mul(right),
            Arithmetic::Divide => left.checked_div(right),
            Arithmetic::Remainder => left.checked_rem(right),
        };
        return result
            .and_then(|value| i64::try_from(value).ok())
            .map(VertexPropertyValue::from_i64)
            .ok_or_else(|| unsupported_value(QueryFailureReason::Evaluation, "SET integer arithmetic overflow or zero divisor"));
    }
    let number = |value: VertexPropertyValue| match value {
        VertexPropertyValue::Integer(value) => Some(value as f64),
        VertexPropertyValue::SignedInteger(value) => Some(value as f64),
        VertexPropertyValue::Float(value) => Some(value.0),
        _ => None,
    };
    let (Some(left), Some(right)) = (number(left), number(right)) else {
        return unsupported(QueryFailureReason::Evaluation, "SET arithmetic requires numeric operands");
    };
    let result = match operator {
        Arithmetic::Add => left + right,
        Arithmetic::Subtract => left - right,
        Arithmetic::Multiply => left * right,
        Arithmetic::Divide => left / right,
        Arithmetic::Remainder => left % right,
    };
    if !result.is_finite() {
        return unsupported(QueryFailureReason::Evaluation, "SET arithmetic overflow or zero divisor");
    }
    Ok(VertexPropertyValue::Float(QueryFloat(result)))
}
