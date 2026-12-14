use datafusion::error::DataFusionError;
use hydradb_graph_plan::GraphPlanError;

pub type DfResult<T> = Result<T, DfError>;

#[derive(Debug, thiserror::Error)]
pub enum DfError {
    #[error("unsupported Cypher form: {0}")]
    Unsupported(String),
    #[error("invalid Cypher query: {0}")]
    Invalid(String),
    #[error(transparent)]
    GraphPlan(#[from] GraphPlanError),
    #[error(transparent)]
    DataFusion(#[from] DataFusionError),
    #[error("missing query parameter `${0}`")]
    MissingParameter(String),
}

pub(crate) fn unsupported<T>(message: impl Into<String>) -> DfResult<T> {
    Err(DfError::Unsupported(message.into()))
}

impl DfError {
    pub(crate) fn with_rewrite(self, document: &hydradb_cypher_ast::Document) -> Self {
        use hydradb_cypher_ast::{Clause, PatternElement, Statement};
        let reason = match &self {
            Self::Unsupported(reason) | Self::DataFusion(DataFusionError::NotImplemented(reason)) => reason,
            _ => return self,
        };
        let hint = match document.statements.as_slice() {
            [Statement::Syntax(fragment)] => match fragment.unsupported_construct() {
                Some("shortestPath") => {
                    Some("the GQL spelling is MATCH ANY SHORTEST; shortest-path selection is unavailable on the DataFusion route")
                }
                Some("allShortestPaths") => {
                    Some("the GQL spelling is MATCH ALL SHORTEST; shortest-path selection is unavailable on the DataFusion route")
                }
                _ => None,
            },
            [Statement::Query(query)] => match query.clauses.as_slice() {
                clauses
                    if clauses
                        .iter()
                        .any(|c| matches!(c, Clause::Call(call) if call.query.effect_classification().writes)) =>
                {
                    Some("for an uncorrelated write, move the mutation to the top level, for example CREATE (:Doc {id: $id}) RETURN 1")
                }
                clauses if clauses.iter().any(|c| matches!(c, Clause::Foreach(_))) => {
                    Some("for a standalone update loop use UNWIND <list> AS <item> followed by the update clauses")
                }
                [Clause::Unwind(_), Clause::Match(m), Clause::Delete(d)] if m.predicate.is_some() && d.detach => {
                    Some("for ID equality use UNWIND $rows AS row MATCH (n {id: row.id}) DETACH DELETE n; retain every other predicate")
                }
                [Clause::Match(m), Clause::Delete(d)]
                    if d.detach
                        && m.patterns.len() == 1
                        && matches!(m.patterns[0].elements.as_slice(), [PatternElement::Node(n)] if n.labels.is_empty() && n.label_expression.is_none() && n.properties.is_none()) =>
                {
                    Some("to delete nodes of one label, use MATCH (n:Label) DETACH DELETE n")
                }
                _ => None,
            },
            _ => None,
        };
        match hint {
            Some(hint) => Self::Unsupported(format!("{reason}. {hint}")),
            None => self,
        }
    }
}
