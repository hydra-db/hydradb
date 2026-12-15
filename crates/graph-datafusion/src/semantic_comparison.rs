//! DataFusion expressions for comparisons in the canonical graph value domain.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::sync::{Arc, OnceLock};

use datafusion::arrow::array::{ArrayRef, BooleanBuilder};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use hydradb_graph_plan::GraphBinaryOperator;
use hydradb_graph_types::{semantic_cmp, semantic_eq_three_valued, semantic_list_membership, CypherValue};

use crate::value_decoding::decode_array_value;

/// Build a comparison expression that uses canonical graph semantics.
///
/// Returns `None` for operators outside equality and ordering comparisons.
pub fn semantic_comparison(operator: GraphBinaryOperator, left: Expr, right: Expr) -> Option<Expr> {
    is_semantic_comparison_operator(operator).then(|| ScalarUDF::from(SemanticComparison { operator }).call(vec![left, right]))
}

pub fn is_semantic_comparison_operator(operator: GraphBinaryOperator) -> bool {
    matches!(
        operator,
        GraphBinaryOperator::Equal
            | GraphBinaryOperator::NotEqual
            | GraphBinaryOperator::LessThan
            | GraphBinaryOperator::LessThanOrEqual
            | GraphBinaryOperator::GreaterThan
            | GraphBinaryOperator::GreaterThanOrEqual
    )
}

pub fn semantic_membership(left: Expr, right: Expr) -> Expr {
    ScalarUDF::from(SemanticMembership).call(vec![left, right])
}

#[derive(Debug, Eq, Hash, PartialEq)]
struct SemanticMembership;

impl ScalarUDFImpl for SemanticMembership {
    fn name(&self) -> &str {
        "cypher_semantic_membership"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: OnceLock<Signature> = OnceLock::new();
        SIGNATURE.get_or_init(|| Signature::any(2, Volatility::Immutable))
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [left, right] = args.args.as_slice() else {
            return Err(DataFusionError::Internal("semantic membership expects two arguments".to_owned()));
        };
        let left = ComparisonOperand::try_new(left.clone())?;
        let right = ComparisonOperand::try_new(right.clone())?;

        if left.is_scalar() && right.is_scalar() {
            return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(membership_optional_values(
                left.value_at(0)?,
                right.value_at(0)?,
            )?)));
        }

        let mut output = BooleanBuilder::with_capacity(args.number_rows);
        for row in 0..args.number_rows {
            match membership_optional_values(left.value_at(row)?, right.value_at(row)?)? {
                Some(value) => output.append_value(value),
                None => output.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(output.finish())))
    }
}

fn membership_optional_values(left: Option<Cow<'_, CypherValue>>, right: Option<Cow<'_, CypherValue>>) -> Result<Option<bool>> {
    let Some(right) = right else {
        return Ok(None);
    };
    let CypherValue::List(values) = right.as_ref() else {
        return Err(DataFusionError::Execution("IN requires a list on the right-hand side".into()));
    };
    if values.is_empty() {
        return Ok(Some(false));
    }
    let Some(left) = left else {
        return Ok(None);
    };
    Ok(semantic_list_membership(left.as_ref(), values))
}

#[derive(Debug, Eq, Hash, PartialEq)]
struct SemanticComparison {
    operator: GraphBinaryOperator,
}

impl ScalarUDFImpl for SemanticComparison {
    fn name(&self) -> &str {
        match self.operator {
            GraphBinaryOperator::Equal => "cypher_semantic_equal",
            GraphBinaryOperator::NotEqual => "cypher_semantic_not_equal",
            GraphBinaryOperator::LessThan => "cypher_semantic_less_than",
            GraphBinaryOperator::LessThanOrEqual => "cypher_semantic_less_than_or_equal",
            GraphBinaryOperator::GreaterThan => "cypher_semantic_greater_than",
            GraphBinaryOperator::GreaterThanOrEqual => "cypher_semantic_greater_than_or_equal",
            _ => unreachable!("only comparison operators construct this UDF"),
        }
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: OnceLock<Signature> = OnceLock::new();
        SIGNATURE.get_or_init(|| Signature::any(2, Volatility::Immutable))
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [left, right] = args.args.as_slice() else {
            return Err(DataFusionError::Internal("semantic comparison expects two arguments".to_owned()));
        };
        let left = ComparisonOperand::try_new(left.clone())?;
        let right = ComparisonOperand::try_new(right.clone())?;

        if left.is_scalar() && right.is_scalar() {
            return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(compare_optional_values(
                self.operator,
                left.value_at(0)?,
                right.value_at(0)?,
            ))));
        }

        let mut output = BooleanBuilder::with_capacity(args.number_rows);
        for row in 0..args.number_rows {
            match (left.value_at(row)?, right.value_at(row)?) {
                (Some(left), Some(right)) => match compare_values(self.operator, left.as_ref(), right.as_ref()) {
                    Some(value) => output.append_value(value),
                    None => output.append_null(),
                },
                _ => output.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(output.finish())))
    }
}

pub(crate) enum ComparisonOperand {
    Scalar(Option<CypherValue>),
    Array(ArrayRef),
}

impl ComparisonOperand {
    pub(crate) fn try_new(value: ColumnarValue) -> Result<Self> {
        match value {
            ColumnarValue::Scalar(value) => Ok(Self::Scalar(non_null(decode_array_value(&value.to_array_of_size(1)?, 0)?))),
            ColumnarValue::Array(array) => Ok(Self::Array(array)),
        }
    }

    pub(crate) fn is_scalar(&self) -> bool {
        matches!(self, Self::Scalar(_))
    }

    pub(crate) fn value_at(&self, row: usize) -> Result<Option<Cow<'_, CypherValue>>> {
        match self {
            Self::Scalar(value) => Ok(value.as_ref().map(Cow::Borrowed)),
            Self::Array(array) => Ok(non_null(decode_array_value(array, row)?).map(Cow::Owned)),
        }
    }
}

fn non_null(value: CypherValue) -> Option<CypherValue> {
    match value {
        CypherValue::Null | CypherValue::Missing => None,
        value => Some(value),
    }
}

fn compare_optional_values(
    operator: GraphBinaryOperator,
    left: Option<Cow<'_, CypherValue>>,
    right: Option<Cow<'_, CypherValue>>,
) -> Option<bool> {
    compare_values(operator, left.as_deref()?, right.as_deref()?)
}

fn compare_values(operator: GraphBinaryOperator, left: &CypherValue, right: &CypherValue) -> Option<bool> {
    Some(match operator {
        GraphBinaryOperator::Equal => return semantic_eq_three_valued(left, right),
        GraphBinaryOperator::NotEqual => return semantic_eq_three_valued(left, right).map(|equal| !equal),
        GraphBinaryOperator::LessThan => semantic_cmp(left, right) == Ordering::Less,
        GraphBinaryOperator::LessThanOrEqual => semantic_cmp(left, right) != Ordering::Greater,
        GraphBinaryOperator::GreaterThan => semantic_cmp(left, right) == Ordering::Greater,
        GraphBinaryOperator::GreaterThanOrEqual => semantic_cmp(left, right) != Ordering::Less,
        _ => unreachable!("only comparison operators construct this UDF"),
    })
}
