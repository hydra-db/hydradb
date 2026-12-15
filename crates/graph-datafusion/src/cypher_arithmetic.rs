//! Cypher arithmetic over graph values: `+ - * / % ^` and unary minus.
//!
//! Native Arrow arithmetic cannot apply to canonical value columns, and it
//! would not follow Cypher's rules anyway. The rules follow Neo4j:
//!
//! - null on either side gives null;
//! - integer with integer stays an integer and fails once the result leaves
//!   the 64-bit range; integer division truncates toward zero, and integer
//!   division or remainder by zero fails;
//! - any float makes the result a float with IEEE semantics, so a float
//!   division by zero is an infinity or NaN rather than an error;
//! - `^` always returns a float;
//! - `+` concatenates two strings, two lists, or a list and an element;
//! - durations add and subtract component-wise;
//! - every other combination is a type error, except temporal ± duration and
//!   duration scaling, which are reported as not implemented.

use std::sync::{Arc, OnceLock};

use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use hydradb_graph_plan::GraphBinaryOperator;
use hydradb_graph_types::{canonical_value_data_type, value_array, CypherTemporal, CypherValue, DurationValue};

use crate::value_decoding::CypherOperand;

const NANOS_PER_SECOND: i128 = 1_000_000_000;

/// The arithmetic operators of Cypher.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ArithmeticOperator {
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,
    Power,
}

impl ArithmeticOperator {
    pub fn from_binary(operator: GraphBinaryOperator) -> Option<Self> {
        Some(match operator {
            GraphBinaryOperator::Add => Self::Add,
            GraphBinaryOperator::Subtract => Self::Subtract,
            GraphBinaryOperator::Multiply => Self::Multiply,
            GraphBinaryOperator::Divide => Self::Divide,
            GraphBinaryOperator::Modulo => Self::Modulo,
            GraphBinaryOperator::Power => Self::Power,
            _ => return None,
        })
    }

    fn symbol(self) -> &'static str {
        match self {
            Self::Add => "+",
            Self::Subtract => "-",
            Self::Multiply => "*",
            Self::Divide => "/",
            Self::Modulo => "%",
            Self::Power => "^",
        }
    }

    fn udf_name(self) -> &'static str {
        match self {
            Self::Add => "cypher_add",
            Self::Subtract => "cypher_subtract",
            Self::Multiply => "cypher_multiply",
            Self::Divide => "cypher_divide",
            Self::Modulo => "cypher_modulo",
            Self::Power => "cypher_power",
        }
    }
}

/// `left <operator> right` over canonical values.
pub fn cypher_arithmetic_expr(operator: ArithmeticOperator, left: Expr, right: Expr) -> Expr {
    ScalarUDF::from(CypherArithmetic { operator }).call(vec![left, right])
}

/// `-value` over canonical values.
pub fn cypher_negate_expr(value: Expr) -> Expr {
    ScalarUDF::from(CypherNegate).call(vec![value])
}

/// Apply one arithmetic operator to two Cypher values.
pub fn cypher_arithmetic(operator: ArithmeticOperator, left: CypherValue, right: CypherValue) -> Result<CypherValue> {
    use ArithmeticOperator as Op;
    use CypherValue as V;

    // Neo4j checks an integer zero divisor before nulls and before the
    // dividend's type, so `null / 0` and `1.0 / 0` fail while `1.0 / 0.0`
    // is an infinity.
    if operator == Op::Divide && right == V::Integer(0) {
        return Err(DataFusionError::Execution("integer division by zero".into()));
    }
    // Null propagates before any other rule, lists included: `[1] + null`
    // is null.
    if matches!(left, V::Null | V::Missing) || matches!(right, V::Null | V::Missing) {
        return Ok(V::Null);
    }
    Ok(match (operator, left, right) {
        (Op::Add, V::List(mut left), V::List(right)) => {
            left.extend(right);
            V::List(left)
        }
        (Op::Add, V::List(mut left), right) => {
            left.push(right);
            V::List(left)
        }
        (Op::Add, left, V::List(right)) => V::List(std::iter::once(left).chain(right).collect()),
        (Op::Add, V::String(mut left), V::String(right)) => {
            left.push_str(&right);
            V::String(left)
        }
        // A string and a number or boolean concatenate with the other value
        // spelled as Cypher prints it.
        (Op::Add, V::String(mut left), right) if scalar_text(&right).is_some() => {
            left.push_str(&scalar_text(&right).expect("checked above"));
            V::String(left)
        }
        (Op::Add, left, V::String(right)) if scalar_text(&left).is_some() => V::String(scalar_text(&left).expect("checked above") + &right),
        (Op::Add | Op::Subtract, left, right) if duration_parts(&left).is_some() && duration_parts(&right).is_some() => {
            add_durations(&left, &right, operator == Op::Subtract)?
        }
        (_, V::Integer(left), V::Integer(right)) => integer_arithmetic(operator, left, right)?,
        (_, left @ (V::Integer(_) | V::Float(_)), right @ (V::Integer(_) | V::Float(_))) => {
            V::Float(float_arithmetic(operator, as_float(&left), as_float(&right)))
        }
        (_, left, right)
            if is_temporal(&left) || is_temporal(&right) || duration_parts(&left).is_some() || duration_parts(&right).is_some() =>
        {
            return Err(DataFusionError::NotImplemented(format!(
                "`{}` over temporal values and durations is not implemented beyond duration addition and subtraction",
                operator.symbol()
            )))
        }
        (_, left, right) => {
            return Err(DataFusionError::Execution(format!(
                "cannot apply `{}` to {} and {}",
                operator.symbol(),
                type_name(&left),
                type_name(&right)
            )))
        }
    })
}

/// Cypher unary minus.
pub fn cypher_negate(value: CypherValue) -> Result<CypherValue> {
    Ok(match value {
        CypherValue::Null | CypherValue::Missing => CypherValue::Null,
        CypherValue::Integer(value) => CypherValue::Integer(in_long_range(value.checked_neg().ok_or_else(integer_overflow)?)?),
        CypherValue::Float(value) => CypherValue::Float(-value),
        value if duration_parts(&value).is_some() => {
            let (months, days, nanos) = duration_parts(&value).expect("checked above");
            checked_duration(months.checked_neg(), days.checked_neg(), nanos.checked_neg())?
        }
        value => return Err(DataFusionError::Execution(format!("cannot negate {}", type_name(&value)))),
    })
}

fn scalar_text(value: &CypherValue) -> Option<String> {
    match value {
        CypherValue::Integer(value) => Some(value.to_string()),
        CypherValue::Float(value) => Some(hydradb_cypher_numeric::cypher_float_string(*value)),
        CypherValue::Boolean(value) => Some(value.to_string()),
        _ => None,
    }
}

fn integer_arithmetic(operator: ArithmeticOperator, left: i128, right: i128) -> Result<CypherValue> {
    use ArithmeticOperator as Op;
    let result = match operator {
        Op::Add => left.checked_add(right).ok_or_else(integer_overflow)?,
        Op::Subtract => left.checked_sub(right).ok_or_else(integer_overflow)?,
        Op::Multiply => left.checked_mul(right).ok_or_else(integer_overflow)?,
        Op::Divide | Op::Modulo if right == 0 => {
            return Err(DataFusionError::Execution("integer division by zero".into()));
        }
        // Rust's integer `/` truncates and `%` takes the dividend's sign,
        // as Java's do.
        Op::Divide => left.checked_div(right).ok_or_else(integer_overflow)?,
        Op::Modulo => left.checked_rem(right).ok_or_else(integer_overflow)?,
        Op::Power => return Ok(CypherValue::Float((left as f64).powf(right as f64))),
    };
    Ok(CypherValue::Integer(in_long_range(result)?))
}

fn float_arithmetic(operator: ArithmeticOperator, left: f64, right: f64) -> f64 {
    match operator {
        ArithmeticOperator::Add => left + right,
        ArithmeticOperator::Subtract => left - right,
        ArithmeticOperator::Multiply => left * right,
        ArithmeticOperator::Divide => left / right,
        ArithmeticOperator::Modulo => left % right,
        ArithmeticOperator::Power => left.powf(right),
    }
}

fn in_long_range(value: i128) -> Result<i128> {
    if i64::try_from(value).is_ok() {
        Ok(value)
    } else {
        Err(integer_overflow())
    }
}

fn integer_overflow() -> DataFusionError {
    DataFusionError::Execution("integer overflow".into())
}

fn duration_overflow() -> DataFusionError {
    DataFusionError::Execution("duration overflow".into())
}

fn as_float(value: &CypherValue) -> f64 {
    match value {
        CypherValue::Integer(value) => *value as f64,
        CypherValue::Float(value) => *value,
        _ => unreachable!("only numbers reach float arithmetic"),
    }
}

/// The components of a duration value in either representation.
pub(crate) fn duration_parts(value: &CypherValue) -> Option<(i64, i64, i128)> {
    match value {
        CypherValue::Duration(duration) => Some((duration.months, duration.days, duration.nanos)),
        CypherValue::Temporal(CypherTemporal::Duration {
            months,
            days,
            seconds,
            nanoseconds,
            ..
        }) => Some((*months, *days, i128::from(*seconds) * NANOS_PER_SECOND + i128::from(*nanoseconds))),
        _ => None,
    }
}

/// `left ± right` for durations, component-wise, failing outside the range
/// Neo4j durations hold (64-bit months, days and seconds).
pub(crate) fn add_durations(left: &CypherValue, right: &CypherValue, subtract: bool) -> Result<CypherValue> {
    let (Some((left_months, left_days, left_nanos)), Some((right_months, right_days, right_nanos))) =
        (duration_parts(left), duration_parts(right))
    else {
        return Err(DataFusionError::Internal("duration arithmetic over non-durations".into()));
    };
    let (months, days, nanos) = if subtract {
        (
            left_months.checked_sub(right_months),
            left_days.checked_sub(right_days),
            left_nanos.checked_sub(right_nanos),
        )
    } else {
        (
            left_months.checked_add(right_months),
            left_days.checked_add(right_days),
            left_nanos.checked_add(right_nanos),
        )
    };
    checked_duration(months, days, nanos)
}

fn checked_duration(months: Option<i64>, days: Option<i64>, nanos: Option<i128>) -> Result<CypherValue> {
    match (months, days, nanos) {
        (Some(months), Some(days), Some(nanos)) if i64::try_from(nanos.div_euclid(NANOS_PER_SECOND)).is_ok() => {
            Ok(CypherValue::Duration(DurationValue { months, days, nanos }))
        }
        _ => Err(duration_overflow()),
    }
}

fn is_temporal(value: &CypherValue) -> bool {
    matches!(
        value,
        CypherValue::Date(_)
            | CypherValue::LocalTime(_)
            | CypherValue::Time(_)
            | CypherValue::LocalDateTime(_)
            | CypherValue::DateTime(_)
            | CypherValue::Temporal(_)
    )
}

fn type_name(value: &CypherValue) -> &'static str {
    match value {
        CypherValue::Null | CypherValue::Missing => "null",
        CypherValue::Boolean(_) => "a boolean",
        CypherValue::Integer(_) => "an integer",
        CypherValue::Float(_) => "a float",
        CypherValue::Decimal(_) => "a decimal",
        CypherValue::String(_) => "a string",
        CypherValue::Bytes(_) => "bytes",
        CypherValue::List(_) => "a list",
        CypherValue::Map(_) | CypherValue::Record(_) => "a map",
        CypherValue::Node(_) | CypherValue::NodeEntity(_) => "a node",
        CypherValue::Relationship(_) | CypherValue::RelationshipEntity(_) => "a relationship",
        CypherValue::Path(_) => "a path",
        CypherValue::Point(_) => "a point",
        CypherValue::Extension(_) => "an extension value",
        CypherValue::Date(_)
        | CypherValue::LocalTime(_)
        | CypherValue::Time(_)
        | CypherValue::LocalDateTime(_)
        | CypherValue::DateTime(_)
        | CypherValue::Duration(_)
        | CypherValue::Temporal(_) => "a temporal value",
    }
}

fn canonical_output(values: Vec<CypherValue>, scalar: bool) -> Result<ColumnarValue> {
    let array = Arc::new(value_array(&values).map_err(|error| DataFusionError::Execution(error.to_string()))?);
    if scalar {
        datafusion::common::ScalarValue::try_from_array(array.as_ref(), 0).map(ColumnarValue::Scalar)
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

#[derive(Debug, Eq, Hash, PartialEq)]
struct CypherArithmetic {
    operator: ArithmeticOperator,
}

impl ScalarUDFImpl for CypherArithmetic {
    fn name(&self) -> &str {
        self.operator.udf_name()
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: OnceLock<Signature> = OnceLock::new();
        SIGNATURE.get_or_init(|| Signature::any(2, Volatility::Immutable))
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(canonical_value_data_type())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [left, right] = args.args.as_slice() else {
            return Err(DataFusionError::Internal("Cypher arithmetic takes two operands".into()));
        };
        let left = CypherOperand::try_new(left.clone())?;
        let right = CypherOperand::try_new(right.clone())?;
        let scalar = left.is_scalar() && right.is_scalar();
        let rows = if scalar { 1 } else { args.number_rows };
        let values = (0..rows)
            .map(|row| cypher_arithmetic(self.operator, left.value_at(row)?, right.value_at(row)?))
            .collect::<Result<Vec<_>>>()?;
        canonical_output(values, scalar)
    }
}

#[derive(Debug, Eq, Hash, PartialEq)]
struct CypherNegate;

impl ScalarUDFImpl for CypherNegate {
    fn name(&self) -> &str {
        "cypher_negate"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: OnceLock<Signature> = OnceLock::new();
        SIGNATURE.get_or_init(|| Signature::any(1, Volatility::Immutable))
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(canonical_value_data_type())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [value] = args.args.as_slice() else {
            return Err(DataFusionError::Internal("Cypher negation takes one operand".into()));
        };
        let value = CypherOperand::try_new(value.clone())?;
        let scalar = value.is_scalar();
        let rows = if scalar { 1 } else { args.number_rows };
        let values = (0..rows)
            .map(|row| cypher_negate(value.value_at(row)?))
            .collect::<Result<Vec<_>>>()?;
        canonical_output(values, scalar)
    }
}
