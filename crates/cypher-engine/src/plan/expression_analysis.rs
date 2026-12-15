use crate::{EngineResult, PhysicalBinaryOperator, PhysicalExpression, PhysicalUnaryOperator, ScalarValue};

/// Whether evaluating `expression` as a condition can only yield a truth value,
/// never an error.
///
/// Comparisons require valid bound float spellings. Stored floats are supplied
/// by the backend from native numeric values. Null tests are total by definition.
/// Arithmetic is not: it divides by zero and
/// overflows. `STARTS WITH` is not: it rejects a non-string. `Not`, `And` and
/// `Or` are total only over operands that are themselves truth-valued.
pub(crate) fn total_condition(expression: &PhysicalExpression) -> bool {
    if validate_bound_floats(expression).is_err() {
        return false;
    }
    total_condition_inner(expression)
}

fn total_condition_inner(expression: &PhysicalExpression) -> bool {
    match expression {
        PhysicalExpression::Value(value) => matches!(value.value, ScalarValue::Boolean(_) | ScalarValue::Null),
        PhysicalExpression::TypeTest { expression, .. } => total_value(expression),
        PhysicalExpression::Binary { left, operator, right } => match operator {
            PhysicalBinaryOperator::Equal
            | PhysicalBinaryOperator::NotEqual
            | PhysicalBinaryOperator::LessThan
            | PhysicalBinaryOperator::LessThanOrEqual
            | PhysicalBinaryOperator::GreaterThan
            | PhysicalBinaryOperator::GreaterThanOrEqual => total_value(left) && total_value(right),
            PhysicalBinaryOperator::And | PhysicalBinaryOperator::Or | PhysicalBinaryOperator::Xor => {
                total_condition_inner(left) && total_condition_inner(right)
            }
            _ => false,
        },
        PhysicalExpression::Unary { operator, expression } => match operator {
            PhysicalUnaryOperator::IsNull | PhysicalUnaryOperator::IsNotNull => total_value(expression),
            PhysicalUnaryOperator::Not => total_condition_inner(expression),
            PhysicalUnaryOperator::Plus | PhysicalUnaryOperator::Minus => false,
        },
        PhysicalExpression::InList { expression, .. } => total_value(expression),
        _ => false,
    }
}

/// Whether evaluating `expression` as a value can only yield a value, never an
/// error. Only the leaves qualify: every compound value expression is either
/// arithmetic or an aggregate.
///
/// A label or element test (`n:L`, `IS DIRECTED`, `PROPERTY_EXISTS`, ...) is
/// not one: on a name holding a value that is no node or edge it raises
/// `22G03`, so merging it into an earlier filter would raise for rows that
/// filter rejects.
pub(super) fn total_value(expression: &PhysicalExpression) -> bool {
    matches!(
        expression,
        PhysicalExpression::Property { .. }
            | PhysicalExpression::Value(_)
            | PhysicalExpression::Binding(_)
            | PhysicalExpression::Identity(_)
            | PhysicalExpression::PathNodesDistinct { .. }
    )
}

pub(crate) fn validate_bound_floats(expression: &PhysicalExpression) -> EngineResult<()> {
    match expression {
        PhysicalExpression::Value(value) => validate_scalar_floats(&value.value),
        PhysicalExpression::Binary { left, right, .. } => {
            validate_bound_floats(left)?;
            validate_bound_floats(right)
        }
        PhysicalExpression::Unary { expression, .. }
        | PhysicalExpression::TypeTest { expression, .. }
        | PhysicalExpression::Field { expression, .. } => validate_bound_floats(expression),
        PhysicalExpression::Function { arguments, .. }
        | PhysicalExpression::List(arguments)
        | PhysicalExpression::PathConstructor(arguments) => arguments.iter().try_for_each(validate_bound_floats),
        PhysicalExpression::Aggregate { expression, fraction, .. } => expression
            .iter()
            .chain(fraction)
            .try_for_each(|expression| validate_bound_floats(expression)),
        PhysicalExpression::Case {
            operand,
            branches,
            default,
        } => {
            for expression in operand.iter().chain(default) {
                validate_bound_floats(expression)?;
            }
            for (condition, value) in branches {
                validate_bound_floats(condition)?;
                validate_bound_floats(value)?;
            }
            Ok(())
        }
        PhysicalExpression::InList { expression, values } => {
            validate_bound_floats(expression)?;
            values.iter().try_for_each(|value| validate_scalar_floats(&value.value))
        }
        PhysicalExpression::Cast { expression, request, .. } => {
            validate_bound_floats(expression)?;
            request.iter().try_for_each(|request| validate_bound_floats(request))
        }
        PhysicalExpression::Record(fields) => fields.iter().try_for_each(|(_, value)| validate_bound_floats(value)),
        PhysicalExpression::Let { bindings, body } => {
            bindings.iter().try_for_each(|(_, value)| validate_bound_floats(value))?;
            validate_bound_floats(body)
        }
        PhysicalExpression::Binding(_)
        | PhysicalExpression::Identity(_)
        | PhysicalExpression::Property { .. }
        | PhysicalExpression::ElementTest { .. }
        | PhysicalExpression::PathNodesDistinct { .. } => Ok(()),
    }
}

fn validate_scalar_floats(value: &ScalarValue) -> EngineResult<()> {
    match value {
        ScalarValue::Float(spelling) => super::ordering::parse_float(spelling).map(|_| ()),
        ScalarValue::List(values) => values.iter().try_for_each(validate_scalar_floats),
        _ => Ok(()),
    }
}
