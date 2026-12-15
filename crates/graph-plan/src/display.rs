//! Public column names for projected expressions.

use crate::{GraphBinaryOperator, GraphExpression, ScalarValue, UnaryOperator};

/// The name a result column takes when RETURN gives it no alias: the
/// expression as written, as far as the bound form preserves it, or
/// `column_<index>` when nothing is left to show. `count(*)` binds to a
/// `count` call without arguments and is named as written.
pub fn public_expression_name(expression: &GraphExpression, index: usize) -> String {
    let display = match expression {
        GraphExpression::Binding(binding) => binding.symbol.as_str().to_owned(),
        GraphExpression::Property { entity, property } => format!("{}.{}", entity.symbol.as_str(), property.as_str()),
        GraphExpression::Parameter(name) => format!("${}", name.as_str()),
        GraphExpression::Literal(value) => match value {
            ScalarValue::Null => "null".to_string(),
            ScalarValue::Boolean(value) => value.to_string(),
            ScalarValue::Integer(value) => value.to_string(),
            ScalarValue::Float(value) => value.to_string(),
            ScalarValue::String(value) => format!("'{}'", value),
        },
        GraphExpression::Binary { left, operator, right } => {
            let operator = match operator {
                GraphBinaryOperator::Equal => "=",
                GraphBinaryOperator::NotEqual => "<>",
                GraphBinaryOperator::LessThan => "<",
                GraphBinaryOperator::LessThanOrEqual => "<=",
                GraphBinaryOperator::GreaterThan => ">",
                GraphBinaryOperator::GreaterThanOrEqual => ">=",
                GraphBinaryOperator::And => "AND",
                GraphBinaryOperator::Or => "OR",
                GraphBinaryOperator::Add => "+",
                GraphBinaryOperator::Subtract => "-",
                GraphBinaryOperator::Multiply => "*",
                GraphBinaryOperator::Divide => "/",
                GraphBinaryOperator::Modulo => "%",
                GraphBinaryOperator::Power => "^",
                GraphBinaryOperator::In => "IN",
                GraphBinaryOperator::StartsWith => "STARTS WITH",
                GraphBinaryOperator::EndsWith => "ENDS WITH",
                GraphBinaryOperator::Contains => "CONTAINS",
            };
            format!(
                "{} {operator} {}",
                public_expression_name(left, index),
                public_expression_name(right, index)
            )
        }
        GraphExpression::Unary { operator, expression } => {
            let expression = public_expression_name(expression, index);
            match operator {
                UnaryOperator::Not => format!("NOT {expression}"),
                UnaryOperator::Negate => format!("-{expression}"),
                UnaryOperator::IsNull => format!("{expression} IS NULL"),
                UnaryOperator::IsNotNull => format!("{expression} IS NOT NULL"),
            }
        }
        GraphExpression::Function { name, arguments, distinct } if arguments.is_empty() && name.as_str().eq_ignore_ascii_case("count") => {
            let distinct = if *distinct { "DISTINCT " } else { "" };
            format!("{}({distinct}*)", name.as_str())
        }
        GraphExpression::Function { name, arguments, distinct } => {
            let arguments = arguments
                .iter()
                .map(|argument| public_expression_name(argument, index))
                .collect::<Vec<_>>()
                .join(", ");
            let distinct = if *distinct { "DISTINCT " } else { "" };
            format!("{}({distinct}{arguments})", name.as_str())
        }
        GraphExpression::List(items) => format!(
            "[{}]",
            items
                .iter()
                .map(|item| public_expression_name(item, index))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        GraphExpression::Map(items) => format!(
            "{{{}}}",
            items
                .iter()
                .map(|(key, value)| format!("{}: {}", key.as_str(), public_expression_name(value, index)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        GraphExpression::Case { branches, fallback } => {
            let mut clauses = String::from("CASE");
            for (condition, result) in branches {
                clauses.push_str(&format!(
                    " WHEN {} THEN {}",
                    public_expression_name(condition, index),
                    public_expression_name(result, index)
                ));
            }
            if let Some(fallback) = fallback {
                clauses.push_str(&format!(" ELSE {}", public_expression_name(fallback, index)));
            }
            clauses.push_str(" END");
            clauses
        }
    };
    if display.is_empty() {
        format!("column_{index}")
    } else {
        display
    }
}
