use std::sync::{Arc, OnceLock};

use datafusion::arrow::array::{Array, Float64Builder};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use hydradb_graph_types::CypherValue;

use crate::value_decoding::decode_array_value;

/// Decode a Cypher number or null as Float64 for scalar numeric functions.
pub fn numeric_value(expression: Expr) -> Expr {
    ScalarUDF::from(NumericValue).call(vec![expression])
}

#[derive(Debug, Eq, Hash, PartialEq)]
struct NumericValue;

impl ScalarUDFImpl for NumericValue {
    fn name(&self) -> &str {
        "cypher_numeric_value"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: OnceLock<Signature> = OnceLock::new();
        SIGNATURE.get_or_init(|| Signature::any(1, Volatility::Immutable))
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [argument] = args.args.as_slice() else {
            return Err(DataFusionError::Internal("cypher_numeric_value expects one argument".into()));
        };
        match argument {
            ColumnarValue::Scalar(value) => {
                let array = value.to_array_of_size(1)?;
                Ok(ColumnarValue::Scalar(ScalarValue::Float64(read_number(&array, 0)?)))
            }
            ColumnarValue::Array(array) => {
                let mut values = Float64Builder::with_capacity(array.len());
                for row in 0..array.len() {
                    values.append_option(read_number(array, row)?);
                }
                Ok(ColumnarValue::Array(Arc::new(values.finish())))
            }
        }
    }
}

fn read_number(array: &datafusion::arrow::array::ArrayRef, row: usize) -> Result<Option<f64>> {
    let value = decode_array_value(array, row)?;
    Ok(match value {
        CypherValue::Null | CypherValue::Missing => None,
        CypherValue::Integer(value) => Some(value as f64),
        CypherValue::Float(value) => Some(value),
        CypherValue::Decimal(value) => Some(
            value
                .parse()
                .map_err(|_| DataFusionError::Execution("invalid decimal in numeric function".into()))?,
        ),
        _ => return Err(DataFusionError::Execution("numeric function requires a number".into())),
    })
}
