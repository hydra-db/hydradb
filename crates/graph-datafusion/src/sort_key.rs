//! `cypher_sort_key`: a binary column whose byte order is Cypher
//! orderability, so DataFusion's own sort, TopK, grouping and DISTINCT
//! follow Cypher rules on any column type.
//!
//! The key is never null: Cypher null has a key that orders after every
//! value, so an ascending sort puts nulls last and a descending sort puts
//! them first, as Cypher requires, whatever null ordering DataFusion is
//! asked for.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use datafusion::arrow::array::{Array, ArrayRef, BinaryArray, BinaryBuilder, Float64Array, StringArray, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use hydradb_graph_types::{encode_order_key, encode_string_order_key, CypherValue, NodeId};

use crate::value_decoding::{decode_array_value, downcast};

/// The Cypher order key of `expression`, as a non-null `Binary` value.
pub fn cypher_sort_key(expression: Expr) -> Expr {
    CypherKey::Order.expression(expression)
}

/// Independent NaN occurrences are separate grouping keys. Reusing one
/// scalar value across input rows keeps its ordinary value key.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum CypherKey {
    Order,
    RowGroup,
    List(Vec<CypherKey>),
}

impl CypherKey {
    pub fn expression(self, value: Expr) -> Expr {
        ScalarUDF::from(self).call(vec![value])
    }

    pub(crate) fn encode(&self, value: &CypherValue, key: &mut Vec<u8>) -> Result<()> {
        encode_order_key(value, key).map_err(|error| DataFusionError::Execution(error.to_string()))?;
        if self.has_independent_nan(value) {
            // All partitions of a shard query execute in this process. The
            // suffix distinguishes rows across batches and partial aggregates.
            static NEXT_OCCURRENCE: AtomicU64 = AtomicU64::new(0);
            key.extend_from_slice(&NEXT_OCCURRENCE.fetch_add(1, Ordering::Relaxed).to_be_bytes());
        }
        Ok(())
    }

    fn has_independent_nan(&self, value: &CypherValue) -> bool {
        match (self, value) {
            (Self::Order, _) => false,
            (Self::List(keys), CypherValue::List(values)) => keys.iter().zip(values).any(|(key, value)| key.has_independent_nan(value)),
            _ => contains_nan(value),
        }
    }
}

fn contains_nan(value: &CypherValue) -> bool {
    match value {
        CypherValue::Float(n) => n.is_nan(),
        CypherValue::List(items) => items.iter().any(contains_nan),
        CypherValue::Map(entries) | CypherValue::Record(entries) => entries.values().any(contains_nan),
        _ => false,
    }
}

impl ScalarUDFImpl for CypherKey {
    fn name(&self) -> &str {
        match self {
            Self::Order => "cypher_sort_key",
            Self::RowGroup | Self::List(_) => "cypher_group_key",
        }
    }

    fn signature(&self) -> &Signature {
        static SORT: OnceLock<Signature> = OnceLock::new();
        static GROUP: OnceLock<Signature> = OnceLock::new();
        match self {
            Self::Order => SORT.get_or_init(|| Signature::any(1, Volatility::Immutable)),
            Self::RowGroup | Self::List(_) => GROUP.get_or_init(|| Signature::any(1, Volatility::Volatile)),
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    /// Every row, null included, has a key, so the output is declared
    /// non-nullable and the optimizer can drop null handling on it.
    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Binary, false)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [argument] = args.args.as_slice() else {
            return Err(DataFusionError::Internal("cypher_sort_key expects one argument".into()));
        };
        match argument {
            ColumnarValue::Array(array) => Ok(ColumnarValue::Array(Arc::new(array_keys(array, self)?))),
            ColumnarValue::Scalar(value) => {
                if *self != Self::Order {
                    return Ok(ColumnarValue::Array(Arc::new(array_keys(
                        &value.to_array_of_size(args.number_rows)?,
                        self,
                    )?)));
                }
                let keys = sort_keys(&value.to_array_of_size(1)?)?;
                ScalarValue::try_from_array(&keys, 0).map(ColumnarValue::Scalar)
            }
        }
    }
}

/// Order keys for every row of `array`. Node identifiers, strings and floats
/// are encoded straight from their native arrays; every other type is
/// decoded to a Cypher value first. Both paths write identical bytes for the
/// same value.
pub fn sort_keys(array: &ArrayRef) -> Result<BinaryArray> {
    array_keys(array, &CypherKey::Order)
}

fn array_keys(array: &ArrayRef, semantics: &CypherKey) -> Result<BinaryArray> {
    let mut keys = BinaryBuilder::with_capacity(array.len(), array.len() * 16);
    let mut key = Vec::new();
    let null_key = encoded_key(semantics, &CypherValue::Null, &mut key)?.to_vec();
    match array.data_type() {
        DataType::UInt64 => {
            let nodes = downcast::<UInt64Array>(array.as_ref())?;
            for row in 0..nodes.len() {
                if nodes.is_null(row) {
                    keys.append_value(&null_key);
                } else {
                    keys.append_value(encoded_key(semantics, &CypherValue::Node(NodeId(nodes.value(row))), &mut key)?);
                }
            }
        }
        DataType::Float64 => {
            let floats = downcast::<Float64Array>(array.as_ref())?;
            for row in 0..floats.len() {
                if floats.is_null(row) {
                    keys.append_value(&null_key);
                } else {
                    keys.append_value(encoded_key(semantics, &CypherValue::Float(floats.value(row)), &mut key)?);
                }
            }
        }
        DataType::Utf8 => {
            let strings = downcast::<StringArray>(array.as_ref())?;
            for row in 0..strings.len() {
                if strings.is_null(row) {
                    keys.append_value(&null_key);
                } else {
                    key.clear();
                    encode_string_order_key(strings.value(row), &mut key);
                    keys.append_value(&key);
                }
            }
        }
        _ => {
            for row in 0..array.len() {
                let value = decode_array_value(array, row)?;
                keys.append_value(encoded_key(semantics, &value, &mut key)?);
            }
        }
    }
    Ok(keys.finish())
}

fn encoded_key<'a>(semantics: &CypherKey, value: &CypherValue, key: &'a mut Vec<u8>) -> Result<&'a [u8]> {
    key.clear();
    semantics.encode(value, key)?;
    Ok(key)
}
