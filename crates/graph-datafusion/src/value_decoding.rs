//! Decoding of DataFusion columns into Cypher values.
//!
//! Graph columns reach DataFusion either as the canonical value struct or as
//! a native Arrow type: node identifiers as `UInt64`, strings as `Utf8`,
//! relationship and path structs, and Cypher integer literals as
//! `Decimal128(38, 0)`. Every UDF and the mutation runtime decode through this
//! one module so that a value means the same thing wherever it is read.

use std::sync::OnceLock;

use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Decimal128Array, Float64Array, Int64Array, LargeListArray, LargeStringArray, ListArray,
    StringArray, StringViewArray, StructArray, UInt64Array, UInt8Array,
};
use datafusion::arrow::datatypes::{DataType, Fields};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::ColumnarValue;
use hydradb_graph_provider::GraphProviderError;
use hydradb_graph_types::{
    canonical_value_data_type, value_from_array, CypherValue, NodeId, Path, PathRelationship, RelationshipId, RelationshipIdentity,
    RelationshipRef, TraversalOrientation,
};

use crate::context::provider_error;

/// One UDF argument, decoded row by row. A scalar argument is decoded once
/// and shared by every row.
pub(crate) enum CypherOperand {
    Scalar(CypherValue),
    Array(ArrayRef),
}

impl CypherOperand {
    pub(crate) fn try_new(value: ColumnarValue) -> Result<Self> {
        match value {
            ColumnarValue::Scalar(value) => {
                let array = value.to_array_of_size(1)?;
                Ok(Self::Scalar(decode_array_value(&array, 0)?))
            }
            ColumnarValue::Array(array) => Ok(Self::Array(array)),
        }
    }

    pub(crate) fn is_scalar(&self) -> bool {
        matches!(self, Self::Scalar(_))
    }

    pub(crate) fn value_at(&self, row: usize) -> Result<CypherValue> {
        match self {
            Self::Scalar(value) => Ok(value.clone()),
            Self::Array(array) => decode_array_value(array, row),
        }
    }
}

/// Decode one row of a DataFusion column into a Cypher value. An Arrow null
/// in any column type is Cypher null.
pub fn decode_array_value(array: &ArrayRef, row: usize) -> Result<CypherValue> {
    decode_value(array, row, InputKind::Expression)
}

pub(crate) fn decode_mutation_value(array: &ArrayRef, row: usize) -> Result<CypherValue> {
    decode_value(array, row, InputKind::Mutation)
}

enum InputKind {
    Expression,
    Mutation,
}

fn decode_value(array: &ArrayRef, row: usize, input: InputKind) -> Result<CypherValue> {
    let data_type = array.data_type();
    if array.is_null(row) || (matches!(input, InputKind::Expression) && data_type == &DataType::Null) {
        return Ok(CypherValue::Null);
    }
    let canonical = canonical_type();
    if data_type == canonical {
        return value_from_array(array.as_ref(), row).map_err(|error| DataFusionError::Execution(error.to_string()));
    }
    match data_type {
        DataType::Boolean => Ok(CypherValue::Boolean(downcast::<BooleanArray>(array.as_ref())?.value(row))),
        DataType::Int64 => Ok(CypherValue::Integer(i128::from(downcast::<Int64Array>(array.as_ref())?.value(row)))),
        DataType::UInt64 => Ok(CypherValue::Node(NodeId(downcast::<UInt64Array>(array.as_ref())?.value(row)))),
        DataType::Float64 => Ok(CypherValue::Float(downcast::<Float64Array>(array.as_ref())?.value(row))),
        DataType::Utf8 => Ok(CypherValue::String(downcast::<StringArray>(array.as_ref())?.value(row).to_owned())),
        DataType::List(field) if field.data_type() == canonical => canonical_items(downcast::<ListArray>(array.as_ref())?.value(row)),
        DataType::Struct(fields) if field_named(fields, "record_id").is_some() => decode_relationship(array, row),
        DataType::Struct(fields) if field_named(fields, "nodes").is_some() && field_named(fields, "relationships").is_some() => {
            decode_path(array, row)
        }
        DataType::Struct(_) => Err(provider_error(GraphProviderError::UnsupportedCapability {
            capability: match input {
                InputKind::Mutation => "mutation input struct type",
                InputKind::Expression => "graph value struct type",
            },
        })),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 => {
            let scalar = ScalarValue::try_from_array(array, row)?;
            Ok(CypherValue::Integer(scalar_to_i128(&scalar)?))
        }
        DataType::Float32 => Ok(CypherValue::Float(f64::from(
            downcast::<datafusion::arrow::array::Float32Array>(array.as_ref())?.value(row),
        ))),
        _ if matches!(input, InputKind::Mutation) => Err(provider_error(GraphProviderError::UnsupportedCapability {
            capability: "mutation input Arrow value type",
        })),
        DataType::Utf8View => Ok(CypherValue::String(
            downcast::<StringViewArray>(array.as_ref())?.value(row).to_owned(),
        )),
        DataType::LargeUtf8 => Ok(CypherValue::String(
            downcast::<LargeStringArray>(array.as_ref())?.value(row).to_owned(),
        )),
        DataType::Binary => Ok(CypherValue::Bytes(downcast::<BinaryArray>(array.as_ref())?.value(row).to_vec())),
        // DataFusion types Cypher integer literals as unscaled decimals. The
        // binder admits no decimal literal, so an unscaled decimal is an
        // integer; a scaled one is an exact decimal.
        DataType::Decimal128(_, 0) => Ok(CypherValue::Integer(downcast::<Decimal128Array>(array.as_ref())?.value(row))),
        DataType::Decimal128(_, scale) => Ok(CypherValue::Decimal(scaled_decimal(
            downcast::<Decimal128Array>(array.as_ref())?.value(row),
            *scale,
        ))),
        DataType::LargeList(field) if field.data_type() == canonical => {
            canonical_items(downcast::<LargeListArray>(array.as_ref())?.value(row))
        }
        DataType::Float16
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal256(_, _)
        | DataType::BinaryView
        | DataType::LargeBinary => match ScalarValue::try_from_array(array, row)? {
            ScalarValue::Float16(Some(value)) => Ok(CypherValue::Float(f64::from(f32::from(value)))),
            ScalarValue::Decimal32(Some(value), _, scale) => Ok(CypherValue::Decimal(scaled_decimal(value, scale))),
            ScalarValue::Decimal64(Some(value), _, scale) => Ok(CypherValue::Decimal(scaled_decimal(value, scale))),
            ScalarValue::Decimal256(Some(value), _, scale) => Ok(CypherValue::Decimal(scaled_decimal(value, scale))),
            ScalarValue::BinaryView(Some(value)) | ScalarValue::LargeBinary(Some(value)) => Ok(CypherValue::Bytes(value)),
            value => Err(DataFusionError::Internal(format!(
                "unexpected Arrow scalar type {}",
                value.data_type()
            ))),
        },
        _ => Err(provider_error(GraphProviderError::UnsupportedCapability {
            capability: "graph value Arrow type",
        })),
    }
}

fn scaled_decimal(value: impl ToString, scale: i8) -> String {
    let value = value.to_string();
    let (sign, digits) = value.strip_prefix('-').map_or(("", value.as_str()), |digits| ("-", digits));
    if scale <= 0 {
        return format!("{sign}{digits}{}", "0".repeat(scale.unsigned_abs().into()));
    }

    let scale = usize::from(scale.unsigned_abs());
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let decimal_point = padded.len() - scale;
    format!("{sign}{}.{}", &padded[..decimal_point], &padded[decimal_point..])
}

/// The canonical value type, built once: it is a deep struct, and comparing
/// against it happens for every decoded row.
fn canonical_type() -> &'static DataType {
    static CANONICAL: OnceLock<DataType> = OnceLock::new();
    CANONICAL.get_or_init(canonical_value_data_type)
}

fn canonical_items(values: ArrayRef) -> Result<CypherValue> {
    (0..values.len())
        .map(|index| value_from_array(values.as_ref(), index).map_err(|error| DataFusionError::Execution(error.to_string())))
        .collect::<Result<Vec<_>>>()
        .map(CypherValue::List)
}

pub(crate) fn downcast<T: Array + 'static>(array: &dyn Array) -> Result<&T> {
    array.as_any().downcast_ref::<T>().ok_or_else(|| {
        DataFusionError::Internal(format!(
            "column typed {} is not a {}",
            array.data_type(),
            std::any::type_name::<T>()
        ))
    })
}

fn scalar_to_i128(value: &ScalarValue) -> Result<i128> {
    use ScalarValue as S;
    match value {
        S::Int8(Some(value)) => Ok(i128::from(*value)),
        S::Int16(Some(value)) => Ok(i128::from(*value)),
        S::Int32(Some(value)) => Ok(i128::from(*value)),
        S::Int64(Some(value)) => Ok(i128::from(*value)),
        S::UInt8(Some(value)) => Ok(i128::from(*value)),
        S::UInt16(Some(value)) => Ok(i128::from(*value)),
        S::UInt32(Some(value)) => Ok(i128::from(*value)),
        S::UInt64(Some(value)) => Ok(i128::from(*value)),
        _ => Err(DataFusionError::Execution("expected an integer Arrow scalar".into())),
    }
}

pub(crate) fn decode_relationship(array: &ArrayRef, row: usize) -> Result<CypherValue> {
    let relationships = downcast::<StructArray>(array.as_ref())?;
    let source = u64_field(relationships, row, "source")?;
    let destination = u64_field(relationships, row, "destination")?;
    let relationship_type = string_field(relationships, row, "relationship_type")?;
    let kind = string_field(relationships, row, "kind")?;
    let record_id = nullable_u64_field(relationships, row, "record_id")?;
    let reference = match (kind.as_str(), record_id) {
        ("structural", _) | (_, None) => RelationshipRef::structural(NodeId(source), NodeId(destination), relationship_type),
        (_, Some(record_id)) => {
            RelationshipRef::identified(RelationshipId(record_id), NodeId(source), NodeId(destination), relationship_type)
        }
    };
    Ok(CypherValue::Relationship(reference))
}

fn decode_path(array: &ArrayRef, row: usize) -> Result<CypherValue> {
    let path = downcast::<StructArray>(array.as_ref())?;
    let nodes = downcast::<ListArray>(struct_column(path, "nodes")?)?.value(row);
    let nodes = downcast::<UInt64Array>(nodes.as_ref())?;
    let node_ids = (0..nodes.len()).map(|index| NodeId(nodes.value(index))).collect::<Vec<_>>();
    let relationships = downcast::<ListArray>(struct_column(path, "relationships")?)?.value(row);
    let relationships = downcast::<StructArray>(relationships.as_ref())?;
    let identities = downcast::<StructArray>(struct_column(relationships, "identity")?)?;
    let orientations = downcast::<UInt8Array>(struct_column(relationships, "orientation")?)?;
    let mut path_relationships = Vec::with_capacity(relationships.len());
    for index in 0..relationships.len() {
        let kind = downcast::<UInt8Array>(identities.column(0).as_ref())?.value(index);
        let source = nullable_u64_field(identities, index, "source")?;
        let destination = nullable_u64_field(identities, index, "destination")?;
        let relationship_type = nullable_string_field(identities, index, "relationship_type")?.unwrap_or_default();
        let record_id = nullable_u64_field(identities, index, "record_id")?;
        let identity = if kind == 1 {
            RelationshipIdentity::Identified(RelationshipId(
                record_id.ok_or_else(|| DataFusionError::Execution("identified path relationship has no record id".into()))?,
            ))
        } else {
            RelationshipIdentity::Structural {
                source: NodeId(source.ok_or_else(|| DataFusionError::Execution("structural path has no source".into()))?),
                destination: NodeId(destination.ok_or_else(|| DataFusionError::Execution("structural path has no destination".into()))?),
                relationship_type,
            }
        };
        path_relationships.push(PathRelationship::new(
            identity,
            if orientations.value(index) == 0 {
                TraversalOrientation::Forward
            } else {
                TraversalOrientation::Reverse
            },
        ));
    }
    Path::new(node_ids, path_relationships)
        .map(CypherValue::Path)
        .map_err(|error| DataFusionError::Execution(error.to_string()))
}

pub(crate) fn field_named(fields: &Fields, name: &str) -> Option<usize> {
    fields.iter().position(|field| field.name() == name)
}

fn struct_column<'a>(array: &'a StructArray, name: &str) -> Result<&'a dyn Array> {
    let index = field_named(array.fields(), name).ok_or_else(|| DataFusionError::Execution(format!("missing struct field `{name}`")))?;
    Ok(array.column(index).as_ref())
}

fn u64_field(array: &StructArray, row: usize, name: &str) -> Result<u64> {
    nullable_u64_field(array, row, name)?.ok_or_else(|| DataFusionError::Execution(format!("relationship field `{name}` is null")))
}

fn nullable_u64_field(array: &StructArray, row: usize, name: &str) -> Result<Option<u64>> {
    let values = downcast::<UInt64Array>(struct_column(array, name)?)?;
    Ok((!values.is_null(row)).then(|| values.value(row)))
}

fn string_field(array: &StructArray, row: usize, name: &str) -> Result<String> {
    nullable_string_field(array, row, name)?.ok_or_else(|| DataFusionError::Execution(format!("relationship field `{name}` is null")))
}

fn nullable_string_field(array: &StructArray, row: usize, name: &str) -> Result<Option<String>> {
    let values = downcast::<StringArray>(struct_column(array, name)?)?;
    Ok((!values.is_null(row)).then(|| values.value(row).to_owned()))
}
