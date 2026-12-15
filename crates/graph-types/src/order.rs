//! Cypher orderability: the total order `ORDER BY`, `DISTINCT`, grouping and
//! `min`/`max` use, and a byte encoding of it.
//!
//! This is deliberately separate from [`crate::semantic_cmp`], which backs the
//! comparison operators and ranks types differently. Orderability follows the
//! openCypher specification and Neo4j, ascending:
//!
//! ```text
//! Map < Node < Relationship < List < Path < Point
//!     < DateTime < LocalDateTime < Date < Time < LocalTime < Duration
//!     < String < Boolean < Number < null
//! ```
//!
//! Point sits between Path and the temporal types, where Neo4j's value groups
//! put geometry. Values outside the openCypher type system are placed so that
//! the documented order between Cypher types is unchanged:
//!
//! - `Extension` (an opaque backend value) orders before every Cypher type.
//! - `Record` orders directly after `Map`, by the same rules as a map.
//! - `Bytes` orders between Duration and String, lexicographically.
//! - `Missing` is absence, which Cypher observes as null, so it orders and
//!   groups exactly like `Null`.
//! - `Temporal` values order with the plain temporal value of the same kind
//!   by their instant or magnitude; their display text is not part of the
//!   order.
//!
//! Within a type:
//!
//! - Numbers compare by exact value across integer and float: `1` equals
//!   `1.0`, `-0.0` equals `0.0`, an integer above 2^53 compares exactly with
//!   the nearest float, and every NaN is equal to every other NaN and greater
//!   than every other number, including positive infinity.
//! - Strings compare by Unicode code point.
//! - Lists compare element by element; a proper prefix orders first.
//! - Maps compare by size, then by their sorted keys, then by the values in
//!   key order.
//! - Nodes and relationships compare by identity; paths compare as the
//!   alternating sequence of their nodes and oriented relationships.
//! - Zoned times and datetimes compare by instant, then offset, then zone
//!   name.
//! - Durations compare as Neo4j does: by average length, counting a month
//!   as 2,629,746 seconds, then by sub-second nanoseconds, months and days.
//!   So `P1M` orders after `P30D` and before `P31D`, and `PT24H` before
//!   `P1D`.
//!
//! [`encode_order_key`] writes a byte string whose lexicographic order equals
//! [`cypher_order_cmp`], so an engine can sort, group and deduplicate Cypher
//! values with plain binary comparison. Exact decimals are compared by
//! [`cypher_order_cmp`] but rejected by the encoder: ordering an arbitrary
//! decimal exactly against binary floats needs a variable-length big-number
//! encoding that no current value source requires.

use std::cmp::Ordering;

use hydradb_cypher_numeric::ExactInteger;

use crate::semantics::{decimal_cmp, decimal_cmp_float, decimal_cmp_integer};
use crate::{CypherTemporal, CypherValue, MapValue, NodeId, Path, PointValue, RelationshipIdentity, TraversalOrientation};

/// Reasons a value has no order key.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum OrderKeyError {
    #[error("exact decimal values cannot be used as an ordering, grouping or DISTINCT key")]
    Decimal,
}

const RANK_EXTENSION: u8 = 0;
const RANK_MAP: u8 = 1;
const RANK_RECORD: u8 = 2;
const RANK_NODE: u8 = 3;
const RANK_RELATIONSHIP: u8 = 4;
const RANK_LIST: u8 = 5;
const RANK_PATH: u8 = 6;
const RANK_POINT: u8 = 7;
const RANK_DATE_TIME: u8 = 8;
const RANK_LOCAL_DATE_TIME: u8 = 9;
const RANK_DATE: u8 = 10;
const RANK_TIME: u8 = 11;
const RANK_LOCAL_TIME: u8 = 12;
const RANK_DURATION: u8 = 13;
const RANK_BYTES: u8 = 14;
const RANK_STRING: u8 = 15;
const RANK_BOOLEAN: u8 = 16;
const RANK_NUMBER: u8 = 17;
const RANK_NULL: u8 = 18;

/// Marks one more element of a variable-length sequence. It is greater than
/// [`SEQUENCE_END`], so a proper prefix orders first.
const SEQUENCE_ELEMENT: u8 = 1;
const SEQUENCE_END: u8 = 0;

const NANOS_PER_SECOND: i128 = 1_000_000_000;
const NANOS_PER_DAY: i128 = 86_400 * NANOS_PER_SECOND;

fn order_rank(value: &CypherValue) -> u8 {
    use CypherValue::*;

    match value {
        Extension(_) => RANK_EXTENSION,
        Map(_) => RANK_MAP,
        Record(_) => RANK_RECORD,
        Node(_) | NodeEntity(_) => RANK_NODE,
        Relationship(_) | RelationshipEntity(_) => RANK_RELATIONSHIP,
        List(_) => RANK_LIST,
        Path(_) => RANK_PATH,
        Point(_) => RANK_POINT,
        DateTime(_) | Temporal(CypherTemporal::ZonedDateTime { .. }) => RANK_DATE_TIME,
        LocalDateTime(_) | Temporal(CypherTemporal::LocalDateTime { .. }) => RANK_LOCAL_DATE_TIME,
        Date(_) | Temporal(CypherTemporal::Date { .. }) => RANK_DATE,
        Time(_) | Temporal(CypherTemporal::ZonedTime { .. }) => RANK_TIME,
        LocalTime(_) | Temporal(CypherTemporal::LocalTime { .. }) => RANK_LOCAL_TIME,
        Duration(_) | Temporal(CypherTemporal::Duration { .. }) => RANK_DURATION,
        Bytes(_) => RANK_BYTES,
        String(_) => RANK_STRING,
        Boolean(_) => RANK_BOOLEAN,
        Integer(_) | Float(_) | Decimal(_) => RANK_NUMBER,
        Null | Missing => RANK_NULL,
    }
}

/// Total Cypher orderability of two values. See the module documentation for
/// the order between and within types.
pub fn cypher_order_cmp(left: &CypherValue, right: &CypherValue) -> Ordering {
    let rank = order_rank(left);
    match rank.cmp(&order_rank(right)) {
        Ordering::Equal => {}
        ordering => return ordering,
    }
    match rank {
        RANK_EXTENSION => match (left, right) {
            (CypherValue::Extension(left), CypherValue::Extension(right)) => left.cmp(right),
            _ => unreachable!("rank {rank} holds only extensions"),
        },
        RANK_MAP | RANK_RECORD => compare_maps(map_entries(left), map_entries(right)),
        RANK_NODE => node_id(left).cmp(&node_id(right)),
        RANK_RELATIONSHIP => relationship_identity(left).cmp(relationship_identity(right)),
        RANK_LIST => match (left, right) {
            (CypherValue::List(left), CypherValue::List(right)) => compare_lists(left, right),
            _ => unreachable!("rank {rank} holds only lists"),
        },
        RANK_PATH => match (left, right) {
            (CypherValue::Path(left), CypherValue::Path(right)) => compare_paths(left, right),
            _ => unreachable!("rank {rank} holds only paths"),
        },
        RANK_POINT => match (left, right) {
            (CypherValue::Point(left), CypherValue::Point(right)) => compare_points(left, right),
            _ => unreachable!("rank {rank} holds only points"),
        },
        RANK_DATE_TIME => date_time_parts(left).cmp(&date_time_parts(right)),
        RANK_LOCAL_DATE_TIME => local_date_time_nanos(left).cmp(&local_date_time_nanos(right)),
        RANK_DATE => date_days(left).cmp(&date_days(right)),
        RANK_TIME => time_parts(left).cmp(&time_parts(right)),
        RANK_LOCAL_TIME => local_time_nanos(left).cmp(&local_time_nanos(right)),
        RANK_DURATION => duration_parts(left).cmp(&duration_parts(right)),
        RANK_BYTES => match (left, right) {
            (CypherValue::Bytes(left), CypherValue::Bytes(right)) => left.cmp(right),
            _ => unreachable!("rank {rank} holds only byte strings"),
        },
        RANK_STRING => match (left, right) {
            (CypherValue::String(left), CypherValue::String(right)) => left.cmp(right),
            _ => unreachable!("rank {rank} holds only strings"),
        },
        RANK_BOOLEAN => match (left, right) {
            (CypherValue::Boolean(left), CypherValue::Boolean(right)) => left.cmp(right),
            _ => unreachable!("rank {rank} holds only booleans"),
        },
        RANK_NUMBER => compare_numbers(left, right),
        RANK_NULL => Ordering::Equal,
        _ => unreachable!("order_rank returns only the ranks above"),
    }
}

/// Append the order key of `value` to `out`. For any two values, comparing
/// their keys as byte strings gives the same result as [`cypher_order_cmp`].
/// Every key is self-delimiting, so keys of several values may be
/// concatenated into one composite key.
///
/// On error `out` may hold a partial key and should be discarded.
pub fn encode_order_key(value: &CypherValue, out: &mut Vec<u8>) -> Result<(), OrderKeyError> {
    use CypherValue::*;

    out.push(order_rank(value));
    match value {
        Null | Missing => {}
        Extension(value) => {
            push_escaped(value.type_name.as_bytes(), out);
            out.extend_from_slice(&value.version.to_be_bytes());
            push_escaped(&value.payload, out);
        }
        Map(entries) | Record(entries) => {
            out.extend_from_slice(&(entries.len() as u64).to_be_bytes());
            for key in entries.keys() {
                push_escaped(key.as_bytes(), out);
            }
            for value in entries.values() {
                encode_order_key(value, out)?;
            }
        }
        Node(_) | NodeEntity(_) => out.extend_from_slice(&node_id(value).0.to_be_bytes()),
        Relationship(_) | RelationshipEntity(_) => push_relationship_identity(relationship_identity(value), out),
        List(values) => {
            for value in values {
                out.push(SEQUENCE_ELEMENT);
                encode_order_key(value, out)?;
            }
            out.push(SEQUENCE_END);
        }
        Path(path) => {
            let mut relationships = path.relationships().iter();
            for node in path.nodes() {
                out.push(SEQUENCE_ELEMENT);
                out.extend_from_slice(&node.0.to_be_bytes());
                if let Some(relationship) = relationships.next() {
                    out.push(SEQUENCE_ELEMENT);
                    push_relationship_identity(relationship.identity(), out);
                    out.push(orientation_byte(relationship.orientation()));
                }
            }
            out.push(SEQUENCE_END);
        }
        Point(point) => {
            out.extend_from_slice(&point.srid.to_be_bytes());
            out.extend_from_slice(&float_key(point.x).to_be_bytes());
            out.extend_from_slice(&float_key(point.y).to_be_bytes());
            match point.z {
                None => out.push(0),
                Some(z) => {
                    out.push(1);
                    out.extend_from_slice(&float_key(z).to_be_bytes());
                }
            }
        }
        DateTime(_) | Temporal(CypherTemporal::ZonedDateTime { .. }) => {
            let (instant, offset, zone) = date_time_parts(value);
            push_ordered_i128(instant, out);
            push_ordered_i32(offset, out);
            match zone {
                None => out.push(0),
                Some(zone) => {
                    out.push(1);
                    push_escaped(zone.as_bytes(), out);
                }
            }
        }
        LocalDateTime(_) | Temporal(CypherTemporal::LocalDateTime { .. }) => push_ordered_i128(local_date_time_nanos(value), out),
        Date(_) | Temporal(CypherTemporal::Date { .. }) => push_ordered_i64(date_days(value), out),
        Time(_) | Temporal(CypherTemporal::ZonedTime { .. }) => {
            let (instant, offset) = time_parts(value);
            push_ordered_i128(instant, out);
            push_ordered_i32(offset, out);
        }
        LocalTime(_) | Temporal(CypherTemporal::LocalTime { .. }) => push_ordered_i128(local_time_nanos(value), out),
        Duration(_) | Temporal(CypherTemporal::Duration { .. }) => {
            let (average_seconds, sub_second_nanos, months, days) = duration_parts(value);
            push_ordered_i128(average_seconds, out);
            push_ordered_i128(sub_second_nanos, out);
            push_ordered_i64(months, out);
            push_ordered_i64(days, out);
        }
        Bytes(bytes) => push_escaped(bytes, out),
        String(text) => push_escaped(text.as_bytes(), out),
        Boolean(value) => out.push(u8::from(*value)),
        Integer(integer) => {
            // The float prefix is the integer rounded toward zero, so it never
            // overshoots the integer and the remainder fits in an i128 even
            // at i128::MAX, whose nearest float is 2^127.
            let prefix = toward_zero_f64(*integer);
            out.extend_from_slice(&float_key(prefix).to_be_bytes());
            push_ordered_i128(integer - prefix as i128, out);
        }
        Float(float) => {
            out.extend_from_slice(&float_key(*float).to_be_bytes());
            push_ordered_i128(0, out);
        }
        Decimal(_) => return Err(OrderKeyError::Decimal),
    }
    Ok(())
}

/// Append the order key of a Cypher string without materializing a
/// [`CypherValue`]. The bytes equal those [`encode_order_key`] writes for
/// `CypherValue::String`.
pub fn encode_string_order_key(text: &str, out: &mut Vec<u8>) {
    out.push(RANK_STRING);
    push_escaped(text.as_bytes(), out);
}

/// Numbers order by exact value. Every NaN equals every other NaN and is
/// greater than every other number.
fn compare_numbers(left: &CypherValue, right: &CypherValue) -> Ordering {
    use CypherValue::*;

    match (left, right) {
        (Integer(left), Integer(right)) => left.cmp(right),
        (Float(left), Float(right)) => float_key(*left).cmp(&float_key(*right)),
        (Integer(integer), Float(float)) => compare_integer_float(*integer, *float),
        (Float(float), Integer(integer)) => compare_integer_float(*integer, *float).reverse(),
        (Decimal(left), Decimal(right)) => decimal_cmp(left, right),
        (Decimal(decimal), Integer(integer)) => decimal_cmp_integer(decimal, *integer),
        (Integer(integer), Decimal(decimal)) => decimal_cmp_integer(decimal, *integer).reverse(),
        (Decimal(decimal), Float(float)) => compare_decimal_float(decimal, *float),
        (Float(float), Decimal(decimal)) => compare_decimal_float(decimal, *float).reverse(),
        _ => unreachable!("only numbers share the number rank"),
    }
}

fn compare_integer_float(integer: i128, float: f64) -> Ordering {
    ExactInteger(integer).partial_cmp(&float).unwrap_or(Ordering::Less)
}

fn compare_decimal_float(decimal: &str, float: f64) -> Ordering {
    if float.is_nan() {
        Ordering::Less
    } else {
        decimal_cmp_float(decimal, float)
    }
}

/// The float nearest to `integer` that does not exceed it in magnitude. Its
/// distance from `integer` is below one unit in the last place, so it fits in
/// an i128.
fn toward_zero_f64(integer: i128) -> f64 {
    let rounded = integer as f64;
    match ExactInteger(integer).partial_cmp(&rounded) {
        Some(Ordering::Less) if integer >= 0 => rounded.next_down(),
        Some(Ordering::Greater) if integer < 0 => rounded.next_up(),
        _ => rounded,
    }
}

/// An unsigned key whose order is IEEE-754 numeric order with `-0.0` equal to
/// `0.0` and every NaN equal and above positive infinity.
fn float_key(value: f64) -> u64 {
    if value.is_nan() {
        return u64::MAX;
    }
    let bits = if value == 0.0 { 0 } else { value.to_bits() };
    if bits >> 63 == 1 {
        !bits
    } else {
        bits | (1 << 63)
    }
}

fn compare_lists(left: &[CypherValue], right: &[CypherValue]) -> Ordering {
    for (left, right) in left.iter().zip(right) {
        match cypher_order_cmp(left, right) {
            Ordering::Equal => {}
            ordering => return ordering,
        }
    }
    left.len().cmp(&right.len())
}

fn compare_maps(left: &MapValue, right: &MapValue) -> Ordering {
    left.len()
        .cmp(&right.len())
        .then_with(|| left.keys().cmp(right.keys()))
        .then_with(|| {
            left.values()
                .zip(right.values())
                .map(|(left, right)| cypher_order_cmp(left, right))
                .find(|ordering| ordering.is_ne())
                .unwrap_or(Ordering::Equal)
        })
}

fn compare_paths(left: &Path, right: &Path) -> Ordering {
    path_elements(left).cmp(path_elements(right))
}

fn path_elements(path: &Path) -> impl Iterator<Item = PathElement<'_>> {
    let mut relationships = path.relationships().iter();
    path.nodes().iter().flat_map(move |node| {
        std::iter::once(PathElement::Node(*node)).chain(
            relationships
                .next()
                .map(|relationship| PathElement::Relationship(relationship.identity(), relationship.orientation())),
        )
    })
}

/// One step of a path in traversal order. Nodes and relationships alternate,
/// so two paths always hold the same kind of element at the same position.
#[derive(Eq, Ord, PartialEq, PartialOrd)]
enum PathElement<'a> {
    Node(NodeId),
    Relationship(&'a RelationshipIdentity, TraversalOrientation),
}

fn compare_points(left: &PointValue, right: &PointValue) -> Ordering {
    let key = |point: &PointValue| (point.srid, float_key(point.x), float_key(point.y), point.z.map(float_key));
    key(left).cmp(&key(right))
}

fn map_entries(value: &CypherValue) -> &MapValue {
    match value {
        CypherValue::Map(entries) | CypherValue::Record(entries) => entries,
        _ => unreachable!("only maps and records share the map ranks"),
    }
}

fn node_id(value: &CypherValue) -> NodeId {
    match value {
        CypherValue::Node(id) => *id,
        CypherValue::NodeEntity(entity) => entity.id,
        _ => unreachable!("only nodes share the node rank"),
    }
}

fn relationship_identity(value: &CypherValue) -> &RelationshipIdentity {
    match value {
        CypherValue::Relationship(relationship) => relationship.identity(),
        CypherValue::RelationshipEntity(entity) => entity.identity.identity(),
        _ => unreachable!("only relationships share the relationship rank"),
    }
}

fn date_time_parts(value: &CypherValue) -> (i128, i32, Option<&str>) {
    match value {
        CypherValue::DateTime(value) => (value.unix_nanos, value.offset_seconds, value.timezone.as_deref()),
        CypherValue::Temporal(CypherTemporal::ZonedDateTime {
            seconds,
            nanoseconds,
            offset_seconds,
            ..
        }) => (
            i128::from(*seconds) * NANOS_PER_SECOND + i128::from(*nanoseconds),
            *offset_seconds,
            None,
        ),
        _ => unreachable!("only zoned datetimes share the datetime rank"),
    }
}

fn local_date_time_nanos(value: &CypherValue) -> i128 {
    match value {
        CypherValue::LocalDateTime(value) => {
            i128::from(value.date.days_since_epoch) * NANOS_PER_DAY + i128::from(value.time.nanos_since_midnight)
        }
        CypherValue::Temporal(CypherTemporal::LocalDateTime { seconds, nanoseconds, .. }) => {
            i128::from(*seconds) * NANOS_PER_SECOND + i128::from(*nanoseconds)
        }
        _ => unreachable!("only local datetimes share the local datetime rank"),
    }
}

fn date_days(value: &CypherValue) -> i64 {
    match value {
        CypherValue::Date(value) => i64::from(value.days_since_epoch),
        CypherValue::Temporal(CypherTemporal::Date { days, .. }) => *days,
        _ => unreachable!("only dates share the date rank"),
    }
}

/// A zoned time orders by the instant it denotes in UTC, then by offset so
/// that equal instants written in different zones stay distinct.
fn time_parts(value: &CypherValue) -> (i128, i32) {
    let (local, offset) = match value {
        CypherValue::Time(value) => (i128::from(value.local.nanos_since_midnight), value.offset_seconds),
        CypherValue::Temporal(CypherTemporal::ZonedTime {
            nanoseconds,
            offset_seconds,
            ..
        }) => (i128::from(*nanoseconds), *offset_seconds),
        _ => unreachable!("only zoned times share the time rank"),
    };
    (local - i128::from(offset) * NANOS_PER_SECOND, offset)
}

fn local_time_nanos(value: &CypherValue) -> i128 {
    match value {
        CypherValue::LocalTime(value) => i128::from(value.nanos_since_midnight),
        CypherValue::Temporal(CypherTemporal::LocalTime { nanoseconds, .. }) => i128::from(*nanoseconds),
        _ => unreachable!("only local times share the local time rank"),
    }
}

/// Neo4j's average month length, 365.2425 days / 12, in seconds.
const AVERAGE_SECONDS_PER_MONTH: i128 = 2_629_746;
const SECONDS_PER_DAY: i128 = 86_400;

/// A duration's order key, following Neo4j's duration comparator: its
/// average length in whole seconds (a month counts as the average Gregorian
/// month), then the sub-second nanoseconds, then months and days. Seconds
/// need no separate tie-break: with length, months and days equal they are
/// equal too.
fn duration_parts(value: &CypherValue) -> (i128, i128, i64, i64) {
    let (months, days, nanos) = match value {
        CypherValue::Duration(value) => (value.months, value.days, value.nanos),
        CypherValue::Temporal(CypherTemporal::Duration {
            months,
            days,
            seconds,
            nanoseconds,
            ..
        }) => (*months, *days, i128::from(*seconds) * NANOS_PER_SECOND + i128::from(*nanoseconds)),
        _ => unreachable!("only durations share the duration rank"),
    };
    let average_seconds =
        i128::from(months) * AVERAGE_SECONDS_PER_MONTH + i128::from(days) * SECONDS_PER_DAY + nanos.div_euclid(NANOS_PER_SECOND);
    (average_seconds, nanos.rem_euclid(NANOS_PER_SECOND), months, days)
}

fn push_relationship_identity(identity: &RelationshipIdentity, out: &mut Vec<u8>) {
    // Variant bytes follow the declaration order the derived `Ord` uses.
    match identity {
        RelationshipIdentity::Structural {
            source,
            destination,
            relationship_type,
        } => {
            out.push(0);
            out.extend_from_slice(&source.0.to_be_bytes());
            out.extend_from_slice(&destination.0.to_be_bytes());
            push_escaped(relationship_type.as_bytes(), out);
        }
        RelationshipIdentity::Identified(id) => {
            out.push(1);
            out.extend_from_slice(&id.0.to_be_bytes());
        }
    }
}

fn orientation_byte(orientation: TraversalOrientation) -> u8 {
    match orientation {
        TraversalOrientation::Forward => 0,
        TraversalOrientation::Reverse => 1,
    }
}

/// Byte strings are escaped so that the terminator orders below every
/// continuation: `0x00` becomes `0x00 0xFF` and the string ends with
/// `0x00 0x00`.
fn push_escaped(bytes: &[u8], out: &mut Vec<u8>) {
    for &byte in bytes {
        out.push(byte);
        if byte == 0 {
            out.push(0xFF);
        }
    }
    out.extend_from_slice(&[0, 0]);
}

fn push_ordered_i32(value: i32, out: &mut Vec<u8>) {
    out.extend_from_slice(&((value as u32) ^ (1 << 31)).to_be_bytes());
}

fn push_ordered_i64(value: i64, out: &mut Vec<u8>) {
    out.extend_from_slice(&((value as u64) ^ (1 << 63)).to_be_bytes());
}

fn push_ordered_i128(value: i128, out: &mut Vec<u8>) {
    out.extend_from_slice(&((value as u128) ^ (1 << 127)).to_be_bytes());
}
