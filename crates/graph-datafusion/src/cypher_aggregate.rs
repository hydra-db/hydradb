//! Cypher aggregate functions over graph values.
//!
//! Graph columns are canonical value structs in which a Cypher null is a
//! valid row, so DataFusion's built-in aggregates would count nulls, compare
//! tagged structs and add across types. [`CypherAggregator`] holds Cypher's
//! rules for one group; the [`cypher_aggregate`] UDAF lets DataFusion drive
//! it per group in partial and final aggregation.
//!
//! The rules follow Neo4j:
//!
//! - every aggregate but `count(*)` skips null input;
//! - `count` of nothing is 0, `sum` of nothing is 0, `collect` of nothing is
//!   an empty list, and `min`, `max` and `avg` of nothing are null;
//! - `sum` adds integers, floats or durations. An integer sum stays an
//!   integer and fails once a partial sum leaves the 64-bit range, as Neo4j's
//!   sequential `Math.addExact` does, so the failure depends on input order;
//!   any float makes it a float; durations add component-wise; mixing
//!   durations with numbers, or any other type, fails;
//! - `avg` of numbers is a float computed from an exact total, so averaging
//!   large integers does not overflow; `avg` of durations divides each
//!   component and carries fractions into smaller units like Neo4j's
//!   `DurationValue.approximate`;
//! - `min` and `max` use Cypher orderability, so they work across types;
//! - DISTINCT compares by Cypher equality, so `1` and `1.0` are one value and
//!   independently read NaN values remain distinct.
//!
//! Every update applies immediately, so a type or overflow error surfaces on
//! the row that causes it, and evaluation cannot fail on input values.

use std::collections::HashSet;
use std::mem::{size_of, size_of_val};
use std::sync::{Arc, OnceLock};

use datafusion::arrow::array::{Array, ArrayRef, BinaryArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Expr, Signature, Volatility};
use hydradb_graph_plan::AggregateFunction;
use hydradb_graph_types::{
    canonical_value_data_type, cypher_order_cmp, decode_value, encode_value, value_array, CypherTemporal, CypherValue, DurationValue,
    MapValue, RelationshipIdentity, RelationshipRef,
};

use crate::cypher_arithmetic::duration_parts;
use crate::sort_key::CypherKey;
use crate::value_decoding::{decode_array_value, downcast};

/// One Cypher aggregate. `CountRows` is `count(*)`; `First` carries the
/// first value of a group, nulls included, so a group keyed by its order key
/// can still return the value itself.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum CypherAggregateKind {
    Count,
    CountRows,
    Collect,
    Sum,
    Average,
    Minimum,
    Maximum,
    First,
}

impl CypherAggregateKind {
    /// The aggregate a bound call denotes. `count` without an argument is
    /// `count(*)`, which counts rows.
    pub fn for_call(function: AggregateFunction, has_argument: bool) -> Self {
        match function {
            AggregateFunction::Count if !has_argument => Self::CountRows,
            AggregateFunction::Count => Self::Count,
            AggregateFunction::Collect => Self::Collect,
            AggregateFunction::Sum => Self::Sum,
            AggregateFunction::Average => Self::Average,
            AggregateFunction::Minimum => Self::Minimum,
            AggregateFunction::Maximum => Self::Maximum,
        }
    }

    fn function_name(self, distinct: bool) -> &'static str {
        match (self, distinct) {
            (Self::Count, false) => "cypher_count",
            (Self::Count, true) => "cypher_count_distinct",
            (Self::CountRows, _) => "cypher_count_rows",
            (Self::Collect, false) => "cypher_collect",
            (Self::Collect, true) => "cypher_collect_distinct",
            (Self::Sum, false) => "cypher_sum",
            (Self::Sum, true) => "cypher_sum_distinct",
            (Self::Average, false) => "cypher_avg",
            (Self::Average, true) => "cypher_avg_distinct",
            (Self::Minimum, false) => "cypher_min",
            (Self::Minimum, true) => "cypher_min_distinct",
            (Self::Maximum, false) => "cypher_max",
            (Self::Maximum, true) => "cypher_max_distinct",
            (Self::First, _) => "cypher_first",
        }
    }
}

/// `kind(argument)` with Cypher semantics, as a DataFusion aggregate
/// expression returning a canonical value.
pub fn cypher_aggregate(kind: CypherAggregateKind, distinct: bool, argument: Expr) -> Expr {
    aggregate_expr(kind, distinct.then_some(CypherKey::RowGroup), argument)
}

/// A DISTINCT aggregate uses the same equivalence as a grouping expression.
pub fn aggregate_expr(kind: CypherAggregateKind, distinct: Option<CypherKey>, argument: Expr) -> Expr {
    AggregateUDF::from(CypherAggregate { kind, distinct }).call(vec![argument])
}

const NANOS_PER_SECOND: i128 = 1_000_000_000;
const SECONDS_PER_DAY: f64 = 86_400.0;
/// Neo4j's average month, 365.2425 days / 12, in nanoseconds.
const AVERAGE_NANOS_PER_MONTH: f64 = 2_629_746.0 * 1e9;

/// The running total of `sum` or `avg`.
#[derive(Clone, Copy, Debug)]
enum Total {
    Empty,
    Integer(i128),
    Float(f64),
    Duration { months: i64, days: i64, nanos: i128 },
}

impl Total {
    /// Add one value. Integer partial sums use the full accumulator width.
    /// For `avg`, floating state is a mean and is combined by `merge_average`.
    fn add(self, value: &CypherValue, promote_integer_overflow: bool) -> Result<Self> {
        if let Some((months, days, nanos)) = duration_parts(value) {
            let (total_months, total_days, total_nanos) = match self {
                Self::Empty => (0, 0, 0),
                Self::Duration { months, days, nanos } => (months, days, nanos),
                _ => return Err(mixed_total()),
            };
            let nanos = total_nanos
                .checked_add(nanos)
                .filter(|nanos| i64::try_from(nanos.div_euclid(NANOS_PER_SECOND)).is_ok());
            return match (total_months.checked_add(months), total_days.checked_add(days), nanos) {
                (Some(months), Some(days), Some(nanos)) => Ok(Self::Duration { months, days, nanos }),
                _ => Err(DataFusionError::Execution("duration overflow in sum() or avg()".into())),
            };
        }
        Ok(match (self, value) {
            (Self::Empty, CypherValue::Integer(value)) => Self::Integer(*value),
            (Self::Empty, CypherValue::Float(value)) => Self::Float(*value),
            (Self::Integer(total), CypherValue::Integer(value)) => match total.checked_add(*value) {
                Some(total) => Self::Integer(total),
                None if promote_integer_overflow => Self::Float(total as f64 + *value as f64),
                None => return Err(integer_overflow()),
            },
            (Self::Integer(total), CypherValue::Float(value)) => Self::Float(total as f64 + value),
            (Self::Float(total), CypherValue::Integer(value)) => Self::Float(total + *value as f64),
            (Self::Float(total), CypherValue::Float(value)) => Self::Float(total + value),
            (Self::Duration { .. }, CypherValue::Integer(_) | CypherValue::Float(_)) => return Err(mixed_total()),
            _ => return Err(DataFusionError::Execution("sum() and avg() require numbers or durations".into())),
        })
    }

    fn merge(self, other: Self, promote_integer_overflow: bool) -> Result<Self> {
        match other.value() {
            None => Ok(self),
            Some(value) => self.add(&value, promote_integer_overflow),
        }
    }

    fn merge_average(self, count: i128, other: Self, other_count: i128) -> Result<Self> {
        match (self, other) {
            (Self::Empty, other) => Ok(other),
            (this, Self::Empty) => Ok(this),
            (Self::Float(left), Self::Float(right)) => Ok(Self::Float(combine_means(left, count, right, other_count))),
            (Self::Float(left), Self::Integer(right)) => {
                let right = right as f64 / other_count as f64;
                Ok(Self::Float(combine_means(left, count, right, other_count)))
            }
            (Self::Integer(left), Self::Float(right)) => {
                let left = left as f64 / count as f64;
                Ok(Self::Float(combine_means(left, count, right, other_count)))
            }
            (Self::Integer(left), Self::Integer(right)) => Ok(match left.checked_add(right) {
                Some(sum) => Self::Integer(sum),
                None => Self::Float(combine_means(
                    left as f64 / count as f64,
                    count,
                    right as f64 / other_count as f64,
                    other_count,
                )),
            }),
            (this, other) => this.merge(other, true),
        }
    }

    fn value(self) -> Option<CypherValue> {
        match self {
            Self::Empty => None,
            Self::Integer(total) => Some(CypherValue::Integer(total)),
            Self::Float(total) => Some(CypherValue::Float(total)),
            Self::Duration { months, days, nanos } => Some(CypherValue::Duration(DurationValue { months, days, nanos })),
        }
    }
}

fn combine_means(left: f64, count: i128, right: f64, other_count: i128) -> f64 {
    if left == right {
        return left;
    }
    let weight = other_count as f64 / (count + other_count) as f64;
    if left.is_finite() && right.is_finite() && left.is_sign_positive() == right.is_sign_positive() {
        left + (right - left) * weight
    } else {
        left * (1.0 - weight) + right * weight
    }
}

fn integer_overflow() -> DataFusionError {
    DataFusionError::Execution("integer overflow in sum()".into())
}

fn mixed_total() -> DataFusionError {
    DataFusionError::Execution("sum() and avg() cannot mix durations and numbers".into())
}

/// `total / count` for a duration, as Neo4j's `DurationValue.div`: each
/// component is divided, and the fractional part of months, days and
/// seconds carries into the next smaller unit.
fn average_duration(months: i64, days: i64, nanos: i128, count: i128) -> Result<CypherValue> {
    let count = count as f64;
    let months = months as f64 / count;
    let mut days = days as f64 / count;
    let mut seconds = nanos.div_euclid(NANOS_PER_SECOND) as f64 / count;
    let mut sub_nanos = nanos.rem_euclid(NANOS_PER_SECOND) as f64 / count;
    let whole_months = months.trunc();
    days += AVERAGE_NANOS_PER_MONTH * (months - whole_months) / (1e9 * SECONDS_PER_DAY);
    let whole_days = days.trunc();
    seconds += SECONDS_PER_DAY * (days - whole_days);
    let whole_seconds = seconds.trunc();
    sub_nanos += 1e9 * (seconds - whole_seconds);
    let whole_nanos = sub_nanos.trunc();
    let to_i64 = |value: f64| {
        if value.is_finite() && value >= i64::MIN as f64 && value < i64::MAX as f64 {
            Ok(value as i64)
        } else {
            Err(DataFusionError::Execution("duration overflow in avg()".into()))
        }
    };
    Ok(CypherValue::Duration(DurationValue {
        months: to_i64(whole_months)?,
        days: to_i64(whole_days)?,
        nanos: i128::from(to_i64(whole_seconds)?) * NANOS_PER_SECOND + i128::from(to_i64(whole_nanos)?),
    }))
}

/// Per-kind running state.
#[derive(Debug)]
enum State {
    Count(i128),
    Sum(Total),
    Average { total: Total, count: i128 },
    Extreme(Option<CypherValue>),
    Collect(Vec<CypherValue>),
    First(Option<CypherValue>),
}

/// DISTINCT bookkeeping: the order keys seen, and the values themselves for
/// every kind but `count`. Partial states from different partitions may hold
/// the same value; merging re-applies only the ones this state has not seen.
#[derive(Debug)]
struct Distinct {
    key: CypherKey,
    seen: HashSet<Vec<u8>>,
    values: Vec<CypherValue>,
}

/// The running state of one aggregate over one group.
#[derive(Debug)]
pub struct CypherAggregator {
    kind: CypherAggregateKind,
    state: State,
    distinct: Option<Distinct>,
    size: usize,
}

impl CypherAggregator {
    pub fn new(kind: CypherAggregateKind, distinct: bool) -> Self {
        Self::with_key(kind, distinct.then_some(CypherKey::RowGroup))
    }

    fn with_key(kind: CypherAggregateKind, distinct: Option<CypherKey>) -> Self {
        let state = match kind {
            CypherAggregateKind::Count | CypherAggregateKind::CountRows => State::Count(0),
            CypherAggregateKind::Sum => State::Sum(Total::Empty),
            CypherAggregateKind::Average => State::Average {
                total: Total::Empty,
                count: 0,
            },
            CypherAggregateKind::Minimum | CypherAggregateKind::Maximum => State::Extreme(None),
            CypherAggregateKind::Collect => State::Collect(Vec::new()),
            CypherAggregateKind::First => State::First(None),
        };
        // DISTINCT cannot change count(*), a first value, or a minimum or
        // maximum, so those keep no seen-value set.
        let distinct = distinct
            .filter(|_| {
                !matches!(
                    kind,
                    CypherAggregateKind::CountRows
                        | CypherAggregateKind::First
                        | CypherAggregateKind::Minimum
                        | CypherAggregateKind::Maximum
                )
            })
            .map(|key| Distinct {
                key,
                seen: HashSet::new(),
                values: Vec::new(),
            });
        Self {
            kind,
            state,
            distinct,
            size: 0,
        }
    }

    pub fn update(&mut self, value: CypherValue) -> Result<()> {
        match &mut self.state {
            State::First(first) => {
                if first.is_none() {
                    self.size += value_size(&value);
                    *first = Some(value);
                }
                return Ok(());
            }
            State::Count(count) if self.kind == CypherAggregateKind::CountRows => {
                *count += 1;
                return Ok(());
            }
            _ => {}
        }
        if matches!(value, CypherValue::Null | CypherValue::Missing) {
            return Ok(());
        }
        if !self.first_sighting(&value)? {
            return Ok(());
        }
        self.accumulate(value)
    }

    /// Record a DISTINCT value; false when it was already seen.
    fn first_sighting(&mut self, value: &CypherValue) -> Result<bool> {
        let Some(distinct) = &mut self.distinct else {
            return Ok(true);
        };
        let mut key = Vec::new();
        distinct.key.encode(value, &mut key)?;
        if distinct.seen.contains(&key) {
            return Ok(false);
        }
        self.size += key.len();
        distinct.seen.insert(key);
        if self.kind != CypherAggregateKind::Count {
            self.size += value_size(value);
            distinct.values.push(value.clone());
        }
        Ok(true)
    }

    fn accumulate(&mut self, value: CypherValue) -> Result<()> {
        match &mut self.state {
            State::Count(count) => *count += 1,
            State::Sum(total) => *total = total.add(&value, false)?,
            State::Average { total, count } => {
                *total = total.merge_average(*count, Total::Empty.add(&value, true)?, 1)?;
                *count += 1;
            }
            State::Extreme(current) => {
                let wanted = if self.kind == CypherAggregateKind::Minimum {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Greater
                };
                if current.as_ref().is_none_or(|current| cypher_order_cmp(&value, current) == wanted) {
                    let held = current.as_ref().map_or(0, value_size);
                    self.size = (self.size + value_size(&value)).saturating_sub(held);
                    *current = Some(value);
                }
            }
            State::Collect(items) => {
                self.size += value_size(&value);
                items.push(value);
            }
            State::First(_) => unreachable!("first values are taken by update"),
        }
        Ok(())
    }

    pub fn evaluate(&self) -> Result<CypherValue> {
        Ok(match &self.state {
            State::Count(count) => CypherValue::Integer(*count),
            State::Sum(Total::Integer(total)) if i64::try_from(*total).is_err() => return Err(integer_overflow()),
            State::Sum(total) => total.value().unwrap_or(CypherValue::Integer(0)),
            // The total is empty exactly when nothing was averaged.
            State::Average { total, count } => match *total {
                Total::Empty => CypherValue::Null,
                Total::Integer(total) => CypherValue::Float(total as f64 / *count as f64),
                Total::Float(mean) => CypherValue::Float(mean),
                Total::Duration { months, days, nanos } => average_duration(months, days, nanos, *count)?,
            },
            State::Extreme(value) | State::First(value) => value.clone().unwrap_or(CypherValue::Null),
            State::Collect(items) => CypherValue::List(items.clone()),
        })
    }

    /// Approximate heap bytes held, for memory accounting.
    pub fn size(&self) -> usize {
        std::mem::size_of::<Self>() + self.size
    }

    /// The state as one canonical value, so DataFusion can ship it between
    /// partial and final aggregation as a binary column.
    fn state(&self) -> CypherValue {
        let payload = match &self.state {
            State::Count(count) => CypherValue::Integer(*count),
            State::Sum(total) => total.value().unwrap_or(CypherValue::Null),
            State::Average { total, count } => {
                CypherValue::List(vec![total.value().unwrap_or(CypherValue::Null), CypherValue::Integer(*count)])
            }
            State::Extreme(value) | State::First(value) => CypherValue::List(value.iter().cloned().collect()),
            State::Collect(items) => CypherValue::List(items.clone()),
        };
        let distinct = match &self.distinct {
            None => CypherValue::Null,
            Some(distinct) if self.kind == CypherAggregateKind::Count => {
                CypherValue::List(distinct.seen.iter().cloned().map(CypherValue::Bytes).collect())
            }
            Some(distinct) => CypherValue::List(distinct.values.clone()),
        };
        CypherValue::List(vec![payload, distinct])
    }

    fn merge(&mut self, state: CypherValue) -> Result<()> {
        let malformed = || DataFusionError::Internal("aggregate state has the wrong shape".into());
        let CypherValue::List(parts) = state else {
            return Err(malformed());
        };
        let [payload, distinct] = <[CypherValue; 2]>::try_from(parts).map_err(|_| malformed())?;
        if self.distinct.is_some() {
            let CypherValue::List(incoming) = distinct else {
                return Err(malformed());
            };
            if self.kind == CypherAggregateKind::Count {
                for key in incoming {
                    let CypherValue::Bytes(key) = key else {
                        return Err(malformed());
                    };
                    let key_size = key.len();
                    if self.distinct.as_mut().is_some_and(|own| own.seen.insert(key)) {
                        self.size += key_size;
                        self.accumulate(CypherValue::Boolean(true))?;
                    }
                }
            } else {
                for value in incoming {
                    if self.first_sighting(&value)? {
                        self.accumulate(value)?;
                    }
                }
            }
            return Ok(());
        }
        match (&mut self.state, payload) {
            (State::Count(count), CypherValue::Integer(other)) => *count += other,
            (State::Sum(total), other) => *total = total.merge(total_from(other)?, false)?,
            (State::Average { total, count }, CypherValue::List(parts)) => {
                let [other_total, CypherValue::Integer(other_count)] = <[CypherValue; 2]>::try_from(parts).map_err(|_| malformed())? else {
                    return Err(malformed());
                };
                *total = total.merge_average(*count, total_from(other_total)?, other_count)?;
                *count += other_count;
            }
            (State::Extreme(_), CypherValue::List(values)) => {
                for value in values {
                    self.accumulate(value)?;
                }
            }
            (State::First(first), CypherValue::List(values)) => {
                if first.is_none() {
                    *first = values.into_iter().next();
                    self.size += first.as_ref().map_or(0, value_size);
                }
            }
            (State::Collect(items), CypherValue::List(values)) => {
                self.size += values.iter().map(value_size).sum::<usize>();
                items.extend(values);
            }
            _ => return Err(malformed()),
        }
        Ok(())
    }
}

fn total_from(value: CypherValue) -> Result<Total> {
    Ok(match value {
        CypherValue::Null => Total::Empty,
        CypherValue::Integer(value) => Total::Integer(value),
        CypherValue::Float(value) => Total::Float(value),
        CypherValue::Duration(DurationValue { months, days, nanos }) => Total::Duration { months, days, nanos },
        _ => return Err(DataFusionError::Internal("aggregate state has a non-numeric total".into())),
    })
}

/// Approximate in-memory bytes of a value.
pub(crate) fn value_size(value: &CypherValue) -> usize {
    size_of::<CypherValue>()
        + match value {
            CypherValue::String(text) | CypherValue::Decimal(text) => text.capacity(),
            CypherValue::Bytes(bytes) => bytes.capacity(),
            CypherValue::List(values) => {
                values.iter().map(value_size).sum::<usize>() + (values.capacity() - values.len()) * size_of::<CypherValue>()
            }
            CypherValue::Map(values) | CypherValue::Record(values) => map_size(values),
            CypherValue::NodeEntity(entity) => {
                entity.labels.capacity() * size_of::<String>()
                    + entity.labels.iter().map(String::capacity).sum::<usize>()
                    + map_size(&entity.properties)
            }
            CypherValue::Relationship(relationship) => relationship_size(relationship),
            CypherValue::RelationshipEntity(entity) => relationship_size(&entity.identity) + map_size(&entity.properties),
            CypherValue::Path(path) => {
                size_of_val(path.nodes())
                    + size_of_val(path.relationships())
                    + path
                        .relationships()
                        .iter()
                        .map(|relationship| identity_size(relationship.identity()))
                        .sum::<usize>()
            }
            CypherValue::DateTime(date_time) => date_time.timezone.as_ref().map_or(0, String::capacity),
            CypherValue::Extension(extension) => extension.type_name.capacity() + extension.payload.capacity(),
            CypherValue::Temporal(
                CypherTemporal::Date { text, .. }
                | CypherTemporal::LocalTime { text, .. }
                | CypherTemporal::ZonedTime { text, .. }
                | CypherTemporal::LocalDateTime { text, .. }
                | CypherTemporal::ZonedDateTime { text, .. }
                | CypherTemporal::Duration { text, .. },
            ) => text.capacity(),
            CypherValue::Null
            | CypherValue::Missing
            | CypherValue::Boolean(_)
            | CypherValue::Integer(_)
            | CypherValue::Float(_)
            | CypherValue::Node(_)
            | CypherValue::Date(_)
            | CypherValue::LocalTime(_)
            | CypherValue::Time(_)
            | CypherValue::LocalDateTime(_)
            | CypherValue::Duration(_)
            | CypherValue::Point(_) => 0,
        }
}

fn map_size(values: &MapValue) -> usize {
    values
        .iter()
        .map(|(key, value)| size_of::<String>() + key.capacity() + value_size(value))
        .sum()
}

fn relationship_size(relationship: &RelationshipRef) -> usize {
    relationship.relationship_type().len() + identity_size(relationship.identity())
}

fn identity_size(identity: &RelationshipIdentity) -> usize {
    match identity {
        RelationshipIdentity::Structural { relationship_type, .. } => relationship_type.capacity(),
        RelationshipIdentity::Identified(_) => 0,
    }
}

#[derive(Debug, Eq, Hash, PartialEq)]
struct CypherAggregate {
    kind: CypherAggregateKind,
    distinct: Option<CypherKey>,
}

impl AggregateUDFImpl for CypherAggregate {
    fn name(&self) -> &str {
        self.kind.function_name(self.distinct.is_some())
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: OnceLock<Signature> = OnceLock::new();
        SIGNATURE.get_or_init(|| Signature::any(1, Volatility::Immutable))
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(canonical_value_data_type())
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(CypherAccumulator(CypherAggregator::with_key(
            self.kind,
            self.distinct.clone(),
        ))))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format_state_name(args.name, "cypher_state"),
            DataType::Binary,
            false,
        ))])
    }
}

#[derive(Debug)]
struct CypherAccumulator(CypherAggregator);

impl Accumulator for CypherAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let [values] = values else {
            return Err(DataFusionError::Internal("a Cypher aggregate takes one argument".into()));
        };
        for row in 0..values.len() {
            self.0.update(decode_array_value(values, row)?)?;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let value = self.0.evaluate()?;
        let array = value_array(std::slice::from_ref(&value)).map_err(|error| DataFusionError::Execution(error.to_string()))?;
        ScalarValue::try_from_array(&array, 0)
    }

    fn size(&self) -> usize {
        self.0.size()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let bytes = encode_value(&self.0.state()).map_err(|error| DataFusionError::Execution(error.to_string()))?;
        Ok(vec![ScalarValue::Binary(Some(bytes))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let [states] = states else {
            return Err(DataFusionError::Internal("a Cypher aggregate has one state column".into()));
        };
        let states = downcast::<BinaryArray>(states.as_ref())?;
        for row in 0..states.len() {
            if states.is_null(row) {
                continue;
            }
            let state = decode_value(states.value(row)).map_err(|error| DataFusionError::Execution(error.to_string()))?;
            self.0.merge(state)?;
        }
        Ok(())
    }
}
