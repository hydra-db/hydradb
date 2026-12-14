use std::cmp::Ordering;

use hydradb_cypher_numeric::ExactInteger;

use crate::{Decimal, EngineError, EngineResult, GqlStatus, ScalarValue};

/// An ordered predicate distinguishes null/incomparable values from numeric NaN.
/// The former is unknown; the latter makes every scalar ordered predicate false.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PredicateOrdering {
    Unknown,
    Unordered,
    Ordered(Ordering),
}

impl PredicateOrdering {
    pub(crate) fn test(self, predicate: impl FnOnce(Ordering) -> bool) -> Option<bool> {
        match self {
            Self::Unknown => None,
            Self::Unordered => Some(false),
            Self::Ordered(ordering) => Some(predicate(ordering)),
        }
    }

    pub(crate) fn ordering(self) -> Option<Ordering> {
        match self {
            Self::Ordered(ordering) => Some(ordering),
            Self::Unknown | Self::Unordered => None,
        }
    }
}

impl From<Option<Ordering>> for PredicateOrdering {
    fn from(value: Option<Ordering>) -> Self {
        value.map_or(Self::Unknown, Self::Ordered)
    }
}

/// A borrowed scalar with a parsed numeric representation, never a float spelling.
/// Null and lists are handled before constructing this leaf view.
#[derive(Clone, Copy, Debug)]
enum ComparableScalar<'a> {
    Boolean(bool),
    Integer(i128),
    Float(f64),
    Decimal(Decimal),
    String(&'a str),
    Bytes(&'a [u8]),
    Date(i32),
}

impl ComparableScalar<'_> {
    fn is_number(self) -> bool {
        matches!(self, Self::Integer(_) | Self::Float(_) | Self::Decimal(_))
    }
}

impl PartialEq for ComparableScalar<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.partial_cmp(other) == Some(Ordering::Equal)
    }
}

impl PartialOrd for ComparableScalar<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        use ComparableScalar as V;
        match (*self, *other) {
            (V::Integer(left), V::Integer(right)) => left.partial_cmp(&right),
            (V::Float(left), V::Float(right)) => left.partial_cmp(&right),
            (V::Integer(left), V::Float(right)) => ExactInteger(left).partial_cmp(&right),
            (V::Float(left), V::Integer(right)) => ExactInteger(right).partial_cmp(&left).map(Ordering::reverse),
            (V::Decimal(left), V::Decimal(right)) => left.partial_cmp(&right),
            (V::Integer(left), V::Decimal(right)) => Some(right.cmp_integer(left).reverse()),
            (V::Decimal(left), V::Integer(right)) => Some(left.cmp_integer(right)),
            (V::Float(left), V::Decimal(right)) => right.cmp_f64(left).map(Ordering::reverse),
            (V::Decimal(left), V::Float(right)) => left.cmp_f64(right),
            (V::Boolean(left), V::Boolean(right)) => left.partial_cmp(&right),
            (V::String(left), V::String(right)) => left.partial_cmp(right),
            (V::Bytes(left), V::Bytes(right)) => left.partial_cmp(right),
            (V::Date(left), V::Date(right)) => left.partial_cmp(&right),
            _ => None,
        }
    }
}

impl ScalarValue {
    pub(crate) fn predicate_cmp(&self, other: &Self) -> EngineResult<PredicateOrdering> {
        if let (Self::List(left), Self::List(right)) = (self, other) {
            for (left, right) in left.iter().zip(right) {
                match left.predicate_cmp(right)? {
                    PredicateOrdering::Ordered(Ordering::Equal) => {}
                    PredicateOrdering::Ordered(ordering) => return Ok(PredicateOrdering::Ordered(ordering)),
                    PredicateOrdering::Unknown | PredicateOrdering::Unordered => return Ok(PredicateOrdering::Unknown),
                }
            }
            return Ok(PredicateOrdering::Ordered(left.len().cmp(&right.len())));
        }
        let (Some(left), Some(right)) = (self.comparable_scalar()?, other.comparable_scalar()?) else {
            return Ok(PredicateOrdering::Unknown);
        };
        Ok(match left.partial_cmp(&right) {
            Some(ordering) => PredicateOrdering::Ordered(ordering),
            None if left.is_number() && right.is_number() => PredicateOrdering::Unordered,
            None => PredicateOrdering::Unknown,
        })
    }

    fn comparable_scalar(&self) -> EngineResult<Option<ComparableScalar<'_>>> {
        Ok(Some(match self {
            Self::Null | Self::List(_) => return Ok(None),
            Self::Boolean(value) => ComparableScalar::Boolean(*value),
            Self::Integer(value) => ComparableScalar::Integer(*value),
            Self::Float(spelling) => ComparableScalar::Float(parse_float(spelling)?),
            Self::Decimal(value) => ComparableScalar::Decimal(*value),
            Self::String(value) => ComparableScalar::String(value),
            Self::Bytes(value) => ComparableScalar::Bytes(value),
            Self::Date(value) => ComparableScalar::Date(*value),
        }))
    }
}

pub(crate) fn parse_float(spelling: &str) -> EngineResult<f64> {
    spelling
        .parse()
        .map_err(|error| EngineError::data(GqlStatus::INVALID_VALUE_TYPE, format!("invalid float value {spelling:?}: {error}")))
}
