//! Graph counters as SlateDB merge operands. A counter is never written by
//! read-modify-write: a write merges an operand into the row and reads
//! nothing. There are two kinds:
//!
//! - **Sums.** Out-degrees, in-degrees and relationship counts. An operand is
//!   a signed delta, and the row's value is the sum of every delta since the
//!   last put.
//! - **High-water marks.** A cell's `last_relationship_id`. An operand is a
//!   value, and the row's value is the largest one seen, so the mark never
//!   moves backwards.
//!
//! The key says which kind a row is (see [`Fold::of`]). Stored values keep the
//! existing encoding: 8-byte big-endian `u64`. A delta is an `i64` in the same
//! encoding as two's complement. Wrapping addition and `max` are both
//! associative and commutative over that encoding, so SlateDB may fold a base
//! value and any number of operands in any grouping. It does group them:
//! `merge_batch` re-merges intermediate results on reads, flushes and
//! compactions.
//!
//! Every handle that reads a scope must carry [`merge_operator`], or it
//! cannot resolve a merged counter. That means the writer, every
//! `DbReader`, and the compactor inside the writer.

use crate::{GraphError, Result};
use slatedb::bytes::Bytes;
use slatedb::{DbTransaction, MergeOperator, MergeOperatorError};
use std::sync::Arc;

/// How a key's merge operands fold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fold {
    Sum,
    Max,
}

impl Fold {
    /// The fold for `key`. Every key that receives merge operands is a sum,
    /// except a cell's high-water mark.
    pub fn of(key: &[u8]) -> Self {
        if crate::keys::is_high_water_mark(key) {
            Self::Max
        } else {
            Self::Sum
        }
    }

    fn apply(self, folded: u64, word: u64) -> u64 {
        match self {
            Self::Sum => folded.wrapping_add(word),
            Self::Max => folded.max(word),
        }
    }
}

/// The scope's merge operator: sums add up, high-water marks keep their maximum.
#[derive(Debug, Default, Clone, Copy)]
pub struct CounterMerge;

impl MergeOperator for CounterMerge {
    fn merge(&self, key: &Bytes, existing_value: Option<Bytes>, value: Bytes) -> std::result::Result<Bytes, MergeOperatorError> {
        self.merge_batch(key, existing_value, std::slice::from_ref(&value))
    }

    fn merge_batch(
        &self,
        key: &Bytes,
        existing_value: Option<Bytes>,
        operands: &[Bytes],
    ) -> std::result::Result<Bytes, MergeOperatorError> {
        let fold = Fold::of(key);
        let folded = existing_value.iter().chain(operands).try_fold(0_u64, |folded, word| {
            Ok::<_, MergeOperatorError>(fold.apply(folded, decode_word(key, word)?))
        })?;
        Ok(Bytes::copy_from_slice(&folded.to_be_bytes()))
    }
}

/// The merge operator every scope handle opens with.
pub fn merge_operator() -> Arc<dyn MergeOperator + Send + Sync> {
    Arc::new(CounterMerge)
}

/// Adds `delta` to the counter at `key` when `txn` commits.
pub fn add_counter_txn(txn: &DbTransaction, key: &str, delta: i64) -> Result<()> {
    debug_assert_eq!(Fold::of(key.as_bytes()), Fold::Sum, "{key} is not a sum");
    merge_untracked(txn, key, delta.to_be_bytes())
}

/// Raises the high-water mark at `key` to at least `value` when `txn` commits.
pub fn raise_counter_txn(txn: &DbTransaction, key: &str, value: u64) -> Result<()> {
    debug_assert_eq!(Fold::of(key.as_bytes()), Fold::Max, "{key} is not a high-water mark");
    merge_untracked(txn, key, value.to_be_bytes())
}

/// A counter merge commutes with every other merge of its key, so two
/// transactions that both change a counter do not conflict: the key is left
/// out of the write set SlateDB checks. A transaction that decides something
/// from a counter's value still tracks its read, but a concurrent change to
/// the counter does not conflict with it, so such a read is a snapshot value,
/// not a guarantee at commit.
fn merge_untracked(txn: &DbTransaction, key: &str, operand: [u8; 8]) -> Result<()> {
    txn.merge(key.as_bytes(), operand)?;
    txn.unmark_write([key.as_bytes()])?;
    Ok(())
}

/// Adds `by` to the counter at `key` when `txn` commits.
pub fn increment_counter_txn(txn: &DbTransaction, key: &str, by: u64) -> Result<()> {
    add_counter_txn(txn, key, magnitude(key, by)?)
}

/// Subtracts `by` from the counter at `key` when `txn` commits.
pub fn decrement_counter_txn(txn: &DbTransaction, key: &str, by: u64) -> Result<()> {
    add_counter_txn(txn, key, -magnitude(key, by)?)
}

fn magnitude(key: &str, by: u64) -> Result<i64> {
    i64::try_from(by).map_err(|_| GraphError::CorruptValue {
        key: key.to_string(),
        reason: format!("counter change {by} does not fit a delta"),
    })
}

/// A counter's value. A sum is clamped at zero, as the read-modify-write
/// code it replaces did with `saturating_sub`: a sum that went below zero
/// reads as empty. A high-water mark is never a delta, so it reads unsigned.
pub fn decode_counter(key: &str, value: &[u8]) -> Result<u64> {
    let word = <[u8; 8]>::try_from(value).map_err(|_| GraphError::CorruptValue {
        key: key.to_string(),
        reason: format!("expected an 8-byte counter, got {} bytes", value.len()),
    })?;
    Ok(match Fold::of(key.as_bytes()) {
        Fold::Sum => u64::try_from(i64::from_be_bytes(word)).unwrap_or(0),
        Fold::Max => u64::from_be_bytes(word),
    })
}

fn decode_word(key: &Bytes, word: &Bytes) -> std::result::Result<u64, MergeOperatorError> {
    <[u8; 8]>::try_from(word.as_ref())
        .map(u64::from_be_bytes)
        .map_err(|_| MergeOperatorError::Callback {
            message: format!(
                "counter {} has a {}-byte operand, expected 8",
                String::from_utf8_lossy(key),
                word.len()
            ),
        })
}
