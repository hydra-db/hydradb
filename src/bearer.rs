//! Constant-time comparison for bearer tokens.
//!
//! Both consumers — the node's mutating control routes and the indexer's wake
//! endpoint — used to compare the raw token bytes with [`subtle`]'s `ct_eq`,
//! which short-circuits on a length mismatch and so leaks the configured
//! token's length through timing. Hashing both sides first gives every
//! comparison two equal-length inputs.

use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

/// Whether `left` and `right` are equal, without leaking their lengths.
///
/// Both inputs are hashed with SHA-256 first, so the comparison always runs
/// over two 32-byte digests. The digest lengths are fixed and the byte
/// comparison never exits early, which means the length of either secret
/// cannot be inferred from how long the comparison takes.
///
/// Public only so the two binaries under `src/bin/` — separate crates from
/// this library — can share one implementation. It is not part of the API.
#[doc(hidden)]
pub fn constant_time_secret_eq(left: &str, right: &str) -> bool {
    let left = Sha256::digest(left.as_bytes());
    let right = Sha256::digest(right.as_bytes());
    left.as_slice().ct_eq(right.as_slice()).into()
}

#[cfg(test)]
mod tests {
    use super::constant_time_secret_eq;

    #[test]
    fn equal_secrets_compare_equal() {
        assert!(constant_time_secret_eq("s3cret-token", "s3cret-token"));
    }

    #[test]
    fn different_secrets_compare_unequal() {
        assert!(!constant_time_secret_eq("s3cret-token", "s3cret-tokeN"));
    }

    #[test]
    fn different_lengths_compare_unequal() {
        assert!(!constant_time_secret_eq("s3cret", "s3cret-token"));
        assert!(!constant_time_secret_eq("s3cret-token", "s3cret"));
    }

    #[test]
    fn empty_strings_compare_equal() {
        assert!(constant_time_secret_eq("", ""));
        assert!(!constant_time_secret_eq("", "not-empty"));
        assert!(!constant_time_secret_eq("not-empty", ""));
    }
}
