//! The anonymous usage report the SelfGraph Python and TypeScript SDKs send,
//! and the receiver's check of it.
//!
//! A report holds the SDK's build, call counts by operation and duration
//! bucket, and error counts by code. The fixed vocabularies are enforced as
//! the body is parsed, so a value outside them is refused like a malformed
//! body; [`validate`] bounds the rest.

use std::collections::BTreeMap;

use hydradb_usage_report::report::Invalid;
use serde::{Deserialize, Serialize};

pub const SCHEMA_VERSION: u32 = 1;

/// The receiver's body limit, and the gateway's in front of it.
pub const MAX_REPORT_BYTES: usize = 16 * 1024;

const MAX_VERSION_BYTES: usize = 64;
const MAX_ERROR_CODE_BYTES: usize = 64;
const MAX_ERROR_CODES: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SelfGraphUsageReport {
    pub schema_version: u32,
    pub sdk: Sdk,
    /// The SelfGraph package version.
    pub version: String,
    pub os: Os,
    pub arch: Arch,
    /// Calls by duration: up to 10 ms, 10 to 100 ms, 100 to 1000 ms, and over
    /// 1000 ms.
    pub operations: BTreeMap<Operation, [u64; 4]>,
    /// Failed calls by error code.
    pub errors: BTreeMap<String, u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Sdk {
    Python,
    Typescript,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Os {
    Linux,
    Darwin,
    Win32,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Arch {
    X64,
    Arm64,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Operation {
    #[serde(rename = "retrieve")]
    Retrieve,
    #[serde(rename = "search")]
    Search,
    #[serde(rename = "neighbors")]
    Neighbors,
    #[serde(rename = "find_path")]
    FindPath,
    #[serde(rename = "insert.text")]
    InsertText,
    #[serde(rename = "insert.facts")]
    InsertFacts,
    #[serde(rename = "insert.sync")]
    InsertSync,
    #[serde(rename = "code.index")]
    CodeIndex,
}

/// The receiver's check: the schema version, a short printable version, and a
/// bounded set of snake_case error codes.
pub fn validate(report: &SelfGraphUsageReport) -> Result<(), Invalid> {
    if report.schema_version != SCHEMA_VERSION {
        return Err(Invalid("unsupported schema_version"));
    }
    if report.version.is_empty() || report.version.len() > MAX_VERSION_BYTES || !report.version.bytes().all(|byte| byte.is_ascii_graphic())
    {
        return Err(Invalid("version must be short printable ASCII without spaces"));
    }
    if report.errors.len() > MAX_ERROR_CODES || !report.errors.keys().all(|code| is_error_code(code)) {
        return Err(Invalid("errors must be a few snake_case codes"));
    }
    Ok(())
}

/// Lowercase snake_case starting with a letter, as in `not_found`.
fn is_error_code(value: &str) -> bool {
    let mut bytes = value.bytes();
    value.len() <= MAX_ERROR_CODE_BYTES
        && bytes.next().is_some_and(|first| first.is_ascii_lowercase())
        && bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) const SAMPLE: &str = r#"{"schema_version":1,"sdk":"python","version":"0.3.0","os":"linux","arch":"x64","operations":{"retrieve":[3,1,0,0]},"errors":{"not_found":1}}"#;

    fn sample() -> SelfGraphUsageReport {
        serde_json::from_str(SAMPLE).unwrap()
    }

    fn with(field: &str, value: serde_json::Value) -> Result<SelfGraphUsageReport, serde_json::Error> {
        let mut body: serde_json::Value = serde_json::from_str(SAMPLE).unwrap();
        body[field] = value;
        serde_json::from_value(body)
    }

    #[test]
    fn the_sample_parses_and_passes() {
        let report = sample();
        assert_eq!(report.sdk, Sdk::Python);
        assert_eq!(report.operations[&Operation::Retrieve], [3, 1, 0, 0]);
        assert_eq!(validate(&report), Ok(()));
    }

    #[test]
    fn every_vocabulary_value_parses() {
        for sdk in ["python", "typescript"] {
            with("sdk", sdk.into()).unwrap();
        }
        for os in ["linux", "darwin", "win32", "other"] {
            with("os", os.into()).unwrap();
        }
        for arch in ["x64", "arm64", "other"] {
            with("arch", arch.into()).unwrap();
        }
        let operations = serde_json::json!({
            "retrieve": [0, 0, 0, 0], "search": [0, 0, 0, 0], "neighbors": [0, 0, 0, 0], "find_path": [0, 0, 0, 0],
            "insert.text": [0, 0, 0, 0], "insert.facts": [0, 0, 0, 0], "insert.sync": [0, 0, 0, 0],
            "code.index": [0, 0, 0, 0],
        });
        assert_eq!(with("operations", operations).unwrap().operations.len(), 8);
    }

    #[test]
    fn values_outside_the_vocabularies_do_not_parse() {
        for (field, value) in [
            ("sdk", "rust".into()),
            ("os", "macos".into()),
            ("arch", "x86_64".into()),
            ("operations", serde_json::json!({"delete": [0, 0, 0, 0]})),
            ("operations", serde_json::json!({"retrieve": [0, 0, 0]})),
            ("operations", serde_json::json!({"retrieve": [0, 0, 0, 0, 0]})),
            ("operations", serde_json::json!({"retrieve": [-1, 0, 0, 0]})),
            ("operations", serde_json::json!({"retrieve": [0.5, 0, 0, 0]})),
            ("errors", serde_json::json!({"not_found": -1})),
            ("schema_version", serde_json::json!(-1)),
            ("unknown", serde_json::json!(1)),
        ] {
            assert!(with(field, value.clone()).is_err(), "{field} = {value}");
        }
    }

    #[test]
    fn validate_refuses_each_bad_field() {
        let refused = |field: &str, value: serde_json::Value| validate(&with(field, value).unwrap()).is_err();
        assert!(refused("schema_version", 2.into()));
        assert!(refused("version", "".into()));
        assert!(refused("version", "0.3.0 beta".into()));
        assert!(refused("version", "0.3.0\u{e9}".into()));
        assert!(refused("version", "1".repeat(MAX_VERSION_BYTES + 1).into()));
        assert!(!refused("version", "1".repeat(MAX_VERSION_BYTES).into()));
        for code in ["NotFound", "not-found", "_x", "1x", "not found", ""] {
            assert!(refused("errors", serde_json::json!({ code: 1 })), "{code:?}");
        }
        assert!(refused("errors", serde_json::json!({ "x".repeat(MAX_ERROR_CODE_BYTES + 1): 1 })));
        assert!(!refused("errors", serde_json::json!({ "x".repeat(MAX_ERROR_CODE_BYTES): 1 })));
        let codes = |count: usize| (0..count).map(|i| (format!("e{i}"), 1.into())).collect::<serde_json::Map<_, _>>();
        assert!(refused("errors", codes(MAX_ERROR_CODES + 1).into()));
        assert!(!refused("errors", codes(MAX_ERROR_CODES).into()));
    }
}
