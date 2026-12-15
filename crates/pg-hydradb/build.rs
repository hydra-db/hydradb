//! Build script for `pg-hydradb`.
//!
//! Stamps the commit into `PG_HYDRADB_VERSION`, which the usage report sends as
//! `build.extension_version`. `CARGO_PKG_VERSION` alone reads `0.1.0` for every
//! build ever shipped, so it cannot tell two releases apart.
//!
//! The format matches `hydradb_telemetry::BuildInfo::version_string`
//! (`crates/telemetry/build.rs`): `0.1.0+<12-char sha>`, with `.dirty` appended
//! for a modified tree, and bare `0.1.0` when no commit resolves. This crate is
//! its own workspace and does not depend on `hydradb-telemetry`, hence the copy.
//! Every variant passes the receiver's `is_build_word` check (≤ 32 characters
//! of `[A-Za-z0-9._+-]`).
//!
//! Resolution order, first hit wins: the `GIT_SHA` environment variable (image
//! builds exclude `.git`), then `git`, then none.

use std::process::Command;

const SHORT_SHA_LEN: usize = 12;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=GIT_SHA");
    watch_git_head();

    let package = std::env::var("CARGO_PKG_VERSION").unwrap_or_default();
    let sha = match std::env::var("GIT_SHA") {
        Ok(value) if !value.trim().is_empty() => Some(value.trim().to_string()),
        _ => git(&["rev-parse", "HEAD"]),
    };
    let version = match sha.filter(|sha| sha.len() >= SHORT_SHA_LEN && sha.bytes().all(|b| b.is_ascii_hexdigit())) {
        Some(sha) => {
            let dirty = if is_dirty() { ".dirty" } else { "" };
            format!("{package}+{}{dirty}", &sha[..SHORT_SHA_LEN])
        }
        None => package,
    };
    println!("cargo:rustc-env=PG_HYDRADB_VERSION={version}");
}

/// Re-run when the checked-out commit changes. Silent outside a repository, so
/// cargo does not re-run the script on every build for a path that is missing.
fn watch_git_head() {
    // `HEAD` itself, plus the branch ref it points at so a commit on the
    // current branch is seen even though `HEAD` keeps naming the same ref, plus
    // `packed-refs` for a ref that is packed rather than loose.
    let mut names = vec!["HEAD".to_string(), "packed-refs".to_string()];
    if let Some(reference) = git(&["symbolic-ref", "--quiet", "HEAD"]) {
        names.push(reference);
    }
    // Each path is resolved with `--git-path`, never joined onto
    // `--absolute-git-dir`: in a linked worktree that is
    // `.git/worktrees/<name>/`, which holds `HEAD` but not branch refs or
    // `packed-refs` (those live in the common `.git/`). Joining there watched
    // two paths that never exist, so a commit in a worktree left the old sha
    // stamped until something else forced a rebuild.
    for name in &names {
        let Some(path) = git(&["rev-parse", "--path-format=absolute", "--git-path", name]) else {
            continue;
        };
        if std::path::Path::new(&path).is_file() {
            println!("cargo:rerun-if-changed={path}");
        }
    }
}

/// Like the telemetry crate, the dirty flag is a snapshot from the last time
/// this script ran; released builds come from a clean CI checkout.
fn is_dirty() -> bool {
    git(&["status", "--porcelain", "--untracked-files=no"]).is_some_and(|out| !out.is_empty())
}

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let value = String::from_utf8(output.stdout).ok()?.trim().to_string();
    (!value.is_empty()).then_some(value)
}
