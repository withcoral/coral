//! Disk-backed compilation cache for [`super::LazyTestCompiler`].
//!
//! `cargo nextest` runs each test in its own subprocess, so an in-memory
//! compiler still pays V8 + TypeScript startup (~180 ms) in every test that
//! compiles a snippet. Caching deterministic compiler answers in `$TMPDIR`
//! keyed by a fingerprint of `coral-v8`'s compiler sources and the canonical
//! wire encoding of the request lets subsequent test processes reuse identical
//! compilations in under a millisecond without booting V8.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use coral_v8::{
    AnalyzedSource, AuthoredToolCompilation, BuiltinTools, CompiledProgram, CoralDeclarations,
    LinkedToolSource, SourceReferences,
};
use prost::Message as _;
use sha2::{Digest as _, Sha256};

use crate::compile_wire::{self, Read, Takes};
use crate::wire::v1::{self as wire, Compile, Compiled};
use crate::{AnalysisError, CompileError};

/// Only calls with at least this much time remaining consult the disk cache,
/// so tests with tight compilation deadlines always run real V8 timing.
pub(super) const MIN_CACHED_TIME_LEFT: Duration = Duration::from_secs(1);

const FORMAT_TAG: &[u8] = b"coral-test-compile-cache-v2\0";
static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Returns a cached `analyze` answer for `sources`, if present and valid.
pub(super) fn get_analyze(
    sources: &[AnalyzedSource],
) -> Option<Result<Vec<SourceReferences>, AnalysisError>> {
    let call = compile_wire::analyze_call(sources);
    let takes = Takes::of(&call);
    match read_cached(&call, takes)? {
        Read::Analyzed(found) => Some(Ok(found)),
        Read::AnalysisFailure(error) => Some(Err(error)),
        _ => None,
    }
}

/// Stores a deterministic `analyze` answer for `sources`.
pub(super) fn put_analyze(
    sources: &[AnalyzedSource],
    result: &Result<Vec<SourceReferences>, AnalysisError>,
) {
    let read = match result {
        Ok(found) => Read::Analyzed(found.clone()),
        Err(error) if matches!(error.error, CompileError::Diagnostics(_)) => {
            Read::AnalysisFailure(error.clone())
        }
        Err(_) => return,
    };
    write_cached(&compile_wire::analyze_call(sources), read);
}

/// Stores a deterministic `compile` answer (unchecked compilations only).
///
/// Checked compilations (`callable.is_some()`) are intentionally excluded
/// because the compiler skips unknown-Tool validation when `time_left` falls
/// within its 1 s reserve, so caching them could let a short-deadline compile
/// poison a longer-deadline checked compile.
pub(super) fn get_compile(
    source: &str,
    linked_tools: &[LinkedToolSource],
    builtin_tools: &BuiltinTools,
    callable: Option<&[String]>,
) -> Option<Result<CompiledProgram, CompileError>> {
    if callable.is_some() {
        return None;
    }
    let call = compile_wire::compile_call(source, linked_tools, builtin_tools, None);
    let takes = Takes::of(&call);
    match read_cached(&call, takes)? {
        Read::Package(program) => Some(Ok(program)),
        Read::Failure(error) => Some(Err(error)),
        _ => None,
    }
}

/// Stores a deterministic `compile` answer (unchecked compilations only).
pub(super) fn put_compile(
    source: &str,
    linked_tools: &[LinkedToolSource],
    builtin_tools: &BuiltinTools,
    callable: Option<&[String]>,
    result: &Result<CompiledProgram, CompileError>,
) {
    if callable.is_some() {
        return;
    }
    let read = match result {
        Ok(program) => Read::Package(program.clone()),
        Err(error @ CompileError::Diagnostics(_)) => Read::Failure(error.clone()),
        Err(_) => return,
    };
    write_cached(
        &compile_wire::compile_call(source, linked_tools, builtin_tools, None),
        read,
    );
}

/// Returns a cached `prepare` answer, if present and valid.
pub(super) fn get_prepare(
    source: &str,
    builtin_tools: &BuiltinTools,
    declarations: Option<&CoralDeclarations>,
) -> Option<Result<AuthoredToolCompilation, CompileError>> {
    let call = compile_wire::prepare_call(source, builtin_tools, declarations);
    let takes = Takes::of(&call);
    match read_cached(&call, takes)? {
        Read::Prepared(prepared) => Some(Ok(prepared)),
        Read::Failure(error) => Some(Err(error)),
        _ => None,
    }
}

/// Stores a deterministic `prepare` answer.
pub(super) fn put_prepare(
    source: &str,
    builtin_tools: &BuiltinTools,
    declarations: Option<&CoralDeclarations>,
    result: &Result<AuthoredToolCompilation, CompileError>,
) {
    let read = match result {
        Ok(prepared) => Read::Prepared(prepared.clone()),
        Err(error @ CompileError::Diagnostics(_)) => Read::Failure(error.clone()),
        Err(_) => return,
    };
    write_cached(
        &compile_wire::prepare_call(source, builtin_tools, declarations),
        read,
    );
}

fn read_cached(call: &wire::compile::Call, takes: Takes) -> Option<Read> {
    let path = entry_path(call)?;
    let bytes = std::fs::read(&path).ok()?;
    let compiled = Compiled::decode(bytes.as_slice()).ok()?;
    let read = Read::answer(compiled.answer?).ok()?;
    read.answers(takes).then_some(read)
}

fn write_cached(call: &wire::compile::Call, read: Read) {
    let Some(path) = entry_path(call) else {
        return;
    };
    let Some(dir) = path.parent() else {
        return;
    };
    let bytes = Compiled {
        number: 0,
        answer: Some(read.into_answer()),
    }
    .encode_to_vec();
    let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp = dir.join(format!(".tmp-{}-{seq}.bin", std::process::id()));
    if std::fs::write(&tmp, &bytes).is_err() {
        let _ignored = std::fs::remove_file(&tmp);
        return;
    }
    if std::fs::rename(&tmp, &path).is_err() {
        let _ignored = std::fs::remove_file(&tmp);
    }
}

fn entry_path(call: &wire::compile::Call) -> Option<PathBuf> {
    let fingerprint = compiler_fingerprint()?;
    let dir = private_cache_dir()?;
    let request = Compile {
        number: 0,
        time_left_ms: 0,
        call: Some(call.clone()),
    }
    .encode_to_vec();
    let mut hasher = Sha256::new();
    hasher.update(FORMAT_TAG);
    hasher.update(fingerprint);
    hasher.update(&request);
    let digest: [u8; 32] = hasher.finalize().into();
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        hex.push(hex_nibble(byte >> 4));
        hex.push(hex_nibble(byte & 0x0f));
    }
    Some(dir.join(format!("v1-{hex}.bin")))
}

/// Returns a private per-user cache directory (`0o700` on Unix), refusing any
/// shared or differently-owned directory so test caching never fails or leaks
/// across users in a shared `$TMPDIR`.
fn private_cache_dir() -> Option<PathBuf> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _, PermissionsExt as _};

        let uid = rustix::process::getuid().as_raw();
        let dir = std::env::temp_dir().join(format!("coral-test-compile-cache-{uid}"));
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder.create(&dir).ok()?;
        let meta = std::fs::symlink_metadata(&dir).ok()?;
        if !meta.file_type().is_dir() || meta.uid() != uid {
            return None;
        }
        if meta.permissions().mode() & 0o077 != 0 {
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).ok()?;
        }
        Some(dir)
    }
    #[cfg(not(unix))]
    {
        let dir = std::env::temp_dir().join("coral-test-compile-cache");
        std::fs::create_dir_all(&dir).ok()?;
        Some(dir)
    }
}

const fn hex_nibble(nibble: u8) -> char {
    match nibble {
        0..=9 => (b'0' + nibble) as char,
        _ => (b'a' + (nibble - 10)) as char,
    }
}

/// Fingerprints `coral-v8`'s compiler sources and vendored TypeScript bundle
/// along with `coral-run-executor`'s adapter sources (by file content) once per
/// test process so any edit to compiler or adapter logic invalidates cached
/// entries automatically.
fn compiler_fingerprint() -> Option<[u8; 32]> {
    static FINGERPRINT: OnceLock<Option<[u8; 32]>> = OnceLock::new();
    *FINGERPRINT.get_or_init(compute_compiler_fingerprint)
}

fn compute_compiler_fingerprint() -> Option<[u8; 32]> {
    let executor_root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let workspace_crates = executor_root.parent()?;
    let v8_root = workspace_crates.join("coral-v8");
    let mut files = Vec::new();
    collect_files(&v8_root.join("src"), &mut files)?;
    collect_files(&v8_root.join("vendor"), &mut files)?;
    collect_files(&executor_root.join("src"), &mut files)?;
    if files.is_empty() {
        return None;
    }
    files.sort();
    let mut hasher = Sha256::new();
    hasher.update(FORMAT_TAG);
    hasher.update(env!("CARGO_PKG_VERSION").as_bytes());
    for file in files {
        let rel = file.strip_prefix(workspace_crates).ok()?;
        let bytes = std::fs::read(&file).ok()?;
        let rel_bytes = rel.as_os_str().as_encoded_bytes();
        hasher.update((rel_bytes.len() as u64).to_le_bytes());
        hasher.update(rel_bytes);
        hasher.update((bytes.len() as u64).to_le_bytes());
        hasher.update(&bytes);
    }
    Some(hasher.finalize().into())
}

fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) -> Option<()> {
    let entries = std::fs::read_dir(dir).ok()?;
    for entry in entries {
        let entry = entry.ok()?;
        let path = entry.path();
        let file_type = entry.file_type().ok()?;
        if file_type.is_dir() {
            collect_files(&path, out)?;
        } else if file_type.is_file() {
            out.push(path);
        }
    }
    Some(())
}
