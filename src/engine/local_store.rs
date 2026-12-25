//! Conditional updates (`PutMode::Update`) for the local directory store.
//!
//! `object_store`'s `LocalFileSystem` implements `PutMode::Create` (a hard
//! link) but answers `PutMode::Update` with `NotImplemented`. The writer lease,
//! the scope directory and the index and statistics publications all
//! compare-and-swap through `PutMode::Update`, so with `CLOUD_PROVIDER=local`
//! a node that restarts over a lease its killed predecessor left behind could
//! never take the lease over, and every write failed until the store was
//! deleted (#318).
//!
//! [`LocalConditionalStore`] does the update itself, in the same steps
//! `LocalFileSystem` uses for an overwrite: it reads the object's current ETag,
//! compares it with the expected one, writes the new bytes to a staging file
//! next to the object and renames that file over the object. All of it runs in
//! one blocking task under two locks: a mutex for the tasks of this process, and
//! on Unix an exclusive `flock` on the store's root directory for other
//! processes that share the directory. A blocking task is never cancelled, not
//! by a caller that stops waiting and not by a runtime that shuts down, so both
//! locks are held until the rename is done. If the directory cannot be locked,
//! the update fails rather than run unprotected.
//!
//! Only conditional updates take the locks. An unconditional put, a create, a
//! delete or a rename of the same object is not ordered against them, so do not
//! mix the two on one object. No caller does: each object that is updated
//! conditionally (writer leases, scope sequence records, index manifests,
//! publication control records) is only ever created or conditionally updated.
//! Locking every write instead would serialize all of SlateDB's writes.

use std::fs::{File, Metadata, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use slatedb::object_store::local::LocalFileSystem;
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMode, PutMultipartOptions,
    PutOptions, PutPayload, PutResult, RenameOptions, Result,
};
use tokio::sync::Mutex;

const STORE: &str = "LocalConditionalStore";

#[derive(Debug)]
pub(crate) struct LocalConditionalStore {
    inner: Arc<dyn ObjectStore>,
    root: PathBuf,
    update: Arc<Mutex<()>>,
    /// A directory where the blocking task stops after the ETag check, before
    /// it writes the staging file; see [`tests::wait_at_gate`]. Tests use it to
    /// hold an update back, as a slow disk would.
    #[cfg(test)]
    write_gate: Option<PathBuf>,
}

impl LocalConditionalStore {
    /// `inner` must be a `LocalFileSystem` rooted at `root`.
    pub(crate) fn new(inner: Arc<dyn ObjectStore>, root: impl Into<PathBuf>) -> Self {
        Self {
            inner,
            root: root.into(),
            update: Arc::new(Mutex::new(())),
            #[cfg(test)]
            write_gate: None,
        }
    }

    async fn update(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        let PutMode::Update(expected) = &opts.mode else {
            unreachable!("only PutMode::Update is routed here");
        };
        let Some(expected) = expected.e_tag.clone() else {
            return Err(precondition(location, "an update needs the ETag it expects"));
        };
        if !opts.attributes.is_empty() {
            return Err(Error::NotImplemented {
                operation: "`put_opts` with mode `PutMode::Update` and `opts.attributes` specified".into(),
                implementer: self.to_string(),
            });
        }
        // Waiting for the mutex does not hold a blocking thread. The guard then
        // moves into the blocking task, so it is released only when that task ends.
        let process = Arc::clone(&self.update).lock_owned().await;
        let (root, location) = (self.root.clone(), location.clone());
        #[cfg(test)]
        let write_gate = self.write_gate.clone();
        let task = tokio::task::spawn_blocking(move || {
            let _process = process;
            let _processes = lock_directory(&root)?;
            let path = LocalFileSystem::new_with_prefix(&root)?.path_to_filesystem(&location)?;
            let current = match std::fs::metadata(&path) {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == ErrorKind::NotFound => {
                    return Err(precondition(&location, "the object to update does not exist"))
                }
                Err(error) => return Err(generic(format!("cannot read the metadata of {}: {error}", path.display()))),
            };
            if e_tag(&current) != expected {
                return Err(precondition(&location, "the object changed since it was read"));
            }
            #[cfg(test)]
            if let Some(gate) = &write_gate {
                tests::wait_at_gate(gate);
            }
            let e_tag = overwrite(&path, &payload)?;
            Ok(PutResult {
                e_tag: Some(e_tag),
                version: None,
                extensions: Default::default(),
            })
        });
        match task.await {
            Ok(result) => result,
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(error) => Err(Error::Generic {
                store: STORE,
                source: Box::new(error),
            }),
        }
    }
}

/// Replaces the file at `path` the way `LocalFileSystem` does for
/// `PutMode::Overwrite`: it writes a staging file `{path}#{n}` in the same
/// directory and renames it over `path`. `LocalFileSystem` does not list
/// `#{n}` files, so a staging file left by a crash stays invisible. Returns the
/// new ETag.
fn overwrite(path: &std::path::Path, payload: &PutPayload) -> Result<String> {
    let (mut file, staging) = staging_file(path)?;
    let written = payload
        .iter()
        .try_for_each(|bytes| file.write_all(bytes))
        .and_then(|()| file.metadata())
        .and_then(|metadata| {
            // Rename keeps the inode and the modification time, so this is the
            // ETag that `head` returns for the object once it is renamed.
            let e_tag = e_tag(&metadata);
            drop(file);
            std::fs::rename(&staging, path)?;
            Ok(e_tag)
        });
    written.map_err(|error| {
        let _ = std::fs::remove_file(&staging);
        generic(format!("cannot write {}: {error}", path.display()))
    })
}

/// Creates a new staging file `{path}#{n}` with the first free `n`, as
/// `LocalFileSystem` does. The object exists, so its directory does too.
fn staging_file(path: &std::path::Path) -> Result<(File, PathBuf)> {
    for n in 1u64.. {
        let mut staging = path.as_os_str().to_owned();
        staging.push(format!("#{n}"));
        let staging = PathBuf::from(staging);
        match OpenOptions::new().read(true).write(true).create_new(true).open(&staging) {
            Ok(file) => return Ok((file, staging)),
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            Err(error) => return Err(generic(format!("cannot create {}: {error}", staging.display()))),
        }
    }
    unreachable!("the staging file numbers are not exhausted")
}

/// The ETag `LocalFileSystem` gives a file. Callers compare it with the ETags
/// that `head` and `get` return, so the format must stay the same:
/// `"{inode:x}-{mtime_micros:x}-{size:x}"`, with inode 0 where there is none.
fn e_tag(metadata: &Metadata) -> String {
    #[cfg(unix)]
    let inode = std::os::unix::fs::MetadataExt::ino(metadata);
    #[cfg(not(unix))]
    let inode = 0u64;
    let size = metadata.len();
    let mtime = metadata
        .modified()
        .ok()
        .and_then(|mtime| mtime.duration_since(SystemTime::UNIX_EPOCH).ok())
        .unwrap_or_default()
        .as_micros();
    format!("\"{inode:x}-{mtime:x}-{size:x}\"")
}

fn precondition(location: &Path, reason: &str) -> Error {
    Error::Precondition {
        path: location.to_string(),
        source: reason.to_string().into(),
    }
}

fn generic(message: String) -> Error {
    Error::Generic {
        store: STORE,
        source: message.into(),
    }
}

/// Takes an exclusive `flock` on `root` and holds it until the returned file is
/// dropped. It blocks, so call it on a blocking thread. If the directory cannot
/// be locked (a file system without `flock`, or a platform without directory
/// handles), the update fails: without the lock, two processes on this
/// directory could both pass the same ETag check.
fn lock_directory(root: &std::path::Path) -> Result<File> {
    let locked = File::open(root).and_then(|directory| directory.lock().map(|()| directory));
    locked.map_err(|error| generic(format!("cannot lock the local store directory for a conditional update: {error}")))
}

impl std::fmt::Display for LocalConditionalStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LocalConditionalStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for LocalConditionalStore {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        if matches!(opts.mode, PutMode::Update(_)) {
            return self.update(location, payload, opts).await;
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[std::ops::Range<u64>]) -> Result<Vec<Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(&self, locations: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use slatedb::object_store::local::LocalFileSystem;
    use slatedb::object_store::path::Path;
    use slatedb::object_store::{Error, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion};

    use crate::engine::writer_lease::ObjectStoreWriterLeaseDirectory;
    use crate::{local_object_store, GraphId, GraphScope, NamespacePath};

    fn update(version: UpdateVersion) -> PutOptions {
        PutOptions::from(PutMode::Update(version))
    }

    async fn version(store: &dyn ObjectStore, path: &Path) -> UpdateVersion {
        let meta = store.head(path).await.unwrap();
        UpdateVersion {
            e_tag: meta.e_tag,
            version: meta.version,
        }
    }

    #[tokio::test]
    async fn an_update_replaces_only_the_version_it_read() {
        let dir = tempfile::tempdir().unwrap();
        let store = local_object_store(dir.path()).unwrap();
        let path = Path::from("a/b");
        store.put(&path, PutPayload::from("one")).await.unwrap();
        let read = version(store.as_ref(), &path).await;

        store.put_opts(&path, PutPayload::from("two"), update(read.clone())).await.unwrap();
        assert_eq!(store.get(&path).await.unwrap().bytes().await.unwrap().as_ref(), b"two");

        let stale = store.put_opts(&path, PutPayload::from("three"), update(read)).await;
        assert!(matches!(stale, Err(Error::Precondition { .. })), "{stale:?}");
        assert_eq!(store.get(&path).await.unwrap().bytes().await.unwrap().as_ref(), b"two");

        let missing = store
            .put_opts(
                &Path::from("a/missing"),
                PutPayload::from("x"),
                update(version(store.as_ref(), &path).await),
            )
            .await;
        assert!(matches!(missing, Err(Error::Precondition { .. })), "{missing:?}");
    }

    /// Another process holding the directory lock holds back this one's update.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_update_waits_for_the_directory_lock() {
        let dir = tempfile::tempdir().unwrap();
        let store = local_object_store(dir.path()).unwrap();
        let path = Path::from("lease");
        store.put(&path, PutPayload::from("0")).await.unwrap();
        let read = version(store.as_ref(), &path).await;

        let other_process = super::lock_directory(dir.path()).unwrap();
        let pending = tokio::spawn({
            let (store, path) = (Arc::clone(&store), path.clone());
            async move { store.put_opts(&path, PutPayload::from("1"), update(read)).await }
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!pending.is_finished(), "the update ran while another process held the lock");
        drop(other_process);
        pending.await.unwrap().unwrap();
    }

    /// Without the directory lock, the update fails and leaves the object as it was.
    #[tokio::test]
    async fn an_update_fails_when_the_directory_cannot_be_locked() {
        let dir = tempfile::tempdir().unwrap();
        let local = Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap()) as Arc<dyn ObjectStore>;
        let store = super::LocalConditionalStore::new(local, dir.path().join("not-a-directory"));
        let path = Path::from("record");
        store.put(&path, PutPayload::from("41")).await.unwrap();
        let read = version(&store, &path).await;

        let result = store.put_opts(&path, PutPayload::from("42"), update(read)).await;
        assert!(matches!(result, Err(Error::Generic { .. })), "{result:?}");
        assert_eq!(store.get(&path).await.unwrap().bytes().await.unwrap().as_ref(), b"41");
    }

    /// The ETag an update returns is the one `head` and `get` report, so a
    /// caller can chain updates on it. Nested paths map to the same files as
    /// `LocalFileSystem`'s, and the staging file does not show up in a listing.
    #[tokio::test]
    async fn an_update_returns_the_e_tag_that_head_reports() {
        let dir = tempfile::tempdir().unwrap();
        let store = local_object_store(dir.path()).unwrap();
        let path = Path::from("scope/a b/record");
        store.put(&path, PutPayload::from("1")).await.unwrap();
        let mut read = version(store.as_ref(), &path).await;
        for value in ["22", "333"] {
            let put = store.put_opts(&path, PutPayload::from(value), update(read.clone())).await.unwrap();
            read = version(store.as_ref(), &path).await;
            assert_eq!(put.e_tag, read.e_tag);
            let got = store.get(&path).await.unwrap();
            assert_eq!(got.meta.e_tag, read.e_tag);
            assert_eq!(got.bytes().await.unwrap().as_ref(), value.as_bytes());
        }
        let listed: Vec<_> = futures::TryStreamExt::try_collect(store.list(None)).await.unwrap();
        assert_eq!(listed.iter().map(|meta| meta.location.clone()).collect::<Vec<_>>(), vec![path]);
    }

    /// Called by a gated update after its ETag check: it creates `checked` in
    /// `gate`, then waits until `release` exists there or `gate` is gone. A test
    /// that fails drops its gate directory, so its runtime can still shut down.
    pub(super) fn wait_at_gate(gate: &std::path::Path) {
        let _ = std::fs::write(gate.join("checked"), b"");
        while gate.is_dir() && !gate.join("release").exists() {
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn gated(dir: &std::path::Path, gate: &std::path::Path) -> super::LocalConditionalStore {
        let local = Arc::new(LocalFileSystem::new_with_prefix(dir).unwrap()) as Arc<dyn ObjectStore>;
        let mut store = super::LocalConditionalStore::new(local, dir);
        store.write_gate = Some(gate.to_path_buf());
        store
    }

    async fn exists(path: std::path::PathBuf) {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// A caller that stops waiting after its update passed the ETag check must
    /// not let a second update pass the same check: the first write still
    /// lands, and the second sees the new ETag.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cancelled_update_keeps_its_locks_until_the_write_lands() {
        let (dir, gate) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let store = Arc::new(gated(dir.path(), gate.path()));
        let path = Path::from("record");
        store.put(&path, PutPayload::from("41")).await.unwrap();
        let read = version(store.as_ref(), &path).await;

        tokio::select! {
            result = store.put_opts(&path, PutPayload::from("42"), update(read.clone())) => {
                panic!("the gated update finished: {result:?}")
            }
            () = exists(gate.path().join("checked")) => {}
        }

        let second = tokio::spawn({
            let (store, path) = (Arc::clone(&store), path.clone());
            async move { store.put_opts(&path, PutPayload::from("release"), update(read)).await }
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!second.is_finished(), "the second update ran while the first was still writing");
        std::fs::write(gate.path().join("release"), b"").unwrap();
        let second = second.await.unwrap();
        assert!(matches!(second, Err(Error::Precondition { .. })), "{second:?}");
        assert_eq!(store.get(&path).await.unwrap().bytes().await.unwrap().as_ref(), b"42");
    }

    const SHUTDOWN_CHILD_STORE: &str = "LOCAL_STORE_SHUTDOWN_CHILD_STORE";
    const SHUTDOWN_CHILD_GATE: &str = "LOCAL_STORE_SHUTDOWN_CHILD_GATE";
    const SHUTDOWN_CHILD_TEST: &str = "engine::local_store::tests::shutdown_child_process";

    /// The child half of
    /// [`an_update_survives_the_shutdown_of_its_runtime_in_another_process`].
    /// It does nothing unless that test started it.
    #[test]
    #[ignore = "started by an_update_survives_the_shutdown_of_its_runtime_in_another_process"]
    fn shutdown_child_process() {
        let (Some(dir), Some(gate)) = (std::env::var_os(SHUTDOWN_CHILD_STORE), std::env::var_os(SHUTDOWN_CHILD_GATE)) else {
            return;
        };
        let (dir, gate) = (std::path::PathBuf::from(dir), std::path::PathBuf::from(gate));
        let path = Path::from("lease");
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let store = gated(&dir, &gate);
            let read = version(&store, &path).await;
            // The caller gives up as soon as the update has passed its ETag check.
            tokio::select! {
                result = store.put_opts(&path, PutPayload::from("child"), update(read)) => {
                    panic!("the gated update finished: {result:?}")
                }
                () = exists(gate.join("checked")) => {}
            }
        });
        println!("child: dropping the runtime");
        // As `#[tokio::main]` does when `main` returns: the runtime drops its
        // async tasks, then waits for its blocking tasks.
        drop(runtime);
    }

    /// A process shuts its runtime down while its update is still writing.
    /// Another process that updates the same version must not pass the ETag
    /// check before that write lands, or the first write would later replace
    /// an update that was acknowledged. The child's write stays gated until the
    /// parent has checked that the directory lock is still held and that its
    /// own update waits.
    #[test]
    fn an_update_survives_the_shutdown_of_its_runtime_in_another_process() {
        use std::io::BufRead;

        let (dir, gate) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let path = Path::from("lease");
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let store = local_object_store(dir.path()).unwrap();
        let read = runtime.block_on(async {
            store.put(&path, PutPayload::from("0")).await.unwrap();
            version(store.as_ref(), &path).await
        });

        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([SHUTDOWN_CHILD_TEST, "--exact", "--ignored", "--nocapture", "--test-threads=1"])
            .env(SHUTDOWN_CHILD_STORE, dir.path())
            .env(SHUTDOWN_CHILD_GATE, gate.path())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        // Opens the gate and reaps the child, also when an assertion fails.
        // It is dropped before the gate directory is removed.
        struct Child<'a> {
            process: std::process::Child,
            gate: &'a std::path::Path,
        }
        impl Child<'_> {
            fn finish(&mut self) -> std::process::ExitStatus {
                let _ = std::fs::write(self.gate.join("release"), b"");
                for _ in 0..500 {
                    if let Some(status) = self.process.try_wait().unwrap() {
                        return status;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                let _ = self.process.kill();
                self.process.wait().unwrap()
            }
        }
        impl Drop for Child<'_> {
            fn drop(&mut self) {
                self.finish();
            }
        }
        let mut child = Child {
            process: child,
            gate: gate.path(),
        };
        let mut lines = std::io::BufReader::new(child.process.stdout.take().unwrap()).lines();
        let shutting_down = lines
            .by_ref()
            .map_while(Result::ok)
            .any(|line| line.contains("child: dropping the runtime"));
        assert!(shutting_down, "the child process did not reach its runtime shutdown");

        // The child's runtime is shutting down and its write is gated. The
        // directory must stay locked the whole time.
        let directory = std::fs::File::open(dir.path()).unwrap();
        for _ in 0..50 {
            assert!(
                directory.try_lock().is_err(),
                "the child released the directory lock before its rename"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        let second = runtime.spawn({
            let (store, path) = (Arc::clone(&store), path.clone());
            async move { store.put_opts(&path, PutPayload::from("parent"), update(read)).await }
        });
        std::thread::sleep(Duration::from_millis(300));
        assert!(!second.is_finished(), "the parent's update ran while the child was still writing");

        std::fs::write(gate.path().join("release"), b"").unwrap();
        let second = runtime.block_on(second).unwrap();
        lines.for_each(drop);
        assert!(child.finish().success());
        let stored = runtime.block_on(async { store.get(&path).await.unwrap().bytes().await.unwrap() });
        assert!(matches!(second, Err(Error::Precondition { .. })), "{second:?}");
        assert_eq!(stored.as_ref(), b"child");
    }

    /// Two store instances on one directory stand in for two processes: they
    /// share no mutex, only the directory lock.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn racing_updates_of_one_version_have_one_winner() {
        let dir = tempfile::tempdir().unwrap();
        let stores = [local_object_store(dir.path()).unwrap(), local_object_store(dir.path()).unwrap()];
        let path = Path::from("lease");
        stores[0].put(&path, PutPayload::from("0")).await.unwrap();
        for round in 0..20 {
            let read = version(stores[0].as_ref(), &path).await;
            let attempts = (0..8).map(|writer| {
                let store = Arc::clone(&stores[writer % 2]);
                let (path, read) = (path.clone(), read.clone());
                tokio::spawn(async move {
                    store
                        .put_opts(&path, PutPayload::from(format!("{round}-{writer}")), update(read))
                        .await
                })
            });
            let mut won = 0;
            for attempt in attempts {
                match attempt.await.unwrap() {
                    Ok(_) => won += 1,
                    Err(Error::Precondition { .. }) => {}
                    Err(error) => panic!("{error:?}"),
                }
            }
            assert_eq!(won, 1, "round {round}");
        }
    }

    fn scope() -> GraphScope {
        GraphScope::new(NamespacePath::parse("default").unwrap(), GraphId::new("default").unwrap())
    }

    /// Waits until a new process would see the killed node's lease as expired.
    ///
    /// Expiry is measured from file modification times, so a fixed sleep can
    /// end too early. Each check uses a new directory: a reused one counts down
    /// from its first observation instead of reading the file times again, and
    /// can report expiry slightly before the replacement would.
    async fn wait_for_expired_lease(dir: &std::path::Path) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let observer = ObjectStoreWriterLeaseDirectory::new("graph", local_object_store(dir).unwrap());
                if observer.current_owner(&scope(), "cell-0").await.unwrap().is_none() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("the killed node's lease should expire");
    }

    /// The node was killed (or outlived `docker stop`'s grace period) while it
    /// held the writer lease, so the lease object is still on disk. The next
    /// process must take the expired lease over and write again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restarted_node_takes_over_its_expired_local_lease() {
        let dir = tempfile::tempdir().unwrap();
        let lease = Duration::from_secs(1);
        let killed =
            ObjectStoreWriterLeaseDirectory::with_duration_and_holder("graph", local_object_store(dir.path()).unwrap(), lease, "killed");
        assert_eq!(killed.acquire_or_renew(&scope(), "cell-0", "node-0").await.unwrap(), 1);
        drop(killed);

        wait_for_expired_lease(dir.path()).await;
        let restarted =
            ObjectStoreWriterLeaseDirectory::with_duration_and_holder("graph", local_object_store(dir.path()).unwrap(), lease, "restarted");
        assert_eq!(restarted.acquire_or_renew(&scope(), "cell-0", "node-0").await.unwrap(), 2);
        assert_eq!(restarted.acquire_or_renew(&scope(), "cell-0", "node-0").await.unwrap(), 2);
    }

    /// Two replacements race for the same expired lease: exactly one may take it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn only_one_replacement_takes_over_an_expired_local_lease() {
        let dir = tempfile::tempdir().unwrap();
        let lease = Duration::from_secs(1);
        let killed =
            ObjectStoreWriterLeaseDirectory::with_duration_and_holder("graph", local_object_store(dir.path()).unwrap(), lease, "killed");
        killed.acquire_or_renew(&scope(), "cell-0", "node-0").await.unwrap();
        drop(killed);

        wait_for_expired_lease(dir.path()).await;
        let replacements = ["first", "second"].map(|holder| {
            let directory = ObjectStoreWriterLeaseDirectory::with_duration_and_holder(
                "graph",
                local_object_store(dir.path()).unwrap(),
                Duration::from_secs(30),
                holder,
            );
            tokio::spawn(async move { directory.acquire_or_renew(&scope(), "cell-0", "node-0").await })
        });
        let mut won = 0;
        for replacement in replacements {
            match replacement.await.unwrap() {
                Ok(generation) => {
                    assert_eq!(generation, 2);
                    won += 1;
                }
                Err(crate::GraphError::NotCellWriter { .. }) => {}
                Err(error) => panic!("{error:?}"),
            }
        }
        assert_eq!(won, 1);
    }
}
