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
//! [`LocalConditionalStore`] does the update itself: it reads the object's
//! current ETag, compares it with the expected one, and overwrites the object
//! with `LocalFileSystem`'s own atomic rename. The read and the rename run under
//! two locks: a mutex for the tasks of this process, and on Unix an exclusive
//! `flock` on the store's root directory for other processes that share the
//! directory. If the directory cannot be locked, the update fails rather than
//! run unprotected.
//!
//! Only conditional updates take the locks. An unconditional put, a create, a
//! delete or a rename of the same object is not ordered against them, so do not
//! mix the two on one object. No caller does: each object that is updated
//! conditionally (writer leases, scope sequence records, index manifests,
//! publication control records) is only ever created or conditionally updated.
//! Locking every write instead would serialize all of SlateDB's writes.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
};
use tokio::sync::Mutex;

/// Verifies at startup that the local store directory accepts writes and
/// deletes, so a read-only or wrong-owner mount fails immediately instead of
/// succeeding on reads and failing on the first write (#108).
///
/// A `LOCAL_PATH` that is missing or is not a directory is named in the error
/// and not created: it can be a volume that is not mounted, and creating it
/// would write the graph to the wrong disk (#442).
pub(crate) fn check_writable(root: impl AsRef<std::path::Path>) -> crate::Result<()> {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let root = root.as_ref();
    let not_a_directory = match std::fs::metadata(root) {
        Ok(metadata) if metadata.is_dir() => None,
        Ok(_) => Some("LOCAL_PATH is not a directory: point it at an existing directory".to_string()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            Some("LOCAL_PATH does not exist: create it or point it at an existing directory".to_string())
        }
        Err(error) => Some(format!("cannot read LOCAL_PATH: {error}")),
    };
    if let Some(reason) = not_a_directory {
        return Err(crate::GraphError::StorePathNotWritable {
            path: root.display().to_string(),
            reason,
        });
    }
    let probe_path = loop {
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let candidate = root.join(format!(".hydradb-write-probe-{}-{nanos}-{seq}", std::process::id()));
        match std::fs::OpenOptions::new().write(true).create_new(true).open(&candidate) {
            Ok(file) => {
                drop(file);
                break candidate;
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => {
                return Err(crate::GraphError::StorePathNotWritable {
                    path: root.display().to_string(),
                    reason: error.to_string(),
                });
            }
        }
    };

    std::fs::remove_file(&probe_path).map_err(|error| crate::GraphError::StorePathNotWritable {
        path: root.display().to_string(),
        reason: format!("created probe file {} but could not remove it: {error}", probe_path.display()),
    })
}

#[derive(Debug)]
pub(crate) struct LocalConditionalStore {
    inner: Arc<dyn ObjectStore>,
    root: PathBuf,
    update: Arc<Mutex<()>>,
}

impl LocalConditionalStore {
    /// `inner` must be a `LocalFileSystem` rooted at `root`.
    pub(crate) fn new(inner: Arc<dyn ObjectStore>, root: impl Into<PathBuf>) -> Self {
        Self {
            inner,
            root: root.into(),
            update: Arc::new(Mutex::new(())),
        }
    }

    async fn update(&self, location: &Path, payload: PutPayload, mut opts: PutOptions) -> Result<PutResult> {
        let PutMode::Update(expected) = &opts.mode else {
            unreachable!("only PutMode::Update is routed here");
        };
        let Some(expected) = expected.e_tag.clone() else {
            return Err(precondition(location, "an update needs the ETag it expects"));
        };
        opts.mode = PutMode::Overwrite;
        let (inner, root, update, location) = (
            Arc::clone(&self.inner),
            self.root.clone(),
            Arc::clone(&self.update),
            location.clone(),
        );
        // `LocalFileSystem` writes and renames on a blocking thread that runs
        // on when its caller stops waiting. The check and the rename therefore
        // run in their own task, which holds both locks until the rename is
        // done, so a cancelled caller cannot let a second update check the old
        // ETag while the first rename is still pending.
        let task = tokio::spawn(async move {
            let _process = update.lock_owned().await;
            let _processes = lock_directory(root).await?;
            let current = match inner.head(&location).await {
                Ok(meta) => meta,
                Err(Error::NotFound { .. }) => return Err(precondition(&location, "the object to update does not exist")),
                Err(error) => return Err(error),
            };
            if current.e_tag.as_deref() != Some(expected.as_str()) {
                return Err(precondition(&location, "the object changed since it was read"));
            }
            inner.put_opts(&location, payload, opts).await
        });
        match task.await {
            Ok(result) => result,
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(error) => Err(Error::Generic {
                store: "LocalConditionalStore",
                source: Box::new(error),
            }),
        }
    }
}

fn precondition(location: &Path, reason: &str) -> Error {
    Error::Precondition {
        path: location.to_string(),
        source: reason.to_string().into(),
    }
}

/// Takes an exclusive `flock` on `root` and holds it until the returned file is
/// dropped. If the directory cannot be locked (a file system without `flock`,
/// or a platform without directory handles), the update fails: without the
/// lock, two processes on this directory could both pass the same ETag check.
async fn lock_directory(root: PathBuf) -> Result<std::fs::File> {
    let locked = tokio::task::spawn_blocking(move || {
        let directory = std::fs::File::open(&root)?;
        directory.lock()?;
        Ok::<_, std::io::Error>(directory)
    })
    .await;
    match locked {
        Ok(Ok(directory)) => Ok(directory),
        Ok(Err(error)) => Err(Error::Generic {
            store: "LocalConditionalStore",
            source: format!("cannot lock the local store directory for a conditional update: {error}").into(),
        }),
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(Error::Generic {
            store: "LocalConditionalStore",
            source: Box::new(error),
        }),
    }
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

    use futures::stream::BoxStream;
    use slatedb::object_store::local::LocalFileSystem;
    use slatedb::object_store::path::Path;
    use slatedb::object_store::{
        CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode,
        PutMultipartOptions, PutOptions, PutPayload, PutResult, UpdateVersion,
    };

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

        let other_process = super::lock_directory(dir.path().to_path_buf()).await.unwrap();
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

    /// Holds every write back, as a slow disk would.
    #[derive(Debug)]
    struct SlowPuts(Arc<dyn ObjectStore>);

    impl std::fmt::Display for SlowPuts {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "SlowPuts({})", self.0)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for SlowPuts {
        async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> slatedb::object_store::Result<PutResult> {
            tokio::time::sleep(Duration::from_millis(300)).await;
            self.0.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> slatedb::object_store::Result<Box<dyn MultipartUpload>> {
            self.0.put_multipart_opts(location, opts).await
        }
        async fn get_opts(&self, location: &Path, options: GetOptions) -> slatedb::object_store::Result<GetResult> {
            self.0.get_opts(location, options).await
        }
        fn delete_stream(
            &self,
            locations: BoxStream<'static, slatedb::object_store::Result<Path>>,
        ) -> BoxStream<'static, slatedb::object_store::Result<Path>> {
            self.0.delete_stream(locations)
        }
        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, slatedb::object_store::Result<ObjectMeta>> {
            self.0.list(prefix)
        }
        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> slatedb::object_store::Result<ListResult> {
            self.0.list_with_delimiter(prefix).await
        }
        async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> slatedb::object_store::Result<()> {
            self.0.copy_opts(from, to, options).await
        }
    }

    /// A caller that stops waiting after its update passed the ETag check must
    /// not let a second update pass the same check: the first write still
    /// lands, and the second sees the new ETag.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cancelled_update_keeps_its_locks_until_the_write_lands() {
        let dir = tempfile::tempdir().unwrap();
        let local = Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap()) as Arc<dyn ObjectStore>;
        let store = super::LocalConditionalStore::new(Arc::new(SlowPuts(local)), dir.path());
        let path = Path::from("record");
        store.put(&path, PutPayload::from("41")).await.unwrap();
        let read = version(&store, &path).await;

        let cancelled = tokio::time::timeout(
            Duration::from_millis(100),
            store.put_opts(&path, PutPayload::from("42"), update(read.clone())),
        )
        .await;
        assert!(cancelled.is_err(), "the first update should still be writing");

        let second = store.put_opts(&path, PutPayload::from("release"), update(read)).await;
        assert!(matches!(second, Err(Error::Precondition { .. })), "{second:?}");
        assert_eq!(store.get(&path).await.unwrap().bytes().await.unwrap().as_ref(), b"42");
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

    #[test]
    fn check_writable_accepts_a_writable_directory_and_cleans_up_probe() {
        let dir = tempfile::tempdir().unwrap();
        super::check_writable(dir.path()).unwrap();
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn check_writable_rejects_a_missing_directory() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("does-not-exist");
        let error = super::check_writable(&missing).unwrap_err();
        let message = error.to_string();
        assert!(matches!(error, crate::GraphError::StorePathNotWritable { .. }), "{error:?}");
        assert!(message.contains(&missing.display().to_string()), "{message}");
        assert!(message.contains("LOCAL_PATH does not exist"), "{message}");
        assert_eq!(error.class_index(), crate::GraphError::CLASS_CONFIG);
        assert!(!missing.exists(), "the check created {}", missing.display());
    }

    #[test]
    fn check_writable_rejects_a_file() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("store");
        std::fs::write(&file, b"").unwrap();
        let error = super::check_writable(&file).unwrap_err();
        let message = error.to_string();
        assert!(matches!(error, crate::GraphError::StorePathNotWritable { .. }), "{error:?}");
        assert!(message.contains(&file.display().to_string()), "{message}");
        assert!(message.contains("LOCAL_PATH is not a directory"), "{message}");
        assert_eq!(error.class_index(), crate::GraphError::CLASS_CONFIG);
    }

    #[cfg(unix)]
    #[test]
    fn check_writable_rejects_a_read_only_directory() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let read_only = dir.path().join("read-only");
        std::fs::create_dir(&read_only).unwrap();
        let mut perms = std::fs::metadata(&read_only).unwrap().permissions();
        perms.set_mode(0o555);
        std::fs::set_permissions(&read_only, perms).unwrap();

        let result = super::check_writable(&read_only);

        // Restore write bit so tempdir cleanup succeeds regardless of assertion outcome.
        let mut restore = std::fs::metadata(&read_only).unwrap().permissions();
        restore.set_mode(0o755);
        std::fs::set_permissions(&read_only, restore).unwrap();

        // Root bypasses directory mode bits, so only assert when non-root.
        let probe_as_root = std::process::Command::new("id")
            .arg("-u")
            .output()
            .is_ok_and(|out| out.stdout.trim_ascii() == b"0");
        if probe_as_root {
            return;
        }

        let error = result.unwrap_err();
        let message = error.to_string();
        assert!(matches!(error, crate::GraphError::StorePathNotWritable { .. }), "{error:?}");
        assert!(message.contains(&read_only.display().to_string()), "{message}");
        assert!(message.to_ascii_lowercase().contains("permission denied"), "{message}");
        assert_eq!(error.class_index(), crate::GraphError::CLASS_CONFIG);
    }
}
