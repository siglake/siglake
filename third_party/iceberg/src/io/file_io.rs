// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::{HashMap, VecDeque};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use bytes::Bytes;
use futures::{Stream, StreamExt};

use super::storage::{
    LocalFsStorageFactory, MemoryStorageFactory, Storage, StorageConfig, StorageFactory,
};
use crate::Result;
use crate::io::read_observability::{ObjectStoreReadPhase, ReadDebouncer, record_object_store_reads};

fn object_cache_max_atomic() -> &'static AtomicU64 {
    static MAX: OnceLock<AtomicU64> = OnceLock::new();
    MAX.get_or_init(|| {
        let configured = std::env::var("SIGLAKE_OBJECT_CACHE_BYTES")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(0);
        AtomicU64::new(configured)
    })
}

fn object_cache_max_bytes() -> u64 {
    object_cache_max_atomic().load(Ordering::Relaxed)
}

/// Set the process-wide immutable byte-range cache budget. Zero disables it.
pub fn set_object_cache_max_bytes(max_bytes: u64) {
    object_cache_max_atomic().store(max_bytes, Ordering::Relaxed);
}

fn object_cache_cacheable(path: &str) -> bool {
    !path.contains("/wal-mirror/")
        && !path.contains("/_active/")
        && !is_mutable_side_aggregate(path)
}

fn is_mutable_side_aggregate(path: &str) -> bool {
    // The commit path overwrites this cumulative object in place. Its sibling
    // delta objects are immutable because their identity includes a sequence.
    let Some((_, aggregate_path)) = path.rsplit_once("/metadata/siglake-agg/") else {
        return false;
    };
    let Some((incarnation, object)) = aggregate_path.split_once('/') else {
        return false;
    };
    !incarnation.is_empty() && object == "siglake-aggregates.json"
}

#[derive(Default)]
struct ByteRangeCache {
    bytes: u64,
    order: VecDeque<String>,
    entries: HashMap<String, Bytes>,
}

impl ByteRangeCache {
    fn get(&self, key: &str) -> Option<Bytes> {
        self.entries.get(key).cloned()
    }

    fn insert(&mut self, key: String, value: Bytes, max_bytes: u64) {
        let len = value.len() as u64;
        if len > max_bytes {
            return;
        }
        if self.entries.contains_key(&key) {
            return;
        }
        self.entries.insert(key.clone(), value);
        self.bytes = self.bytes.saturating_add(len);
        self.order.push_back(key);
        while self.bytes > max_bytes {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if let Some(evicted) = self.entries.remove(&oldest) {
                self.bytes = self.bytes.saturating_sub(evicted.len() as u64);
            }
        }
    }
}

fn byte_range_cache() -> &'static Mutex<ByteRangeCache> {
    static CACHE: OnceLock<Mutex<ByteRangeCache>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(ByteRangeCache::default()))
}

fn object_cache_get(key: &str) -> Option<Bytes> {
    let hit = byte_range_cache().lock().ok()?.get(key);
    metrics::counter!(
        "siglake_object_cache_requests_total",
        "outcome" => if hit.is_some() { "hit" } else { "miss" }
    )
    .increment(1);
    hit
}

async fn object_cache_hit(hit: Bytes) -> Bytes {
    tokio::task::coop::consume_budget().await;
    hit
}

fn object_cache_put(key: String, value: Bytes, max_bytes: u64) {
    if let Ok(mut cache) = byte_range_cache().lock() {
        cache.insert(key, value, max_bytes);
        metrics::gauge!("siglake_object_cache_bytes").set(cache.bytes as f64);
    }
}

#[derive(Clone)]
struct CachedPopulation {
    bytes: Bytes,
    attribution: Arc<AtomicBool>,
}

fn range_read_debouncer() -> &'static ReadDebouncer<String, CachedPopulation> {
    static DEBOUNCER: OnceLock<ReadDebouncer<String, CachedPopulation>> = OnceLock::new();
    DEBOUNCER.get_or_init(ReadDebouncer::default)
}

struct CachingFileRead {
    inner: Arc<dyn FileRead>,
    path: String,
    max_bytes: u64,
}

#[async_trait::async_trait]
impl FileRead for CachingFileRead {
    async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
        Ok(self.read_with_outcome(range).await?.bytes)
    }

    async fn read_with_outcome(&self, range: Range<u64>) -> crate::Result<ReadOutcome> {
        let key = format!("{}@{}-{}", self.path, range.start, range.end);
        if let Some(hit) = object_cache_get(&key) {
            return Ok(ReadOutcome {
                bytes: object_cache_hit(hit).await,
                fetched: false,
            });
        }

        let inner = Arc::clone(&self.inner);
        let operation_key = key.clone();
        let cache_key = key.clone();
        let max_bytes = self.max_bytes;
        let population = range_read_debouncer()
            .run(operation_key, "immutable_range", move || async move {
                if let Some(hit) = object_cache_get(&cache_key) {
                    return Ok(CachedPopulation {
                        bytes: object_cache_hit(hit).await,
                        attribution: Arc::new(AtomicBool::new(false)),
                    });
                }
                let bytes = inner.read(range).await?;
                object_cache_put(cache_key, bytes.clone(), max_bytes);
                Ok(CachedPopulation {
                    bytes,
                    attribution: Arc::new(AtomicBool::new(true)),
                })
            })
            .await?;
        let fetched = population.attribution.swap(false, Ordering::AcqRel);
        Ok(ReadOutcome {
            bytes: population.bytes,
            fetched,
        })
    }
}

/// FileIO implementation, used to manipulate files in underlying storage.
///
/// FileIO wraps a `dyn Storage` with lazy initialization via `StorageFactory`.
/// The storage is created on first use and cached for subsequent operations.
///
/// # Note
///
/// All paths passed to `FileIO` must be absolute paths starting with the scheme string
/// appropriate for the storage backend being used.
///
/// This crate provides native support for local filesystem (`file://`) and
/// memory (`memory://`) storage. For extensive storage backend support (S3, GCS,
/// OSS, Azure, etc.), use the
/// [`iceberg-storage-opendal`](https://crates.io/crates/iceberg-storage-opendal) crate.
///
/// # Example
///
/// ```rust,ignore
/// use iceberg::io::{FileIO, FileIOBuilder};
/// use iceberg::io::{LocalFsStorageFactory, MemoryStorageFactory};
/// use std::sync::Arc;
///
/// // Create FileIO with memory storage for testing
/// let file_io = FileIO::new_with_memory();
///
/// // Create FileIO with local filesystem storage
/// let file_io = FileIO::new_with_fs();
///
/// // Create FileIO with custom factory
/// let file_io = FileIOBuilder::new(Arc::new(LocalFsStorageFactory))
///     .with_prop("key", "value")
///     .build();
/// ```
#[derive(Clone, Debug)]
pub struct FileIO {
    /// Storage configuration containing properties
    config: StorageConfig,
    /// Factory for creating storage instances
    factory: Arc<dyn StorageFactory>,
    /// Cached storage instance (lazily initialized)
    storage: Arc<OnceLock<Arc<dyn Storage>>>,
}

impl FileIO {
    /// Create a new FileIO backed by in-memory storage.
    ///
    /// This is useful for testing scenarios where persistent storage is not needed.
    pub fn new_with_memory() -> Self {
        Self {
            config: StorageConfig::new(),
            factory: Arc::new(MemoryStorageFactory),
            storage: Arc::new(OnceLock::new()),
        }
    }

    /// Create a new FileIO backed by local filesystem storage.
    ///
    /// This is useful for local development and testing with real files.
    pub fn new_with_fs() -> Self {
        Self {
            config: StorageConfig::new(),
            factory: Arc::new(LocalFsStorageFactory),
            storage: Arc::new(OnceLock::new()),
        }
    }

    /// Get the storage configuration.
    pub fn config(&self) -> &StorageConfig {
        &self.config
    }

    /// Get or create the storage instance.
    ///
    /// The factory is invoked on first access and the result is cached
    /// for all subsequent operations.
    fn get_storage(&self) -> Result<Arc<dyn Storage>> {
        // Check if already initialized
        if let Some(storage) = self.storage.get() {
            return Ok(storage.clone());
        }

        // Build the storage
        let storage = self.factory.build(&self.config)?;

        // Try to set it (another thread might have set it first)
        let _ = self.storage.set(storage.clone());

        // Return whatever is in the cell (either ours or another thread's)
        Ok(self.storage.get().unwrap().clone())
    }

    /// Deletes file.
    ///
    /// # Arguments
    ///
    /// * path: It should be *absolute* path starting with scheme string used to construct [`FileIO`].
    pub async fn delete(&self, path: impl AsRef<str>) -> Result<()> {
        self.get_storage()?.delete(path.as_ref()).await
    }

    /// Remove the path and all nested dirs and files recursively.
    ///
    /// # Arguments
    ///
    /// * path: It should be *absolute* path starting with scheme string used to construct [`FileIO`].
    ///
    /// # Behavior
    ///
    /// - If the path is a file or not exist, this function will be no-op.
    /// - If the path is a empty directory, this function will remove the directory itself.
    /// - If the path is a non-empty directory, this function will remove the directory and all nested files and directories.
    pub async fn delete_prefix(&self, path: impl AsRef<str>) -> Result<()> {
        self.get_storage()?.delete_prefix(path.as_ref()).await
    }

    /// Delete multiple files from a stream of paths.
    ///
    /// # Arguments
    ///
    /// * paths: A stream of absolute paths starting with the scheme string used to construct [`FileIO`].
    pub async fn delete_stream(
        &self,
        paths: impl Stream<Item = String> + Send + 'static,
    ) -> Result<()> {
        self.get_storage()?.delete_stream(paths.boxed()).await
    }

    /// Check file exists.
    ///
    /// # Arguments
    ///
    /// * path: It should be *absolute* path starting with scheme string used to construct [`FileIO`].
    pub async fn exists(&self, path: impl AsRef<str>) -> Result<bool> {
        self.get_storage()?.exists(path.as_ref()).await
    }

    /// Creates input file.
    ///
    /// # Arguments
    ///
    /// * path: It should be *absolute* path starting with scheme string used to construct [`FileIO`].
    pub fn new_input(&self, path: impl AsRef<str>) -> Result<InputFile> {
        self.get_storage()?.new_input(path.as_ref())
    }

    /// Creates output file.
    ///
    /// # Arguments
    ///
    /// * path: It should be *absolute* path starting with scheme string used to construct [`FileIO`].
    pub fn new_output(&self, path: impl AsRef<str>) -> Result<OutputFile> {
        self.get_storage()?.new_output(path.as_ref())
    }
}

/// Builder for [`FileIO`].
///
/// The builder accepts an explicit `StorageFactory` and configuration properties.
/// Storage is lazily initialized on first use.
#[derive(Clone, Debug)]
pub struct FileIOBuilder {
    /// Factory for creating storage instances
    factory: Arc<dyn StorageFactory>,
    /// Storage configuration
    config: StorageConfig,
}

impl FileIOBuilder {
    /// Creates a new builder with the given storage factory.
    pub fn new(factory: Arc<dyn StorageFactory>) -> Self {
        Self {
            factory,
            config: StorageConfig::new(),
        }
    }

    /// Add a configuration property.
    pub fn with_prop(mut self, key: impl ToString, value: impl ToString) -> Self {
        self.config = self.config.with_prop(key.to_string(), value.to_string());
        self
    }

    /// Add multiple configuration properties.
    pub fn with_props(
        mut self,
        args: impl IntoIterator<Item = (impl ToString, impl ToString)>,
    ) -> Self {
        self.config = self
            .config
            .with_props(args.into_iter().map(|e| (e.0.to_string(), e.1.to_string())));
        self
    }

    /// Get the storage configuration.
    pub fn config(&self) -> &StorageConfig {
        &self.config
    }

    /// Builds [`FileIO`].
    pub fn build(self) -> FileIO {
        FileIO {
            config: self.config,
            factory: self.factory,
            storage: Arc::new(OnceLock::new()),
        }
    }
}

/// The struct the represents the metadata of a file.
///
/// TODO: we can add last modified time, content type, etc. in the future.
pub struct FileMetadata {
    /// The size of the file.
    pub size: u64,
}

/// Trait for reading file.
///
/// # TODO
/// It's possible for us to remove the async_trait, but we need to figure
/// out how to handle the object safety.
#[async_trait::async_trait]
pub trait FileRead: Send + Sync + Unpin + 'static {
    /// Read file content with given range.
    ///
    /// TODO: we can support reading non-contiguous bytes in the future.
    async fn read(&self, range: Range<u64>) -> crate::Result<Bytes>;

    /// Read a range and report whether this call populated bytes from storage.
    /// Cache wrappers override this so scan metrics count physical reads once.
    async fn read_with_outcome(&self, range: Range<u64>) -> crate::Result<ReadOutcome> {
        Ok(ReadOutcome {
            bytes: self.read(range).await?,
            fetched: true,
        })
    }
}

/// Result of a range read with physical-fetch attribution.
pub struct ReadOutcome {
    /// Returned bytes.
    pub bytes: Bytes,
    /// True for exactly one caller when storage was accessed.
    pub fetched: bool,
}

#[async_trait::async_trait]
impl<T: AsRef<dyn FileRead> + Send + Sync + Unpin + 'static> FileRead for T {
    async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
        self.as_ref().read(range).await
    }

    async fn read_with_outcome(&self, range: Range<u64>) -> crate::Result<ReadOutcome> {
        self.as_ref().read_with_outcome(range).await
    }
}

/// Input file is used for reading from files.
#[derive(Clone, Debug)]
pub struct InputFile {
    storage: Arc<dyn Storage>,
    // Absolute path of file.
    path: String,
}

impl InputFile {
    /// Creates a new input file.
    pub fn new(storage: Arc<dyn Storage>, path: String) -> Self {
        Self { storage, path }
    }

    /// Absolute path to root uri.
    pub fn location(&self) -> &str {
        &self.path
    }

    /// Check if file exists.
    pub async fn exists(&self) -> crate::Result<bool> {
        self.storage.exists(&self.path).await
    }

    /// Fetch and returns metadata of file.
    pub async fn metadata(&self) -> crate::Result<FileMetadata> {
        self.storage.metadata(&self.path).await
    }

    /// Read and returns whole content of file.
    ///
    /// For continuous reading, use [`Self::reader`] instead.
    pub async fn read(&self) -> crate::Result<Bytes> {
        Ok(self.read_with_outcome().await?.bytes)
    }

    pub(crate) async fn read_observed(&self, phase: ObjectStoreReadPhase) -> crate::Result<Bytes> {
        metrics::counter!("siglake_iceberg_metadata_read_requests_total", "phase" => phase.label()).increment(1);
        let outcome = self.read_with_outcome().await?;
        if outcome.fetched {
            record_object_store_reads(phase, 1, outcome.bytes.len() as u64);
        }
        Ok(outcome.bytes)
    }

    async fn read_with_outcome(&self) -> crate::Result<ReadOutcome> {
        let max_bytes = object_cache_max_bytes();
        if max_bytes > 0 && object_cache_cacheable(&self.path) {
            let key = format!("{}@whole", self.path);
            if let Some(hit) = object_cache_get(&key) {
                return Ok(ReadOutcome { bytes: object_cache_hit(hit).await, fetched: false });
            }
            let storage = Arc::clone(&self.storage);
            let path = self.path.clone();
            let cache_key = key.clone();
            let population = range_read_debouncer()
                .run(key, "immutable_whole", move || async move {
                    if let Some(hit) = object_cache_get(&cache_key) {
                        return Ok(CachedPopulation {
                            bytes: object_cache_hit(hit).await,
                            attribution: Arc::new(AtomicBool::new(false)),
                        });
                    }
                    let bytes = storage.read(&path).await?;
                    object_cache_put(cache_key, bytes.clone(), max_bytes);
                    Ok(CachedPopulation {
                        bytes,
                        attribution: Arc::new(AtomicBool::new(true)),
                    })
                })
                .await?;
            return Ok(ReadOutcome {
                fetched: population.attribution.swap(false, Ordering::AcqRel),
                bytes: population.bytes,
            });
        }
        Ok(ReadOutcome { bytes: self.storage.read(&self.path).await?, fetched: true })
    }

    /// Creates [`FileRead`] for continuous reading.
    ///
    /// For one-time reading, use [`Self::read`] instead.
    pub async fn reader(&self) -> crate::Result<Box<dyn FileRead>> {
        self.reader_with_cache_bypass(false).await
    }

    pub(crate) async fn reader_with_cache_bypass(&self, bypass: bool) -> crate::Result<Box<dyn FileRead>> {
        let inner = self.storage.reader(&self.path).await?;
        let max_bytes = object_cache_max_bytes();
        if !bypass && max_bytes > 0 && object_cache_cacheable(&self.path) {
            Ok(Box::new(CachingFileRead {
                inner: Arc::from(inner),
                path: self.path.clone(),
                max_bytes,
            }))
        } else {
            Ok(inner)
        }
    }
}

/// Trait for writing file.
///
/// # TODO
///
/// It's possible for us to remove the async_trait, but we need to figure
/// out how to handle the object safety.
#[async_trait::async_trait]
pub trait FileWrite: Send + Unpin + 'static {
    /// Write bytes to file.
    ///
    /// TODO: we can support writing non-contiguous bytes in the future.
    async fn write(&mut self, bs: Bytes) -> crate::Result<()>;

    /// Close file.
    ///
    /// Calling close on closed file will generate an error.
    async fn close(&mut self) -> crate::Result<()>;
}

/// Output file is used for writing to files..
#[derive(Debug)]
pub struct OutputFile {
    storage: Arc<dyn Storage>,
    // Absolute path of file.
    path: String,
}

impl OutputFile {
    /// Creates a new output file.
    pub fn new(storage: Arc<dyn Storage>, path: String) -> Self {
        Self { storage, path }
    }

    /// Relative path to root uri.
    pub fn location(&self) -> &str {
        &self.path
    }

    /// Checks if file exists.
    pub async fn exists(&self) -> Result<bool> {
        self.storage.exists(&self.path).await
    }

    /// Deletes file.
    ///
    /// If the file does not exist, it will not return error.
    pub async fn delete(&self) -> Result<()> {
        self.storage.delete(&self.path).await
    }

    /// Converts into [`InputFile`].
    pub fn to_input_file(self) -> InputFile {
        InputFile {
            storage: self.storage,
            path: self.path,
        }
    }

    /// Create a new output file with given bytes.
    ///
    /// # Notes
    ///
    /// Calling `write` will overwrite the file if it exists.
    /// For continuous writing, use [`Self::writer`].
    pub async fn write(&self, bs: Bytes) -> crate::Result<()> {
        self.storage.write(&self.path, bs).await
    }

    /// Creates output file for continuous writing.
    ///
    /// # Notes
    ///
    /// For one-time writing, use [`Self::write`] instead.
    pub async fn writer(&self) -> crate::Result<Box<dyn FileWrite>> {
        self.storage.writer(&self.path).await
    }
}

#[cfg(test)]
mod tests {
    use std::fs::{File, create_dir_all};
    use std::io::Write;
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use bytes::Bytes;
    use futures::AsyncReadExt;
    use futures::io::AllowStdIo;
    use tempfile::TempDir;

    use super::{FileIO, FileIOBuilder};
    use crate::io::{FileRead, LocalFsStorageFactory, MemoryStorageFactory};

    fn create_local_file_io() -> FileIO {
        FileIO::new_with_fs()
    }

    async fn write_object(file_io: &FileIO, path: &str, value: &'static [u8]) {
        file_io
            .new_output(path)
            .unwrap()
            .write(Bytes::from_static(value))
            .await
            .unwrap();
    }

    #[derive(Debug)]
    struct CountedRead {
        bytes: Bytes,
        reads: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl FileRead for CountedRead {
        async fn read(&self, range: std::ops::Range<u64>) -> crate::Result<Bytes> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            tokio::task::yield_now().await;
            Ok(self.bytes.slice(range.start as usize..range.end as usize))
        }
    }

    #[tokio::test]
    async fn immutable_range_cache_is_single_flight_and_cooperative() {
        super::set_object_cache_max_bytes(64 * 1024 * 1024);
        let reads = Arc::new(AtomicUsize::new(0));
        let payload = Bytes::from_static(b"candidate immutable bytes");
        let reader = Arc::new(super::CachingFileRead {
            inner: Arc::new(CountedRead {
                bytes: payload.clone(),
                reads: Arc::clone(&reads),
            }),
            path: "memory://candidate/single-flight-1752.parquet".to_string(),
            max_bytes: 64 * 1024 * 1024,
        });
        let len = payload.len() as u64;

        let (left, right) = tokio::join!(reader.read(0..len), reader.read(0..len));
        assert_eq!(left.unwrap(), payload);
        assert_eq!(right.unwrap(), payload);
        assert_eq!(reads.load(Ordering::Relaxed), 1);

        let hits = std::pin::pin!(async {
            for _ in 0..1_000 {
                assert_eq!(reader.read(0..len).await.unwrap(), payload);
            }
        });
        assert!(
            futures::poll!(hits).is_pending(),
            "warm-cache loops must spend tokio cooperative budget"
        );
        assert_eq!(reads.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn whole_object_observation_charges_the_fetch_once() {
        use crate::io::read_observability::{ObjectStoreReadPhase, observe_reads};
        super::set_object_cache_max_bytes(64 * 1024 * 1024);
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("one-metadata.json");
        let path = path.to_str().unwrap();
        let io = create_local_file_io();
        write_object(&io, path, b"physical bytes").await;
        let input = io.new_input(path).unwrap();
        let read = || input.read_observed(ObjectStoreReadPhase::TableMetadata);
        let ((left, right), cold) = observe_reads(async { tokio::join!(read(), read()) }).await;
        assert_eq!(left.unwrap(), right.unwrap());
        assert_eq!((cold.reads, cold.other), (1, 14));
        let (hit, warm) = observe_reads(read()).await;
        assert_eq!(hit.unwrap().as_ref(), b"physical bytes");
        assert_eq!((warm.reads, warm.other), (0, 0));
    }

    #[test]
    fn immutable_range_cache_enforces_byte_bound_and_rejects_oversized_entries() {
        let mut cache = super::ByteRangeCache::default();
        cache.insert("a".into(), Bytes::from_static(b"aaaa"), 6);
        cache.insert("b".into(), Bytes::from_static(b"bbbb"), 6);
        assert!(cache.get("a").is_none());
        assert_eq!(cache.get("b").unwrap(), Bytes::from_static(b"bbbb"));
        assert!(cache.bytes <= 6);

        cache.insert("oversized".into(), Bytes::from_static(b"1234567"), 6);
        assert!(cache.get("oversized").is_none());
        assert!(cache.bytes <= 6);
    }

    #[test]
    fn object_cache_admission_keeps_immutable_objects_and_mutable_exclusions() {
        for path in [
            "s3://bucket/table/data/part-00000.parquet",
            "s3://bucket/table/metadata/v7.metadata.json",
            "s3://bucket/table/metadata/siglake-agg/1111/siglake-agg-deltas/0001.json",
            "s3://bucket/other/siglake-aggregates.json",
            "s3://bucket/table/metadata/siglake-agg/1111/nested/siglake-aggregates.json",
            "s3://bucket/table/metadata/siglake-agg/1111/siglake-aggregates.json.backup",
        ] {
            assert!(super::object_cache_cacheable(path), "{path}");
        }

        for path in [
            "s3://bucket/wal-mirror/tenant/segment.arrow",
            "s3://bucket/table/_active/segment.arrow.partial",
            "s3://bucket/table/metadata/siglake-agg/1111/siglake-aggregates.json",
        ] {
            assert!(!super::object_cache_cacheable(path), "{path}");
        }
    }

    #[tokio::test]
    async fn mutable_side_aggregate_whole_object_overwrites_are_visible_without_restart() {
        super::set_object_cache_max_bytes(64 * 1024 * 1024);
        let tmp_dir = TempDir::new().unwrap();
        let path = format!(
            "memory://{}/metadata/siglake-agg/11111111-1111-1111-1111-111111111111/siglake-aggregates.json",
            tmp_dir.path().display()
        );
        let file_io = FileIO::new_with_memory();
        let input = file_io.new_input(&path).unwrap();

        write_object(&file_io, &path, b"A").await;
        assert_eq!(input.read().await.unwrap(), Bytes::from_static(b"A"));

        write_object(&file_io, &path, b"B").await;
        assert_eq!(input.read().await.unwrap(), Bytes::from_static(b"B"));
    }

    #[tokio::test]
    async fn mutable_side_aggregate_range_overwrites_are_visible_without_restart() {
        super::set_object_cache_max_bytes(64 * 1024 * 1024);
        let tmp_dir = TempDir::new().unwrap();
        let path = format!(
            "memory://{}/metadata/siglake-agg/11111111-1111-1111-1111-111111111111/siglake-aggregates.json",
            tmp_dir.path().display()
        );
        let file_io = FileIO::new_with_memory();
        let input = file_io.new_input(&path).unwrap();

        write_object(&file_io, &path, b"A").await;
        let reader = input.reader().await.unwrap();
        assert_eq!(reader.read(0..1).await.unwrap(), Bytes::from_static(b"A"));

        write_object(&file_io, &path, b"B").await;
        let reader = input.reader().await.unwrap();
        assert_eq!(reader.read(0..1).await.unwrap(), Bytes::from_static(b"B"));
    }

    #[tokio::test]
    async fn immutable_whole_object_reads_still_hit_the_cache() {
        super::set_object_cache_max_bytes(64 * 1024 * 1024);
        let tmp_dir = TempDir::new().unwrap();
        let path = format!(
            "memory://{}/data/part-00000.parquet",
            tmp_dir.path().display()
        );
        let file_io = FileIO::new_with_memory();
        let input = file_io.new_input(&path).unwrap();

        write_object(&file_io, &path, b"immutable A").await;
        assert_eq!(
            input.read().await.unwrap(),
            Bytes::from_static(b"immutable A")
        );

        write_object(&file_io, &path, b"changed underneath").await;
        assert_eq!(
            input.read().await.unwrap(),
            Bytes::from_static(b"immutable A")
        );
    }

    fn write_to_file<P: AsRef<Path>>(s: &str, path: P) {
        create_dir_all(path.as_ref().parent().unwrap()).unwrap();
        let mut f = File::create(path).unwrap();
        write!(f, "{s}").unwrap();
    }

    async fn read_from_file<P: AsRef<Path>>(path: P) -> String {
        let mut f = AllowStdIo::new(File::open(path).unwrap());
        let mut s = String::new();
        f.read_to_string(&mut s).await.unwrap();
        s
    }

    #[tokio::test]
    async fn test_local_input_file() {
        let tmp_dir = TempDir::new().unwrap();

        let file_name = "a.txt";
        let content = "Iceberg loves rust.";

        let full_path = format!("{}/{}", tmp_dir.path().to_str().unwrap(), file_name);
        write_to_file(content, &full_path);

        let file_io = create_local_file_io();
        let input_file = file_io.new_input(&full_path).unwrap();

        assert!(input_file.exists().await.unwrap());
        assert_eq!(&full_path, input_file.location());
        let read_content = read_from_file(full_path).await;

        assert_eq!(content, &read_content);
    }

    #[tokio::test]
    async fn test_delete_local_file() {
        let tmp_dir = TempDir::new().unwrap();

        let a_path = format!("{}/{}", tmp_dir.path().to_str().unwrap(), "a.txt");
        let sub_dir_path = format!("{}/sub", tmp_dir.path().to_str().unwrap());
        let b_path = format!("{}/{}", sub_dir_path, "b.txt");
        let c_path = format!("{}/{}", sub_dir_path, "c.txt");
        write_to_file("Iceberg loves rust.", &a_path);
        write_to_file("Iceberg loves rust.", &b_path);
        write_to_file("Iceberg loves rust.", &c_path);

        let file_io = create_local_file_io();
        assert!(file_io.exists(&a_path).await.unwrap());

        // Remove a file should be no-op.
        file_io.delete_prefix(&a_path).await.unwrap();
        assert!(file_io.exists(&a_path).await.unwrap());

        // Remove a not exist dir should be no-op.
        file_io.delete_prefix("not_exists/").await.unwrap();

        // Remove a dir should remove all files in it.
        file_io.delete_prefix(&sub_dir_path).await.unwrap();
        assert!(!file_io.exists(&b_path).await.unwrap());
        assert!(!file_io.exists(&c_path).await.unwrap());
        assert!(file_io.exists(&a_path).await.unwrap());

        file_io.delete(&a_path).await.unwrap();
        assert!(!file_io.exists(&a_path).await.unwrap());
    }

    #[tokio::test]
    async fn test_delete_non_exist_file() {
        let tmp_dir = TempDir::new().unwrap();

        let file_name = "a.txt";
        let full_path = format!("{}/{}", tmp_dir.path().to_str().unwrap(), file_name);

        let file_io = create_local_file_io();
        assert!(!file_io.exists(&full_path).await.unwrap());
        assert!(file_io.delete(&full_path).await.is_ok());
        assert!(file_io.delete_prefix(&full_path).await.is_ok());
    }

    #[tokio::test]
    async fn test_local_output_file() {
        let tmp_dir = TempDir::new().unwrap();

        let file_name = "a.txt";
        let content = "Iceberg loves rust.";

        let full_path = format!("{}/{}", tmp_dir.path().to_str().unwrap(), file_name);

        let file_io = create_local_file_io();
        let output_file = file_io.new_output(&full_path).unwrap();

        assert!(!output_file.exists().await.unwrap());
        {
            output_file.write(content.into()).await.unwrap();
        }

        assert_eq!(&full_path, output_file.location());

        let read_content = read_from_file(full_path).await;

        assert_eq!(content, &read_content);
    }

    #[tokio::test]
    async fn test_memory_io() {
        let io = FileIO::new_with_memory();

        let path = format!("{}/1.txt", TempDir::new().unwrap().path().to_str().unwrap());

        let output_file = io.new_output(&path).unwrap();
        output_file.write("test".into()).await.unwrap();

        assert!(io.exists(&path.clone()).await.unwrap());
        let input_file = io.new_input(&path).unwrap();
        let content = input_file.read().await.unwrap();
        assert_eq!(content, Bytes::from("test"));

        io.delete(&path).await.unwrap();
        assert!(!io.exists(&path).await.unwrap());
    }

    #[tokio::test]
    async fn test_file_io_builder_with_props() {
        let factory = Arc::new(MemoryStorageFactory);
        let file_io = FileIOBuilder::new(factory)
            .with_prop("key1", "value1")
            .with_prop("key2", "value2")
            .build();

        assert_eq!(file_io.config().get("key1"), Some(&"value1".to_string()));
        assert_eq!(file_io.config().get("key2"), Some(&"value2".to_string()));
    }

    #[tokio::test]
    async fn test_file_io_builder_with_multiple_props() {
        let factory = Arc::new(LocalFsStorageFactory);
        let props = vec![("key1", "value1"), ("key2", "value2")];
        let file_io = FileIOBuilder::new(factory).with_props(props).build();

        assert_eq!(file_io.config().get("key1"), Some(&"value1".to_string()));
        assert_eq!(file_io.config().get("key2"), Some(&"value2".to_string()));
    }
}
