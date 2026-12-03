#![deny(unused_must_use, clippy::let_underscore_must_use, clippy::unused_result_ok)]

#[cfg(test)]
mod tests;

use std::future::Future;
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use sha2::{Digest, Sha256};

use super::{Repository, owner_token};
use crate::Result;
use crate::errors::Status;

/// Rejected tagged-cache input or unsupported operation.
#[derive(Debug, thiserror::Error, Status)]
#[status(500)]
pub enum TagError {
    /// Tags must be distinct, nonempty, and within the documented count and byte limits.
    #[error("cache tags require 1..=32 distinct nonempty tags, at most 256 bytes each and 4096 bytes combined")]
    InvalidTags,
    /// The item key exceeds 1024 UTF-8 bytes.
    #[error("tagged cache keys must not exceed 1024 bytes")]
    InvalidKey,
    /// The value lifetime is zero or exceeds 24 hours.
    #[error("tagged cache values require a positive TTL of at most 24 hours")]
    InvalidTtl,
    /// This backend or memoized view has no supported stable tag authority.
    #[error("cache tags require a non-memoized MemoryStore or standalone Redis store")]
    UnsupportedStore,
    /// Eight atomic attempts lost contention; retry may succeed later.
    #[error("cache tag contention exceeded eight attempts")]
    Contention,
}

const METADATA_TTL: Duration = Duration::from_secs(25 * 60 * 60);
const ATTEMPTS: usize = 8;

/// Whether a failed tag rotation may have reached the backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TagInvalidationState {
    /// No mutation for this tag was acknowledged or left uncertain.
    Unchanged,
    /// A write failed without a definitive acknowledgement; retry may rotate again.
    Uncertain,
}

/// A failed tag and its retained cause.
#[derive(Debug)]
pub struct TagInvalidationFailure {
    tag: String,
    state: TagInvalidationState,
    error: crate::Error,
}

impl TagInvalidationFailure {
    /// The tag whose rotation failed.
    pub fn tag(&self) -> &str {
        &self.tag
    }
    /// Whether the backend may have applied its write.
    pub fn state(&self) -> TagInvalidationState {
        self.state
    }
    /// The original backend or contention error.
    pub fn error(&self) -> &crate::Error {
        &self.error
    }
}

/// Checked partial invalidation. Completed tags stay invalidated; retrying all tags is safe.
/// The first failure is the source; all later failures remain available in `failures`.
#[derive(Debug, thiserror::Error, Status)]
#[status(500)]
#[error("cache tag invalidation was incomplete")]
pub struct TagInvalidationError {
    completed: Vec<String>,
    failures: Vec<TagInvalidationFailure>,
    #[source]
    source: Box<dyn std::error::Error + Send + Sync>,
}

impl TagInvalidationError {
    /// Successfully rotated tags, in view order.
    pub fn completed(&self) -> &[String] {
        &self.completed
    }
    /// Every failed or uncertain tag, in view order, including all secondary causes.
    pub fn failures(&self) -> &[TagInvalidationFailure] {
        &self.failures
    }
}

/// Typed cache values addressed by the same ordered tags and item key.
///
/// Create a view with [`Repository::tags`]. `["a", "b"]` and `["b", "a"]` address different
/// items, but invalidating either tag makes both namespaces unreachable. Invalidation of a
/// list is a union, not an intersection. A shared `products` tag is shared across tenants too;
/// use tenant-qualified tags or independently prefixed repositories to isolate its metadata.
///
/// Only MemoryStore (process-local) and standalone Redis support this view. Memoized views,
/// database, failover, discard, custom drivers and Redis Cluster are rejected before backend
/// I/O. A Redis view retains its admitted connection even if its manager replaces the name.
///
/// Views accept 1–32 distinct nonempty tags, at most 256 UTF-8 bytes each and 4096 bytes combined.
/// Item keys are at most 1024 bytes. Value TTLs must be positive and at most 24 hours. Epochs
/// expire after 25 hours and are freshly randomized after expiry; initialization and rotation
/// each allow at most eight atomic attempts per tag. These are per-operation/retention bounds,
/// not a limit on the application's total live cache cardinality.
///
/// Logical invalidation is not physical deletion or privacy erasure. Old values expire from
/// their last write; an old computation may still return its result to its caller, but cannot
/// publish it into the new namespace. A read started before invalidation may finish old data.
/// Metadata expiry may cause earlier misses; MemoryStore reclaims expired allocations lazily.
/// Backend snapshot rollback/stale replication is not fenced by these logical epochs.
/// No cross-tag transaction or callback coalescing is promised. Dropping an operation does not
/// roll back acknowledged mutations, await an uncertain write, or run asynchronous cleanup.
///
/// ```no_run
/// use laravel::cache;
/// use std::time::Duration;
///
/// # async fn example() -> laravel::Result<()> {
/// let products = cache::store("memory")?.tags(["tenant:42:products"])?;
/// products.put("summary", 7_u64, Duration::from_secs(60)).await?;
/// assert_eq!(products.get::<u64>("summary").await?, Some(7));
/// products.invalidate().await?;
/// assert_eq!(products.get::<u64>("summary").await?, None);
/// # Ok(()) }
/// ```
#[derive(Debug, Clone)]
pub struct TaggedCache {
    repository: Repository,
    tags: Vec<String>,
}

impl TaggedCache {
    pub(super) fn new(repository: Repository, tags: impl IntoIterator<Item = impl AsRef<str>>) -> Result<Self> {
        let mut owned = Vec::<String>::new();
        let mut bytes = 0;
        for tag in tags {
            let tag = tag.as_ref();
            if owned.len() == 32 || tag.is_empty() || tag.len() > 256 || owned.iter().any(|existing| existing == tag) {
                return Err(TagError::InvalidTags.into());
            }
            // At most 32 admitted tags of 256 bytes: this addition cannot overflow.
            bytes += tag.len();
            if bytes > 4096 {
                return Err(TagError::InvalidTags.into());
            }
            owned.push(tag.to_owned());
        }
        if owned.is_empty() {
            return Err(TagError::InvalidTags.into());
        }
        Ok(Self {
            repository,
            tags: owned,
        })
    }

    /// Read a value from the current ordered-tag namespace. Missing/expired items return `None`.
    ///
    /// # Errors
    ///
    /// Returns [`TagError::InvalidKey`], metadata/contention/backend errors, or a JSON type error.
    /// Reading can initialize missing metadata; an error does not undo that initialization.
    ///
    /// # Panics
    ///
    /// Panics outside an application context, as [`Repository::get`] does, or when the
    /// operating system cannot provide random bytes while initializing a missing epoch.
    pub async fn get<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        self.repository.get(&self.item_key(key).await?).await
    }

    /// Store a typed value for a positive `ttl` no longer than 24 hours.
    /// The key and TTL are checked before backend I/O. Metadata may be initialized before value
    /// serialization fails. A backend write error may leave its outcome uncertain; retrying
    /// overwrites only the namespace captured by that new operation.
    ///
    /// # Errors
    ///
    /// Returns invalid-key/TTL, metadata/contention, serialization or backend errors.
    ///
    /// # Panics
    ///
    /// Panics outside an application context, or when the operating system cannot provide
    /// random bytes while initializing a missing epoch.
    pub async fn put(&self, key: &str, value: impl Serialize, ttl: Duration) -> Result<()> {
        Self::validate_ttl(ttl)?;
        self.repository.put(&self.item_key(key).await?, value, ttl).await
    }

    /// Return a hit, or compute and store a value under epochs captured **before** the callback.
    /// Concurrent misses may each compute. A cached JSON `null` is a hit for an `Option<T>`;
    /// an incompatible cached type counts as a miss, just as [`Repository::remember`] does.
    /// Backend/metadata errors are never converted to misses. If invalidation or metadata
    /// expiry happens during computation, later readers cannot reach that old-epoch write.
    ///
    /// Canceling a pending callback stores nothing. Canceling a backend write cannot undo a
    /// command already sent; the write is still restricted to the captured namespace.
    ///
    /// # Errors
    ///
    /// Returns invalid-key/TTL, metadata/contention/backend, callback or serialization errors.
    /// A callback error stores no item. A write error is returned instead of a successful value.
    ///
    /// # Panics
    ///
    /// Panics outside an application context, if the caller's callback panics, or when the
    /// operating system cannot provide random bytes while initializing a missing epoch.
    pub async fn remember<T, F, Fut>(&self, key: &str, ttl: Duration, callback: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        Self::validate_ttl(ttl)?;
        let captured = self.item_key(key).await?;
        let (value, _) = self.repository.read(&captured).await?;
        // Only a value's JSON type mismatch is a miss, matching Repository::remember.
        // Metadata and backend failures above still propagate, and callback/write failures below do too.
        if let Some(value) = value
            && let Ok(value) = serde_json::from_str(&value)
        {
            return Ok(value);
        }
        let value = callback().await?;
        self.repository.put(&captured, &value, ttl).await?;
        Ok(value)
    }

    /// Remove the item in the current namespace, returning whether an unexpired item existed.
    /// Other tag combinations and ordinary values with the same key are not removed.
    ///
    /// # Errors
    ///
    /// Returns invalid-key, metadata/contention or backend errors. A failed removal may have run.
    ///
    /// # Panics
    ///
    /// Panics outside an application context, or when the operating system cannot provide
    /// random bytes while initializing a missing epoch.
    pub async fn forget(&self, key: &str) -> Result<bool> {
        self.repository.forget(&self.item_key(key).await?).await
    }

    /// Rotate every tag's epoch in view order, invalidating the union of their namespaces.
    ///
    /// Each tag is independent. Later tags are attempted even if an earlier tag fails. A read
    /// begun after a successful return cannot address the previous epochs. Items are not scanned
    /// or physically deleted. Retrying all tags rotates again and is safe.
    ///
    /// # Errors
    ///
    /// Returns [`TagInvalidationError`] inside [`crate::Error`], with completed tags and every
    /// unchanged/uncertain failure. The first failure remains its error source. No rollback is
    /// attempted. If canceled, no result is returned and any completed rotations remain applied;
    /// a command already sent may still complete. Retry all tags to establish a new boundary.
    ///
    /// # Panics
    ///
    /// Panics outside an application context, or when the operating system cannot provide
    /// random bytes for an epoch rotation. Earlier rotations are not rolled back.
    pub async fn invalidate(&self) -> Result<()> {
        let mut completed = Vec::new();
        let mut failures = Vec::new();
        for tag in &self.tags {
            match self.rotate(tag).await {
                Ok(()) => completed.push(tag.clone()),
                Err(failure) => failures.push(failure),
            }
        }
        if let Some(first) = failures.first() {
            return Err(TagInvalidationError {
                source: first.error.clone().into(),
                completed,
                failures,
            }
            .into());
        }
        Ok(())
    }

    async fn rotate(&self, tag: &str) -> std::result::Result<(), TagInvalidationFailure> {
        let failure = |state, error| TagInvalidationFailure {
            tag: tag.to_owned(),
            state,
            error,
        };
        let key = self.metadata_key(tag);
        for _ in 0..ATTEMPTS {
            let current: Option<String> = self
                .repository
                .get(&key)
                .await
                .map_err(|error| failure(TagInvalidationState::Unchanged, error))?;
            let next = owner_token();
            let changed = if let Some(current) = current {
                let current = serde_json::to_string(&current)
                    .map_err(|error| failure(TagInvalidationState::Unchanged, error.into()))?;
                let next = serde_json::to_string(&next)
                    .map_err(|error| failure(TagInvalidationState::Unchanged, error.into()))?;
                self.repository
                    .compare_and_swap(&key, Some(&current), next, METADATA_TTL)
                    .await
            } else {
                self.repository.add(&key, next, METADATA_TTL).await
            }
            .map_err(|error| failure(TagInvalidationState::Uncertain, error))?;
            if changed {
                return Ok(());
            }
        }
        Err(failure(TagInvalidationState::Unchanged, TagError::Contention.into()))
    }

    fn metadata_key(&self, tag: &str) -> String {
        format!(
            "laravel:tags:v1:{}:epoch:{}",
            self.repository.tag_scope(),
            hex::encode(Sha256::digest(tag.as_bytes()))
        )
    }

    async fn epoch(&self, tag: &str) -> Result<String> {
        let key = self.metadata_key(tag);
        for _ in 0..ATTEMPTS {
            if let Some(epoch) = self.repository.get::<String>(&key).await? {
                return Ok(epoch);
            }
            let epoch = owner_token();
            if self.repository.add(&key, &epoch, METADATA_TTL).await? {
                return Ok(epoch);
            }
        }
        Err(TagError::Contention.into())
    }

    fn validate_ttl(ttl: Duration) -> Result<()> {
        if ttl.is_zero() || ttl > Duration::from_secs(24 * 60 * 60) {
            return Err(TagError::InvalidTtl.into());
        }
        Ok(())
    }

    async fn item_key(&self, key: &str) -> Result<String> {
        if key.len() > 1024 {
            return Err(TagError::InvalidKey.into());
        }
        let mut epochs = Vec::with_capacity(self.tags.len());
        for tag in &self.tags {
            epochs.push(self.epoch(tag).await?);
        }
        let identity = serde_json::to_vec(&(&self.tags, epochs, key))?;
        Ok(format!(
            "laravel:tags:v1:{}:item:{}",
            self.repository.tag_scope(),
            hex::encode(Sha256::digest(identity))
        ))
    }
}
