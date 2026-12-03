//! Store slow results, such as a report or an API response, and read them back on later requests.
//!
//! The cache keeps typed values in named stores, each backed by a driver: `memory`, `database`,
//! `redis`, `failover`, `discard`, or one you register with [`Drivers::extend`]. The functions in
//! this module use the default store, which `CACHE_STORE` names. To use another store, pick it by
//! name with [`store`]. [`lock`] gives you an atomic lock that every process using the store shares.
//!
//! ```no_run
//! # #[derive(serde::Serialize, serde::Deserialize)] struct User;
//! # #[derive(serde::Serialize, serde::Deserialize)] struct Report;
//! # async fn generate_report() -> laravel::Result<Report> { Ok(Report) }
//! use laravel::cache;
//! use laravel::time::ToSpan;
//!
//! # async fn example(user: User) -> laravel::Result<()> {
//! cache::put("user:42", &user, 5.minutes()).await?;
//! let user: Option<User> = cache::get("user:42").await?;
//!
//! let report: Report = cache::store("reports")?
//!     .remember("monthly", 10.minutes(), || async { generate_report().await })
//!     .await?;
//! # Ok(()) }
//! ```
//!
//! [`Repository::tags`] groups related values for logical invalidation on MemoryStore or
//! standalone Redis. Use tenant-qualified tags: list invalidation matches any tag, not their
//! intersection. Ordinary cache keys stay separate from tagged values.
//!
//! ```no_run
//! use laravel::cache;
//! use std::time::Duration;
//!
//! # async fn example() -> laravel::Result<()> {
//! let tagged = cache::store("memory")?.tags(["tenant:42:products"])?;
//! tagged.put("summary", 7_u64, Duration::from_secs(60)).await?;
//! assert_eq!(tagged.get::<u64>("summary").await?, Some(7));
//! tagged.invalidate().await?;
//! assert_eq!(tagged.get::<u64>("summary").await?, None);
//! # Ok(()) }
//! ```
//!
//! Custom stores cannot authorize their own implementation as a tag backend:
//!
//! ```compile_fail
//! use std::sync::Arc;
//! use std::time::Duration;
//! use laravel::cache::Store;
//! use laravel_cache::cache::ErasedStore;
//!
//! struct CustomStore;
//! impl Store for CustomStore {
//!     fn tagged_store(&self) -> laravel::Result<Option<Arc<dyn ErasedStore>>> {
//!         Ok(Some(Arc::new(Self)))
//!     }
//!     async fn get(&self, _: &str) -> laravel::Result<Option<String>> { Ok(None) }
//!     async fn put(&self, _: &str, _: String, _: Duration) -> laravel::Result<()> { Ok(()) }
//!     async fn add(&self, _: &str, _: String, _: Duration) -> laravel::Result<bool> { Ok(true) }
//!     async fn increment(&self, _: &str, _: i64) -> laravel::Result<Option<i64>> { Ok(None) }
//!     async fn forget(&self, _: &str) -> laravel::Result<bool> { Ok(false) }
//!     async fn flush(&self) -> laravel::Result<()> { Ok(()) }
//! }
//! ```
//!
//! The framework's pinned tag authority has no public constructor or writable backend:
//!
//! ```compile_fail
//! use std::sync::Arc;
//! use laravel::cache::{DiscardStore, TagStore};
//! let authority = TagStore::new(Arc::new(DiscardStore));
//! ```
//!
//! ```compile_fail
//! use std::sync::Arc;
//! use laravel::cache::{DiscardStore, TagStore};
//! let authority = TagStore { store: Arc::new(DiscardStore) };
//! ```
//!
//! The cache manager creates each store on first use. A store connects to its backend only when
//! it first reads or writes a value, so an unreachable database never stops the application from
//! booting.
//!
//! To learn about configuration, locks, and testing, check out the
//! [cache guide](https://github.com/laravel/rust-framework/blob/0.x/docs/cache.md).

mod commands;
#[cfg(feature = "database")]
mod database;

pub(crate) use laravel_cache::cache::*;
#[doc(inline)]
pub use laravel_cache::cache::{
    Block, CacheManager, DiscardStore, Drivers, Lock, LockTimeout, MemoryStore, Repository, Store, StoreDefinition,
    TagError, TagInvalidationError, TagInvalidationFailure, TagInvalidationState, TagStore, TaggedCache, add,
    decrement, flexible, flush, forget, get, has, increment, increment_or_add, lock, manager, many, memo, pull, put,
    put_many, remember, restore_lock, store, touch,
};

/// Define a migration's `migrate` function to create the `database` cache store's tables.
///
/// Put the macro alone in a migration file, and it creates the `cache` and `cache_locks` tables. To change the
/// tables, replace the macro with the migration the
/// [cache guide](https://github.com/laravel/rust-framework/blob/0.x/docs/cache.md#the-database-store) shows,
/// then edit it.
///
/// ```
/// // database/migrations/0001_01_01_000001_create_cache_table.rs
/// laravel::cache::tables!();
/// ```
#[cfg(feature = "database")]
pub use laravel_rust_database_macros::cache_tables as tables;

pub(crate) use self::commands::CacheServiceProvider;

/// The factory for the database store, or `None` without the `database` feature.
pub(crate) const DATABASE_STORE: Option<DatabaseStoreFactory> = {
    #[cfg(feature = "database")]
    {
        Some(database::create)
    }
    #[cfg(not(feature = "database"))]
    {
        None
    }
};
