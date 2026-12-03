#![deny(unused_must_use, clippy::let_underscore_must_use, clippy::unused_result_ok)]

use std::time::Duration;

use laravel::Application;
use laravel::cache::{self, TaggedCache};
use laravel::config::Env;

const MINUTE: Duration = Duration::from_secs(60);

fn app() -> Application {
    Application::configure().replace_env(Env::default()).create()
}

#[tokio::test]
async fn invalidation_misses_tagged_values_but_preserves_plain_and_unrelated_values() -> laravel::Result<()> {
    app()
        .scope(async || {
            let cache = cache::store("memory")?;
            let products = cache.tags(["products"])?;
            let authors = cache.tags(["authors"])?;
            products.put("summary", 7, MINUTE).await?;
            authors.put("profile", 9, MINUTE).await?;
            cache.put("plain", 11, MINUTE).await?;
            products.invalidate().await?;
            assert_eq!(products.get::<i32>("summary").await?, None);
            assert_eq!(authors.get::<i32>("profile").await?, Some(9));
            assert_eq!(cache.get::<i32>("plain").await?, Some(11));
            Ok(())
        })
        .await
}

#[tokio::test]
async fn remember_cannot_publish_into_an_epoch_invalidated_during_computation() -> laravel::Result<()> {
    app()
        .scope(async || {
            let tagged = cache::store("memory")?.tags(["products"])?;
            let computed: i32 = tagged
                .remember("summary", MINUTE, || async {
                    tagged.invalidate().await?;
                    Ok(7)
                })
                .await?;
            assert_eq!(computed, 7);
            assert_eq!(tagged.get::<i32>("summary").await?, None);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn invalid_tag_sets_are_rejected_before_creating_a_view() -> laravel::Result<()> {
    app()
        .scope(async || {
            let cache = cache::store("memory")?;
            assert!(cache.tags(Vec::<String>::new()).is_err());
            assert!(cache.tags([""]).is_err());
            assert!(cache.tags(["same", "same"]).is_err());
            assert!(cache.tags(["é".repeat(129)]).is_err());
            assert!(cache.tags((0..33).map(|i| format!("tag:{i}"))).is_err());
            assert!(
                cache
                    .tags((0..17).map(|i| format!("{i:03}{}", "x".repeat(253))))
                    .is_err()
            );
            assert!(cache.tags(["é".repeat(128)]).is_ok());
            assert!(cache.tags((0..32).map(|i| format!("tag:{i}"))).is_ok());
            assert!(
                cache
                    .tags((0..16).map(|i| format!("{i:03}{}", "x".repeat(253))))
                    .is_ok()
            );
            Ok(())
        })
        .await
}

#[tokio::test]
async fn invalid_keys_and_lifetimes_are_rejected_before_computation() -> laravel::Result<()> {
    app()
        .scope(async || {
            let tagged = cache::store("memory")?.tags(["products"])?;
            let long = "é".repeat(513);
            assert!(tagged.get::<i32>(&long).await.is_err());
            assert!(tagged.forget(&long).await.is_err());
            assert!(tagged.put(&long, 1, MINUTE).await.is_err());
            for ttl in [Duration::ZERO, Duration::from_secs(86401), Duration::MAX] {
                assert!(tagged.put("key", 1, ttl).await.is_err());
                assert!(
                    tagged
                        .remember::<i32, _, _>("key", ttl, || async { panic!("invalid TTL must not compute") })
                        .await
                        .is_err()
                );
            }
            assert!(
                tagged
                    .remember::<i32, _, _>(&long, MINUTE, || async { panic!("invalid key must not compute") })
                    .await
                    .is_err()
            );
            let edge = "é".repeat(512);
            tagged.put(&edge, 24, Duration::from_secs(86400)).await?;
            assert_eq!(tagged.get::<i32>(&edge).await?, Some(24));
            Ok(())
        })
        .await
}

#[tokio::test]
async fn unsupported_views_are_rejected_without_opening_custom_drivers() -> laravel::Result<()> {
    use laravel::cache::MemoryStore;
    use laravel::config::cache::StoreConfig;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let opened = Arc::new(AtomicUsize::new(0));
    let application = Application::configure()
        .replace_env(Env::default())
        .with_config(|config, _| {
            config
                .cache
                .add_store("discard", StoreConfig::Discard)
                .add_store("fallback", StoreConfig::failover(["memory", "discard"]))
                .add_store("custom", StoreConfig::custom("custom"))
                .add_store("database", laravel::config::cache::DatabaseStore::new());
        })
        .with_services({
            let opened = Arc::clone(&opened);
            move |services| {
                services.cache().extend("custom", move |_, _| {
                    opened.fetch_add(1, Ordering::SeqCst);
                    async { Ok(MemoryStore::default()) }
                });
            }
        })
        .create();
    application
        .scope(async || {
            assert!(cache::store("memory")?.memo().tags(["products"]).is_err());
            for name in ["discard", "fallback", "custom", "database"] {
                assert!(cache::store(name)?.tags(["products"]).is_err(), "{name}");
            }
            assert_eq!(opened.load(Ordering::SeqCst), 0);
            assert!(cache::store("memory")?.tags(["products"]).is_ok());
            Ok(())
        })
        .await
}

#[tokio::test]
async fn directly_registered_custom_stores_keep_tags_unsupported() -> laravel::Result<()> {
    struct CustomStore;
    impl cache::Store for CustomStore {
        async fn get(&self, _: &str) -> laravel::Result<Option<String>> {
            panic!("no custom I/O")
        }
        async fn put(&self, _: &str, _: String, _: Duration) -> laravel::Result<()> {
            panic!("no custom I/O")
        }
        async fn add(&self, _: &str, _: String, _: Duration) -> laravel::Result<bool> {
            panic!("no custom I/O")
        }
        async fn increment(&self, _: &str, _: i64) -> laravel::Result<Option<i64>> {
            panic!("no custom I/O")
        }
        async fn forget(&self, _: &str) -> laravel::Result<bool> {
            panic!("no custom I/O")
        }
        async fn flush(&self) -> laravel::Result<()> {
            panic!("no custom I/O")
        }
    }
    app()
        .scope(async || {
            cache::manager().add_store("custom", CustomStore);
            let error = cache::store("custom")?.tags(["products"]).unwrap_err();
            assert!(matches!(
                error.downcast_ref::<cache::TagError>(),
                Some(cache::TagError::UnsupportedStore)
            ));
            Ok(())
        })
        .await
}

#[tokio::test]
async fn ordered_framed_tags_are_distinct_and_invalidation_is_a_union() -> laravel::Result<()> {
    app()
        .scope(async || {
            let repository = cache::store("memory")?;
            let ab = repository.tags(["a", "b"])?;
            let ba = repository.tags(["b", "a"])?;
            ab.put("key", 1, MINUTE).await?;
            ba.put("key", 2, MINUTE).await?;
            assert_eq!(ab.get::<i32>("key").await?, Some(1));
            assert_eq!(ba.get::<i32>("key").await?, Some(2));
            repository.tags(["a"])?.invalidate().await?;
            assert_eq!(ab.get::<i32>("key").await?, None);
            assert_eq!(ba.get::<i32>("key").await?, None);
            ab.put("key", 3, MINUTE).await?;
            repository.tags(["b"])?.invalidate().await?;
            assert_eq!(ab.get::<i32>("key").await?, None);
            let joined = repository.tags(["a:b", "c"])?;
            let split = repository.tags(["a", "b:c"])?;
            joined.put("key", 4, MINUTE).await?;
            split.put("key", 5, MINUTE).await?;
            assert_eq!(joined.get::<i32>("key").await?, Some(4));
            assert_eq!(split.get::<i32>("key").await?, Some(5));
            repository.tags(["a:b", "b:c"])?.invalidate().await?;
            assert_eq!(joined.get::<i32>("key").await?, None);
            assert_eq!(split.get::<i32>("key").await?, None);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn shared_tags_invalidate_both_tenants_but_qualified_tags_isolate_them() -> laravel::Result<()> {
    app()
        .scope(async || {
            let repository = cache::store("memory")?;
            let one = repository.tags(["tenant:1", "products"])?;
            let two = repository.tags(["tenant:2", "products"])?;
            one.put("key", 1, MINUTE).await?;
            two.put("key", 2, MINUTE).await?;
            repository.tags(["products"])?.invalidate().await?;
            assert_eq!(one.get::<i32>("key").await?, None);
            assert_eq!(two.get::<i32>("key").await?, None);
            let one = repository.tags(["tenant:1:products"])?;
            let two = repository.tags(["tenant:2:products"])?;
            one.put("key", 1, MINUTE).await?;
            two.put("key", 2, MINUTE).await?;
            one.invalidate().await?;
            assert_eq!(one.get::<i32>("key").await?, None);
            assert_eq!(two.get::<i32>("key").await?, Some(2));
            Ok(())
        })
        .await
}

#[tokio::test]
async fn prefixes_isolate_metadata_on_the_same_physical_store() -> laravel::Result<()> {
    let shared = cache::MemoryStore::default();
    let first = Application::configure()
        .replace_env(Env::from_iter([("CACHE_PREFIX", "tenant:1:")]))
        .create();
    let second = Application::configure()
        .replace_env(Env::from_iter([("CACHE_PREFIX", "tenant:2:")]))
        .create();
    first
        .scope(async || {
            cache::manager().add_store("shared", shared.clone());
            cache::store("shared")?.tags(["products"])?.put("key", 1, MINUTE).await
        })
        .await?;
    second
        .scope(async || {
            cache::manager().add_store("shared", shared.clone());
            cache::store("shared")?.tags(["products"])?.put("key", 2, MINUTE).await
        })
        .await?;
    first
        .scope(async || cache::store("shared")?.tags(["products"])?.invalidate().await)
        .await?;
    second
        .scope(async || {
            assert_eq!(
                cache::store("shared")?.tags(["products"])?.get::<i32>("key").await?,
                Some(2)
            );
            Ok(())
        })
        .await
}

#[tokio::test]
async fn expired_metadata_does_not_resurrect_a_late_old_epoch_write() -> laravel::Result<()> {
    let application = app();
    application
        .scope(async || {
            let tagged = cache::store("memory")?.tags(["products"])?;
            let value = tagged
                .remember("key", MINUTE, || async {
                    application.travel(Duration::from_secs(26 * 3600));
                    Ok(7)
                })
                .await?;
            assert_eq!(value, 7);
            assert_eq!(
                tagged.get::<i32>("key").await?,
                None,
                "old item is still alive but its metadata expired"
            );
            tagged.put("key", 9, MINUTE).await?;
            assert_eq!(tagged.get::<i32>("key").await?, Some(9));
            application.travel(MINUTE);
            assert_eq!(tagged.get::<i32>("key").await?, None);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn dropping_pending_remember_stores_nothing_and_next_computation_can_succeed() -> laravel::Result<()> {
    use std::future::{Future, poll_fn};
    use std::task::Poll;
    app()
        .scope(async || {
            let tagged = cache::store("memory")?.tags(["products"])?;
            let entered = std::cell::Cell::new(false);
            let mut computation = Box::pin(tagged.remember::<i32, _, _>("key", MINUTE, || async {
                entered.set(true);
                std::future::pending().await
            }));
            poll_fn(|cx| {
                assert!(computation.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            assert!(entered.get());
            drop(computation);
            assert_eq!(tagged.get::<i32>("key").await?, None);
            assert_eq!(tagged.remember("key", MINUTE, || async { Ok(9) }).await?, 9);
            Ok(())
        })
        .await
}

#[cfg(feature = "redis")]
#[tokio::test]
async fn standalone_redis_views_are_admitted_without_io_but_clusters_are_rejected() -> laravel::Result<()> {
    use laravel::config::cache::RedisStore;
    use laravel::config::redis::ConnectionConfig;
    Application::configure()
        .replace_env(Env::default())
        .with_config(|config, _| {
            config
                .redis
                .add_connection("tag-server", ConnectionConfig::new("redis://127.0.0.1:1"));
            config
                .redis
                .add_connection("tag-cluster", ConnectionConfig::cluster(["redis://127.0.0.1:1"]));
            config
                .cache
                .add_store("tag-server", RedisStore::new().connection("tag-server"));
            config
                .cache
                .add_store("tag-cluster", RedisStore::new().connection("tag-cluster"));
        })
        .create()
        .scope(async || {
            assert!(cache::store("tag-server")?.tags(["products"]).is_ok());
            assert!(cache::store("tag-cluster")?.tags(["products"]).is_err());
            Ok(())
        })
        .await
}

#[tokio::test]
async fn tagged_values_keep_null_type_error_and_forget_contracts() -> laravel::Result<()> {
    app()
        .scope(async || {
            let repository = cache::store("memory")?;
            let tagged = repository.tags(["products"])?;
            tagged.put("nullable", None::<i32>, MINUTE).await?;
            assert_eq!(tagged.get::<Option<i32>>("nullable").await?, Some(None));
            assert_eq!(
                tagged
                    .remember::<Option<i32>, _, _>("nullable", MINUTE, || async { panic!("cached null is a hit") })
                    .await?,
                None
            );
            tagged.put("typed", "old schema", MINUTE).await?;
            assert!(tagged.get::<i32>("typed").await.is_err());
            assert_eq!(tagged.remember("typed", MINUTE, || async { Ok(7) }).await?, 7);
            repository.put("typed", 11, MINUTE).await?;
            assert!(tagged.forget("typed").await?);
            assert!(!tagged.forget("typed").await?);
            assert_eq!(tagged.get::<i32>("typed").await?, None);
            assert_eq!(repository.get::<i32>("typed").await?, Some(11));
            Ok(())
        })
        .await
}

#[tokio::test]
async fn a_paused_old_writer_cannot_repopulate_the_invalidated_namespace() -> laravel::Result<()> {
    use std::future::{Future, poll_fn};
    use std::task::Poll;
    app()
        .scope(async || {
            let tagged = cache::store("memory")?.tags(["products"])?;
            let (release, resumed) = tokio::sync::oneshot::channel();
            let entered = std::cell::Cell::new(false);
            let mut writer = Box::pin(tagged.remember("key", MINUTE, || async {
                entered.set(true);
                resumed.await.map_err(laravel::Error::from)?;
                Ok(7_i32)
            }));
            poll_fn(|cx| {
                assert!(writer.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            assert!(entered.get());
            tagged.invalidate().await?;
            release.send(()).unwrap();
            assert_eq!(writer.await?, 7);
            assert_eq!(tagged.get::<i32>("key").await?, None);
            Ok(())
        })
        .await
}

/// Run against an explicitly owned standalone Redis service, including CI's Redis service.
/// LARAVEL_TEST_REDIS_URL selects it; LARAVEL_TAG_TEST_REDIS_OWNED=true confirms isolated use.
/// An optional LARAVEL_TAG_TEST_PREFIX scopes external cleanup instrumentation; every run adds
/// a fresh suffix. The caller owns service cleanup; item TTL is MINUTE and metadata TTL is 25h.
#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL and LARAVEL_TAG_TEST_REDIS_OWNED=true"]
async fn redis_views_share_invalidation_and_keep_their_admitted_connection() -> laravel::Result<()> {
    use laravel::config::cache::RedisStore;
    use laravel::config::redis::ConnectionConfig;
    assert_eq!(
        std::env::var("LARAVEL_TAG_TEST_REDIS_OWNED").as_deref(),
        Ok("true"),
        "explicit isolated Redis service ownership required"
    );
    let endpoint = std::env::var("LARAVEL_TEST_REDIS_URL").expect("explicit owned Redis endpoint required");
    let prefix = format!(
        "{}{}:",
        std::env::var("LARAVEL_TAG_TEST_PREFIX").unwrap_or_else(|_| "cache-tags-".into()),
        laravel::str::random(32)
    );
    let url = url::Url::parse(&endpoint)?;
    assert_eq!(url.scheme(), "redis");
    assert!(
        url.username().is_empty() && url.password().is_none(),
        "this isolated test expects no credentials"
    );
    let application = || {
        Application::configure()
            .replace_env(Env::default())
            .with_config({
                let endpoint = endpoint.clone();
                let prefix = prefix.clone();
                move |config, _| {
                    config.cache.prefix = prefix.clone();
                    config.redis.add_connection(
                        "tag-proof",
                        ConnectionConfig::new(endpoint)
                            .connect_timeout(Duration::from_millis(250))
                            .response_timeout(Duration::from_millis(250)),
                    );
                    config
                        .cache
                        .add_store("tag-proof", RedisStore::new().connection("tag-proof"));
                }
            })
            .create()
    };
    let first = application();
    let second = application();
    first
        .scope(async || {
            cache::store("tag-proof")?
                .tags(["products"])?
                .put("shared", 7, MINUTE)
                .await
        })
        .await?;
    second
        .scope(async || {
            let tagged = cache::store("tag-proof")?.tags(["products"])?;
            assert_eq!(tagged.get::<i32>("shared").await?, Some(7));
            tagged.invalidate().await
        })
        .await?;
    first
        .scope(async || {
            let tagged = cache::store("tag-proof")?.tags(["products"])?;
            assert_eq!(tagged.get::<i32>("shared").await?, None);
            let old = tagged
                .remember("late", MINUTE, || async {
                    second
                        .scope(async || cache::store("tag-proof")?.tags(["products"])?.invalidate().await)
                        .await?;
                    Ok(11_i32)
                })
                .await?;
            assert_eq!(old, 11);
            assert_eq!(tagged.get::<i32>("late").await?, None);
            laravel::redis::manager().add_connection("tag-proof", ConnectionConfig::cluster(["redis://127.0.0.1:1"]));
            assert!(cache::store("tag-proof")?.tags(["products"]).is_err());
            tagged.put("pinned", 13, MINUTE).await?;
            assert_eq!(tagged.get::<i32>("pinned").await?, Some(13));
            assert!(tagged.forget("pinned").await?);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn overriding_a_builtin_driver_does_not_inherit_its_tag_capability() -> laravel::Result<()> {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let opened = Arc::new(AtomicUsize::new(0));
    Application::configure()
        .replace_env(Env::default())
        .with_services({
            let opened = Arc::clone(&opened);
            move |services| {
                services.cache().extend("memory", move |_, _| {
                    opened.fetch_add(1, Ordering::SeqCst);
                    async { Ok(cache::MemoryStore::default()) }
                });
            }
        })
        .create()
        .scope(async || {
            assert!(cache::store("memory")?.tags(["products"]).is_err());
            assert_eq!(opened.load(Ordering::SeqCst), 0);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn tagged_view_api_admission() -> laravel::Result<()> {
    app()
        .scope(async || {
            let tagged: TaggedCache = cache::store("memory")?.tags(["products"])?;
            fn send_sync<T: Send + Sync>() {}
            fn send<T: Send>(value: T) -> T {
                value
            }
            send_sync::<TaggedCache>();
            assert_eq!(send(tagged.get::<i32>("missing")).await?, None);
            tagged.put("summary", 7, MINUTE).await?;
            assert_eq!(tagged.get::<i32>("summary").await?, Some(7));
            assert_eq!(tagged.remember("summary", MINUTE, || async { Ok(8) }).await?, 7);
            assert!(tagged.forget("summary").await?);
            tagged.invalidate().await?;
            Ok(())
        })
        .await
}
