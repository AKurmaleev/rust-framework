#![deny(unused_must_use, clippy::let_underscore_must_use, clippy::unused_result_ok)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel_facade::Application;
use laravel_facade::config::Env;

use crate::Result;
use crate::cache::{self, Repository, Store, TagError, TagInvalidationError, TagInvalidationState, TagStore};

const MINUTE: Duration = Duration::from_secs(60);

fn app() -> Application {
    Application::configure().replace_env(Env::default()).create()
}

fn repository(backend: &FaultStore) -> Repository {
    Repository::new("fault", "".into(), Arc::new(backend.clone()), 0)
}

#[derive(Clone, Default)]
struct FaultStore {
    values: cache::MemoryStore,
    faults: Arc<Mutex<Faults>>,
}

#[derive(Default)]
struct Faults {
    cas: usize,
    fail_cas: Vec<(usize, bool)>,
    reject_cas: bool,
    reject_add: bool,
    adds: usize,
    pending_cas: Option<usize>,
    lose_add_once: bool,
    reads: usize,
    puts: usize,
    fail_read: bool,
    fail_put: bool,
    lose_cas_once: bool,
    erase_metadata_once: bool,
    metadata_keys: Vec<String>,
    last_add_ttl: Option<Duration>,
    fail_adds: Vec<(usize, bool)>,
    corrupt_metadata_once: bool,
}

// Only this owning-crate test module can inject a non-built-in backend into an authority.
// TaggedCache, Repository and MemoryStore orchestration remain real; faults are storage outcomes.
impl Store for FaultStore {
    fn tagged_store(&self) -> Result<Option<TagStore>> {
        Ok(Some(TagStore::new(Arc::new(self.clone()))))
    }

    async fn get(&self, key: &str) -> Result<Option<String>> {
        let (fail, erase, corrupt) = {
            let mut faults = self.faults.lock().unwrap();
            faults.reads += 1;
            let erase = faults.erase_metadata_once && faults.metadata_keys.iter().any(|metadata| metadata == key);
            if erase {
                faults.erase_metadata_once = false;
            }
            let corrupt = faults.corrupt_metadata_once && faults.metadata_keys.iter().any(|metadata| metadata == key);
            if corrupt {
                faults.corrupt_metadata_once = false;
            }
            (faults.fail_read, erase, corrupt)
        };
        if corrupt {
            return Ok(Some("42".into()));
        }
        if erase {
            Store::forget(&self.values, key).await?;
        }
        if fail {
            return Err(crate::abort_with(503, "read failed"));
        }
        Store::get(&self.values, key).await
    }

    async fn put(&self, key: &str, value: String, ttl: Duration) -> Result<()> {
        let fail = {
            let mut faults = self.faults.lock().unwrap();
            faults.puts += 1;
            faults.fail_put
        };
        if fail {
            return Err(crate::abort_with(503, "item write failed"));
        }
        Store::put(&self.values, key, value, ttl).await
    }

    async fn add(&self, key: &str, value: String, ttl: Duration) -> Result<bool> {
        let (reject, lose, fail) = {
            let mut faults = self.faults.lock().unwrap();
            faults.adds += 1;
            faults.metadata_keys.push(key.to_owned());
            faults.last_add_ttl = Some(ttl);
            (
                faults.reject_add,
                std::mem::take(&mut faults.lose_add_once),
                faults
                    .fail_adds
                    .iter()
                    .find(|(call, _)| *call == faults.adds)
                    .map(|(_, applied)| *applied),
            )
        };
        if let Some(applied) = fail {
            if applied {
                Store::add(&self.values, key, value, ttl).await?;
            }
            return Err(crate::abort_with(503, "epoch add acknowledgement lost"));
        }
        if lose {
            Store::add(
                &self.values,
                key,
                serde_json::to_string("winning-epoch-after-invalidation")?,
                ttl,
            )
            .await?;
            return Ok(false);
        }
        if reject {
            return Ok(false);
        }
        Store::add(&self.values, key, value, ttl).await
    }

    async fn increment(&self, key: &str, by: i64) -> Result<Option<i64>> {
        Store::increment(&self.values, key, by).await
    }
    async fn forget(&self, key: &str) -> Result<bool> {
        Store::forget(&self.values, key).await
    }
    async fn flush(&self) -> Result<()> {
        Store::flush(&self.values).await
    }
    async fn compare_and_swap(&self, key: &str, current: Option<&str>, new: String, ttl: Duration) -> Result<bool> {
        let (attempt, fail, reject, pending, lose) = {
            let mut faults = self.faults.lock().unwrap();
            faults.cas += 1;
            (
                faults.cas,
                faults
                    .fail_cas
                    .iter()
                    .find(|(call, _)| *call == faults.cas)
                    .map(|(_, applied)| *applied),
                faults.reject_cas,
                faults.pending_cas == Some(faults.cas),
                std::mem::take(&mut faults.lose_cas_once),
            )
        };
        if lose {
            Store::compare_and_swap(
                &self.values,
                key,
                current,
                serde_json::to_string("concurrent-invalidation-epoch")?,
                ttl,
            )
            .await?;
            return Ok(false);
        }
        if pending {
            return std::future::pending().await;
        }
        if reject {
            return Ok(false);
        }
        if let Some(applied) = fail {
            if applied {
                Store::compare_and_swap(&self.values, key, current, new, ttl).await?;
            }
            return Err(crate::abort_with(503, format!("write {attempt} acknowledgement lost")));
        }
        Store::compare_and_swap(&self.values, key, current, new, ttl).await
    }
}

#[tokio::test]
async fn partial_invalidation_retains_every_cause_and_attempts_later_tags() -> Result<()> {
    let backend = FaultStore::default();
    app()
        .scope(async || {
            let tags = repository(&backend).tags(["first", "second", "third"])?;
            tags.put("summary", 7, MINUTE).await?;
            backend.faults.lock().unwrap().fail_cas = vec![(1, true), (2, false)];
            let error = tags.invalidate().await.unwrap_err();
            let partial = error
                .downcast_ref::<TagInvalidationError>()
                .expect("checked partial outcome");
            assert_eq!(partial.completed(), &["third"]);
            assert!(
                std::error::Error::source(partial)
                    .unwrap()
                    .to_string()
                    .contains("write 1 acknowledgement lost")
            );
            assert_eq!(
                partial
                    .failures()
                    .iter()
                    .map(|failure| failure.tag())
                    .collect::<Vec<_>>(),
                ["first", "second"]
            );
            for (index, failure) in partial.failures().iter().enumerate() {
                assert_eq!(failure.state(), TagInvalidationState::Uncertain);
                assert!(
                    failure
                        .error()
                        .to_string()
                        .contains(&format!("write {} acknowledgement lost", index + 1))
                );
            }
            tags.invalidate().await?;
            assert_eq!(tags.get::<i32>("summary").await?, None);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn initialization_and_rotation_contention_are_typed_and_bounded_to_eight_attempts() -> Result<()> {
    let backend = FaultStore::default();
    app()
        .scope(async || {
            let tagged = repository(&backend).tags(["products"])?;
            backend.faults.lock().unwrap().reject_add = true;
            let error = tagged.get::<i32>("key").await.unwrap_err();
            assert!(error.downcast_ref::<TagError>().is_some(), "typed contention");
            assert_eq!(backend.faults.lock().unwrap().adds, 8);
            backend.faults.lock().unwrap().reject_add = false;
            tagged.put("key", 7, MINUTE).await?;
            backend.faults.lock().unwrap().reject_cas = true;
            let error = tagged.invalidate().await.unwrap_err();
            let partial = error.downcast_ref::<TagInvalidationError>().unwrap();
            assert_eq!(partial.failures()[0].state(), TagInvalidationState::Unchanged);
            assert!(partial.failures()[0].error().downcast_ref::<TagError>().is_some());
            assert_eq!(backend.faults.lock().unwrap().cas, 8);
            assert_eq!(tagged.get::<i32>("key").await?, Some(7));
            backend.faults.lock().unwrap().reject_cas = false;
            tagged.invalidate().await?;
            assert_eq!(tagged.get::<i32>("key").await?, None);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn canceled_invalidation_keeps_completed_rotations_and_retry_can_finish() -> Result<()> {
    use std::future::{Future, poll_fn};
    use std::task::Poll;
    let backend = FaultStore::default();
    app()
        .scope(async || {
            let repository = repository(&backend);
            let first = repository.tags(["first"])?;
            let second = repository.tags(["second"])?;
            let third = repository.tags(["third"])?;
            for tagged in [&first, &second, &third] {
                tagged.put("key", 7, MINUTE).await?;
            }
            let all = repository.tags(["first", "second", "third"])?;
            backend.faults.lock().unwrap().pending_cas = Some(2);
            let mut invalidation = Box::pin(all.invalidate());
            poll_fn(|cx| {
                assert!(invalidation.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            drop(invalidation);
            assert_eq!(first.get::<i32>("key").await?, None);
            assert_eq!(second.get::<i32>("key").await?, Some(7));
            assert_eq!(third.get::<i32>("key").await?, Some(7));
            backend.faults.lock().unwrap().pending_cas = None;
            all.invalidate().await?;
            assert_eq!(second.get::<i32>("key").await?, None);
            assert_eq!(third.get::<i32>("key").await?, None);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn losing_initialization_reads_the_winner_instead_of_overwriting_it() -> Result<()> {
    let backend = FaultStore::default();
    app()
        .scope(async || {
            let tagged = repository(&backend).tags(["products"])?;
            backend.faults.lock().unwrap().lose_add_once = true;
            tagged.put("key", 7, MINUTE).await?;
            assert_eq!(tagged.get::<i32>("key").await?, Some(7));
            tagged.invalidate().await?;
            assert_eq!(tagged.get::<i32>("key").await?, None);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn rejected_inputs_perform_no_backend_reads_or_writes() -> Result<()> {
    let backend = FaultStore::default();
    app()
        .scope(async || {
            let repository = repository(&backend);
            assert!(repository.tags(["duplicate", "duplicate"]).is_err());
            let tagged = repository.tags(["products"])?;
            assert!(tagged.get::<i32>(&"x".repeat(1025)).await.is_err());
            assert!(tagged.forget(&"x".repeat(1025)).await.is_err());
            assert!(tagged.put("key", 1, Duration::ZERO).await.is_err());
            assert!(
                tagged
                    .remember::<i32, _, _>("key", Duration::MAX, || async { panic!("must reject before callback") })
                    .await
                    .is_err()
            );
            let faults = backend.faults.lock().unwrap();
            assert_eq!((faults.reads, faults.puts, faults.adds, faults.cas), (0, 0, 0, 0));
            Ok(())
        })
        .await
}

#[tokio::test]
async fn backend_and_callback_errors_are_not_cache_misses_or_successful_writes() -> Result<()> {
    let backend = FaultStore::default();
    app()
        .scope(async || {
            let tagged = repository(&backend).tags(["products"])?;
            backend.faults.lock().unwrap().fail_read = true;
            let error = tagged
                .remember::<i32, _, _>("key", MINUTE, || async { panic!("outage must not compute") })
                .await
                .unwrap_err();
            assert!(error.to_string().contains("read failed"));
            let error = tagged.invalidate().await.unwrap_err();
            let partial = error.downcast_ref::<TagInvalidationError>().unwrap();
            assert!(partial.completed().is_empty());
            assert_eq!(partial.failures()[0].state(), TagInvalidationState::Unchanged);
            assert!(partial.failures()[0].error().to_string().contains("read failed"));
            backend.faults.lock().unwrap().fail_read = false;
            let error = tagged
                .remember::<i32, _, _>("key", MINUTE, || async {
                    Err(crate::abort_with(502, "callback failed"))
                })
                .await
                .unwrap_err();
            assert!(error.to_string().contains("callback failed"));
            assert_eq!(tagged.get::<i32>("key").await?, None);
            backend.faults.lock().unwrap().fail_put = true;
            assert!(
                tagged
                    .remember("key", MINUTE, || async { Ok(7) })
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("item write failed")
            );
            backend.faults.lock().unwrap().fail_put = false;
            assert_eq!(tagged.get::<i32>("key").await?, None);
            assert_eq!(tagged.remember("key", MINUTE, || async { Ok(9) }).await?, 9);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn rotation_retries_a_conflict_against_the_new_winner() -> Result<()> {
    let backend = FaultStore::default();
    app()
        .scope(async || {
            let tagged = repository(&backend).tags(["products"])?;
            tagged.put("key", 7, MINUTE).await?;
            backend.faults.lock().unwrap().lose_cas_once = true;
            tagged.invalidate().await?;
            assert_eq!(backend.faults.lock().unwrap().cas, 2);
            assert_eq!(tagged.get::<i32>("key").await?, None);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn missing_metadata_is_recreated_fresh_while_old_values_are_still_alive() -> Result<()> {
    let backend = FaultStore::default();
    app()
        .scope(async || {
            let tagged = repository(&backend).tags(["products"])?;
            tagged.put("key", 7, MINUTE).await?;
            assert_eq!(
                backend.faults.lock().unwrap().last_add_ttl,
                Some(Duration::from_secs(90000))
            );
            backend.faults.lock().unwrap().erase_metadata_once = true;
            assert_eq!(tagged.get::<i32>("key").await?, None);
            tagged.put("key", 9, MINUTE).await?;
            assert_eq!(tagged.get::<i32>("key").await?, Some(9));
            Ok(())
        })
        .await
}

#[tokio::test]
async fn failed_epoch_creation_reports_uncertainty_and_retry_recovers() -> Result<()> {
    let backend = FaultStore::default();
    app()
        .scope(async || {
            let tagged = repository(&backend).tags(["first", "second", "third"])?;
            backend.faults.lock().unwrap().fail_adds = vec![(1, true), (2, false)];
            let error = tagged.invalidate().await.unwrap_err();
            let partial = error.downcast_ref::<TagInvalidationError>().unwrap();
            assert_eq!(partial.completed(), &["third"]);
            assert_eq!(partial.failures().len(), 2);
            for failure in partial.failures() {
                assert_eq!(failure.state(), TagInvalidationState::Uncertain);
                assert!(failure.error().to_string().contains("epoch add acknowledgement lost"));
            }
            tagged.invalidate().await?;
            tagged.put("key", 7, MINUTE).await?;
            assert_eq!(tagged.get::<i32>("key").await?, Some(7));
            Ok(())
        })
        .await
}

#[tokio::test]
async fn malformed_metadata_is_an_error_not_a_cache_miss_or_silent_reset() -> Result<()> {
    let backend = FaultStore::default();
    app()
        .scope(async || {
            let tagged = repository(&backend).tags(["products"])?;
            tagged.put("key", 7, MINUTE).await?;
            backend.faults.lock().unwrap().corrupt_metadata_once = true;
            assert!(
                tagged
                    .remember::<i32, _, _>("key", MINUTE, || async { panic!("bad metadata must not compute") })
                    .await
                    .is_err()
            );
            backend.faults.lock().unwrap().corrupt_metadata_once = true;
            let error = tagged.invalidate().await.unwrap_err();
            let partial = error.downcast_ref::<TagInvalidationError>().unwrap();
            assert_eq!(partial.failures()[0].state(), TagInvalidationState::Unchanged);
            assert_eq!(tagged.get::<i32>("key").await?, Some(7));
            Ok(())
        })
        .await
}
