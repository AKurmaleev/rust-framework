use super::QueueManagerInternals as _;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tracing::Instrument;

use super::attempt::{Effects, Requested};
use super::batch::{self, BatchChanges, BatchId, Ended};
use super::chain::{Chain, EncodedJob};
use super::fake::Dispatched;
use super::job::__Registration;
use super::queueable::{MissingModels, Undecodable};
use super::{Attempt, JobId};
use crate::context::{Context, Internals, Values};
use crate::errors::panic;
use crate::{Error, Result};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Payload {
    pub(crate) version: u32,
    #[serde(
        default,
        deserialize_with = "super::wire::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) model_data_version: Option<u32>,
    #[serde(
        default,
        deserialize_with = "super::wire::requirements",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) required_capabilities: Option<Vec<String>>,
    #[serde(
        default,
        deserialize_with = "super::wire::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) unique: Option<super::wire::IgnoredMetadata>,
    #[serde(flatten, skip_serializing)]
    pub(crate) unknown_fields: super::wire::UnknownFields,
    pub(crate) id: JobId,
    pub(crate) job: String,
    /// What `queue:work` and `queue:failed` call the job, when the job's name doesn't say, such
    /// as the workflow a framework job advances.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) display_name: Option<String>,
    pub(crate) data: Value,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub(crate) context: Map<String, Value>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub(crate) hidden_context: Map<String, Value>,
    pub(crate) dispatched_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) deduplication_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub debounce_id: Option<String>,
    #[serde(default, skip_serializing_if = "Chain::is_empty")]
    pub(crate) chain: Chain,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch: Option<BatchId>,
    /// The W3C Trace Context fields of the span that pushed the job, which its runs continue.
    #[cfg(feature = "opentelemetry")]
    #[serde(default, skip_serializing_if = "std::collections::HashMap::is_empty")]
    pub(crate) trace: std::collections::HashMap<String, String>,
    #[cfg(not(feature = "opentelemetry"))]
    #[serde(default, deserialize_with = "super::wire::present", skip_serializing)]
    pub(crate) trace: Option<super::wire::IgnoredMetadata>,
    /// The job's models as they were dispatched, which a queue fake's assertions read.
    #[serde(skip)]
    pub(crate) dispatched: Dispatched,
}

#[derive(Debug)]
pub struct Ran {
    pub outcome: Outcome,
    pub chain: Chain,
    pub batch: BatchChanges,
    pub(crate) context: Option<ContextValues>,
}

pub(crate) type ContextValues = (Map<String, Value>, Map<String, Value>);

impl Ran {
    fn ended(outcome: Outcome) -> Self {
        Self {
            outcome,
            chain: Chain::default(),
            batch: BatchChanges::default(),
            context: None,
        }
    }

    pub fn failed(error: Error) -> Self {
        Self::ended(Outcome::Failed { error, retry: false })
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Place<'a> {
    pub connection: &'a str,
    pub queue: &'a str,
    pub number: u32,
}

impl Payload {
    pub fn new(job: EncodedJob, values: &Values) -> Self {
        Self {
            version: job.version,
            model_data_version: job.model_data_version,
            required_capabilities: job.required_capabilities,
            unique: job.unique,
            unknown_fields: job.unknown_fields,
            id: job.id,
            job: job.job,
            display_name: None,
            data: job.data,
            context: values.logged.clone(),
            hidden_context: values.hidden().clone(),
            dispatched_at: unix_now(),
            group: None,
            deduplication_id: None,
            debounce_id: job.debounce_id,
            chain: Chain::default(),
            batch: None,
            #[cfg(feature = "opentelemetry")]
            trace: crate::foundation::telemetry::job_trace(&tracing::Span::current()),
            #[cfg(not(feature = "opentelemetry"))]
            trace: None,
            dispatched: job.dispatched,
        }
    }

    pub(crate) fn model_data_version(&self) -> Result<u32> {
        self.unknown_fields.check(self.version)?;
        let version = super::wire::check_format(
            self.version,
            self.model_data_version,
            self.required_capabilities.as_deref(),
            self.unique.is_some(),
            super::SUPPORTED_WIRE_CAPABILITIES,
            false,
        )?;
        self.chain.check_wire()?;
        Ok(version)
    }

    pub(crate) fn encode(&self) -> Result<String> {
        self.model_data_version()?;
        serde_json::to_string(self).map_err(|error| crate::error::fail(format!("a job couldn't be encoded: {error}")))
    }

    pub(crate) fn decode(payload: &str) -> Result<Self> {
        let payload: Self = serde_json::from_str(payload)
            .map_err(|error| crate::error::fail(format!("a queued job couldn't be read: {error}")))?;
        payload.model_data_version()?;
        Ok(payload)
    }

    pub(crate) async fn attempt(&self, place: Place<'_>) -> Ran {
        if let Err(error) = self.model_data_version() {
            return Ran::failed(error);
        }
        let cancelled = match self.batch {
            Some(id) => self.in_context(batch::is_cancelled(id)).await,
            None => Ok(false),
        };

        match cancelled {
            Ok(true) => Ran::ended(Outcome::Skipped),
            Ok(false) => self.run(place).await,
            Err(error) => Ran::ended(Outcome::Failed { error, retry: true }),
        }
    }

    pub async fn run(&self, place: Place<'_>) -> Ran {
        let model_data_version = match self.model_data_version() {
            Ok(version) => version,
            Err(error) => return Ran::failed(error),
        };

        self.in_context(async {
            let registered = match __Registration::find(&self.job) {
                Ok(registered) => registered,
                Err(error) => return Ran::failed(error),
            };
            if super::debounce::superseded(self).await {
                return Ran::ended(Outcome::Debounced);
            }
            let attempt = Arc::new(Attempt::new(self, registered.name(), place));
            let handle =
                match panic::catch(registered.run(model_data_version, self.data.clone(), Arc::clone(&attempt))).await {
                    Ok(handle) => handle,
                    Err(error) => return Ran::ended(unrestorable(registered, error)),
                };
            let result = panic::catch(handle).await;
            let Effects {
                requested,
                chain: jobs,
                batch,
            } = attempt.take_effects();
            let chain = Chain {
                jobs,
                connection: self.chain.connection.clone(),
                queue: self.chain.queue.clone(),
                catch: self.chain.catch.clone(),
            };

            let outcome = match (requested, result) {
                (Some(Requested::Fail(error)), _) => Outcome::Failed { error, retry: false },
                (_, Err(error)) => Outcome::Failed { error, retry: true },
                (Some(Requested::Settle(error)), Ok(())) => Outcome::Settled(error),
                (Some(Requested::Release(delay)), Ok(())) => Outcome::Released(delay),
                (Some(Requested::Delete), Ok(())) => Outcome::Deleted,
                (None, Ok(())) => Outcome::Succeeded,
            };
            let values = Context::expect("a queued job").values();
            Ran {
                outcome,
                chain,
                batch,
                context: Some((values.logged.clone(), values.hidden().clone())),
            }
        })
        .await
    }

    pub(crate) async fn finish(
        &self,
        outcome: &Outcome,
        chain: Chain,
        mut changes: BatchChanges,
        context: Option<&ContextValues>,
    ) -> Result<()> {
        self.model_data_version()?;
        let ended = match outcome {
            Outcome::Succeeded | Outcome::Deleted => Some(Ended::Succeeded),
            Outcome::Skipped | Outcome::Debounced | Outcome::MissingModels => Some(Ended::Skipped),
            Outcome::Settled(_) => Some(Ended::Failed),
            Outcome::Released(_) | Outcome::Failed { .. } => None,
        };
        let settled = match outcome {
            Outcome::Settled(error) => Some(error),
            _ => None,
        };
        if let Some(id) = self.batch {
            if ended == Some(Ended::Succeeded) {
                changes.chained = chain
                    .member_ids()
                    .filter(|member| !self.chain.member_ids().any(|own| own == *member))
                    .collect();
            }
            self.in_context_with(context, async {
                let context = Context::expect("a batched job");
                batch::settle(id, self.id, ended, settled, &self.chain, changes, &context).await
            })
            .await?;
        }
        if ended != Some(Ended::Succeeded) {
            return Ok(());
        }

        self.in_context_with(context, async {
            let context = Context::expect("a chained job");
            chain.dispatch_next(&context, context.values(), self.batch).await
        })
        .await
    }

    pub(crate) async fn run_once(&self, connection: &str, queue: &str) -> Result<()> {
        self.model_data_version()?;
        let place = Place {
            connection,
            queue,
            number: 1,
        };
        let span = self.span(place);

        async {
            let Ran {
                outcome,
                chain,
                batch,
                context,
            } = self.attempt(place).await;
            let finished = self.finish(&outcome, chain, batch, context.as_ref()).await;

            match outcome {
                Outcome::Failed { error, .. } => {
                    crate::foundation::telemetry::fail(&tracing::Span::current(), &error);
                    if let Err(error) = finished {
                        self.report(error, context.as_ref()).await;
                    }
                    self.run_failed_hook(place, &error, context.as_ref()).await;
                    Err(error)
                }
                Outcome::Settled(error) => {
                    crate::foundation::telemetry::fail(&tracing::Span::current(), &error);
                    finished
                }
                _ => finished,
            }
        }
        .instrument(span)
        .await
    }

    pub fn span(&self, place: Place<'_>) -> tracing::Span {
        let manager = Context::current().map(|context| super::QueueManager::of(context.services()));
        tracing::info_span!(
            target: crate::foundation::telemetry::QUEUE_TARGET,
            "job",
            id = %self.id,
            job = %self.job,
            connection = place.connection,
            queue = place.queue,
            attempt = place.number,
            otel.name = %self.job,
            otel.kind = "consumer",
            otel.status_code = tracing::field::Empty,
            messaging.system = manager.as_ref().and_then(|manager| manager.messaging_system(place.connection)),
            messaging.operation.name = "process",
            messaging.operation.type = "process",
            messaging.destination.name = place.queue,
            messaging.message.id = %self.id,
        )
    }

    pub(crate) async fn run_failed_hook(&self, place: Place<'_>, error: &Error, values: Option<&ContextValues>) {
        let model_data_version = match self.model_data_version() {
            Ok(version) => version,
            Err(protocol) => {
                self.report(protocol, values).await;
                return;
            }
        };
        self.in_context_with(values, async {
            let context = Context::expect("a failed job's chain");
            if let Some(id) = self.batch {
                let recorded = batch::settle(
                    id,
                    self.id,
                    Some(Ended::Failed),
                    Some(error),
                    &self.chain,
                    BatchChanges::default(),
                    &context,
                );
                if let Err(error) = recorded.await {
                    context.report(error);
                }
            }
            self.chain.call_catch(error, &context).await;
        })
        .await;
        let Ok(registered) = __Registration::find(&self.job) else {
            return;
        };

        self.in_context_with(values, async {
            let attempt = Attempt::new(self, registered.name(), place);
            // A job that couldn't be restored to run has already reported why...
            let failed =
                match panic::catch(registered.failed(model_data_version, self.data.clone(), error, &attempt)).await {
                    Ok(failed) => panic::catch(failed).await,
                    Err(_) if is_unrestorable(error) => Ok(()),
                    Err(restoring) => Err(restoring),
                };
            if let Err(error) = failed {
                Context::expect("a failed job's hook").report(error);
            }
        })
        .await;
    }

    pub(crate) async fn report(&self, error: Error, values: Option<&ContextValues>) {
        self.in_context_with(values, async { Context::expect("a failed job").report(error) })
            .await;
    }

    pub(crate) async fn in_context<F: Future>(&self, future: F) -> F::Output {
        self.in_context_with(None, future).await
    }

    /// Run `future` in a fresh context with `values`, the values a run of the job ended with, or
    /// without them, the values the job was dispatched with.
    pub(crate) async fn in_context_with<F: Future>(&self, values: Option<&ContextValues>, future: F) -> F::Output {
        let context = Context::expect("a queued job").fresh();
        let (logged, hidden) = values.map_or_else(
            || (self.context.clone(), self.hidden_context.clone()),
            |(logged, hidden)| (logged.clone(), hidden.clone()),
        );
        context.restore_values(logged, hidden);

        context.scope(future).await
    }
}

/// How a job ends when it couldn't be restored from its payload: deleted when a model is gone,
/// unless the job asks to fail, failed for good when a model is gone or the data doesn't decode,
/// and retried when a query failed.
fn unrestorable(registered: &__Registration, error: Error) -> Outcome {
    if error.is::<MissingModels>() && !registered.options().fail_when_missing_models {
        crate::foundation::telemetry::logging(
            &error,
            || tracing::info!(target: "laravel::queue", job = registered.name(), %error, "Deleted a job whose models are gone"),
        );

        return Outcome::MissingModels;
    }
    let retry = !is_unrestorable(&error);

    Outcome::Failed { error, retry }
}

fn is_unrestorable(error: &Error) -> bool {
    error.is::<MissingModels>() || error.is::<Undecodable>()
}

#[derive(Debug)]
pub enum Outcome {
    Succeeded,
    Released(Duration),
    /// The job deleted itself, and its chain continues.
    Deleted,
    Debounced,
    Skipped,
    /// The job was deleted without running because a model is gone, which ends its chain.
    MissingModels,
    Failed {
        error: Error,
        retry: bool,
    },
    /// The job failed for good, and already dealt with the failure, so the queue only deletes it.
    Settled(Error),
}

pub(crate) fn unix_now() -> i64 {
    let elapsed = crate::clock::system_now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();

    i64::try_from(elapsed.as_secs()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEGACY: &str = r#"{"version":1,"id":"00000000-0000-4000-8000-000000000001","job":"products.rebuild","data":{"product":{"connection":"ordinary-key-component","key":42}},"dispatched_at":0}"#;
    const IDENTITY: &str = r#"{"version":2,"model_data_version":2,"required_capabilities":["model-data-v2"],"id":"00000000-0000-4000-8000-000000000001","job":"products.rebuild","data":{"product":{"connection":"warehouse_a","key":42}},"dispatched_at":0}"#;

    fn extra(root: &str, field: &str) -> String {
        format!("{},{field}}}", root.strip_suffix('}').unwrap())
    }

    #[test]
    fn golden_envelopes_preserve_legacy_and_select_model_data_independently() {
        for (golden, expected) in [(LEGACY, 1), (IDENTITY, 2)] {
            let payload = Payload::decode(golden).unwrap();
            assert_eq!(payload.model_data_version().unwrap(), expected);
            assert_eq!(payload.encode().unwrap(), golden);
        }
        let legacy = Payload::decode(&extra(LEGACY, r#""ordinary_future_metadata":{"nested":[1,null]}"#)).unwrap();
        assert_eq!(
            legacy.encode().unwrap(),
            LEGACY,
            "V1 unknown metadata stays ignored, not re-emitted"
        );
        let traced = Payload::decode(&extra(IDENTITY, r#""trace":{}"#)).unwrap();
        assert_eq!(
            traced.model_data_version().unwrap(),
            2,
            "trace is known with or without telemetry"
        );
        // Structural markers only: identity-only readers never authenticate or execute these.
        let ownership = r#""unique":{"store":"coordination","namespace":"test:","key":"queue:unique:v1:[\"example\",\"products.rebuild\",\"coordination\",\"tenant:7:product:42\"]","ttl_ms":60000,"owner":"00000000000000000000000000000000","coordinator":"FIXTURE_BINDING","seal":"FIXTURE_SEAL_FOR_MODEL_DATA_1"}"#;
        let unique = r#"{"version":2,"model_data_version":1,"required_capabilities":["unique-ownership-v1"],"id":"00000000-0000-4000-8000-000000000001","job":"products.rebuild","data":{"product":42},"dispatched_at":0}"#;
        assert!(Payload::decode(&extra(unique, ownership)).is_err());
        let combined = IDENTITY.replace(r#"["model-data-v2"]"#, r#"["model-data-v2","unique-ownership-v1"]"#);
        assert!(Payload::decode(&extra(&combined, &ownership.replace("MODEL_DATA_1", "MODEL_DATA_2"))).is_err());
    }

    #[test]
    fn original_json_rejects_duplicate_or_contradictory_reserved_metadata() {
        for field in [
            r#""version":2"#,
            r#""model_data_version":2"#,
            r#""required_capabilities":["model-data-v2"]"#,
            r#""unique":null,"unique":null"#,
        ] {
            assert!(Payload::decode(&extra(IDENTITY, field)).is_err(), "{field}");
        }
        for field in [
            r#""model_data_version":null"#,
            r#""model_data_version":1"#,
            r#""required_capabilities":null"#,
            r#""required_capabilities":[]"#,
            r#""unique":null"#,
        ] {
            assert!(Payload::decode(&extra(LEGACY, field)).is_err(), "V1: {field}");
        }
        assert!(Payload::decode(&extra(IDENTITY, r#""future_execution":null"#)).is_err());
        assert!(
            Payload::decode(&IDENTITY.replace(
                r#""model_data_version":2,"required_capabilities":["model-data-v2"],"#,
                ""
            ))
            .is_err(),
            "unreleased bare V2 is not inferred"
        );
    }

    #[test]
    fn batch_links_still_ignore_unrelated_legacy_metadata() {
        let raw = r#"{"batch":{"id":"00000000-0000-4000-8000-000000000002","jobs":[],"options":{}},"ordinary_metadata":{"nested":null}}"#;
        let link: super::super::chain::Link = serde_json::from_str(raw).unwrap();
        assert!(matches!(link, super::super::chain::Link::Batch { .. }));
        assert_eq!(
            serde_json::to_value(link).unwrap(),
            serde_json::json!({
                "batch":{"id":"00000000-0000-4000-8000-000000000002","jobs":[],"options":{}}
            })
        );
    }

    #[tokio::test]
    async fn typed_execution_and_callback_entrypoints_cannot_bypass_admission() {
        let invalid = extra(
            IDENTITY,
            r#""unique":null,"batch":"00000000-0000-4000-8000-000000000002""#,
        );
        let payload: Payload = serde_json::from_str(&invalid).unwrap();
        let place = Place {
            connection: "not-opened",
            queue: "test",
            number: 1,
        };
        assert!(matches!(
            payload.attempt(place).await.outcome,
            Outcome::Failed { retry: false, .. }
        ));
        assert!(matches!(
            payload.run(place).await.outcome,
            Outcome::Failed { retry: false, .. }
        ));
        assert!(payload.run_once("not-opened", "test").await.is_err());
        let callback: super::super::callback::EncodedCallback = serde_json::from_str(r#"{"version":2,"model_data_version":2,"required_capabilities":["model-data-v2"],"callback":"not-looked-up","data":{},"unique":null}"#).unwrap();
        let error = crate::error::fail("callback fixture");
        let rejected = callback
            .run(super::super::callback::Point::Catch(None, &error))
            .await
            .unwrap_err();
        assert!(
            rejected.to_string().contains("queued wire"),
            "guard precedes registry lookup"
        );
    }
}
