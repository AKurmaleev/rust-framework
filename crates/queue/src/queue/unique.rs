use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::{DuplicateJob, Job};
use crate::context::{Context, Internals};
use crate::{Error, Result};

type RetainedFields = (String, super::JobId, String, String, String, u64, Option<String>, u32);

// Match the existing Redis lock primitive's cap; retained TTL must never be silently shortened.
const MAX_TTL_MS: u64 = i64::MAX as u64 / 2;

/// Declaration metadata is captured before encoding, not reconstructed from job data.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Policy {
    pub(crate) store: String,
    pub(crate) namespace: String,
    pub(crate) key: String,
    pub(crate) ttl_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) coordinator: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seal: Option<String>,
}

impl std::fmt::Debug for Policy {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Policy")
            .field("store", &self.store)
            .field("ttl_ms", &self.ttl_ms)
            .field("owner_present", &self.owner.is_some())
            .field("authentication_present", &self.seal.is_some())
            .finish_non_exhaustive()
    }
}

pub(crate) const FINALIZATION_BUDGET: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy)]
pub(crate) enum FinalizationStage {
    #[cfg(feature = "database")]
    FailedRecord,
    FailureHook,
    OwnerRelease,
    NativeDelete,
    NativeFailure,
    Notification,
}

pub(crate) async fn bounded<T>(
    stage: FinalizationStage,
    future: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    tokio::time::timeout(FINALIZATION_BUDGET, future)
        .await
        .map_err(|_| UniqueError::FinalizationTimeout { stage })?
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum UniqueError {
    #[error(
        "unique finalization {stage:?} timed out after 5 seconds; external completion is unconfirmed and ownership falls back to TTL"
    )]
    FinalizationTimeout { stage: FinalizationStage },
    #[error("invalid unique job policy: {0}")]
    Invalid(&'static str),
    #[error("unique jobs do not support {0}")]
    Unsupported(&'static str),
    #[error("unique admission may have been accepted; ownership is retained until its finite TTL: {error}")]
    Uncertain { policy: Box<Policy>, error: Error },
    #[error("native settlement {native:?} completed; primary: {primary}; finalization failures: {secondary:?}")]
    Finalization {
        native: super::Failed,
        primary: Error,
        secondary: Vec<Error>,
    },
    #[error(
        "native failure settlement is unconfirmed; primary: {primary}; settlement: {settlement}; ownership is retained until TTL"
    )]
    NativeUnconfirmed { primary: Error, settlement: Error },
    #[error("native delete {native:?} completed but unique cleanup failed: {error}")]
    Cleanup { native: super::Reservation, error: Error },
    #[cfg(feature = "database")]
    #[error(
        "unique job {id} was requeued but its failed record could not be forgotten; reconcile before retrying again: {error}"
    )]
    ReplayCleanup { id: super::JobId, error: Error },
}

pub(crate) fn capture<J: Job>(job: &J, options: &super::JobOptions) -> Result<Option<Policy>> {
    if J::UNIQUE != options.unique_for.is_some() || J::UNIQUE != options.unique_via.is_some() {
        return Err(super::InvalidUniqueDeclaration.into());
    }
    let (Some(ttl), Some(store)) = (options.unique_for, options.unique_via) else {
        if options.unique_for.is_some() || options.unique_via.is_some() {
            return Err(UniqueError::Invalid("unique_for and unique_via must be supplied together").into());
        }
        return Ok(None);
    };
    if options.debounce_for.is_some() || options.max_wait.is_some() {
        return Err(UniqueError::Unsupported("debounce").into());
    }
    let ttl_ms = u64::try_from(ttl.as_millis()).map_err(|_| UniqueError::Invalid("TTL overflow"))?;
    if ttl_ms == 0 || ttl_ms > MAX_TTL_MS {
        return Err(UniqueError::Invalid("TTL must be positive, finite and representable in milliseconds").into());
    }
    let identity = job.unique_id();
    if identity.is_empty() || identity.len() > 1024 || store.is_empty() {
        return Err(
            UniqueError::Invalid("a nonempty store and business key of at most 1024 bytes are required").into(),
        );
    }
    let context = Context::current().ok_or(UniqueError::Invalid("an application context is required"))?;
    let config = context.config();
    let key = format!(
        "queue:unique:v1:{}",
        serde_json::to_string(&(config.app.name.as_str(), J::NAME, store, identity))?
    );
    Ok(Some(Policy {
        store: store.to_owned(),
        namespace: config.cache.prefix.clone(),
        key,
        ttl_ms,
        owner: None,
        coordinator: None,
        seal: None,
    }))
}

pub(crate) fn reject_links(links: &[super::chain::Link]) -> Result<()> {
    let mut pending = vec![links];
    while let Some(links) = pending.pop() {
        for link in links {
            match link {
                super::chain::Link::Job(job) => {
                    job.model_data_version()?;
                }
                super::chain::Link::Batch { batch } => batch.check_wire()?,
            }
            match link {
                super::chain::Link::Job(job)
                    if job.unique.is_some()
                        || super::job::__Registration::find(&job.job)
                            .is_ok_and(|registration| registration.requires_unique()) =>
                {
                    return Err(UniqueError::Unsupported("bulk, chains or batches").into());
                }
                super::chain::Link::Batch { batch } => {
                    pending.extend(batch.jobs.iter().map(|chain| chain.jobs.as_slice()))
                }
                super::chain::Link::Job(_) => {}
            }
        }
    }
    Ok(())
}

impl Policy {
    pub(crate) fn uncertain(&self, error: Error) -> Error {
        UniqueError::Uncertain {
            policy: Box::new(self.clone()),
            error,
        }
        .into()
    }

    fn signed_fields(&self, id: super::JobId, model_data_version: u32) -> RetainedFields {
        (
            "laravel.queue.unique.v2".to_owned(),
            id,
            self.store.clone(),
            self.namespace.clone(),
            self.key.clone(),
            self.ttl_ms,
            self.owner.clone(),
            model_data_version,
        )
    }

    pub(crate) fn validate(&self, job: &str, id: super::JobId, model_data_version: u32) -> Result<()> {
        let framed = self
            .key
            .strip_prefix("queue:unique:v1:")
            .ok_or(UniqueError::Invalid("unknown identity format"))?;
        let (app, registered, store, identity): (String, String, String, String) =
            serde_json::from_str(framed).map_err(|_| UniqueError::Invalid("invalid framed identity"))?;
        let context = Context::expect("unique job policy");
        if app != context.config().app.name
            || self.namespace != context.config().cache.prefix
            || registered != job
            || store != self.store
            || identity.is_empty()
            || identity.len() > 1024
            || self.ttl_ms == 0
            || self.ttl_ms > MAX_TTL_MS
            || self.owner.as_ref().is_some_and(|owner| owner.len() != 32)
        {
            return Err(UniqueError::Invalid(
                "retained identity, namespace, owner or lifetime is incompatible; recover by finite TTL",
            )
            .into());
        }
        super::job::__Registration::find(job)?;
        let seal = self
            .seal
            .as_deref()
            .ok_or(UniqueError::Invalid("retained policy authentication is missing"))?;
        let binding = self
            .coordinator
            .as_ref()
            .ok_or(UniqueError::Invalid("retained coordinator binding is missing"))?;
        let authenticated: (RetainedFields, String) = crate::crypt::decrypt(seal)?;
        let matches = authenticated == (self.signed_fields(id, model_data_version), binding.clone());
        if !matches {
            return Err(UniqueError::Invalid("retained policy authentication does not match this job").into());
        }
        Ok(())
    }

    pub(crate) async fn release(&self) -> Result<bool> {
        let owner = self
            .owner
            .as_deref()
            .ok_or(UniqueError::Invalid("retained owner is missing"))?;
        if Context::expect("unique job settlement").config().cache.prefix != self.namespace {
            return Err(UniqueError::Invalid("retained namespace changed; ownership expires by TTL").into());
        }
        let (repository, binding) = crate::cache::manager().unique_lock_binding(&self.store)?;
        self.check_binding(&binding)?;
        bounded(
            FinalizationStage::OwnerRelease,
            repository.restore_lock(&self.key, owner).release(),
        )
        .await
    }

    pub(crate) fn check_binding(&self, binding: &str) -> Result<()> {
        if self.coordinator.as_deref().is_some_and(|retained| retained != binding) {
            return Err(UniqueError::Invalid("retained coordinator binding changed; ownership expires by TTL").into());
        }
        Ok(())
    }

    pub(crate) async fn acquire(&mut self, id: super::JobId, model_data_version: u32) -> Result<()> {
        let (repository, binding) = crate::cache::manager().unique_lock_binding(&self.store)?;
        self.check_binding(&binding)?;
        let lock = repository.lock(&self.key, Duration::from_millis(self.ttl_ms));
        self.coordinator = Some(binding.clone());
        self.owner = Some(lock.owner().to_owned());
        self.seal = Some(crate::crypt::encrypt((
            self.signed_fields(id, model_data_version),
            binding,
        ))?);
        let acquired = lock.acquire().await.map_err(|error| self.uncertain(error))?;
        if !acquired {
            return Err(DuplicateJob.into());
        }
        self.owner = Some(lock.owner().to_owned());
        Ok(())
    }
}
