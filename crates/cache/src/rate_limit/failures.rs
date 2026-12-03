//! Internal cross-crate contract for queue exception history, not an encoded CAS interface.

#![deny(unused_must_use, clippy::let_underscore_must_use, clippy::unused_result_ok)]

use std::time::{Duration, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::cache::{self, Repository};
use crate::{Error, Result};

/// A fixed first-failure window in one explicit cache authority.
#[derive(Debug)]
pub struct FailureWindow {
    cache: Repository,
    key: String,
    max: u32,
    window: Duration,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    version: u8,
    max: u32,
    window_ms: u64,
    revision: String,
    failures: u32,
    deadline_ms: u64,
}

/// The exact state observed before calling downstream middleware.
#[derive(Debug)]
pub struct Observation {
    key: String,
    store: u64,
    state: Option<State>,
    delay: Option<Duration>,
}

impl Observation {
    /// Included failures in this observation, saturated at the configured threshold.
    pub fn failure_count(&self) -> u32 {
        self.state.as_ref().map_or(0, |state| state.failures)
    }

    /// The remaining fixed window plus the queue's three-second release margin.
    pub fn delay(&self) -> Option<Duration> {
        self.delay
    }
}

impl FailureWindow {
    /// Resolve one store and validate bounded configuration before any store I/O.
    ///
    /// # Errors
    ///
    /// Rejects invalid bounds, missing stores and any authority other than a configured built-in
    /// memory store or pinned standalone Redis connection. No backend command is sent.
    pub fn new(store: &str, key: &str, max: u32, window: Duration) -> Result<Self> {
        if key.is_empty() || key.len() > 1024 || max == 0 || window.is_zero() || window > Duration::from_secs(86400) {
            return Err(invalid());
        }
        Ok(Self {
            cache: cache::manager().failure_repository(store)?,
            key: format!("queue:exceptions:v1:{}", hex::encode(Sha256::digest(key.as_bytes()))),
            max,
            window,
        })
    }

    /// Observe admission without counting a call or changing the deadline.
    ///
    /// # Errors
    ///
    /// Returns read/decoding errors or rejects incompatible/malformed state. Workers must use
    /// compatible clocks; a deadline further ahead than this policy allows is rejected.
    pub async fn observe(&self) -> Result<Observation> {
        let state = self.read().await?;
        let now = now_ms()?;
        let delay = state
            .as_ref()
            .filter(|state| state.failures >= self.max && state.deadline_ms > now)
            .map(|state| Duration::from_millis(state.deadline_ms - now) + Duration::from_secs(3));
        Ok(Observation {
            key: self.key.clone(),
            store: self.cache.identity(),
            state,
            delay,
        })
    }

    /// Reset only the unchanged admission observation, never a newer failure or reset.
    ///
    /// Returns false for an absent or replaced observation. There is no reload-and-reset retry.
    ///
    /// # Errors
    ///
    /// Rejects an observation from another key, authority or policy; propagates clock, entropy,
    /// serialization and store errors. A write error can be uncertain, not proof of rollback.
    pub async fn reset(&self, observed: Observation) -> Result<bool> {
        if observed.key != self.key || observed.store != self.cache.identity() {
            return Err(invalid());
        }
        let Some(current) = observed.state else {
            return Ok(false);
        };
        if current.max != self.max || current.window_ms != self.window_ms() {
            return Err(invalid());
        }
        let now = now_ms()?;
        let encoded = serde_json::to_string(&current)?;
        let expiry = current.deadline_ms.checked_add(3000).ok_or_else(invalid)?;
        if expiry <= now {
            return Ok(false);
        }
        let ttl = Duration::from_millis(expiry - now);
        let new = State {
            revision: crate::str::try_random(32)?,
            failures: 0,
            ..current
        };
        self.cache
            .compare_and_swap(&self.key, Some(&encoded), serde_json::to_string(&new)?, ttl)
            .await
    }

    /// Count one included failure; every write has a fresh revision, even at saturation.
    ///
    /// # Errors
    ///
    /// Propagates read, clock, entropy, serialization and write failures, or fails after eight
    /// unsuccessful CAS attempts. Only a definite CAS miss is retried, not an uncertain write.
    pub async fn hit(&self) -> Result<()> {
        for _ in 0..8 {
            let current = self.read().await?;
            let now = now_ms()?;
            let (failures, deadline_ms) = match current
                .as_ref()
                .filter(|state| state.failures > 0 && state.deadline_ms > now)
            {
                Some(state) => (state.failures.saturating_add(1).min(self.max), state.deadline_ms),
                None => (1, now.checked_add(self.window_ms()).ok_or_else(invalid)?),
            };
            let new = State {
                version: 1,
                max: self.max,
                window_ms: self.window_ms(),
                revision: crate::str::try_random(32)?,
                failures,
                deadline_ms,
            };
            let encoded = current.as_ref().map(serde_json::to_string).transpose()?;
            let ttl = Duration::from_millis(deadline_ms - now) + Duration::from_secs(3);
            if self
                .cache
                .compare_and_swap(&self.key, encoded.as_deref(), serde_json::to_string(&new)?, ttl)
                .await?
            {
                return Ok(());
            }
            tokio::task::yield_now().await;
        }
        Err(crate::error::fail(
            "exception history changed during all eight CAS attempts",
        ))
    }

    fn window_ms(&self) -> u64 {
        // Construction bounds this duration to 24 hours, including upward millisecond rounding.
        u64::try_from(self.window.as_nanos().div_ceil(1_000_000))
            .expect("a validated 24-hour window fits in u64 milliseconds")
    }

    async fn read(&self) -> Result<Option<State>> {
        let state = self.cache.get::<State>(&self.key).await?;
        let latest = now_ms()?.checked_add(self.window_ms()).ok_or_else(invalid)?;
        if state.as_ref().is_some_and(|state| {
            state.version != 1
                || state.max != self.max
                || state.window_ms != self.window_ms()
                || state.failures > self.max
                || state.revision.len() != 32
                || state.deadline_ms > latest
        }) {
            return Err(crate::error::fail(
                "exception history is malformed or uses an incompatible threshold/window policy",
            ));
        }
        Ok(state)
    }
}

fn invalid() -> Error {
    crate::error::fail(
        "exception history requires a nonempty key <=1024 bytes, positive threshold and window <=24 hours",
    )
}

fn now_ms() -> Result<u64> {
    let elapsed = crate::clock::system_now().duration_since(UNIX_EPOCH)?;
    Ok(u64::try_from(elapsed.as_millis())?)
}
