#![deny(unused_must_use, clippy::let_underscore_must_use, clippy::unused_result_ok)]

use super::{Attempt, Middleware, Next};
use crate::{Error, Result};
use std::fmt;

/// The operation whose exception-history bookkeeping could not complete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThrottleOperation {
    /// Admission failed before downstream work.
    Gate,
    /// The classifier panicked after downstream work returned an error.
    Classify,
    /// Counting an included downstream error failed.
    Count,
    /// Resetting history after completed work failed.
    Reset,
}

/// Checked bookkeeping evidence, separate from the job's business disposition.
///
/// Its display omits keys and underlying storage details. The existing reporter receives this
/// value on a best-effort basis; acceptance by a logging sink or crash durability is not promised.
#[derive(Debug, Clone)]
pub struct ThrottleDiagnostic {
    operation: ThrottleOperation,
    causes: DiagnosticCauses,
}

// Error::chain's context entries are messages, not linked Error::source nodes. Selecting its
// first entry truncates the cause chain. These two explicit links render each original Error
// with all its context/causes and retain the actual typed values for the public accessors.
#[derive(Debug, Clone)]
struct DiagnosticCauses {
    primary: Option<Error>,
    secondary: SecondaryFailure,
}

#[derive(Debug, Clone)]
struct SecondaryFailure(Error);

impl fmt::Display for DiagnosticCauses {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.primary {
            Some(primary) => write!(f, "primary provider error: {primary:#}"),
            None => fmt::Display::fmt(&self.secondary, f),
        }
    }
}

impl std::error::Error for DiagnosticCauses {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.primary.as_ref().map(|_| &self.secondary as _)
    }
}

impl fmt::Display for SecondaryFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "secondary bookkeeping error: {:#}", self.0)
    }
}

impl std::error::Error for SecondaryFailure {}

impl ThrottleDiagnostic {
    /// The failed bookkeeping operation.
    pub fn operation(&self) -> ThrottleOperation {
        self.operation
    }
    /// The unchanged provider error, when classification or counting also failed.
    pub fn primary(&self) -> Option<&Error> {
        self.causes.primary.as_ref()
    }
    /// The storage or accounting error retained for explicit inspection.
    pub fn secondary(&self) -> &Error {
        &self.causes.secondary.0
    }
    pub(crate) fn new(operation: ThrottleOperation, primary: Option<Error>, secondary: Error) -> Self {
        Self {
            operation,
            causes: DiagnosticCauses {
                primary,
                secondary: SecondaryFailure(secondary),
            },
        }
    }
}

impl fmt::Display for ThrottleDiagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "exception throttle {:?} bookkeeping failed", self.operation)
    }
}

impl std::error::Error for ThrottleDiagnostic {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.causes)
    }
}

/// Pause jobs that share a failing provider/account, using a fixed first-failure window.
///
/// The store, trusted shared key and classifier are required. Different job types using the same
/// key share history: no job-class suffix is added. The default threshold is ten included errors
/// in 600 seconds from the first error. A later blocked attempt skips downstream work and releases
/// for the remaining window plus three seconds; reaching the threshold does not restart the timer.
///
/// ```
/// use laravel::queue::{IntoMiddleware, Queueable, ThrottlesExceptions, job};
///
/// #[derive(Debug, thiserror::Error)]
/// #[error("the provider is unavailable")]
/// struct ProviderUnavailable;
///
/// #[derive(Queueable)]
/// struct CapturePayment { account_id: u64 }
///
/// #[job(retry_for = 1.hours(), backoff = 7.seconds())]
/// impl CapturePayment {
///     fn middleware(&self) -> impl IntoMiddleware {
///         ThrottlesExceptions::new(
///             "redis",
///             format!("payments:account:{}", self.account_id),
///             |error: &laravel::Error| error.is::<ProviderUnavailable>(),
///         )
///     }
///     async fn handle(self) -> laravel::Result<()> { Ok(()) }
/// }
/// ```
///
/// Configure the named built-in Redis store on a standalone connection. Memory is supported for
/// local policy tests only; it does not coordinate processes. Custom, discard, failover, database
/// cache stores and Cluster are rejected. Production qualification is limited to native database
/// queues with standalone Redis coordination; other queue compositions are not qualified.
///
/// # Errors and effects
///
/// Included errors are counted and returned unchanged for the worker's native retry/backoff.
/// Excluded errors are returned without counting or resetting. If the classifier unwinds, only
/// that callback's panic is caught: the original provider error/status/context is preserved,
/// no classification is assumed, and a `Classify` diagnostic retains the panic as secondary.
/// This does not recover from panic=abort or preempt a non-returning callback. Unlike PHP's generic
/// `ThrottlesExceptions`, this middleware does **not** consume included exceptions and release
/// using a middleware backoff. Releases still consume attempts; the worker's default is one try,
/// and `retry_for`, when set, retains its existing precedence over `tries`.
///
/// Reset requires successful leaf-handler completion and no release, delete, fail or skip. It
/// compares only the admission observation; a newer failure or reset wins, even at count
/// saturation. Admission failure (including invalid configuration) releases for 30 seconds with
/// zero downstream calls. A count fault retains the provider error plus a [`ThrottleDiagnostic`].
/// A reset fault retains successful business disposition and does not skip chain/batch finish or
/// request business replay. [`Attempt::throttle_diagnostics`] exposes evidence to surrounding
/// middleware; test attempts retain it on their result. Native finalization reports each diagnostic
/// through the existing infallible, best-effort reporter. Its error-source links render both
/// original errors with their full context/causes; no key or credentials are attached. Caller
/// error messages still require application redaction. Sink acceptance/durability is not promised.
///
/// Keys must be nonempty and at most 1,024 UTF-8 bytes. Windows are positive and at most 24 hours,
/// rounded upward to milliseconds. Counts saturate at the threshold but every included failure
/// changes a fresh random revision. Count updates make at most eight CAS attempts. Admission and
/// post-call accounting each have a five-second I/O budget within the enclosing job timeout;
/// configure provider deadlines and the overall timeout accordingly. An interrupted store write
/// may already have executed and is not blindly replayed. Records expire at the fixed deadline
/// plus three seconds; active identity cardinality is not capped by this middleware.
///
/// Only classified errors returned through [`Next`] are observed. Restoration errors, the outer
/// worker timeout, cancellation and process death are not automatically counted. This is not a
/// half-open circuit breaker, singleflight, in-flight call limit or exactly-once guarantee.
#[derive(Debug)]
pub struct ThrottlesExceptions<F> {
    store: String,
    key: String,
    classify: F,
    max: u32,
    window: std::time::Duration,
}

impl<F> ThrottlesExceptions<F> {
    /// Set a positive threshold and a positive window no longer than 24 hours.
    /// Invalid values are rejected before provider calls, with a checked gate diagnostic.
    #[must_use]
    pub fn with_window(mut self, max: u32, window: std::time::Duration) -> Self {
        self.max = max;
        self.window = window;
        self
    }

    /// Select an explicit coordination store, shared key and included-error classifier.
    #[must_use]
    pub fn new(store: impl Into<String>, key: impl Into<String>, classify: F) -> Self {
        Self {
            store: store.into(),
            key: key.into(),
            classify,
            max: 10,
            window: std::time::Duration::from_secs(600),
        }
    }
}

impl<F> Middleware for ThrottlesExceptions<F>
where
    F: Fn(&Error) -> bool + Send + 'static,
{
    async fn handle(self, attempt: &Attempt, next: Next) -> Result<()> {
        let admission = store_io(async {
            let window =
                crate::rate_limit::failures::FailureWindow::new(&self.store, &self.key, self.max, self.window)?;
            let observed = window.observe().await?;
            Ok::<_, Error>((window, observed))
        })
        .await;
        let (window, observed) = match admission {
            Ok(admission) => admission,
            Err(error) => {
                attempt.record_throttle(ThrottleDiagnostic::new(ThrottleOperation::Gate, None, error));
                attempt.release(std::time::Duration::from_secs(30));
                return Ok(());
            }
        };
        if let Some(delay) = observed.delay() {
            attempt.release(delay);
            return Ok(());
        }
        let result = next.run().await;
        if let Err(error) = &result {
            // Only the callback is isolated: downstream has already produced the authoritative
            // business error, which a classifier unwind must not replace or reclassify.
            match crate::errors::panic::catch_unwind_sync(|| (self.classify)(error)) {
                Ok(true) => {
                    if let Err(secondary) = store_io(window.hit()).await {
                        attempt.record_throttle(ThrottleDiagnostic::new(
                            ThrottleOperation::Count,
                            Some(error.clone()),
                            secondary,
                        ));
                    }
                }
                Ok(false) => {}
                Err(panic) => attempt.record_throttle(ThrottleDiagnostic::new(
                    ThrottleOperation::Classify,
                    Some(error.clone()),
                    crate::errors::panic::into_error(&*panic),
                )),
            }
        } else if result.is_ok()
            && attempt.completed_without_control()
            && let Err(error) = store_io(window.reset(observed)).await
        {
            attempt.record_throttle(ThrottleDiagnostic::new(ThrottleOperation::Reset, None, error));
        }
        result
    }
}

async fn store_io<T>(future: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    match tokio::time::timeout(std::time::Duration::from_secs(5), future).await {
        Ok(result) => result,
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "exception history I/O exceeded five seconds",
        )
        .into()),
    }
}
