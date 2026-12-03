//! Local policy coverage through real job middleware; the live submodule adds native/store proof.

#![deny(unused_must_use, clippy::let_underscore_must_use, clippy::unused_result_ok)]

use laravel::Application;
use laravel::config::Env;
use laravel::container::Inject;
use laravel::queue::{IntoMiddleware, Queueable, ThrottlesExceptions, job};
use laravel::testing::RunsJobs;
use laravel::time::{Timestamp, ToSpan};

use crate::queue::Records;

#[cfg(all(feature = "redis", feature = "database-sqlite"))]
mod cleanup;
#[cfg(all(feature = "redis", feature = "database-sqlite"))]
mod live;

#[derive(Debug, thiserror::Error)]
#[error("the payment provider is unavailable")]
struct ProviderUnavailable;

#[derive(Default)]
struct PaymentProvider {
    calls: Records,
}

impl PaymentProvider {
    fn capture(&self, account_id: u64) -> laravel::Result<()> {
        self.calls.push(format!("capture {account_id}"));
        Err(ProviderUnavailable.into())
    }

    fn refund(&self, account_id: u64) {
        self.calls.push(format!("refund {account_id}"));
    }
}

fn throttle(account_id: u64) -> impl IntoMiddleware {
    ThrottlesExceptions::new(
        "memory",
        format!("payments:account:{account_id}"),
        |error: &laravel::Error| error.is::<ProviderUnavailable>(),
    )
}

#[derive(Queueable)]
struct CapturePayment {
    account_id: u64,
}

#[job(tries = 20, backoff = 7.seconds())]
impl CapturePayment {
    fn middleware(&self) -> impl IntoMiddleware {
        throttle(self.account_id)
    }

    async fn handle(self, provider: Inject<PaymentProvider>) -> laravel::Result<()> {
        provider.capture(self.account_id)
    }
}

#[derive(Queueable)]
struct RefundPayment {
    account_id: u64,
}

#[job(tries = 20)]
impl RefundPayment {
    fn middleware(&self) -> impl IntoMiddleware {
        throttle(self.account_id)
    }

    async fn handle(self, provider: Inject<PaymentProvider>) {
        provider.refund(self.account_id);
    }
}

#[tokio::test]
async fn included_failures_gate_another_job_only_until_the_first_failure_deadline() -> laravel::Result<()> {
    let app = Application::configure()
        .replace_env(Env::default())
        .with_config(|config, _| {
            config.queue.default = "discard".into();
            config.cache.default = "memory".into();
        })
        .with_services(|services| {
            services.instance(PaymentProvider::default());
        })
        .create();
    let provider = app.resolve::<PaymentProvider>().await;

    app.travel_to("2026-12-02T00:00:00Z".parse::<Timestamp>()?);
    for _ in 0..9 {
        app.job(CapturePayment { account_id: 42 })
            .await
            .assert_failed_with::<ProviderUnavailable>();
    }
    assert_eq!(provider.calls.all(), ["capture 42"; 9]);

    app.travel_to("2026-12-02T00:09:50Z".parse::<Timestamp>()?);
    app.job(CapturePayment { account_id: 42 })
        .await
        .assert_failed_with::<ProviderUnavailable>();
    app.job(RefundPayment { account_id: 42 })
        .await
        .assert_released_after(13.seconds());
    assert_eq!(provider.calls.all(), ["capture 42"; 10]);

    app.job(RefundPayment { account_id: 7 }).await.assert_succeeded();
    assert_eq!(provider.calls.all()[10..], ["refund 7"]);

    app.travel_to("2026-12-02T00:09:59Z".parse::<Timestamp>()?);
    app.job(RefundPayment { account_id: 42 })
        .await
        .assert_released_after(4.seconds());
    assert_eq!(provider.calls.all().len(), 11);

    app.travel_to("2026-12-02T00:10:00Z".parse::<Timestamp>()?);
    app.job(RefundPayment { account_id: 42 }).await.assert_succeeded();
    let calls = provider.calls.all();
    assert_eq!(calls.len(), 12);
    assert_eq!(calls[..10], ["capture 42"; 10]);
    assert_eq!(calls[10..], ["refund 7", "refund 42"]);

    Ok(())
}

#[derive(Queueable)]
struct PanickingClassifier;

#[job(tries = 3, backoff = 7.seconds())]
impl PanickingClassifier {
    fn middleware(&self) -> impl IntoMiddleware {
        ThrottlesExceptions::new("memory", "synthetic-account-secret", |_: &laravel::Error| -> bool {
            panic!("synthetic classifier failure")
        })
    }

    async fn handle(self, provider: Inject<PaymentProvider>) -> laravel::Result<()> {
        provider.calls.push("classified capture");
        Err(laravel::Error::new(503, ProviderUnavailable).context("capturing payment"))
    }
}

#[tokio::test]
async fn classifier_panic_preserves_the_original_provider_error_and_secondary_evidence() {
    let app = application();
    let result = app.job(PanickingClassifier).await;
    result.assert_failed_with::<ProviderUnavailable>();
    let error = result.error().unwrap();
    assert_eq!(error.status().as_u16(), 503);
    assert_eq!(
        error.to_string(),
        "capturing payment: the payment provider is unavailable"
    );
    assert!(
        error
            .chain()
            .any(|cause| cause.downcast_ref::<ProviderUnavailable>().is_some())
    );
    assert_eq!(
        app.resolve::<PaymentProvider>().await.calls.all(),
        ["classified capture"]
    );
    let diagnostic = &result.throttle_diagnostics()[0];
    let primary = diagnostic.primary().unwrap();
    assert!(primary.is::<ProviderUnavailable>());
    assert_eq!(primary.status().as_u16(), 503);
    assert_eq!(primary.to_string(), error.to_string());
    assert!(diagnostic.secondary().is::<laravel_core::errors::panic::Panic>());
    assert!(
        diagnostic
            .secondary()
            .to_string()
            .contains("synthetic classifier failure")
    );
    assert!(!diagnostic.to_string().contains("synthetic-account-secret"));
    let report = laravel::Error::from(diagnostic.clone());
    let causes = report
        .chain()
        .skip(1)
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("; ");
    assert!(
        causes.contains("capturing payment: the payment provider is unavailable"),
        "{causes}"
    );
    assert!(causes.contains("synthetic classifier failure"), "{causes}");
    assert!(!causes.contains("synthetic-account-secret"));
}

fn application() -> Application {
    let app = Application::configure()
        .replace_env(Env::default())
        .with_config(|config, _| {
            config.queue.default = "discard".into();
            config.cache.default = "memory".into();
        })
        .with_services(|services| {
            services.instance(PaymentProvider::default());
        })
        .create();
    app.travel_to("2026-12-02T00:00:00Z".parse::<Timestamp>().unwrap());
    app
}

#[tokio::test]
async fn completed_downstream_work_resets_the_observed_failure_history() {
    let app = application();
    for _ in 0..9 {
        app.job(CapturePayment { account_id: 42 })
            .await
            .assert_failed_with::<ProviderUnavailable>();
    }
    app.job(RefundPayment { account_id: 42 }).await.assert_succeeded();
    app.job(CapturePayment { account_id: 42 })
        .await
        .assert_failed_with::<ProviderUnavailable>();
    app.job(RefundPayment { account_id: 42 }).await.assert_succeeded();
    assert_eq!(
        app.resolve::<PaymentProvider>().await.calls.all()[9..],
        ["refund 42", "capture 42", "refund 42"]
    );
}

#[derive(Queueable)]
struct ShortCircuited {
    decision: crate::queue_middleware::Decision,
}

#[derive(Queueable)]
struct UnavailableHistory;

#[job]
impl UnavailableHistory {
    fn middleware(&self) -> impl IntoMiddleware {
        ThrottlesExceptions::new("not-configured", "payments:account:42", |_: &laravel::Error| true)
    }

    async fn handle(self, provider: Inject<PaymentProvider>) {
        provider.refund(42);
    }
}

#[tokio::test]
async fn unavailable_history_releases_for_thirty_seconds_without_calling_the_provider() {
    let app = application();
    app.job(UnavailableHistory).await.assert_released_after(30.seconds());
    assert!(app.resolve::<PaymentProvider>().await.calls.all().is_empty());
}

#[tokio::test]
async fn a_late_success_cannot_reset_a_newer_failure_even_when_the_count_saturates() -> laravel::Result<()> {
    use laravel_cache::rate_limit::failures::FailureWindow;
    let app = application();
    app.scope(async || {
        let window = FailureWindow::new("memory", "revision-contract", 1, std::time::Duration::from_secs(600))?;
        window.hit().await?;
        let old = window.observe().await?;
        window.hit().await?;
        assert!(
            !window.reset(old).await?,
            "a newer included failure must invalidate the observed revision"
        );
        let current = window.observe().await?;
        assert_eq!(current.failure_count(), 1);
        assert_eq!(current.delay(), Some(std::time::Duration::from_secs(603)));
        Ok(())
    })
    .await
}

#[derive(Queueable)]
struct UnsupportedHistory;

#[job]
impl UnsupportedHistory {
    fn middleware(&self) -> impl IntoMiddleware {
        ThrottlesExceptions::new("discard", "payments:account:42", |_: &laravel::Error| true)
    }
    async fn handle(self, provider: Inject<PaymentProvider>) {
        provider.refund(42);
    }
}

#[tokio::test]
async fn unsupported_history_cannot_fail_open_and_call_the_provider() {
    let app = application();
    let result = app.job(UnsupportedHistory).await;
    result.assert_released_after(30.seconds());
    assert!(app.resolve::<PaymentProvider>().await.calls.all().is_empty());
}

#[tokio::test]
async fn incompatible_policies_cannot_silently_reinterpret_one_shared_window() -> laravel::Result<()> {
    use laravel_cache::rate_limit::failures::FailureWindow;
    let app = application();
    app.scope(async || {
        let first = FailureWindow::new("memory", "policy-contract", 10, std::time::Duration::from_secs(600))?;
        first.hit().await?;
        let incompatible = FailureWindow::new("memory", "policy-contract", 1, std::time::Duration::from_secs(60))?;
        assert!(incompatible.observe().await.is_err());
        assert_eq!(first.observe().await?.failure_count(), 1);
        Ok(())
    })
    .await
}

#[derive(Debug, thiserror::Error)]
#[error("the payment was rejected locally")]
struct Excluded;

#[derive(Queueable)]
struct ExcludedPayment;

#[job]
impl ExcludedPayment {
    fn middleware(&self) -> impl IntoMiddleware {
        throttle(42)
    }
    async fn handle(self) -> laravel::Result<()> {
        Err(Excluded.into())
    }
}

#[tokio::test]
async fn an_excluded_error_is_unchanged_and_does_not_consume_a_failure() {
    let app = application();
    for _ in 0..9 {
        app.job(CapturePayment { account_id: 42 })
            .await
            .assert_failed_with::<ProviderUnavailable>();
    }
    let excluded = app.job(ExcludedPayment).await;
    excluded.assert_failed_with::<Excluded>();
    assert!(excluded.throttle_diagnostics().is_empty());
    app.job(RefundPayment { account_id: 42 }).await.assert_succeeded();
    assert_eq!(app.resolve::<PaymentProvider>().await.calls.all().len(), 10);
}

#[tokio::test]
async fn key_bytes_and_positive_bounded_windows_are_checked_before_store_io() -> laravel::Result<()> {
    use laravel_cache::rate_limit::failures::FailureWindow;
    use std::time::Duration;
    let app = application();
    app.scope(async || {
        assert!(FailureWindow::new("memory", &"a".repeat(1024), 10, Duration::from_secs(86400)).is_ok());
        assert!(FailureWindow::new("memory", &"é".repeat(512), 10, Duration::from_secs(600)).is_ok());
        assert!(FailureWindow::new("memory", &"a".repeat(1025), 10, Duration::from_secs(600)).is_err());
        assert!(FailureWindow::new("memory", &"é".repeat(513), 10, Duration::from_secs(600)).is_err());
        assert!(FailureWindow::new("memory", "", 10, Duration::from_secs(600)).is_err());
        assert!(FailureWindow::new("memory", "account", 0, Duration::from_secs(600)).is_err());
        assert!(FailureWindow::new("memory", "account", 10, Duration::ZERO).is_err());
        assert!(FailureWindow::new("memory", "account", 10, Duration::from_secs(86401)).is_err());
        Ok(())
    })
    .await
}

#[derive(Queueable)]
struct ConfiguredPayment {
    fail: bool,
}

#[job]
impl ConfiguredPayment {
    fn middleware(&self) -> impl IntoMiddleware {
        ThrottlesExceptions::new("memory", "configured-account", |error: &laravel::Error| {
            error.is::<ProviderUnavailable>()
        })
        .with_window(1, std::time::Duration::from_secs(10))
    }
    async fn handle(self, provider: Inject<PaymentProvider>) -> laravel::Result<()> {
        if self.fail {
            provider.capture(42)
        } else {
            provider.refund(42);
            Ok(())
        }
    }
}

#[tokio::test]
async fn configured_threshold_and_window_apply_without_restarting_at_the_threshold() {
    let app = application();
    app.job(ConfiguredPayment { fail: true })
        .await
        .assert_failed_with::<ProviderUnavailable>();
    app.job(ConfiguredPayment { fail: false })
        .await
        .assert_released_after(13.seconds());
    app.travel_to("2026-12-02T00:00:10Z".parse::<Timestamp>().unwrap());
    app.job(ConfiguredPayment { fail: false }).await.assert_succeeded();
    assert_eq!(
        app.resolve::<PaymentProvider>().await.calls.all(),
        ["capture 42", "refund 42"]
    );
}

#[tokio::test]
async fn a_reset_observation_cannot_be_used_by_a_different_window_policy() -> laravel::Result<()> {
    use laravel_cache::rate_limit::failures::FailureWindow;
    use std::time::Duration;
    let app = application();
    app.scope(async || {
        let original = FailureWindow::new("memory", "bound-observation", 10, Duration::from_secs(600))?;
        original.hit().await?;
        let observed = original.observe().await?;
        let different = FailureWindow::new("memory", "bound-observation", 1, Duration::from_secs(600))?;
        assert!(different.reset(observed).await.is_err());
        assert_eq!(original.observe().await?.failure_count(), 1);
        Ok(())
    })
    .await
}

struct ConsumeProviderError;

impl laravel::queue::Middleware for ConsumeProviderError {
    async fn handle(self, _attempt: &laravel::queue::Attempt, next: laravel::queue::Next) -> laravel::Result<()> {
        match next.run().await {
            // Model an application middleware that intentionally consumes this provider error.
            // That policy must not fabricate successful leaf completion for the outer throttle.
            Err(error) if error.is::<ProviderUnavailable>() => Ok(()),
            result => result,
        }
    }
}

#[derive(Queueable)]
struct ConsumedFailure;

#[job]
impl ConsumedFailure {
    fn middleware(&self) -> impl IntoMiddleware {
        (throttle(42), ConsumeProviderError)
    }
    async fn handle(self, provider: Inject<PaymentProvider>) -> laravel::Result<()> {
        provider.capture(42)
    }
}

#[tokio::test]
async fn an_inner_consumed_error_does_not_fabricate_successful_leaf_completion() {
    let app = application();
    for _ in 0..9 {
        app.job(CapturePayment { account_id: 42 })
            .await
            .assert_failed_with::<ProviderUnavailable>();
    }
    app.job(ConsumedFailure).await.assert_succeeded();
    app.job(CapturePayment { account_id: 42 })
        .await
        .assert_failed_with::<ProviderUnavailable>();
    app.job(RefundPayment { account_id: 42 })
        .await
        .assert_released_after(603.seconds());
    assert_eq!(app.resolve::<PaymentProvider>().await.calls.all(), ["capture 42"; 11]);
}

#[tokio::test]
async fn a_late_reset_cannot_erase_a_reset_generation_or_a_replacement_window() -> laravel::Result<()> {
    use laravel_cache::rate_limit::failures::FailureWindow;
    use std::time::Duration;
    let app = application();
    app.scope(async || {
        let window = FailureWindow::new("memory", "reset-generation", 10, Duration::from_secs(600))?;
        window.hit().await?;
        let winner = window.observe().await?;
        let late = window.observe().await?;
        assert!(window.reset(winner).await?);
        window.hit().await?;
        assert!(!window.reset(late).await?);
        assert_eq!(window.observe().await?.failure_count(), 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn reset_during_the_grace_period_does_not_extend_record_retention() -> laravel::Result<()> {
    use laravel_cache::rate_limit::failures::FailureWindow;
    use std::time::Duration;
    let app = application();
    app.scope(async || {
        let window = FailureWindow::new("memory", "retention", 10, Duration::from_secs(600))?;
        window.hit().await?;
        let observed = window.observe().await?;
        app.travel_to("2026-12-02T00:10:02Z".parse::<Timestamp>()?);
        assert!(window.reset(observed).await?);
        let idle = window.observe().await?;
        app.travel_to("2026-12-02T00:10:04Z".parse::<Timestamp>()?);
        assert!(
            !window.reset(idle).await?,
            "the original record retention ended at 00:10:03"
        );
        Ok(())
    })
    .await
}

struct Stop(crate::queue_middleware::Decision);

impl laravel::queue::Middleware for Stop {
    async fn handle(self, attempt: &laravel::queue::Attempt, _next: laravel::queue::Next) -> laravel::Result<()> {
        use crate::queue_middleware::Decision;
        match self.0 {
            Decision::Release => attempt.release(5.seconds()),
            Decision::Delete => attempt.delete(),
            Decision::Fail => attempt.fail(ProviderUnavailable),
            _ => {}
        }
        Ok(())
    }
}

#[job]
impl ShortCircuited {
    fn middleware(&self) -> impl IntoMiddleware {
        (throttle(42), Stop(self.decision))
    }

    async fn handle(self, provider: Inject<PaymentProvider>) {
        provider.refund(42);
    }
}

#[tokio::test]
async fn inner_release_delete_fail_and_skip_preserve_failure_history() {
    use crate::queue_middleware::Decision;
    for decision in [Decision::Release, Decision::Delete, Decision::Fail, Decision::Skip] {
        let app = application();
        for _ in 0..9 {
            app.job(CapturePayment { account_id: 42 })
                .await
                .assert_failed_with::<ProviderUnavailable>();
        }
        let result = app.job(ShortCircuited { decision }).await;
        match decision {
            Decision::Release => {
                result.assert_released_after(5.seconds());
            }
            Decision::Delete => {
                result.assert_deleted();
            }
            Decision::Fail => {
                result.assert_failed_with::<ProviderUnavailable>();
            }
            _ => {
                result.assert_succeeded();
            }
        }
        app.job(CapturePayment { account_id: 42 })
            .await
            .assert_failed_with::<ProviderUnavailable>();
        app.job(RefundPayment { account_id: 42 })
            .await
            .assert_released_after(603.seconds());
        assert_eq!(app.resolve::<PaymentProvider>().await.calls.all(), ["capture 42"; 10]);
    }
}
