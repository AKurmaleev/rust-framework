use std::sync::atomic::{AtomicU64, Ordering};

use laravel::Application;
use laravel::config::Env;
use laravel::config::cache::RedisStore;
use laravel::config::database::ConnectionConfig;
use laravel::config::queue::FailedJobs;
use laravel::queue::{DuplicateJob, Queueable, job};
use laravel::redis::{RedisManager, client};
use laravel::testing::MakesConsoleRequests;

#[derive(Queueable)]
struct RebuildProduct {
    tenant: i64,
    product: i64,
}

#[job(name = "uniqueness.rebuild", unique_for = 30.minutes(), unique_via = "queue_coordination")]
impl RebuildProduct {
    fn unique_id(&self) -> String {
        format!("tenant:{}:product:{}", self.tenant, self.product)
    }

    async fn handle(self) {}
}

#[derive(Queueable)]
struct Ordinary;

#[job(name = "uniqueness.ordinary")]
impl Ordinary {
    async fn handle(self) {}
}

#[derive(Queueable)]
struct PermanentFailure;

#[job(name = "uniqueness.permanent", tries = 1, unique_for = 30.minutes(), unique_via = "queue_coordination")]
impl PermanentFailure {
    fn unique_id(&self) -> String {
        "permanent".into()
    }
    async fn handle(self) -> laravel::Result<()> {
        Err(std::io::Error::other("primary failure").into())
    }
    async fn failed(self) -> laravel::Result<()> {
        Err(std::io::Error::other("failed hook failure").into())
    }
}

#[derive(Queueable)]
struct ShortLease;
#[job(name = "uniqueness.short", unique_for = 1.seconds(), unique_via = "queue_coordination")]
impl ShortLease {
    fn unique_id(&self) -> String {
        "short".into()
    }
    async fn handle(self) {}
}

#[laravel::model::model(table = "uniqueness_models")]
struct UniqueModel {
    pub id: i64,
    pub name: String,
}

#[derive(Default)]
struct Calls(std::sync::atomic::AtomicUsize);

#[derive(Queueable)]
struct ModelUnique {
    model: UniqueModel,
}
#[job(name = "uniqueness.model", unique_for = 30.minutes(), unique_via = "queue_coordination")]
impl ModelUnique {
    fn unique_id(&self) -> String {
        self.model.id.to_string()
    }
    async fn handle(self, calls: laravel::container::Inject<Calls>) {
        calls.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Queueable)]
struct RetainedConnectionUnique {
    primary: UniqueModel,
    tenant: Option<UniqueModel>,
    models: Vec<UniqueModel>,
}
#[job(name = "uniqueness.retained-connections", unique_for = 30.minutes(), unique_via = "queue_coordination")]
impl RetainedConnectionUnique {
    fn unique_id(&self) -> String {
        "retained-connections".into()
    }
    async fn handle(self, calls: laravel::container::Inject<Calls>) -> laravel::Result<()> {
        let names: Vec<_> = self.models.iter().map(|model| model.name.as_str()).collect();
        if self.primary.name != "primary-current"
            || self.tenant.as_ref().map(|model| model.name.as_str()) != Some("tenant-current")
            || names != ["tenant-current", "primary-current", "tenant-current"]
        {
            return Err(
                std::io::Error::other("queued model connection partition or current-state restoration lost").into(),
            );
        }
        calls.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[derive(Queueable)]
struct ComposeUnique;
#[job(name = "uniqueness.compose")]
impl ComposeUnique {
    async fn handle(self, attempt: &laravel::queue::Attempt) {
        attempt.append_to_chain((Ordinary, RebuildProduct { tenant: 7, product: 42 }));
    }
}

#[derive(Queueable)]
struct OptionalModelsUnique {
    model: Option<UniqueModel>,
    models: Vec<UniqueModel>,
}
#[job(name = "uniqueness.optional", unique_for = 30.minutes(), unique_via = "queue_coordination")]
impl OptionalModelsUnique {
    fn unique_id(&self) -> String {
        "optional".into()
    }
    async fn handle(self, calls: laravel::container::Inject<Calls>) {
        calls.0.store(
            1 + usize::from(self.model.is_some()) + self.models.len(),
            Ordering::SeqCst,
        );
    }
}

#[derive(Queueable)]
struct FailMissing {
    model: UniqueModel,
}
#[job(name = "uniqueness.missing.fail", unique_for = 30.minutes(), unique_via = "queue_coordination", fail_when_missing_models)]
impl FailMissing {
    fn unique_id(&self) -> String {
        self.model.id.to_string()
    }
    async fn handle(self, calls: laravel::container::Inject<Calls>) {
        calls.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Queueable)]
struct ReleaseUnique;
#[job(name = "uniqueness.release", tries = 3, unique_for = 30.minutes(), unique_via = "queue_coordination")]
impl ReleaseUnique {
    fn unique_id(&self) -> String {
        "release".into()
    }
    async fn handle(self, attempt: &laravel::queue::Attempt) {
        attempt.release(std::time::Duration::from_secs(60));
    }
}

#[derive(Queueable)]
struct RetryUnique;
#[job(name = "uniqueness.retry", tries = 3, backoff = 60.seconds(), unique_for = 30.minutes(), unique_via = "queue_coordination")]
impl RetryUnique {
    fn unique_id(&self) -> String {
        "retry".into()
    }
    async fn handle(self) -> laravel::Result<()> {
        Err(std::io::Error::other("retryable failure").into())
    }
}

#[derive(Queueable)]
struct FinalizationProbe;
#[job(name = "uniqueness.finalization-probe", timeout = 1.seconds(), unique_for = 30.minutes(), unique_via = "queue_coordination")]
impl FinalizationProbe {
    fn unique_id(&self) -> String {
        "finalization-probe".into()
    }
    async fn handle(self) -> laravel::Result<()> {
        Err(std::io::Error::other("finalization primary sentinel").into())
    }
    async fn failed(self, calls: laravel::container::Inject<Calls>) -> laravel::Result<()> {
        calls.0.fetch_add(1, Ordering::SeqCst);
        Err(std::io::Error::other("finalization hook sentinel").into())
    }
}

#[derive(Default)]
struct FixtureActivity {
    active: std::sync::atomic::AtomicUsize,
    entered: tokio::sync::Notify,
}
struct ActiveFixture(laravel::container::Inject<FixtureActivity>);
impl Drop for ActiveFixture {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::SeqCst);
    }
}
#[derive(Queueable)]
struct FixturePending;
#[job(name = "uniqueness.fixture-pending", timeout = 1.seconds(), unique_for = 30.minutes(), unique_via = "queue_coordination")]
impl FixturePending {
    fn unique_id(&self) -> String {
        "fixture-pending".into()
    }
    async fn handle(self, activity: laravel::container::Inject<FixtureActivity>) {
        activity.active.fetch_add(1, Ordering::SeqCst);
        activity.entered.notify_one();
        let _active = ActiveFixture(activity);
        std::future::pending::<()>().await;
    }
}

#[derive(Queueable)]
struct LegacyRoot;
#[job(name = "uniqueness.legacy-root")]
impl LegacyRoot {
    async fn handle(self, calls: laravel::container::Inject<Calls>) {
        calls.0.fetch_add(1, Ordering::SeqCst);
    }
}

static OPTIONS_EVALUATIONS: AtomicU64 = AtomicU64::new(0);
fn counted_timeout() -> std::time::Duration {
    OPTIONS_EVALUATIONS.fetch_add(1, Ordering::SeqCst);
    std::time::Duration::from_secs(60)
}
#[derive(Queueable)]
struct CountedOptions;
#[job(name = "uniqueness.counted-options", timeout = counted_timeout())]
impl CountedOptions {
    async fn handle(self) {}
}

static WORKER_OPTIONS_EVALUATIONS: AtomicU64 = AtomicU64::new(0);
fn worker_counted_timeout() -> std::time::Duration {
    WORKER_OPTIONS_EVALUATIONS.fetch_add(1, Ordering::SeqCst);
    std::time::Duration::from_secs(60)
}
#[derive(Queueable)]
struct WorkerCountedOptions;
#[job(name = "uniqueness.worker-counted-options", timeout = worker_counted_timeout())]
impl WorkerCountedOptions {
    async fn handle(self) {}
}

static UNIQUE_OPTIONS_EVALUATIONS: AtomicU64 = AtomicU64::new(0);
fn counted_unique_lifetime() -> std::time::Duration {
    UNIQUE_OPTIONS_EVALUATIONS.fetch_add(1, Ordering::SeqCst);
    std::time::Duration::from_secs(60)
}
#[derive(Queueable)]
struct CountedUniqueOptions;
#[job(name = "uniqueness.counted-unique-options", unique_for = counted_unique_lifetime(), unique_via = "queue_coordination")]
impl CountedUniqueOptions {
    fn unique_id(&self) -> String {
        "counted".into()
    }
    async fn handle(self) {}
}

#[derive(Queueable)]
struct ManualUniqueOptions;
impl laravel::queue::Job for ManualUniqueOptions {
    const NAME: &'static str = "uniqueness.manual-options";
    fn options() -> laravel::queue::JobOptions {
        laravel::queue::JobOptions::new()
            .unique_for(std::time::Duration::from_secs(60))
            .unique_via("queue_coordination")
    }
    async fn handle(self, _: &laravel::queue::Attempt) -> laravel::Result<()> {
        Err(std::io::Error::other("manual unique sync handler must not run").into())
    }
}

#[derive(Queueable)]
struct UndeclaredManualUnique;
impl laravel::queue::Job for UndeclaredManualUnique {
    const NAME: &'static str = "uniqueness.undeclared-manual";
    fn options() -> laravel::queue::JobOptions {
        laravel::queue::JobOptions::new()
            .unique_for(std::time::Duration::from_secs(60))
            .unique_via("queue_coordination")
    }
    fn unique_id(&self) -> String {
        "undeclared-manual".into()
    }
    async fn handle(self, _: &laravel::queue::Attempt) -> laravel::Result<()> {
        Ok(())
    }
}
laravel::__inventory::submit! { laravel::queue::__Registration::new::<UndeclaredManualUnique>() }

static PROTOCOL_RESTORES: AtomicU64 = AtomicU64::new(0);
static PROTOCOL_FAILURE_HOOKS: AtomicU64 = AtomicU64::new(0);
struct ProtocolManual {
    fail: bool,
}
impl laravel::queue::Queueable for ProtocolManual {
    fn __store(&self, _: &mut laravel::queue::__queueable::ModelRows) -> laravel::Result<serde_json::Value> {
        Ok(serde_json::json!({"fail":self.fail}))
    }
    fn __assemble(value: serde_json::Value, _: &laravel::queue::__queueable::ModelRows) -> laravel::Result<Self> {
        Ok(Self {
            fail: serde_json::from_value(value["fail"].clone())?,
        })
    }
    async fn __restore(value: serde_json::Value) -> laravel::Result<Self> {
        PROTOCOL_RESTORES.fetch_add(1, Ordering::SeqCst);
        Ok(Self {
            fail: serde_json::from_value(value["fail"].clone())?,
        })
    }
}
impl laravel::queue::Job for ProtocolManual {
    const NAME: &'static str = "uniqueness.protocol-manual";
    const UNIQUE: bool = true;
    fn options() -> laravel::queue::JobOptions {
        laravel::queue::JobOptions::new()
            .tries(1)
            .unique_for(std::time::Duration::from_secs(60))
            .unique_via("queue_coordination")
    }
    fn unique_id(&self) -> String {
        self.fail.to_string()
    }
    async fn handle(self, _: &laravel::queue::Attempt) -> laravel::Result<()> {
        if self.fail {
            Err(std::io::Error::other("protocol manual failure").into())
        } else {
            Ok(())
        }
    }
    async fn failed(self, _: &laravel::Error, _: &laravel::queue::Attempt) -> laravel::Result<()> {
        PROTOCOL_FAILURE_HOOKS.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
laravel::__inventory::submit! { laravel::queue::__Registration::new::<ProtocolManual>() }

#[derive(Queueable)]
struct ManualOrdinary;
impl laravel::queue::Job for ManualOrdinary {
    const NAME: &'static str = "uniqueness.manual-ordinary";
    async fn handle(self, _: &laravel::queue::Attempt) -> laravel::Result<()> {
        Ok(())
    }
}
laravel::__inventory::submit! { laravel::queue::__Registration::new::<ManualOrdinary>() }

static DECLARED_MANUAL_OPTIONS: AtomicU64 = AtomicU64::new(0);
#[derive(Queueable)]
struct DeclaredManualUnique;
impl laravel::queue::Job for DeclaredManualUnique {
    const NAME: &'static str = "uniqueness.declared-manual";
    const UNIQUE: bool = true;
    fn options() -> laravel::queue::JobOptions {
        DECLARED_MANUAL_OPTIONS.fetch_add(1, Ordering::SeqCst);
        laravel::queue::JobOptions::new()
            .unique_for(std::time::Duration::from_secs(60))
            .unique_via("queue_coordination")
    }
    fn unique_id(&self) -> String {
        "declared-manual".into()
    }
    async fn handle(self, _: &laravel::queue::Attempt) -> laravel::Result<()> {
        Ok(())
    }
}
laravel::__inventory::submit! { laravel::queue::__Registration::new::<DeclaredManualUnique>() }

#[derive(Queueable)]
struct DeclaredWithoutPolicy;
impl laravel::queue::Job for DeclaredWithoutPolicy {
    const NAME: &'static str = "uniqueness.declared-without-policy";
    const UNIQUE: bool = true;
    async fn handle(self, _: &laravel::queue::Attempt) -> laravel::Result<()> {
        Ok(())
    }
}

#[derive(Queueable)]
struct UnrepresentableUniqueLifetime;
impl laravel::queue::Job for UnrepresentableUniqueLifetime {
    const NAME: &'static str = "uniqueness.unrepresentable-lifetime";
    const UNIQUE: bool = true;
    fn options() -> laravel::queue::JobOptions {
        let mut options = laravel::queue::JobOptions::new().unique_via("queue_coordination");
        options.unique_for = Some(std::time::Duration::from_millis(i64::MAX as u64 / 2 + 1).into());
        options
    }
    fn unique_id(&self) -> String {
        "extreme-lifetime".into()
    }
    async fn handle(self, _: &laravel::queue::Attempt) -> laravel::Result<()> {
        Ok(())
    }
}

#[derive(Queueable)]
struct TimeoutUnique;
#[job(name = "uniqueness.timeout", tries = 1, timeout = 1.seconds(), unique_for = 30.minutes(), unique_via = "queue_coordination")]
impl TimeoutUnique {
    fn unique_id(&self) -> String {
        "timeout".into()
    }
    async fn handle(self) {
        std::future::pending::<()>().await;
    }
}

#[derive(Queueable)]
struct UniqueCompose;
#[job(name = "uniqueness.unique-compose", unique_for = 30.minutes(), unique_via = "queue_coordination")]
impl UniqueCompose {
    fn unique_id(&self) -> String {
        "unique-compose".into()
    }
    async fn handle(self, attempt: &laravel::queue::Attempt) {
        attempt.append_to_chain(Ordinary);
    }
}

#[derive(Queueable)]
struct RuntimeKey {
    key: String,
}
#[job(name = "uniqueness.runtime-key", unique_for = 30.minutes(), unique_via = "queue_coordination")]
impl RuntimeKey {
    fn unique_id(&self) -> String {
        self.key.clone()
    }
    async fn handle(self) {}
}

#[derive(Queueable)]
struct ZeroLifetime;
#[job(name = "uniqueness.zero", unique_for = 0.seconds(), unique_via = "queue_coordination")]
impl ZeroLifetime {
    fn unique_id(&self) -> String {
        "zero".into()
    }
    async fn handle(self) {}
}

#[derive(Queueable)]
struct CleanupFault {
    fail: bool,
}
#[job(name = "uniqueness.cleanup-fault", unique_for = 30.minutes(), unique_via = "queue_coordination")]
impl CleanupFault {
    fn unique_id(&self) -> String {
        "cleanup".into()
    }
    async fn handle(self) -> laravel::Result<()> {
        if self.fail {
            return Err(std::io::Error::other("primary cleanup fixture failure").into());
        }
        laravel::cache::manager().add_store("queue_coordination", laravel::cache::MemoryStore::default());
        Ok(())
    }
    async fn failed(self) -> laravel::Result<()> {
        laravel::cache::manager().add_store("queue_coordination", laravel::cache::MemoryStore::default());
        Err(std::io::Error::other("secondary cleanup fixture hook failure").into())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("fixture primary: {primary}; cleanup: {cleanup}")]
struct FixtureFailures {
    primary: laravel::Error,
    cleanup: laravel::Error,
}

type FixtureCommands = Vec<tokio::task::JoinHandle<laravel::Result<()>>>;

struct PendingFixture {
    inner: Application,
    prefix: String,
    commands: FixtureCommands,
}

// Process-lifetime custody on an unconfirmed drain: never detach a command or delete its resources.
// A failing test reports the prefix/task IDs; the test process owner must reconcile before retirement.
static PENDING_FIXTURES: std::sync::Mutex<Vec<PendingFixture>> = std::sync::Mutex::new(Vec::new());

struct FixtureApplication {
    inner: Application,
    prefix: String,
    commands: std::sync::Mutex<FixtureCommands>,
}

impl Drop for FixtureApplication {
    fn drop(&mut self) {
        let commands = std::mem::take(
            self.commands
                .get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        if !commands.is_empty() {
            PENDING_FIXTURES
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(PendingFixture {
                    inner: self.inner.clone(),
                    prefix: self.prefix.clone(),
                    commands,
                });
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error(
    "fixture {prefix} command drain failed: {errors:?}; unfinished commands remain in process-lifetime custody, keys retained"
)]
struct FixtureDrainFailure {
    prefix: String,
    errors: Vec<FixtureCommandFailure>,
}

enum BlockerCompletion {
    Joined { aborted: bool, result: laravel::Result<()> },
    Retained(laravel::Error),
}

#[derive(Debug, thiserror::Error)]
#[error(
    "fixture {prefix} blocker {id} termination unconfirmed; initial deadline: {initial}; confirmation deadline: {confirmation:?}; handle/application/connection remain in fixture custody, keys retained"
)]
struct FixtureBlockerUnconfirmed {
    prefix: String,
    id: tokio::task::Id,
    initial: tokio::time::error::Elapsed,
    confirmation: Option<tokio::time::error::Elapsed>,
}

#[derive(Debug, thiserror::Error)]
enum FixtureCommandFailure {
    #[error("stop command failed: {0}")]
    Stop(String),
    #[error("stop command deadline: {0}")]
    StopTimeout(tokio::time::error::Elapsed),
    #[error("command {id}: {error}")]
    Command { id: tokio::task::Id, error: laravel::Error },
    #[error("command {id} join: {error}")]
    Join {
        id: tokio::task::Id,
        error: tokio::task::JoinError,
    },
    #[error("command {id} remains owned: {error}")]
    Pending {
        id: tokio::task::Id,
        error: tokio::time::error::Elapsed,
    },
}

impl std::ops::Deref for FixtureApplication {
    type Target = Application;
    fn deref(&self) -> &Application {
        &self.inner
    }
}

impl FixtureApplication {
    fn command(
        &self,
        command: &str,
    ) -> impl std::future::Future<Output = laravel::testing::TestCommandResult> + Send + '_ {
        let command = self.inner.command(command);
        async move {
            use futures_util::FutureExt;
            let (sender, receiver) = tokio::sync::oneshot::channel();
            let handle = tokio::spawn(async move {
                let outcome = std::panic::AssertUnwindSafe(std::future::IntoFuture::into_future(command))
                    .catch_unwind()
                    .await
                    .map_err(|panic| {
                        let message = panic
                            .downcast_ref::<String>()
                            .cloned()
                            .or_else(|| panic.downcast_ref::<&str>().map(|message| (*message).to_owned()))
                            .unwrap_or_else(|| "non-string command panic".to_owned());
                        laravel::Error::from(std::io::Error::other(format!(
                            "owned fixture command panicked: {message}"
                        )))
                    });
                let failure = outcome.as_ref().err().cloned();
                // A cancelled caller no longer wants its output. Command completion/error stays owned by this handle.
                match sender.send(outcome) {
                    Ok(()) => {}
                    Err(completed) => drop(completed),
                }
                failure.map_or(Ok(()), Err)
            });
            self.commands
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(handle);
            match receiver.await {
                Ok(Ok(result)) => result,
                Ok(Err(error)) => panic!("{error}"),
                Err(error) => panic!("owned fixture command result unavailable: {error}"),
            }
        }
    }

    async fn finish_blocker(
        &self,
        mut blocked: tokio::task::JoinHandle<laravel::Result<()>>,
        wait_budget: std::time::Duration,
        confirmation_budget: std::time::Duration,
    ) -> BlockerCompletion {
        let initial = match tokio::time::timeout(wait_budget, &mut blocked).await {
            Ok(result) => {
                return BlockerCompletion::Joined {
                    aborted: false,
                    result: result.map_err(laravel::Error::from).and_then(|result| result),
                };
            }
            Err(error) => error,
        };
        blocked.abort();
        // No remaining confirmation budget means custody, not a claim that abort finished.
        let confirmation = if confirmation_budget.is_zero() {
            None
        } else {
            match tokio::time::timeout(confirmation_budget, &mut blocked).await {
                Ok(Err(join)) if join.is_cancelled() => {
                    return BlockerCompletion::Joined {
                        aborted: true,
                        result: Err(initial.into()),
                    };
                }
                Ok(result) => {
                    return BlockerCompletion::Joined {
                        aborted: true,
                        result: checked(
                            result.map_err(laravel::Error::from).and_then(|result| result),
                            Err(initial.into()),
                        ),
                    };
                }
                Err(error) => Some(error),
            }
        };
        let error = FixtureBlockerUnconfirmed {
            prefix: self.prefix.clone(),
            id: blocked.id(),
            initial,
            confirmation,
        };
        self.commands
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(blocked);
        BlockerCompletion::Retained(error.into())
    }

    async fn drain_commands(&self) -> laravel::Result<()> {
        self.drain_commands_with_budget(std::time::Duration::from_secs(30))
            .await
    }

    async fn drain_commands_with_budget(&self, budget: std::time::Duration) -> laravel::Result<()> {
        let handles = std::mem::take(&mut *self.commands.lock().unwrap_or_else(std::sync::PoisonError::into_inner));
        let mut errors = Vec::new();
        if handles.iter().any(|handle| !handle.is_finished()) {
            match tokio::time::timeout(std::time::Duration::from_secs(5), self.inner.command("queue:restart")).await {
                Ok(result) if result.exit_code() == 0 => {}
                Ok(result) => errors.push(FixtureCommandFailure::Stop(result.error_output().to_owned())),
                Err(error) => errors.push(FixtureCommandFailure::StopTimeout(error)),
            }
        }
        for mut handle in handles {
            let id = handle.id();
            match tokio::time::timeout(budget, &mut handle).await {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(error))) => errors.push(FixtureCommandFailure::Command { id, error }),
                Ok(Err(error)) => errors.push(FixtureCommandFailure::Join { id, error }),
                Err(error) => {
                    self.commands
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .push(handle);
                    errors.push(FixtureCommandFailure::Pending { id, error });
                }
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(FixtureDrainFailure {
                prefix: self.prefix.clone(),
                errors,
            }
            .into())
        }
    }

    async fn scope<T>(&self, callback: impl AsyncFnOnce() -> laravel::Result<T>) -> laravel::Result<T> {
        use futures_util::FutureExt;
        match std::panic::AssertUnwindSafe(self.inner.scope(callback))
            .catch_unwind()
            .await
        {
            Ok(result) => result,
            Err(panic) => {
                let message = panic
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| panic.downcast_ref::<&str>().map(|message| (*message).to_owned()))
                    .unwrap_or_else(|| "non-string scenario panic".to_owned());
                Err(std::io::Error::other(format!("fixture scenario panicked: {message}")).into())
            }
        }
    }
}

struct Fixture {
    app: FixtureApplication,
    prefix: String,
}

impl Fixture {
    async fn new() -> laravel::Result<Self> {
        Self::configured(|_| {}).await
    }

    async fn configured(adjust: impl FnOnce(&mut laravel::config::Config) + Send + 'static) -> laravel::Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let root =
            std::env::var("LARAVEL_TEST_UNIQUENESS_PREFIX").unwrap_or_else(|_| "laravel-test-uniqueness:".to_owned());
        let prefix = format!("{root}{}:{}:", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed));
        let configured_prefix = prefix.clone();
        if std::env::var("LARAVEL_TEST_UNIQUENESS_REDIS_OWNED").as_deref() != Ok("1") {
            return Err(std::io::Error::other(
                "set LARAVEL_TEST_UNIQUENESS_REDIS_OWNED=1 only for a disposable Redis instance",
            )
            .into());
        }
        let url = std::env::var("LARAVEL_TEST_REDIS_URL")?;
        let app = Application::configure()
            .replace_env(Env::default())
            .with_config(move |config, _| {
                config.app.key = Some("0123456789abcdef0123456789abcdef".into());
                config.queue.default = "database".into();
                config.queue.failed = FailedJobs::default();
                config.database.default = "primary".into();
                config.database.connections.clear();
                let mut database = ConnectionConfig::new("sqlite::memory:");
                database.max_connections = 1;
                config.database.connections.insert("primary".into(), database);
                config.redis.connections.clear();
                config.redis.add_connection(
                    "uniqueness_cleanup",
                    laravel::config::redis::ConnectionConfig::new(url.clone()),
                );
                config
                    .redis
                    .add_connection("coordination", laravel::config::redis::ConnectionConfig::new(url));
                config.cache.stores.clear();
                config.cache.default = "queue_coordination".into();
                config.cache.prefix = configured_prefix;
                config.cache.add_store(
                    "queue_coordination",
                    RedisStore::new()
                        .connection("coordination")
                        .lock_connection("coordination"),
                );
                adjust(config);
            })
            .with_schedule(|schedule, _| {
                schedule.job(RebuildProduct { tenant: 7, product: 42 }).every_minute();
            })
            .with_services(|services| {
                services.instance(Calls::default());
                services.instance(FixtureActivity::default());
            })
            .create();
        app.scope(async || {
            let connection = laravel::db::default_connection()?;
            connection
                .query(crate::support::queue::create_table(connection.driver()))
                .statement()
                .await?;
            connection
                .query(crate::support::queue::create_failed_table(connection.driver()))
                .statement()
                .await
        })
        .await?;
        Ok(Self {
            app: FixtureApplication {
                inner: app,
                prefix: prefix.clone(),
                commands: std::sync::Mutex::new(Vec::new()),
            },
            prefix,
        })
    }

    async fn cleanup(&self) -> laravel::Result<()> {
        self.cleanup_on("uniqueness_cleanup").await
    }

    async fn cleanup_on(&self, name: &str) -> laravel::Result<()> {
        let joined = self.app.drain_commands().await;
        if !self
            .app
            .commands
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
        {
            return joined;
        }
        let cleanup = self
            .app
            .scope(async || {
                let manager = self.app.resolve::<RedisManager>().await;
                let mut connection = manager.connection(name)?;
                let mut cursor = 0_u64;
                for _ in 0..128 {
                    let (next, keys): (u64, Vec<String>) = client::cmd("SCAN")
                        .arg(cursor)
                        .arg("MATCH")
                        .arg(format!("{}*", self.prefix))
                        .arg("COUNT")
                        .arg(64)
                        .query_async(&mut connection)
                        .await?;
                    if !keys.is_empty() {
                        let _: u64 = client::cmd("DEL").arg(keys).query_async(&mut connection).await?;
                    }
                    cursor = next;
                    if cursor == 0 {
                        return Ok(());
                    }
                }
                Err(std::io::Error::other("unique fixture cleanup scan exceeded its bound").into())
            })
            .await;
        checked(joined, cleanup)
    }
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn generated_dispatch_rejects_duplicate_without_an_opt_in() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            let first = RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
            let second = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
            let count = laravel::db::table("jobs").count().await?;
            Ok::<_, laravel::Error>((first, second, count))
        })
        .await;
    let cleanup = fixture.cleanup().await;
    let (_, second, count) = match (result, cleanup) {
        (Ok(value), Ok(())) => value,
        (Err(primary), Ok(())) => return Err(primary),
        (Ok(_), Err(cleanup)) => return Err(cleanup),
        (Err(primary), Err(cleanup)) => {
            return Err(FixtureFailures { primary, cleanup }.into());
        }
    };
    assert!(
        second.as_ref().is_err_and(|error| error.is::<DuplicateJob>()),
        "same-key dispatch must return typed DuplicateJob, got {second:?}"
    );
    assert_eq!(count, 1, "duplicate must not enqueue another native job");
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn native_terminal_success_releases_the_admission_owner() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --stop-when-empty"),
            )
            .await?;
            let after_worker = laravel::db::table("jobs").count().await?;
            let fresh = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
            Ok::<_, laravel::Error>((worker, after_worker, fresh))
        })
        .await;
    let cleanup = fixture.cleanup().await;
    let (worker, after_worker, fresh) = match (result, cleanup) {
        (Ok(value), Ok(())) => value,
        (Err(primary), Ok(())) => return Err(primary),
        (Ok(_), Err(cleanup)) => return Err(cleanup),
        (Err(primary), Err(cleanup)) => {
            return Err(FixtureFailures { primary, cleanup }.into());
        }
    };
    worker.assert_successful();
    assert_eq!(after_worker, 0, "native worker must terminally delete the first job");
    assert!(
        fresh.is_ok(),
        "terminal settlement must release ownership, got {fresh:?}"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn unique_envelope_preserves_upstream_model_connections_and_partitioning() -> laravel::Result<()> {
    let fixture = Fixture::configured(|config| {
        let mut tenant = ConnectionConfig::new("sqlite::memory:");
        tenant.max_connections = 1;
        config.database.connections.insert("tenant".into(), tenant);
    })
    .await?;
    let result = fixture
        .app
        .scope(async || {
            for name in ["primary", "tenant"] {
                let connection = laravel::db::connection(name)?;
                connection
                    .query("CREATE TABLE uniqueness_models (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
                    .statement()
                    .await?;
                connection
                    .query("INSERT INTO uniqueness_models (id, name) VALUES (1, 'before-dispatch')")
                    .statement()
                    .await?;
            }
            let primary = UniqueModel::query().find_or_fail(1).await?;
            let tenant = UniqueModel::query().connection("tenant").find_or_fail(1).await?;
            RetainedConnectionUnique {
                primary: primary.clone(),
                tenant: Some(tenant.clone()),
                models: vec![tenant.clone(), primary, tenant],
            }
            .dispatch()
            .await?;
            let stored: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let payload: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
            assert_eq!(payload["version"], 2);
            assert_eq!(payload["model_data_version"], 1);
            assert_eq!(
                payload["required_capabilities"],
                serde_json::json!(["unique-ownership-v1"])
            );
            assert_eq!(
                payload["data"],
                serde_json::json!({
                    "primary": 1,
                    "tenant": {"key": 1, "connection": "tenant"},
                    "models": [{"key": 1, "connection": "tenant"}, 1, {"key": 1, "connection": "tenant"}],
                })
            );
            laravel::db::connection("primary")?
                .query("UPDATE uniqueness_models SET name = 'primary-current'")
                .statement()
                .await?;
            laravel::db::connection("tenant")?
                .query("UPDATE uniqueness_models SET name = 'tenant-current'")
                .statement()
                .await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --max-jobs=1 --stop-when-empty"),
            )
            .await?;
            let calls = fixture.app.resolve::<Calls>().await.0.load(Ordering::SeqCst);
            let queued = laravel::db::table("jobs").count().await?;
            let failed = laravel::db::table("failed_jobs").count().await?;
            Ok::<_, laravel::Error>((worker, calls, queued, failed))
        })
        .await;
    let (worker, calls, queued, failed) = checked(result, fixture.cleanup().await)?;
    worker.assert_successful();
    assert_eq!(
        calls, 1,
        "same keys on different connections must restore distinct current rows"
    );
    assert_eq!((queued, failed), (0, 0));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn permanent_failure_releases_owner_even_when_the_hook_fails() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            PermanentFailure.dispatch().await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --stop-when-empty"),
            )
            .await?;
            let count = laravel::db::table("jobs").count().await?;
            let fresh = PermanentFailure.dispatch().await;
            Ok::<_, laravel::Error>((worker, count, fresh))
        })
        .await;
    let (_worker, count, fresh) = checked(result, fixture.cleanup().await)?;
    assert_eq!(count, 0);
    assert!(fresh.is_ok(), "failure hook must not strand terminal owner: {fresh:?}");
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn failed_retry_fresh_admission_preserves_the_row_on_duplicate() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            PermanentFailure.dispatch().await?;
            let first_worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --stop-when-empty"),
            )
            .await?;
            PermanentFailure.dispatch().await?;
            let retry = fixture.app.command("queue:retry all").await;
            let failed = laravel::db::table("failed_jobs").count().await?;
            let queued = laravel::db::table("jobs").count().await?;
            Ok::<_, laravel::Error>((first_worker, retry, failed, queued))
        })
        .await;
    let (_worker, retry, failed, queued) = checked(result, fixture.cleanup().await)?;
    assert_eq!(failed, 1, "duplicate retry must keep its retained failed row");
    assert_eq!(queued, 1, "retry must not bypass admission");
    retry.assert_exit_code(1);
    Ok(())
}

#[derive(laravel::db::FromRow)]
struct StoredPayload {
    payload: String,
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn legacy_version_cannot_smuggle_an_unlock_policy() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
            let stored: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let mut value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
            value["version"] = 1.into();
            laravel::db::table("jobs")
                .update(laravel::db::values! { payload: serde_json::to_string(&value)? })
                .await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --stop-when-empty"),
            )
            .await?;
            let duplicate = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
            Ok::<_, laravel::Error>((worker, duplicate))
        })
        .await;
    let (_worker, duplicate) = checked(result, fixture.cleanup().await)?;
    assert!(
        duplicate.as_ref().is_err_and(|error| error.is::<DuplicateJob>()),
        "legacy metadata must never unlock: {duplicate:?}"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn dynamically_replaced_store_cannot_claim_distributed_uniqueness() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            fixture
                .app
                .resolve::<laravel::cache::CacheManager>()
                .await
                .add_store("queue_coordination", laravel::cache::MemoryStore::default());
            let dispatched = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
            let queued = laravel::db::table("jobs").count().await?;
            Ok::<_, laravel::Error>((dispatched, queued))
        })
        .await;
    let (dispatched, queued) = checked(result, fixture.cleanup().await)?;
    assert!(
        dispatched.is_err(),
        "custom/replaced store cannot forge standalone Redis capability"
    );
    assert_eq!(queued, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn fake_simulates_duplicate_admission_without_pushing() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            let fake = laravel::queue::fake();
            RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
            let duplicate = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
            let recorded = fake.pushed::<RebuildProduct>().len();
            let queued = laravel::db::table("jobs").count().await?;
            Ok::<_, laravel::Error>((duplicate, recorded, queued))
        })
        .await;
    let (duplicate, recorded, queued) = checked(result, fixture.cleanup().await)?;
    assert!(
        duplicate.as_ref().is_err_and(|error| error.is::<DuplicateJob>()),
        "fake must simulate DuplicateJob: {duplicate:?}"
    );
    assert_eq!(recorded, 1);
    assert_eq!(queued, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn unique_last_bulk_rejects_before_any_push() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            let dispatched = laravel::queue::bulk((Ordinary, RebuildProduct { tenant: 7, product: 42 })).await;
            let queued = laravel::db::table("jobs").count().await?;
            Ok::<_, laravel::Error>((dispatched, queued))
        })
        .await;
    let (dispatched, queued) = checked(result, fixture.cleanup().await)?;
    assert!(
        dispatched.is_err(),
        "unique-last bulk must reject before any member is pushed"
    );
    assert_eq!(queued, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn unique_last_batch_rejects_before_fake_batch_creation() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            let fake = laravel::queue::fake();
            let dispatched = laravel::queue::batch((Ordinary, RebuildProduct { tenant: 7, product: 42 })).await;
            let batches = fake.batches().len();
            Ok::<_, laravel::Error>((dispatched, batches))
        })
        .await;
    let (dispatched, batches) = checked(result, fixture.cleanup().await)?;
    assert!(
        dispatched.is_err(),
        "unique-last batch must reject before recording or creating the batch"
    );
    assert_eq!(batches, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn sync_rejects_unique_before_fake_recording() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            let fake = laravel::queue::fake();
            let dispatched = RebuildProduct { tenant: 7, product: 42 }.dispatch_sync().await;
            let recorded = fake.pushed::<RebuildProduct>().len();
            Ok::<_, laravel::Error>((dispatched, recorded))
        })
        .await;
    let (dispatched, recorded) = checked(result, fixture.cleanup().await)?;
    assert!(dispatched.is_err(), "sync uniqueness must reject even under a fake");
    assert_eq!(recorded, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn discard_route_rejects_unique_before_any_push() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            let dispatched = RebuildProduct { tenant: 7, product: 42 }
                .dispatch()
                .on_connection("discard")
                .await;
            let queued = laravel::db::table("jobs").count().await?;
            Ok::<_, laravel::Error>((dispatched, queued))
        })
        .await;
    let (dispatched, queued) = checked(result, fixture.cleanup().await)?;
    assert!(
        dispatched.is_err(),
        "unsupported requested route must not silently inherit the testing target"
    );
    assert_eq!(queued, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn failing_hook_is_a_checked_finalization_error_after_owner_cleanup() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            PermanentFailure.dispatch().await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --stop-when-empty"),
            )
            .await?;
            let fresh = PermanentFailure.dispatch().await;
            Ok::<_, laravel::Error>((worker, fresh))
        })
        .await;
    let (worker, fresh) = checked(result, fixture.cleanup().await)?;
    assert!(fresh.is_ok(), "later ownership cleanup must still run");
    worker
        .assert_error_output_contains("couldn't be settled")
        .assert_error_output_contains("primary failure")
        .assert_error_output_contains("failed hook failure");
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn retained_identity_must_match_the_registered_job_before_cleanup() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
            let stored: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let mut value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
            value["job"] = "uniqueness.ordinary".into();
            laravel::db::table("jobs")
                .update(laravel::db::values! { payload: serde_json::to_string(&value)? })
                .await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --stop-when-empty"),
            )
            .await?;
            let duplicate = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
            Ok::<_, laravel::Error>((worker, duplicate))
        })
        .await;
    let (_worker, duplicate) = checked(result, fixture.cleanup().await)?;
    assert!(
        duplicate.as_ref().is_err_and(|error| error.is::<DuplicateJob>()),
        "foreign registered identity must not unlock original owner: {duplicate:?}"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn natural_expiry_successor_survives_predecessor_native_cleanup() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            ShortLease.dispatch().await?;
            let stored: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
            let relative = value["unique"]["key"]
                .as_str()
                .ok_or_else(|| std::io::Error::other("missing captured policy key"))?;
            let key = format!("{}{relative}", fixture.prefix);
            let manager = fixture.app.resolve::<RedisManager>().await;
            let mut connection = manager.connection("coordination")?;
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    let ttl: i64 = client::cmd("PTTL").arg(&key).query_async(&mut connection).await?;
                    if ttl < 0 {
                        return Ok::<_, laravel::Error>(());
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await??;
            ShortLease.dispatch().await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                fixture.app.command("queue:work --max-jobs=1 --stop-when-empty"),
            )
            .await?;
            let duplicate = ShortLease.dispatch().await;
            Ok::<_, laravel::Error>((worker, duplicate))
        })
        .await;
    let (worker, duplicate) = checked(result, fixture.cleanup().await)?;
    worker.assert_successful();
    assert!(
        duplicate.as_ref().is_err_and(|error| error.is::<DuplicateJob>()),
        "predecessor cleanup must preserve successor: {duplicate:?}"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn executed_but_failed_push_retains_owner_and_reports_uncertainty() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture.app.scope(async || {
        laravel::db::default_connection()?.query("CREATE TRIGGER fail_after_insert AFTER INSERT ON jobs BEGIN SELECT RAISE(FAIL, 'insert acknowledged with error'); END").statement().await?;
        let first = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
        let queued = laravel::db::table("jobs").count().await?;
        let duplicate = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
        Ok::<_, laravel::Error>((first, queued, duplicate))
    }).await;
    let (first, queued, duplicate) = checked(result, fixture.cleanup().await)?;
    assert_eq!(queued, 1, "the external INSERT executed despite its returned error");
    assert!(
        first
            .as_ref()
            .is_err_and(|error| error.to_string().contains("may have been accepted")),
        "uncertainty must not be returned as definitive absence: {first:?}"
    );
    assert!(duplicate.as_ref().is_err_and(|error| error.is::<DuplicateJob>()));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn missing_required_model_skips_handler_and_releases_terminal_owner() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            laravel::db::default_connection()?
                .query("CREATE TABLE uniqueness_models (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
                .statement()
                .await?;
            let model = laravel::model::create!(UniqueModel { name: "before" })
                .quietly()
                .await?;
            ModelUnique { model }.dispatch().await?;
            let stored: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
            let relative = value["unique"]["key"]
                .as_str()
                .ok_or_else(|| std::io::Error::other("missing policy key"))?;
            let key = format!("{}{relative}", fixture.prefix);
            laravel::db::table("uniqueness_models").delete().await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --stop-when-empty"),
            )
            .await?;
            let calls = fixture.app.resolve::<Calls>().await.0.load(Ordering::SeqCst);
            let queued = laravel::db::table("jobs").count().await?;
            let mut connection = fixture.app.resolve::<RedisManager>().await.connection("coordination")?;
            let owned: u64 = client::cmd("EXISTS").arg(key).query_async(&mut connection).await?;
            Ok::<_, laravel::Error>((worker, calls, queued, owned))
        })
        .await;
    let (worker, calls, queued, owned) = checked(result, fixture.cleanup().await)?;
    worker.assert_successful();
    assert_eq!((calls, queued, owned), (0, 0, 0));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn dynamic_unique_last_chain_is_rejected_before_continuation_pushes() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            ComposeUnique.dispatch().await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --max-jobs=1 --stop-when-empty"),
            )
            .await?;
            let queued = laravel::db::table("jobs").count().await?;
            let failed = laravel::db::table("failed_jobs").count().await?;
            Ok::<_, laravel::Error>((worker, queued, failed))
        })
        .await;
    let (_worker, queued, failed) = checked(result, fixture.cleanup().await)?;
    assert_eq!(
        queued, 0,
        "a valid first continuation must not push before unique-last rejection"
    );
    assert_eq!(failed, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn altered_retained_policy_cannot_authorize_an_unlock() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
            let stored: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let mut value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
            value["unique"]["ttl_ms"] = 1.into();
            laravel::db::table("jobs")
                .update(laravel::db::values! { payload: serde_json::to_string(&value)? })
                .await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --stop-when-empty"),
            )
            .await?;
            let duplicate = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
            Ok::<_, laravel::Error>((worker, duplicate))
        })
        .await;
    let (_worker, duplicate) = checked(result, fixture.cleanup().await)?;
    assert!(
        duplicate.as_ref().is_err_and(|error| error.is::<DuplicateJob>()),
        "altered retained policy must use TTL-only recovery: {duplicate:?}"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn authenticated_retained_policy_survives_a_now_nonunique_declaration() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture.app.scope(async || {
        Ordinary.dispatch().await?;
        let stored: Vec<StoredPayload> = laravel::db::default_connection()?.query("SELECT payload FROM jobs").select_as().await?;
        let mut value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
        let id: laravel::queue::JobId = serde_json::from_value(value["id"].clone())?;
        let key = r#"queue:unique:v1:["Laravel","uniqueness.ordinary","queue_coordination","retained"]"#;
        let lock = laravel::cache::store("queue_coordination")?.lock(key, std::time::Duration::from_secs(60));
        if !lock.acquire().await? { return Err(std::io::Error::other("historical fixture ownership collision").into()); }
        let owner = lock.owner().to_owned();
        let (_, binding) = laravel::cache::manager().unique_lock_binding("queue_coordination")?;
        let seal = laravel::crypt::encrypt((("laravel.queue.unique.v2", id, "queue_coordination", &fixture.prefix, key, 60_000_u64, Some(&owner), 1_u32), &binding))?;
        value["version"] = 2.into();
        value["model_data_version"] = 1.into();
        value["required_capabilities"] = serde_json::json!(["unique-ownership-v1"]);
        value["unique"] = serde_json::json!({"store":"queue_coordination", "namespace":fixture.prefix, "key":key, "ttl_ms":60_000, "owner":owner, "coordinator":binding, "seal":seal});
        laravel::db::table("jobs").update(laravel::db::values! { payload: serde_json::to_string(&value)? }).await?;
        let worker = tokio::time::timeout(std::time::Duration::from_secs(10), fixture.app.command("queue:work --stop-when-empty")).await?;
        let owned = lock.is_owned().await?;
        Ok::<_, laravel::Error>((worker, owned))
    }).await;
    let (worker, owned) = checked(result, fixture.cleanup().await)?;
    worker.assert_successful();
    assert!(
        !owned,
        "retained policy must survive removal from the current declaration"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn missing_vector_models_are_filtered_while_none_stays_absent() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            laravel::db::default_connection()?
                .query("CREATE TABLE uniqueness_models (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
                .statement()
                .await?;
            let model = laravel::model::create!(UniqueModel { name: "before" })
                .quietly()
                .await?;
            OptionalModelsUnique {
                model: None,
                models: vec![model],
            }
            .dispatch()
            .await?;
            laravel::db::table("uniqueness_models").delete().await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --stop-when-empty"),
            )
            .await?;
            let calls = fixture.app.resolve::<Calls>().await.0.load(Ordering::SeqCst);
            let fresh = OptionalModelsUnique {
                model: None,
                models: Vec::new(),
            }
            .dispatch()
            .await;
            Ok::<_, laravel::Error>((worker, calls, fresh))
        })
        .await;
    let (worker, calls, fresh) = checked(result, fixture.cleanup().await)?;
    worker.assert_successful();
    assert_eq!(calls, 1, "handler runs with None and a filtered empty vector");
    assert!(fresh.is_ok());
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn missing_some_model_is_required_and_releases_on_terminal_skip() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            laravel::db::default_connection()?
                .query("CREATE TABLE uniqueness_models (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
                .statement()
                .await?;
            let model = laravel::model::create!(UniqueModel { name: "before" })
                .quietly()
                .await?;
            OptionalModelsUnique {
                model: Some(model),
                models: Vec::new(),
            }
            .dispatch()
            .await?;
            laravel::db::table("uniqueness_models").delete().await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --stop-when-empty"),
            )
            .await?;
            let calls = fixture.app.resolve::<Calls>().await.0.load(Ordering::SeqCst);
            let fresh = OptionalModelsUnique {
                model: None,
                models: Vec::new(),
            }
            .dispatch()
            .await;
            Ok::<_, laravel::Error>((worker, calls, fresh))
        })
        .await;
    let (worker, calls, fresh) = checked(result, fixture.cleanup().await)?;
    worker.assert_successful();
    assert_eq!(calls, 0);
    assert!(fresh.is_ok());
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn missing_model_failure_records_native_failure_and_releases_owner() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            laravel::db::default_connection()?
                .query("CREATE TABLE uniqueness_models (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
                .statement()
                .await?;
            let model = laravel::model::create!(UniqueModel { name: "before" })
                .quietly()
                .await?;
            FailMissing { model }.dispatch().await?;
            let stored: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
            let relative = value["unique"]["key"]
                .as_str()
                .ok_or_else(|| std::io::Error::other("missing policy key"))?;
            let key = format!("{}{relative}", fixture.prefix);
            laravel::db::table("uniqueness_models").delete().await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --stop-when-empty"),
            )
            .await?;
            let calls = fixture.app.resolve::<Calls>().await.0.load(Ordering::SeqCst);
            let failed = laravel::db::table("failed_jobs").count().await?;
            let mut connection = fixture.app.resolve::<RedisManager>().await.connection("coordination")?;
            let owned: u64 = client::cmd("EXISTS").arg(key).query_async(&mut connection).await?;
            Ok::<_, laravel::Error>((worker, calls, failed, owned))
        })
        .await;
    let (worker, calls, failed, owned) = checked(result, fixture.cleanup().await)?;
    worker.assert_successful();
    assert_eq!((calls, failed, owned), (0, 1, 0));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn native_lost_delete_does_not_release_the_unique_owner() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
            laravel::db::default_connection()?
                .query("CREATE TRIGGER ignore_delete BEFORE DELETE ON jobs BEGIN SELECT RAISE(IGNORE); END")
                .statement()
                .await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --stop-when-empty"),
            )
            .await?;
            let queued = laravel::db::table("jobs").count().await?;
            let duplicate = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
            Ok::<_, laravel::Error>((worker, queued, duplicate))
        })
        .await;
    let (_worker, queued, duplicate) = checked(result, fixture.cleanup().await)?;
    assert_eq!(queued, 1, "native delete had no settlement authority");
    assert!(
        duplicate.as_ref().is_err_and(|error| error.is::<DuplicateJob>()),
        "outward success cannot authorize unlock after native Lost"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn native_delete_error_retains_owner_even_when_the_row_was_removed() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture.app.scope(async || {
        RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
        laravel::db::default_connection()?.query("CREATE TRIGGER fail_delete AFTER DELETE ON jobs BEGIN SELECT RAISE(FAIL, 'delete acknowledgement failed'); END").statement().await?;
        let worker = tokio::time::timeout(std::time::Duration::from_secs(10), fixture.app.command("queue:work --stop-when-empty")).await?;
        let queued = laravel::db::table("jobs").count().await?;
        let duplicate = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
        Ok::<_, laravel::Error>((worker, queued, duplicate))
    }).await;
    let (worker, queued, duplicate) = checked(result, fixture.cleanup().await)?;
    assert_eq!(queued, 0, "delete executed before the native error");
    worker.assert_error_output_contains("couldn't be settled");
    assert!(duplicate.as_ref().is_err_and(|error| error.is::<DuplicateJob>()));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn native_release_keeps_the_exact_retained_owner_and_policy() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            ReleaseUnique.dispatch().await?;
            let before: Vec<String> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --stop-when-empty"),
            )
            .await?;
            let after: Vec<String> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let duplicate = ReleaseUnique.dispatch().await;
            Ok::<_, laravel::Error>((worker, before, after, duplicate))
        })
        .await;
    let (worker, before, after, duplicate) = checked(result, fixture.cleanup().await)?;
    worker.assert_successful();
    assert_eq!(before.len(), 1);
    assert_eq!(after, before);
    assert!(duplicate.as_ref().is_err_and(|error| error.is::<DuplicateJob>()));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn retryable_error_keeps_owner_and_does_not_run_terminal_cleanup() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            RetryUnique.dispatch().await?;
            let before: Vec<String> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --stop-when-empty"),
            )
            .await?;
            let after: Vec<String> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let failed = laravel::db::table("failed_jobs").count().await?;
            let duplicate = RetryUnique.dispatch().await;
            Ok::<_, laravel::Error>((worker, before, after, failed, duplicate))
        })
        .await;
    let (worker, before, after, failed, duplicate) = checked(result, fixture.cleanup().await)?;
    worker.assert_successful();
    assert_eq!(before.len(), 1);
    assert_eq!(after, before);
    assert_eq!(failed, 0);
    assert!(duplicate.as_ref().is_err_and(|error| error.is::<DuplicateJob>()));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn rollback_never_acquires_or_pushes_the_deferred_unique_job() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            let database = laravel::db::default_connection()?;
            let rolled_back = database
                .transaction(async |tx| {
                    RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
                    let count = tx.query("SELECT COUNT(*) FROM jobs").scalar::<i64>().await?;
                    let key = format!(
                        "{}{}",
                        fixture.prefix,
                        r#"queue:unique:v1:["Laravel","uniqueness.rebuild","queue_coordination","tenant:7:product:42"]"#
                    );
                    let mut connection = fixture.app.resolve::<RedisManager>().await.connection("coordination")?;
                    let owned: u64 = client::cmd("EXISTS").arg(key).query_async(&mut connection).await?;
                    if count != Some(0) || owned != 0 {
                        return Err::<(), laravel::Error>(
                            std::io::Error::other("effects occurred before commit").into(),
                        );
                    }
                    Err::<(), laravel::Error>(std::io::Error::other("intentional rollback").into())
                })
                .await;
            let queued = laravel::db::table("jobs").count().await?;
            let fresh = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
            Ok::<_, laravel::Error>((rolled_back, queued, fresh))
        })
        .await;
    let (rolled_back, queued, fresh) = checked(result, fixture.cleanup().await)?;
    assert!(
        rolled_back
            .as_ref()
            .is_err_and(|error| error.to_string().contains("intentional rollback")),
        "{rolled_back:?}"
    );
    assert_eq!(queued, 0);
    assert!(fresh.is_ok());
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn cancellation_after_owned_admission_retains_until_ttl() -> laravel::Result<()> {
    use std::future::IntoFuture;
    let fixture = Fixture::new().await?;
    let result = fixture.app.scope(async || {
        let tx = laravel::db::default_connection()?.begin().await?;
        let mut dispatch = RebuildProduct { tenant: 7, product: 42 }.dispatch().into_future();
        let key = format!("{}{}", fixture.prefix, r#"queue:unique:v1:["Laravel","uniqueness.rebuild","queue_coordination","tenant:7:product:42"]"#);
        let mut connection = fixture.app.resolve::<RedisManager>().await.connection("coordination")?;
        let observed = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                result = &mut dispatch => Err::<(), laravel::Error>(std::io::Error::other(format!("dispatch unexpectedly completed with pool held: {result:?}")).into()),
                result = async {
                    loop {
                        let owned: u64 = client::cmd("EXISTS").arg(&key).query_async(&mut connection).await?;
                        if owned == 1 { return Ok::<(), laravel::Error>(()); }
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                } => result,
            }
        }).await;
        drop(dispatch);
        let rolled_back = tx.rollback().await;
        let observed = match observed { Ok(result) => result, Err(error) => Err(error.into()) };
        checked(observed, rolled_back)?;
        let queued = laravel::db::table("jobs").count().await?;
        let duplicate = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
        Ok::<_, laravel::Error>((queued, duplicate))
    }).await;
    let (queued, duplicate) = checked(result, fixture.cleanup().await)?;
    assert_eq!(queued, 0);
    assert!(duplicate.as_ref().is_err_and(|error| error.is::<DuplicateJob>()));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn accepted_failed_retry_uses_a_fresh_authenticated_owner() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            PermanentFailure.dispatch().await?;
            let _worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --stop-when-empty"),
            )
            .await?;
            let old: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM failed_jobs")
                .select_as()
                .await?;
            let old: serde_json::Value = serde_json::from_str(&old[0].payload)?;
            let retry = fixture.app.command("queue:retry all").await;
            let current: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let current: serde_json::Value = serde_json::from_str(&current[0].payload)?;
            let failed = laravel::db::table("failed_jobs").count().await?;
            let duplicate = PermanentFailure.dispatch().await;
            Ok::<_, laravel::Error>((retry, old, current, failed, duplicate))
        })
        .await;
    let (retry, old, current, failed, duplicate) = checked(result, fixture.cleanup().await)?;
    retry.assert_successful();
    assert_eq!(failed, 0);
    assert_ne!(old["unique"]["owner"], current["unique"]["owner"]);
    assert_ne!(old["unique"]["seal"], current["unique"]["seal"]);
    assert_eq!(old["unique"]["key"], current["unique"]["key"]);
    assert!(duplicate.as_ref().is_err_and(|error| error.is::<DuplicateJob>()));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn uncertain_failed_retry_keeps_both_failed_row_and_fresh_owner() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture.app.scope(async || {
        PermanentFailure.dispatch().await?;
        let _worker = tokio::time::timeout(std::time::Duration::from_secs(10), fixture.app.command("queue:work --stop-when-empty")).await?;
        laravel::db::default_connection()?.query("CREATE TRIGGER fail_retry AFTER INSERT ON jobs BEGIN SELECT RAISE(FAIL, 'retry acknowledgement failed'); END").statement().await?;
        let retry = fixture.app.command("queue:retry all").await;
        let failed = laravel::db::table("failed_jobs").count().await?;
        let queued = laravel::db::table("jobs").count().await?;
        let duplicate = PermanentFailure.dispatch().await;
        Ok::<_, laravel::Error>((retry, failed, queued, duplicate))
    }).await;
    let (retry, failed, queued, duplicate) = checked(result, fixture.cleanup().await)?;
    retry
        .assert_exit_code(1)
        .assert_error_output_contains("may have been accepted");
    assert_eq!((failed, queued), (1, 1));
    assert!(duplicate.as_ref().is_err_and(|error| error.is::<DuplicateJob>()));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn legacy_retry_cannot_bypass_a_current_unique_declaration() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            PermanentFailure.dispatch().await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --stop-when-empty"),
            )
            .await?;
            let stored: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM failed_jobs")
                .select_as()
                .await?;
            let mut legacy: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
            legacy["version"] = 1.into();
            legacy
                .as_object_mut()
                .ok_or_else(|| std::io::Error::other("expected payload object"))?
                .remove("unique");
            legacy
                .as_object_mut()
                .expect("payload object")
                .remove("model_data_version");
            legacy
                .as_object_mut()
                .expect("payload object")
                .remove("required_capabilities");
            laravel::db::table("failed_jobs")
                .update(laravel::db::values! { payload: serde_json::to_string(&legacy)? })
                .await?;
            let retry = fixture.app.command("queue:retry all").await;
            let failed = laravel::db::table("failed_jobs").count().await?;
            let queued = laravel::db::table("jobs").count().await?;
            Ok::<_, laravel::Error>((worker, retry, failed, queued))
        })
        .await;
    let (_worker, retry, failed, queued) = checked(result, fixture.cleanup().await)?;
    retry
        .assert_exit_code(1)
        .assert_error_output_contains("requires retained uniqueness policy");
    assert_eq!((failed, queued), (1, 0));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn free_and_scheduled_borrowed_dispatch_share_generated_admission() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            laravel::queue::dispatch(RebuildProduct { tenant: 7, product: 42 }).await?;
            let generated = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
            let scheduled = fixture.app.command("schedule:run").await;
            let queued = laravel::db::table("jobs").count().await?;
            Ok::<_, laravel::Error>((generated, scheduled, queued))
        })
        .await;
    let (generated, scheduled, queued) = checked(result, fixture.cleanup().await)?;
    assert!(generated.as_ref().is_err_and(|error| error.is::<DuplicateJob>()));
    scheduled.assert_exit_code(1);
    assert_eq!(
        queued, 1,
        "the scheduler's borrowed path must not bypass the declaration"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn terminal_cleanup_error_is_reported_and_retains_the_exact_owner() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            CleanupFault { fail: false }.dispatch().await?;
            let stored: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
            let key = format!(
                "{}{}",
                fixture.prefix,
                value["unique"]["key"]
                    .as_str()
                    .ok_or_else(|| std::io::Error::other("missing key"))?
            );
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --stop-when-empty"),
            )
            .await?;
            let queued = laravel::db::table("jobs").count().await?;
            let mut redis = fixture.app.resolve::<RedisManager>().await.connection("coordination")?;
            let owner: String = client::cmd("GET").arg(key).query_async(&mut redis).await?;
            Ok::<_, laravel::Error>((worker, queued, owner, value))
        })
        .await;
    let (worker, queued, owner, value) = checked(result, fixture.cleanup().await)?;
    worker
        .assert_error_output_contains("unique cleanup failed")
        .assert_error_output_contains("unmodified built-in standalone Redis");
    assert_eq!(queued, 0);
    assert_eq!(Some(owner.as_str()), value["unique"]["owner"].as_str());
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn failure_record_hook_and_owner_cleanup_errors_are_all_checked() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture.app.scope(async || {
        CleanupFault { fail: true }.dispatch().await?;
        laravel::db::default_connection()?.query("CREATE TRIGGER fail_record BEFORE INSERT ON failed_jobs BEGIN SELECT RAISE(FAIL, 'failed record fixture fault'); END").statement().await?;
        let worker = tokio::time::timeout(std::time::Duration::from_secs(10), fixture.app.command("queue:work --stop-when-empty")).await?;
        let queued = laravel::db::table("jobs").count().await?;
        let failed = laravel::db::table("failed_jobs").count().await?;
        Ok::<_, laravel::Error>((worker, queued, failed))
    }).await;
    let (worker, queued, failed) = checked(result, fixture.cleanup().await)?;
    worker
        .assert_error_output_contains("primary cleanup fixture failure")
        .assert_error_output_contains("failed record fixture fault")
        .assert_error_output_contains("secondary cleanup fixture hook failure")
        .assert_error_output_contains("unmodified built-in standalone Redis");
    assert_eq!((queued, failed), (0, 0));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn accepted_replay_reports_failed_record_cleanup_as_partial_success() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture.app.scope(async || {
        PermanentFailure.dispatch().await?;
        let worker = tokio::time::timeout(std::time::Duration::from_secs(10), fixture.app.command("queue:work --stop-when-empty")).await?;
        laravel::db::default_connection()?.query("CREATE TRIGGER fail_forget BEFORE DELETE ON failed_jobs BEGIN SELECT RAISE(FAIL, 'failed forget fixture fault'); END").statement().await?;
        let retry = fixture.app.command("queue:retry all").await;
        let failed = laravel::db::table("failed_jobs").count().await?;
        let queued = laravel::db::table("jobs").count().await?;
        let duplicate = PermanentFailure.dispatch().await;
        Ok::<_, laravel::Error>((worker, retry, failed, queued, duplicate))
    }).await;
    let (_worker, retry, failed, queued, duplicate) = checked(result, fixture.cleanup().await)?;
    retry
        .assert_exit_code(1)
        .assert_error_output_contains("was requeued but its failed record could not be forgotten")
        .assert_error_output_contains("failed forget fixture fault");
    assert_eq!((failed, queued), (1, 1));
    assert!(duplicate.as_ref().is_err_and(|error| error.is::<DuplicateJob>()));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn commit_time_competition_reports_after_commit_failure_without_rolling_back_data() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            let database = laravel::db::default_connection()?;
            database
                .query("CREATE TABLE committed_business (id INTEGER PRIMARY KEY)")
                .statement()
                .await?;
            let committed = database
                .transaction(async |tx| {
                    tx.query("INSERT INTO committed_business (id) VALUES (42)")
                        .statement()
                        .await?;
                    let first = RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
                    let second = RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
                    if first == second {
                        return Err(std::io::Error::other("held IDs must be distinct").into());
                    }
                    Ok(())
                })
                .await;
            let queued = laravel::db::table("jobs").count().await?;
            let business = laravel::db::table("committed_business").count().await?;
            Ok::<_, laravel::Error>((committed, queued, business))
        })
        .await;
    let (committed, queued, business) = checked(result, fixture.cleanup().await)?;
    assert!(
        committed
            .as_ref()
            .is_err_and(|error| error.is::<laravel::db::AfterCommitError>()),
        "{committed:?}"
    );
    assert_eq!((queued, business), (1, 1));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn invalid_lifetime_identity_and_initial_delay_reject_before_admission() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            let zero = ZeroLifetime.dispatch().await;
            let empty = RuntimeKey { key: String::new() }.dispatch().await;
            let oversized = RuntimeKey { key: "x".repeat(1025) }.dispatch().await;
            let delayed = RebuildProduct { tenant: 7, product: 42 }
                .dispatch()
                .delay(std::time::Duration::from_secs(1800))
                .await;
            let before = laravel::db::table("jobs").count().await?;
            let valid = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
            Ok::<_, laravel::Error>((zero, empty, oversized, delayed, before, valid))
        })
        .await;
    let (zero, empty, oversized, delayed, before, valid) = checked(result, fixture.cleanup().await)?;
    for rejected in [zero, empty, oversized, delayed] {
        assert!(rejected.is_err(), "invalid policy admitted: {rejected:?}");
    }
    assert_eq!(before, 0);
    assert!(valid.is_ok(), "invalid policy must not strand admission: {valid:?}");
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn retained_unique_payload_cannot_gain_an_unsupported_continuation() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
            let stored: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let mut value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
            value["chain"] =
                serde_json::json!({"jobs": [{"id": value["id"], "job": "uniqueness.ordinary", "data": {}}]});
            laravel::db::table("jobs")
                .update(laravel::db::values! { payload: serde_json::to_string(&value)? })
                .await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --max-jobs=1 --stop-when-empty"),
            )
            .await?;
            let queued = laravel::db::table("jobs").count().await?;
            let duplicate = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
            Ok::<_, laravel::Error>((worker, queued, duplicate))
        })
        .await;
    let (_worker, queued, duplicate) = checked(result, fixture.cleanup().await)?;
    assert_eq!(
        queued, 0,
        "invalid retained composition must not push its ordinary continuation"
    );
    assert!(
        duplicate.as_ref().is_err_and(|error| error.is::<DuplicateJob>()),
        "unreadable metadata must retain owner: {duplicate:?}"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn unique_root_cannot_create_an_ordinary_chain_during_execution() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            UniqueCompose.dispatch().await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --max-jobs=1 --stop-when-empty"),
            )
            .await?;
            let queued = laravel::db::table("jobs").count().await?;
            let failed = laravel::db::table("failed_jobs").count().await?;
            let fresh = UniqueCompose.dispatch().await;
            Ok::<_, laravel::Error>((worker, queued, failed, fresh))
        })
        .await;
    let (_worker, queued, failed, fresh) = checked(result, fixture.cleanup().await)?;
    assert_eq!(
        (queued, failed),
        (0, 1),
        "unsupported dynamic composition must fail without a continuation push"
    );
    assert!(
        fresh.is_ok(),
        "authoritative terminal failure still releases owner: {fresh:?}"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn cluster_coordination_rejects_before_acquisition_or_fake_recording() -> laravel::Result<()> {
    let url = std::env::var("LARAVEL_TEST_REDIS_URL")?;
    let fixture = Fixture::configured(move |config| {
        config
            .redis
            .add_connection("coordination", laravel::config::redis::ConnectionConfig::cluster([url]));
    })
    .await?;
    let result = fixture
        .app
        .scope(async || {
            let fake = laravel::queue::fake();
            let rejected = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
            let recorded = fake.pushed::<RebuildProduct>().len();
            let queued = laravel::db::table("jobs").count().await?;
            Ok::<_, laravel::Error>((rejected, recorded, queued))
        })
        .await;
    let (rejected, recorded, queued) = checked(result, fixture.cleanup().await)?;
    assert!(
        rejected
            .as_ref()
            .is_err_and(|error| error.to_string().contains("unmodified built-in standalone Redis")),
        "{rejected:?}"
    );
    assert_eq!((recorded, queued), (0, 0));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn other_queue_backends_reject_before_fake_recording() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            let fake = laravel::queue::fake();
            let mut rejected = Vec::new();
            for route in ["redis", "sqs", "sync", "discard"] {
                rejected.push(
                    RebuildProduct { tenant: 7, product: 42 }
                        .dispatch()
                        .on_connection(route)
                        .await,
                );
            }
            let recorded = fake.pushed::<RebuildProduct>().len();
            let queued = laravel::db::table("jobs").count().await?;
            Ok::<_, laravel::Error>((rejected, recorded, queued))
        })
        .await;
    let (rejected, recorded, queued) = checked(result, fixture.cleanup().await)?;
    for outcome in rejected {
        assert!(
            outcome
                .as_ref()
                .is_err_and(|error| error.to_string().contains("this queue backend")),
            "{outcome:?}"
        );
    }
    assert_eq!((recorded, queued), (0, 0));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn exhausted_timeout_releases_only_after_native_permanent_failure() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            TimeoutUnique.dispatch().await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --max-jobs=1 --stop-when-empty"),
            )
            .await?;
            let queued = laravel::db::table("jobs").count().await?;
            let failed = laravel::db::table("failed_jobs").count().await?;
            let fresh = TimeoutUnique.dispatch().await;
            Ok::<_, laravel::Error>((worker, queued, failed, fresh))
        })
        .await;
    let (worker, queued, failed, fresh) = checked(result, fixture.cleanup().await)?;
    worker.assert_successful();
    assert_eq!((queued, failed), (0, 1));
    assert!(
        fresh.is_ok(),
        "terminal timeout must release the owner after native settlement: {fresh:?}"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn independent_applications_with_the_same_namespace_contend_for_one_owner() -> laravel::Result<()> {
    let first = Fixture::new().await?;
    let namespace = first.prefix.clone();
    let second_result = Fixture::configured(move |config| config.cache.prefix = namespace).await;
    let second = match second_result {
        Ok(second) => second,
        Err(error) => return checked(Err(error), first.cleanup().await),
    };
    let result = async {
        let (left, right) = tokio::join!(
            first
                .app
                .scope(async || RebuildProduct { tenant: 7, product: 42 }.dispatch().await),
            second
                .app
                .scope(async || RebuildProduct { tenant: 7, product: 42 }.dispatch().await),
        );
        let left_count = first
            .app
            .scope(async || laravel::db::table("jobs").count().await)
            .await?;
        let right_count = second
            .app
            .scope(async || laravel::db::table("jobs").count().await)
            .await?;
        Ok::<_, laravel::Error>((left, right, left_count + right_count))
    }
    .await;
    let first_cleanup = first.cleanup().await;
    let second_cleanup = second.cleanup().await;
    let (left, right, queued) = checked(checked(result, first_cleanup), second_cleanup)?;
    assert_eq!(usize::from(left.is_ok()) + usize::from(right.is_ok()), 1);
    assert_eq!(
        usize::from(left.as_ref().is_err_and(|error| error.is::<DuplicateJob>()))
            + usize::from(right.as_ref().is_err_and(|error| error.is::<DuplicateJob>())),
        1
    );
    assert_eq!(queued, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn different_tenant_product_keys_and_ordinary_jobs_remain_independent() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            let first = RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
            let product = RebuildProduct { tenant: 7, product: 43 }.dispatch().await?;
            let tenant = RebuildProduct { tenant: 8, product: 42 }.dispatch().await?;
            Ordinary.dispatch().await?;
            Ordinary.dispatch().await?;
            let queued = laravel::db::table("jobs").count().await?;
            Ok::<_, laravel::Error>((first, product, tenant, queued))
        })
        .await;
    let (first, product, tenant, queued) = checked(result, fixture.cleanup().await)?;
    assert_ne!(first, product);
    assert_ne!(first, tenant);
    assert_ne!(product, tenant);
    assert_eq!(queued, 5);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn fake_admission_never_acquires_a_real_owner() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            let fake = laravel::queue::fake();
            RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
            let recorded = fake.pushed::<RebuildProduct>().len();
            drop(fake);
            let real = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
            let queued = laravel::db::table("jobs").count().await?;
            Ok::<_, laravel::Error>((recorded, real, queued))
        })
        .await;
    let (recorded, real, queued) = checked(result, fixture.cleanup().await)?;
    assert_eq!(recorded, 1);
    assert!(
        real.is_ok(),
        "fake admission must not leave a real owner blocking normal dispatch: {real:?}"
    );
    assert_eq!(queued, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn live_redis_rebinding_cannot_evade_another_applications_owner() -> laravel::Result<()> {
    let first = Fixture::new().await?;
    let namespace = first.prefix.clone();
    let mut second = Fixture::configured(move |config| config.cache.prefix = namespace).await?;
    second.prefix = first.prefix.clone();
    let manager = second.app.resolve::<RedisManager>().await;
    let destination =
        laravel::config::redis::ConnectionConfig::new(std::env::var("LARAVEL_TEST_REDIS_URL")?).database(1);
    manager.add_connection("revision_b", destination.clone());
    let result = async {
        first
            .app
            .scope(async || RebuildProduct { tenant: 7, product: 42 }.dispatch().await)
            .await?;
        manager.add_connection("coordination", destination);
        let rebound = second
            .app
            .scope(async || RebuildProduct { tenant: 7, product: 42 }.dispatch().await)
            .await;
        let count = second
            .app
            .scope(async || laravel::db::table("jobs").count().await)
            .await?;
        Ok::<_, laravel::Error>((rebound, count))
    }
    .await;
    let cleanup_a = first.cleanup().await;
    let cleanup_b = second.cleanup_on("revision_b").await;
    let (rebound, count) = checked(checked(result, cleanup_a), cleanup_b)?;
    assert!(
        rebound.is_err(),
        "live binding must not evade an existing owner: {rebound:?}"
    );
    assert_eq!(count, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn encoding_an_ordinary_job_evaluates_runtime_options_once() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            OPTIONS_EVALUATIONS.store(0, Ordering::SeqCst);
            let encoded = laravel_queue::queue::EncodedJob::from_ref(&CountedOptions)?;
            let evaluations = OPTIONS_EVALUATIONS.load(Ordering::SeqCst);
            Ok::<_, laravel::Error>((encoded, evaluations))
        })
        .await;
    let (_encoded, evaluations) = checked(result, fixture.cleanup().await)?;
    assert_eq!(
        evaluations, 1,
        "encoding must preserve the base's one options evaluation"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn erased_unique_last_without_policy_rejects_before_worker_and_replay_effects() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture.app.scope(async || {
        LegacyRoot.dispatch().await?;
        let stored: Vec<StoredPayload> = laravel::db::default_connection()?.query("SELECT payload FROM jobs").select_as().await?;
        let mut value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
        value["chain"] = serde_json::json!({"jobs": [
            {"id":value["id"], "job":"uniqueness.ordinary", "data":{}},
            {"id":value["id"], "job":"uniqueness.rebuild", "data":{"tenant":7,"product":42}}
        ]});
        let payload = serde_json::to_string(&value)?;
        laravel::db::table("jobs").update(laravel::db::values! { payload: &payload }).await?;
        laravel::db::table("failed_jobs").insert(laravel::db::values! {
            job_id: value["id"].as_str().ok_or_else(|| std::io::Error::other("missing id"))?,
            connection: "database", queue: "default", payload: &payload, error: "retained fixture", failed_at: laravel::time::Timestamp::now()
        }).await?;
        let retry = fixture.app.command("queue:retry all").await;
        let worker = tokio::time::timeout(std::time::Duration::from_secs(10), fixture.app.command("queue:work --max-jobs=1 --stop-when-empty")).await?;
        let calls = fixture.app.resolve::<Calls>().await.0.load(Ordering::SeqCst);
        let failed = laravel::db::table("failed_jobs").count().await?;
        Ok::<_, laravel::Error>((retry, worker, calls, failed))
    }).await;
    let (retry, _worker, calls, failed) = checked(result, fixture.cleanup().await)?;
    assert_eq!(calls, 0, "erased preflight must run before the ordinary root handler");
    retry.assert_exit_code(1);
    assert!(failed >= 1, "rejected replay must preserve the failed row");
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn missing_native_database_binding_never_strands_dispatch_or_replay_admission() -> laravel::Result<()> {
    let fixture = Fixture::configured(|config| {
        config.queue.add_connection(
            "broken",
            laravel::config::queue::DatabaseQueue::new().connection("missing"),
        );
    })
    .await?;
    let result = fixture
        .app
        .scope(async || {
            let absent = RebuildProduct { tenant: 7, product: 42 }
                .dispatch()
                .on_connection("broken")
                .await;
            let good = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
            PermanentFailure.dispatch().await?;
            let worker = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                fixture.app.command("queue:work --stop-when-empty"),
            )
            .await?;
            laravel::db::table("failed_jobs")
                .update(laravel::db::values! { connection: "broken" })
                .await?;
            let retry = fixture.app.command("queue:retry all").await;
            let failed = laravel::db::table("failed_jobs").count().await?;
            let fresh = PermanentFailure.dispatch().await;
            Ok::<_, laravel::Error>((absent, good, worker, retry, failed, fresh))
        })
        .await;
    let (absent, good, _worker, retry, failed, fresh) = checked(result, fixture.cleanup().await)?;
    assert!(
        absent
            .as_ref()
            .is_err_and(|error| !error.to_string().contains("may have been accepted")),
        "definite pre-INSERT configuration failure is not uncertainty: {absent:?}"
    );
    assert!(good.is_ok(), "absent native push must not acquire ownership: {good:?}");
    retry.assert_exit_code(1);
    assert_eq!(failed, 1);
    assert!(
        fresh.is_ok(),
        "absent native replay must not acquire ownership: {fresh:?}"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn native_fail_error_preserves_primary_error_and_retains_uncertain_owner() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture.app.scope(async || {
        PermanentFailure.dispatch().await?;
        laravel::db::default_connection()?.query("CREATE TRIGGER native_fail AFTER DELETE ON jobs BEGIN SELECT RAISE(FAIL, 'native failure acknowledgement lost'); END").statement().await?;
        let worker = tokio::time::timeout(std::time::Duration::from_secs(10), fixture.app.command("queue:work --stop-when-empty")).await?;
        let queued = laravel::db::table("jobs").count().await?;
        let duplicate = PermanentFailure.dispatch().await;
        Ok::<_, laravel::Error>((worker, queued, duplicate))
    }).await;
    let (worker, queued, duplicate) = checked(result, fixture.cleanup().await)?;
    worker
        .assert_error_output_contains("primary failure")
        .assert_error_output_contains("native failure acknowledgement lost");
    assert_eq!(queued, 0, "native delete executed despite its error");
    assert!(duplicate.as_ref().is_err_and(|error| error.is::<DuplicateJob>()));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn uncertainty_and_payload_debug_never_expose_owner_or_seal() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture.app.scope(async || {
        laravel::db::default_connection()?.query("CREATE TRIGGER debug_uncertain AFTER INSERT ON jobs BEGIN SELECT RAISE(FAIL, 'uncertain debug fixture'); END").statement().await?;
        let error = RebuildProduct { tenant: 7, product: 42 }.dispatch().await.expect_err("uncertain INSERT must error");
        let stored: Vec<StoredPayload> = laravel::db::default_connection()?.query("SELECT payload FROM jobs").select_as().await?;
        let mut value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
        let owner = value["unique"]["owner"].as_str().ok_or_else(|| std::io::Error::other("missing owner"))?.to_owned();
        let seal = value["unique"]["seal"].as_str().ok_or_else(|| std::io::Error::other("missing seal"))?.to_owned();
        let error_formats = [format!("{error}"), format!("{error:?}"), format!("{error:#?}")];
        value["unique"]["owner"] = "OWNER_CAPABILITY_SENTINEL_12345678".into();
        value["unique"]["seal"] = "AUTHENTICATED_SEAL_SENTINEL".into();
        let payload: laravel_queue::queue::Payload = serde_json::from_value(value)?;
        Ok::<_, laravel::Error>((error_formats, owner, seal, format!("{payload:?}"), format!("{payload:#?}")))
    }).await;
    let (formats, owner, seal, compact, alternate) = checked(result, fixture.cleanup().await)?;
    for text in formats {
        assert!(
            !text.contains(&owner) && !text.contains(&seal),
            "error formatting exposed ownership capability"
        );
    }
    for text in [compact, alternate] {
        assert!(
            !text.contains("OWNER_CAPABILITY_SENTINEL_12345678") && !text.contains("AUTHENTICATED_SEAL_SENTINEL"),
            "payload formatting exposed ownership capability"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn scenario_panic_still_reaches_fixture_cleanup() -> laravel::Result<()> {
    use futures_util::FutureExt;
    let fixture = Fixture::new().await?;
    let observed = std::panic::AssertUnwindSafe(async {
        let result = fixture
            .app
            .scope(async || {
                laravel::cache::put("panic-fixture-key", "owned", std::time::Duration::from_secs(60)).await?;
                if std::hint::black_box(true) {
                    panic!("scenario panic sentinel");
                }
                Ok::<_, laravel::Error>(())
            })
            .await;
        checked(result, fixture.cleanup().await)
    })
    .catch_unwind()
    .await;
    let remaining = fixture
        .app
        .scope(async || laravel::cache::get::<String>("panic-fixture-key").await)
        .await;
    let remaining = checked(remaining, fixture.cleanup().await)?;
    assert!(remaining.is_none(), "panic skipped finally-style fixture cleanup");
    assert!(observed.as_ref().is_ok_and(|result| {
        result
            .as_ref()
            .is_err_and(|error| error.to_string().contains("scenario panic sentinel"))
    }));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn cancelled_command_is_drained_before_fixture_keys_are_removed() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture.app.scope(async || {
        FixturePending.dispatch().await?;
        let activity = fixture.app.resolve::<FixtureActivity>().await;
        let mut command = Box::pin(std::future::IntoFuture::into_future(fixture.app.command("queue:work --max-jobs=1 --stop-when-empty")));
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            tokio::select! {
                _ = &mut command => Err::<(), laravel::Error>(std::io::Error::other("worker ended before fixture entered").into()),
                () = activity.entered.notified() => Ok(()),
            }
        }).await??;
        drop(command);
        Ok::<_, laravel::Error>(activity)
    }).await;
    let cleanup = fixture.cleanup().await;
    let activity = checked(result, cleanup)?;
    let active_after_cleanup = activity.active.load(Ordering::SeqCst);
    // Recover the unfixed counterexample before failing the assertion; no worker may retain fixture custody.
    let recovery = fixture
        .app
        .scope(async || {
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    if activity.active.load(Ordering::SeqCst) == 0 && laravel::db::table("jobs").count().await? == 0 {
                        return Ok::<(), laravel::Error>(());
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await?
        })
        .await;
    checked(recovery, fixture.cleanup().await)?;
    assert_eq!(
        active_after_cleanup, 0,
        "fixture cleanup ran while an abandoned command's worker was active"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn stalled_failed_record_is_bounded_and_later_owner_cleanup_still_runs() -> laravel::Result<()> {
    let fixture = Fixture::configured(|config| {
        let mut recording = ConnectionConfig::new("sqlite::memory:");
        recording.max_connections = 1;
        config.database.connections.insert("recording".into(), recording);
        config.queue.failed = laravel::config::queue::DatabaseFailedJobs::new()
            .connection("recording")
            .into();
    })
    .await?;
    let result = fixture
        .app
        .scope(async || {
            let recording = laravel::db::connection("recording")?;
            recording
                .query(crate::support::queue::create_failed_table(recording.driver()))
                .statement()
                .await?;
            // Hold the sole writer without entering its scope, so the worker must lease another.
            let held = recording.begin().await?;
            let run = async {
                FinalizationProbe.dispatch().await?;
                let completion = tokio::time::timeout(
                    std::time::Duration::from_secs(7),
                    fixture.app.command("queue:work --max-jobs=1 --stop-when-empty"),
                )
                .await;
                let hooks = fixture.app.resolve::<Calls>().await.0.load(Ordering::SeqCst);
                let fresh = FinalizationProbe.dispatch().await;
                Ok::<_, laravel::Error>((completion, hooks, fresh))
            }
            .await;
            checked(run, held.rollback().await)
        })
        .await;
    let (completion, hooks, fresh) = checked(result, fixture.cleanup().await)?;
    assert!(completion.is_ok(), "stalled record exceeded finalization budget");
    let completion = completion?;
    completion
        .assert_error_output_contains("finalization primary sentinel")
        .assert_error_output_contains("finalization hook sentinel")
        .assert_error_output_contains("timed out");
    assert_eq!(hooks, 1, "record timeout must not skip later hook");
    assert!(
        fresh.is_ok(),
        "record timeout must not skip later owner cleanup: {fresh:?}"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn live_binding_drift_does_not_release_ownership_in_either_database() -> laravel::Result<()> {
    let fixture = Fixture::configured(|config| {
        config
            .cache
            .add_store("signals", laravel::config::cache::StoreConfig::Memory);
        config.cache.default = "signals".into();
    })
    .await?;
    let manager = fixture.app.resolve::<RedisManager>().await;
    let source = laravel::config::redis::ConnectionConfig::new(std::env::var("LARAVEL_TEST_REDIS_URL")?);
    manager.add_connection("revision_b", source.clone().database(1));
    let result = fixture
        .app
        .scope(async || {
            RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
            let stored: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
            let key = format!(
                "{}{}",
                fixture.prefix,
                value["unique"]["key"]
                    .as_str()
                    .ok_or_else(|| std::io::Error::other("missing key"))?
            );
            let owner = value["unique"]["owner"]
                .as_str()
                .ok_or_else(|| std::io::Error::other("missing owner"))?
                .to_owned();
            let mut other = manager.connection("revision_b")?;
            let _: String = client::cmd("SET")
                .arg(&key)
                .arg(&owner)
                .arg("PX")
                .arg(60_000)
                .query_async(&mut other)
                .await?;
            manager.add_connection("coordination", source.clone().database(1));
            let worker = fixture.app.command("queue:work --stop-when-empty").await;
            let b: Option<String> = client::cmd("GET").arg(&key).query_async(&mut other).await?;
            let mut original = manager.connection("uniqueness_cleanup")?;
            let a: Option<String> = client::cmd("GET").arg(&key).query_async(&mut original).await?;
            manager.add_connection("coordination", source);
            Ok::<_, laravel::Error>((worker, owner, a, b))
        })
        .await;
    let cleanup_a = fixture.cleanup().await;
    let cleanup_b = fixture.cleanup_on("revision_b").await;
    let (_worker, owner, a, b) = checked(checked(result, cleanup_a), cleanup_b)?;
    assert_eq!(a.as_deref(), Some(owner.as_str()));
    assert_eq!(
        b.as_deref(),
        Some(owner.as_str()),
        "drifted worker must never unlock the replacement backend"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn stalled_owner_release_reports_bounded_uncertainty_after_confirmed_delete() -> laravel::Result<()> {
    let fixture = Fixture::configured(|config| {
        config
            .cache
            .add_store("signals", laravel::config::cache::StoreConfig::Memory);
        config.cache.default = "signals".into();
        config
            .redis
            .connections
            .get_mut("coordination")
            .expect("fixture coordination")
            .response_timeout = None;
    })
    .await?;
    let setup = fixture
        .app
        .scope(async || {
            RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
            let stored: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
            let key = format!(
                "{}{}",
                fixture.prefix,
                value["unique"]["key"]
                    .as_str()
                    .ok_or_else(|| std::io::Error::other("missing key"))?
            );
            Ok::<_, laravel::Error>(key)
        })
        .await;
    let key = match setup {
        Ok(key) => key,
        Err(error) => return checked(Err(error), fixture.cleanup().await),
    };
    let manager = fixture.app.resolve::<RedisManager>().await;
    let mut transport = manager.connection("coordination")?;
    let mut control = manager.connection("uniqueness_cleanup")?;
    let marker = format!("{}release-marker", fixture.prefix);
    let blocker = format!("{}release-blocker", fixture.prefix);
    let blocked_marker = marker.clone();
    let blocked_key = blocker.clone();
    let blocked = tokio::spawn(async move {
        let mut pipeline = client::pipe();
        pipeline
            .cmd("SET")
            .arg(blocked_marker)
            .arg("started")
            .arg("PX")
            .arg(30_000)
            .ignore();
        pipeline.cmd("BLPOP").arg(blocked_key).arg(0).ignore();
        pipeline.query_async::<()>(&mut transport).await?;
        Ok::<(), laravel::Error>(())
    });
    let observed = fixture
        .app
        .scope(async || {
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                loop {
                    let started: Option<String> = client::cmd("GET").arg(&marker).query_async(&mut control).await?;
                    if started.is_some() {
                        return Ok::<(), laravel::Error>(());
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await??;
            let completion = tokio::time::timeout(
                std::time::Duration::from_secs(7),
                fixture.app.command("queue:work --max-jobs=1 --stop-when-empty"),
            )
            .await;
            let queued = laravel::db::table("jobs").count().await?;
            let owner: Option<String> = client::cmd("GET").arg(&key).query_async(&mut control).await?;
            Ok::<_, laravel::Error>((completion, queued, owner))
        })
        .await;
    // Unblock only this fixture's connection, then join it before any key cleanup.
    let unblock: laravel::Result<u64> = client::cmd("LPUSH")
        .arg(&blocker)
        .arg("finish")
        .query_async(&mut control)
        .await
        .map_err(Into::into);
    let joined = match fixture
        .app
        .finish_blocker(
            blocked,
            std::time::Duration::from_secs(5),
            std::time::Duration::from_secs(5),
        )
        .await
    {
        BlockerCompletion::Joined { aborted, result } => {
            if aborted {
                manager.remove_connection("coordination");
            }
            result
        }
        BlockerCompletion::Retained(error) => Err(error),
    };
    let cleanup = fixture.cleanup().await;
    let (completion, queued, owner) = checked(checked(checked(observed, unblock.map(drop)), joined), cleanup)?;
    assert_eq!(
        queued, 0,
        "native delete remains committed even when owner cleanup stalls"
    );
    assert!(
        owner.is_some(),
        "ownership must still be retained before the blocked release can execute"
    );
    let completion = completion?;
    completion
        .assert_error_output_contains("OwnerRelease")
        .assert_error_output_contains("timed out");
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn scenario_panic_and_cleanup_error_preserve_both_full_errors() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            laravel::cache::put("panic-cleanup-key", "owned", std::time::Duration::from_secs(60)).await?;
            if std::hint::black_box(true) {
                panic!("combined panic sentinel");
            }
            Ok::<(), laravel::Error>(())
        })
        .await;
    let manager = fixture.app.resolve::<RedisManager>().await;
    manager.remove_connection("uniqueness_cleanup");
    let combined = checked(result, fixture.cleanup().await);
    manager.add_connection(
        "uniqueness_cleanup",
        laravel::config::redis::ConnectionConfig::new(std::env::var("LARAVEL_TEST_REDIS_URL")?),
    );
    fixture.cleanup().await?;
    let error = combined.expect_err("both failure outcomes must be returned");
    let errors = error
        .downcast_ref::<FixtureFailures>()
        .expect("both full errors must be retained, not stringified cleanup context");
    assert!(errors.primary.to_string().contains("combined panic sentinel"));
    assert!(errors.cleanup.to_string().contains("isn't defined"));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn unknown_payload_format_cannot_be_republished_or_forgotten_by_retry() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture.app.scope(async || {
        LegacyRoot.dispatch().await?;
        let stored: Vec<StoredPayload> = laravel::db::default_connection()?.query("SELECT payload FROM jobs").select_as().await?;
        let mut value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
        value["version"] = 999.into();
        laravel::db::table("failed_jobs").insert(laravel::db::values! {
            job_id: value["id"].as_str().ok_or_else(|| std::io::Error::other("missing id"))?,
            connection: "database", queue: "default", payload: serde_json::to_string(&value)?, error: "unknown format", failed_at: laravel::time::Timestamp::now()
        }).await?;
        laravel::db::table("jobs").delete().await?;
        let retry = fixture.app.command("queue:retry all").await;
        let failed = laravel::db::table("failed_jobs").count().await?;
        let queued = laravel::db::table("jobs").count().await?;
        Ok::<_, laravel::Error>((retry, failed, queued))
    }).await;
    let (retry, failed, queued) = checked(result, fixture.cleanup().await)?;
    assert_eq!(
        (failed, queued),
        (1, 0),
        "retry must reject unsupported wire versions before push or forget"
    );
    retry.assert_exit_code(1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn r2_runtime_unique_options_without_static_declaration_reject_before_effects() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            let dispatched = laravel::queue::dispatch(UndeclaredManualUnique).await;
            let queued = laravel::db::table("jobs").count().await?;
            let fake = laravel::queue::fake();
            let recorded_result = laravel::queue::dispatch(UndeclaredManualUnique).await;
            let recorded = fake.pushed::<UndeclaredManualUnique>().len();
            Ok::<_, laravel::Error>((dispatched, queued, recorded_result, recorded))
        })
        .await;
    let (dispatched, queued, recorded_result, recorded) = checked(result, fixture.cleanup().await)?;
    assert!(
        dispatched
            .as_ref()
            .is_err_and(|error| error.to_string().contains("invalid unique declaration")),
        "runtime uniqueness without a static declaration must explicitly reject: {dispatched:?}"
    );
    assert_eq!((queued, recorded), (0, 0));
    assert!(recorded_result.is_err_and(|error| error.to_string().contains("invalid unique declaration")));
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn r2_registered_manual_declaration_guards_raw_replay_and_erased_unique_last() -> laravel::Result<()> {
    for shape in ["root", "chain", "nested-batch"] {
        let fixture = Fixture::new().await?;
        let result = fixture.app.scope(async || {
            DECLARED_MANUAL_OPTIONS.store(0, Ordering::SeqCst);
            laravel::queue::dispatch(DeclaredManualUnique).await?;
            let at_dispatch = DECLARED_MANUAL_OPTIONS.load(Ordering::SeqCst);
            let completed = fixture.app.command("queue:work --max-jobs=1 --stop-when-empty").await;
            completed.assert_successful();
            laravel::queue::dispatch(DeclaredManualUnique).await?;
            laravel::db::table("jobs").delete().await?; // Retain owner A while exercising legacy raw work.
            LegacyRoot.dispatch().await?;
            let stored: Vec<StoredPayload> = laravel::db::default_connection()?.query("SELECT payload FROM jobs").select_as().await?;
            let mut value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
            let link = serde_json::json!({"id":value["id"],"job":"uniqueness.declared-manual","data":{}});
            match shape {
                "root" => value["job"] = "uniqueness.declared-manual".into(),
                "chain" => value["chain"] = serde_json::json!({"jobs":[
                    {"id":value["id"],"job":"uniqueness.ordinary","data":{}}, link
                ]}),
                _ => value["chain"] = serde_json::json!({"jobs":[
                    {"id":value["id"],"job":"uniqueness.ordinary","data":{}},
                    {"batch":{"id":value["id"],"jobs":[{"jobs":[link]}]}}
                ]}),
            }
            let payload = serde_json::to_string(&value)?;
            laravel::db::table("jobs").update(laravel::db::values! {payload: &payload}).await?;
            laravel::db::table("failed_jobs").insert(laravel::db::values! {
                job_id:value["id"].as_str().ok_or_else(|| std::io::Error::other("missing id"))?,
                connection:"database",queue:"default",payload:&payload,error:"manual legacy fixture",failed_at:laravel::time::Timestamp::now()
            }).await?;
            DECLARED_MANUAL_OPTIONS.store(0, Ordering::SeqCst);
            let retry = fixture.app.command("queue:retry all").await;
            let retained = laravel::db::table("failed_jobs").count().await?;
            let queued_before_worker = laravel::db::table("jobs").count().await?;
            let worker = fixture.app.command("queue:work --stop-when-empty").await;
            let calls = fixture.app.resolve::<Calls>().await.0.load(Ordering::SeqCst);
            let erased_evaluations = DECLARED_MANUAL_OPTIONS.load(Ordering::SeqCst);
            let duplicate = laravel::queue::dispatch(DeclaredManualUnique).await;
            let queued = laravel::db::table("jobs").count().await?;
            Ok::<_, laravel::Error>((at_dispatch, retry, retained, queued_before_worker, worker, calls, erased_evaluations, duplicate, queued))
        }).await;
        let (at_dispatch, retry, retained, before, worker, calls, erased_evaluations, duplicate, queued) =
            checked(result, fixture.cleanup().await)?;
        assert_eq!(at_dispatch, 1);
        retry.assert_exit_code(1);
        assert_eq!(
            (retained, before, calls, erased_evaluations, queued),
            (1, 1, 0, 0, 0),
            "shape {shape}"
        );
        assert!(!worker.error_output().is_empty());
        assert!(duplicate.is_err_and(|error| error.is::<DuplicateJob>()));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn r2_manual_ordinary_defaults_keep_format_one_dispatch_and_worker_behavior() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            laravel::queue::dispatch(ManualOrdinary).await?;
            laravel::queue::dispatch(ManualOrdinary).await?;
            let rows: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let ordinary = rows.iter().all(|row| {
                serde_json::from_str::<serde_json::Value>(&row.payload)
                    .is_ok_and(|value| value["version"] == 1 && value.get("unique").is_none())
            });
            let worker = fixture.app.command("queue:work --stop-when-empty").await;
            let queued = laravel::db::table("jobs").count().await?;
            Ok::<_, laravel::Error>((rows.len(), ordinary, worker, queued))
        })
        .await;
    let (count, ordinary, worker, queued) = checked(result, fixture.cleanup().await)?;
    worker.assert_successful();
    assert_eq!((count, queued), (2, 0));
    assert!(ordinary);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn r2_blocker_abort_join_is_bounded_and_unconfirmed_tasks_keep_custody() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let completed = tokio::spawn(async { Ok::<(), laravel::Error>(()) });
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while !completed.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    match fixture
        .app
        .finish_blocker(completed, std::time::Duration::ZERO, std::time::Duration::from_secs(1))
        .await
    {
        BlockerCompletion::Joined { aborted: false, result } => result?,
        _ => {
            return checked(
                Err(std::io::Error::other("normal blocker completion was not confirmed").into()),
                fixture.cleanup().await,
            );
        }
    }
    let aborted = tokio::spawn(async {
        std::future::pending::<()>().await;
        Ok::<(), laravel::Error>(())
    });
    match fixture
        .app
        .finish_blocker(aborted, std::time::Duration::ZERO, std::time::Duration::from_secs(1))
        .await
    {
        BlockerCompletion::Joined { aborted: true, result } => {
            if !result.is_err_and(|error| error.is::<tokio::time::error::Elapsed>()) {
                return checked(
                    Err(std::io::Error::other("confirmed abort lost its initiating deadline").into()),
                    fixture.cleanup().await,
                );
            }
        }
        _ => {
            return checked(
                Err(std::io::Error::other("cooperative blocker abort was not confirmed").into()),
                fixture.cleanup().await,
            );
        }
    }
    let setup = fixture
        .app
        .scope(async || {
            laravel::cache::put("r2-custody-marker", "owned", std::time::Duration::from_secs(60)).await?;
            let manager = fixture.app.resolve::<RedisManager>().await;
            let connection = manager.connection("coordination")?;
            Ok::<_, laravel::Error>(tokio::spawn(async move {
                let _connection = connection;
                std::future::pending::<()>().await;
                Ok::<(), laravel::Error>(())
            }))
        })
        .await;
    let blocked = match setup {
        Ok(blocked) => blocked,
        Err(error) => return checked(Err(error), fixture.cleanup().await),
    };
    let identity = blocked.id();
    let unconfirmed = match fixture
        .app
        .finish_blocker(blocked, std::time::Duration::ZERO, std::time::Duration::ZERO)
        .await
    {
        BlockerCompletion::Retained(error) => error,
        BlockerCompletion::Joined { result, .. } => {
            return checked(
                result.and(Err(
                    std::io::Error::other("zero confirmation budget falsely joined").into()
                )),
                fixture.cleanup().await,
            );
        }
    };
    let prefix = fixture.prefix.clone();
    drop(fixture);
    let retained = {
        let mut custody = PENDING_FIXTURES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        custody
            .iter()
            .position(|fixture| fixture.prefix == prefix)
            .map(|position| custody.remove(position))
    }
    .ok_or_else(|| std::io::Error::other("blocker custody was detached"))?;
    let fixture = Fixture {
        app: FixtureApplication {
            inner: retained.inner,
            prefix: prefix.clone(),
            commands: std::sync::Mutex::new(retained.commands),
        },
        prefix,
    };
    let marker = fixture
        .app
        .scope(async || laravel::cache::get::<String>("r2-custody-marker").await)
        .await;
    let cleanup = fixture.cleanup().await; // Confirms the retained abort before removing keys.
    let errors = checked::<()>(Err(unconfirmed), cleanup).expect_err("initiating uncertainty must remain visible");
    let aggregate = errors
        .downcast_ref::<FixtureFailures>()
        .ok_or_else(|| std::io::Error::other("blocker uncertainty and checked join error were not both retained"))?;
    let pending = aggregate
        .primary
        .downcast_ref::<FixtureBlockerUnconfirmed>()
        .ok_or_else(|| std::io::Error::other("missing typed blocker uncertainty"))?;
    assert_eq!(pending.id, identity);
    assert_eq!(pending.prefix, fixture.prefix);
    assert!(aggregate.cleanup.is::<FixtureDrainFailure>());
    assert_eq!(marker?.as_deref(), Some("owned"));
    let remaining = fixture
        .app
        .scope(async || laravel::cache::get::<String>("r2-custody-marker").await)
        .await?;
    assert!(remaining.is_none());
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn r2_static_declaration_without_runtime_policy_is_typed_invalid_before_composition() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            let missing = laravel::queue::dispatch(DeclaredWithoutPolicy).await;
            let unmarked = laravel::queue::dispatch(UndeclaredManualUnique).await;
            let chain = laravel::queue::chain((Ordinary, DeclaredWithoutPolicy)).await;
            let queued = laravel::db::table("jobs").count().await?;
            Ok::<_, laravel::Error>((missing, unmarked, chain, queued))
        })
        .await;
    let (missing, unmarked, chain, queued) = checked(result, fixture.cleanup().await)?;
    assert!(missing.is_err_and(|error| error.is::<laravel::queue::InvalidUniqueDeclaration>()));
    assert!(unmarked.is_err_and(|error| error.is::<laravel::queue::InvalidUniqueDeclaration>()));
    assert!(chain.is_err_and(|error| error.is::<laravel::queue::InvalidUniqueDeclaration>()));
    assert_eq!(queued, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn retained_lifetime_must_not_exceed_the_existing_redis_lock_precision() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            let encoded = laravel_queue::queue::EncodedJob::from_ref(&UnrepresentableUniqueLifetime);
            let queued = laravel::db::table("jobs").count().await?;
            Ok::<_, laravel::Error>((encoded, queued))
        })
        .await;
    let (encoded, queued) = checked(result, fixture.cleanup().await)?;
    assert!(
        encoded.is_err(),
        "retained lifetime must not claim a longer duration than the existing lock primitive can represent"
    );
    assert_eq!(queued, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn invalid_authenticated_policy_errors_never_render_decrypted_capabilities() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
            let stored: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let mut value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
            value["unique"]["seal"] = laravel::crypt::encrypt("AUTHENTICATED_SEAL_SENTINEL")?.into();
            let payload = serde_json::to_string(&value)?;
            laravel::db::table("jobs")
                .update(laravel::db::values! { payload: &payload })
                .await?;
            let worker = fixture.app.command("queue:work --max-jobs=1 --stop-when-empty").await;
            let duplicate = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
            let retry = fixture.app.command("queue:retry all").await;
            let failed = laravel::db::table("failed_jobs").count().await?;
            Ok::<_, laravel::Error>((worker, retry, duplicate, failed))
        })
        .await;
    let (worker, retry, duplicate, failed) = checked(result, fixture.cleanup().await)?;
    for output in [worker.error_output(), retry.error_output()] {
        assert!(
            !output.contains("AUTHENTICATED_SEAL_SENTINEL"),
            "policy authentication diagnostics exposed decrypted capability bytes"
        );
    }
    assert!(duplicate.is_err_and(|error| error.is::<DuplicateJob>()));
    retry.assert_exit_code(1);
    assert_eq!(failed, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn review_control_options_snapshots_for_worker_unique_dispatch_and_manual_sync() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            WorkerCountedOptions.dispatch().await?;
            WORKER_OPTIONS_EVALUATIONS.store(0, Ordering::SeqCst);
            let worker = fixture.app.command("queue:work --max-jobs=1 --stop-when-empty").await;
            let ordinary = WORKER_OPTIONS_EVALUATIONS.load(Ordering::SeqCst);
            UNIQUE_OPTIONS_EVALUATIONS.store(0, Ordering::SeqCst);
            CountedUniqueOptions.dispatch().await?;
            let unique_dispatch = UNIQUE_OPTIONS_EVALUATIONS.load(Ordering::SeqCst);
            UNIQUE_OPTIONS_EVALUATIONS.store(0, Ordering::SeqCst);
            let unique_worker = fixture.app.command("queue:work --max-jobs=1 --stop-when-empty").await;
            let unique_attempt = UNIQUE_OPTIONS_EVALUATIONS.load(Ordering::SeqCst);
            let fake = laravel::queue::fake();
            let manual = laravel::queue::dispatch_sync(ManualUniqueOptions).await;
            let recorded = fake.pushed::<ManualUniqueOptions>().len();
            Ok::<_, laravel::Error>((
                worker,
                ordinary,
                unique_dispatch,
                unique_worker,
                unique_attempt,
                manual,
                recorded,
            ))
        })
        .await;
    let (worker, ordinary, unique_dispatch, unique_worker, unique_attempt, manual, recorded) =
        checked(result, fixture.cleanup().await)?;
    worker.assert_successful();
    unique_worker.assert_successful();
    assert_eq!((ordinary, unique_dispatch, unique_attempt), (1, 1, 1));
    assert!(manual.is_err_and(|error| error.to_string().contains("synchronous dispatch")));
    assert_eq!(recorded, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn review_control_runtime_cluster_rebind_before_and_after_cache_resolution() -> laravel::Result<()> {
    for resolved in [false, true] {
        let fixture = Fixture::new().await?;
        let result = fixture
            .app
            .scope(async || {
                if resolved {
                    drop(laravel::cache::manager().store("queue_coordination")?);
                }
                let manager = fixture.app.resolve::<RedisManager>().await;
                manager.add_connection(
                    "coordination",
                    laravel::config::redis::ConnectionConfig::cluster([std::env::var("LARAVEL_TEST_REDIS_URL")?]),
                );
                let rejected = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
                let queued = laravel::db::table("jobs").count().await?;
                manager.add_connection(
                    "coordination",
                    laravel::config::redis::ConnectionConfig::new(std::env::var("LARAVEL_TEST_REDIS_URL")?),
                );
                let restored = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
                Ok::<_, laravel::Error>((rejected, queued, restored))
            })
            .await;
        let (rejected, queued, restored) = checked(result, fixture.cleanup().await)?;
        assert!(rejected.is_err_and(|error| error.to_string().contains("standalone")));
        assert_eq!(queued, 0);
        assert!(restored.is_ok());
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn review_control_nested_erased_batch_rejects_before_root_and_retry_effects() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture.app.scope(async || {
        LegacyRoot.dispatch().await?;
        let stored: Vec<StoredPayload> = laravel::db::default_connection()?.query("SELECT payload FROM jobs").select_as().await?;
        let mut value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
        value["chain"] = serde_json::json!({"jobs":[
            {"id":value["id"],"job":"uniqueness.ordinary","data":{}},
            {"batch":{"id":value["id"],"jobs":[{"jobs":[
                {"id":value["id"],"job":"uniqueness.ordinary","data":{}},
                {"id":value["id"],"job":"uniqueness.rebuild","data":{"tenant":7,"product":42}}
            ]}]}}
        ]});
        let payload = serde_json::to_string(&value)?;
        laravel::db::table("jobs").update(laravel::db::values! { payload: &payload }).await?;
        laravel::db::table("failed_jobs").insert(laravel::db::values! {
            job_id: value["id"].as_str().ok_or_else(|| std::io::Error::other("missing id"))?,
            connection: "database", queue: "default", payload: &payload, error: "nested fixture", failed_at: laravel::time::Timestamp::now()
        }).await?;
        let retry = fixture.app.command("queue:retry all").await;
        let worker = fixture.app.command("queue:work --max-jobs=1 --stop-when-empty").await;
        let calls = fixture.app.resolve::<Calls>().await.0.load(Ordering::SeqCst);
        let queued = laravel::db::table("jobs").count().await?;
        let failed = laravel::db::table("failed_jobs").count().await?;
        Ok::<_, laravel::Error>((retry, worker, calls, queued, failed))
    }).await;
    let (retry, worker, calls, queued, failed) = checked(result, fixture.cleanup().await)?;
    retry
        .assert_exit_code(1)
        .assert_error_output_contains("bulk, chains or batches");
    worker.assert_error_output_contains("bulk, chains or batches");
    assert_eq!((calls, queued), (0, 0));
    assert!(failed >= 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn review_control_unconfirmed_drain_keeps_process_custody_until_checked_join() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let started = fixture.app.scope(async || {
        FixturePending.dispatch().await?;
        laravel::cache::put("custody-marker", "owned", std::time::Duration::from_secs(60)).await?;
        let activity = fixture.app.resolve::<FixtureActivity>().await;
        let mut command = Box::pin(fixture.app.command("queue:work --max-jobs=1 --stop-when-empty"));
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            tokio::select! {
                _ = &mut command => Err::<(), laravel::Error>(std::io::Error::other("worker ended before entry").into()),
                () = activity.entered.notified() => Ok(()),
            }
        }).await??;
        drop(command);
        Ok::<_, laravel::Error>(activity)
    }).await;
    let activity = match started {
        Ok(activity) => activity,
        Err(error) => return checked(Err(error), fixture.cleanup().await),
    };
    let unconfirmed = fixture.app.drain_commands_with_budget(std::time::Duration::ZERO).await;
    let prefix = fixture.prefix.clone();
    drop(fixture);
    let retained = {
        let mut pending = PENDING_FIXTURES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        pending
            .iter()
            .position(|fixture| fixture.prefix == prefix)
            .map(|position| pending.remove(position))
    };
    let retained =
        retained.ok_or_else(|| std::io::Error::other("unconfirmed command was detached instead of retained"))?;
    let fixture = Fixture {
        app: FixtureApplication {
            inner: retained.inner,
            prefix: prefix.clone(),
            commands: std::sync::Mutex::new(retained.commands),
        },
        prefix,
    };
    let marker = fixture
        .app
        .scope(async || laravel::cache::get::<String>("custody-marker").await)
        .await;
    let marker = checked(marker, fixture.cleanup().await)?;
    assert!(
        unconfirmed
            .as_ref()
            .is_err_and(|error| error.is::<FixtureDrainFailure>())
    );
    assert_eq!(marker.as_deref(), Some("owned"));
    assert_eq!(activity.active.load(Ordering::SeqCst), 0);
    let remaining = fixture
        .app
        .scope(async || laravel::cache::get::<String>("custody-marker").await)
        .await?;
    assert!(remaining.is_none());
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn proto_unsupported_model_descriptor_rejects_before_model_sql_and_owner_cleanup() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let queries = std::sync::Arc::new(AtomicU64::new(0));
    let result = fixture
        .app
        .scope(async || {
            laravel::db::default_connection()?
                .query("CREATE TABLE uniqueness_models (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
                .statement()
                .await?;
            let model = laravel::model::create!(UniqueModel { name: "protocol" })
                .quietly()
                .await?;
            ModelUnique { model }.dispatch().await?;
            let stored: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let mut value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
            let owner = value["unique"]["owner"]
                .as_str()
                .ok_or_else(|| std::io::Error::other("missing real owner"))?
                .to_owned();
            let authenticated: serde_json::Value = laravel::crypt::decrypt(
                value["unique"]["seal"]
                    .as_str()
                    .ok_or_else(|| std::io::Error::other("missing real seal"))?,
            )?;
            assert!(
                authenticated.to_string().contains(&owner),
                "fixture must use the actual generated authenticated owner"
            );
            let key = format!(
                "{}{}",
                fixture.prefix,
                value["unique"]["key"]
                    .as_str()
                    .ok_or_else(|| std::io::Error::other("missing key"))?
            );
            value["model_data_version"] = 2.into();
            value["required_capabilities"] = serde_json::json!(["model-data-v2", "unique-ownership-v1"]);
            laravel::db::table("jobs")
                .update(laravel::db::values! { payload: serde_json::to_string(&value)? })
                .await?;
            let capture = std::sync::Arc::clone(&queries);
            laravel::db::manager().before_executing(move |query| {
                if query.sql.contains("uniqueness_models") {
                    capture.fetch_add(1, Ordering::SeqCst);
                }
                Ok(())
            });
            let worker = fixture.app.command("queue:work --max-jobs=1 --stop-when-empty").await;
            let calls = fixture.app.resolve::<Calls>().await.0.load(Ordering::SeqCst);
            let mut connection = fixture
                .app
                .resolve::<RedisManager>()
                .await
                .connection("uniqueness_cleanup")?;
            let retained: Option<String> = client::cmd("GET").arg(key).query_async(&mut connection).await?;
            Ok::<_, laravel::Error>((worker, calls, owner, retained))
        })
        .await;
    let (worker, calls, owner, retained) = checked(result, fixture.cleanup().await)?;
    assert_eq!(
        queries.load(Ordering::SeqCst),
        0,
        "unsupported model data must reject before model SQL"
    );
    assert_eq!(calls, 0, "unsupported model data must reject before handlers");
    assert_eq!(
        retained.as_deref(),
        Some(owner.as_str()),
        "unsupported metadata grants no unlock authority"
    );
    worker.assert_error_output_contains("queued wire");
    Ok(())
}

async fn proto_reject_wire(
    unique: bool,
    rewrite: impl FnOnce(String) -> laravel::Result<String>,
) -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture.app.scope(async || {
        if unique { RebuildProduct { tenant: 7, product: 42 }.dispatch().await?; } else { LegacyRoot.dispatch().await?; }
        let stored: Vec<StoredPayload> = laravel::db::default_connection()?.query("SELECT payload FROM jobs").select_as().await?;
        let original: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
        let wire = rewrite(stored[0].payload.clone())?;
        laravel::db::table("jobs").update(laravel::db::values! { payload: &wire }).await?;
        laravel::db::table("failed_jobs").insert(laravel::db::values! {
            job_id: original["id"].as_str().ok_or_else(|| std::io::Error::other("missing id"))?, connection:"database", queue:"default", payload:&wire, error:"protocol rejection fixture", failed_at:laravel::time::Timestamp::now()
        }).await?;
        let retry = fixture.app.command("queue:retry all").await;
        let failed = laravel::db::table("failed_jobs").count().await?;
        let before = laravel::db::table("jobs").count().await?;
        let worker = fixture.app.command("queue:work --max-jobs=1 --stop-when-empty").await;
        let queued = laravel::db::table("jobs").count().await?;
        let calls = fixture.app.resolve::<Calls>().await.0.load(Ordering::SeqCst);
        let mut retained = None;
        if unique {
            let mut redis = fixture.app.resolve::<RedisManager>().await.connection("uniqueness_cleanup")?;
            let key = format!("{}{}", fixture.prefix, original["unique"]["key"].as_str().ok_or_else(|| std::io::Error::other("missing key"))?);
            retained = client::cmd("GET").arg(key).query_async::<Option<String>>(&mut redis).await?;
        }
        Ok::<_, laravel::Error>((retry, worker, failed, before, queued, calls, retained, original))
    }).await;
    let (retry, worker, failed, before, queued, calls, retained, original) = checked(result, fixture.cleanup().await)?;
    retry.assert_exit_code(1);
    assert_eq!((failed, before, queued, calls), (1, 1, 0, 0));
    assert!(!worker.error_output().is_empty(), "worker must report rejection");
    if unique {
        assert_eq!(
            retained.as_deref(),
            original["unique"]["owner"].as_str(),
            "rejection must not release or reseal the retained owner"
        );
    }
    Ok(())
}

fn proto_edit(raw: &str, edit: impl FnOnce(&mut serde_json::Value)) -> laravel::Result<String> {
    let mut value = serde_json::from_str(raw)?;
    edit(&mut value);
    Ok(serde_json::to_string(&value)?)
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn proto_new_writer_roundtrips_authenticated_model_one_profile() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture.app.scope(async || {
        RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
        let stored: Vec<StoredPayload> = laravel::db::default_connection()?.query("SELECT payload FROM jobs").select_as().await?;
        let value: serde_json::Value = serde_json::from_str(&stored[0].payload)?;
        let payload: laravel_queue::queue::Payload = serde_json::from_str(&stored[0].payload)?;
        assert_eq!(serde_json::to_value(payload)?, value);
        let authenticated: serde_json::Value = laravel::crypt::decrypt(value["unique"]["seal"].as_str().ok_or_else(|| std::io::Error::other("missing seal"))?)?;
        assert_eq!(authenticated[0][0], "laravel.queue.unique.v2");
        assert_eq!(authenticated[0][7], 1);
        assert_eq!(authenticated[0][6], value["unique"]["owner"]);
        let mut normalized = value.clone();
        normalized["id"] = "00000000-0000-4000-8000-000000000001".into(); normalized["dispatched_at"] = 0.into();
        normalized["unique"]["namespace"] = "fixture:".into(); normalized["unique"]["coordinator"] = "FIXTURE_BINDING".into();
        normalized["unique"]["owner"] = "00000000000000000000000000000000".into(); normalized["unique"]["seal"] = "FIXTURE_SEAL_FOR_MODEL_DATA_1".into();
        assert_eq!(normalized, serde_json::json!({
            "version":2,"model_data_version":1,"required_capabilities":["unique-ownership-v1"],
            "id":"00000000-0000-4000-8000-000000000001","job":"uniqueness.rebuild","data":{"tenant":7,"product":42},"dispatched_at":0,
            "unique":{"store":"queue_coordination","namespace":"fixture:","key":"queue:unique:v1:[\"Laravel\",\"uniqueness.rebuild\",\"queue_coordination\",\"tenant:7:product:42\"]","ttl_ms":1800000,"owner":"00000000000000000000000000000000","coordinator":"FIXTURE_BINDING","seal":"FIXTURE_SEAL_FOR_MODEL_DATA_1"}
        }));
        let worker = fixture.app.command("queue:work --stop-when-empty").await;
        let fresh = RebuildProduct { tenant: 7, product: 42 }.dispatch().await;
        Ok::<_, laravel::Error>((worker, fresh))
    }).await;
    let (worker, fresh) = checked(result, fixture.cleanup().await)?;
    worker.assert_successful();
    assert!(fresh.is_ok());
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn proto_legacy_unknown_fields_and_object_data_remain_ordinary() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            LegacyRoot.dispatch().await?;
            let stored: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let wire = proto_edit(&stored[0].payload, |v| {
                v["data"] = serde_json::json!({"connection":"ordinary-key-component","key":42});
                v["ordinary_future"] = serde_json::json!({"nested":null});
            })?;
            let payload: laravel_queue::queue::Payload = serde_json::from_str(&wire)?;
            let retained = serde_json::to_value(payload)?;
            assert_eq!(retained["version"], 1);
            assert!(retained.get("ordinary_future").is_none());
            assert!(retained.get("model_data_version").is_none());
            laravel::db::table("jobs")
                .update(laravel::db::values! {payload:wire})
                .await?;
            let worker = fixture.app.command("queue:work --stop-when-empty").await;
            Ok::<_, laravel::Error>((worker, fixture.app.resolve::<Calls>().await.0.load(Ordering::SeqCst)))
        })
        .await;
    let (worker, calls) = checked(result, fixture.cleanup().await)?;
    worker.assert_successful();
    assert_eq!(calls, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn proto_malformed_descriptors_reject_before_replay_or_native_handler() -> laravel::Result<()> {
    for case in 0..10 {
        proto_reject_wire(true, |raw| {
            proto_edit(&raw, |v| match case {
                0 => {
                    v.as_object_mut().unwrap().remove("model_data_version");
                }
                1 => v["model_data_version"] = serde_json::Value::Null,
                2 => v["model_data_version"] = "1".into(),
                3 => v["model_data_version"] = 3.into(),
                4 => {
                    v.as_object_mut().unwrap().remove("required_capabilities");
                }
                5 => v["required_capabilities"] = serde_json::Value::Null,
                6 => v["required_capabilities"] = serde_json::json!([]),
                7 => v["required_capabilities"] = "unique-ownership-v1".into(),
                8 => v["required_capabilities"] = serde_json::json!(["unique-ownership-v1", "unique-ownership-v1"]),
                _ => {
                    v["required_capabilities"] =
                        serde_json::json!(["unique-ownership-v1", "model-data-v2", "unique-ownership-v1"])
                }
            })
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn proto_capabilities_must_exactly_match_policy_and_model_selector() -> laravel::Result<()> {
    for case in 0..5 {
        proto_reject_wire(true, |raw| {
            proto_edit(&raw, |v| match case {
                0 => v["required_capabilities"] = serde_json::json!(["unknown-capability"]),
                1 => v["required_capabilities"] = serde_json::json!(["model-data-v2"]),
                2 => {
                    v.as_object_mut().unwrap().remove("unique");
                }
                3 => v["unique"] = serde_json::Value::Null,
                _ => v["required_capabilities"] = serde_json::json!(["unique-ownership-v1", "model-data-v2"]),
            })
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn proto_original_json_duplicate_fields_never_collapse_before_validation() -> laravel::Result<()> {
    for extra in [
        r#""version":2"#,
        r#""model_data_version":1"#,
        r#""required_capabilities":["unique-ownership-v1"]"#,
        r#""unique":null"#,
    ] {
        proto_reject_wire(true, |raw| {
            Ok(format!(
                "{},{extra}}}",
                raw.strip_suffix('}')
                    .ok_or_else(|| std::io::Error::other("not object"))?
            ))
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn proto_unknown_v2_fields_reject_but_optional_trace_is_recognized() -> laravel::Result<()> {
    proto_reject_wire(true, |raw| {
        proto_edit(&raw, |v| {
            v["future_execution"] = serde_json::json!({"secret":"do-not-retain"})
        })
    })
    .await?;
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            RebuildProduct { tenant: 7, product: 42 }.dispatch().await?;
            let stored: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let wire = proto_edit(&stored[0].payload, |v| v["trace"] = serde_json::json!({}))?;
            laravel::db::table("jobs")
                .update(laravel::db::values! {payload:wire})
                .await?;
            Ok::<_, laravel::Error>(fixture.app.command("queue:work --stop-when-empty").await)
        })
        .await;
    checked(result, fixture.cleanup().await)?.assert_successful();
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn proto_descriptorless_unreleased_v2_and_v1_reserved_presence_reject() -> laravel::Result<()> {
    proto_reject_wire(true, |raw| {
        proto_edit(&raw, |v| {
            v.as_object_mut().unwrap().remove("model_data_version");
            v.as_object_mut().unwrap().remove("required_capabilities");
        })
    })
    .await?;
    for field in ["model_data_version", "required_capabilities", "unique"] {
        proto_reject_wire(false, |raw| proto_edit(&raw, |v| v[field] = serde_json::Value::Null)).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn proto_authenticated_owner_seal_is_bound_to_the_model_selector() -> laravel::Result<()> {
    proto_reject_wire(true, |raw| {
        let mut value: serde_json::Value = serde_json::from_str(&raw)?;
        let mut plaintext: serde_json::Value = laravel::crypt::decrypt(
            value["unique"]["seal"]
                .as_str()
                .ok_or_else(|| std::io::Error::other("missing seal"))?,
        )?;
        assert_eq!(plaintext[0][7], 1);
        plaintext[0][7] = 2.into();
        value["unique"]["seal"] = laravel::crypt::encrypt(plaintext)?.into();
        Ok(serde_json::to_string(&value)?)
    })
    .await
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn proto_failed_replay_preserves_descriptor_and_reseals_a_fresh_owner() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            PermanentFailure.dispatch().await?;
            fixture
                .app
                .command("queue:work --stop-when-empty")
                .await
                .assert_successful();
            let failed: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM failed_jobs")
                .select_as()
                .await?;
            let old: serde_json::Value = serde_json::from_str(&failed[0].payload)?;
            let retry = fixture.app.command("queue:retry all").await;
            let queued: Vec<StoredPayload> = laravel::db::default_connection()?
                .query("SELECT payload FROM jobs")
                .select_as()
                .await?;
            let new: serde_json::Value = serde_json::from_str(&queued[0].payload)?;
            assert_eq!(new["model_data_version"], old["model_data_version"]);
            assert_eq!(new["model_data_version"], 1);
            assert_eq!(new["required_capabilities"], old["required_capabilities"]);
            assert_ne!(new["unique"]["owner"], old["unique"]["owner"]);
            let authenticated: serde_json::Value = laravel::crypt::decrypt(
                new["unique"]["seal"]
                    .as_str()
                    .ok_or_else(|| std::io::Error::other("missing new seal"))?,
            )?;
            assert_eq!(authenticated[0][7], 1);
            assert_eq!(authenticated[0][6], new["unique"]["owner"]);
            Ok::<_, laravel::Error>((retry, laravel::db::table("failed_jobs").count().await?))
        })
        .await;
    let (retry, failed) = checked(result, fixture.cleanup().await)?;
    retry.assert_successful();
    assert_eq!(failed, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn proto_nested_members_callbacks_and_continuations_validate_before_root_effects() -> laravel::Result<()> {
    for case in 0..7 {
        proto_reject_wire(false, |raw| proto_edit(&raw, |v| {
            let bad = serde_json::json!({"version":2,"model_data_version":2,"required_capabilities":["model-data-v2"],"callback":"not-run","data":{}});
            let job = serde_json::json!({"version":2,"model_data_version":2,"required_capabilities":["model-data-v2"],"id":v["id"],"job":"uniqueness.ordinary","data":{}});
            match case {
                0 => v["chain"] = serde_json::json!({"catch":[bad]}),
                1 => v["chain"] = serde_json::json!({"jobs":[job]}),
                _ => {
                    let mut options = serde_json::json!({});
                    match case { 2 => options["then"] = serde_json::json!([bad]), 3 => options["catch"] = serde_json::json!([bad]), 4 => options["finally"] = serde_json::json!([bad]), 5 => options["continuation"] = serde_json::json!({"chain":{"jobs":[job]}}), _ => {} }
                    let jobs = if case == 6 { serde_json::json!([{"jobs":[job]}]) } else { serde_json::json!([]) };
                    v["chain"] = serde_json::json!({"jobs":[{"batch":{"id":v["id"],"jobs":jobs,"options":options}}]});
                }
            }
        })).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn proto_guarded_link_never_masks_a_malformed_job_as_batch() -> laravel::Result<()> {
    for case in 0..3 {
        proto_reject_wire(false, |raw| {
            proto_edit(&raw, |v| {
                let mut link = serde_json::json!({"batch":{"id":v["id"],"jobs":[],"options":{}}});
                match case {
                    0 => {
                        link["job"] = "uniqueness.ordinary".into();
                        link["id"] = v["id"].clone();
                        link["data"] = serde_json::json!({});
                        link["required_capabilities"] = serde_json::Value::Null;
                    }
                    1 => link["job"] = serde_json::Value::Null,
                    _ => link["unique"] = serde_json::Value::Null,
                }
                v["chain"] = serde_json::json!({"jobs":[link]});
            })
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn proto_manual_queueable_uses_model_one_in_handler_and_checked_failure_hook() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            PROTOCOL_RESTORES.store(0, Ordering::SeqCst);
            PROTOCOL_FAILURE_HOOKS.store(0, Ordering::SeqCst);
            laravel::queue::dispatch(ProtocolManual { fail: false }).await?;
            laravel::queue::dispatch(ProtocolManual { fail: true }).await?;
            let worker = fixture.app.command("queue:work --stop-when-empty").await;
            let restores = PROTOCOL_RESTORES.load(Ordering::SeqCst);
            let hooks = PROTOCOL_FAILURE_HOOKS.load(Ordering::SeqCst);
            Ok::<_, laravel::Error>((worker, restores, hooks))
        })
        .await;
    let (worker, restores, hooks) = checked(result, fixture.cleanup().await)?;
    worker.assert_successful();
    assert_eq!((restores, hooks), (3, 1));
    Ok(())
}

fn checked<T>(result: laravel::Result<T>, cleanup: laravel::Result<()>) -> laravel::Result<T> {
    match (result, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(primary), Ok(())) => Err(primary),
        (Ok(_), Err(cleanup)) => Err(cleanup),
        (Err(primary), Err(cleanup)) => Err(FixtureFailures { primary, cleanup }.into()),
    }
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to disposable Redis"]
async fn unique_last_chain_rejects_before_the_first_push() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .app
        .scope(async || {
            let dispatched = laravel::queue::chain((Ordinary, RebuildProduct { tenant: 7, product: 42 })).await;
            let count = laravel::db::table("jobs").count().await?;
            Ok::<_, laravel::Error>((dispatched, count))
        })
        .await;
    let (dispatched, count) = checked(result, fixture.cleanup().await)?;
    assert!(
        dispatched.is_err(),
        "unique-last composition must reject before pushing first member"
    );
    assert_eq!(count, 0);
    Ok(())
}
