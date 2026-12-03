//! Real Redis write refusals and native SQLite worker disposition. No fake Redis server.

#![deny(unused_must_use, clippy::let_underscore_must_use, clippy::unused_result_ok)]

use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::FutureExt;
use laravel::config::cache::{RedisStore, StoreConfig};
use laravel::config::database::ConnectionConfig as DatabaseConfig;
use laravel::config::redis::ConnectionConfig as RedisConfig;
use laravel::queue::{Attempt, ThrottleDiagnostic, ThrottleOperation};
use laravel::redis::{Connection, RedisManager};
use laravel::testing::MakesConsoleRequests;
use sha2::{Digest, Sha256};

use super::*;

#[derive(Default, Clone)]
struct Reports(Arc<Mutex<Vec<ThrottleOperation>>>, Arc<std::sync::atomic::AtomicBool>);

#[derive(Queueable)]
struct Payment {
    key: String,
    fail: bool,
    chain: bool,
}

#[job(tries = 3, backoff = 7.seconds())]
impl Payment {
    fn middleware(&self) -> impl IntoMiddleware {
        ThrottlesExceptions::new("redis", self.key.clone(), |error: &laravel::Error| {
            error.is::<ProviderUnavailable>()
        })
    }

    async fn handle(self, provider: Inject<PaymentProvider>, attempt: &Attempt) -> laravel::Result<()> {
        if self.fail {
            return provider.capture(42);
        }
        provider.refund(42);
        if self.chain {
            attempt.append_to_chain(Followup);
        }
        Ok(())
    }
}

#[derive(Queueable)]
struct Followup;

#[job]
impl Followup {
    async fn handle(self, provider: Inject<PaymentProvider>) {
        provider.refund(7);
    }
}

fn live_app(url: String, prefix: String, sqlite: String, reports: Reports) -> Application {
    let observed = reports.clone();
    Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| {
            config.cache.prefix = prefix;
            config.cache.default = "memory".into();
            config
                .cache
                .add_store("redis", StoreConfig::Redis(RedisStore::new().connection("history")));
            config.redis.add_connection(
                "history",
                RedisConfig::new(url)
                    .connect_timeout(1.seconds())
                    .response_timeout(1.seconds()),
            );
            config.database.default = "primary".into();
            config
                .database
                .connections
                .insert("primary".into(), DatabaseConfig::new(sqlite));
            config.queue.default = "database".into();
            config.queue.failed = laravel::config::queue::FailedJobs::Discard;
        })
        .with_services(move |services| {
            services.instance(PaymentProvider::default());
            services.instance(reports);
        })
        .with_errors(move |errors, _| {
            errors.report_all(move |error| {
                if let Some(diagnostic) = error.downcast_ref::<ThrottleDiagnostic>() {
                    observed.0.lock().unwrap().push(diagnostic.operation());
                    assert!(
                        !observed.1.load(std::sync::atomic::Ordering::Relaxed),
                        "synthetic diagnostic reporter failure"
                    );
                }
            });
        })
        .create()
}

struct Fixture {
    app: Application,
    admin: Connection,
    directory: Option<tempfile::TempDir>,
    sqlite: String,
    prefix: String,
    key: String,
    physical: String,
    user: Option<String>,
    preserve_directory: bool,
}

impl Fixture {
    async fn new() -> laravel::Result<Self> {
        assert_eq!(
            std::env::var("LARAVEL_THROTTLE_TEST_REDIS_OWNED").as_deref(),
            Ok("true"),
            "explicit disposable Redis ownership opt-in required"
        );
        let url = std::env::var("LARAVEL_TEST_REDIS_URL").expect("owned LARAVEL_TEST_REDIS_URL required");
        let nonce = laravel::str::uuid().simple().to_string();
        let root = std::env::var("LARAVEL_THROTTLE_TEST_PREFIX").unwrap_or_else(|_| "queue-exception-tests:".into());
        let prefix = format!("{root}{nonce}:");
        let directory = tempfile::Builder::new()
            .prefix("laravel-exception-throttle-")
            .tempdir()?;
        let sqlite = format!("sqlite://{}?mode=rwc", directory.path().join("queue.sqlite").display());
        let key = "payments:account:42".to_owned();
        // This is cleanup bookkeeping, not the failure-window oracle: register the exact key
        // before a case writes it. No scan, flush or deletion of pre-existing namespace members.
        let physical = format!(
            "{prefix}queue:exceptions:v1:{}",
            hex::encode(Sha256::digest(key.as_bytes()))
        );
        let app = live_app(url, prefix.clone(), sqlite.clone(), Reports::default());
        let admin = app.resolve::<RedisManager>().await.connection("history")?;
        assert!(!admin.command::<bool>("EXISTS").arg(&physical).await?);
        app.scope(async || {
            let connection = laravel::db::default_connection()?;
            connection
                .query(crate::queue::database::create_table(connection.driver()))
                .statement()
                .await
        })
        .await?;
        writeln!(
            std::io::stdout().lock(),
            "throttle-owned-key={physical}; sqlite={}",
            directory.path().display()
        )?;
        Ok(Self {
            app,
            admin,
            directory: Some(directory),
            sqlite,
            prefix,
            key,
            physical,
            user: None,
            preserve_directory: false,
        })
    }

    fn payment(&self, fail: bool, chain: bool) -> Payment {
        Payment {
            key: self.key.clone(),
            fail,
            chain,
        }
    }

    async fn read_only_app(&mut self) -> laravel::Result<Application> {
        let user = format!("throttle_{}", laravel::str::uuid().simple());
        let absent = self
            .admin
            .command::<Option<laravel::redis::client::Value>>("ACL")
            .arg("GETUSER")
            .arg(&user)
            .await?;
        assert!(absent.is_none(), "never adopt an existing ACL user");
        self.user = Some(user.clone());
        let password = laravel::str::uuid().simple().to_string();
        self.admin
            .command::<String>("ACL")
            .arg("SETUSER")
            .arg(&user)
            .arg(&[
                "on",
                "resetkeys",
                "-@all",
                "+get",
                "+eval",
                "+evalsha",
                "+script|load",
                "+ping",
                "+select",
                "+hello",
                "+client",
            ])
            .arg(format!("~{}*", self.prefix))
            .arg(format!(">{password}"))
            .await?;
        let mut url = url::Url::parse(&std::env::var("LARAVEL_TEST_REDIS_URL").unwrap())?;
        url.set_username(&user).map_err(|_| laravel::abort(500))?;
        url.set_password(Some(&password)).map_err(|_| laravel::abort(500))?;
        writeln!(std::io::stdout().lock(), "throttle-owned-acl-user={user}")?;
        Ok(live_app(
            url.into(),
            self.prefix.clone(),
            self.sqlite.clone(),
            Reports::default(),
        ))
    }

    async fn finish(mut self, result: std::thread::Result<laravel::Result<()>>) -> laravel::Result<()> {
        let mut cleanup = super::cleanup::fixture(&mut self, Duration::from_secs(5)).await;
        if cleanup.retain_directory
            && let Some(directory) = self.directory.take()
        {
            let path = directory.keep();
            cleanup.errors.push(laravel::abort_with(500, format!("retained directory={}; reason=directory cleanup unconfirmed; custodian=main; next=capture evidence and remove exact owned directory", path.display())));
        }
        super::cleanup::complete(result, cleanup.errors)
    }
}

impl super::cleanup::FixtureOps for Fixture {
    fn identity(&self, step: super::cleanup::FixtureStep) -> String {
        use super::cleanup::FixtureStep;
        match step {
            FixtureStep::DeleteUser | FixtureStep::VerifyUser => format!("{step:?} user={:?}", self.user),
            FixtureStep::DeleteKey | FixtureStep::VerifyKey => format!("{step:?} key={}", self.physical),
            FixtureStep::Directory => format!(
                "Directory path={:?}",
                self.directory.as_ref().map(|directory| directory.path())
            ),
        }
    }
    async fn apply(&mut self, step: super::cleanup::FixtureStep) -> laravel::Result<()> {
        use super::cleanup::FixtureStep;
        match step {
            FixtureStep::DeleteUser => {
                if let Some(user) = &self.user {
                    match self.admin.command::<u64>("ACL").arg("DELUSER").arg(user).await {
                        Ok(1) => {}
                        Ok(count) => {
                            return Err(laravel::abort_with(
                                500,
                                format!("ACL cleanup deleted {count} users instead of one"),
                            ));
                        }
                        Err(error) => return Err(error.context(format!("ACL cleanup user={user}"))),
                    }
                }
            }
            FixtureStep::VerifyUser => {
                if let Some(user) = &self.user {
                    match self
                        .admin
                        .command::<Option<laravel::redis::client::Value>>("ACL")
                        .arg("GETUSER")
                        .arg(user)
                        .await
                    {
                        Ok(None) => writeln!(std::io::stdout().lock(), "throttle-cleaned-acl-user={user}")?,
                        Ok(Some(_)) => {
                            return Err(laravel::abort_with(
                                500,
                                format!(
                                    "owned ACL user remains: {user}; custodian=main; next=delete exact user and verify"
                                ),
                            ));
                        }
                        Err(error) => {
                            return Err(error.context(format!(
                                "ACL verification user={user}; custodian=main; next=verify exact user"
                            )));
                        }
                    }
                }
            }
            FixtureStep::DeleteKey => {
                self.admin
                    .command::<u64>("DEL")
                    .arg(&self.physical)
                    .await
                    .map_err(|error| error.context(format!("key cleanup id={}", self.physical)))?;
            }
            FixtureStep::VerifyKey => match self.admin.command::<bool>("EXISTS").arg(&self.physical).await {
                Ok(false) => writeln!(std::io::stdout().lock(), "throttle-cleaned-key={}", self.physical)?,
                Ok(true) => {
                    return Err(laravel::abort_with(
                        500,
                        format!(
                            "owned key remains: {}; custodian=main; next=delete exact key and verify",
                            self.physical
                        ),
                    ));
                }
                Err(error) => {
                    return Err(error.context(format!(
                        "key verification id={}; custodian=main; next=verify exact key",
                        self.physical
                    )));
                }
            },
            FixtureStep::Directory => {
                if let Some(directory) = self.directory.take() {
                    let path = directory.keep();
                    if self.preserve_directory {
                        return Err(laravel::abort_with(
                            500,
                            format!(
                                "retained evidence directory={}; reason=uncaptured log or unconfirmed child; custodian=main; next=capture logs and confirm exact child exit before exact-path removal",
                                path.display()
                            ),
                        ));
                    }
                    std::fs::remove_dir_all(&path).map_err(|error| {
                        laravel::Error::from(error).context(format!(
                            "directory={}; custodian=main; next=remove exact owned directory",
                            path.display()
                        ))
                    })?;
                    writeln!(
                        std::io::stdout().lock(),
                        "throttle-cleaned-directory={}",
                        path.display()
                    )?;
                }
            }
        }
        Ok(())
    }
}

async fn work(app: &Application, max: u32) {
    tokio::time::timeout(
        Duration::from_secs(15),
        app.command(&format!("queue:work --stop-when-empty --max-jobs={max}")),
    )
    .await
    .expect("worker must finish within its bounded proof")
    .assert_successful();
}

#[tokio::test]
#[ignore = "requires an explicitly owned Redis7 endpoint and permits a temporary restricted ACL user"]
async fn reset_write_refusal_preserves_success_chain_and_native_deletion() -> laravel::Result<()> {
    let mut fixture = Fixture::new().await?;
    // The future owns only this fixture's work; after unwind it is never reused for business
    // operations. Catching a test assertion here exists solely to run exact external cleanup.
    let result = std::panic::AssertUnwindSafe(async {
        fixture
            .app
            .job(fixture.payment(true, false))
            .await
            .assert_failed_with::<ProviderUnavailable>();
        let readonly = fixture.read_only_app().await?;
        readonly
            .scope(async || fixture.payment(false, true).dispatch().await)
            .await?;
        work(&readonly, 2).await;
        assert_eq!(
            readonly.resolve::<PaymentProvider>().await.calls.all(),
            ["refund 42", "refund 7"]
        );
        let remaining = readonly
            .scope(async || {
                laravel::db::default_connection()?
                    .query("SELECT COUNT(*) FROM jobs")
                    .scalar::<i64>()
                    .await
            })
            .await?;
        assert_eq!(
            remaining,
            Some(0),
            "business and continuation must both settle without replay"
        );
        assert_eq!(
            *readonly.resolve::<Reports>().await.0.lock().unwrap(),
            [ThrottleOperation::Reset]
        );
        Ok(())
    })
    .catch_unwind()
    .await;
    fixture.finish(result).await
}

#[tokio::test]
#[ignore = "requires an explicitly owned Redis7 endpoint and permits a temporary restricted ACL user"]
async fn gate_read_refusal_releases_the_native_row_for_thirty_seconds_with_zero_provider_calls() -> laravel::Result<()>
{
    let mut fixture = Fixture::new().await?;
    let result = std::panic::AssertUnwindSafe(async {
        let readonly = fixture.read_only_app().await?;
        fixture
            .admin
            .command::<String>("ACL")
            .arg("SETUSER")
            .arg(fixture.user.as_ref().unwrap())
            .arg("-get")
            .await?;
        readonly.travel_to("2026-12-02T00:00:00Z".parse::<Timestamp>()?);
        readonly
            .scope(async || fixture.payment(false, true).dispatch().await)
            .await?;
        work(&readonly, 1).await;
        let rows = native_rows(&readonly).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].attempts, 1);
        assert_eq!(rows[0].available_at, "2026-12-02T00:00:30Z".parse::<Timestamp>()?);
        assert_eq!(rows[0].reserved_at, None);
        assert!(readonly.resolve::<PaymentProvider>().await.calls.all().is_empty());
        assert_eq!(
            *readonly.resolve::<Reports>().await.0.lock().unwrap(),
            [ThrottleOperation::Gate]
        );
        Ok(())
    })
    .catch_unwind()
    .await;
    fixture.finish(result).await
}

#[derive(Debug, laravel::db::FromRow)]
struct NativeRow {
    attempts: i64,
    available_at: Timestamp,
    reserved_at: Option<Timestamp>,
}

#[tokio::test]
#[ignore = "requires explicitly owned Redis7; starts two bounded child test processes"]
async fn independent_processes_share_eight_included_failures_without_lost_updates() -> laravel::Result<()> {
    if let Ok(config) = std::env::var("LARAVEL_THROTTLE_CHILD") {
        let (prefix, sqlite, output): (String, String, String) = serde_json::from_str(&config)?;
        let app = live_app(
            std::env::var("LARAVEL_TEST_REDIS_URL").unwrap(),
            prefix,
            sqlite,
            Reports::default(),
        );
        for _ in 0..4 {
            let result = app
                .job(Payment {
                    key: "payments:account:42".into(),
                    fail: true,
                    chain: false,
                })
                .await;
            result.assert_failed_with::<ProviderUnavailable>();
            assert!(
                result.throttle_diagnostics().is_empty(),
                "every shared update must succeed"
            );
        }
        std::fs::write(output, std::process::id().to_string())?;
        return Ok(());
    }
    let mut fixture = Fixture::new().await?;
    let result = std::panic::AssertUnwindSafe(async {
        let directory = fixture.directory.as_ref().unwrap().path().to_owned();
        let mut children = Vec::new();
        let mut logs = Vec::new();
        let execute = std::panic::AssertUnwindSafe(async {
            for index in 0..2 {
                let output = directory.join(format!("child-{index}.pid"));
                let log_path = directory.join(format!("child-{index}.log"));
                let log = std::fs::File::create(&log_path)?;
                logs.push(log_path);
                let config = serde_json::to_string(&(fixture.prefix.clone(), fixture.sqlite.clone(), output))?;
                let mut command = tokio::process::Command::new(std::env::current_exe()?);
                command.arg("--exact").arg("queue_exception_throttle::live::independent_processes_share_eight_included_failures_without_lost_updates")
                    .arg("--include-ignored").arg("--nocapture")
                    .env_clear().env("PATH", "/usr/bin:/bin").env("LANG", "C.UTF-8")
                    .env("LARAVEL_TEST_REDIS_URL", std::env::var("LARAVEL_TEST_REDIS_URL").unwrap())
                    .env("LARAVEL_THROTTLE_TEST_REDIS_OWNED", "true")
                    .env("LARAVEL_THROTTLE_CHILD", config)
                    .stdout(log.try_clone()?).stderr(log).kill_on_drop(true);
                #[cfg(unix)]
                command.process_group(0);
                let child = command.spawn()?;
                let id = child.id().expect("newly spawned child has its PID");
                children.push(ProofChild { id, child, signals: SignalSupervisor::default() });
                writeln!(std::io::stdout().lock(), "throttle-child-started=Some({id})")?;
            }
            for child in &mut children {
                let status = tokio::time::timeout(Duration::from_secs(15), child.child.wait()).await
                    .map_err(|_| laravel::abort_with(500, "child proof timed out"))??;
                if !status.success() { return Err(laravel::abort_with(500, "child shared-counter proof failed")); }
            }
            Ok::<_, laravel::Error>(())
        }).catch_unwind().await;
        let mut cleanup = super::cleanup::children(&mut children, Duration::from_secs(3)).await;
        let captured = super::cleanup::logs(&mut ProofLogs, &logs);
        fixture.preserve_directory = cleanup.retain_directory || captured.retain_directory;
        cleanup.errors.extend(captured.errors);
        super::cleanup::complete(execute, cleanup.errors)?;
        let first = std::fs::read_to_string(directory.join("child-0.pid"))?;
        let second = std::fs::read_to_string(directory.join("child-1.pid"))?;
        assert_ne!(first, second);
        assert_ne!(first, std::process::id().to_string());
        assert_ne!(second, std::process::id().to_string());
        fixture.app.scope(async || {
            let window = laravel_cache::rate_limit::failures::FailureWindow::new("redis", &fixture.key, 10, Duration::from_secs(600))?;
            assert_eq!(window.observe().await?.failure_count(), 8);
            Ok(())
        }).await
    }).catch_unwind().await;
    fixture.finish(result).await
}

#[tokio::test]
#[ignore = "requires an explicitly owned Redis7 endpoint"]
async fn an_uncaptured_real_log_survives_fixture_cleanup_until_checked_binary_capture() -> laravel::Result<()> {
    let mut fixture = Fixture::new().await?;
    let directory = fixture.directory.as_ref().unwrap().path().to_owned();
    let path = directory.join("child-invalid.log");
    std::fs::write(&path, [0xff])?;
    let captured = super::cleanup::logs(&mut ProofLogs, std::slice::from_ref(&path));
    fixture.preserve_directory = captured.retain_directory;
    let failed_operation =
        super::cleanup::complete(Ok(Err(laravel::Error::new(503, ProviderUnavailable))), captured.errors);
    let finished = fixture.finish(Ok(failed_operation)).await;
    let assertions = std::panic::AssertUnwindSafe(async {
        let error = finished.expect_err("uncaptured evidence must fail completion");
        let rendered = format!("{error:#}");
        assert!(rendered.contains("the payment provider is unavailable"), "{rendered}");
        assert!(rendered.contains("child-invalid.log"), "{rendered}");
        assert!(rendered.contains("custodian=main"), "{rendered}");
        assert!(path.exists(), "fixture removal must not erase unread evidence");
        Ok(())
    })
    .catch_unwind()
    .await;
    // The fixture deliberately retained this exact directory. Capture its known synthetic byte
    // via a checked sink before retiring it, even when an assertion above failed.
    let retirement = (|| -> laravel::Result<()> {
        use std::io::Write;
        let bytes = std::fs::read(&path)?;
        writeln!(
            std::io::stdout().lock(),
            "throttle-retained-log path={}: bytes={}",
            path.display(),
            hex::encode(bytes)
        )?;
        std::fs::remove_dir_all(&directory)?;
        assert!(!directory.exists());
        Ok(())
    })();
    let errors = match retirement {
        Ok(()) => Vec::new(),
        Err(error) => vec![error.context(format!(
            "retained directory={}; custodian=main; next=capture binary log and remove exact owned directory",
            directory.display()
        ))],
    };
    super::cleanup::complete(assertions, errors)
}

#[cfg(unix)]
#[tokio::test]
async fn an_unfinished_owned_process_group_is_killed_and_reaped_within_cleanup_budget() -> laravel::Result<()> {
    let mut command = tokio::process::Command::new("/usr/bin/sleep");
    command
        .arg("30")
        .env_clear()
        .process_group(0)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    let child = command.spawn()?;
    let id = child.id().expect("newly spawned owned sleeper has its PID");
    let mut owned = [ProofChild {
        id,
        child,
        signals: SignalSupervisor::default(),
    }];
    let recorded = writeln!(
        std::io::stdout().lock(),
        "throttle-child-started=Some({id}); purpose=real-cleanup-proof"
    );
    let cleanup = super::cleanup::children(&mut owned, Duration::from_secs(3)).await;
    let result = std::panic::AssertUnwindSafe(async {
        recorded?;
        assert!(!cleanup.retain_directory);
        assert!(cleanup.unreaped.is_empty());
        assert!(
            owned[0].child.try_wait()?.is_some(),
            "root must be reaped, not merely signalled"
        );
        Ok(())
    })
    .catch_unwind()
    .await;
    super::cleanup::complete(result, cleanup.errors)
}

struct ProofChild {
    id: u32,
    child: tokio::process::Child,
    signals: SignalSupervisor,
}

impl super::cleanup::ChildOps for ProofChild {
    fn id(&self) -> u32 {
        self.id
    }
    fn state(&mut self) -> laravel::Result<bool> {
        Ok(self.child.try_wait()?.is_some())
    }
    fn start_kill(&mut self) -> laravel::Result<()> {
        self.child.start_kill()?;
        Ok(())
    }
    async fn signal_group(&mut self, deadline: tokio::time::Instant) -> laravel::Result<()> {
        // Each Unix child was spawned with process_group(0); never signal an inherited group.
        #[cfg(unix)]
        {
            let mut command = tokio::process::Command::new("/usr/bin/kill");
            command.args(["-KILL", "--", &format!("-{}", self.id)]);
            self.signals.run(command, std::future::ready(()), deadline).await
        }
        #[cfg(not(unix))]
        {
            let _ = deadline;
            self.start_kill()
        }
    }
    fn signal_helper(&self) -> Option<super::cleanup::HelperIdentity> {
        self.signals.identity()
    }
    async fn finish_signal(&mut self, deadline: tokio::time::Instant) -> laravel::Result<()> {
        self.signals.finish(deadline).await
    }
    async fn reap(&mut self) -> laravel::Result<()> {
        let status = self.child.wait().await?;
        writeln!(
            std::io::stdout().lock(),
            "throttle-child-reaped={}; status={status}",
            self.id
        )?;
        Ok(())
    }
}

#[derive(Default)]
struct SignalSupervisor {
    helper: Option<SignalChild>,
}

impl SignalSupervisor {
    fn identity(&self) -> Option<super::cleanup::HelperIdentity> {
        self.helper.as_ref().map(|helper| super::cleanup::HelperIdentity {
            pid: helper.id,
            start_ticks: helper.start_ticks,
        })
    }

    async fn finish(&mut self, deadline: tokio::time::Instant) -> laravel::Result<()> {
        let Some(helper) = self.helper.as_mut() else {
            return Ok(());
        };
        // Borrow the retained owner through the await. Cancelling THIS barrier still cannot
        // drop the helper; the next owner observation reports its exact identity and custody.
        let mut cleanup = super::cleanup::children_until(std::slice::from_mut(helper), deadline).await;
        let identity = self.identity().expect("helper stays owned through finalization");
        let confirmed = match self.helper.as_mut().expect("retained helper").child.try_wait() {
            Ok(Some(_)) => true,
            Ok(None) => false,
            Err(error) => {
                cleanup.errors.push(error.into());
                false
            }
        };
        if confirmed {
            self.helper = None;
            if let Err(error) = writeln!(
                std::io::stdout().lock(),
                "throttle-helper-reaped pid={} start_ticks={:?}",
                identity.pid,
                identity.start_ticks
            ) {
                cleanup.errors.push(error.into());
            }
        } else {
            cleanup.errors.push(std::io::Error::other(format!("signal helper still owned helper_pid={} helper_start_ticks={:?}; custodian=main; next=confirm exact helper reap in enclosing scope finally before evidence removal", identity.pid, identity.start_ticks)).into());
        }
        super::cleanup::complete(Ok(Ok(())), cleanup.errors)
    }

    async fn run(
        &mut self,
        mut command: tokio::process::Command,
        before_wait: impl std::future::Future<Output = ()>,
        deadline: tokio::time::Instant,
    ) -> laravel::Result<()> {
        if let Some(identity) = self.identity() {
            return Err(std::io::Error::other(format!(
                "cannot replace unconfirmed signal helper helper_pid={} helper_start_ticks={:?}",
                identity.pid, identity.start_ticks
            ))
            .into());
        }
        let signal = command
            .env_clear()
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let id = signal.id().expect("newly spawned signal helper has its PID");
        // Install ownership BEFORE identity acquisition, receipt I/O, or any cancellable await.
        self.helper = Some(SignalChild {
            id,
            start_ticks: None,
            child: signal,
        });
        let start_ticks = helper_start_ticks(id).map_err(|error| {
            error.context(format!(
                "pinning signal-helper start identity helper_pid={id}; handle retained"
            ))
        })?;
        self.helper.as_mut().expect("installed helper").start_ticks = Some(start_ticks);
        writeln!(
            std::io::stdout().lock(),
            "throttle-child-started=Some({id}); start_ticks=Some({start_ticks}); purpose=owned-group-SIGKILL"
        )?;
        // This external wait seam does not own the Child. Even a dropped future leaves it here.
        before_wait.await;
        match tokio::time::timeout_at(deadline, self.helper.as_mut().expect("installed helper").child.wait()).await {
            Ok(Ok(status)) if status.success() => Ok(()),
            Ok(Ok(status)) => Err(laravel::abort_with(
                500,
                format!("signal helper pid={id} exited {status}"),
            )),
            Ok(Err(error)) => Err(error.into()),
            Err(_) => Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("signal helper timed out pid={id}"),
            )
            .into()),
        }
    }
}

fn helper_start_ticks(pid: u32) -> laravel::Result<u64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let fields = stat
        .rsplit_once(") ")
        .ok_or_else(|| std::io::Error::other("invalid helper stat identity"))?
        .1;
    let ticks = fields
        .split_whitespace()
        .nth(19)
        .ok_or_else(|| std::io::Error::other("missing helper start identity"))?;
    Ok(ticks.parse()?)
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn cancelling_signal_wait_retains_the_actual_helper_until_checked_finalization() -> laravel::Result<()> {
    let mut supervisor = SignalSupervisor::default();
    let mut command = tokio::process::Command::new("/usr/bin/sleep");
    command.arg("30");
    let entered = std::sync::atomic::AtomicBool::new(false);
    let gate = async {
        entered.store(true, std::sync::atomic::Ordering::SeqCst);
        std::future::pending::<()>().await;
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    let timed = tokio::time::timeout_at(
        tokio::time::Instant::now() + Duration::from_millis(25),
        supervisor.run(command, gate, deadline),
    )
    .await;
    let retained = supervisor.identity();
    let observed = std::panic::AssertUnwindSafe(async {
        assert!(timed.is_err(), "wait boundary must be cancelled, not completed");
        assert!(
            entered.load(std::sync::atomic::Ordering::SeqCst),
            "the real helper must have spawned before cancellation"
        );
        assert!(
            retained.is_some(),
            "cancelling the await lost actual signal-helper custody"
        );
        let retained = retained.unwrap();
        assert!(
            retained.start_ticks.is_some(),
            "helper PID must be pinned to start identity"
        );
        assert_eq!(helper_start_ticks(retained.pid)?, retained.start_ticks.unwrap());
        Ok(())
    })
    .catch_unwind()
    .await;
    // This owner survives the cancelled wait, including failed assertions. Its barrier stays
    // within the original absolute deadline, rather than restarting a relative cleanup budget.
    let finalized = supervisor.finish(deadline).await;
    let verification = std::panic::AssertUnwindSafe(async {
        assert!(
            supervisor.identity().is_none(),
            "helper custody must clear only after confirmed reaping"
        );
        if let Some(identity) = retained {
            assert!(
                !std::path::Path::new(&format!("/proc/{}", identity.pid)).exists(),
                "retired helper must not remain alive or zombie"
            );
        }
        Ok(())
    })
    .catch_unwind()
    .await;
    let verification_errors = match verification {
        Ok(Ok(())) => Vec::new(),
        Ok(Err(error)) => vec![error],
        Err(panic) => vec![laravel_core::errors::panic::into_error(&*panic)],
    };
    let finalized = super::cleanup::complete(Ok(finalized), verification_errors);
    super::cleanup::complete(observed, finalized.err().into_iter().collect())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn signal_finalization_timeout_returns_helper_specific_custody_without_dropping_its_owner() -> laravel::Result<()>
{
    struct Boundary {
        signals: SignalSupervisor,
        root_stopped: bool,
    }
    impl super::cleanup::ChildOps for Boundary {
        fn id(&self) -> u32 {
            101
        }
        fn state(&mut self) -> laravel::Result<bool> {
            Ok(self.root_stopped)
        }
        fn start_kill(&mut self) -> laravel::Result<()> {
            self.root_stopped = true;
            Ok(())
        }
        async fn signal_group(&mut self, deadline: tokio::time::Instant) -> laravel::Result<()> {
            let mut command = tokio::process::Command::new("/usr/bin/sleep");
            command.arg("30");
            self.signals.run(command, std::future::pending(), deadline).await
        }
        fn signal_helper(&self) -> Option<super::cleanup::HelperIdentity> {
            self.signals.identity()
        }
        async fn finish_signal(&mut self, _: tokio::time::Instant) -> laravel::Result<()> {
            // Inject a stuck external completion AFTER requesting the real helper's kill.
            // The same supervisor field remains owned while the timed future is dropped.
            if let Some(helper) = self.signals.helper.as_mut() {
                helper.child.start_kill()?;
            }
            std::future::pending().await
        }
        async fn reap(&mut self) -> laravel::Result<()> {
            Ok(())
        }
    }
    let mut boundary = [Boundary {
        signals: SignalSupervisor::default(),
        root_stopped: false,
    }];
    // The enclosing owner reserves recovery before the scenario starts. The inner cleanup
    // must hand back at its own earlier absolute deadline, not borrow this reserve silently.
    let enclosing_deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    let inner_deadline = tokio::time::Instant::now() + Duration::from_millis(50);
    let cleanup = super::cleanup::children_until(&mut boundary, inner_deadline).await;
    let retained = boundary[0].signals.identity();
    let observed = std::panic::AssertUnwindSafe(async {
        let identity = retained.expect("cancelled completion must leave actual helper custody");
        assert!(identity.start_ticks.is_some());
        assert_ne!(
            identity.pid, 101,
            "helper identity must not be replaced by proof-child identity"
        );
        assert_eq!(cleanup.unreaped_helpers, [identity]);
        assert!(
            cleanup.unreaped.is_empty(),
            "proof root and helper are distinct obligations"
        );
        assert!(cleanup.retain_directory, "unconfirmed helper forbids evidence removal");
        let error = super::cleanup::complete(Ok(Ok(())), cleanup.errors).expect_err("timeouts cannot report success");
        let rendered = format!("{error:#}");
        for expected in [
            "signal-helper completion timed out",
            "signal helper termination/reap unconfirmed",
            "custodian=main",
            &format!("helper_pid={}", identity.pid),
            &format!("helper_start_ticks={:?}", identity.start_ticks),
        ] {
            assert!(rendered.contains(expected), "missing {expected}: {rendered}");
        }
        Ok(())
    })
    .catch_unwind()
    .await;
    let finalized = boundary[0].signals.finish(enclosing_deadline).await;
    let mut errors: Vec<laravel::Error> = finalized.err().into_iter().collect();
    if let Some(identity) = boundary[0].signals.identity() {
        errors.push(std::io::Error::other(format!("enclosing owner still retains helper={identity:?}; custodian=main; next=verify exact helper in workload scope finally")).into());
    } else if let Some(identity) = retained
        && std::path::Path::new(&format!("/proc/{}", identity.pid)).exists()
    {
        errors.push(std::io::Error::other(format!("retired helper still exists helper={identity:?}")).into());
    }
    super::cleanup::complete(observed, errors)
}

// The trusted kill utility has no descendants. It still gets the same checked, bounded
// state/kill/reap barrier as business-proof children, including when wait itself errors.
struct SignalChild {
    id: u32,
    start_ticks: Option<u64>,
    child: tokio::process::Child,
}
impl super::cleanup::ChildOps for SignalChild {
    fn id(&self) -> u32 {
        self.id
    }
    fn state(&mut self) -> laravel::Result<bool> {
        Ok(self.child.try_wait()?.is_some())
    }
    fn start_kill(&mut self) -> laravel::Result<()> {
        Ok(self.child.start_kill()?)
    }
    async fn signal_group(&mut self, _: tokio::time::Instant) -> laravel::Result<()> {
        Ok(())
    }
    async fn reap(&mut self) -> laravel::Result<()> {
        self.child.wait().await?;
        Ok(())
    }
}

struct ProofLogs;
impl super::cleanup::LogOps for ProofLogs {
    fn read(&mut self, path: &std::path::Path) -> laravel::Result<String> {
        Ok(std::fs::read_to_string(path)?)
    }
    fn capture(&mut self, path: &std::path::Path, log: &str) -> laravel::Result<()> {
        use std::io::Write;
        writeln!(
            std::io::stdout().lock(),
            "throttle-child-log path={}: {log}",
            path.display()
        )?;
        Ok(())
    }
}

#[derive(Queueable)]
struct Refund {
    key: String,
}

#[job(tries = 3)]
impl Refund {
    fn middleware(&self) -> impl IntoMiddleware {
        ThrottlesExceptions::new("redis", self.key.clone(), |error: &laravel::Error| {
            error.is::<ProviderUnavailable>()
        })
    }
    async fn handle(self, provider: Inject<PaymentProvider>) {
        provider.refund(42);
    }
}

#[tokio::test]
#[ignore = "requires an explicitly owned Redis7 endpoint"]
async fn another_job_and_application_release_the_native_row_until_the_first_failure_deadline() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = std::panic::AssertUnwindSafe(async {
        fixture.app.travel_to("2026-12-02T00:00:00Z".parse::<Timestamp>()?);
        for _ in 0..10 {
            fixture
                .app
                .job(fixture.payment(true, false))
                .await
                .assert_failed_with::<ProviderUnavailable>();
        }
        let other = live_app(
            std::env::var("LARAVEL_TEST_REDIS_URL").unwrap(),
            fixture.prefix.clone(),
            fixture.sqlite.clone(),
            Reports::default(),
        );
        other.travel_to("2026-12-02T00:09:50Z".parse::<Timestamp>()?);
        other
            .scope(async || {
                Refund {
                    key: fixture.key.clone(),
                }
                .dispatch()
                .await
            })
            .await?;
        work(&other, 1).await;
        let rows = native_rows(&other).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].attempts, 1);
        assert_eq!(rows[0].available_at, "2026-12-02T00:10:03Z".parse::<Timestamp>()?);
        assert!(other.resolve::<PaymentProvider>().await.calls.all().is_empty());
        other.travel_to("2026-12-02T00:10:03Z".parse::<Timestamp>()?);
        work(&other, 1).await;
        assert!(native_rows(&other).await?.is_empty());
        assert_eq!(other.resolve::<PaymentProvider>().await.calls.all(), ["refund 42"]);
        Ok(())
    })
    .catch_unwind()
    .await;
    fixture.finish(result).await
}

#[derive(Queueable)]
struct DefaultBudget;

#[job]
impl DefaultBudget {
    fn middleware(&self) -> impl IntoMiddleware {
        ThrottlesExceptions::new("not-configured", "budget", |_: &laravel::Error| true)
    }
    async fn handle(self, provider: Inject<PaymentProvider>) {
        provider.refund(42);
    }
}

#[tokio::test]
#[ignore = "requires an explicitly owned Redis7 endpoint"]
async fn outage_release_consumes_the_existing_default_one_attempt_budget() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = std::panic::AssertUnwindSafe(async {
        fixture.app.travel_to("2026-12-02T00:00:00Z".parse::<Timestamp>()?);
        fixture.app.scope(async || DefaultBudget.dispatch().await).await?;
        work(&fixture.app, 1).await;
        let rows = native_rows(&fixture.app).await?;
        assert_eq!(rows[0].attempts, 1);
        assert_eq!(rows[0].available_at, "2026-12-02T00:00:30Z".parse::<Timestamp>()?);
        fixture.app.travel_to("2026-12-02T00:00:30Z".parse::<Timestamp>()?);
        work(&fixture.app, 1).await;
        assert!(native_rows(&fixture.app).await?.is_empty());
        assert!(fixture.app.resolve::<PaymentProvider>().await.calls.all().is_empty());
        assert_eq!(
            *fixture.app.resolve::<Reports>().await.0.lock().unwrap(),
            [ThrottleOperation::Gate]
        );
        Ok(())
    })
    .catch_unwind()
    .await;
    fixture.finish(result).await
}

#[tokio::test]
#[ignore = "requires an explicitly owned Redis7 endpoint and permits a temporary restricted ACL user"]
async fn a_panicking_best_effort_reporter_cannot_replay_success_or_skip_the_chain() -> laravel::Result<()> {
    let mut fixture = Fixture::new().await?;
    let result = std::panic::AssertUnwindSafe(async {
        fixture
            .app
            .job(fixture.payment(true, false))
            .await
            .assert_failed_with::<ProviderUnavailable>();
        let readonly = fixture.read_only_app().await?;
        readonly
            .resolve::<Reports>()
            .await
            .1
            .store(true, std::sync::atomic::Ordering::Relaxed);
        readonly
            .scope(async || fixture.payment(false, true).dispatch().await)
            .await?;
        work(&readonly, 2).await;
        assert_eq!(
            readonly.resolve::<PaymentProvider>().await.calls.all(),
            ["refund 42", "refund 7"]
        );
        assert!(native_rows(&readonly).await?.is_empty());
        assert_eq!(
            *readonly.resolve::<Reports>().await.0.lock().unwrap(),
            [ThrottleOperation::Reset]
        );
        Ok(())
    })
    .catch_unwind()
    .await;
    fixture.finish(result).await
}

#[derive(Queueable)]
struct TimesOut {
    key: String,
}

#[job(timeout = 20.milliseconds())]
impl TimesOut {
    fn middleware(&self) -> impl IntoMiddleware {
        ThrottlesExceptions::new("redis", self.key.clone(), |_: &laravel::Error| true)
    }
    async fn handle(self, provider: Inject<PaymentProvider>) {
        provider.refund(42);
        std::future::pending::<()>().await;
    }
}

#[tokio::test]
#[ignore = "requires an explicitly owned Redis7 endpoint"]
async fn the_outer_worker_timeout_is_not_a_returned_provider_failure() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = std::panic::AssertUnwindSafe(async {
        fixture
            .app
            .scope(async || {
                TimesOut {
                    key: fixture.key.clone(),
                }
                .dispatch()
                .await
            })
            .await?;
        work(&fixture.app, 1).await;
        assert_eq!(
            fixture.app.resolve::<PaymentProvider>().await.calls.all(),
            ["refund 42"]
        );
        assert!(native_rows(&fixture.app).await?.is_empty());
        fixture
            .app
            .scope(async || {
                let window = laravel_cache::rate_limit::failures::FailureWindow::new(
                    "redis",
                    &fixture.key,
                    10,
                    Duration::from_secs(600),
                )?;
                assert_eq!(window.observe().await?.failure_count(), 0);
                Ok::<_, laravel::Error>(())
            })
            .await?;
        assert!(fixture.app.resolve::<Reports>().await.0.lock().unwrap().is_empty());
        Ok(())
    })
    .catch_unwind()
    .await;
    fixture.finish(result).await
}

#[tokio::test]
#[ignore = "requires an explicitly owned Redis7 endpoint"]
async fn a_corrupt_deadline_cannot_create_an_unbounded_deferral_or_admit_the_provider() -> laravel::Result<()> {
    let fixture = Fixture::new().await?;
    let result = std::panic::AssertUnwindSafe(async {
        fixture
            .app
            .job(fixture.payment(true, false))
            .await
            .assert_failed_with::<ProviderUnavailable>();
        let encoded = fixture.admin.command::<String>("GET").arg(&fixture.physical).await?;
        let mut state: serde_json::Value = serde_json::from_str(&encoded)?;
        state["deadline_ms"] = serde_json::json!(u64::MAX);
        fixture
            .admin
            .command::<String>("SET")
            .arg(&fixture.physical)
            .arg(serde_json::to_string(&state)?)
            .arg("PX")
            .arg(30000)
            .await?;
        let result = fixture.app.job(fixture.payment(false, false)).await;
        result.assert_released_after(30.seconds());
        assert_eq!(result.throttle_diagnostics()[0].operation(), ThrottleOperation::Gate);
        assert_eq!(
            fixture.app.resolve::<PaymentProvider>().await.calls.all(),
            ["capture 42"]
        );
        Ok(())
    })
    .catch_unwind()
    .await;
    fixture.finish(result).await
}

#[tokio::test]
#[ignore = "requires an explicitly owned Redis7 endpoint and permits a temporary restricted ACL user"]
async fn rendered_diagnostics_retain_provider_and_redis_causes_for_every_storage_operation() -> laravel::Result<()> {
    let mut fixture = Fixture::new().await?;
    let result = std::panic::AssertUnwindSafe(async {
        let readonly = fixture.read_only_app().await?;
        let count = readonly.job(fixture.payment(true, false)).await;
        count.assert_failed_with::<ProviderUnavailable>();
        fixture
            .app
            .job(fixture.payment(true, false))
            .await
            .assert_failed_with::<ProviderUnavailable>();
        let reset = readonly.job(fixture.payment(false, false)).await;
        reset.assert_succeeded();
        fixture
            .admin
            .command::<String>("ACL")
            .arg("SETUSER")
            .arg(fixture.user.as_ref().unwrap())
            .arg("-get")
            .await?;
        let gate = readonly.job(fixture.payment(false, false)).await;
        gate.assert_released_after(30.seconds());
        for (attempt, operation) in [
            (&count, ThrottleOperation::Count),
            (&reset, ThrottleOperation::Reset),
            (&gate, ThrottleOperation::Gate),
        ] {
            let diagnostic = &attempt.throttle_diagnostics()[0];
            assert_eq!(diagnostic.operation(), operation);
            assert!(diagnostic.secondary().is::<laravel::redis::client::RedisError>());
            let report = laravel::Error::from(diagnostic.clone());
            let rendered = format!("{report:#}");
            // Default reporting emits these public cause links as its causes field.
            let causes = report
                .chain()
                .skip(1)
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("; ");
            assert!(
                causes.contains("Redis connection `history` failed"),
                "missing default-report context: {causes}"
            );
            assert!(
                causes.to_lowercase().contains("permission"),
                "missing default-report cause: {causes}"
            );
            assert!(
                rendered.contains("Redis connection `history` failed"),
                "missing Redis context: {rendered}"
            );
            assert!(
                rendered.to_lowercase().contains("permission"),
                "missing Redis reason: {rendered}"
            );
            if operation != ThrottleOperation::Gate {
                assert!(
                    rendered.contains("ACL failure in script"),
                    "missing script refusal cause: {rendered}"
                );
            }
            if operation == ThrottleOperation::Count {
                assert!(
                    rendered.contains("the payment provider is unavailable"),
                    "missing provider cause: {rendered}"
                );
            }
            assert!(
                !rendered.contains(&fixture.key),
                "must not attach account identity to diagnostics"
            );
            assert!(
                !rendered.contains(&fixture.prefix),
                "must not attach cache namespace to diagnostics"
            );
        }
        Ok(())
    })
    .catch_unwind()
    .await;
    fixture.finish(result).await
}

async fn native_rows(app: &Application) -> laravel::Result<Vec<NativeRow>> {
    app.scope(async || {
        laravel::db::default_connection()?
            .query("SELECT attempts, available_at, reserved_at FROM jobs ORDER BY id")
            .select_as()
            .await
    })
    .await
}

#[tokio::test]
#[ignore = "requires an explicitly owned Redis7 endpoint and permits a temporary restricted ACL user"]
async fn count_write_refusal_keeps_the_provider_error_and_native_seven_second_backoff() -> laravel::Result<()> {
    let mut fixture = Fixture::new().await?;
    let result = std::panic::AssertUnwindSafe(async {
        let readonly = fixture.read_only_app().await?;
        readonly.travel_to("2026-12-02T00:00:00Z".parse::<Timestamp>()?);
        let attempted = readonly.job(fixture.payment(true, false)).await;
        attempted.assert_failed_with::<ProviderUnavailable>();
        let diagnostic = &attempted.throttle_diagnostics()[0];
        assert_eq!(diagnostic.operation(), ThrottleOperation::Count);
        assert!(diagnostic.primary().unwrap().is::<ProviderUnavailable>());
        assert!(diagnostic.secondary().is::<laravel::redis::client::RedisError>());
        readonly
            .scope(async || fixture.payment(true, false).dispatch().await)
            .await?;
        work(&readonly, 1).await;
        let rows = native_rows(&readonly).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].attempts, 1);
        assert_eq!(rows[0].available_at, "2026-12-02T00:00:07Z".parse::<Timestamp>()?);
        assert_eq!(rows[0].reserved_at, None);
        assert_eq!(
            readonly.resolve::<PaymentProvider>().await.calls.all(),
            ["capture 42"; 2]
        );
        assert_eq!(
            *readonly.resolve::<Reports>().await.0.lock().unwrap(),
            [ThrottleOperation::Count]
        );
        Ok(())
    })
    .catch_unwind()
    .await;
    fixture.finish(result).await
}
