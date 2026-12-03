//! Loaded-instance connection identity through retained queue storage and the real worker.

use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::FutureExt;
use laravel::Application;
use laravel::config::Env;
use laravel::config::database::ConnectionConfig;
use laravel::config::queue::{DatabaseFailedJobs, DatabaseQueue};
use laravel::container::Inject;
use laravel::db;
use laravel::model::{model, update};
use laravel::queue::{IntoMiddleware, Next, Queueable, job, middleware};
use laravel::testing::{MakesConsoleRequests, TestCommandResult};

use crate::queue::Records;
use crate::support::queue::{create_failed_table, create_table};

const CONNECTIONS: [&str; 3] = ["identity_a", "identity_b", "identity_queue"];

#[model(table = "queue_identity_users", connection = "identity_b")]
pub struct IdentityUser {
    pub id: i64,
    pub name: String,
}

#[derive(Queueable)]
struct ObserveIdentity {
    user: IdentityUser,
}

#[middleware]
async fn observe_identity(records: Inject<Records>, next: Next, name: String) -> laravel::Result<()> {
    records.push(format!("middleware {name}"));
    next.run().await
}

#[job(name = "models.connection-identity", tries = 1)]
impl ObserveIdentity {
    fn middleware(&self) -> impl IntoMiddleware {
        observe_identity(self.user.name.clone())
    }

    async fn handle(self, records: Inject<Records>) {
        records.push(format!("handler {} {}", self.user.id, self.user.name));
    }
}

#[derive(Default)]
struct IdentityQueries(Arc<Mutex<Vec<(String, String)>>>);

struct Observation {
    loaded: String,
    declared: String,
    default: String,
    retained: usize,
    remaining: Option<i64>,
    worker: TestCommandResult,
    records: Vec<String>,
    queries: Vec<(String, String)>,
}

fn application(directory: &Path) -> Application {
    application_with_policy(directory, "connection-v2", "identity_a")
}

fn application_with_policy(directory: &Path, format: &str, allowed: &str) -> Application {
    let base_path = directory.to_owned();
    let connections: Vec<_> = CONNECTIONS
        .into_iter()
        .zip(["a.sqlite", "b.sqlite", "queue.sqlite"])
        .map(|(name, file)| {
            let url = format!("sqlite://{}?mode=rwc", directory.join(file).display());
            (name, ConnectionConfig::new(url).max_connections(1))
        })
        .collect();

    Application::configure()
        .replace_env(Env::from_iter([
            ("APP_ENV", "testing"),
            ("CACHE_STORE", "memory"),
            ("SESSION_DRIVER", "memory"),
            ("QUEUE_MODEL_REFERENCE_FORMAT", format),
            ("QUEUE_MODEL_REFERENCE_CONNECTIONS", allowed),
        ]))
        .with_config(move |config, _| {
            config.app.base_path = base_path;
            config.database.default = "identity_b".into();
            config.database.connections.clear();
            for (name, connection) in connections {
                config.database.add_connection(name, connection);
            }
            config.queue.default = "database".into();
            config.queue.connections.clear();
            config
                .queue
                .add_connection("database", DatabaseQueue::new().connection("identity_queue"));
            config.queue.failed = DatabaseFailedJobs::new().connection("identity_queue").into();
        })
        .with_services(|services| {
            services.instance(Records::default());
            services.instance(IdentityQueries::default());
        })
        .with_events(|events, _| {
            events.listen(identity_created);
        })
        .create()
}

#[tokio::test]
async fn worker_restores_the_loaded_connection_before_middleware_with_a_colliding_declared_connection() {
    let directory = tempfile::Builder::new()
        .prefix("queue-model-identity-")
        .tempdir_in(env!("CARGO_MANIFEST_DIR"))
        .expect("the task-owned fixture directory should be created in this checkout");
    let app = application(directory.path());

    // A caught panic is resumed after cleanup. No application or observation state is reused
    // after unwinding; only the owned database pools are closed before deleting their files.
    let outcome = run_fixture_scenario(async {
        let (loaded, declared, default, retained) = app
            .scope(async || {
                let queue = db::connection("identity_queue")?;
                queue.query(create_table(queue.driver())).statement().await?;
                queue.query(create_failed_table(queue.driver())).statement().await?;
                for (name, row) in [("identity_a", "A-enqueued"), ("identity_b", "B-current")] {
                    let connection = db::connection(name)?;
                    connection
                        .query("CREATE TABLE queue_identity_users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
                        .statement()
                        .await?;
                    connection
                        .query("INSERT INTO queue_identity_users (id, name) VALUES (42, ?)")
                        .bind(row)
                        .statement()
                        .await?;
                }
                let user = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
                let loaded = user.name.clone();
                let declared = IdentityUser::find_or_fail(42).await?.name;
                let default = db::manager().default_connection_name();
                ObserveIdentity { user }.dispatch().await?;
                let retained: Vec<String> = queue.query("SELECT payload FROM jobs").select_as().await?;
                db::connection("identity_a")?
                    .query("UPDATE queue_identity_users SET name = 'A-current' WHERE id = 42")
                    .statement()
                    .await?;

                let queries = Arc::clone(&laravel::resolve::<IdentityQueries>().await?.0);
                db::listen(move |query| {
                    queries
                        .lock()
                        .unwrap()
                        .push((query.connection.clone(), query.sql.clone()));
                });
                Ok::<_, laravel::Error>((loaded, declared, default, retained.len()))
            })
            .await?;

        let worker = app.command("queue:work --stop-when-empty").await;
        let remaining = app
            .scope(async || {
                db::connection("identity_queue")?
                    .query("SELECT COUNT(*) FROM jobs")
                    .scalar::<i64>()
                    .await
            })
            .await?;
        let records = app.resolve::<Records>().await.all();
        let queries = app.resolve::<IdentityQueries>().await.0.lock().unwrap().clone();

        Ok::<_, laravel::Error>(Observation {
            loaded,
            declared,
            default,
            retained,
            remaining,
            worker,
            records,
            queries,
        })
    })
    .await;

    let cleanup = cleanup_identity_fixture(app, directory).await;
    let observed = finish_fixture(outcome, &cleanup);
    assert_eq!(
        observed.loaded, "A-enqueued",
        "the dispatched instance was actually read from A"
    );
    assert_eq!(
        observed.declared, "B-current",
        "the model declaration still selects colliding B"
    );
    assert_eq!(observed.default, "identity_b", "the application default also stays B");
    assert_eq!(
        observed.retained, 1,
        "dispatch must retain a real database queue payload"
    );
    observed.worker.assert_successful();
    assert_eq!(
        observed.remaining,
        Some(0),
        "the worker should consume the retained job"
    );
    assert_eq!(
        observed.records,
        ["middleware A-current", "handler 42 A-current"],
        "restoration must retain A, reload its current row, and finish before middleware"
    );
    let restored_on: Vec<_> = observed
        .queries
        .iter()
        .filter(|(_, sql)| sql.contains("queue_identity_users"))
        .map(|(connection, _)| connection.as_str())
        .collect();
    assert_eq!(
        restored_on,
        ["identity_a"],
        "queue reservation SQL is not a model restoration query"
    );
}

#[model(table = "queue_identity_others", connection = "identity_b")]
pub struct OtherIdentityUser {
    pub id: i64,
    pub name: String,
}

#[derive(Queueable)]
struct ObserveTwoTypes {
    first: IdentityUser,
    second: OtherIdentityUser,
}

#[job(name = "models.two-identities", tries = 1)]
impl ObserveTwoTypes {
    fn middleware(&self) -> impl IntoMiddleware {
        observe_identity(self.first.name.clone())
    }

    async fn handle(self, records: Inject<Records>) {
        records.push(format!("{} and {}", self.first.name, self.second.name));
    }
}

type FixtureOutcome<T> = Result<std::thread::Result<laravel::Result<T>>, tokio::time::error::Elapsed>;

async fn run_fixture_scenario<T>(scenario: impl Future<Output = laravel::Result<T>>) -> FixtureOutcome<T> {
    tokio::time::timeout(Duration::from_secs(30), AssertUnwindSafe(scenario).catch_unwind()).await
}

async fn cleanup_fixture<R>(
    resources: R,
    mut close: impl AsyncFnMut(&R, &'static str) -> Result<(), String>,
    remove: impl FnOnce(R) -> std::io::Result<()>,
) -> Vec<String> {
    let mut errors = Vec::new();
    for name in CONNECTIONS {
        match tokio::time::timeout(Duration::from_secs(5), close(&resources, name)).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => errors.push(format!("closing {name}: {error}")),
            Err(_) => errors.push(format!("closing {name} timed out")),
        }
    }
    if let Err(error) = remove(resources) {
        errors.push(format!("removing owned identity directory: {error}"));
    }
    errors
}

async fn cleanup_identity_fixture(app: Application, directory: tempfile::TempDir) -> Vec<String> {
    cleanup_fixture(
        (app, directory),
        async |resources: &(Application, tempfile::TempDir), name| {
            resources
                .0
                .scope(async || {
                    db::connection(name)?.close().await;
                    Ok::<_, laravel::Error>(())
                })
                .await
                .map_err(|error| error.to_string())
        },
        |(app, directory)| {
            drop(app);
            directory.close()
        },
    )
    .await
}

fn finish_fixture<T>(outcome: FixtureOutcome<T>, cleanup: &[String]) -> T {
    if !cleanup.is_empty() {
        eprintln!("identity fixture cleanup: {cleanup:?}");
    }
    let result = match outcome.expect("identity scenario deadline") {
        Ok(result) => result.expect("identity scenario should complete"),
        Err(panic) => std::panic::resume_unwind(panic),
    };
    assert!(cleanup.is_empty(), "{cleanup:?}");
    result
}

#[tokio::test(start_paused = true)]
async fn fixture_cleanup_attempts_all_stages_and_preserves_the_initiating_failure() {
    use std::cell::RefCell;
    use std::rc::Rc;

    #[derive(Clone, Copy, Debug)]
    enum Scenario {
        Success,
        Error,
        Panic,
        Timeout,
    }
    #[derive(Clone, Copy, Debug)]
    enum Fault {
        None,
        CloseTimeout(&'static str),
        CloseError,
        Removal,
        Combined,
    }
    struct DropEvent {
        events: Rc<RefCell<Vec<&'static str>>>,
        event: &'static str,
    }
    impl Drop for DropEvent {
        fn drop(&mut self) {
            self.events.borrow_mut().push(self.event);
        }
    }

    for scenario in [Scenario::Success, Scenario::Error, Scenario::Panic, Scenario::Timeout] {
        for fault in [
            Fault::None,
            Fault::CloseTimeout("identity_a"),
            Fault::CloseTimeout("identity_b"),
            Fault::CloseTimeout("identity_queue"),
            Fault::CloseError,
            Fault::Removal,
            Fault::Combined,
        ] {
            let events = Rc::new(RefCell::new(Vec::new()));
            let outcome = run_fixture_scenario(async {
                let _guard = DropEvent {
                    events: Rc::clone(&events),
                    event: "scenario future dropped",
                };
                match scenario {
                    Scenario::Success => Ok("fixture value"),
                    Scenario::Error => Err(std::io::Error::other("scenario failure").into()),
                    Scenario::Panic => std::panic::panic_any("scenario panic"),
                    Scenario::Timeout => std::future::pending::<laravel::Result<&str>>().await,
                }
            })
            .await;
            assert_eq!(
                *events.borrow(),
                ["scenario future dropped"],
                "the completed, panicked or timed-out scenario must release its future before cleanup"
            );
            let cleanup = cleanup_fixture(
                DropEvent {
                    events: Rc::clone(&events),
                    event: "application dropped",
                },
                async |_: &DropEvent, name| {
                    events.borrow_mut().push(name);
                    let _guard = DropEvent {
                        events: Rc::clone(&events),
                        event: "close future dropped",
                    };
                    match (fault, name) {
                        (Fault::CloseTimeout(target), name) if target == name => std::future::pending().await,
                        (Fault::Combined, "identity_a") => std::future::pending().await,
                        (Fault::CloseError, "identity_a") | (Fault::Combined, "identity_b") => {
                            Err("controlled close failure".into())
                        }
                        _ => Ok(()),
                    }
                },
                |application| {
                    drop(application);
                    events.borrow_mut().push("directory removal");
                    match fault {
                        Fault::Removal | Fault::Combined => Err(std::io::Error::new(
                            std::io::ErrorKind::PermissionDenied,
                            "controlled removal failure",
                        )),
                        _ => Ok(()),
                    }
                },
            )
            .await;
            assert_eq!(
                *events.borrow(),
                [
                    "scenario future dropped",
                    "identity_a",
                    "close future dropped",
                    "identity_b",
                    "close future dropped",
                    "identity_queue",
                    "close future dropped",
                    "application dropped",
                    "directory removal",
                ],
                "every later stage must be attempted: {scenario:?}, {fault:?}"
            );
            let expected: &[&str] = match fault {
                Fault::None => &[],
                Fault::CloseTimeout("identity_a") => &["closing identity_a timed out"],
                Fault::CloseTimeout("identity_b") => &["closing identity_b timed out"],
                Fault::CloseTimeout("identity_queue") => &["closing identity_queue timed out"],
                Fault::CloseTimeout(_) => unreachable!("only the three owned connections are injected"),
                Fault::CloseError => &["closing identity_a: controlled close failure"],
                Fault::Removal => &["removing owned identity directory: controlled removal failure"],
                Fault::Combined => &[
                    "closing identity_a timed out",
                    "closing identity_b: controlled close failure",
                    "removing owned identity directory: controlled removal failure",
                ],
            };
            assert_eq!(
                cleanup, expected,
                "secondary failures remain available: {scenario:?}, {fault:?}"
            );
            let result = std::panic::catch_unwind(AssertUnwindSafe(|| finish_fixture(outcome, &cleanup)));
            if matches!(scenario, Scenario::Success) && expected.is_empty() {
                assert_eq!(result.unwrap(), "fixture value");
                continue;
            }
            let panic = result.expect_err("operation or required cleanup failure must not become success");
            let message = panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| panic.downcast_ref::<&str>().copied())
                .expect("the fixture's initiating failure should remain a textual panic");
            let primary = match scenario {
                Scenario::Success => expected[0],
                Scenario::Error => "scenario failure",
                Scenario::Panic => "scenario panic",
                Scenario::Timeout => "identity scenario deadline",
            };
            assert!(
                message.contains(primary),
                "primary failure changed: {message}; {scenario:?}, {fault:?}"
            );
        }
    }
}

async fn with_identity_fixture<T>(scenario: impl AsyncFnOnce(&Application) -> laravel::Result<T>) -> T {
    with_policy_fixture("connection-v2", "identity_a", scenario).await
}

async fn with_policy_fixture<T>(
    format: &str,
    allowed: &str,
    scenario: impl AsyncFnOnce(&Application) -> laravel::Result<T>,
) -> T {
    let directory = tempfile::Builder::new()
        .prefix("queue-model-identity-")
        .tempdir_in(env!("CARGO_MANIFEST_DIR"))
        .unwrap();
    eprintln!("owned identity fixture: {}", directory.path().display());
    let app = application_with_policy(directory.path(), format, allowed);
    let outcome = run_fixture_scenario(async {
        app.scope(async || {
            let queue = db::connection("identity_queue")?;
            queue.query(create_table(queue.driver())).statement().await?;
            queue.query(create_failed_table(queue.driver())).statement().await?;
            for name in ["identity_a", "identity_b"] {
                let connection = db::connection(name)?;
                for sql in [
                    "CREATE TABLE queue_identity_users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
                    "CREATE TABLE queue_identity_others (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
                ] {
                    connection.query(db::sqlx::AssertSqlSafe(sql)).statement().await?;
                }
                let label = if name == "identity_a" { "A-current" } else { "B-current" };
                connection
                    .query("INSERT INTO queue_identity_users VALUES (42, ?)")
                    .bind(label)
                    .statement()
                    .await?;
                connection
                    .query("INSERT INTO queue_identity_others VALUES (43, ?)")
                    .bind(label)
                    .statement()
                    .await?;
            }
            Ok::<_, laravel::Error>(())
        })
        .await?;
        scenario(&app).await
    })
    .await;
    let cleanup = cleanup_identity_fixture(app, directory).await;
    finish_fixture(outcome, &cleanup)
}

async fn rewrite_payload(app: &Application, rewrite: impl FnOnce(&mut serde_json::Value)) -> laravel::Result<()> {
    app.scope(async || {
        let queue = db::connection("identity_queue")?;
        let payloads: Vec<String> = queue.query("SELECT payload FROM jobs").select_as().await?;
        assert_eq!(payloads.len(), 1, "exactly one retained job is the tampering fixture");
        let mut payload: serde_json::Value = serde_json::from_str(&payloads[0])?;
        rewrite(&mut payload);
        queue
            .query("UPDATE jobs SET payload = ?")
            .bind(serde_json::to_string(&payload)?)
            .statement()
            .await?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_forbidden_later_model_prevents_every_restoration_query() {
    with_identity_fixture(async |app| {
        app.scope(async || {
            let first = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
            let second = OtherIdentityUser::query()
                .connection("identity_a")
                .find_or_fail(43)
                .await?;
            ObserveTwoTypes { first, second }.dispatch().await?;
            Ok::<_, laravel::Error>(())
        })
        .await?;
        rewrite_payload(app, |payload| {
            payload["data"]["second"]["connection"] = "identity_b".into()
        })
        .await?;
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let completed = Arc::new(Mutex::new(Vec::new()));
        app.scope(async || {
            let capture = Arc::clone(&attempts);
            db::manager().before_executing(move |query| {
                if query.sql.contains("queue_identity_") {
                    capture.lock().unwrap().push(query.sql.clone());
                }
                Ok(())
            });
            let capture = Arc::clone(&completed);
            db::listen(move |query| {
                if query.sql.contains("queue_identity_") {
                    capture.lock().unwrap().push(query.sql.clone());
                }
            });
        })
        .await;
        app.command("queue:work --stop-when-empty").await.assert_successful();
        assert!(
            attempts.lock().unwrap().is_empty(),
            "no model query may even be attempted"
        );
        assert!(completed.lock().unwrap().is_empty(), "no successful model SQL");
        assert!(
            app.resolve::<Records>().await.all().is_empty(),
            "no middleware or handler"
        );
        let errors: Vec<String> = app
            .scope(async || {
                db::connection("identity_queue")?
                    .query("SELECT error FROM failed_jobs")
                    .select_as::<String>()
                    .await
            })
            .await?;
        assert_eq!(errors.len(), 1);
        assert!(errors[0].contains("identity_b` is not authorized"), "{errors:?}");
        Ok(())
    })
    .await;
}

#[derive(Queueable)]
struct ObserveMany {
    first: IdentityUser,
    maybe: Option<IdentityUser>,
    many: Vec<IdentityUser>,
}

#[job(name = "models.many-identities", tries = 1)]
impl ObserveMany {
    async fn handle(self, records: Inject<Records>) {
        records.push(format!(
            "{} {:?} {:?}",
            self.first.name,
            self.maybe.map(|model| model.name),
            self.many.iter().map(|model| model.name.as_str()).collect::<Vec<_>>()
        ));
    }
}

#[tokio::test]
async fn v2_vector_budget_is_admitted_before_decoding_its_first_reference() {
    with_identity_fixture(async |app| {
        app.scope(async || {
            let first = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
            ObserveMany {
                first,
                maybe: None,
                many: Vec::new(),
            }
            .dispatch()
            .await?;
            Ok::<_, laravel::Error>(())
        })
        .await?;
        rewrite_payload(app, |payload| {
            assert_eq!(payload["version"], 2);
            // The earlier scalar leaves 9,999 slots. The vector alone fits the full limit,
            // but admitting it must fail before decoding even its malformed first reference.
            let mut many = vec![serde_json::json!({ "connection": "identity_a", "key": 42 }); 10_000];
            many[0] = serde_json::json!({ "key": 42 });
            payload["data"]["many"] = serde_json::Value::Array(many);
        })
        .await?;
        let attempts = Arc::new(Mutex::new(Vec::new()));
        app.scope(async || {
            let capture = Arc::clone(&attempts);
            db::manager().before_executing(move |query| {
                if query.sql.contains("queue_identity_") {
                    capture.lock().unwrap().push(query.sql.clone());
                }
                Ok(())
            });
        })
        .await;
        app.command("queue:work --stop-when-empty").await.assert_successful();
        assert!(
            attempts.lock().unwrap().is_empty(),
            "budget denial must precede model SQL"
        );
        assert!(app.resolve::<Records>().await.all().is_empty(), "no handler may run");
        let errors = app
            .scope(async || {
                db::connection("identity_queue")?
                    .query("SELECT error FROM failed_jobs")
                    .select_as::<String>()
                    .await
            })
            .await?;
        assert_eq!(errors.len(), 1);
        assert!(
            errors[0].contains("a queued value may reference at most 10000 models"),
            "remaining whole-value cardinality must reject before the malformed reference: {errors:?}"
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn v2_reference_budget_counts_scalar_optional_and_vector_fields_at_its_boundary() {
    #[derive(Clone, Copy, Debug)]
    enum Expected {
        Handled,
        BudgetDenied,
    }
    for (include_optional, count, expected) in [
        (false, 9_999, Expected::Handled),
        (false, 10_000, Expected::BudgetDenied),
        (true, 9_998, Expected::Handled),
        (true, 9_999, Expected::BudgetDenied),
    ] {
        with_identity_fixture(async |app| {
            app.scope(async || {
                let first = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
                let maybe = include_optional.then(|| first.clone());
                ObserveMany {
                    first,
                    maybe,
                    many: Vec::new(),
                }
                .dispatch()
                .await?;
                Ok::<_, laravel::Error>(())
            })
            .await?;
            rewrite_payload(app, |payload| {
                payload["data"]["many"] = serde_json::Value::Array(vec![
                    serde_json::json!({ "connection": "identity_a", "key": 42 });
                    count
                ]);
            })
            .await?;
            let attempts = Arc::new(Mutex::new(0));
            app.scope(async || {
                let capture = Arc::clone(&attempts);
                db::manager().before_executing(move |query| {
                    if query.sql.contains("queue_identity_") {
                        *capture.lock().unwrap() += 1;
                    }
                    Ok(())
                });
            })
            .await;
            app.command("queue:work --stop-when-empty").await.assert_successful();
            let records = app.resolve::<Records>().await.all();
            let errors = app
                .scope(async || {
                    db::connection("identity_queue")?
                        .query("SELECT error FROM failed_jobs")
                        .select_as::<String>()
                        .await
                })
                .await?;
            match expected {
                Expected::Handled => {
                    assert!(errors.is_empty(), "the exact budget is accepted: {errors:?}");
                    assert_eq!(records.len(), 1);
                    let prefix = if include_optional {
                        "A-current Some(\"A-current\") ["
                    } else {
                        "A-current None ["
                    };
                    assert!(records[0].starts_with(prefix));
                    assert_eq!(
                        records[0].matches("\"A-current\"").count(),
                        count + usize::from(include_optional),
                        "duplicates consume budget and remain in the restored vector"
                    );
                    assert!(*attempts.lock().unwrap() > 0);
                }
                Expected::BudgetDenied => {
                    assert_eq!(*attempts.lock().unwrap(), 0, "one over fails before model SQL");
                    assert!(records.is_empty());
                    assert_eq!(errors.len(), 1);
                    assert!(errors[0].contains("a queued value may reference at most 10000 models"));
                }
            }
            Ok(())
        })
        .await;
    }
}

#[tokio::test]
async fn same_type_connections_across_fields_are_rejected_before_sql_even_when_both_are_allowed() {
    with_policy_fixture("connection-v2", "identity_a,identity_b", async |app| {
        app.scope(async || {
            let first = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
            ObserveMany {
                first,
                maybe: None,
                many: Vec::new(),
            }
            .dispatch()
            .await?;
            Ok::<_, laravel::Error>(())
        })
        .await?;
        rewrite_payload(app, |payload| {
            payload["data"]["many"] = serde_json::json!([{ "connection": "identity_b", "key": 42 }]);
        })
        .await?;
        let attempts = Arc::new(Mutex::new(Vec::new()));
        app.scope(async || {
            let capture = Arc::clone(&attempts);
            db::manager().before_executing(move |query| {
                if query.sql.contains("queue_identity_") {
                    capture.lock().unwrap().push(query.sql.clone());
                }
                Ok(())
            });
        })
        .await;
        app.command("queue:work --stop-when-empty").await.assert_successful();
        assert!(
            attempts.lock().unwrap().is_empty(),
            "mixed identity must be rejected across all fields before SQL"
        );
        assert!(app.resolve::<Records>().await.all().is_empty());
        let errors = app
            .scope(async || {
                db::connection("identity_queue")?
                    .query("SELECT error FROM failed_jobs")
                    .select_as::<String>()
                    .await
            })
            .await?;
        assert_eq!(errors.len(), 1);
        assert!(errors[0].contains("mixed connections"), "{errors:?}");
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn distinct_model_types_may_restore_different_authorized_connections() {
    with_policy_fixture("connection-v2", "identity_a,identity_b", async |app| {
        app.scope(async || {
            let first = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
            let second = OtherIdentityUser::query()
                .connection("identity_b")
                .find_or_fail(43)
                .await?;
            ObserveTwoTypes { first, second }.dispatch().await?;
            Ok::<_, laravel::Error>(())
        })
        .await?;
        app.command("queue:work --stop-when-empty").await.assert_successful();
        assert_eq!(
            app.resolve::<Records>().await.all(),
            ["middleware A-current", "A-current and B-current"]
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn reader_first_keeps_the_legacy_writer_and_reads_an_explicit_v2_fixture() {
    use laravel::config::queue::ModelReferenceFormat;
    assert_eq!(
        laravel::config::queue::Queue::default().model_references.format,
        ModelReferenceFormat::Legacy
    );
    with_policy_fixture("legacy", "identity_a", async |app| {
        app.scope(async || {
            let user = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
            ObserveIdentity { user }.dispatch().await?;
            Ok::<_, laravel::Error>(())
        })
        .await?;
        rewrite_payload(app, |payload| {
            assert_eq!(payload["version"], 1);
            assert_eq!(payload["data"], serde_json::json!({"user":42}));
            payload["version"] = 2.into();
            payload["model_data_version"] = 2.into();
            payload["required_capabilities"] = serde_json::json!(["model-data-v2"]);
            payload["trace"] = serde_json::json!({});
            payload["data"] = serde_json::json!({"user":{"connection":"identity_a","key":42}});
        })
        .await?;
        app.command("queue:work --stop-when-empty").await.assert_successful();
        assert_eq!(
            app.resolve::<Records>().await.all(),
            ["middleware A-current", "handler 42 A-current"]
        );
        assert_eq!(app.config().queue.model_references.format, ModelReferenceFormat::Legacy);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn v2_vectors_skip_missing_rows_keep_order_and_duplicates_and_accept_null_option() {
    with_identity_fixture(async |app| {
        app.scope(async || {
            let connection = db::connection("identity_a")?;
            connection
                .query("INSERT INTO queue_identity_users VALUES (44, 'A-second'), (99, 'deleted')")
                .statement()
                .await?;
            let first = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
            let second = IdentityUser::query().connection("identity_a").find_or_fail(44).await?;
            let deleted = IdentityUser::query().connection("identity_a").find_or_fail(99).await?;
            let many = vec![second.clone(), first.clone(), second, deleted];
            ObserveMany {
                first,
                maybe: None,
                many,
            }
            .dispatch()
            .await?;
            connection
                .query("DELETE FROM queue_identity_users WHERE id = 99")
                .statement()
                .await?;
            Ok::<_, laravel::Error>(())
        })
        .await?;
        app.command("queue:work --stop-when-empty").await.assert_successful();
        assert_eq!(
            app.resolve::<Records>().await.all(),
            [r#"A-current None ["A-second", "A-current", "A-second"]"#]
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_missing_some_model_still_prevents_the_job_from_running() {
    with_identity_fixture(async |app| {
        app.scope(async || {
            let connection = db::connection("identity_a")?;
            connection
                .query("INSERT INTO queue_identity_users VALUES (99, 'deleted')")
                .statement()
                .await?;
            let first = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
            let maybe = Some(IdentityUser::query().connection("identity_a").find_or_fail(99).await?);
            ObserveMany {
                first,
                maybe,
                many: Vec::new(),
            }
            .dispatch()
            .await?;
            connection
                .query("DELETE FROM queue_identity_users WHERE id = 99")
                .statement()
                .await?;
            Ok::<_, laravel::Error>(())
        })
        .await?;
        app.command("queue:work --stop-when-empty").await.assert_successful();
        assert!(app.resolve::<Records>().await.all().is_empty());
        let remaining = app
            .scope(async || {
                db::connection("identity_queue")?
                    .query("SELECT COUNT(*) FROM jobs")
                    .scalar::<i64>()
                    .await
            })
            .await?;
        assert_eq!(remaining, Some(0));
        Ok(())
    })
    .await;
}

#[derive(Queueable)]
struct FailIdentity {
    user: IdentityUser,
}

#[job(name = "models.fail-identity", tries = 1)]
impl FailIdentity {
    async fn handle(mut self) -> laravel::Result<()> {
        update!(self.user { name: "A-after-handle" }).quietly().await?;
        Err(laravel::abort_with(500, "identity handler failed"))
    }

    async fn failed(self, records: Inject<Records>) {
        records.push(format!("failed {}", self.user.name));
    }
}

#[tokio::test]
async fn unsupported_unique_presence_is_rejected_before_model_sql_and_failed_hooks() {
    with_identity_fixture(async |app| {
        app.scope(async || {
            let user = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
            FailIdentity { user }.dispatch().await?;
            Ok::<_, laravel::Error>(())
        })
        .await?;
        rewrite_payload(app, |payload| {
            payload["model_data_version"] = 2.into();
            payload["required_capabilities"] = serde_json::json!(["model-data-v2"]);
            payload["unique"] = serde_json::Value::Null;
        })
        .await?;
        let attempts = Arc::new(Mutex::new(Vec::new()));
        app.scope(async || {
            let capture = Arc::clone(&attempts);
            db::manager().before_executing(move |query| {
                if query.sql.contains("queue_identity_") {
                    capture.lock().unwrap().push(query.sql.clone());
                }
                Ok(())
            });
        })
        .await;
        app.command("queue:work --stop-when-empty").await.assert_successful();
        assert!(
            attempts.lock().unwrap().is_empty(),
            "unsupported ownership must reject before any model SQL"
        );
        assert!(
            app.resolve::<Records>().await.all().is_empty(),
            "the failed hook must not restore either"
        );
        let errors = app
            .scope(async || {
                db::connection("identity_queue")?
                    .query("SELECT error FROM failed_jobs")
                    .select_as::<String>()
                    .await
            })
            .await?;
        assert_eq!(errors.len(), 1);
        assert!(errors[0].contains("queued wire"), "{errors:?}");
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn malformed_wire_descriptors_never_restore_models_or_invoke_failed_hooks() {
    for case in [
        "bare-v2",
        "missing-model",
        "missing-requirements",
        "null-model",
        "null-requirements",
        "scalar-requirements",
        "empty-requirements",
        "duplicate-requirement",
        "unknown-requirement",
        "too-many-requirements",
        "unknown-model",
        "mismatched-model",
        "unlisted-unique",
        "listed-unique",
        "unique-only",
        "unknown-field",
        "legacy-model",
        "legacy-unique",
    ] {
        with_identity_fixture(async |app| {
            app.scope(async || {
                let user = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
                FailIdentity { user }.dispatch().await?;
                Ok::<_, laravel::Error>(())
            })
            .await?;
            rewrite_payload(app, |payload| match case {
                "bare-v2" => {
                    payload
                        .as_object_mut()
                        .unwrap()
                        .remove("model_data_version")
                        .expect("descriptor");
                    payload
                        .as_object_mut()
                        .unwrap()
                        .remove("required_capabilities")
                        .expect("requirements");
                }
                "missing-model" => {
                    payload
                        .as_object_mut()
                        .unwrap()
                        .remove("model_data_version")
                        .expect("descriptor");
                }
                "missing-requirements" => {
                    payload
                        .as_object_mut()
                        .unwrap()
                        .remove("required_capabilities")
                        .expect("requirements");
                }
                "null-model" => payload["model_data_version"] = serde_json::Value::Null,
                "null-requirements" => payload["required_capabilities"] = serde_json::Value::Null,
                "scalar-requirements" => payload["required_capabilities"] = "model-data-v2".into(),
                "empty-requirements" => payload["required_capabilities"] = serde_json::json!([]),
                "duplicate-requirement" => {
                    payload["required_capabilities"] = serde_json::json!(["model-data-v2", "model-data-v2"])
                }
                "unknown-requirement" => payload["required_capabilities"] = serde_json::json!(["future-execution"]),
                "too-many-requirements" => {
                    payload["required_capabilities"] =
                        serde_json::json!(["model-data-v2", "unique-ownership-v1", "model-data-v2"])
                }
                "unknown-model" => payload["model_data_version"] = 99.into(),
                "mismatched-model" => payload["model_data_version"] = 1.into(),
                "unlisted-unique" => payload["unique"] = serde_json::json!({"seal":"opaque-not-authenticated"}),
                "listed-unique" => {
                    payload["unique"] = serde_json::Value::Null;
                    payload["required_capabilities"] = serde_json::json!(["model-data-v2", "unique-ownership-v1"]);
                }
                "unique-only" => {
                    payload["model_data_version"] = 1.into();
                    payload["required_capabilities"] = serde_json::json!(["unique-ownership-v1"]);
                    payload["unique"] = serde_json::json!({"seal":"fixture-not-authenticated"});
                    payload["data"]["user"] = 42.into();
                }
                "unknown-field" => payload["future_execution"] = true.into(),
                "legacy-model" => payload["version"] = 1.into(),
                "legacy-unique" => {
                    payload["version"] = 1.into();
                    payload
                        .as_object_mut()
                        .unwrap()
                        .remove("model_data_version")
                        .expect("descriptor");
                    payload
                        .as_object_mut()
                        .unwrap()
                        .remove("required_capabilities")
                        .expect("requirements");
                    payload["data"]["user"] = 42.into();
                    payload["unique"] = serde_json::Value::Null;
                }
                _ => unreachable!(),
            })
            .await?;
            let attempts = Arc::new(Mutex::new(Vec::new()));
            app.scope(async || {
                let capture = Arc::clone(&attempts);
                db::manager().before_executing(move |query| {
                    if query.sql.contains("queue_identity_") {
                        capture.lock().unwrap().push(query.sql.clone());
                    }
                    Ok(())
                });
            })
            .await;
            app.command("queue:work --stop-when-empty").await.assert_successful();
            assert!(attempts.lock().unwrap().is_empty(), "{case}: no model SQL");
            assert!(
                app.resolve::<Records>().await.all().is_empty(),
                "{case}: no failed hook"
            );
            let errors = app
                .scope(async || {
                    db::connection("identity_queue")?
                        .query("SELECT error FROM failed_jobs")
                        .select_as::<String>()
                        .await
                })
                .await?;
            assert_eq!(errors.len(), 1, "{case}");
            Ok(())
        })
        .await;
    }
}

#[tokio::test]
async fn unsupported_nested_wire_is_rejected_before_the_first_job_runs() {
    for case in [
        "job",
        "callback",
        "batch-job",
        "batch-then",
        "batch-catch",
        "batch-finally",
        "continuation",
    ] {
        with_identity_fixture(async |app| {
            app.scope(async || {
                let user = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
                FailIdentity { user }.dispatch().await?;
                Ok::<_, laravel::Error>(())
            }).await?;
            rewrite_payload(app, |payload| {
                let job = serde_json::json!({"id":"00000000-0000-4000-8000-000000000001", "job":"models.connection-identity", "data":{"user":{"connection":"identity_a","key":42}}, "version":2,"model_data_version":2,"required_capabilities":["model-data-v2"],"unique":null});
                let callback = serde_json::json!({"callback":"models.identity-callback", "data":{"user":{"connection":"identity_a","key":42}}, "version":2,"model_data_version":2,"required_capabilities":["model-data-v2"],"unique":null});
                let mut batch = serde_json::json!({"id":"00000000-0000-4000-8000-000000000002","jobs":[],"options":{}});
                payload["chain"] = match case {
                    "job" => serde_json::json!({"jobs":[job]}),
                    "callback" => serde_json::json!({"catch":[callback]}),
                    _ => {
                        match case {
                            "batch-job" => batch["jobs"] = serde_json::json!([{"jobs":[job]}]),
                            "batch-then" => batch["options"]["then"] = serde_json::json!([callback]),
                            "batch-catch" => batch["options"]["catch"] = serde_json::json!([callback]),
                            "batch-finally" => batch["options"]["finally"] = serde_json::json!([callback]),
                            "continuation" => batch["options"]["continuation"] = serde_json::json!({"chain":{"jobs":[job]}}),
                            _ => unreachable!(),
                        }
                        serde_json::json!({"jobs":[{"batch":batch}]})
                    }
                };
            }).await?;
            let attempts = Arc::new(Mutex::new(Vec::new()));
            app.scope(async || {
                let capture = Arc::clone(&attempts);
                db::manager().before_executing(move |query| {
                    if query.sql.contains("queue_identity_") { capture.lock().unwrap().push(query.sql.clone()); }
                    Ok(())
                });
            }).await;
            app.command("queue:work --stop-when-empty").await.assert_successful();
            assert!(attempts.lock().unwrap().is_empty(), "{case}: the earlier job must not run");
            assert!(app.resolve::<Records>().await.all().is_empty(), "{case}: no earlier failure callback");
            let errors = app.scope(async || {
                db::connection("identity_queue")?.query("SELECT error FROM failed_jobs").select_as::<String>().await
            }).await?;
            assert_eq!(errors.len(), 1, "{case}");
            Ok(())
        }).await;
    }
}

#[tokio::test]
async fn ambiguous_retained_links_do_not_hide_reserved_job_metadata() {
    for case in ["malformed-job-with-batch", "ownership-on-batch-wrapper"] {
        with_identity_fixture(async |app| {
            app.scope(async || {
                let user = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
                FailIdentity { user }.dispatch().await?;
                Ok::<_, laravel::Error>(())
            })
            .await?;
            rewrite_payload(app, |payload| {
                let mut link = serde_json::json!({"batch":{"id":"00000000-0000-4000-8000-000000000002","jobs":[]}});
                if case == "malformed-job-with-batch" {
                    link["job"] = "models.connection-identity".into();
                    link["id"] = "00000000-0000-4000-8000-000000000001".into();
                    link["data"] = serde_json::json!({"user":{"connection":"identity_a","key":42}});
                    link["version"] = 2.into();
                    link["model_data_version"] = serde_json::Value::Null;
                    link["required_capabilities"] = serde_json::json!(["model-data-v2"]);
                } else {
                    link["unique"] = serde_json::Value::Null;
                }
                payload["chain"] = serde_json::json!({"jobs":[link]});
            })
            .await?;
            let attempts = Arc::new(Mutex::new(Vec::new()));
            app.scope(async || {
                let capture = Arc::clone(&attempts);
                db::manager().before_executing(move |query| {
                    if query.sql.contains("queue_identity_") {
                        capture.lock().unwrap().push(query.sql.clone());
                    }
                    Ok(())
                });
            })
            .await;
            app.command("queue:work --stop-when-empty").await.assert_successful();
            assert!(
                attempts.lock().unwrap().is_empty(),
                "{case}: untagged fallback must not bypass admission"
            );
            assert!(
                app.resolve::<Records>().await.all().is_empty(),
                "{case}: no earlier handler or failed hook"
            );
            let errors = app
                .scope(async || {
                    db::connection("identity_queue")?
                        .query("SELECT error FROM failed_jobs")
                        .select_as::<String>()
                        .await
                })
                .await?;
            assert_eq!(errors.len(), 1, "{case}");
            Ok(())
        })
        .await;
    }
}

#[tokio::test]
async fn the_failed_hook_reloads_current_state_from_the_same_retained_connection() {
    with_identity_fixture(async |app| {
        app.scope(async || {
            let user = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
            FailIdentity { user }.dispatch().await?;
            Ok::<_, laravel::Error>(())
        })
        .await?;
        app.command("queue:work --stop-when-empty").await.assert_successful();
        assert_eq!(app.resolve::<Records>().await.all(), ["failed A-after-handle"]);
        let b = app.scope(async || IdentityUser::find_or_fail(42).await).await?;
        assert_eq!(b.name, "B-current", "the handler's model write must stay on A too");
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn queue_fakes_keep_same_key_foreign_connections_separate_without_restoration_sql() {
    with_policy_fixture("connection-v2", "identity_a,identity_b", async |app| {
        app.scope(async || {
            let a = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
            let b = IdentityUser::query().connection("identity_b").find_or_fail(42).await?;
            let attempts = Arc::new(Mutex::new(Vec::new()));
            let capture = Arc::clone(&attempts);
            db::manager().before_executing(move |query| {
                if query.sql.contains("queue_identity_") {
                    capture.lock().unwrap().push(query.sql.clone());
                }
                Ok(())
            });
            let fake = laravel::queue::fake();
            ObserveIdentity { user: a.clone() }.dispatch().await?;
            ObserveIdentity { user: b.clone() }.dispatch().await?;
            let jobs = fake.pushed::<ObserveIdentity>();
            assert_eq!(jobs.len(), 2);
            assert_eq!(jobs[0].user.name, "A-current");
            assert_eq!(jobs[1].user.name, "B-current");
            assert!(jobs[0].user.is(&a));
            assert!(!jobs[0].user.is(&b));
            assert!(jobs[1].user.is(&b));
            assert!(attempts.lock().unwrap().is_empty());
            Ok(())
        })
        .await
    })
    .await;
}

#[derive(Clone, Default)]
struct IdentityLog(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for IdentityLog {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for IdentityLog {
    type Writer = Self;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[tokio::test]
async fn legacy_keys_keep_declared_lookup_and_emit_an_identity_not_retained_diagnostic() {
    use tracing::instrument::WithSubscriber;
    with_policy_fixture("legacy", "", async |app| {
        app.scope(async || {
            let user = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
            ObserveIdentity { user }.dispatch().await?;
            Ok::<_, laravel::Error>(())
        })
        .await?;
        let log = IdentityLog::default();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(log.clone())
            .finish();
        app.command("queue:work --stop-when-empty").await.assert_successful();
        assert_eq!(
            app.resolve::<Records>().await.all(),
            ["middleware B-current", "handler 42 B-current"]
        );
        app.scope(async || {
            let user = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
            ObserveIdentity { user }.dispatch_sync().await
        })
        .with_subscriber(subscriber)
        .await?;
        let output = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        assert!(output.contains("legacy queued model identity not retained"), "{output}");
        Ok(())
    })
    .await;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize, laravel::Newtype)]
#[serde(from = "ObjectKeyWire", into = "ObjectKeyWire")]
pub struct ObjectKey(i64);

#[derive(serde::Serialize, serde::Deserialize)]
struct ObjectKeyWire {
    connection: String,
    key: i64,
}
impl From<ObjectKey> for ObjectKeyWire {
    fn from(key: ObjectKey) -> Self {
        Self {
            connection: "key-not-a-database".into(),
            key: key.0,
        }
    }
}
impl From<ObjectKeyWire> for ObjectKey {
    fn from(key: ObjectKeyWire) -> Self {
        Self(key.key)
    }
}
impl std::fmt::Display for ObjectKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

#[model(table = "queue_identity_objects", connection = "identity_b")]
pub struct ObjectIdentity {
    pub id: ObjectKey,
    pub name: String,
}

#[derive(Queueable)]
struct ObserveObjectKey {
    user: ObjectIdentity,
}
#[job(name = "models.object-key", tries = 1)]
impl ObserveObjectKey {
    async fn handle(self, records: Inject<Records>) {
        records.push(self.user.name);
    }
}

#[tokio::test]
async fn explicit_versions_distinguish_legacy_object_keys_from_retained_references() {
    for (format, expected) in [("legacy", "B-current"), ("connection-v2", "A-current")] {
        with_policy_fixture(format, "identity_a", async |app| {
            app.scope(async || {
                for (name, label) in [("identity_a", "A-current"), ("identity_b", "B-current")] {
                    let connection = db::connection(name)?;
                    connection
                        .query("CREATE TABLE queue_identity_objects (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
                        .statement()
                        .await?;
                    connection
                        .query("INSERT INTO queue_identity_objects VALUES (42, ?)")
                        .bind(label)
                        .statement()
                        .await?;
                }
                let user = ObjectIdentity::query()
                    .connection("identity_a")
                    .find_or_fail(ObjectKey(42))
                    .await?;
                ObserveObjectKey { user }.dispatch().await?;
                Ok::<_, laravel::Error>(())
            })
            .await?;
            rewrite_payload(app, |payload| {
                let key = serde_json::json!({"connection":"key-not-a-database","key":42});
                if format == "legacy" {
                    assert_eq!(payload["version"], 1);
                    assert_eq!(payload["data"]["user"], key);
                } else {
                    assert_eq!(payload["version"], 2);
                    assert_eq!(
                        payload["data"]["user"],
                        serde_json::json!({"connection":"identity_a","key":key})
                    );
                }
            })
            .await?;
            app.command("queue:work --stop-when-empty").await.assert_successful();
            assert_eq!(app.resolve::<Records>().await.all(), [expected]);
            Ok(())
        })
        .await;
    }
}

#[tokio::test]
async fn an_unavailable_allowed_connection_never_falls_back_to_the_declared_database() {
    with_identity_fixture(async |app| {
        app.scope(async || {
            let user = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
            ObserveIdentity { user }.dispatch().await?;
            db::connection("identity_a")?.close().await;
            Ok::<_, laravel::Error>(())
        })
        .await?;
        let attempted = Arc::new(Mutex::new(Vec::new()));
        app.scope(async || {
            let capture = Arc::clone(&attempted);
            db::manager().before_executing(move |query| {
                if query.sql.contains("queue_identity_") {
                    capture.lock().unwrap().push(query.connection.clone());
                }
                Ok(())
            });
        })
        .await;
        app.command("queue:work --stop-when-empty").await.assert_successful();
        assert!(app.resolve::<Records>().await.all().is_empty());
        let attempted = attempted.lock().unwrap();
        assert!(!attempted.is_empty(), "the allowed connection was actually attempted");
        assert!(attempted.iter().all(|name| name == "identity_a"), "{attempted:?}");
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn unknown_versions_names_and_malformed_references_fail_before_model_sql() {
    for case in ["version", "unknown", "empty", "extra", "unversioned-object"] {
        with_policy_fixture("connection-v2", "identity_a,not-configured", async |app| {
            app.scope(async || {
                let user = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
                ObserveIdentity { user }.dispatch().await?;
                Ok::<_, laravel::Error>(())
            })
            .await?;
            rewrite_payload(app, |payload| match case {
                "version" => payload["version"] = 99.into(),
                "unknown" => payload["data"]["user"]["connection"] = "not-configured".into(),
                "empty" => payload["data"]["user"]["connection"] = "".into(),
                "extra" => payload["data"]["user"]["unexpected"] = true.into(),
                "unversioned-object" => payload["version"] = 1.into(),
                _ => unreachable!(),
            })
            .await?;
            let attempts = Arc::new(Mutex::new(Vec::new()));
            app.scope(async || {
                let capture = Arc::clone(&attempts);
                db::manager().before_executing(move |query| {
                    if query.sql.contains("queue_identity_") {
                        capture.lock().unwrap().push(query.sql.clone());
                    }
                    Ok(())
                });
            })
            .await;
            app.command("queue:work --stop-when-empty").await.assert_successful();
            assert!(attempts.lock().unwrap().is_empty(), "{case} must fail before SQL");
            assert!(app.resolve::<Records>().await.all().is_empty(), "{case}");
            let failed = app
                .scope(async || {
                    db::connection("identity_queue")?
                        .query("SELECT COUNT(*) FROM failed_jobs")
                        .scalar::<i64>()
                        .await
                })
                .await?;
            assert_eq!(failed, Some(1), "{case}");
            Ok(())
        })
        .await;
    }
}

#[derive(Queueable)]
struct IdentityCallback {
    user: IdentityUser,
}
#[laravel::queue::callback(name = "models.identity-callback")]
impl IdentityCallback {
    async fn catch(self, _error: &laravel::Error, records: Inject<Records>) {
        records.push(format!("callback {}", self.user.name));
    }
}

#[tokio::test]
async fn nested_members_retain_their_model_data_version_under_a_legacy_root() {
    for case in ["job", "callback"] {
        with_identity_fixture(async |app| {
            app.scope(async || {
                let user = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
                if case == "job" {
                    laravel::queue::chain((ObserveIdentity { user: user.clone() }, ObserveIdentity { user })).await?;
                } else {
                    laravel::queue::chain((FailIdentity { user: user.clone() },))
                        .catch(IdentityCallback { user })
                        .await?;
                }
                Ok::<_, laravel::Error>(())
            })
            .await?;
            rewrite_payload(app, |payload| {
                payload["version"] = 1.into();
                payload
                    .as_object_mut()
                    .unwrap()
                    .remove("model_data_version")
                    .expect("root model descriptor");
                payload
                    .as_object_mut()
                    .unwrap()
                    .remove("required_capabilities")
                    .expect("root capabilities");
                payload["data"]["user"] = 42.into();
                let member = if case == "job" {
                    &payload["chain"]["jobs"][0]
                } else {
                    &payload["chain"]["catch"][0]
                };
                assert_eq!(member["version"], 2);
                assert_eq!(member["model_data_version"], 2);
                assert_eq!(member["required_capabilities"], serde_json::json!(["model-data-v2"]));
            })
            .await?;
            app.command("queue:work --stop-when-empty").await.assert_successful();
            let observed = app.resolve::<Records>().await.all();
            if case == "job" {
                assert_eq!(
                    observed,
                    [
                        "middleware B-current",
                        "handler 42 B-current",
                        "middleware A-current",
                        "handler 42 A-current"
                    ]
                );
            } else {
                assert_eq!(observed, ["callback A-current", "failed A-after-handle"]);
            }
            Ok(())
        })
        .await;
    }
}

#[tokio::test]
async fn retained_callbacks_use_their_explicit_format_and_current_connection() {
    with_identity_fixture(async |app| {
        app.scope(async || {
            let user = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
            laravel::queue::chain((FailIdentity { user: user.clone() },))
                .catch(IdentityCallback { user })
                .await?;
            Ok::<_, laravel::Error>(())
        })
        .await?;
        app.command("queue:work --stop-when-empty").await.assert_successful();
        assert_eq!(
            app.resolve::<Records>().await.all(),
            ["callback A-after-handle", "failed A-after-handle"]
        );
        Ok(())
    })
    .await;
}

#[laravel::event::listener(queued, name = "models.identity-created")]
async fn identity_created(
    event: laravel::event::Event<laravel::model::Created<IdentityUser>>,
    records: Inject<Records>,
) {
    records.push(format!("listener {}", event.model.name));
}

#[tokio::test]
async fn queued_model_listeners_share_the_retained_identity_decoder() {
    with_identity_fixture(async |app| {
        app.scope(async || {
            let user = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
            laravel::event::dispatch(laravel::model::Created { model: user }).await
        })
        .await?;
        app.command("queue:work --stop-when-empty").await.assert_successful();
        assert_eq!(app.resolve::<Records>().await.all(), ["listener A-current"]);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn legacy_chain_builders_can_be_prepared_before_entering_application_scope() {
    with_policy_fixture("legacy", "", async |app| {
        let user = app
            .scope(async || IdentityUser::query().connection("identity_a").find_or_fail(42).await)
            .await?;
        let chain = laravel::queue::chain((ObserveIdentity { user },));
        app.scope(async || chain.await).await?;
        app.command("queue:work --stop-when-empty").await.assert_successful();
        assert_eq!(
            app.resolve::<Records>().await.all(),
            ["middleware B-current", "handler 42 B-current"]
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn fake_assertions_use_the_dispatch_application_policy_outside_its_scope() {
    with_identity_fixture(async |app| {
        let fake = app
            .scope(async || {
                let user = IdentityUser::query().connection("identity_a").find_or_fail(42).await?;
                let fake = laravel::queue::fake();
                ObserveIdentity { user }.dispatch().await?;
                Ok::<_, laravel::Error>(fake)
            })
            .await?;
        let jobs = fake.pushed::<ObserveIdentity>();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].user.name, "A-current");
        Ok(())
    })
    .await;
}
