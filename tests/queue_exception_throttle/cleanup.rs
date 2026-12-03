//! Test-infrastructure completion and external cleanup, never application policy.

#![deny(unused_must_use, clippy::let_underscore_must_use, clippy::unused_result_ok)]

use laravel::{Error, Result};

pub(super) fn complete(result: std::thread::Result<Result<()>>, errors: Vec<Error>) -> Result<()> {
    if !errors.is_empty() {
        let primary = match result {
            Ok(result) => result.err(),
            Err(panic) => Some(laravel_core::errors::panic::into_error(&*panic)),
        };
        return Err(CleanupFailure {
            primary,
            secondary: errors,
        }
        .into());
    }
    match result {
        Ok(result) => result,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

// Cleanup errors never turn success into success, nor replace an initiating failure. On a
// combined failure an assertion panic is retained as a typed Panic; without cleanup failures
// its original payload is resumed. Each actual Error (not only its rendered message) is owned.
#[derive(Debug)]
struct CleanupFailure {
    primary: Option<Error>,
    secondary: Vec<Error>,
}

impl std::fmt::Display for CleanupFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(primary) = &self.primary {
            write!(f, "initiating failure: {primary:#}; ")?;
        }
        for (index, error) in self.secondary.iter().enumerate() {
            if index != 0 {
                f.write_str("; ")?;
            }
            write!(f, "cleanup failure: {error:#}")?;
        }
        Ok(())
    }
}

impl std::error::Error for CleanupFailure {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FixtureStep {
    DeleteUser,
    VerifyUser,
    DeleteKey,
    VerifyKey,
    Directory,
}

pub(super) trait FixtureOps {
    fn identity(&self, step: FixtureStep) -> String {
        format!("{step:?}")
    }
    async fn apply(&mut self, step: FixtureStep) -> Result<()>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct HelperIdentity {
    pub pid: u32,
    pub start_ticks: Option<u64>,
}

pub(super) trait ChildOps {
    fn id(&self) -> u32;
    fn state(&mut self) -> Result<bool>;
    fn start_kill(&mut self) -> Result<()>;
    async fn signal_group(&mut self, deadline: tokio::time::Instant) -> Result<()>;
    fn signal_helper(&self) -> Option<HelperIdentity> {
        None
    }
    async fn finish_signal(&mut self, _: tokio::time::Instant) -> Result<()> {
        Ok(())
    }
    async fn reap(&mut self) -> Result<()>;
}

pub(super) trait LogOps {
    fn read(&mut self, path: &std::path::Path) -> Result<String>;
    fn capture(&mut self, path: &std::path::Path, log: &str) -> Result<()>;
}

#[derive(Default)]
pub(super) struct Cleanup {
    pub errors: Vec<Error>,
    pub retain_directory: bool,
    pub unreaped: Vec<u32>,
    pub unreaped_helpers: Vec<HelperIdentity>,
}

pub(super) async fn fixture(ops: &mut impl FixtureOps, budget: std::time::Duration) -> Cleanup {
    let deadline = tokio::time::Instant::now() + budget;
    let mut cleanup = Cleanup::default();
    for step in [
        FixtureStep::DeleteUser,
        FixtureStep::VerifyUser,
        FixtureStep::DeleteKey,
        FixtureStep::VerifyKey,
        FixtureStep::Directory,
    ] {
        let identity = ops.identity(step);
        // Reserve time for later independent resources, not five fresh full budgets.
        let step_deadline = deadline.min(tokio::time::Instant::now() + budget / 5);
        let result = tokio::time::timeout_at(step_deadline, ops.apply(step)).await;
        let error = match result {
            Ok(Ok(())) => None,
            Ok(Err(error)) => Some(error),
            Err(_) => Some(std::io::Error::new(std::io::ErrorKind::TimedOut, "fixture cleanup timed out").into()),
        };
        if let Some(error) = error {
            cleanup.retain_directory |= step == FixtureStep::Directory;
            cleanup.errors.push(error.context(format!(
                "cleanup {identity}; custodian=main; next=reconcile exact resource and finish cleanup"
            )));
        }
    }
    cleanup
}

pub(super) async fn children(ops: &mut [impl ChildOps], budget: std::time::Duration) -> Cleanup {
    children_until(ops, tokio::time::Instant::now() + budget).await
}

pub(super) async fn children_until(ops: &mut [impl ChildOps], deadline: tokio::time::Instant) -> Cleanup {
    let budget = deadline.saturating_duration_since(tokio::time::Instant::now());
    let mut cleanup = Cleanup::default();
    let share = budget / u32::try_from(ops.len().max(1)).expect("at most two proof children");
    for child in ops {
        let id = child.id();
        let child_deadline = deadline.min(tokio::time::Instant::now() + share);
        let stopped = match child.state() {
            Ok(stopped) => stopped,
            Err(error) => {
                cleanup.errors.push(error.context(format!("child state pid={id}")));
                false
            }
        };
        if !stopped {
            stop(
                child,
                child_deadline.min(tokio::time::Instant::now() + share / 4),
                &mut cleanup.errors,
            )
            .await;
        } else if child.signal_helper().is_some() {
            finish_signal(
                child,
                child_deadline.min(tokio::time::Instant::now() + share / 4),
                &mut cleanup.errors,
            )
            .await;
        }
        // Leave a final signal/reap reserve inside the SAME deadline. A failed state/kill or
        // first reap must neither skip the completion barrier nor create an unbounded wait.
        let first_reap_deadline = child_deadline.min(tokio::time::Instant::now() + share / 2);
        if let Err(error) = reap(child, first_reap_deadline).await {
            cleanup.errors.push(error.context(format!("child reap pid={id}")));
            let remaining = child_deadline.saturating_duration_since(tokio::time::Instant::now());
            stop(child, tokio::time::Instant::now() + remaining / 2, &mut cleanup.errors).await;
            if let Err(error) = reap(child, child_deadline).await {
                cleanup.errors.push(error.context(format!("final child reap pid={id}")));
                let confirmed = match child.state() {
                    Ok(confirmed) => confirmed,
                    Err(error) => {
                        cleanup
                            .errors
                            .push(error.context(format!("final child state pid={id}")));
                        false
                    }
                };
                if !confirmed {
                    cleanup.unreaped.push(id);
                    cleanup.retain_directory = true;
                    cleanup.errors.push(std::io::Error::other(format!("child termination/reap unconfirmed pid={id} pgid={id}; custodian=main; next=verify exact process/group in supervisor finally, reap before evidence removal")).into());
                }
            }
        }
        if let Some(helper) = child.signal_helper() {
            cleanup.unreaped_helpers.push(helper);
            cleanup.errors.push(std::io::Error::other(format!("signal helper termination/reap unconfirmed helper_pid={} helper_start_ticks={:?}; proof_pgid={id}; custodian=main; next=verify exact helper identity and enclosing workload scope finally, reap before evidence removal", helper.pid, helper.start_ticks)).into());
        }
    }
    // A signalling/state/reap error also retains evidence even if a later retry confirms exit.
    cleanup.retain_directory |= !cleanup.errors.is_empty();
    cleanup
}

async fn stop(child: &mut impl ChildOps, deadline: tokio::time::Instant, errors: &mut Vec<Error>) {
    let id = child.id();
    // The signal future may be cancelled. Its child must be owned by `child`, not that future.
    // Reserve half THIS absolute slice for its separate, cancellation-safe completion barrier.
    let signal_deadline =
        tokio::time::Instant::now() + deadline.saturating_duration_since(tokio::time::Instant::now()) / 2;
    match tokio::time::timeout_at(signal_deadline, child.signal_group(signal_deadline)).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => errors.push(error.context(format!("child group SIGKILL pgid={id}"))),
        Err(_) => errors.push(
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("group SIGKILL timed out pgid={id}"),
            )
            .into(),
        ),
    }
    finish_signal(child, deadline, errors).await;
    if let Err(error) = child.start_kill() {
        errors.push(error.context(format!("child SIGKILL pid={id}")));
    }
}

async fn finish_signal(child: &mut impl ChildOps, deadline: tokio::time::Instant, errors: &mut Vec<Error>) {
    let id = child.id();
    let helper = child.signal_helper();
    match tokio::time::timeout_at(deadline, child.finish_signal(deadline)).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => errors.push(error.context(format!("signal-helper completion helper={helper:?}; proof_pgid={id}"))),
        Err(_) => errors.push(std::io::Error::new(std::io::ErrorKind::TimedOut, format!("signal-helper completion timed out helper={helper:?}; proof_pgid={id}; helper ownership retained for final reconciliation")).into()),
    }
}

async fn reap(child: &mut impl ChildOps, deadline: tokio::time::Instant) -> Result<()> {
    match tokio::time::timeout_at(deadline, child.reap()).await {
        Ok(result) => result,
        Err(_) => Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "child reap timed out").into()),
    }
}

pub(super) fn logs(ops: &mut impl LogOps, paths: &[std::path::PathBuf]) -> Cleanup {
    let mut cleanup = Cleanup::default();
    for path in paths {
        let captured = ops.read(path).and_then(|log| ops.capture(path, &log));
        match captured {
            Ok(()) => {}
            Err(error) => {
                cleanup.retain_directory = true;
                cleanup.errors.push(error.context(format!(
                    "uncaptured log={}; custodian=main; next=capture owned file before exact-directory removal",
                    path.display()
                )));
            }
        }
    }
    cleanup
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::path::{Path, PathBuf};
    use std::time::Duration;

    struct FixtureBoundary {
        calls: Vec<FixtureStep>,
        failures: Vec<FixtureStep>,
        pending: Option<FixtureStep>,
    }
    impl FixtureOps for FixtureBoundary {
        async fn apply(&mut self, step: FixtureStep) -> Result<()> {
            self.calls.push(step);
            if self.pending == Some(step) {
                std::future::pending::<()>().await;
            }
            if self.failures.contains(&step) {
                return Err(std::io::Error::other(format!("injected {step:?} refusal")).into());
            }
            Ok(())
        }
    }

    struct ChildBoundary {
        id: u32,
        calls: Vec<&'static str>,
        fail: bool,
        pending: bool,
        pending_signal: bool,
    }
    impl ChildOps for ChildBoundary {
        fn id(&self) -> u32 {
            self.id
        }
        fn state(&mut self) -> Result<bool> {
            self.calls.push("state");
            if self.fail {
                return Err(std::io::Error::other("injected state refusal").into());
            }
            Ok(false)
        }
        fn start_kill(&mut self) -> Result<()> {
            self.calls.push("kill");
            if self.fail {
                return Err(std::io::Error::other("injected kill refusal").into());
            }
            Ok(())
        }
        async fn signal_group(&mut self, _: tokio::time::Instant) -> Result<()> {
            self.calls.push("group SIGKILL");
            if self.pending_signal {
                std::future::pending::<()>().await;
            }
            if self.fail {
                return Err(std::io::Error::other("injected group refusal").into());
            }
            Ok(())
        }
        async fn reap(&mut self) -> Result<()> {
            self.calls.push("reap");
            if self.pending {
                std::future::pending::<()>().await;
            }
            if self.fail {
                return Err(std::io::Error::other("injected reap refusal").into());
            }
            Ok(())
        }
    }

    #[derive(Default)]
    struct LogBoundary {
        calls: Vec<PathBuf>,
        captures: Vec<PathBuf>,
    }
    impl LogOps for LogBoundary {
        fn read(&mut self, path: &Path) -> Result<String> {
            self.calls.push(path.to_owned());
            if path == Path::new("child-0.log") {
                return Err(std::io::Error::other("injected evidence read refusal").into());
            }
            Ok("second child evidence".into())
        }
        fn capture(&mut self, path: &Path, _: &str) -> Result<()> {
            self.captures.push(path.to_owned());
            if path == Path::new("child-2.log") {
                return Err(std::io::Error::other("injected evidence capture refusal").into());
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn every_fixture_failure_still_attempts_each_later_resource() {
        let expected = [
            FixtureStep::DeleteUser,
            FixtureStep::VerifyUser,
            FixtureStep::DeleteKey,
            FixtureStep::VerifyKey,
            FixtureStep::Directory,
        ];
        for failed in expected {
            let mut boundary = FixtureBoundary {
                calls: Vec::new(),
                failures: vec![failed],
                pending: None,
            };
            let cleaned = fixture(&mut boundary, Duration::from_millis(50)).await;
            assert_eq!(boundary.calls, expected);
            assert_eq!(cleaned.errors.len(), 1);
            assert!(
                cleaned.errors[0]
                    .to_string()
                    .contains(&format!("injected {failed:?} refusal"))
            );
        }
        let mut boundary = FixtureBoundary {
            calls: Vec::new(),
            failures: expected.to_vec(),
            pending: None,
        };
        let cleaned = fixture(&mut boundary, Duration::from_millis(50)).await;
        assert_eq!(boundary.calls, expected);
        assert_eq!(cleaned.errors.len(), 5);
    }

    #[tokio::test(start_paused = true)]
    async fn fixture_timeout_is_bounded_and_later_resources_are_attempted() {
        let mut boundary = FixtureBoundary {
            calls: Vec::new(),
            failures: vec![FixtureStep::Directory],
            pending: Some(FixtureStep::DeleteUser),
        };
        let cleaned = tokio::time::timeout(
            Duration::from_millis(100),
            fixture(&mut boundary, Duration::from_millis(50)),
        )
        .await;
        assert!(cleaned.is_ok(), "fixture cleanup exceeded its total budget");
        let cleaned = cleaned.unwrap();
        assert_eq!(
            boundary.calls,
            [
                FixtureStep::DeleteUser,
                FixtureStep::VerifyUser,
                FixtureStep::DeleteKey,
                FixtureStep::VerifyKey,
                FixtureStep::Directory
            ]
        );
        let error = complete(Ok(Err(Error::new(503, Initiating))), cleaned.errors).unwrap_err();
        let rendered = format!("{error:#}");
        assert!(rendered.contains("initiating operation failed"), "{rendered}");
        assert!(rendered.contains("timed out"), "{rendered}");
        assert!(rendered.contains("Directory refusal"), "{rendered}");
    }

    #[test]
    fn log_read_failure_retains_evidence_and_attempts_the_next_created_log() {
        let mut boundary = LogBoundary::default();
        let paths = [PathBuf::from("child-0.log"), PathBuf::from("child-1.log")];
        let cleaned = logs(&mut boundary, &paths);
        assert_eq!(boundary.calls, paths);
        assert!(
            cleaned.retain_directory,
            "uncaptured evidence must survive directory cleanup"
        );
        assert_eq!(cleaned.errors.len(), 1);
        assert!(format!("{:#}", cleaned.errors[0]).contains("injected evidence read refusal"));
        assert!(format!("{:#}", cleaned.errors[0]).contains("child-0.log"));
    }

    #[test]
    fn log_capture_failure_retains_evidence_and_attempts_the_next_capture() {
        let mut boundary = LogBoundary::default();
        let paths = [PathBuf::from("child-2.log"), PathBuf::from("child-3.log")];
        let cleaned = logs(&mut boundary, &paths);
        assert!(
            cleaned.retain_directory,
            "read success is not proof of evidence capture"
        );
        assert_eq!(boundary.captures, paths);
        assert_eq!(cleaned.errors.len(), 1);
        let rendered = format!("{:#}", cleaned.errors[0]);
        assert!(rendered.contains("child-2.log"), "{rendered}");
        assert!(rendered.contains("injected evidence capture refusal"), "{rendered}");
    }

    #[tokio::test(start_paused = true)]
    async fn operation_timeout_log_and_cleanup_failures_preserve_primary_and_all_later_attempts() {
        let mut boundary = [
            ChildBoundary {
                id: 101,
                calls: Vec::new(),
                fail: true,
                pending: true,
                pending_signal: false,
            },
            ChildBoundary {
                id: 102,
                calls: Vec::new(),
                fail: false,
                pending: false,
                pending_signal: false,
            },
        ];
        let start = tokio::time::Instant::now();
        let cleaned = tokio::time::timeout(
            Duration::from_millis(100),
            children(&mut boundary, Duration::from_millis(50)),
        )
        .await;
        assert!(cleaned.is_ok(), "kill and reap exceeded total cleanup deadline");
        let mut cleaned = cleaned.unwrap();
        assert!(tokio::time::Instant::now() <= start + Duration::from_millis(50));
        assert!(boundary[0].calls.contains(&"group SIGKILL"));
        assert!(boundary[0].calls.contains(&"kill"));
        assert!(boundary[0].calls.contains(&"reap"));
        assert!(
            boundary[1].calls.contains(&"reap"),
            "earlier child must not skip later child"
        );
        assert_eq!(cleaned.unreaped, [101]);
        assert!(cleaned.retain_directory);
        let mut logs_boundary = LogBoundary::default();
        let captured = logs(
            &mut logs_boundary,
            &[PathBuf::from("child-0.log"), PathBuf::from("child-1.log")],
        );
        cleaned.errors.extend(captured.errors);
        let error = complete(
            Ok(Err(Error::new(503, Initiating).context("running proof"))),
            cleaned.errors,
        )
        .unwrap_err();
        let rendered = format!("{error:#}");
        for expected in [
            "running proof: initiating operation failed",
            "state refusal",
            "kill refusal",
            "group refusal",
            "timed out",
            "evidence read refusal",
            "custodian=main",
            "101",
        ] {
            assert!(rendered.contains(expected), "missing {expected}: {rendered}");
        }
    }

    #[tokio::test]
    async fn reap_error_retains_custody_and_does_not_skip_the_next_child() {
        let mut boundary = [
            ChildBoundary {
                id: 101,
                calls: Vec::new(),
                fail: true,
                pending: false,
                pending_signal: false,
            },
            ChildBoundary {
                id: 102,
                calls: Vec::new(),
                fail: false,
                pending: false,
                pending_signal: false,
            },
        ];
        let cleaned = children(&mut boundary, Duration::from_millis(50)).await;
        assert_eq!(cleaned.unreaped, [101]);
        assert!(boundary[0].calls.contains(&"kill"));
        assert!(boundary[0].calls.contains(&"group SIGKILL"));
        assert!(boundary[1].calls.contains(&"reap"));
        let rendered = format!("{:#}", complete(Ok(Ok(())), cleaned.errors).unwrap_err());
        assert!(rendered.contains("reap refusal"), "{rendered}");
    }

    #[tokio::test(start_paused = true)]
    async fn group_signal_timeout_still_attempts_sigkill_reap_and_the_next_child() {
        let mut boundary = [
            ChildBoundary {
                id: 103,
                calls: Vec::new(),
                fail: false,
                pending: false,
                pending_signal: true,
            },
            ChildBoundary {
                id: 104,
                calls: Vec::new(),
                fail: false,
                pending: false,
                pending_signal: false,
            },
        ];
        let start = tokio::time::Instant::now();
        let cleaned = children(&mut boundary, Duration::from_millis(50)).await;
        assert!(tokio::time::Instant::now() <= start + Duration::from_millis(50));
        assert!(boundary[0].calls.contains(&"kill"));
        assert!(boundary[0].calls.contains(&"reap"));
        assert!(boundary[1].calls.contains(&"reap"));
        assert!(cleaned.unreaped.is_empty());
        assert!(cleaned.retain_directory, "signal failure still requires evidence");
        let rendered = format!("{:#}", complete(Ok(Ok(())), cleaned.errors).unwrap_err());
        assert!(rendered.contains("group SIGKILL timed out pgid=103"), "{rendered}");
    }

    #[test]
    fn aggregate_retains_actual_primary_status_type_context_and_each_secondary() {
        let error = complete(
            Ok(Err(Error::new(503, Initiating).context("running proof"))),
            vec![std::io::Error::other("secondary refusal").into()],
        )
        .unwrap_err();
        let aggregate = error.downcast_ref::<CleanupFailure>().unwrap();
        let primary = aggregate.primary.as_ref().unwrap();
        assert!(primary.is::<Initiating>());
        assert_eq!(primary.status().as_u16(), 503);
        assert_eq!(primary.to_string(), "running proof: initiating operation failed");
        assert_eq!(aggregate.secondary.len(), 1);
        assert!(aggregate.secondary[0].is::<std::io::Error>());
        let panic = std::panic::catch_unwind(|| panic!("original assertion")).unwrap_err();
        let error = complete(Err(panic), vec![std::io::Error::other("secondary refusal").into()]).unwrap_err();
        let aggregate = error.downcast_ref::<CleanupFailure>().unwrap();
        assert!(
            aggregate
                .primary
                .as_ref()
                .unwrap()
                .is::<laravel_core::errors::panic::Panic>()
        );
    }

    #[derive(Debug, thiserror::Error)]
    #[error("initiating operation failed")]
    struct Initiating;

    #[test]
    fn operation_and_cleanup_failures_are_both_caller_visible() {
        let error = complete(
            Ok(Err(Error::new(503, Initiating).context("running proof"))),
            vec![
                std::io::Error::other("ACL cleanup refused").into(),
                std::io::Error::other("directory cleanup refused").into(),
            ],
        )
        .unwrap_err();
        let rendered = format!("{error:#}");
        assert!(
            rendered.contains("running proof: initiating operation failed"),
            "{rendered}"
        );
        assert!(rendered.contains("ACL cleanup refused"), "{rendered}");
        assert!(rendered.contains("directory cleanup refused"), "{rendered}");
    }

    #[test]
    fn assertion_panic_and_cleanup_failure_are_both_caller_visible() {
        let panic = std::panic::catch_unwind(|| panic!("initiating assertion failed")).unwrap_err();
        let error = complete(Err(panic), vec![std::io::Error::other("key cleanup refused").into()]).unwrap_err();
        let rendered = format!("{error:#}");
        assert!(rendered.contains("initiating assertion failed"), "{rendered}");
        assert!(rendered.contains("key cleanup refused"), "{rendered}");
    }
}
