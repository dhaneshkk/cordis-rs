//! The supervising loop: spawn the worker, wait, decide, repeat.

use crate::policy::{Decision, Exit, RestartLimits, RestartState};
use crate::worker::DAEMON_ENV;
use std::ffi::OsString;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// How often the daemon polls the worker and the shutdown flag.
const POLL: Duration = Duration::from_millis(50);

/// What to run and how to supervise it.
#[derive(Debug, Clone)]
pub struct DaemonSpec {
    /// The worker program.
    pub program: OsString,
    /// Its arguments.
    pub args: Vec<OsString>,
    /// Restart limits and backoff.
    pub limits: RestartLimits,
    /// Time the worker gets to exit after the daemon closes its stdin before
    /// it is killed.
    pub grace: Duration,
}

impl DaemonSpec {
    /// Supervise `program` with default limits and a 10 s grace period.
    pub fn new(program: impl Into<OsString>) -> Self {
        Self {
            program: program.into(),
            args: Vec::new(),
            limits: RestartLimits::default(),
            grace: Duration::from_secs(10),
        }
    }

    /// Append worker arguments.
    #[must_use]
    pub fn args<I, S>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<OsString>,
    {
        self.args.extend(args.into_iter().map(Into::into));
        self
    }
}

/// One line of the daemon's own story, for logging or tests.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum DaemonEvent {
    /// A worker generation started.
    Spawned {
        /// 1-based worker generation.
        generation: u64,
        /// OS process id.
        pid: u32,
    },
    /// A worker ended.
    Exited {
        /// Which generation.
        generation: u64,
        /// How it ended.
        exit: Exit,
        /// What the daemon decided.
        decision: Decision,
    },
    /// The worker could not be started at all.
    SpawnFailed(String),
    /// The worker ignored the grace period and was killed.
    Killed {
        /// Which generation.
        generation: u64,
    },
}

/// Supervise the worker until it quits, boots badly, exhausts the crash
/// budget, or `shutdown` is set. Returns the daemon's exit code: `0` for a
/// clean stop, `1` for a boot failure, an exhausted budget, or a worker that
/// could not be spawned.
///
/// The worker runs with [`DAEMON_ENV`] set and its stdin a pipe owned by the
/// daemon. Closing that pipe is the shutdown request — it also fires when the
/// daemon dies for any reason, even `SIGKILL`, so a worker never outlives it.
pub fn supervise(
    spec: &DaemonSpec,
    shutdown: &Arc<AtomicBool>,
    mut report: impl FnMut(&DaemonEvent),
) -> i32 {
    let mut state = RestartState::new(spec.limits.clone());
    let mut generation = 0u64;
    loop {
        if shutdown.load(Ordering::Acquire) {
            return 0;
        }
        generation += 1;
        let mut child = match Command::new(&spec.program)
            .args(&spec.args)
            .env(DAEMON_ENV, "1")
            .stdin(Stdio::piped())
            .spawn()
        {
            Ok(child) => child,
            Err(error) => {
                report(&DaemonEvent::SpawnFailed(format!(
                    "{}: {error}",
                    spec.program.to_string_lossy()
                )));
                return 1;
            }
        };
        report(&DaemonEvent::Spawned {
            generation,
            pid: child.id(),
        });
        let started = Instant::now();
        let (exit, asked_to_stop) = wait(&mut child, spec.grace, shutdown, || {
            report(&DaemonEvent::Killed { generation });
        });
        let decision = state.on_exit(exit, started.elapsed(), Instant::now(), asked_to_stop);
        report(&DaemonEvent::Exited {
            generation,
            exit,
            decision,
        });
        match decision {
            Decision::Stop { code } => return code,
            Decision::Restart { delay } => {
                if sleep_unless(delay, shutdown) {
                    return 0;
                }
            }
        }
    }
}

/// Wait for the worker; on shutdown close its stdin, then kill it after
/// `grace`. Returns its exit and whether the daemon asked it to stop.
fn wait(
    child: &mut Child,
    grace: Duration,
    shutdown: &AtomicBool,
    mut on_kill: impl FnMut(),
) -> (Exit, bool) {
    let mut stdin = child.stdin.take();
    let mut stop_requested: Option<Instant> = None;
    let mut killed = false;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return (status.into(), stop_requested.is_some()),
            Ok(None) => {}
            Err(_) => return (Exit::Signal(None), stop_requested.is_some()),
        }
        if stop_requested.is_none() && shutdown.load(Ordering::Acquire) {
            drop(stdin.take());
            stop_requested = Some(Instant::now());
        }
        if !killed && stop_requested.is_some_and(|at| at.elapsed() >= grace) {
            let _ = child.kill();
            killed = true;
            on_kill();
        }
        std::thread::sleep(POLL);
    }
}

/// Sleep `delay`, waking early on shutdown. Returns true if shut down.
fn sleep_unless(delay: Duration, shutdown: &AtomicBool) -> bool {
    let until = Instant::now() + delay;
    while Instant::now() < until {
        if shutdown.load(Ordering::Acquire) {
            return true;
        }
        std::thread::sleep(POLL.min(until.saturating_duration_since(Instant::now())));
    }
    shutdown.load(Ordering::Acquire)
}
