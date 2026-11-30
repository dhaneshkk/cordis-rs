//! The supervising loop: spawn the worker, watch it, decide, repeat.

use crate::config::{self, ConfigFallback, Snapshot};
use crate::policy::{Decision, Exit, Outcome, RestartLimits, RestartState};
use crate::worker::{CONFIG_ENV, DAEMON_ENV, STATUS_ENV};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// How often the daemon polls the worker, its status file and the shutdown
/// flag.
const POLL: Duration = Duration::from_millis(50);

/// Kill a worker whose heartbeats stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Watchdog {
    /// Longest allowed gap between heartbeats once the worker has sent one.
    pub timeout: Duration,
    /// Longest allowed wait for the first heartbeat (or `ready`) after spawn.
    pub boot_timeout: Duration,
}

impl Watchdog {
    /// `timeout` between beats, 30 s (or `timeout`, if longer) to boot.
    #[must_use]
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            boot_timeout: timeout.max(Duration::from_secs(30)),
        }
    }
}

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
    /// Heartbeat watchdog; `None` disables it.
    pub watchdog: Option<Watchdog>,
    /// Config file to guard with a last-good copy; `None` disables it.
    pub config: Option<ConfigFallback>,
}

impl DaemonSpec {
    /// Supervise `program` with default limits, a 10 s grace period, no
    /// watchdog and no config fallback.
    pub fn new(program: impl Into<OsString>) -> Self {
        Self {
            program: program.into(),
            args: Vec::new(),
            limits: RestartLimits::default(),
            grace: Duration::from_secs(10),
            watchdog: None,
            config: None,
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
        /// Started from the last-good config copy.
        last_good: bool,
    },
    /// The worker reported it booted (`worker::ready`).
    Ready {
        /// Which generation.
        generation: u64,
    },
    /// The worker ended.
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
    /// The worker ignored the shutdown grace period and was killed.
    Killed {
        /// Which generation.
        generation: u64,
    },
    /// The worker's heartbeats stopped; it was killed as hung (and counts as
    /// a crash).
    Hung {
        /// Which generation.
        generation: u64,
        /// Time since its last heartbeat (or since spawn).
        quiet_for: Duration,
        /// It had never sent a heartbeat (stuck while booting).
        booting: bool,
    },
    /// The config a worker reported ready with became the last-good copy.
    ConfigPromoted {
        /// Where the copy was written.
        last_good: PathBuf,
    },
    /// The worker rejected its config (exit 53).
    ConfigRejected {
        /// The rejected live config.
        config: PathBuf,
        /// The copy the daemon falls back to, or `None` when there is none
        /// (or it was the copy that failed) and the daemon stops.
        fallback: Option<PathBuf>,
    },
    /// The last-good copy could not be written.
    ConfigPromoteFailed(String),
    /// Falling back, but no worker argument named the config path; the
    /// worker must read `CORDIS_DAEMON_CONFIG` for the fallback to apply.
    ConfigArgNotFound,
}

/// How one worker generation ended, as seen by [`wait`].
struct Ended {
    exit: Exit,
    asked_to_stop: bool,
}

/// What one generation was started from.
struct Launch {
    args: Vec<OsString>,
    config_path: Option<PathBuf>,
    /// Live config it was started with; `None` when started from the
    /// last-good copy or without `--config`.
    live: Option<Snapshot>,
    last_good: bool,
}

struct StatusDir(PathBuf);

impl StatusDir {
    fn create() -> std::io::Result<Self> {
        // Unique per `supervise` call, so several daemons in one process (or
        // parallel tests) never share status files.
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("cordis-daemon-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir)?;
        Ok(Self(dir))
    }
}

impl Drop for StatusDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Supervise the worker until it quits, boots badly with nothing to fall back
/// to, exhausts the crash budget, or `shutdown` is set. Returns the daemon's
/// exit code: `0` for a clean stop, `1` for a boot failure, an exhausted
/// budget, or a worker that could not be spawned.
///
/// The worker runs with [`DAEMON_ENV`] set, [`STATUS_ENV`] naming its status
/// file, [`CONFIG_ENV`] naming its config (with `--config`), and its stdin a
/// pipe owned by the daemon. Closing that pipe is the shutdown request — it
/// also fires when the daemon dies for any reason, even `SIGKILL`.
pub fn supervise(
    spec: &DaemonSpec,
    shutdown: &Arc<AtomicBool>,
    mut report: impl FnMut(&DaemonEvent),
) -> i32 {
    let mut state = RestartState::new(spec.limits.clone());
    let status_dir = match StatusDir::create() {
        Ok(dir) => dir,
        Err(error) => {
            report(&DaemonEvent::SpawnFailed(format!(
                "cannot create status directory: {error}"
            )));
            return 1;
        }
    };
    // Live config bytes a worker exited 53 on; cleared once the file changes.
    let mut rejected: Option<Snapshot> = None;
    let mut generation = 0u64;
    loop {
        if shutdown.load(Ordering::Acquire) {
            return 0;
        }
        generation += 1;
        let launch = prepare_launch(spec, &mut rejected, &mut report);
        let status_path = status_dir.0.join(format!("status-{generation}"));
        let _ = std::fs::write(&status_path, b"");
        let mut command = Command::new(&spec.program);
        command
            .args(&launch.args)
            .env(DAEMON_ENV, "1")
            .env(STATUS_ENV, &status_path)
            .stdin(Stdio::piped());
        if let Some(path) = &launch.config_path {
            command.env(CONFIG_ENV, path);
        }
        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(error) => {
                report(&DaemonEvent::SpawnFailed(format!(
                    "{}: {error}",
                    config::display(&spec.program)
                )));
                return 1;
            }
        };
        report(&DaemonEvent::Spawned {
            generation,
            pid: child.id(),
            last_good: launch.last_good,
        });
        let started = Instant::now();
        let ended = wait(
            &mut child,
            spec,
            &status_path,
            shutdown,
            generation,
            &mut |event| {
                report(event);
                if matches!(event, DaemonEvent::Ready { .. }) {
                    promote(spec, &launch, &mut report);
                }
            },
        );
        let _ = std::fs::remove_file(&status_path);

        let mut decision = state.on_exit(
            ended.exit,
            started.elapsed(),
            Instant::now(),
            ended.asked_to_stop,
        );
        if !ended.asked_to_stop
            && ended.exit.outcome() == Outcome::BootFailure
            && let Some(retry) = on_boot_failure(spec, &launch, &mut rejected, &mut report)
        {
            decision = retry;
        }
        report(&DaemonEvent::Exited {
            generation,
            exit: ended.exit,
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

fn prepare_launch(
    spec: &DaemonSpec,
    rejected: &mut Option<Snapshot>,
    report: &mut impl FnMut(&DaemonEvent),
) -> Launch {
    let Some(fallback) = &spec.config else {
        return Launch {
            args: spec.args.clone(),
            config_path: None,
            live: None,
            last_good: false,
        };
    };
    let live = config::read(&fallback.path);
    if config::use_last_good(rejected.as_ref(), live.as_deref()) && fallback.last_good.exists() {
        let (args, replaced) = config::substitute(&spec.args, &fallback.path, &fallback.last_good);
        if replaced == 0 {
            report(&DaemonEvent::ConfigArgNotFound);
        }
        return Launch {
            args,
            config_path: Some(fallback.last_good.clone()),
            live: None,
            last_good: true,
        };
    }
    *rejected = None;
    Launch {
        args: spec.args.clone(),
        config_path: Some(fallback.path.clone()),
        live: Some(Snapshot(live)),
        last_good: false,
    }
}

/// A worker exited 53. Fall back to the last-good copy when there is a
/// different one (returning the retry decision); report either way.
fn on_boot_failure(
    spec: &DaemonSpec,
    launch: &Launch,
    rejected: &mut Option<Snapshot>,
    report: &mut impl FnMut(&DaemonEvent),
) -> Option<Decision> {
    let fallback = spec.config.as_ref()?;
    let good = config::read(&fallback.last_good);
    let failed = launch.live.clone().unwrap_or(Snapshot(None));
    if config::fall_back(launch.last_good, good.as_deref(), failed.bytes()) {
        *rejected = Some(failed);
        report(&DaemonEvent::ConfigRejected {
            config: fallback.path.clone(),
            fallback: Some(fallback.last_good.clone()),
        });
        Some(Decision::Restart {
            delay: spec.limits.backoff_initial,
        })
    } else {
        report(&DaemonEvent::ConfigRejected {
            config: fallback.path.clone(),
            fallback: None,
        });
        None
    }
}

/// A worker started from the live config reported ready: keep those bytes.
fn promote(spec: &DaemonSpec, launch: &Launch, report: &mut impl FnMut(&DaemonEvent)) {
    let (Some(fallback), Some(Snapshot(Some(bytes)))) = (&spec.config, &launch.live) else {
        return;
    };
    if config::read(&fallback.last_good).as_deref() == Some(bytes.as_slice()) {
        return;
    }
    match config::write_atomic(&fallback.last_good, bytes) {
        Ok(()) => report(&DaemonEvent::ConfigPromoted {
            last_good: fallback.last_good.clone(),
        }),
        Err(error) => report(&DaemonEvent::ConfigPromoteFailed(format!(
            "{}: {error}",
            fallback.last_good.display()
        ))),
    }
}

/// Wait for the worker, following its status file. On shutdown, close its
/// stdin and kill it after the grace period; with a watchdog, kill it when
/// its heartbeats stop.
fn wait(
    child: &mut Child,
    spec: &DaemonSpec,
    status_path: &Path,
    shutdown: &AtomicBool,
    generation: u64,
    report: &mut impl FnMut(&DaemonEvent),
) -> Ended {
    let spawned = Instant::now();
    let mut stdin = child.stdin.take();
    let mut stop_requested: Option<Instant> = None;
    let mut killed = false;
    let mut status = StatusFollower::default();
    loop {
        // Read the status before checking for exit, and once more after: a
        // worker may report ready and exit within one poll.
        status.follow(status_path, generation, report);
        let exited = match child.try_wait() {
            Ok(Some(exit)) => Some(exit.into()),
            Ok(None) => None,
            Err(_) => Some(Exit::Signal(None)),
        };
        if let Some(exit) = exited {
            status.follow(status_path, generation, report);
            // A signal sent to the whole process group (systemd's default
            // KillMode, `timeout`, Ctrl-C) can kill the worker before the
            // daemon's handler runs: give the shutdown flag one poll to land.
            if stop_requested.is_none() && matches!(exit, Exit::Signal(_)) {
                std::thread::sleep(POLL);
            }
            return Ended {
                exit,
                asked_to_stop: stop_requested.is_some() || shutdown.load(Ordering::Acquire),
            };
        }
        let last_beat = status.last_beat;

        if stop_requested.is_none() && shutdown.load(Ordering::Acquire) {
            drop(stdin.take());
            stop_requested = Some(Instant::now());
        }
        if !killed && stop_requested.is_some_and(|at| at.elapsed() >= spec.grace) {
            let _ = child.kill();
            killed = true;
            report(&DaemonEvent::Killed { generation });
        }
        if let (Some(watchdog), false, None) = (spec.watchdog, killed, stop_requested) {
            let (since, limit, booting) = match last_beat {
                Some(at) => (at, watchdog.timeout, false),
                None => (spawned, watchdog.boot_timeout, true),
            };
            let quiet_for = since.elapsed();
            if quiet_for > limit {
                let _ = child.kill();
                killed = true;
                report(&DaemonEvent::Hung {
                    generation,
                    quiet_for,
                    booting,
                });
            }
        }
        std::thread::sleep(POLL);
    }
}

/// Follows a worker's status file: any change of content is a heartbeat.
#[derive(Default)]
struct StatusFollower {
    last: Vec<u8>,
    last_beat: Option<Instant>,
    ready: bool,
}

impl StatusFollower {
    fn follow(&mut self, path: &Path, generation: u64, report: &mut impl FnMut(&DaemonEvent)) {
        let Ok(status) = std::fs::read(path) else {
            return;
        };
        // Empty is a write in progress (truncate before write): not a beat.
        if status.is_empty() || status == self.last {
            return;
        }
        self.last_beat = Some(Instant::now());
        if !self.ready && status.starts_with(b"ready") {
            self.ready = true;
            report(&DaemonEvent::Ready { generation });
        }
        self.last = status;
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
