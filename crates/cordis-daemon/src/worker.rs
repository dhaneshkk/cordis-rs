//! The worker side of the protocol.
//!
//! A Cordis v3 worker binary under `cordis-daemon` typically does:
//!
//! ```no_run
//! # #[cfg(feature = "tokio")]
//! # async fn worker() {
//! use cordis_daemon::worker;
//! use std::time::Duration;
//! // let config = worker::config_path().unwrap_or("rig.json".into());
//! // let ctx = cordis_core::Context::new();
//! // ... spawn plugins, keep their FiberHandles in boot order ...
//! worker::ready(); // booted: the daemon may promote this config to last-good
//! worker::start_heartbeat(Duration::from_millis(500), || true /* or a health check */);
//! worker::daemon_gone().await; // stdin closed: daemon stopping or dead
//! // ... dispose FiberHandles in reverse order ...
//! std::process::exit(cordis_daemon::EXIT_QUIT);
//! # }
//! ```

use std::io::Read;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

/// Environment variable the daemon sets on its workers.
pub const DAEMON_ENV: &str = "CORDIS_DAEMON";
/// Environment variable naming the status file the worker writes to.
pub const STATUS_ENV: &str = "CORDIS_DAEMON_STATUS";
/// Environment variable naming the config file the worker should load —
/// the live config, or the last-good copy after a boot failure.
pub const CONFIG_ENV: &str = "CORDIS_DAEMON_CONFIG";

static READY: AtomicBool = AtomicBool::new(false);
static BEATS: AtomicU64 = AtomicU64::new(0);

/// Whether this process was started by `cordis-daemon`.
#[must_use]
pub fn under_daemon() -> bool {
    std::env::var_os(DAEMON_ENV).is_some()
}

/// The config file the daemon wants this worker to load, when it guards one
/// (`cordis-daemon --config`). After a boot failure this is the last-good
/// copy; prefer it over a path baked into your own arguments.
#[must_use]
pub fn config_path() -> Option<PathBuf> {
    std::env::var_os(CONFIG_ENV).map(PathBuf::from)
}

fn write_status() {
    let Some(path) = std::env::var_os(STATUS_ENV) else {
        return;
    };
    let state = if READY.load(Ordering::Acquire) {
        "ready"
    } else {
        "boot"
    };
    let line = format!("{state} {}\n", BEATS.load(Ordering::Acquire));
    // Truncate-and-write: the daemon ignores an empty read, so it only ever
    // sees a whole line or nothing.
    let _ = std::fs::write(path, line);
}

/// Tell the daemon this worker booted cleanly. With `--config`, the config it
/// was started with becomes the last-good copy. Counts as a heartbeat.
/// Returns whether a daemon is listening.
pub fn ready() -> bool {
    READY.store(true, Ordering::Release);
    BEATS.fetch_add(1, Ordering::AcqRel);
    write_status();
    std::env::var_os(STATUS_ENV).is_some()
}

/// Send one heartbeat. With `--watchdog-ms`, the daemon kills and restarts a
/// worker whose heartbeats stop for longer than that.
pub fn beat() {
    BEATS.fetch_add(1, Ordering::AcqRel);
    write_status();
}

/// Beat every `interval` from a dedicated OS thread, but only while
/// `healthy()` holds — pass a check of your plugin runtimes (e.g.
/// `cordis_supervisor::HealthRegistry::check`) so a wedged runtime stops the
/// heartbeat and the daemon restarts the process. Returns whether a thread
/// was started (only under the daemon).
///
/// The thread never touches an async runtime, so it keeps beating while
/// `healthy()` says so even if every Tokio thread is blocked; keep
/// `interval` well under the daemon's `--watchdog-ms`.
pub fn start_heartbeat(interval: Duration, healthy: impl Fn() -> bool + Send + 'static) -> bool {
    if std::env::var_os(STATUS_ENV).is_none() {
        return false;
    }
    std::thread::Builder::new()
        .name("cordis-heartbeat".to_owned())
        .spawn(move || {
            loop {
                std::thread::sleep(interval);
                if healthy() {
                    beat();
                }
            }
        })
        .is_ok()
}

/// Call `on_gone` once the daemon closes this process's stdin — it asked the
/// worker to stop, or it died. Does nothing when not running under the daemon
/// (an interactive stdin must not be consumed). Returns whether a watcher
/// thread was started.
pub fn on_daemon_gone(on_gone: impl FnOnce() + Send + 'static) -> bool {
    if !under_daemon() {
        return false;
    }
    std::thread::Builder::new()
        .name("cordis-daemon-watch".to_owned())
        .spawn(move || {
            let mut stdin = std::io::stdin();
            let mut buffer = [0u8; 64];
            // Anything written is ignored; EOF or an error means gone.
            while matches!(stdin.read(&mut buffer), Ok(n) if n > 0) {}
            on_gone();
        })
        .is_ok()
}

/// Resolve once the daemon closes stdin. Never resolves when not running under
/// the daemon, so it can sit in a `select!` beside Ctrl-C handling.
#[cfg(feature = "tokio")]
pub async fn daemon_gone() {
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    if on_daemon_gone(move || {
        let _ = tx.send(());
    }) {
        let _ = rx.await;
    } else {
        std::future::pending::<()>().await;
    }
}
