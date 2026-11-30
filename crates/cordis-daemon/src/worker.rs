//! The worker side of the protocol: notice when the daemon wants you gone.
//!
//! A Cordis v3 worker binary typically does:
//!
//! ```no_run
//! # #[cfg(feature = "tokio")]
//! # async fn worker() {
//! use cordis_daemon::worker;
//! // let ctx = cordis_core::Context::new();
//! // ... spawn plugins, keep their FiberHandles in boot order ...
//! worker::daemon_gone().await;   // stdin closed: daemon stopping or dead
//! // ... dispose FiberHandles in reverse order ...
//! std::process::exit(cordis_daemon::EXIT_QUIT);
//! # }
//! ```

use std::io::Read;

/// Environment variable the daemon sets on its workers.
pub const DAEMON_ENV: &str = "CORDIS_DAEMON";

/// Whether this process was started by `cordis-daemon`.
#[must_use]
pub fn under_daemon() -> bool {
    std::env::var_os(DAEMON_ENV).is_some()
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
