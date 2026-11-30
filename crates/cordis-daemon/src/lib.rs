//! Crash-restarting process supervisor for Cordis v3 worker binaries.
//!
//! Cordis v3 dropped the 0.6 `cordis run` daemon, and that daemon only
//! restarted a worker that *asked* (exit 51): a segfault in native inference
//! code, an abort, or an OOM kill left every plugin down for good. This crate
//! restores the daemon and inverts that rule — **any** abnormal exit is
//! restarted, with capped exponential backoff, until a sliding-window crash
//! budget is spent; then the daemon exits `1` so systemd (or whatever runs
//! the daemon) sees the failure.
//!
//! | Worker exit | Daemon |
//! | --- | --- |
//! | `0`, `52` | stops, exits `0` |
//! | `51` (restart requested) | restarts with backoff; not counted as a crash |
//! | `53` (boot failure) | with `--config` and a different last-good copy: relaunches from the copy until the live file changes; otherwise stops, exits `1` |
//! | any other code, or a signal | **restarts with backoff**, counted as a crash |
//! | no heartbeat for `--watchdog-ms` (or `--watchdog-boot-ms` before the first) | killed as hung, then handled as a crash |
//! | more than `max_crashes` crashes within `window` | stops, exits `1` |
//! | daemon gets `SIGINT`/`SIGTERM` | closes the worker's stdin, kills it after the grace period, exits `0` |
//!
//! The worker side lives in [`worker`]: [`worker::ready`] (promotes the
//! config to last-good), [`worker::start_heartbeat`] (feeds the watchdog) and
//! [`worker::daemon_gone`] (shutdown).

#![deny(unsafe_code)]

pub mod config;
mod policy;
mod run;
pub mod worker;

pub use config::ConfigFallback;
pub use policy::{
    Decision, EXIT_BOOT_FAILURE, EXIT_QUIT, EXIT_RESTART, Exit, Outcome, RestartLimits,
    RestartState,
};
pub use run::{DaemonEvent, DaemonSpec, Watchdog, supervise};
