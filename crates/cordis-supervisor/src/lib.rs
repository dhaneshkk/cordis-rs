//! Erlang/OTP-style supervision of plugin tasks for the Cordis v3 runtime,
//! built on [ash-flare](https://github.com/dhaneshkk/ash-flare).
//!
//! Cordis decides *when* a plugin runs: it applies the plugin once its
//! dependencies are available and closes the generation when they disappear.
//! This crate keeps the plugin's background work alive *while* it runs: a task
//! that fails or panics is restarted with backoff, and a plugin whose tasks
//! keep failing is restarted as a whole, then parked `Failed`.
//!
//! ```text
//! consumer ── FiberHandle ── SupervisionLink::attach  (watcher: restart on escalation)
//!                                   ▲
//! plugin generation                 │ escalation
//! └─ PluginSupervisor ──────────────┘   own Tokio runtime, own budget
//!    ├─ Task "decoder"   restarted on error or panic, with backoff
//!    └─ Task "uploader"
//! ```
//!
//! # Usage
//!
//! ```no_run
//! use cordis_core::{Context, Plugin, PreparedPlugin};
//! use cordis_supervisor::{tokio, PluginSupervisor, SupervisionConfig, SupervisionLink, Task};
//! use std::time::Duration;
//!
//! struct Zone;
//! struct ZoneInput { supervision: SupervisionLink }
//!
//! impl Plugin for Zone {
//!     type Config = SupervisionConfig;
//!     type Input = ZoneInput;
//!     type PrepareError = std::convert::Infallible;
//!     type ApplyError = cordis_supervisor::SupervisorError;
//!
//!     fn prepare(&self, config: SupervisionConfig) -> Result<ZoneInput, Self::PrepareError> {
//!         Ok(ZoneInput { supervision: SupervisionLink::new(config) })
//!     }
//!
//!     async fn apply(&self, ctx: Context, input: &ZoneInput) -> Result<(), Self::ApplyError> {
//!         let supervisor = PluginSupervisor::start(&ctx, &input.supervision).await?;
//!         supervisor
//!             .supervise(Task::new("decoder", |signal| async move {
//!                 loop {
//!                     tokio::select! {
//!                         () = signal.cancelled() => return Ok(()),
//!                         () = tokio::time::sleep(Duration::from_millis(40)) => {
//!                             // decode one frame; `?` or a panic restarts the task
//!                         }
//!                     }
//!                 }
//!             }))
//!             .await
//!     }
//! }
//!
//! # async fn boot() -> Result<(), Box<dyn std::error::Error>> {
//! let ctx = Context::new();
//! let input = Zone.prepare(SupervisionConfig::default())?;
//! let link = input.supervision.clone();
//! let handle = ctx.spawn(PreparedPlugin::from_input(Zone, input)).await?;
//! link.attach(handle.clone()); // escalations now restart the Fiber
//! # Ok(()) }
//! ```
//!
//! # Why a link
//!
//! Cordis v3 gives lifecycle control only to the consumer that spawned a
//! Fiber (ADR 0039), so a plugin cannot restart itself. The
//! [`SupervisionLink`] lives in the plugin's prepared input — which
//! `FiberHandle::restart` re-applies unchanged — so the plugin-level budget
//! survives every restart without a process-wide table. Without an attached
//! handle, escalations rebuild the task set in place under the same budget.
//!
//! # One runtime per plugin
//!
//! Each [`PluginSupervisor`] runs on its own small multi-thread Tokio runtime.
//! A task that busy-loops or blocks starves only its own plugin's threads,
//! never Cordis lifecycle work or other plugins. Use the re-exported
//! [`tokio`] inside tasks.

#![deny(unsafe_code)]

mod budget;
mod config;
mod health;
mod link;
mod supervisor;
mod task;

pub use ash_flare::{RestartPolicy, RestartStrategy, ShutdownSignal};
pub use config::{InvalidSupervisionConfig, SupervisionConfig};
pub use health::{Health, HealthRegistry, PULSE_INTERVAL, Stalled};
pub use link::SupervisionLink;
pub use supervisor::{PluginSupervisor, SupervisorError};
pub use task::{Progress, Task, TaskError, TaskFailure, TaskWorker};
/// The Tokio this crate's runtimes are built with.
pub use tokio;
