//! The link between a plugin's in-generation supervisor and the consumer that
//! holds its [`FiberHandle`].
//!
//! Cordis v3 deliberately gives lifecycle control only to the consumer that
//! spawned a Fiber (ADR 0039): a plugin cannot restart itself. A
//! [`SupervisionLink`] carries an escalation out of the plugin to a watcher
//! task that owns the handle and calls [`FiberHandle::restart`].
//!
//! The link lives in the plugin's prepared input. `restart` re-applies the
//! *same* committed input, so the link — and its plugin-level restart budget —
//! survives every restart it triggers, with no process-wide table.

use crate::SupervisionConfig;
use crate::budget::Budget;
use crate::health::HealthRegistry;
use cordis_core::{FiberHandle, FiberState};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

/// How long the watcher waits for `Disposed` before re-checking. The wait is
/// passive and cheap; the period only bounds deadline-map residency.
const DISPOSED_POLL: Duration = Duration::from_secs(3600);

/// Where one plugin's escalations go, plus its plugin-level restart budget.
///
/// Create one in your plugin's `prepare`, store it in the input, then — after
/// spawning — hand the returned [`FiberHandle`] to [`attach`](Self::attach).
/// Cloning shares the same link.
#[derive(Clone, Debug)]
pub struct SupervisionLink {
    inner: Arc<LinkInner>,
}

#[derive(Debug)]
struct LinkInner {
    config: SupervisionConfig,
    budget: Mutex<Budget>,
    /// Bumped by every `PluginSupervisor::start`; an escalation names the
    /// generation it came from, so a stale one queued behind a restart is
    /// ignored instead of restarting the fresh generation.
    generation: AtomicU64,
    /// The attached watcher's sender, tagged with its attach id.
    watcher: Mutex<Option<(u64, mpsc::UnboundedSender<u64>)>>,
    attach_seq: AtomicU64,
    /// Where this plugin's supervisors register their runtime pulse.
    health: Option<HealthRegistry>,
}

/// What an escalation did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Escalated {
    /// Sent to the attached watcher, which restarts the Fiber.
    ToWatcher,
    /// No watcher attached; the supervisor rebuilds its tasks in place.
    Unattached,
}

impl SupervisionLink {
    /// A link with its own supervision settings and an empty budget.
    #[must_use]
    pub fn new(config: SupervisionConfig) -> Self {
        Self::build(config, None)
    }

    /// A link whose supervisors register their runtime pulse in `health`, so
    /// the worker's daemon heartbeat stops when this plugin's runtime wedges.
    #[must_use]
    pub fn with_health(config: SupervisionConfig, health: HealthRegistry) -> Self {
        Self::build(config, Some(health))
    }

    fn build(config: SupervisionConfig, health: Option<HealthRegistry>) -> Self {
        Self {
            inner: Arc::new(LinkInner {
                config,
                budget: Mutex::new(Budget::default()),
                generation: AtomicU64::new(0),
                watcher: Mutex::new(None),
                attach_seq: AtomicU64::new(0),
                health,
            }),
        }
    }

    /// The health registry supervisors of this link register in, if any.
    #[must_use]
    pub fn health(&self) -> Option<&HealthRegistry> {
        self.inner.health.as_ref()
    }

    /// The supervision settings.
    #[must_use]
    pub fn config(&self) -> &SupervisionConfig {
        &self.inner.config
    }

    /// Escalations within the plugin restart window.
    #[must_use]
    pub fn escalations(&self) -> usize {
        self.inner
            .budget
            .lock()
            .count(Instant::now(), self.inner.config.plugin_restart_window)
    }

    /// Forget recorded escalations, so a plugin parked `Failed` by an
    /// exhausted budget can be restarted before its window expires.
    pub fn reset_budget(&self) {
        self.inner.budget.lock().clear();
    }

    /// Whether a watcher is currently attached.
    #[must_use]
    pub fn is_attached(&self) -> bool {
        self.inner
            .watcher
            .lock()
            .as_ref()
            .is_some_and(|(_, tx)| !tx.is_closed())
    }

    /// Hand the plugin's `FiberHandle` to a watcher task that restarts it on
    /// every escalation and ends when the Fiber is disposed.
    ///
    /// Call from inside a Tokio runtime, outside any plugin `apply` or cleanup
    /// (the watcher's `restart` must not wait on its own settle context). A
    /// second `attach` replaces the first watcher.
    ///
    /// # Panics
    ///
    /// Panics without a current Tokio runtime, like [`tokio::spawn`].
    #[must_use]
    pub fn attach(&self, handle: FiberHandle) -> tokio::task::JoinHandle<()> {
        let (tx, mut rx) = mpsc::unbounded_channel::<u64>();
        let attach_id = self.inner.attach_seq.fetch_add(1, Ordering::AcqRel);
        *self.inner.watcher.lock() = Some((attach_id, tx));
        let link = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    escalation = rx.recv() => match escalation {
                        Some(generation) if generation == link.current_generation() => {
                            // A failing restart parks the Fiber `Failed` with
                            // the reason (e.g. an exhausted budget) as its error.
                            let _restarted = handle.restart().await;
                        }
                        Some(_stale) => {}
                        None => break,
                    },
                    disposed = handle.wait_state(FiberState::Disposed, DISPOSED_POLL) => {
                        if disposed.is_ok() || handle.state() == FiberState::Disposed {
                            break;
                        }
                    }
                }
            }
            // Clear the slot only if it is still ours: a newer `attach` may
            // have replaced it while this watcher was finishing.
            let mut watcher = link.inner.watcher.lock();
            if watcher.as_ref().is_some_and(|(id, _)| *id == attach_id) {
                *watcher = None;
            }
        })
    }

    pub(crate) fn current_generation(&self) -> u64 {
        self.inner.generation.load(Ordering::Acquire)
    }

    /// Admit one new supervisor generation, or report the exhausted budget.
    pub(crate) fn admit(&self) -> Result<u64, usize> {
        let config = &self.inner.config;
        if let Some(escalations) = self.inner.budget.lock().exceeded(
            Instant::now(),
            config.plugin_max_restarts,
            config.plugin_restart_window,
        ) {
            return Err(escalations);
        }
        Ok(self.inner.generation.fetch_add(1, Ordering::AcqRel) + 1)
    }

    /// Record one escalation of `generation` and route it.
    pub(crate) fn escalate(&self, generation: u64) -> Escalated {
        self.inner.budget.lock().record(Instant::now());
        let sent = self
            .inner
            .watcher
            .lock()
            .as_ref()
            .is_some_and(|(_, tx)| tx.send(generation).is_ok());
        if sent {
            Escalated::ToWatcher
        } else {
            Escalated::Unattached
        }
    }

    /// Whether the plugin-level budget is exhausted right now.
    pub(crate) fn exhausted(&self) -> Option<usize> {
        let config = &self.inner.config;
        self.inner.budget.lock().exceeded(
            Instant::now(),
            config.plugin_max_restarts,
            config.plugin_restart_window,
        )
    }
}

impl Default for SupervisionLink {
    fn default() -> Self {
        Self::new(SupervisionConfig::default())
    }
}
