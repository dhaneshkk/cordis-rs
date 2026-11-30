//! Liveness of plugin runtimes, for the worker's heartbeat to the daemon.
//!
//! A task watchdog ([`Task::watched`](crate::Task::watched)) runs on the
//! plugin's own runtime, so it cannot fire if every thread of that runtime is
//! blocked. Each [`PluginSupervisor`](crate::PluginSupervisor) attached to a
//! [`HealthRegistry`] therefore runs a tiny *pulse* task that stamps the time
//! every [`PULSE_INTERVAL`]. A stale pulse means the runtime is wedged, which
//! only a process restart can fix: the worker stops heartbeating, and
//! `cordis-daemon --watchdog-ms` kills and restarts it.

use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// How often a supervisor's runtime stamps its pulse.
pub const PULSE_INTERVAL: Duration = Duration::from_millis(200);

/// One stale runtime in a [`Health`] report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stalled {
    /// The plugin's supervisor name.
    pub plugin: String,
    /// Time since its last pulse.
    pub quiet_for: Duration,
}

/// Result of [`HealthRegistry::check`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Health {
    /// Registered runtimes.
    pub runtimes: usize,
    /// Those whose pulse is older than the allowed stall.
    pub stalled: Vec<Stalled>,
}

impl Health {
    /// No runtime is stalled.
    #[must_use]
    pub fn is_healthy(&self) -> bool {
        self.stalled.is_empty()
    }
}

#[derive(Debug)]
struct Inner {
    origin: Instant,
    next_id: AtomicU64,
    pulses: Mutex<HashMap<u64, (String, Arc<AtomicU64>)>>,
}

/// The set of plugin runtimes whose pulses the worker heartbeat checks.
/// Cloning shares the registry.
#[derive(Debug, Clone)]
pub struct HealthRegistry {
    inner: Arc<Inner>,
}

impl Default for HealthRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl HealthRegistry {
    /// An empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Inner {
                origin: Instant::now(),
                next_id: AtomicU64::new(0),
                pulses: Mutex::new(HashMap::new()),
            }),
        }
    }

    fn now_ms(&self) -> u64 {
        u64::try_from(self.inner.origin.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// Report runtimes whose pulse is older than `max_stall`.
    #[must_use]
    pub fn check(&self, max_stall: Duration) -> Health {
        let now = self.now_ms();
        let pulses = self.inner.pulses.lock();
        let mut stalled: Vec<Stalled> = pulses
            .values()
            .filter_map(|(plugin, last)| {
                let quiet_for =
                    Duration::from_millis(now.saturating_sub(last.load(Ordering::Acquire)));
                (quiet_for > max_stall).then(|| Stalled {
                    plugin: plugin.clone(),
                    quiet_for,
                })
            })
            .collect();
        stalled.sort_by(|a, b| a.plugin.cmp(&b.plugin));
        Health {
            runtimes: pulses.len(),
            stalled,
        }
    }

    /// Register a runtime's pulse; dropping the guard deregisters it.
    pub(crate) fn register(&self, plugin: &str) -> PulseGuard {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let stamp = Arc::new(AtomicU64::new(self.now_ms()));
        self.inner
            .pulses
            .lock()
            .insert(id, (plugin.to_owned(), Arc::clone(&stamp)));
        PulseGuard {
            registry: self.clone(),
            id,
            stamp,
        }
    }
}

/// A registered pulse. Stamped by the supervisor's pulse task.
pub(crate) struct PulseGuard {
    registry: HealthRegistry,
    id: u64,
    stamp: Arc<AtomicU64>,
}

impl PulseGuard {
    /// Spawn the pulse task on `rt`. It ends when the runtime shuts down.
    pub(crate) fn spawn(&self, rt: &tokio::runtime::Handle) {
        let (registry, stamp) = (self.registry.clone(), Arc::clone(&self.stamp));
        rt.spawn(async move {
            let mut tick = tokio::time::interval(PULSE_INTERVAL);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                stamp.store(registry.now_ms(), Ordering::Release);
            }
        });
    }
}

impl Drop for PulseGuard {
    fn drop(&mut self) {
        self.registry.inner.pulses.lock().remove(&self.id);
    }
}
