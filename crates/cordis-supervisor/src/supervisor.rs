//! One supervisor, with its own Tokio runtime, per plugin generation.

use crate::SupervisionConfig;
use crate::health::PulseGuard;
use crate::link::{Escalated, SupervisionLink};
use crate::task::{Task, TaskWorker};
use ash_flare::{RestartBackoff, RestartIntensity, SupervisorHandle, SupervisorSpec};
use cordis_core::effect::EffectRegistrationError;
use cordis_core::{Context, Logger};
use parking_lot::Mutex;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// Why a [`PluginSupervisor`] operation failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SupervisorError {
    /// The plugin escalated more often than its plugin-level budget allows.
    /// Returned from `apply`, this parks the Fiber `Failed`.
    #[error(
        "plugin `{plugin}` escalated {escalations} times within {window:?} \
         (limit {limit}); leaving it failed"
    )]
    BudgetExhausted {
        /// The plugin's logger channel name.
        plugin: String,
        /// Escalations inside the window.
        escalations: usize,
        /// `plugin_max_restarts`.
        limit: usize,
        /// `plugin_restart_window`.
        window: Duration,
    },
    /// The plugin's dedicated Tokio runtime could not be built.
    #[error("cannot start the plugin's Tokio runtime: {0}")]
    Runtime(#[source] std::io::Error),
    /// The plugin's generation is closed, so the supervisor could not be tied
    /// to it.
    #[error(transparent)]
    Effect(#[from] EffectRegistrationError),
    /// ash-flare refused the request (duplicate task id, unknown task, or the
    /// supervisor already stopped).
    #[error("supervisor: {0}")]
    Supervisor(String),
    /// A request to the supervisor's runtime was cancelled or panicked.
    #[error("supervisor runtime request was cancelled")]
    Cancelled,
}

/// Supervises the long-running tasks of one plugin generation.
///
/// Create it in `apply` with [`PluginSupervisor::start`], then add tasks with
/// [`supervise`](Self::supervise). It belongs to that generation:
///
/// - It runs on a dedicated multi-thread Tokio runtime, so a task that hogs
///   its threads cannot starve another plugin or Cordis's own lifecycle work.
/// - When the generation closes (disposed, restarted, updated, era-swapped,
///   or its dependency vanished) every task stops, its `on_stop` hook runs,
///   and the runtime shuts down before the generation's cleanup completes.
/// - If tasks fail faster than `max_restarts` per `restart_window`, the
///   supervisor *escalates*. With a [`FiberHandle`](cordis_core::FiberHandle)
///   attached to the [`SupervisionLink`], the plugin is restarted through
///   Cordis; without one, the task set is rebuilt in place. Either way the
///   plugin-level budget applies, and once it is exhausted the plugin is
///   parked `Failed` (attached) or left with its tasks stopped (unattached).
#[derive(Clone)]
pub struct PluginSupervisor {
    inner: Arc<Inner>,
}

struct Inner {
    name: String,
    link: SupervisionLink,
    generation: u64,
    config: SupervisionConfig,
    logger: Logger,
    rt: tokio::runtime::Handle,
    runtime: Mutex<Option<tokio::runtime::Runtime>>,
    handle: Mutex<SupervisorHandle<TaskWorker>>,
    tasks: Mutex<Vec<Task>>,
    /// Set before an intentional stop, so the escalation watcher stays quiet.
    stopping: AtomicBool,
    /// Registered runtime pulse; dropped (deregistered) on stop.
    pulse: Mutex<Option<PulseGuard>>,
}

fn spec(name: &str, config: &SupervisionConfig) -> SupervisorSpec<TaskWorker> {
    SupervisorSpec::new(name.to_owned())
        .with_restart_strategy(config.strategy)
        .with_restart_intensity(RestartIntensity::new(
            config.max_restarts,
            config.restart_window.as_secs().max(1),
        ))
        .with_restart_backoff(RestartBackoff::exponential(
            config.backoff_initial,
            config.backoff_max,
        ))
        .with_shutdown_timeout(config.shutdown_timeout)
}

impl PluginSupervisor {
    /// Start a supervisor owned by `ctx`'s current generation.
    ///
    /// Call it from the plugin's `apply`. It reads its settings from `link`,
    /// which should live in the plugin's prepared input so it survives
    /// restarts.
    ///
    /// # Errors
    ///
    /// [`SupervisorError::BudgetExhausted`] when the plugin escalated more
    /// than `plugin_max_restarts` times within `plugin_restart_window` —
    /// return it from `apply` to park the Fiber `Failed`;
    /// [`SupervisorError::Runtime`] when the runtime cannot be built;
    /// [`SupervisorError::Effect`] when `ctx`'s generation is closed.
    pub async fn start(ctx: &Context, link: &SupervisionLink) -> Result<Self, SupervisorError> {
        let logger = ctx.logger();
        let name = logger.name().to_owned();
        let config = link.config().clone();

        let generation = link
            .admit()
            .map_err(|escalations| SupervisorError::BudgetExhausted {
                plugin: name.clone(),
                escalations,
                limit: config.plugin_max_restarts,
                window: config.plugin_restart_window,
            })?;

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(config.worker_threads.max(1))
            .thread_name(format!("cordis-sup-{name}"))
            .enable_all()
            .build()
            .map_err(SupervisorError::Runtime)?;
        let rt = runtime.handle().clone();
        let handle = {
            let _entered = runtime.enter();
            SupervisorHandle::start(spec(&name, &config))
        };

        let inner = Arc::new(Inner {
            name,
            link: link.clone(),
            generation,
            config,
            logger,
            rt,
            runtime: Mutex::new(Some(runtime)),
            handle: Mutex::new(handle),
            tasks: Mutex::new(Vec::new()),
            stopping: AtomicBool::new(false),
            pulse: Mutex::new(None),
        });
        if let Some(health) = link.health() {
            let pulse = health.register(&inner.name);
            pulse.spawn(&inner.rt);
            *inner.pulse.lock() = Some(pulse);
        }

        let owned = Arc::clone(&inner);
        if let Err(error) = ctx.effect(move || async move { owned.stop().await }) {
            // Not registered, so nothing else would stop it.
            inner.stop().await;
            return Err(error.into());
        }
        arm(&inner);
        Ok(Self { inner })
    }

    /// Start `task` under this supervisor.
    ///
    /// # Errors
    ///
    /// [`SupervisorError::Supervisor`] when a task with the same id is already
    /// running or the supervisor has stopped.
    pub async fn supervise(&self, task: Task) -> Result<(), SupervisorError> {
        start_task(&self.inner, &task).await?;
        self.inner.tasks.lock().push(task);
        Ok(())
    }

    /// Stop the task `id`, running its `on_stop` hook. It is not restarted,
    /// and an in-place rebuild will not revive it.
    ///
    /// # Errors
    ///
    /// [`SupervisorError::Supervisor`] when no such task is running or the
    /// supervisor has stopped.
    pub async fn stop_task(&self, id: &str) -> Result<(), SupervisorError> {
        self.inner.tasks.lock().retain(|task| task.id != id);
        let handle = self.inner.handle.lock().clone();
        let id = id.to_owned();
        on_rt(
            &self.inner.rt,
            async move { handle.terminate_child(&id).await },
        )
        .await?
        .map_err(|error| SupervisorError::Supervisor(error.to_string()))
    }

    /// Ids of the tasks currently running.
    ///
    /// # Errors
    ///
    /// [`SupervisorError::Supervisor`] when the supervisor has stopped.
    pub async fn tasks(&self) -> Result<Vec<String>, SupervisorError> {
        let handle = self.inner.handle.lock().clone();
        on_rt(&self.inner.rt, async move { handle.which_children().await })
            .await?
            .map(|children| children.into_iter().map(|child| child.id).collect())
            .map_err(|error| SupervisorError::Supervisor(error.to_string()))
    }

    /// The supervisor's name: its plugin's logger channel.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.inner.name
    }

    /// Which supervisor generation of this link this is (1 for the first).
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.inner.generation
    }

    /// The link this supervisor reports escalations to.
    #[must_use]
    pub fn link(&self) -> &SupervisionLink {
        &self.inner.link
    }
}

/// Run `work` on the plugin runtime and await it from wherever we are.
async fn on_rt<F>(rt: &tokio::runtime::Handle, work: F) -> Result<F::Output, SupervisorError>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    rt.spawn(work).await.map_err(|_| SupervisorError::Cancelled)
}

async fn start_task(inner: &Arc<Inner>, task: &Task) -> Result<(), SupervisorError> {
    let handle = inner.handle.lock().clone();
    let factory = TaskWorker::factory(task);
    let (id, policy) = (task.id.clone(), task.policy);
    on_rt(&inner.rt, async move {
        handle.start_child_with_signal(id, factory, policy).await
    })
    .await?
    .map(|_id| ())
    .map_err(|error| SupervisorError::Supervisor(error.to_string()))
}

/// Watch the current ash-flare supervisor: it only stops on its own when its
/// restart intensity was exceeded, which is an escalation.
fn arm(inner: &Arc<Inner>) {
    let watcher = Arc::clone(inner);
    let handle = inner.handle.lock().clone();
    inner.rt.spawn(async move {
        handle.wait_stopped().await;
        if watcher.stopping.load(Ordering::Acquire) {
            return;
        }
        match watcher.link.escalate(watcher.generation) {
            Escalated::ToWatcher => watcher.logger.warn(format_args!(
                "supervisor `{}`: tasks exceeded their restart budget; restarting the plugin",
                watcher.name
            )),
            Escalated::Unattached => rebuild(&watcher).await,
        }
    });
}

/// Unattached escalation: start a fresh ash-flare supervisor with the same
/// tasks, unless the plugin-level budget is exhausted.
async fn rebuild(inner: &Arc<Inner>) {
    if let Some(escalations) = inner.link.exhausted() {
        inner.logger.error(format_args!(
            "supervisor `{}`: escalated {escalations} times within {:?} (limit {}); \
             tasks stay stopped. Attach the FiberHandle to the SupervisionLink so \
             Cordis can park the plugin Failed instead",
            inner.name, inner.config.plugin_restart_window, inner.config.plugin_max_restarts
        ));
        return;
    }
    inner.logger.warn(format_args!(
        "supervisor `{}`: tasks exceeded their restart budget; rebuilding them in place \
         (no FiberHandle attached)",
        inner.name
    ));
    let fresh = SupervisorHandle::start(spec(&inner.name, &inner.config));
    *inner.handle.lock() = fresh.clone();
    if inner.stopping.load(Ordering::Acquire) {
        // stop() raced the rebuild and may have shut down the old handle.
        let _stopped = fresh.shutdown().await;
        return;
    }
    let tasks = inner.tasks.lock().clone();
    for task in &tasks {
        let factory = TaskWorker::factory(task);
        if let Err(error) = fresh
            .start_child_with_signal(task.id.clone(), factory, task.policy)
            .await
        {
            inner.logger.error(format_args!(
                "supervisor `{}`: could not restart task `{}`: {error}",
                inner.name, task.id
            ));
        }
    }
    arm(inner);
}

impl Inner {
    /// Stop every task (waiting for their `on_stop` hooks), then the runtime.
    async fn stop(&self) {
        self.stopping.store(true, Ordering::Release);
        // An intentionally stopped runtime is not a stalled one.
        drop(self.pulse.lock().take());
        let handle = self.handle.lock().clone();
        // Errs only if the supervisor already stopped (it escalated).
        let _stopped = on_rt(&self.rt, async move { handle.shutdown().await }).await;

        let runtime = self.runtime.lock().take();
        if let Some(runtime) = runtime {
            // A runtime must not be dropped or blocked on from an async
            // context; a blocking-pool thread is always safe.
            let grace = self.config.shutdown_timeout;
            let _joined =
                tokio::task::spawn_blocking(move || runtime.shutdown_timeout(grace)).await;
        }
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        // Only reachable if stop() never ran; shutdown_background never blocks,
        // so it is safe from any context.
        if let Some(runtime) = self.runtime.get_mut().take() {
            runtime.shutdown_background();
        }
    }
}
