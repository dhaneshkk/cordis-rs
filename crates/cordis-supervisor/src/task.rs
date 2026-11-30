//! Supervised tasks: closures adapted to ash-flare workers.

use ash_flare::{RestartPolicy, ShutdownSignal, Worker};
use async_trait::async_trait;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Error a task returns to report failure; the task is then restarted
/// according to its [`RestartPolicy`].
pub type TaskError = Box<dyn std::error::Error + Send + Sync>;

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
type RunFn =
    Arc<dyn Fn(ShutdownSignal, Progress) -> BoxFuture<Result<(), TaskError>> + Send + Sync>;
type StopFn = Arc<dyn Fn() -> BoxFuture<()> + Send + Sync>;

/// A watched task's way of saying "still making progress".
///
/// Call [`beat`](Self::beat) each time the task completes a unit of work (a
/// decoded frame, a polled register, a flushed batch). If no beat arrives
/// within the task's deadline, the task is stopped and restarted as failed.
#[derive(Clone, Debug)]
pub struct Progress {
    origin: Instant,
    /// Milliseconds since `origin` at the last beat.
    last: Arc<AtomicU64>,
}

impl Progress {
    fn new() -> Self {
        Self {
            origin: Instant::now(),
            last: Arc::new(AtomicU64::new(0)),
        }
    }

    fn elapsed_ms(&self) -> u64 {
        u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// Record progress now.
    pub fn beat(&self) {
        self.last.store(self.elapsed_ms(), Ordering::Release);
    }

    /// Time since the last beat (or since the task started).
    #[must_use]
    pub fn since_last(&self) -> Duration {
        Duration::from_millis(
            self.elapsed_ms()
                .saturating_sub(self.last.load(Ordering::Acquire)),
        )
    }
}

/// A long-running unit of work owned by a plugin.
///
/// `run` is called on every (re)start with a fresh [`ShutdownSignal`];
/// select on [`ShutdownSignal::cancelled`] to wind down cooperatively.
/// When the task is stopped, `run`'s future is dropped at its next await
/// point and then the `on_stop` hook runs: put cleanup (flushing, closing
/// connections) there. A panic in `run` is treated like a returned error.
///
/// A task built with [`Task::watched`] must also report [`Progress`]: a task
/// that stops beating for longer than its deadline — stuck on an RTSP read,
/// a lost Modbus reply, an inference call that never returns — is treated as
/// failed and restarted, so a hang becomes a visible, budgeted failure
/// instead of a camera that silently goes dark.
///
/// A `Task` is cheap to clone: the supervisor keeps a copy so it can rebuild
/// the task set after an escalation when no `FiberHandle` is attached.
#[derive(Clone)]
pub struct Task {
    pub(crate) id: String,
    pub(crate) policy: RestartPolicy,
    pub(crate) run: RunFn,
    pub(crate) on_stop: Option<StopFn>,
    pub(crate) deadline: Option<Duration>,
}

impl Task {
    /// A [`RestartPolicy::Permanent`] task named `id`, unique within its
    /// plugin.
    pub fn new<F, Fut>(id: impl Into<String>, run: F) -> Self
    where
        F: Fn(ShutdownSignal) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), TaskError>> + Send + 'static,
    {
        Self {
            id: id.into(),
            policy: RestartPolicy::Permanent,
            run: Arc::new(move |signal, _progress| Box::pin(run(signal))),
            on_stop: None,
            deadline: None,
        }
    }

    /// A [`RestartPolicy::Permanent`] task that must call
    /// [`Progress::beat`] at least once per `deadline`, or be restarted as
    /// stalled.
    ///
    /// The deadline is enforced by a watchdog on the plugin's runtime. It
    /// catches a task stuck at an `.await`; a task that blocks its thread
    /// without awaiting cannot be preempted — its supervisor's runtime pulse
    /// then goes stale, which [`HealthRegistry`](crate::HealthRegistry) and
    /// the `cordis-daemon` heartbeat turn into a process restart.
    pub fn watched<F, Fut>(id: impl Into<String>, deadline: Duration, run: F) -> Self
    where
        F: Fn(ShutdownSignal, Progress) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), TaskError>> + Send + 'static,
    {
        Self {
            id: id.into(),
            policy: RestartPolicy::Permanent,
            run: Arc::new(move |signal, progress| Box::pin(run(signal, progress))),
            on_stop: None,
            deadline: Some(deadline),
        }
    }

    /// When the task is restarted: `Permanent` (always), `Transient` (only
    /// after a failure) or `Temporary` (never).
    #[must_use]
    pub fn policy(mut self, policy: RestartPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Cleanup run after every stop of the task, whether it finished,
    /// failed, panicked, stalled, or was asked to stop. Keep it within the
    /// plugin's `shutdown_timeout`.
    #[must_use]
    pub fn on_stop<F, Fut>(mut self, on_stop: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.on_stop = Some(Arc::new(move || Box::pin(on_stop())));
        self
    }

    /// The task's id.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The progress deadline, for a task built with [`Task::watched`].
    #[must_use]
    pub fn deadline(&self) -> Option<Duration> {
        self.deadline
    }
}

impl fmt::Debug for Task {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Task")
            .field("id", &self.id)
            .field("policy", &self.policy)
            .field("deadline", &self.deadline)
            .field("on_stop", &self.on_stop.is_some())
            .finish_non_exhaustive()
    }
}

/// A task failure, as reported to ash-flare.
#[derive(Debug)]
pub struct TaskFailure(String);

impl fmt::Display for TaskFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for TaskFailure {}

/// The one worker type every plugin supervisor runs.
pub struct TaskWorker {
    id: String,
    run: RunFn,
    on_stop: Option<StopFn>,
    deadline: Option<Duration>,
    signal: ShutdownSignal,
}

impl TaskWorker {
    pub(crate) fn factory(task: &Task) -> impl Fn(ShutdownSignal) -> Self + Send + Sync + 'static {
        let run = Arc::clone(&task.run);
        let on_stop = task.on_stop.clone();
        let (id, deadline) = (task.id.clone(), task.deadline);
        move |signal| Self {
            id: id.clone(),
            run: Arc::clone(&run),
            on_stop: on_stop.clone(),
            deadline,
            signal,
        }
    }
}

/// Aborts the watched task when the worker's `run` future is dropped (the
/// supervisor stopping it), so the spawned body never outlives its worker.
struct AbortOnDrop(tokio::task::JoinHandle<Result<(), TaskError>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[async_trait]
impl Worker for TaskWorker {
    type Error = TaskFailure;

    async fn run(&mut self) -> Result<(), Self::Error> {
        let progress = Progress::new();
        let body = (self.run)(self.signal.clone(), progress.clone());
        let Some(deadline) = self.deadline else {
            return body.await.map_err(|error| TaskFailure(error.to_string()));
        };

        // Run the body as its own task so the watchdog keeps getting polled
        // even while the body sits at an await that never resolves.
        let mut body = AbortOnDrop(tokio::spawn(body));
        let check = (deadline / 4).clamp(Duration::from_millis(5), Duration::from_secs(1));
        loop {
            tokio::select! {
                joined = &mut body.0 => {
                    return match joined {
                        Ok(result) => result.map_err(|error| TaskFailure(error.to_string())),
                        Err(join) if join.is_panic() => {
                            Err(TaskFailure(format!("task `{}` panicked", self.id)))
                        }
                        Err(_) => Err(TaskFailure(format!("task `{}` was cancelled", self.id))),
                    };
                }
                () = tokio::time::sleep(check) => {
                    let quiet = progress.since_last();
                    if quiet > deadline {
                        body.0.abort();
                        return Err(TaskFailure(format!(
                            "task `{}` stalled: no progress for {quiet:?} (deadline {deadline:?})",
                            self.id
                        )));
                    }
                }
            }
        }
    }

    async fn shutdown(&mut self) -> Result<(), Self::Error> {
        if let Some(on_stop) = &self.on_stop {
            on_stop().await;
        }
        Ok(())
    }
}
