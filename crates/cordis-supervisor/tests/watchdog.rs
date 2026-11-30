//! Progress deadlines and runtime pulses.

use cordis_core::{Context, FiberHandle, Plugin, PreparedPlugin};
use cordis_supervisor::{
    HealthRegistry, PluginSupervisor, Progress, ShutdownSignal, SupervisionConfig, SupervisionLink,
    SupervisorError, Task, TaskError,
};
use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

type Body = Arc<
    dyn Fn(
            ShutdownSignal,
            Progress,
            usize,
        ) -> Pin<Box<dyn Future<Output = Result<(), TaskError>> + Send>>
        + Send
        + Sync,
>;

struct Watched {
    deadline: Duration,
    runs: Arc<AtomicUsize>,
    body: Body,
}

impl Plugin for Watched {
    type Config = SupervisionLink;
    type Input = SupervisionLink;
    type PrepareError = Infallible;
    type ApplyError = SupervisorError;

    fn name(&self) -> std::borrow::Cow<'_, str> {
        "watched".into()
    }

    fn prepare(&self, link: SupervisionLink) -> Result<SupervisionLink, Infallible> {
        Ok(link)
    }

    async fn apply(&self, ctx: Context, link: &SupervisionLink) -> Result<(), SupervisorError> {
        let supervisor = PluginSupervisor::start(&ctx, link).await?;
        let (runs, body) = (Arc::clone(&self.runs), Arc::clone(&self.body));
        supervisor
            .supervise(Task::watched(
                "work",
                self.deadline,
                move |signal, progress| {
                    let run = runs.fetch_add(1, Ordering::SeqCst);
                    body(signal, progress, run)
                },
            ))
            .await
    }
}

fn config() -> SupervisionConfig {
    SupervisionConfig {
        max_restarts: 50,
        backoff_initial: Duration::from_millis(5),
        backoff_max: Duration::from_millis(10),
        shutdown_timeout: Duration::from_millis(300),
        worker_threads: 1,
        ..SupervisionConfig::default()
    }
}

async fn spawn(
    ctx: &Context,
    link: SupervisionLink,
    deadline: Duration,
    body: Body,
) -> (FiberHandle, Arc<AtomicUsize>) {
    let runs = Arc::new(AtomicUsize::new(0));
    let plugin = Watched {
        deadline,
        runs: Arc::clone(&runs),
        body,
    };
    let handle = ctx
        .spawn(PreparedPlugin::from_input(plugin, link))
        .await
        .unwrap();
    (handle, runs)
}

async fn eventually(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_stuck_at_an_await_is_restarted_as_stalled() {
    let ctx = Context::new();
    let body: Body = Arc::new(|signal, progress, run| {
        Box::pin(async move {
            progress.beat();
            if run == 0 {
                // A camera read that never returns.
                std::future::pending::<()>().await;
            }
            loop {
                tokio::select! {
                    () = signal.cancelled() => return Ok(()),
                    () = tokio::time::sleep(Duration::from_millis(10)) => progress.beat(),
                }
            }
        })
    });
    let (handle, runs) = spawn(
        &ctx,
        SupervisionLink::new(config()),
        Duration::from_millis(100),
        body,
    )
    .await;
    eventually("restarted after the stall", || {
        runs.load(Ordering::SeqCst) >= 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        runs.load(Ordering::SeqCst),
        2,
        "the healthy second run is left alone"
    );
    handle.dispose().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_beating_task_is_never_restarted() {
    let ctx = Context::new();
    let body: Body = Arc::new(|signal, progress, _| {
        Box::pin(async move {
            loop {
                tokio::select! {
                    () = signal.cancelled() => return Ok(()),
                    () = tokio::time::sleep(Duration::from_millis(20)) => progress.beat(),
                }
            }
        })
    });
    let (handle, runs) = spawn(
        &ctx,
        SupervisionLink::new(config()),
        Duration::from_millis(100),
        body,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    handle.dispose().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panic_inside_a_watched_task_is_still_restarted() {
    let ctx = Context::new();
    let body: Body = Arc::new(|signal, progress, run| {
        Box::pin(async move {
            assert!(run > 0, "first run panics");
            loop {
                tokio::select! {
                    () = signal.cancelled() => return Ok(()),
                    () = tokio::time::sleep(Duration::from_millis(10)) => progress.beat(),
                }
            }
        })
    });
    let (handle, runs) = spawn(
        &ctx,
        SupervisionLink::new(config()),
        Duration::from_secs(5),
        body,
    )
    .await;
    eventually("restarted after the panic", || {
        runs.load(Ordering::SeqCst) >= 2
    })
    .await;
    handle.dispose().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wedged_runtime_shows_as_stalled_in_the_health_registry() {
    let ctx = Context::new();
    let health = HealthRegistry::new();
    let body: Body = Arc::new(|signal, progress, run| {
        Box::pin(async move {
            if run == 0 {
                // Blocks the plugin's only runtime thread: no await, no
                // preemption, the task watchdog cannot run either.
                std::thread::sleep(Duration::from_millis(1_500));
            }
            loop {
                tokio::select! {
                    () = signal.cancelled() => return Ok(()),
                    () = tokio::time::sleep(Duration::from_millis(10)) => progress.beat(),
                }
            }
        })
    });
    let link = SupervisionLink::with_health(config(), health.clone());
    let (handle, _runs) = spawn(&ctx, link, Duration::from_secs(30), body).await;
    assert_eq!(health.check(Duration::from_millis(500)).runtimes, 1);

    eventually("pulse goes stale", || {
        !health.check(Duration::from_millis(500)).is_healthy()
    })
    .await;
    let report = health.check(Duration::from_millis(500));
    assert_eq!(report.stalled[0].plugin, "watched");

    eventually("pulse recovers once unblocked", || {
        health.check(Duration::from_millis(500)).is_healthy()
    })
    .await;
    handle.dispose().await.unwrap();
    assert_eq!(
        health.check(Duration::ZERO).runtimes,
        0,
        "deregistered on dispose"
    );
}
