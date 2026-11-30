//! End-to-end supervision behaviour against the real Cordis v3 runtime.

use cordis_core::{Context, FiberHandle, FiberState, Plugin, PreparedPlugin};
use cordis_supervisor::{
    PluginSupervisor, SupervisionConfig, SupervisionLink, SupervisorError, Task,
};
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
enum Behaviour {
    /// Fail the first `n` runs, then keep running until stopped.
    FailFirst(usize),
    /// Fail every run immediately.
    AlwaysFail,
    /// Tick a counter every 10 ms until stopped.
    Tick,
    /// Block one runtime thread for `ms` (no await), then tick.
    BlockThenTick(u64),
}

#[derive(Default)]
struct Probe {
    applies: AtomicUsize,
    runs: AtomicUsize,
    ticks: AtomicUsize,
    stopped: AtomicBool,
}

struct TestPlugin {
    name: &'static str,
    behaviour: Behaviour,
    probe: Arc<Probe>,
}

impl Plugin for TestPlugin {
    type Config = SupervisionConfig;
    type Input = SupervisionLink;
    type PrepareError = Infallible;
    type ApplyError = SupervisorError;

    fn name(&self) -> std::borrow::Cow<'_, str> {
        self.name.into()
    }

    fn prepare(&self, config: SupervisionConfig) -> Result<SupervisionLink, Infallible> {
        Ok(SupervisionLink::new(config))
    }

    async fn apply(&self, ctx: Context, link: &SupervisionLink) -> Result<(), SupervisorError> {
        self.probe.applies.fetch_add(1, Ordering::SeqCst);
        let supervisor = PluginSupervisor::start(&ctx, link).await?;
        let (probe, behaviour) = (Arc::clone(&self.probe), self.behaviour);
        let on_stop_probe = Arc::clone(&self.probe);
        supervisor
            .supervise(
                Task::new("work", move |signal| {
                    let probe = Arc::clone(&probe);
                    async move {
                        let run = probe.runs.fetch_add(1, Ordering::SeqCst);
                        match behaviour {
                            Behaviour::AlwaysFail => return Err("boom".into()),
                            Behaviour::FailFirst(n) if run < n => panic!("run {run} panics"),
                            Behaviour::BlockThenTick(ms) => {
                                std::thread::sleep(Duration::from_millis(ms));
                            }
                            _ => {}
                        }
                        loop {
                            tokio::select! {
                                () = signal.cancelled() => return Ok(()),
                                () = tokio::time::sleep(Duration::from_millis(10)) => {
                                    probe.ticks.fetch_add(1, Ordering::SeqCst);
                                }
                            }
                        }
                    }
                })
                .on_stop(move || {
                    let probe = Arc::clone(&on_stop_probe);
                    async move { probe.stopped.store(true, Ordering::SeqCst) }
                }),
            )
            .await
    }
}

fn fast(plugin_max_restarts: usize) -> SupervisionConfig {
    SupervisionConfig {
        max_restarts: 1,
        restart_window: Duration::from_secs(5),
        backoff_initial: Duration::from_millis(5),
        backoff_max: Duration::from_millis(20),
        shutdown_timeout: Duration::from_millis(500),
        worker_threads: 1,
        plugin_max_restarts,
        ..SupervisionConfig::default()
    }
}

async fn spawn(
    ctx: &Context,
    name: &'static str,
    behaviour: Behaviour,
    config: SupervisionConfig,
) -> (FiberHandle, SupervisionLink, Arc<Probe>) {
    let probe = Arc::new(Probe::default());
    let plugin = TestPlugin {
        name,
        behaviour,
        probe: Arc::clone(&probe),
    };
    let link = plugin.prepare(config).unwrap();
    let handle = ctx
        .spawn(PreparedPlugin::from_input(plugin, link.clone()))
        .await
        .expect("initial apply");
    (handle, link, probe)
}

async fn eventually(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn panicking_task_is_restarted_within_its_budget() {
    let ctx = Context::new();
    let config = SupervisionConfig {
        max_restarts: 5,
        ..fast(3)
    };
    let (handle, link, probe) = spawn(&ctx, "flaky", Behaviour::FailFirst(2), config).await;

    eventually("task ticks after two panics", || {
        probe.ticks.load(Ordering::SeqCst) > 3
    })
    .await;
    assert_eq!(probe.runs.load(Ordering::SeqCst), 3);
    assert_eq!(
        probe.applies.load(Ordering::SeqCst),
        1,
        "no plugin-level restart"
    );
    assert_eq!(link.escalations(), 0);
    assert_eq!(handle.state(), FiberState::Active);
    handle.dispose().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attached_escalation_restarts_the_fiber_then_parks_it_failed() {
    let ctx = Context::new();
    let (handle, link, probe) = spawn(&ctx, "doomed", Behaviour::AlwaysFail, fast(1)).await;
    let watcher = link.attach(handle.clone());
    assert!(link.is_attached());

    handle
        .wait_state(FiberState::Failed, Duration::from_secs(15))
        .await
        .expect("plugin parked Failed after exhausting its budget");
    // gen 1 escalates → restart → gen 2 escalates → restart → budget refuses.
    assert_eq!(probe.applies.load(Ordering::SeqCst), 3);
    assert_eq!(link.escalations(), 2);

    // Resetting the budget lets an operator bring it back.
    link.reset_budget();
    let _ = handle.restart().await;
    assert!(probe.applies.load(Ordering::SeqCst) >= 4);

    handle.dispose().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), watcher)
        .await
        .expect("watcher ends once the Fiber is disposed")
        .unwrap();
    assert!(!link.is_attached());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unattached_escalation_rebuilds_in_place_under_the_same_budget() {
    let ctx = Context::new();
    let (handle, link, probe) = spawn(&ctx, "orphan", Behaviour::AlwaysFail, fast(1)).await;

    eventually("two escalations", || link.escalations() == 2).await;
    let runs_after = probe.runs.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        probe.runs.load(Ordering::SeqCst),
        runs_after,
        "tasks stay stopped once the budget is exhausted"
    );
    assert_eq!(probe.applies.load(Ordering::SeqCst), 1, "never re-applied");
    // Two ash-flare supervisors, each allowed 1 restart: 2 runs apiece.
    assert_eq!(runs_after, 4);
    assert_eq!(handle.state(), FiberState::Active);
    handle.dispose().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dispose_stops_tasks_and_runs_on_stop_before_the_barrier() {
    let ctx = Context::new();
    let (handle, _link, probe) = spawn(&ctx, "ticker", Behaviour::Tick, fast(3)).await;
    eventually("ticking", || probe.ticks.load(Ordering::SeqCst) > 2).await;

    handle.dispose().await.unwrap();
    assert!(
        probe.stopped.load(Ordering::SeqCst),
        "on_stop ran before dispose returned"
    );
    let ticks = probe.ticks.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        probe.ticks.load(Ordering::SeqCst),
        ticks,
        "no ticks after dispose"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocked_plugin_runtime_does_not_starve_another_plugin() {
    let ctx = Context::new();
    let (hog, _l1, hog_probe) = spawn(&ctx, "hog", Behaviour::BlockThenTick(1_500), fast(3)).await;
    let (ticker, _l2, probe) = spawn(&ctx, "ticker", Behaviour::Tick, fast(3)).await;

    eventually("hog is blocking its only thread", || {
        hog_probe.runs.load(Ordering::SeqCst) == 1
    })
    .await;
    let start = probe.ticks.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        probe.ticks.load(Ordering::SeqCst) >= start + 10,
        "ticker kept running on its own runtime while the hog blocked"
    );
    assert_eq!(
        hog_probe.ticks.load(Ordering::SeqCst),
        0,
        "hog still blocked"
    );

    ticker.dispose().await.unwrap();
    hog.dispose().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_keeps_the_link_and_its_budget() {
    let ctx = Context::new();
    let (handle, link, probe) = spawn(&ctx, "steady", Behaviour::Tick, fast(3)).await;
    handle.restart().await.unwrap();
    handle.restart().await.unwrap();
    assert_eq!(probe.applies.load(Ordering::SeqCst), 3);
    assert_eq!(
        link.escalations(),
        0,
        "operator restarts are not escalations"
    );
    assert_eq!(handle.state(), FiberState::Active);
    handle.dispose().await.unwrap();
}
