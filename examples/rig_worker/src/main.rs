//! rig_worker — a supervised camera-zone worker for `cordis-daemon`.
//!
//! Two plugins, each with its own supervisor and Tokio runtime:
//!
//! - `zone-a` decodes frames; its decoder fails every `fail_every`th frame and
//!   is restarted by its supervisor (task level). Every `alarm_every`th frame
//!   raises an alarm through a durable [`CommitLog`], so an alarm raised
//!   before a crash is reported as *already sent* after the restart.
//! - `zone-b` runs cleanly.
//!
//! Decoders are [`Task::watched`]: one that stops making progress is restarted.
//! Each runtime pulses into a [`HealthRegistry`]; the worker heartbeats the
//! daemon only while every pulse is fresh, so a wedged runtime gets the whole
//! process restarted by `cordis-daemon --watchdog-ms`.
//!
//! Config is a JSON file (`--config <path>`, or the path the daemon passes in
//! `CORDIS_DAEMON_CONFIG`). Invalid JSON exits 53, which makes the daemon
//! fall back to the last config that booted:
//!
//! ```sh
//! cargo build -p rig_worker -p cordis-daemon
//! echo '{"alarm_every": 5}' > rig.json
//! # crash restarts + alarm dedup across them
//! target/debug/cordis-daemon --max-crashes 3 --config rig.json -- \
//!     target/debug/rig_worker --config rig.json --abort-after-ms 1500
//! # wedged runtime → heartbeat stops → killed as hung
//! target/debug/cordis-daemon --watchdog-ms 1500 -- target/debug/rig_worker --hang-after-ms 1000
//! ```

use cordis_commit::{CommitLog, CommitOptions, Committed};
use cordis_core::{BoxError, Context, Plugin, PreparedPlugin};
use cordis_daemon::{EXIT_BOOT_FAILURE, EXIT_QUIT, worker};
use cordis_supervisor::{
    HealthRegistry, InvalidSupervisionConfig, PluginSupervisor, SupervisionConfig, SupervisionLink,
    SupervisorError, Task, tokio,
};
use examples_common::{Roster, section};
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

struct CameraZone;

struct ZoneInput {
    zone: String,
    fail_every: u64,
    alarm_every: u64,
    hang_after: Option<Duration>,
    alarms: CommitLog,
    supervision: SupervisionLink,
}

impl Plugin for CameraZone {
    type Config = (Value, CommitLog, HealthRegistry);
    type Input = ZoneInput;
    type PrepareError = InvalidSupervisionConfig;
    type ApplyError = SupervisorError;

    fn prepare(
        &self,
        (config, alarms, health): Self::Config,
    ) -> Result<ZoneInput, InvalidSupervisionConfig> {
        let supervision = SupervisionConfig::from_json(&config["supervision"])?;
        Ok(ZoneInput {
            zone: config["zone"].as_str().unwrap_or("zone").to_owned(),
            fail_every: config["fail_every"].as_u64().unwrap_or(0),
            alarm_every: config["alarm_every"].as_u64().unwrap_or(0),
            hang_after: config["hang_after_ms"].as_u64().map(Duration::from_millis),
            alarms,
            supervision: SupervisionLink::with_health(supervision, health),
        })
    }

    async fn apply(&self, ctx: Context, input: &ZoneInput) -> Result<(), SupervisorError> {
        let supervisor = PluginSupervisor::start(&ctx, &input.supervision).await?;
        let frames = Arc::new(AtomicU64::new(0));
        let (zone, fail_every, alarm_every, hang_after, alarms) = (
            input.zone.clone(),
            input.fail_every,
            input.alarm_every,
            input.hang_after,
            input.alarms.clone(),
        );
        let started = std::time::Instant::now();
        supervisor
            .supervise(
                Task::watched("decoder", Duration::from_secs(1), move |signal, progress| {
                    let (frames, zone, alarms) =
                        (Arc::clone(&frames), zone.clone(), alarms.clone());
                    async move {
                        loop {
                            tokio::select! {
                                () = signal.cancelled() => return Ok(()),
                                () = tokio::time::sleep(Duration::from_millis(100)) => {
                                    if hang_after.is_some_and(|after| started.elapsed() > after) {
                                        println!("rig_worker: {zone} wedges its runtime thread");
                                        loop { std::thread::sleep(Duration::from_secs(60)); }
                                    }
                                    let n = frames.fetch_add(1, Ordering::SeqCst) + 1;
                                    progress.beat();
                                    if alarm_every > 0 && n % alarm_every == 0 {
                                        raise_alarm(&alarms, &zone, n).await;
                                    }
                                    if fail_every > 0 && n % fail_every == 0 {
                                        return Err(format!("corrupt frame {n}").into());
                                    }
                                }
                            }
                        }
                    }
                })
                .on_stop(|| async { /* flush the evidence buffer here */ }),
            )
            .await
    }
}

async fn raise_alarm(alarms: &CommitLog, zone: &str, frame: u64) {
    let key = format!("{zone}/frame-{frame}");
    let outcome = alarms
        .commit_external(key.clone(), |attempt| async move {
            // Send to the control room here, carrying `attempt.key`.
            let resumed = if attempt.resumed {
                " (resumed: receiver dedups by key)"
            } else {
                ""
            };
            println!("rig_worker: ALARM sent {}{resumed}", attempt.key);
            Ok::<_, std::io::Error>(())
        })
        .await;
    match outcome {
        Ok(Committed::AlreadyDone) => println!("rig_worker: alarm {key} already sent; skipped"),
        Ok(_) => {}
        Err(error) => eprintln!("rig_worker: alarm {key} failed: {error}"),
    }
}

async fn spawn_zone(
    ctx: &Context,
    config: Value,
    alarms: &CommitLog,
    health: &HealthRegistry,
) -> Result<cordis_core::FiberHandle, BoxError> {
    let input = CameraZone.prepare((config, alarms.clone(), health.clone()))?;
    let link = input.supervision.clone();
    let handle = ctx
        .spawn(PreparedPlugin::from_input(CameraZone, input))
        .await?;
    let _watcher = link.attach(handle.clone());
    Ok(handle)
}

fn flag(name: &str) -> Option<String> {
    std::env::args().skip_while(|arg| arg != name).nth(1)
}

/// The config the daemon points at (last-good after a rejection), else
/// `--config`, else defaults. Unparseable JSON is a boot failure.
fn load_config() -> Value {
    let Some(path) = worker::config_path().or_else(|| flag("--config").map(PathBuf::from)) else {
        return json!({});
    };
    match std::fs::read_to_string(&path).map(|text| serde_json::from_str::<Value>(&text)) {
        Ok(Ok(config)) => config,
        Ok(Err(error)) => {
            eprintln!("rig_worker: invalid config {}: {error}", path.display());
            std::process::exit(EXIT_BOOT_FAILURE);
        }
        Err(error) => {
            eprintln!("rig_worker: cannot read config {}: {error}", path.display());
            std::process::exit(EXIT_BOOT_FAILURE);
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let abort_after = flag("--abort-after-ms").and_then(|ms| ms.parse::<u64>().ok());
    let hang_after = flag("--hang-after-ms").and_then(|ms| ms.parse::<u64>().ok());
    let config = load_config();
    let state_dir = flag("--state-dir").map_or_else(
        || std::env::temp_dir().join("rig_worker-state"),
        PathBuf::from,
    );
    let alarms = CommitLog::open(state_dir.join("alarms.log"), CommitOptions::default())?;
    if !alarms.recovery().pending.is_empty() {
        println!(
            "rig_worker: alarms interrupted by the last crash: {:?}",
            alarms.recovery().pending
        );
    }

    let ctx = Context::new();
    let health = HealthRegistry::new();
    let mut roster = Roster::new();
    section("boot: two supervised camera zones");
    let supervision = json!({ "max_restarts": 3, "restart_window_secs": 5, "worker_threads": 1 });
    let alarm_every = config["alarm_every"].as_u64().unwrap_or(5);
    let zone_a = json!({
        "zone": "zone-a", "fail_every": 7, "alarm_every": alarm_every,
        "hang_after_ms": hang_after, "supervision": supervision.clone(),
    });
    roster.push(spawn_zone(&ctx, zone_a, &alarms, &health).await?);
    let zone_b = json!({ "zone": "zone-b", "supervision": supervision });
    roster.push(spawn_zone(&ctx, zone_b, &alarms, &health).await?);
    roster.report().await;

    // Booted: promote this config, then heartbeat while every runtime pulses.
    worker::ready();
    worker::start_heartbeat(Duration::from_millis(250), move || {
        let report = health.check(Duration::from_secs(1));
        for stalled in &report.stalled {
            eprintln!(
                "rig_worker: runtime of {} stalled for {:?}",
                stalled.plugin, stalled.quiet_for
            );
        }
        report.is_healthy()
    });

    if let Some(ms) = abort_after {
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(ms));
            eprintln!("rig_worker: simulating a native crash (abort)");
            std::process::abort();
        });
    }

    let supervised = worker::under_daemon();
    if supervised {
        worker::daemon_gone().await;
    } else {
        // Headless run (CI examples gate): show a few seconds of work, then stop.
        tokio::time::sleep(Duration::from_secs(3)).await;
    }

    section("teardown: reverse boot order");
    roster.teardown().await;
    if supervised {
        // Tell the daemon this was a deliberate quit, not a crash.
        std::process::exit(EXIT_QUIT);
    }
    Ok(())
}
