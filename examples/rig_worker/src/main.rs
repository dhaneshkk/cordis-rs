//! rig_worker — a supervised camera-zone worker for `cordis-daemon`.
//!
//! Two plugins, each with its own supervisor and Tokio runtime:
//!
//! - `zone-a` decodes frames; its decoder task fails every 7th frame and is
//!   restarted by its supervisor (task level).
//! - `zone-b` runs cleanly.
//!
//! The worker exits when the daemon closes its stdin, disposing plugins in
//! reverse boot order. Pass `--abort-after-ms <n>` to simulate a native crash
//! (`std::process::abort`, as a segfault in inference code would) so the
//! daemon's crash restart can be seen:
//!
//! ```sh
//! cargo build -p rig_worker -p cordis-daemon
//! target/debug/cordis-daemon --max-crashes 3 -- target/debug/rig_worker --abort-after-ms 1500
//! ```

use cordis_core::{BoxError, Context, Plugin, PreparedPlugin};
use cordis_daemon::{EXIT_QUIT, worker};
use cordis_supervisor::{
    InvalidSupervisionConfig, PluginSupervisor, SupervisionConfig, SupervisionLink,
    SupervisorError, Task, tokio,
};
use examples_common::{Roster, section};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

struct CameraZone;

struct ZoneInput {
    fail_every: u64,
    supervision: SupervisionLink,
}

impl Plugin for CameraZone {
    type Config = Value;
    type Input = ZoneInput;
    type PrepareError = InvalidSupervisionConfig;
    type ApplyError = SupervisorError;

    fn prepare(&self, config: Value) -> Result<ZoneInput, InvalidSupervisionConfig> {
        Ok(ZoneInput {
            fail_every: config["fail_every"].as_u64().unwrap_or(0),
            supervision: SupervisionLink::new(SupervisionConfig::from_json(
                &config["supervision"],
            )?),
        })
    }

    async fn apply(&self, ctx: Context, input: &ZoneInput) -> Result<(), SupervisorError> {
        let logger = ctx.logger();
        let supervisor = PluginSupervisor::start(&ctx, &input.supervision).await?;
        let frames = Arc::new(AtomicU64::new(0));
        let fail_every = input.fail_every;
        supervisor
            .supervise(
                Task::new("decoder", move |signal| {
                    let (frames, logger) = (Arc::clone(&frames), logger.clone());
                    async move {
                        loop {
                            tokio::select! {
                                () = signal.cancelled() => return Ok(()),
                                () = tokio::time::sleep(Duration::from_millis(100)) => {
                                    let n = frames.fetch_add(1, Ordering::SeqCst) + 1;
                                    if fail_every > 0 && n % fail_every == 0 {
                                        return Err(format!("corrupt frame {n}").into());
                                    }
                                    if n % 10 == 0 {
                                        logger.info(format_args!("decoded {n} frames"));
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

async fn spawn_zone(ctx: &Context, config: Value) -> Result<cordis_core::FiberHandle, BoxError> {
    let input = CameraZone.prepare(config)?;
    let link = input.supervision.clone();
    let handle = ctx
        .spawn(PreparedPlugin::from_input(CameraZone, input))
        .await?;
    let _watcher = link.attach(handle.clone());
    Ok(handle)
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let abort_after = std::env::args()
        .skip_while(|arg| arg != "--abort-after-ms")
        .nth(1)
        .and_then(|ms| ms.parse::<u64>().ok());

    let ctx = Context::new();
    let mut roster = Roster::new();
    section("boot: two supervised camera zones");
    let supervision = json!({ "max_restarts": 3, "restart_window_secs": 5, "worker_threads": 1 });
    roster.push(
        spawn_zone(
            &ctx,
            json!({ "fail_every": 7, "supervision": supervision.clone() }),
        )
        .await?,
    );
    roster.push(spawn_zone(&ctx, json!({ "supervision": supervision })).await?);
    roster.report().await;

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
