# cordis-supervisor

Erlang/OTP-style supervision of plugin tasks for the Cordis v3 runtime, built
on [ash-flare](https://github.com/dhaneshkk/ash-flare). This is the v3 port of
the 0.6 `feat/cordis-supervisor` branch.

Cordis decides *when* a plugin runs. This crate keeps the plugin's background
work alive *while* it runs.

```text
consumer ── FiberHandle ── SupervisionLink::attach   (watcher: restart on escalation)
                                  ▲
plugin generation                 │ escalation
└─ PluginSupervisor ──────────────┘   own Tokio runtime, own budget
   ├─ Task "decoder"   restarted on error or panic, with backoff
   └─ Task "uploader"
```

## Behaviour

| Event | What happens |
| --- | --- |
| A task returns an error or panics | Restarted after exponential backoff (`Permanent` / `Transient` policy). Its `on_stop` hook runs first. |
| Tasks fail faster than `max_restarts` per `restart_window` | The supervisor **escalates**. Attached: the watcher calls `FiberHandle::restart`, Cordis re-applies the plugin, a fresh supervisor starts. Unattached: the task set is rebuilt in place. |
| More than `plugin_max_restarts` escalations per `plugin_restart_window` | Attached: `PluginSupervisor::start` returns `BudgetExhausted`, so the Fiber parks `Failed`. Unattached: tasks stay stopped and an error is logged. `SupervisionLink::reset_budget` clears it early. |
| The generation closes (dispose, restart, update, era swap, lost dependency) | Every task stops, `on_stop` runs, and the plugin's runtime shuts down before the generation's cleanup completes. |
| One plugin busy-loops or blocks its threads | Only its own runtime starves; other plugins and Cordis lifecycle work keep running. |
| A `Task::watched` task stops calling `progress.beat()` for longer than its deadline | Stopped and restarted as failed (`stalled: no progress for …`), counted like any other failure. |
| Every thread of a plugin's runtime is blocked (no await, so nothing can preempt it) | Its pulse in the `HealthRegistry` goes stale; the worker's daemon heartbeat stops and `cordis-daemon --watchdog-ms` restarts the process. |

## What changed from the 0.6 branch

| 0.6 (`feat/cordis-supervisor`) | v3 (this crate) | Why |
| --- | --- | --- |
| `PluginSupervisor::start(&ctx, &config)` (sync) | `PluginSupervisor::start(&ctx, &link).await` | v3 `apply` is async |
| Escalation called `Fiber::restart` from inside | Escalation goes through a `SupervisionLink` to a watcher that owns the `FiberHandle` | ADR 0039: only the consumer controls a Fiber |
| Plugin budget in a process-wide table keyed by fiber uid | Budget lives in the link, inside the prepared input | `restart` re-applies the same committed input, so the budget survives restarts with no global state |
| `supervise`, `stop_task`, `tasks` blocked on futures | All `async`, executed on the plugin's runtime | No blocking inside apply |
| `SupervisionConfig::from_node` (cordis-include YAML) | `SupervisionConfig::from_json` | v3 Loader configs are JSON |
| Swap by renaming a `.so` entry | Use `FiberHandle::era_swap` with a new prepared input | v3 has no dynamic-library loader |
| Escalation always restarted the fiber | Without an attached handle, escalation rebuilds the tasks in place under the same budget | A v3 plugin cannot reach its own handle; Loader-spawned plugins still recover before you attach |

## Configuration

```json
{ "supervision": {
    "strategy": "one_for_one",
    "max_restarts": 5, "restart_window_secs": 10,
    "backoff_initial_ms": 100, "backoff_max_ms": 5000,
    "shutdown_timeout_ms": 2000, "worker_threads": 2,
    "plugin_max_restarts": 3, "plugin_restart_window_secs": 60 } }
```

Unknown keys are rejected to catch typos. Keep `shutdown_timeout_ms` × tasks
well under the daemon's `--grace-ms`.

## Hang detection

```rust
let health = HealthRegistry::new();
let link = SupervisionLink::with_health(config, health.clone());
// in apply:
supervisor.supervise(Task::watched("decoder", Duration::from_secs(1), |signal, progress| async move {
    loop {
        let frame = read_frame().await?;   // a read that never returns trips the deadline
        progress.beat();
        // ...
    }
})).await?;
// in main, after boot (cordis-daemon worker side):
cordis_daemon::worker::start_heartbeat(Duration::from_millis(250), move || {
    health.check(Duration::from_secs(1)).is_healthy()
});
```

A watched task runs as its own Tokio task beside a watchdog, so a task stuck
at an `.await` is caught in-process. A task that blocks its thread cannot be
preempted by anything in-process; that is what the runtime pulse and the
daemon heartbeat are for.

## Caveat: `update` gets a fresh budget

`FiberHandle::update` commits a *new* prepared input, so a new link with an
empty budget, and the old watcher is no longer the link's watcher. Call
`attach` on the new link after an update, or reuse the old link in the new
input.

See `examples/rig_worker` for an end-to-end worker and `cordis-daemon` for the
process supervisor that restarts the whole worker after a native crash.
