# cordis-daemon

Crash-restarting process supervisor for Cordis v3 worker binaries.

`cordis-supervisor` keeps tasks alive *inside* a worker. It cannot help when
the worker process itself dies: a segfault in native inference code (ONNX,
MNN), an `abort` from a panic crossing an FFI boundary, or an OOM kill. The
0.6 `cordis run` daemon did not restart those (it restarted only on exit 51),
and v3 has no daemon at all. This crate fixes both.

```sh
cordis-daemon --max-crashes 5 --window-secs 60 -- ./rig_worker --config rig.json
```

| Worker exit | Daemon |
| --- | --- |
| `0`, `52` | stops, exits `0` |
| `51` (restart requested) | restarts with backoff; not counted as a crash |
| `53` (boot failure) | stops, exits `1` (a bad config will not fix itself) |
| any other code, or a signal (SIGSEGV, SIGABRT, SIGKILL…) | **restarts with capped exponential backoff**, counted as a crash |
| more than `--max-crashes` crashes within `--window-secs` | stops, exits `1` |
| daemon receives SIGINT / SIGTERM | closes the worker's stdin, kills it after `--grace-ms`, exits `0` |
| daemon is SIGKILLed | the worker sees stdin EOF and shuts down; no orphans |

A run of at least `--stable-after-secs` resets the backoff.

## Worker side

```rust
// Cargo: cordis-daemon = { features = ["tokio"] }
cordis_daemon::worker::daemon_gone().await; // stdin closed: stop
// dispose FiberHandles in reverse boot order, then:
std::process::exit(cordis_daemon::EXIT_QUIT);
```

Exit `cordis_daemon::EXIT_BOOT_FAILURE` (53) when configuration is invalid,
and `EXIT_RESTART` (51) to ask for a fresh process (e.g. after deploying a new
build).

## Under systemd

The daemon's exit `1` means "the crash budget is spent; something is badly
wrong". Let systemd apply a slower outer loop:

```ini
[Service]
ExecStart=/opt/vg360/cordis-daemon --max-crashes 5 --window-secs 300 -- /opt/vg360/rig_worker
Restart=on-failure
RestartSec=30
KillSignal=SIGTERM
TimeoutStopSec=20
```

Keep `TimeoutStopSec` above `--grace-ms`.
