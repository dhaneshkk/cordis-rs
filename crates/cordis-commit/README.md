# cordis-commit

Durable, crash-safe idempotency for external side effects in Cordis workers —
rig alarms, stop-work notices, uploads to a control room.

A Cordis worker can re-run the same code many ways: a supervised task
restarts, a plugin is restarted or rebuilt, `cordis-daemon` restarts the whole
process after a crash or a hang. In-memory deduplication survives none of the
last. `CommitLog::commit_external(key, action)` records each side effect under
a key in a small append-only file, so an alarm raised before a crash is not
raised again after the restart.

```rust
let log = CommitLog::open("/var/lib/vg360/alarms.log", CommitOptions::default())?;
match log
    .commit_external("zone-a/hard-hat/2026-11-30T13:05:00Z", |attempt| async move {
        send_alarm(&attempt.key, attempt.resumed).await // carry the key downstream
    })
    .await?
{
    Committed::Performed(()) => {}                     // sent now
    Committed::AlreadyDone => {}                       // sent before, maybe before a crash
    Committed::PerformedUnrecorded { error, .. } => {} // sent; will be retried as resumed
}
```

## Guarantee, per key, within the retention window

| Previous attempt | Next attempt |
| --- | --- |
| returned `Ok` (done recorded) | does **not** run: `Committed::AlreadyDone` — across restarts |
| returned `Err` (aborted recorded) | runs fresh (`resumed = false`) |
| interrupted: crash, cancellation, or a failed done-write | runs with `resumed = true`: the side effect *may* already have happened |
| running right now in this process | `CommitError::InFlight` |

The `resumed` case is the one a local log cannot decide. Send the key with the
side effect so the receiver can drop the duplicate: that makes delivery
effectively-once end to end, and exactly-once whenever no crash lands inside
the action itself.

## Storage

- One CRC-32-checked ASCII record per line: `P` pending, `D` done, `A` aborted.
  Keys are hex-encoded, so they can hold any bytes.
- Every record is `fsync`ed before the call returns (`CommitOptions::sync`).
- On `open`, a line torn by a crash is truncated; corrupt lines elsewhere are
  skipped. Both are reported in `CommitLog::recovery()`, with the keys left
  pending by the last crash.
- Done keys expire after `retention` (default 7 days); pending keys never do.
  The file compacts itself atomically (temp file, fsync, rename) once it is
  large and mostly superseded.
- One process per log file. The record API is narrow (`pending` / `done` /
  `aborted`), so a later backend such as Vesdb can replace the file without
  changing callers.
