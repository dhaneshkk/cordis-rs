//! Durable, crash-safe idempotency for external side effects.
//!
//! A Cordis worker can re-run the same code many ways: a task restarts, a
//! plugin is restarted or rebuilt, or `cordis-daemon` restarts the whole
//! process after a crash. In-memory deduplication survives none of the last.
//! [`CommitLog::commit_external`] records every side effect under a key in a
//! small append-only file, so a rig alarm raised before a crash is not raised
//! again after the restart.
//!
//! ```no_run
//! # async fn raise_alarm(_: &str) -> Result<(), std::io::Error> { Ok(()) }
//! use cordis_commit::{CommitLog, CommitOptions, Committed};
//!
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! let log = CommitLog::open("/var/lib/vg360/alarms.log", CommitOptions::default())?;
//! let key = "zone-a/hard-hat/2026-11-30T13:05:00Z";
//! match log
//!     .commit_external(key, |attempt| async move {
//!         // Pass the key on, so a receiver can drop a duplicate when
//!         // `attempt.resumed` says the first try may already have landed.
//!         raise_alarm(&attempt.key).await
//!     })
//!     .await?
//! {
//!     Committed::Performed(()) => {}   // sent now
//!     Committed::AlreadyDone => {}     // sent before (maybe before a crash)
//!     Committed::PerformedUnrecorded { error, .. } => eprintln!("sent, not recorded: {error}"),
//! }
//! # Ok(()) }
//! ```
//!
//! # Guarantee
//!
//! Per key, within the retention window:
//!
//! - once an attempt has returned `Ok` and its done record was written, every
//!   later attempt returns [`Committed::AlreadyDone`] without running the
//!   action, across process restarts;
//! - an attempt that returned `Err` is recorded as aborted, so the next
//!   attempt runs again as a fresh one;
//! - an attempt that was interrupted (crash, cancellation, or a failed done
//!   write) leaves the key *pending*. The next attempt runs with
//!   [`Attempt::resumed`] set: the side effect may already have happened.
//!   That is the one case a local log cannot decide — pass the key
//!   downstream so the receiver can drop the duplicate.
//!
//! So the log turns at-least-once delivery into effectively-once wherever the
//! receiver honours the key, and into exactly-once whenever no crash lands
//! inside the action itself.
//!
//! # Format and limits
//!
//! One CRC-32-checked text record per line. A line torn by a crash is
//! truncated on [`open`](CommitLog::open); a corrupt line elsewhere is skipped
//! and counted in [`Recovery`]. One process writes one log: open the same
//! path from two processes and they will not see each other's records. The
//! log is a narrow record API (`pending` / `done` / `aborted`), so it can
//! later be backed by an event store such as Vesdb without changing callers.

#![deny(unsafe_code)]

mod record;
mod store;

use parking_lot::Mutex;
use std::future::Future;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use store::{Begin, Store};

/// Longest accepted key, in bytes.
pub const MAX_KEY_LEN: usize = 1024;

/// How a [`CommitLog`] stores and expires records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitOptions {
    /// How long a done key keeps suppressing repeats. Older done keys are
    /// forgotten (and compacted away); pending keys never expire.
    pub retention: Duration,
    /// `fsync` every record before the call returns. Turn off only for tests:
    /// without it a power cut can lose the most recent records.
    pub sync: bool,
    /// Compact (rewrite with one record per live key) once the file is larger
    /// than this and mostly superseded records.
    pub compact_above_bytes: u64,
}

impl Default for CommitOptions {
    fn default() -> Self {
        Self {
            retention: Duration::from_secs(7 * 24 * 60 * 60),
            sync: true,
            compact_above_bytes: 4 * 1024 * 1024,
        }
    }
}

/// What [`CommitLog::open`] found in an existing log.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Recovery {
    /// Keys whose last attempt never finished, sorted. Their side effects
    /// may or may not have happened; retry them so the receiver can
    /// deduplicate by key.
    pub pending: Vec<String>,
    /// Done keys still inside the retention window.
    pub done: usize,
    /// The last line was torn by a crash and was truncated.
    pub torn_tail: bool,
    /// Lines elsewhere that failed their checksum and were skipped.
    pub corrupt_lines: usize,
}

/// Where a key stands right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyStatus {
    /// Never attempted, aborted, or its done record expired.
    Unknown,
    /// An attempt is running in this process.
    InFlight,
    /// An earlier attempt started and never finished.
    Pending,
    /// Done within the retention window.
    Done,
}

/// Passed to the action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attempt {
    /// The idempotency key; send it with the side effect.
    pub key: String,
    /// An earlier attempt with this key started and did not finish, so the
    /// side effect may already have happened.
    pub resumed: bool,
}

/// A successful [`CommitLog::commit_external`].
#[derive(Debug)]
#[must_use]
pub enum Committed<T> {
    /// The action ran and its completion is recorded.
    Performed(T),
    /// The key was already done; the action did not run.
    AlreadyDone,
    /// The action ran and returned `Ok`, but recording that failed. The key
    /// stays pending, so a later attempt will run again as `resumed`.
    PerformedUnrecorded {
        /// The action's result.
        value: T,
        /// Why the done record could not be written.
        error: io::Error,
    },
}

/// A failed [`CommitLog::commit_external`].
#[derive(Debug, thiserror::Error)]
pub enum CommitError<E> {
    /// The action ran and failed; recorded as aborted, so it can be retried.
    #[error("action failed: {0}")]
    Action(#[source] E),
    /// Another attempt with this key is running in this process.
    #[error("an attempt with this key is already in flight")]
    InFlight,
    /// The key is empty or longer than [`MAX_KEY_LEN`].
    #[error("invalid key: {0}")]
    InvalidKey(&'static str),
    /// The log could not be read or written; the action did not run, or ran
    /// and failed and its abort could not be recorded.
    #[error("commit log I/O: {0}")]
    Io(#[from] io::Error),
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

/// A durable idempotency log. Cloning shares the same log.
#[derive(Clone)]
pub struct CommitLog {
    store: Arc<Mutex<Store>>,
    recovery: Arc<Recovery>,
    next_token: Arc<AtomicU64>,
}

impl std::fmt::Debug for CommitLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommitLog")
            .field("recovery", &self.recovery)
            .finish_non_exhaustive()
    }
}

/// Clears this attempt's in-memory in-flight mark if the attempt is dropped
/// before it reports, leaving the key pending on disk.
///
/// The begin record is written on the blocking pool and finishes even if the
/// attempt is dropped while waiting for it. `cancelled` closes that race: it
/// is set before the guard releases, and the blocking write checks it under
/// the store lock right after marking the key, so the mark is always cleared
/// — and only ever this attempt's own mark, by its token.
struct InFlight {
    store: Arc<Mutex<Store>>,
    key: String,
    token: u64,
    cancelled: Arc<AtomicBool>,
    armed: bool,
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if self.armed {
            self.cancelled.store(true, Ordering::Release);
            self.store.lock().release(&self.key, self.token);
        }
    }
}

async fn blocking<T: Send + 'static>(
    store: &Arc<Mutex<Store>>,
    work: impl FnOnce(&mut Store) -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    let store = Arc::clone(store);
    tokio::task::spawn_blocking(move || work(&mut store.lock()))
        .await
        .map_err(|join| io::Error::other(format!("commit log worker failed: {join}")))?
}

impl CommitLog {
    /// Open (or create) the log at `path`, recovering from a torn last write.
    /// Blocking: call it while booting, or from `spawn_blocking`.
    ///
    /// # Errors
    ///
    /// The file or its directory cannot be created, read, or truncated.
    pub fn open(path: impl AsRef<Path>, options: CommitOptions) -> io::Result<Self> {
        Self::open_with_clock(path.as_ref(), options, now_ms)
    }

    fn open_with_clock(
        path: &Path,
        options: CommitOptions,
        clock: fn() -> u64,
    ) -> io::Result<Self> {
        let (store, recovery) = Store::open(path, options, clock)?;
        Ok(Self {
            store: Arc::new(Mutex::new(store)),
            recovery: Arc::new(recovery),
            next_token: Arc::new(AtomicU64::new(0)),
        })
    }

    /// What [`open`](Self::open) found.
    #[must_use]
    pub fn recovery(&self) -> &Recovery {
        &self.recovery
    }

    /// Where `key` stands right now.
    #[must_use]
    pub fn status(&self, key: &str) -> KeyStatus {
        self.store.lock().status(key)
    }

    /// Keys left pending by interrupted attempts (not counting attempts in
    /// flight now), sorted.
    #[must_use]
    pub fn pending(&self) -> Vec<String> {
        self.store.lock().pending()
    }

    /// Rewrite the log with one record per live key. Also happens
    /// automatically; see [`CommitOptions::compact_above_bytes`]. Blocking.
    ///
    /// # Errors
    ///
    /// The rewrite or rename failed; the old log is left intact.
    pub fn compact(&self) -> io::Result<()> {
        self.store.lock().compact()
    }

    /// Run `action` at most once per `key` across restarts, as far as a local
    /// log can tell; see the [crate docs](crate) for the exact guarantee.
    ///
    /// # Errors
    ///
    /// [`CommitError::Action`] when the action fails (recorded as aborted),
    /// [`CommitError::InFlight`] when the same key is running in this
    /// process, [`CommitError::InvalidKey`] for an empty or oversized key, and
    /// [`CommitError::Io`] when the pending or aborted record cannot be
    /// written.
    ///
    /// # Panics
    ///
    /// Without a current Tokio runtime (records are written on its blocking
    /// pool).
    pub async fn commit_external<T, E, F, Fut>(
        &self,
        key: impl Into<String>,
        action: F,
    ) -> Result<Committed<T>, CommitError<E>>
    where
        F: FnOnce(Attempt) -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        let key = key.into();
        if key.is_empty() {
            return Err(CommitError::InvalidKey("empty"));
        }
        if key.len() > MAX_KEY_LEN {
            return Err(CommitError::InvalidKey("longer than MAX_KEY_LEN bytes"));
        }

        // Armed before the begin record is written, so cancelling the
        // attempt at any await point leaves no stale in-flight mark.
        let token = self.next_token.fetch_add(1, Ordering::Relaxed);
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut guard = InFlight {
            store: Arc::clone(&self.store),
            key: key.clone(),
            token,
            cancelled: Arc::clone(&cancelled),
            armed: true,
        };
        let begin_key = key.clone();
        let begin = blocking(&self.store, move |store| {
            let begin = store.begin(&begin_key, token)?;
            if cancelled.load(Ordering::Acquire) {
                store.release(&begin_key, token);
            }
            Ok(begin)
        })
        .await?;
        let resumed = match begin {
            Begin::AlreadyDone => return Ok(Committed::AlreadyDone),
            Begin::InFlight => return Err(CommitError::InFlight),
            Begin::Fresh => false,
            Begin::Resumed => true,
        };

        let outcome = action(Attempt {
            key: key.clone(),
            resumed,
        })
        .await;
        guard.armed = false;
        let done = outcome.is_ok();
        let recorded = blocking(&self.store, move |store| store.finish(&key, token, done)).await;
        match (outcome, recorded) {
            (Ok(value), Ok(())) => Ok(Committed::Performed(value)),
            (Ok(value), Err(error)) => Ok(Committed::PerformedUnrecorded { value, error }),
            (Err(error), Ok(())) => Err(CommitError::Action(error)),
            (Err(_), Err(error)) => Err(CommitError::Io(error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    static CLOCK: AtomicU64 = AtomicU64::new(1_000_000);
    fn clock() -> u64 {
        CLOCK.load(Ordering::SeqCst)
    }

    fn temp(name: &str) -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("cordis-commit-unit-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir.join("log")
    }

    /// Regression: an attempt dropped while its begin record is still being
    /// written must not leave the key marked in flight forever. Holding the
    /// store lock from another thread forces the begin write to land after
    /// the drop, in either lock order.
    #[tokio::test(flavor = "multi_thread")]
    async fn cancelling_during_the_begin_write_leaves_no_stale_mark() {
        let path = temp("cancel-begin");
        let options = CommitOptions {
            sync: false,
            ..CommitOptions::default()
        };
        let log = CommitLog::open(&path, options).unwrap();
        for i in 0..20 {
            let key = format!("alarm-{i}");
            let (locked_tx, locked_rx) = std::sync::mpsc::channel();
            let store = Arc::clone(&log.store);
            let holder = std::thread::spawn(move || {
                let _held = store.lock();
                locked_tx.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(30));
            });
            locked_rx.recv().unwrap();
            {
                let attempt = log.commit_external(key.clone(), |_| async { Ok::<_, ()>(()) });
                let mut attempt = std::pin::pin!(attempt);
                // One poll: the begin write is queued behind the held lock.
                assert!(futures_poll_once(attempt.as_mut()).await.is_none());
            } // dropped here, before the begin write could run
            holder.join().unwrap();
            // The orphaned begin write lands (Unknown -> Pending); with the
            // bug the key would stay InFlight forever instead.
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while log.status(&key) != KeyStatus::Pending {
                assert!(
                    std::time::Instant::now() < deadline,
                    "{key} stuck in {:?}",
                    log.status(&key)
                );
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert_eq!(log.status(&key), KeyStatus::Pending, "{key}");
        }
    }

    async fn futures_poll_once<F: Future + Unpin>(mut future: F) -> Option<F::Output> {
        std::future::poll_fn(|cx| {
            std::task::Poll::Ready(match std::pin::Pin::new(&mut future).poll(cx) {
                std::task::Poll::Ready(output) => Some(output),
                std::task::Poll::Pending => None,
            })
        })
        .await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn done_keys_expire_after_retention() {
        let path = temp("retention");
        let options = CommitOptions {
            retention: Duration::from_secs(10),
            sync: false,
            ..CommitOptions::default()
        };
        let log = CommitLog::open_with_clock(&path, options.clone(), clock).unwrap();
        let first: Committed<()> = log
            .commit_external("k", |_| async { Ok::<_, ()>(()) })
            .await
            .unwrap();
        assert!(matches!(first, Committed::Performed(())));
        assert_eq!(log.status("k"), KeyStatus::Done);

        CLOCK.fetch_add(11_000, Ordering::SeqCst);
        assert_eq!(log.status("k"), KeyStatus::Unknown, "expired in memory");
        drop(log);
        let reopened = CommitLog::open_with_clock(&path, options, clock).unwrap();
        assert_eq!(reopened.recovery().done, 0, "expired on reload");
        let again: Committed<()> = reopened
            .commit_external("k", |_| async { Ok::<_, ()>(()) })
            .await
            .unwrap();
        assert!(matches!(again, Committed::Performed(())));
    }
}
