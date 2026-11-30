//! Durability tests, including a real process crash mid-action.

use cordis_commit::{CommitError, CommitLog, CommitOptions, Committed, KeyStatus};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

fn temp(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("cordis-commit-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir.join("alarms.log")
}

fn opts() -> CommitOptions {
    CommitOptions {
        sync: true,
        ..CommitOptions::default()
    }
}

async fn send(log: &CommitLog, key: &str, calls: &Arc<AtomicUsize>) -> Committed<()> {
    let calls = Arc::clone(calls);
    log.commit_external(key, move |_| async move {
        calls.fetch_add(1, Ordering::SeqCst);
        Ok::<_, std::io::Error>(())
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_done_key_is_not_repeated_across_reopen() {
    let path = temp("reopen");
    let calls = Arc::new(AtomicUsize::new(0));
    {
        let log = CommitLog::open(&path, opts()).unwrap();
        assert!(matches!(
            send(&log, "alarm-1", &calls).await,
            Committed::Performed(())
        ));
        assert!(matches!(
            send(&log, "alarm-1", &calls).await,
            Committed::AlreadyDone
        ));
    }
    let log = CommitLog::open(&path, opts()).unwrap();
    assert_eq!(log.recovery().done, 1);
    assert!(matches!(
        send(&log, "alarm-1", &calls).await,
        Committed::AlreadyDone
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1, "the side effect ran once");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_action_is_aborted_and_retried_fresh() {
    let path = temp("abort");
    let log = CommitLog::open(&path, opts()).unwrap();
    let failed = log
        .commit_external("alarm-2", |attempt| async move {
            assert!(!attempt.resumed);
            Err::<(), _>("radio down")
        })
        .await;
    assert!(matches!(failed, Err(CommitError::Action("radio down"))));
    assert_eq!(log.status("alarm-2"), KeyStatus::Unknown);
    let retried = log
        .commit_external("alarm-2", |attempt| async move {
            assert!(!attempt.resumed, "an abort is not ambiguous");
            Ok::<_, ()>(7)
        })
        .await
        .unwrap();
    assert!(matches!(retried, Committed::Performed(7)));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_attempt_leaves_the_key_pending_and_resumable() {
    let path = temp("cancel");
    let log = CommitLog::open(&path, opts()).unwrap();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
    let stuck = {
        let log = log.clone();
        tokio::spawn(async move {
            log.commit_external("alarm-3", |_| async move {
                let _ = started_tx.send(());
                std::future::pending::<()>().await;
                Ok::<_, ()>(())
            })
            .await
        })
    };
    // Cancel only once the side effect has started: that is the ambiguous case.
    started_rx.await.unwrap();
    stuck.abort();
    let _ = stuck.await;
    assert_eq!(
        log.status("alarm-3"),
        KeyStatus::Pending,
        "dropped, not in flight"
    );
    assert_eq!(log.pending(), ["alarm-3"]);

    let resumed = log
        .commit_external(
            "alarm-3",
            |attempt| async move { Ok::<_, ()>(attempt.resumed) },
        )
        .await
        .unwrap();
    assert!(matches!(resumed, Committed::Performed(true)));
    assert_eq!(log.status("alarm-3"), KeyStatus::Done);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_same_key_cannot_run_twice_at_once() {
    let path = temp("inflight");
    let log = CommitLog::open(&path, opts()).unwrap();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let first = {
        let log = log.clone();
        tokio::spawn(async move {
            log.commit_external("alarm-4", |_| async move {
                let _ = release_rx.await;
                Ok::<_, ()>(())
            })
            .await
        })
    };
    while log.status("alarm-4") != KeyStatus::InFlight {
        tokio::task::yield_now().await;
    }
    let second = log
        .commit_external("alarm-4", |_| async { Ok::<_, ()>(()) })
        .await;
    assert!(matches!(second, Err(CommitError::InFlight)));
    release_tx.send(()).unwrap();
    assert!(matches!(first.await.unwrap(), Ok(Committed::Performed(()))));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_torn_last_line_is_truncated_and_corrupt_lines_skipped() {
    let path = temp("torn");
    let calls = Arc::new(AtomicUsize::new(0));
    {
        let log = CommitLog::open(&path, opts()).unwrap();
        let _ = send(&log, "a", &calls).await;
        let _ = send(&log, "b", &calls).await;
    }
    let good = std::fs::read_to_string(&path).unwrap();
    // Flip a byte in the first line, then append half a record.
    let mut damaged = good.replacen("P ", "Q ", 1);
    damaged.push_str("D 17000 6");
    std::fs::write(&path, &damaged).unwrap();

    let log = CommitLog::open(&path, opts()).unwrap();
    assert!(log.recovery().torn_tail);
    assert_eq!(log.recovery().corrupt_lines, 1);
    assert_eq!(log.status("a"), KeyStatus::Done, "a's done record survived");
    assert_eq!(log.status("b"), KeyStatus::Done);
    assert!(
        std::fs::read_to_string(&path).unwrap().ends_with('\n'),
        "tail truncated"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn compaction_shrinks_the_file_and_keeps_every_live_key() {
    let path = temp("compact");
    let options = CommitOptions {
        compact_above_bytes: 2_000,
        sync: false,
        ..opts()
    };
    let log = CommitLog::open(&path, options.clone()).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    for round in 0..3 {
        for i in 0..40 {
            let key = format!("k{i}");
            let failed = log
                .commit_external(key, |_| async { Err::<(), _>(round) })
                .await;
            assert!(failed.is_err());
        }
    }
    for i in 0..40 {
        let _ = send(&log, &format!("k{i}"), &calls).await;
    }
    log.compact().unwrap();
    let lines = std::fs::read_to_string(&path).unwrap().lines().count();
    assert_eq!(lines, 40, "one record per live key");
    drop(log);
    let log = CommitLog::open(&path, options).unwrap();
    assert_eq!(log.recovery().done, 40);
    assert!(matches!(
        send(&log, "k39", &calls).await,
        Committed::AlreadyDone
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn keys_are_validated() {
    let log = CommitLog::open(temp("keys"), opts()).unwrap();
    let empty = log.commit_external("", |_| async { Ok::<_, ()>(()) }).await;
    assert!(matches!(empty, Err(CommitError::InvalidKey(_))));
    let oversized = log
        .commit_external("x".repeat(2000), |_| async { Ok::<_, ()>(()) })
        .await;
    assert!(matches!(oversized, Err(CommitError::InvalidKey(_))));
}

/// Child half of the crash test: start an attempt, then abort the process
/// inside the action, as a segfault in a notifier would.
#[test]
fn crash_child() {
    let Some(path) = std::env::var_os("CORDIS_COMMIT_CRASH_LOG") else {
        return;
    };
    let runtime = tokio::runtime::Builder::new_multi_thread().build().unwrap();
    runtime.block_on(async {
        let log = CommitLog::open(PathBuf::from(path), opts()).unwrap();
        let _ = log
            .commit_external("alarm-crash", |_| async {
                std::process::abort();
                #[allow(unreachable_code)]
                Ok::<_, ()>(())
            })
            .await;
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn a_process_crash_mid_action_resumes_after_restart() {
    let path = temp("crash");
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "crash_child", "--nocapture", "--test-threads=1"])
        .env("CORDIS_COMMIT_CRASH_LOG", &path)
        .stderr(std::process::Stdio::null())
        .status()
        .unwrap();
    assert!(!status.success(), "child aborted");

    let log = CommitLog::open(&path, opts()).unwrap();
    assert_eq!(
        log.recovery().pending,
        ["alarm-crash"],
        "survives the crash as pending"
    );
    let mut resumed_flag = None;
    let outcome = log
        .commit_external("alarm-crash", |attempt| {
            resumed_flag = Some(attempt.resumed);
            async { Ok::<_, ()>(()) }
        })
        .await
        .unwrap();
    assert!(matches!(outcome, Committed::Performed(())));
    assert_eq!(
        resumed_flag,
        Some(true),
        "the receiver is told this may be a duplicate"
    );

    // And it is done for good now, across another restart.
    drop(log);
    let log = CommitLog::open(&path, opts()).unwrap();
    assert!(log.recovery().pending.is_empty());
    let _ = std::io::stderr().flush();
    assert_eq!(log.status("alarm-crash"), KeyStatus::Done);
}
