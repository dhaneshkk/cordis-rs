//! Real-process tests: workers are small `sh` scripts.
#![cfg(unix)]

use cordis_daemon::{DaemonEvent, DaemonSpec, Decision, Exit, RestartLimits, supervise};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("cordis-daemon-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn sh(script: &str) -> DaemonSpec {
    let mut spec = DaemonSpec::new("sh").args(["-c", script]);
    spec.limits = RestartLimits {
        max_crashes: 2,
        window: Duration::from_secs(60),
        backoff_initial: Duration::from_millis(10),
        backoff_max: Duration::from_millis(40),
        stable_after: Duration::from_secs(10),
    };
    spec.grace = Duration::from_millis(300);
    spec
}

fn run(spec: &DaemonSpec, shutdown: &Arc<AtomicBool>) -> (i32, Vec<DaemonEvent>) {
    let mut events = Vec::new();
    let code = supervise(spec, shutdown, |event| events.push(event.clone()));
    (code, events)
}

fn exits(events: &[DaemonEvent]) -> Vec<(Exit, Decision)> {
    events
        .iter()
        .filter_map(|event| match event {
            DaemonEvent::Exited { exit, decision, .. } => Some((*exit, *decision)),
            _ => None,
        })
        .collect()
}

#[test]
fn a_segfaulting_worker_is_restarted_until_it_runs_clean() {
    let dir = scratch("segv");
    let counter = dir.join("n");
    let script = format!(
        "n=$(cat {c} 2>/dev/null || echo 0); echo $((n+1)) > {c}; \
         if [ $n -lt 2 ]; then kill -SEGV $$; fi; exit 0",
        c = counter.display()
    );
    let (code, events) = run(&sh(&script), &Arc::new(AtomicBool::new(false)));
    let exits = exits(&events);
    assert_eq!(code, 0);
    assert_eq!(exits.len(), 3, "{events:?}");
    assert_eq!(exits[0].0, Exit::Signal(Some(11)));
    assert!(matches!(exits[0].1, Decision::Restart { .. }));
    assert_eq!(exits[2], (Exit::Code(0), Decision::Stop { code: 0 }));
}

#[test]
fn a_crash_loop_spends_the_budget_and_the_daemon_fails() {
    let (code, events) = run(&sh("exit 3"), &Arc::new(AtomicBool::new(false)));
    let exits = exits(&events);
    assert_eq!(code, 1);
    assert_eq!(
        exits.len(),
        3,
        "max_crashes = 2 tolerates two, the third gives up"
    );
    assert_eq!(exits[2].1, Decision::Stop { code: 1 });
}

#[test]
fn a_boot_failure_is_not_retried() {
    let (code, events) = run(&sh("exit 53"), &Arc::new(AtomicBool::new(false)));
    assert_eq!(code, 1);
    assert_eq!(exits(&events).len(), 1);
}

#[test]
fn a_requested_restart_is_honoured_without_spending_the_budget() {
    let dir = scratch("restart");
    let counter = dir.join("n");
    let script = format!(
        "n=$(cat {c} 2>/dev/null || echo 0); echo $((n+1)) > {c}; \
         if [ $n -lt 4 ]; then exit 51; fi; exit 52",
        c = counter.display()
    );
    let (code, events) = run(&sh(&script), &Arc::new(AtomicBool::new(false)));
    assert_eq!(code, 0);
    assert_eq!(
        exits(&events).len(),
        5,
        "four requested restarts > max_crashes, still fine"
    );
}

#[test]
fn shutdown_closes_stdin_and_a_cooperative_worker_exits_by_itself() {
    let shutdown = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&shutdown);
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        flag.store(true, Ordering::Release);
    });
    let started = Instant::now();
    // `cat` returns at stdin EOF, as cordis_daemon::worker::on_daemon_gone does.
    let (code, events) = run(&sh("cat > /dev/null; exit 52"), &shutdown);
    assert_eq!(code, 0);
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, DaemonEvent::Killed { .. }))
    );
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[test]
fn a_worker_that_ignores_shutdown_is_killed_after_the_grace_period() {
    let shutdown = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&shutdown);
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(200));
        flag.store(true, Ordering::Release);
    });
    let (code, events) = run(&sh("exec sleep 30"), &shutdown);
    assert_eq!(
        code, 0,
        "a daemon-requested stop is clean even if the worker was killed"
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, DaemonEvent::Killed { .. })),
        "{events:?}"
    );
}

#[test]
fn an_unstartable_worker_fails_fast() {
    let spec = DaemonSpec::new("/nonexistent/cordis-worker");
    let (code, events) = run(&spec, &Arc::new(AtomicBool::new(false)));
    assert_eq!(code, 1);
    assert!(matches!(events[0], DaemonEvent::SpawnFailed(_)));
}

#[test]
fn a_sigkilled_daemon_takes_its_worker_down() {
    let dir = scratch("orphan");
    let marker = dir.join("gone");
    let script = format!("cat > /dev/null; echo gone > {}", marker.display());
    let mut daemon = Command::new(env!("CARGO_BIN_EXE_cordis-daemon"))
        .args(["--", "sh", "-c", &script])
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(400));
    daemon.kill().unwrap(); // SIGKILL: no handler runs
    let _ = daemon.wait();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !marker.exists() {
        assert!(
            Instant::now() < deadline,
            "worker outlived its SIGKILLed daemon"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}
