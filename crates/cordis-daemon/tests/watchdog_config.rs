//! Heartbeat watchdog and last-good config, against real `sh` workers.
#![cfg(unix)]

use cordis_daemon::{
    ConfigFallback, DaemonEvent, DaemonSpec, Decision, RestartLimits, Watchdog, supervise,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("cordis-daemon-wc-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// `sh -c <script> sh <args...>`: positional args become $1, $2, ...
fn sh(script: &str, args: &[&Path]) -> DaemonSpec {
    let mut spec = DaemonSpec::new("sh").args(["-c", script, "sh"]);
    spec.args
        .extend(args.iter().map(|p| p.as_os_str().to_owned()));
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

fn run(spec: &DaemonSpec) -> (i32, Vec<DaemonEvent>) {
    let mut events = Vec::new();
    let code = supervise(spec, &Arc::new(AtomicBool::new(false)), |e| {
        events.push(e.clone());
    });
    (code, events)
}

fn count(events: &[DaemonEvent], pred: impl Fn(&DaemonEvent) -> bool) -> usize {
    events.iter().filter(|e| pred(e)).count()
}

fn spawned_from_last_good(events: &[DaemonEvent]) -> Vec<bool> {
    events
        .iter()
        .filter_map(|e| match e {
            DaemonEvent::Spawned { last_good, .. } => Some(*last_good),
            _ => None,
        })
        .collect()
}

const COUNTER: &str = r#"n=$(cat "$DIR/n" 2>/dev/null || echo 0); echo $((n+1)) > "$DIR/n""#;

fn with_dir(dir: &Path, script: &str) -> String {
    format!("DIR='{}'; {COUNTER}; {script}", dir.display())
}

#[test]
fn a_worker_whose_heartbeats_stop_is_killed_and_restarted() {
    let dir = scratch("hang");
    // First run: ready, then hangs without beating. Second run exits cleanly.
    let script = with_dir(
        &dir,
        r#"echo "ready 1" > "$CORDIS_DAEMON_STATUS"; if [ $n -eq 0 ]; then exec sleep 30; fi; exit 0"#,
    );
    let mut spec = sh(&script, &[]);
    spec.watchdog = Some(Watchdog {
        timeout: Duration::from_millis(300),
        boot_timeout: Duration::from_secs(5),
    });
    let (code, events) = run(&spec);
    assert_eq!(code, 0, "{events:?}");
    assert_eq!(
        count(&events, |e| matches!(
            e,
            DaemonEvent::Hung { booting: false, .. }
        )),
        1,
        "{events:?}"
    );
    assert!(events.iter().any(|e| matches!(
        e,
        DaemonEvent::Exited {
            generation: 1,
            decision: Decision::Restart { .. },
            ..
        }
    )));
}

#[test]
fn a_heartbeating_worker_is_left_alone() {
    let script = r#"i=0; while [ $i -lt 12 ]; do i=$((i+1)); echo "ready $i" > "$CORDIS_DAEMON_STATUS"; sleep 0.1; done; exit 0"#;
    let mut spec = sh(script, &[]);
    spec.watchdog = Some(Watchdog {
        timeout: Duration::from_millis(500),
        boot_timeout: Duration::from_secs(5),
    });
    let (code, events) = run(&spec);
    assert_eq!(code, 0);
    assert_eq!(
        count(&events, |e| matches!(e, DaemonEvent::Hung { .. })),
        0,
        "{events:?}"
    );
    assert_eq!(
        count(&events, |e| matches!(e, DaemonEvent::Ready { .. })),
        1
    );
}

#[test]
fn a_worker_stuck_while_booting_hits_the_boot_timeout() {
    let mut spec = sh("exec sleep 30", &[]);
    spec.limits.max_crashes = 0;
    spec.watchdog = Some(Watchdog {
        timeout: Duration::from_secs(5),
        boot_timeout: Duration::from_millis(300),
    });
    let (code, events) = run(&spec);
    assert_eq!(code, 1, "one hang spends a zero budget");
    assert_eq!(
        count(&events, |e| matches!(
            e,
            DaemonEvent::Hung { booting: true, .. }
        )),
        1
    );
}

#[test]
fn a_ready_worker_promotes_its_config_to_last_good() {
    let dir = scratch("promote");
    let config = dir.join("rig.json");
    std::fs::write(&config, "v1").unwrap();
    let mut spec = sh(
        r#"echo "ready 1" > "$CORDIS_DAEMON_STATUS"; exit 0"#,
        &[&config],
    );
    spec.config = Some(ConfigFallback::new(&config));
    let (code, events) = run(&spec);
    assert_eq!(code, 0);
    assert_eq!(
        std::fs::read_to_string(dir.join("rig.json.last-good")).unwrap(),
        "v1"
    );
    assert_eq!(
        count(&events, |e| matches!(e, DaemonEvent::ConfigPromoted { .. })),
        1
    );
}

#[test]
fn a_rejected_config_falls_back_to_last_good_via_the_argument() {
    let dir = scratch("fallback-arg");
    let config = dir.join("rig.json");
    std::fs::write(&config, "bad").unwrap();
    std::fs::write(dir.join("rig.json.last-good"), "good").unwrap();
    // The worker reads the config path from $1 (its argument).
    let script = format!(
        r#"c=$(cat "$1"); if [ "$c" = bad ]; then exit 53; fi; echo "ready 1" > "$CORDIS_DAEMON_STATUS"; echo "$c" > '{}'; exit 0"#,
        dir.join("booted-with").display()
    );
    let mut spec = sh(&script, &[&config]);
    spec.config = Some(ConfigFallback::new(&config));
    let (code, events) = run(&spec);
    assert_eq!(code, 0, "{events:?}");
    assert_eq!(spawned_from_last_good(&events), [false, true]);
    assert!(events.iter().any(|e| matches!(
        e,
        DaemonEvent::ConfigRejected {
            fallback: Some(_),
            ..
        }
    )));
    assert_eq!(
        std::fs::read_to_string(dir.join("booted-with"))
            .unwrap()
            .trim(),
        "good"
    );
    assert_eq!(
        std::fs::read_to_string(&config).unwrap(),
        "bad",
        "the live file is never rewritten"
    );
    assert_eq!(
        count(&events, |e| matches!(e, DaemonEvent::ConfigPromoted { .. })),
        0
    );
}

#[test]
fn the_fallback_also_reaches_workers_that_read_the_env_var() {
    let dir = scratch("fallback-env");
    let config = dir.join("rig.json");
    std::fs::write(&config, "bad").unwrap();
    std::fs::write(dir.join("rig.json.last-good"), "good").unwrap();
    let script = r#"c=$(cat "$CORDIS_DAEMON_CONFIG"); if [ "$c" = bad ]; then exit 53; fi; exit 0"#;
    let mut spec = sh(script, &[]);
    spec.config = Some(ConfigFallback::new(&config));
    let (code, events) = run(&spec);
    assert_eq!(code, 0, "{events:?}");
    assert_eq!(
        count(&events, |e| matches!(e, DaemonEvent::ConfigArgNotFound)),
        1
    );
}

#[test]
fn a_fixed_live_config_is_tried_again_and_promoted() {
    let dir = scratch("fixed");
    let config = dir.join("rig.json");
    std::fs::write(&config, "bad").unwrap();
    std::fs::write(dir.join("rig.json.last-good"), "good").unwrap();
    // 1st: live "bad" → 53. 2nd: last-good boots, the operator fixes the live
    // file meanwhile, worker asks for a restart (51). 3rd: live "fixed" boots.
    let script = format!(
        r#"c=$(cat "$1"); if [ "$c" = bad ]; then exit 53; fi; echo "ready 1" > "$CORDIS_DAEMON_STATUS"; if [ "$c" = good ]; then echo fixed > '{}'; exit 51; fi; exit 0"#,
        config.display()
    );
    let mut spec = sh(&script, &[&config]);
    spec.config = Some(ConfigFallback::new(&config));
    let (code, events) = run(&spec);
    assert_eq!(code, 0, "{events:?}");
    assert_eq!(spawned_from_last_good(&events), [false, true, false]);
    assert_eq!(
        std::fs::read_to_string(dir.join("rig.json.last-good"))
            .unwrap()
            .trim(),
        "fixed"
    );
}

#[test]
fn a_failing_last_good_or_none_at_all_stops_the_daemon() {
    let dir = scratch("nofallback");
    let config = dir.join("rig.json");
    std::fs::write(&config, "bad").unwrap();
    let mut spec = sh("exit 53", &[&config]);
    spec.config = Some(ConfigFallback::new(&config));
    let (code, events) = run(&spec);
    assert_eq!(code, 1, "no last-good yet");
    assert!(
        events
            .iter()
            .any(|e| matches!(e, DaemonEvent::ConfigRejected { fallback: None, .. }))
    );

    std::fs::write(dir.join("rig.json.last-good"), "also-bad").unwrap();
    let (code, events) = run(&spec);
    assert_eq!(code, 1, "the last-good copy itself fails");
    assert_eq!(spawned_from_last_good(&events), [false, true]);
}
