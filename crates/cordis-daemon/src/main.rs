//! `cordis-daemon [options] -- <worker> [args...]`

use cordis_daemon::{ConfigFallback, DaemonEvent, DaemonSpec, Decision, Exit, Watchdog, supervise};
use std::ffi::OsString;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

const USAGE: &str = "usage: cordis-daemon [options] -- <worker> [args...]

Restarts the worker on any abnormal exit (crash, panic, signal, OOM kill)
with capped exponential backoff, until the crash budget is spent.

options:
  --max-crashes <n>        crashes tolerated per window (default 5)
  --window-secs <s>        crash-budget window (default 60)
  --backoff-initial-ms <ms> first respawn delay (default 100)
  --backoff-max-ms <ms>    respawn delay ceiling (default 30000)
  --stable-after-secs <s>  run time that resets the backoff (default 10)
  --grace-ms <ms>          time to exit after stdin closes before kill (default 10000)
  --watchdog-ms <ms>       kill a worker whose heartbeats stop for this long (off by default)
  --watchdog-boot-ms <ms>  time allowed before the first heartbeat (default max(30000, watchdog))
  --config <path>          guard this config: promote it to last-good when the worker
                           reports ready, fall back to last-good on exit 53
  --last-good <path>       where to keep the last-good copy (default <config>.last-good)

worker exit codes: 0/52 quit, 51 restart, 53 boot failure, other = crash
daemon exit codes: 0 clean stop, 1 boot failure / budget spent / spawn error, 2 usage";

fn parse(args: &[OsString]) -> Result<DaemonSpec, String> {
    let split = args
        .iter()
        .position(|arg| arg == "--")
        .ok_or_else(|| "missing `--` before the worker command".to_owned())?;
    let (options, worker) = (&args[..split], &args[split + 1..]);
    let Some((program, worker_args)) = worker.split_first() else {
        return Err("missing worker command after `--`".to_owned());
    };
    let mut spec = DaemonSpec::new(program.clone()).args(worker_args.iter().cloned());
    let mut rest = options.iter();
    let (mut watchdog_ms, mut watchdog_boot_ms) = (None, None);
    let (mut config, mut last_good) = (None::<OsString>, None::<OsString>);
    while let Some(flag) = rest.next() {
        let flag = flag.to_string_lossy();
        if flag == "-h" || flag == "--help" {
            return Err(String::new());
        }
        let raw = rest.next().ok_or_else(|| format!("{flag} needs a value"))?;
        match flag.as_ref() {
            "--config" => {
                config = Some(raw.clone());
                continue;
            }
            "--last-good" => {
                last_good = Some(raw.clone());
                continue;
            }
            _ => {}
        }
        let value = raw
            .to_string_lossy()
            .parse::<u64>()
            .map_err(|_| format!("{flag} needs a non-negative integer"))?;
        let limits = &mut spec.limits;
        match flag.as_ref() {
            "--max-crashes" => {
                limits.max_crashes =
                    usize::try_from(value).map_err(|_| "--max-crashes too large".to_owned())?;
            }
            "--window-secs" => limits.window = Duration::from_secs(value),
            "--backoff-initial-ms" => limits.backoff_initial = Duration::from_millis(value),
            "--backoff-max-ms" => limits.backoff_max = Duration::from_millis(value),
            "--stable-after-secs" => limits.stable_after = Duration::from_secs(value),
            "--grace-ms" => spec.grace = Duration::from_millis(value),
            "--watchdog-ms" => watchdog_ms = Some(Duration::from_millis(value)),
            "--watchdog-boot-ms" => watchdog_boot_ms = Some(Duration::from_millis(value)),
            other => return Err(format!("unknown option {other}")),
        }
    }
    match (watchdog_ms, watchdog_boot_ms) {
        (Some(timeout), boot) => {
            let mut watchdog = Watchdog::new(timeout);
            if let Some(boot) = boot {
                watchdog.boot_timeout = boot;
            }
            spec.watchdog = Some(watchdog);
        }
        (None, Some(_)) => return Err("--watchdog-boot-ms needs --watchdog-ms".to_owned()),
        (None, None) => {}
    }
    match (config, last_good) {
        (Some(path), last_good) => {
            let mut fallback = ConfigFallback::new(path);
            if let Some(last_good) = last_good {
                fallback.last_good = last_good.into();
            }
            spec.config = Some(fallback);
        }
        (None, Some(_)) => return Err("--last-good needs --config".to_owned()),
        (None, None) => {}
    }
    Ok(spec)
}

fn describe(exit: Exit) -> String {
    match exit {
        Exit::Code(code) => format!("exit code {code}"),
        Exit::Signal(Some(signal)) => format!("signal {signal}"),
        Exit::Signal(None) => "unknown signal".to_owned(),
    }
}

fn main() {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let spec = match parse(&args) {
        Ok(spec) => spec,
        Err(error) => {
            if !error.is_empty() {
                eprintln!("cordis-daemon: {error}\n");
            }
            eprintln!("{USAGE}");
            std::process::exit(2);
        }
    };

    let shutdown = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&shutdown);
    if let Err(error) = ctrlc::set_handler(move || flag.store(true, Ordering::Release)) {
        eprintln!(
            "cordis-daemon: cannot install signal handler ({error}); Ctrl-C will not be forwarded"
        );
    }

    let code = supervise(&spec, &shutdown, |event| match event {
        DaemonEvent::Spawned {
            generation,
            pid,
            last_good,
        } => {
            let from = if *last_good {
                " from the last-good config"
            } else {
                ""
            };
            eprintln!("cordis-daemon: worker #{generation} started (pid {pid}){from}");
        }
        DaemonEvent::Ready { generation } => {
            eprintln!("cordis-daemon: worker #{generation} ready");
        }
        DaemonEvent::Hung {
            generation,
            quiet_for,
            booting,
        } => {
            let phase = if *booting {
                "while booting"
            } else {
                "after booting"
            };
            eprintln!(
                "cordis-daemon: worker #{generation} hung {phase} (no heartbeat for {quiet_for:?}); killed"
            );
        }
        DaemonEvent::ConfigPromoted { last_good } => {
            eprintln!(
                "cordis-daemon: config promoted to last-good: {}",
                last_good.display()
            );
        }
        DaemonEvent::ConfigRejected {
            config,
            fallback: Some(fallback),
        } => eprintln!(
            "cordis-daemon: CONFIG REJECTED: {} failed to boot; relaunching from {} until it changes",
            config.display(),
            fallback.display()
        ),
        DaemonEvent::ConfigRejected {
            config,
            fallback: None,
        } => eprintln!(
            "cordis-daemon: CONFIG REJECTED: {} failed to boot and there is no other last-good config",
            config.display()
        ),
        DaemonEvent::ConfigPromoteFailed(error) => {
            eprintln!("cordis-daemon: could not save last-good config: {error}");
        }
        DaemonEvent::ConfigArgNotFound => eprintln!(
            "cordis-daemon: no worker argument names the config; the worker must read CORDIS_DAEMON_CONFIG"
        ),
        DaemonEvent::Exited {
            generation,
            exit,
            decision,
        } => match decision {
            Decision::Restart { delay } => eprintln!(
                "cordis-daemon: worker #{generation} ended with {}; restarting in {delay:?}",
                describe(*exit)
            ),
            Decision::Stop { code } => eprintln!(
                "cordis-daemon: worker #{generation} ended with {}; stopping (exit {code})",
                describe(*exit)
            ),
        },
        DaemonEvent::SpawnFailed(error) => eprintln!("cordis-daemon: cannot start worker: {error}"),
        DaemonEvent::Killed { generation } => {
            eprintln!("cordis-daemon: worker #{generation} ignored the grace period; killed");
        }
        _ => {}
    });
    std::process::exit(code);
}

#[cfg(test)]
mod tests {
    use super::parse;
    use std::ffi::OsString;
    use std::time::Duration;

    fn args(list: &[&str]) -> Vec<OsString> {
        list.iter().map(OsString::from).collect()
    }

    #[test]
    fn parses_options_and_worker() {
        let spec = parse(&args(&[
            "--max-crashes",
            "3",
            "--grace-ms",
            "500",
            "--",
            "worker",
            "--config",
            "rig.json",
        ]))
        .unwrap();
        assert_eq!(spec.program, "worker");
        assert_eq!(spec.args, args(&["--config", "rig.json"]));
        assert_eq!(spec.limits.max_crashes, 3);
        assert_eq!(spec.grace, Duration::from_millis(500));
        assert!(spec.watchdog.is_none() && spec.config.is_none());
    }

    #[test]
    fn parses_watchdog_and_config() {
        let spec = parse(&args(&[
            "--watchdog-ms",
            "2000",
            "--config",
            "/etc/rig.json",
            "--",
            "worker",
            "/etc/rig.json",
        ]))
        .unwrap();
        let watchdog = spec.watchdog.unwrap();
        assert_eq!(watchdog.timeout, Duration::from_secs(2));
        assert_eq!(watchdog.boot_timeout, Duration::from_secs(30));
        let config = spec.config.unwrap();
        assert_eq!(
            config.last_good,
            std::path::PathBuf::from("/etc/rig.json.last-good")
        );
    }

    #[test]
    fn rejects_bad_input() {
        assert!(parse(&args(&["worker"])).is_err());
        assert!(parse(&args(&["--"])).is_err());
        assert!(parse(&args(&["--bogus", "1", "--", "w"])).is_err());
        assert!(parse(&args(&["--max-crashes", "-1", "--", "w"])).is_err());
        assert!(parse(&args(&["--watchdog-boot-ms", "5", "--", "w"])).is_err());
        assert!(parse(&args(&["--last-good", "/x", "--", "w"])).is_err());
    }
}
