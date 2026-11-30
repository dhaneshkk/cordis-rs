//! `cordis-daemon [options] -- <worker> [args...]`

use cordis_daemon::{DaemonEvent, DaemonSpec, Decision, Exit, supervise};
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
    while let Some(flag) = rest.next() {
        let flag = flag.to_string_lossy();
        if flag == "-h" || flag == "--help" {
            return Err(String::new());
        }
        let value = rest
            .next()
            .ok_or_else(|| format!("{flag} needs a value"))?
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
            other => return Err(format!("unknown option {other}")),
        }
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
        DaemonEvent::Spawned { generation, pid } => {
            eprintln!("cordis-daemon: worker #{generation} started (pid {pid})");
        }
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
    }

    #[test]
    fn rejects_bad_input() {
        assert!(parse(&args(&["worker"])).is_err());
        assert!(parse(&args(&["--"])).is_err());
        assert!(parse(&args(&["--bogus", "1", "--", "w"])).is_err());
        assert!(parse(&args(&["--max-crashes", "-1", "--", "w"])).is_err());
    }
}
