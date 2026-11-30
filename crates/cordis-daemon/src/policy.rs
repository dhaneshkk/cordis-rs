//! The restart decision, free of processes and clocks so it can be tested
//! exhaustively (and is modelled in `docs/supervision-proofs.lean`).

use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// Worker exit code asking for a hot restart (config reload, new build).
pub const EXIT_RESTART: i32 = 51;
/// Worker exit code for a deliberate quit.
pub const EXIT_QUIT: i32 = 52;
/// Worker exit code when it never booted (bad config): restarting will not help.
pub const EXIT_BOOT_FAILURE: i32 = 53;

/// How a worker process ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    /// Exited with a status code.
    Code(i32),
    /// Killed by a signal (Unix), e.g. SIGSEGV, SIGABRT, or SIGKILL from the
    /// OOM killer. Carries the signal number when known.
    Signal(Option<i32>),
}

impl Exit {
    /// Classify the exit under the worker protocol.
    #[must_use]
    pub fn outcome(self) -> Outcome {
        match self {
            Self::Code(0 | EXIT_QUIT) => Outcome::Quit,
            Self::Code(EXIT_RESTART) => Outcome::RestartRequested,
            Self::Code(EXIT_BOOT_FAILURE) => Outcome::BootFailure,
            Self::Code(_) | Self::Signal(_) => Outcome::Crash,
        }
    }
}

impl From<std::process::ExitStatus> for Exit {
    fn from(status: std::process::ExitStatus) -> Self {
        if let Some(code) = status.code() {
            return Self::Code(code);
        }
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            Self::Signal(status.signal())
        }
        #[cfg(not(unix))]
        {
            Self::Signal(None)
        }
    }
}

/// What a worker exit means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Exit 0 or [`EXIT_QUIT`]: stop supervising.
    Quit,
    /// [`EXIT_RESTART`]: restart, without consuming the crash budget.
    RestartRequested,
    /// [`EXIT_BOOT_FAILURE`]: stop, the daemon reports failure.
    BootFailure,
    /// Any other code, or death by signal: restart within the crash budget.
    Crash,
}

/// What the daemon does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// Spawn a fresh worker after `delay`.
    Restart {
        /// Backoff before the respawn.
        delay: Duration,
    },
    /// Stop supervising and exit with `code`.
    Stop {
        /// The daemon's own exit code.
        code: i32,
    },
}

/// Restart limits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestartLimits {
    /// Crashes tolerated within [`window`](Self::window); one more gives up.
    pub max_crashes: usize,
    /// Sliding window for [`max_crashes`](Self::max_crashes).
    pub window: Duration,
    /// Delay before the first respawn.
    pub backoff_initial: Duration,
    /// Ceiling of the doubling respawn delay.
    pub backoff_max: Duration,
    /// A worker that ran at least this long resets the backoff.
    pub stable_after: Duration,
}

impl Default for RestartLimits {
    fn default() -> Self {
        Self {
            max_crashes: 5,
            window: Duration::from_secs(60),
            backoff_initial: Duration::from_millis(100),
            backoff_max: Duration::from_secs(30),
            stable_after: Duration::from_secs(10),
        }
    }
}

/// Restart bookkeeping across worker generations.
#[derive(Debug)]
pub struct RestartState {
    limits: RestartLimits,
    crashes: VecDeque<Instant>,
    /// Consecutive quick restarts, for backoff.
    attempt: u32,
}

impl RestartState {
    /// Fresh bookkeeping.
    #[must_use]
    pub fn new(limits: RestartLimits) -> Self {
        Self {
            limits,
            crashes: VecDeque::new(),
            attempt: 0,
        }
    }

    /// The limits in force.
    #[must_use]
    pub fn limits(&self) -> &RestartLimits {
        &self.limits
    }

    /// Crashes currently inside the window.
    #[must_use]
    pub fn crashes(&self) -> usize {
        self.crashes.len()
    }

    /// Decide what to do after a worker that ran for `ran_for` ended with
    /// `exit`, at time `now`. `shutdown` is true when the daemon itself was
    /// asked to stop; then it never restarts.
    pub fn on_exit(
        &mut self,
        exit: Exit,
        ran_for: Duration,
        now: Instant,
        shutdown: bool,
    ) -> Decision {
        if shutdown {
            return Decision::Stop { code: 0 };
        }
        match exit.outcome() {
            Outcome::Quit => Decision::Stop { code: 0 },
            Outcome::BootFailure => Decision::Stop { code: 1 },
            Outcome::RestartRequested => Decision::Restart {
                delay: self.backoff(ran_for),
            },
            Outcome::Crash => {
                self.crashes.push_back(now);
                while self
                    .crashes
                    .front()
                    .is_some_and(|t| now.saturating_duration_since(*t) > self.limits.window)
                {
                    let _expired = self.crashes.pop_front();
                }
                if self.crashes.len() > self.limits.max_crashes {
                    Decision::Stop { code: 1 }
                } else {
                    Decision::Restart {
                        delay: self.backoff(ran_for),
                    }
                }
            }
        }
    }

    fn backoff(&mut self, ran_for: Duration) -> Duration {
        if ran_for >= self.limits.stable_after {
            self.attempt = 0;
        }
        let factor = 1u32.checked_shl(self.attempt.min(31)).unwrap_or(u32::MAX);
        self.attempt = self.attempt.saturating_add(1);
        self.limits
            .backoff_initial
            .saturating_mul(factor)
            .min(self.limits.backoff_max)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> RestartLimits {
        RestartLimits {
            max_crashes: 2,
            window: Duration::from_secs(60),
            backoff_initial: Duration::from_millis(100),
            backoff_max: Duration::from_millis(350),
            stable_after: Duration::from_secs(10),
        }
    }

    const QUICK: Duration = Duration::from_millis(5);

    #[test]
    fn classification_follows_the_worker_protocol() {
        assert_eq!(Exit::Code(0).outcome(), Outcome::Quit);
        assert_eq!(Exit::Code(52).outcome(), Outcome::Quit);
        assert_eq!(Exit::Code(51).outcome(), Outcome::RestartRequested);
        assert_eq!(Exit::Code(53).outcome(), Outcome::BootFailure);
        assert_eq!(Exit::Code(101).outcome(), Outcome::Crash, "Rust panic exit");
        assert_eq!(Exit::Signal(Some(11)).outcome(), Outcome::Crash, "SIGSEGV");
        assert_eq!(
            Exit::Signal(Some(9)).outcome(),
            Outcome::Crash,
            "OOM SIGKILL"
        );
        assert_eq!(Exit::Signal(None).outcome(), Outcome::Crash);
    }

    #[test]
    fn crashes_restart_with_backoff_until_the_budget_is_spent() {
        let t = Instant::now();
        let mut state = RestartState::new(limits());
        let crash = Exit::Signal(Some(11));
        assert_eq!(
            state.on_exit(crash, QUICK, t, false),
            Decision::Restart {
                delay: Duration::from_millis(100)
            }
        );
        assert_eq!(
            state.on_exit(crash, QUICK, t, false),
            Decision::Restart {
                delay: Duration::from_millis(200)
            }
        );
        assert_eq!(
            state.on_exit(crash, QUICK, t, false),
            Decision::Stop { code: 1 }
        );
    }

    #[test]
    fn crashes_outside_the_window_are_forgiven() {
        let t = Instant::now();
        let mut state = RestartState::new(limits());
        let crash = Exit::Code(101);
        for i in 0..10 {
            let now = t + Duration::from_secs(61 * i);
            assert!(matches!(
                state.on_exit(crash, QUICK, now, false),
                Decision::Restart { .. }
            ));
        }
        assert_eq!(state.crashes(), 1);
    }

    #[test]
    fn backoff_is_capped_and_resets_after_a_stable_run() {
        let t = Instant::now();
        let mut state = RestartState::new(RestartLimits {
            max_crashes: 100,
            ..limits()
        });
        let crash = Exit::Code(1);
        let delays: Vec<_> = (0..4)
            .map(|_| match state.on_exit(crash, QUICK, t, false) {
                Decision::Restart { delay } => delay.as_millis(),
                Decision::Stop { .. } => unreachable!(),
            })
            .collect();
        assert_eq!(delays, [100, 200, 350, 350]);
        assert_eq!(
            state.on_exit(crash, Duration::from_secs(10), t, false),
            Decision::Restart {
                delay: Duration::from_millis(100)
            }
        );
    }

    #[test]
    fn requested_restarts_do_not_consume_the_crash_budget() {
        let t = Instant::now();
        let mut state = RestartState::new(limits());
        for _ in 0..20 {
            assert!(matches!(
                state.on_exit(Exit::Code(EXIT_RESTART), Duration::from_secs(30), t, false),
                Decision::Restart { .. }
            ));
        }
        assert_eq!(state.crashes(), 0);
    }

    #[test]
    fn quit_boot_failure_and_shutdown_never_restart() {
        let t = Instant::now();
        let mut state = RestartState::new(limits());
        assert_eq!(
            state.on_exit(Exit::Code(0), QUICK, t, false),
            Decision::Stop { code: 0 }
        );
        assert_eq!(
            state.on_exit(Exit::Code(52), QUICK, t, false),
            Decision::Stop { code: 0 }
        );
        assert_eq!(
            state.on_exit(Exit::Code(53), QUICK, t, false),
            Decision::Stop { code: 1 }
        );
        assert_eq!(
            state.on_exit(Exit::Signal(Some(11)), QUICK, t, true),
            Decision::Stop { code: 0 }
        );
    }
}
