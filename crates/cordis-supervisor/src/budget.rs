//! Sliding-window restart budget.
//!
//! Pure bookkeeping over caller-supplied instants, so the window arithmetic is
//! testable without sleeping. The Lean model in `docs/supervision-proofs.lean`
//! states the invariant this type maintains: after `prune`, every recorded
//! instant lies inside the window, and `exceeded` holds exactly when more than
//! `max` of them remain.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// Escalation instants within a sliding window.
#[derive(Debug, Default)]
pub(crate) struct Budget {
    times: VecDeque<Instant>,
}

impl Budget {
    /// Drop instants older than `window` relative to `now`.
    fn prune(&mut self, now: Instant, window: Duration) {
        while self
            .times
            .front()
            .is_some_and(|time| now.saturating_duration_since(*time) > window)
        {
            let _expired = self.times.pop_front();
        }
    }

    /// Record one escalation at `now`.
    pub(crate) fn record(&mut self, now: Instant) {
        self.times.push_back(now);
    }

    /// Escalations inside the window, if they exceed `max`.
    pub(crate) fn exceeded(&mut self, now: Instant, max: usize, window: Duration) -> Option<usize> {
        self.prune(now, window);
        (self.times.len() > max).then_some(self.times.len())
    }

    /// Escalations inside the window.
    pub(crate) fn count(&mut self, now: Instant, window: Duration) -> usize {
        self.prune(now, window);
        self.times.len()
    }

    /// Forget every recorded escalation.
    pub(crate) fn clear(&mut self) {
        self.times.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::Budget;
    use std::time::{Duration, Instant};

    #[test]
    fn exceeds_only_past_max_within_window() {
        let t0 = Instant::now();
        let window = Duration::from_secs(60);
        let mut budget = Budget::default();
        for i in 0..3 {
            budget.record(t0 + Duration::from_secs(i));
            assert_eq!(
                budget.exceeded(t0 + Duration::from_secs(i), 3, window),
                None
            );
        }
        budget.record(t0 + Duration::from_secs(3));
        assert_eq!(
            budget.exceeded(t0 + Duration::from_secs(3), 3, window),
            Some(4)
        );
    }

    #[test]
    fn old_escalations_age_out() {
        let t0 = Instant::now();
        let window = Duration::from_secs(10);
        let mut budget = Budget::default();
        for _ in 0..5 {
            budget.record(t0);
        }
        assert_eq!(budget.exceeded(t0, 3, window), Some(5));
        assert_eq!(
            budget.exceeded(t0 + Duration::from_secs(11), 3, window),
            None
        );
        assert_eq!(budget.count(t0 + Duration::from_secs(11), window), 0);
    }

    #[test]
    fn clear_resets() {
        let t0 = Instant::now();
        let mut budget = Budget::default();
        budget.record(t0);
        budget.record(t0);
        budget.clear();
        assert_eq!(budget.count(t0, Duration::from_secs(1)), 0);
    }
}
