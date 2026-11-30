/-
  Lean 4 models of the restart rules in cordis-daemon (policy.rs) and
  cordis-supervisor (budget.rs, link.rs). Core Lean only: no Mathlib.

  These are models of the decision functions, not of the Rust code itself;
  the Rust unit tests check that the code follows the same tables.
-/

namespace CordisDaemon

/-- Classified worker exit (policy.rs `Outcome`). -/
inductive Outcome where
  | quit
  | restartRequested
  | bootFailure
  | crash
  deriving DecidableEq, Repr

/-- policy.rs `Exit::outcome` for status codes. Signals are always `crash`. -/
def classify (code : Int) : Outcome :=
  if code = 0 ∨ code = 52 then .quit
  else if code = 51 then .restartRequested
  else if code = 53 then .bootFailure
  else .crash

inductive Decision where
  | restart
  | stop (code : Nat)
  deriving DecidableEq, Repr

/-- policy.rs `RestartState::on_exit`; `crashes` counts crashes in the window
    including this one, `max` is `max_crashes`. -/
def onExit (o : Outcome) (shutdown : Bool) (crashes max : Nat) : Decision :=
  if shutdown then .stop 0
  else match o with
    | .quit => .stop 0
    | .bootFailure => .stop 1
    | .restartRequested => .restart
    | .crash => if crashes > max then .stop 1 else .restart

/-- Any code outside the protocol is a crash (e.g. 101 = Rust panic exit). -/
theorem unknown_code_is_crash (c : Int)
    (h0 : c ≠ 0) (h52 : c ≠ 52) (h51 : c ≠ 51) (h53 : c ≠ 53) :
    classify c = .crash := by
  simp [classify, h0, h52, h51, h53]

/-- The 0.6 gap, closed: a crash within budget is restarted. -/
theorem crash_within_budget_restarts (c m : Nat) (h : c ≤ m) :
    onExit .crash false c m = .restart := by
  have hn : ¬ c > m := by omega
  simp [onExit, hn]

/-- A crash loop ends: past the budget the daemon stops with failure. -/
theorem crash_past_budget_stops (c m : Nat) (h : c > m) :
    onExit .crash false c m = .stop 1 := by
  simp [onExit, h]

/-- A daemon asked to stop never restarts, whatever the worker did. -/
theorem shutdown_never_restarts (o : Outcome) (c m : Nat) :
    onExit o true c m = .stop 0 := by
  simp [onExit]

/-- A bad config is never retried. -/
theorem boot_failure_never_restarts (c m : Nat) :
    onExit .bootFailure false c m = .stop 1 := by
  simp [onExit]

/-- Requested restarts ignore the crash count entirely. -/
theorem requested_restart_ignores_budget (c m : Nat) :
    onExit .restartRequested false c m = .restart := by
  simp [onExit]

/-- policy.rs `backoff`: the delay never exceeds the ceiling. -/
theorem backoff_capped (initial attempt ceiling : Nat) :
    min (initial * 2 ^ attempt) ceiling ≤ ceiling :=
  Nat.min_le_right _ _

end CordisDaemon

namespace CordisSupervisor

/-- link.rs `admit`: apply attempt `k` (1-based) of an always-failing,
    attached plugin sees `k - 1` escalations, and is admitted unless that
    exceeds `m = plugin_max_restarts`. -/
def admits (m k : Nat) : Bool := !(decide (k - 1 > m))

theorem admits_iff (m k : Nat) : admits m k = true ↔ k - 1 ≤ m := by
  unfold admits
  by_cases h : k - 1 > m
  · simp [h]; omega
  · simp [h]; omega

/-- An always-failing attached plugin is applied exactly `m + 1` times
    successfully, and the attempt after that parks it `Failed`
    (tests/supervision.rs: m = 1 gives 3 applies). -/
theorem chain_parks_failed (m : Nat) :
    (∀ k, 1 ≤ k → k ≤ m + 1 → admits m k = true) ∧ admits m (m + 2) = false := by
  constructor
  · intro k _ hk
    exact (admits_iff m k).mpr (by omega)
  · unfold admits
    have h : m + 2 - 1 > m := by omega
    simp [h]

/-- link.rs watcher: an escalation restarts only if it names the current
    generation, so a stale one queued behind a restart is dropped. -/
def watcherRestarts (escalationGen currentGen : Nat) : Bool :=
  escalationGen == currentGen

theorem stale_escalation_ignored (g c : Nat) (h : g ≠ c) :
    watcherRestarts g c = false := by
  simp [watcherRestarts, h]

end CordisSupervisor
