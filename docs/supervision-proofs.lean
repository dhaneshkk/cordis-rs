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

/-! ## cordis-commit: durable idempotency (store.rs `begin` / `finish`) -/

namespace CordisCommit

/-- Durable state of one key (in-memory in-flight marks are not durable). -/
inductive KeyState where
  | unknown
  | pending
  | done
  deriving DecidableEq, Repr

inductive Begin where
  | alreadyDone
  | fresh
  | resumed
  deriving DecidableEq, Repr

/-- `begin`: what the attempt is told, and the durable state afterwards. -/
def begin : KeyState → Begin × KeyState
  | .done    => (.alreadyDone, .done)
  | .pending => (.resumed, .pending)
  | .unknown => (.fresh, .pending)

/-- `finish`: an `Ok` action writes done; an `Err` action writes aborted. -/
def finish (ok : Bool) : KeyState :=
  if ok then .done else .unknown

/-- Once done, no later attempt runs the action. -/
theorem done_is_final (s : KeyState) (h : s = .done) :
    (begin s).1 = .alreadyDone ∧ (begin s).2 = .done := by
  subst h; exact ⟨rfl, rfl⟩

/-- A crash anywhere after `begin` leaves the key pending, so the next
    attempt (after any number of restarts) is told it may be a duplicate. -/
theorem crash_after_begin_resumes (s : KeyState) (h : s ≠ .done) :
    (begin (begin s).2).1 = .resumed := by
  cases s <;> simp_all [begin]

/-- An aborted attempt is not ambiguous: the next one runs fresh. -/
theorem abort_then_fresh : (begin (finish false)).1 = .fresh := by
  simp [finish, begin]

/-- A first attempt is never flagged as a possible duplicate. -/
theorem first_attempt_is_fresh : (begin .unknown).1 = .fresh := rfl

end CordisCommit

/-! ## cordis-daemon: last-good config (config.rs) and watchdog (run.rs) -/

namespace CordisConfig

variable {α : Type} [DecidableEq α]

/-- config.rs `fall_back`. -/
def fallBack (usingLastGood : Bool) (lastGood rejected : Option α) : Bool :=
  if usingLastGood then false
  else match lastGood with
    | none => false
    | some good => decide (rejected ≠ some good)

/-- config.rs `use_last_good`. -/
def useLastGood (rejected : Option (Option α)) (live : Option α) : Bool :=
  match rejected with
  | none => false
  | some r => decide (r = live)

/-- A failing last-good copy is never retried: the daemon stops. -/
theorem no_fallback_from_last_good (g r : Option α) : fallBack true g r = false := by
  simp [fallBack]

/-- The daemon never "falls back" to the very bytes that were rejected. -/
theorem never_fall_back_to_identical (g : α) : fallBack false (some g) (some g) = false := by
  simp [fallBack]

/-- With no last-good copy there is nothing to fall back to. -/
theorem no_copy_no_fallback (r : Option α) : fallBack false none r = false := by
  simp [fallBack]

/-- Once the live file changes, the next spawn tries it again. -/
theorem changed_live_file_is_retried (r live : Option α) (h : r ≠ live) :
    useLastGood (some r) live = false := by
  simp [useLastGood, h]

end CordisConfig

namespace CordisWatchdog

/-- run.rs `wait`: kill as hung iff quiet longer than the limit in force —
    `boot` before the first heartbeat, `timeout` after. Times in ms. -/
def hung (beatSeen : Bool) (quiet timeout boot : Nat) : Bool :=
  decide (quiet > if beatSeen then timeout else boot)

/-- A worker that beats within the timeout is never killed. -/
theorem beating_worker_survives (q t b : Nat) (h : q ≤ t) : hung true q t b = false := by
  simp [hung]; omega

/-- A booting worker gets the boot allowance, not the beat timeout. -/
theorem booting_uses_boot_timeout (q t b : Nat) (h : q ≤ b) : hung false q t b = false := by
  simp [hung]; omega

end CordisWatchdog
