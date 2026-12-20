"""Acceptance-scenario tests for docs/验收场景.md.

Each test is named after its scenario id (A01..A12 original set,
B01..B19 expansion set) so the doc's coverage table can point at an
exact test.  Everything runs against a scripted fake platform using
only the public keeper/scheduler API -- no network, no real machines.

Scenarios that cannot be simulated at this layer (DNS cache, entry
single point, long-lived connections, DB replica lag, version skew)
are documented in docs/验收场景.md as manual acceptance items and
deliberately have no fake test here: a test that only asserts its
own fake would be theatre.
"""
import json
import ssl
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from keeper import Heartbeat, Keeper, KeeperDecision, heartbeat_is_fresh  # noqa: E402
from scheduler import (  # noqa: E402
    FencingArbiter,
    PendingQueue,
    RefreshEpoch,
    eff_duty_minutes,
    load_config,
    may_touch,
    rotation_feasibility,
    should_pad_handover,
)


class ApiError(RuntimeError):
    """Platform API failure carrying an HTTP-ish status code."""

    def __init__(self, status):
        super().__init__(f"platform API {status}")
        self.status = status


class FakePlatform:
    """Scripted fake platform.

    ``state_errors`` / ``action_errors`` map machine id -> exception
    (or list of exceptions consumed one per call) to inject timeouts,
    401/429/5xx, TLS failures, start failures, etc.
    """

    def __init__(self, states=None):
        self.states = dict(states or {})
        self.calls = []          # write calls: (action, machine_id)
        self.probes = []         # get_state calls
        self.state_errors = {}
        self.action_errors = {}

    def _maybe_raise(self, table, machine_id):
        err = table.get(machine_id)
        if isinstance(err, list):
            if err:
                raise err.pop(0)
        elif err is not None:
            raise err

    def get_state(self, machine_id):
        self.probes.append(machine_id)
        self._maybe_raise(self.state_errors, machine_id)
        return self.states.get(machine_id, "suspended")

    def _write(self, action, machine_id):
        self._maybe_raise(self.action_errors, machine_id)
        self.calls.append((action, machine_id))
        self.states[machine_id] = (
            "suspended" if action == "suspend" else "running")

    def resume(self, machine_id):
        self._write("resume", machine_id)

    def start(self, machine_id):
        self._write("start", machine_id)

    def suspend(self, machine_id):
        self._write("suspend", machine_id)


def plan(keeper, states, duty="a", nxt="b", into=50.0, until=55.0, **kw):
    return keeper.plan(
        api_ok=kw.pop("api_ok", True), states=states, duty_id=duty,
        next_duty_id=nxt, minutes_into_shift=into, eff_duty=105.0,
        minutes_until_handover=until, **kw)


def actions(decisions):
    return [(d.action, d.machine_id) for d in decisions]


class OriginalScenarios(unittest.TestCase):
    """A01..A12: the original acceptance set."""

    def test_a01_api_timeout_fail_closed(self):
        fake = FakePlatform({"a": "running", "b": "suspended"})
        k = Keeper(fake)
        # Caller could not read the API at all: plan touches nothing.
        d = plan(k, {"a": "running", "b": "suspended"}, api_ok=False)
        self.assertEqual(actions(d), [("none", None)])
        self.assertEqual(
            k.execute([KeeperDecision("resume", "b", "x")], api_ok=False), [])
        self.assertEqual(fake.calls, [])
        # Timeout on the live pre-state re-check: wake skipped, and the
        # same-tick suspend of the outgoing machine is skipped too
        # (never leave zero machines serving).
        fake.state_errors["b"] = TimeoutError("read timed out")
        done = k.execute(
            [KeeperDecision("suspend", "a", "handover"),
             KeeperDecision("resume", "b", "prewarm")],
            api_ok=True, tick_id="a01")
        self.assertTrue(any(x.startswith("skip_unknown_state:resume:b")
                            for x in done), done)
        self.assertTrue(any(x.startswith("skipped_suspend_after_wake_failure:a")
                            for x in done), done)
        self.assertEqual(fake.calls, [])

    def test_a02_api_401_no_blind_retry_no_suspend(self):
        fake = FakePlatform({"a": "running", "b": "suspended"})
        fake.action_errors["b"] = ApiError(401)
        k = Keeper(fake)
        done = k.execute(
            [KeeperDecision("resume", "b", "prewarm"),
             KeeperDecision("suspend", "a", "handover")],
            api_ok=True, tick_id="a02")
        self.assertIn("error:resume:b:prewarm", done)
        # Exactly one attempt (401 is not retried inside the tick) and
        # the outgoing machine is NOT suspended.
        self.assertEqual(fake.calls, [])
        self.assertEqual(fake.states["a"], "running")

    def test_a03_api_429_bounded_and_next_tick_retries(self):
        fake = FakePlatform({"a": "running", "b": "suspended"})
        fake.action_errors["b"] = [ApiError(429)]  # fails once, then OK
        k = Keeper(fake)
        done = k.execute([KeeperDecision("resume", "b", "prewarm")],
                         api_ok=True, tick_id="a03-1")
        self.assertIn("error:resume:b:prewarm", done)
        self.assertEqual(fake.calls, [])
        # Next tick (after the adapter's Retry-After backoff, which is
        # adapter-level) re-checks live state and succeeds exactly once.
        done = k.execute([KeeperDecision("resume", "b", "prewarm")],
                         api_ok=True, tick_id="a03-2")
        self.assertIn("resume:b:prewarm", done)
        self.assertEqual(fake.calls, [("resume", "b")])

    def test_a04_api_5xx_and_malformed_state_fail_closed(self):
        fake = FakePlatform({"a": "running", "b": "suspended"})
        k = Keeper(fake)
        # Unknown duty state must not trigger emergency cover: the
        # "unknown" machine might be the one serving.
        d = plan(k, {"a": None, "b": "suspended", "c": "suspended"})
        self.assertEqual(actions(d), [("none", None)])
        # Malformed state strings are rejected, not guessed.
        d = plan(k, {"a": "weird", "b": "suspended"})
        self.assertEqual(d[0].reason, "invalid_input_fail_closed")
        # 5xx / garbage on the live re-check: skip, touch nothing.
        fake.state_errors["b"] = ApiError(503)
        done = k.execute([KeeperDecision("resume", "b", "x")],
                         api_ok=True, tick_id="a04")
        self.assertTrue(done[0].startswith("skip_unknown_state:resume:b"), done)
        self.assertEqual(fake.calls, [])

    def test_a05_start_failure_and_wrong_prestate(self):
        fake = FakePlatform({"a": "down", "b": "suspended"})
        fake.action_errors["a"] = ApiError(500)  # start itself fails
        k = Keeper(fake)
        done = k.execute(
            [KeeperDecision("start", "a", "cold"),
             KeeperDecision("suspend", "b", "handover")],
            api_ok=True, tick_id="a05")
        self.assertIn("error:start:a:cold", done)
        self.assertEqual(fake.calls, [])  # suspend also held back
        # Resume is never attempted from cooldown (would be rejected by
        # the platform and can escalate the cooldown tier).
        fake2 = FakePlatform({"b": "cooldown"})
        done = Keeper(fake2).execute(
            [KeeperDecision("resume", "b", "x")], api_ok=True, tick_id="a05b")
        self.assertTrue(done[0].startswith("skip_precheck:resume:b:cooldown"),
                        done)
        self.assertEqual(fake2.calls, [])

    def test_a06_app_failure_cover_when_duty_known_down(self):
        # App-level failure (healthz/readyz) is detected by the entry /
        # health layer, not the keeper; once the duty is known
        # down/cooldown the keeper wakes exactly one cover machine.
        fake = FakePlatform({"a": "down", "b": "suspended", "c": "suspended"})
        k = Keeper(fake)
        d = plan(k, dict(fake.states))
        self.assertEqual([x for x in actions(d) if x[0] == "resume"],
                         [("resume", "b")])
        k.execute(d, api_ok=True, tick_id="a06")
        self.assertEqual(fake.calls, [("resume", "b")])  # c left resting

    def test_a07_keeper_crash_pending_intent_recovery(self):
        with tempfile.TemporaryDirectory() as td:
            path = str(Path(td) / "keeper.json")
            Keeper(FakePlatform(), state_path=path)  # establish state file
            # Simulate a crash after intent was persisted but before the
            # platform call's outcome was known.
            data = json.loads(Path(path).read_text())
            data["pending_intent"] = {
                "tick_id": "crash-1", "seq": 1,
                "actions": [["resume", "b", "prewarm"]], "at": time.time()}
            Path(path).write_text(json.dumps(data))
            # Case 1: the resume actually landed before the crash.
            fake = FakePlatform({"b": "running"})
            done = Keeper(fake, state_path=path).execute(
                [], api_ok=True, tick_id="crash-1")
            self.assertTrue(any(x.startswith("already:resume:b") for x in done),
                            done)
            self.assertEqual(fake.calls, [])  # not resumed twice
            # Case 2: live state unknowable during recovery -> intent is
            # kept and the tick stays retryable (not ledgered away).
            data["pending_intent"] = {
                "tick_id": "crash-2", "seq": 2,
                "actions": [["resume", "b", "prewarm"]], "at": time.time()}
            Path(path).write_text(json.dumps(data))
            fake2 = FakePlatform({"b": "suspended"})
            fake2.state_errors["b"] = [TimeoutError("api down")]
            k2 = Keeper(fake2, state_path=path)
            done = k2.execute([], api_ok=True, tick_id="crash-2")
            self.assertTrue(any(x.startswith("recover_unknown:resume:b")
                                for x in done), done)
            self.assertEqual(fake2.calls, [])
            done = k2.execute([], api_ok=True, tick_id="crash-2")  # retry
            self.assertIn("resume:b:prewarm", done)
            self.assertEqual(fake2.calls, [("resume", "b")])

    def test_a08_duplicate_execution_and_replay(self):
        with tempfile.TemporaryDirectory() as td:
            path = str(Path(td) / "keeper.json")
            fake = FakePlatform({"b": "suspended"})
            k = Keeper(fake, state_path=path)
            dec = [KeeperDecision("resume", "b", "x"),
                   KeeperDecision("resume", "b", "y")]  # duplicate decision
            k.execute(dec, api_ok=True, tick_id="dup-1")
            k.execute(dec, api_ok=True, tick_id="dup-1")  # same tick re-run
            self.assertEqual(fake.calls, [("resume", "b")])
            # After a keeper restart the same tick is still a no-op.
            fake2 = FakePlatform({"b": "suspended"})
            Keeper(fake2, state_path=path).execute(
                dec, api_ok=True, tick_id="dup-1")
            self.assertEqual(fake2.calls, [])
            # Replayed heartbeat is not fresh, even across restart.
            hb = Heartbeat.new("a")
            self.assertTrue(Keeper(FakePlatform(), state_path=path)
                            .observe_heartbeat(hb))
            self.assertFalse(Keeper(FakePlatform(), state_path=path)
                             .observe_heartbeat(hb))

    def test_a09_stale_fencing_token_rejected(self):
        arb = FencingArbiter()
        old = arb.issue("old-keeper")
        arb.issue("new-keeper")
        fake = FakePlatform({"b": "suspended"})
        stale = Keeper(fake, holder_id="old-keeper", arbiter=arb,
                       fence_token=old)
        self.assertEqual(stale.execute(
            [KeeperDecision("resume", "b", "x")], api_ok=True), [])
        self.assertEqual(fake.calls, [])
        # Forged far-future token is not adopted (fence poisoning).
        self.assertFalse(arb.observe("attacker", arb.current()[0] + 10 ** 6))
        self.assertFalse(arb.accept("old-keeper", old))

    def test_a10_data_consistency_single_writer_guards(self):
        # Refresh/job single-runner across handover: old epoch rejected,
        # same (epoch, job) claimed exactly once even after restart.
        with tempfile.TemporaryDirectory() as td:
            path = str(Path(td) / "epoch.json")
            epoch = RefreshEpoch(state_path=path)
            e1 = epoch.begin_shift("a")
            self.assertTrue(epoch.claim("a", e1, "refresh"))
            self.assertFalse(epoch.claim("a", e1, "refresh"))
            e2 = epoch.begin_shift("b")  # handover
            self.assertFalse(epoch.claim("a", e1, "refresh"))  # stale owner
            self.assertTrue(RefreshEpoch(state_path=path).claim("b", e2, "refresh"))
            # Pending queue: superseding one target never drops another.
            q = PendingQueue(Path(td) / "pending.json")
            q.enqueue("a", {"v": 1})
            q.enqueue("b", {"v": 1})
            q.enqueue("a", {"v": 2})  # supersedes a's pending only
            pending = {(i["target"], i["payload"]["v"]) for i in q.pending()}
            self.assertEqual(pending, {("a", 2), ("b", 1)})

    def test_a11_resting_machine_never_probed(self):
        # may_touch gate: resting machine is untouchable even if running
        # (externally woken); only duty-in-window / next-in-prewarm pass.
        self.assertFalse(may_touch("running", api_ok=True, is_duty=False,
                                   minutes_until_own_shift=60))
        self.assertFalse(may_touch("suspended", api_ok=True, is_duty=False,
                                   minutes_until_own_shift=3))
        self.assertFalse(may_touch("running", api_ok=False, is_duty=True,
                                   minutes_into_shift=10, eff_duty=105))
        self.assertTrue(may_touch("running", api_ok=True, is_duty=True,
                                  minutes_into_shift=10, eff_duty=105))
        # Normal mid-shift plan probes only the duty machine.
        fake = FakePlatform({"a": "running", "b": "suspended",
                             "c": "suspended"})
        d = plan(Keeper(fake), dict(fake.states))
        self.assertEqual(actions(d), [("probe", "a")])

    def test_a12_duty_cooldown_cover_and_missed_prewarm(self):
        fake = FakePlatform({"a": "cooldown", "b": "suspended",
                             "c": "suspended"})
        d = plan(Keeper(fake), dict(fake.states))
        self.assertEqual([x for x in actions(d) if x[0] == "resume"],
                         [("resume", "b")])
        # Prewarm window missed (e.g. API outage) but duty still running:
        # late prewarm resumes the incoming machine instead of waiting
        # for the duty to hit its cap.
        fake2 = FakePlatform({"a": "running", "b": "suspended",
                              "c": "suspended"})
        d = plan(Keeper(fake2), dict(fake2.states), into=115.0, until=-10.0)
        self.assertIn(("resume", "b"), actions(d))
        self.assertTrue(any(x.reason == "late_prewarm_missed_window"
                            for x in d), d)


class ExpansionScenarios(unittest.TestCase):
    """B01..B19: expansion set (simulatable part; see doc for limits)."""

    def test_b01_clock_drift_and_ntp_jump(self):
        now = time.time()
        base = Heartbeat("a", "boot1", 1, 1000.0, now)
        # Small skew (within tolerance) is accepted...
        skewed = Heartbeat("a", "boot1", 2, 1005.0, now + 3)
        self.assertTrue(heartbeat_is_fresh(base, skewed, now_wall=now))
        # ...NTP jump forward makes heartbeats look stale -> rejected...
        stale = Heartbeat("a", "boot1", 2, 1005.0, now - 3600)
        self.assertFalse(heartbeat_is_fresh(base, stale, now_wall=now))
        # ...jump backward puts them in the future -> rejected...
        future = Heartbeat("a", "boot1", 2, 1005.0, now + 3600)
        self.assertFalse(heartbeat_is_fresh(base, future, now_wall=now))
        # ...and a wall-clock step back within the same boot is rejected
        # even with advancing seq/monotonic (monotonic is the anchor).
        stepped = Heartbeat("a", "boot1", 2, 1005.0, now - 600)
        self.assertFalse(heartbeat_is_fresh(base, stepped, now_wall=now - 600))

    def test_b02_disk_full_or_readonly_fail_closed(self):
        with tempfile.TemporaryDirectory() as td:
            path = str(Path(td) / "keeper.json")
            fake = FakePlatform({"b": "suspended"})
            k = Keeper(fake, state_path=path)
            # Disk full at intent-persist time: execute raises BEFORE any
            # platform call, so no wake happens without a durable intent.
            with mock.patch("keeper._atomic_write_json",
                            side_effect=OSError(28, "No space left on device")):
                with self.assertRaises(OSError):
                    k.execute([KeeperDecision("resume", "b", "x")],
                              api_ok=True, tick_id="b02")
            self.assertEqual(fake.calls, [])
            # State path under a regular file (unwritable location):
            # construction fails loudly instead of running stateless.
            blocker = Path(td) / "blocker"
            blocker.write_text("x")
            with self.assertRaises(OSError):
                Keeper(FakePlatform(), state_path=str(blocker / "k.json"))

    def test_b03_corrupt_state_files(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            # Keeper state corrupt -> refuse to start (never silently
            # reset the tick ledger / heartbeat state).
            (td / "keeper.json").write_text("{not json")
            with self.assertRaises(ValueError):
                Keeper(FakePlatform(), state_path=str(td / "keeper.json"))
            # Fencing state corrupt -> refuse (never re-issue token 1).
            (td / "fence.json").write_text('{"current_token": "x"}')
            with self.assertRaises(ValueError):
                FencingArbiter(state_path=td / "fence.json")
            # Epoch state corrupt -> refuse (never reset to epoch 0).
            (td / "epoch.json").write_text('{"current_epoch": -1}')
            with self.assertRaises(ValueError):
                RefreshEpoch(state_path=str(td / "epoch.json"))
            # Pending queue corrupt -> isolated aside for forensics,
            # queue restarts empty instead of crashing or overwriting.
            (td / "pending.json").write_text("[{bad")
            q = PendingQueue(td / "pending.json")
            self.assertEqual(q.pending(), [])
            self.assertIsNotNone(q.isolated_corrupt_path)
            self.assertTrue(q.isolated_corrupt_path.exists())

    def test_b04_config_hot_change_validated_before_swap(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "config.json"
            good = {"machines": [{"id": "a", "role": "service"},
                                 {"id": "b", "role": "service"}],
                    "shift_minutes": 180, "run_cap_minutes": 120,
                    "keeper": {"fail_closed": True}}
            path.write_text(json.dumps(good))
            cfg = load_config(path)
            self.assertEqual(cfg["shift_minutes"], 180)
            # Hot edit that disables Fail-Closed is rejected; the caller
            # keeps running on the previously validated config.
            bad = dict(good, keeper={"fail_closed": False})
            path.write_text(json.dumps(bad))
            with self.assertRaises(ValueError):
                load_config(path)
            self.assertEqual(cfg["shift_minutes"], 180)  # old cfg intact
            # Duplicate machine id / single service machine also rejected.
            path.write_text(json.dumps(
                {"machines": [{"id": "a", "role": "service"},
                              {"id": "a", "role": "service"}]}))
            with self.assertRaises(ValueError):
                load_config(path)
            # A valid timing change must be re-checked for feasibility
            # before it is swapped in (see doc: validate -> feasibility
            # -> shadow -> swap).
            self.assertFalse(rotation_feasibility(
                2, shift_minutes=60, run_cap_minutes=120)["feasible"])

    def test_b05_key_rotation_invalid_key_isolated(self):
        # Rotated/revoked key: that machine's API calls 401.  Keeper
        # treats it as unknown, wakes nothing blindly, and does not
        # suspend the outgoing machine.
        fake = FakePlatform({"a": "running", "b": "suspended"})
        fake.state_errors["b"] = ApiError(401)
        done = Keeper(fake).execute(
            [KeeperDecision("resume", "b", "prewarm"),
             KeeperDecision("suspend", "a", "handover")],
            api_ok=True, tick_id="b05")
        self.assertTrue(any(x.startswith("skip_unknown_state:resume:b")
                            for x in done), done)
        self.assertEqual(fake.calls, [])
        self.assertEqual(fake.states["a"], "running")

    def test_b07_tls_failure_fail_closed(self):
        # Expired/wrong TLS cert surfaces as a transport error on the
        # state read: same Fail-Closed path as any unknown state.
        # (Cert renewal itself is an ops task -- see doc.)
        fake = FakePlatform({"a": "running", "b": "suspended"})
        fake.state_errors["b"] = ssl.SSLError("certificate has expired")
        done = Keeper(fake).execute(
            [KeeperDecision("resume", "b", "prewarm")],
            api_ok=True, tick_id="b07")
        self.assertTrue(done[0].startswith("skip_unknown_state:resume:b"), done)
        self.assertEqual(fake.calls, [])

    def test_b10_write_retry_idempotent(self):
        fake = FakePlatform({"b": "running"})  # write already landed
        k = Keeper(fake)
        # Retried resume against an already-running machine is a no-op,
        # not a second platform write.
        done = k.execute([KeeperDecision("resume", "b", "x")],
                         api_ok=True, tick_id="b10-1")
        self.assertTrue(done[0].startswith("already:resume:b"), done)
        self.assertEqual(fake.calls, [])
        # Same for a retried suspend.
        fake.states["b"] = "suspended"
        done = k.execute([KeeperDecision("suspend", "b", "x")],
                         api_ok=True, tick_id="b10-2")
        self.assertTrue(done[0].startswith("already:suspend:b"), done)
        self.assertEqual(fake.calls, [])

    def test_b13_cooldown_escalation_stacking(self):
        # Planning uses the worst cooldown tier, not the first.
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "config.json"
            path.write_text(json.dumps({
                "machines": [{"id": "a", "role": "service"},
                             {"id": "b", "role": "service"}],
                "cooldown_tier_minutes": [15, 75, 135]}))
            self.assertEqual(load_config(path)["cooldown_minutes"], 135)
        # Escalated cooldown that the fleet cannot cover is reported
        # infeasible instead of being silently scheduled into.
        result = rotation_feasibility(
            2, shift_minutes=180, run_cap_minutes=120, cooldown_minutes=135)
        self.assertFalse(result["feasible"])
        self.assertTrue(any("cooldown" in p for p in result["problems"]))
        # Duty + next both in (escalated) cooldown: third machine covers.
        fake = FakePlatform({"a": "cooldown", "b": "cooldown",
                             "c": "suspended"})
        d = plan(Keeper(fake), dict(fake.states))
        self.assertEqual([x for x in actions(d) if x[0] == "resume"],
                         [("resume", "c")])

    def test_b14_two_machines_fail_simultaneously(self):
        for states in ({"a": "down", "b": "down", "c": "suspended"},
                       {"a": "down", "b": "cooldown", "c": "suspended"},
                       {"a": "cooldown", "b": "down", "c": "suspended"}):
            fake = FakePlatform(states)
            d = plan(Keeper(fake), dict(states))
            wakes = [x for x in actions(d) if x[0] in ("resume", "start")]
            self.assertEqual(wakes, [("resume", "c")], states)  # exactly one

    def test_b15_all_three_cooldown_no_hammering(self):
        states = {"a": "cooldown", "b": "cooldown", "c": "cooldown"}
        fake = FakePlatform(states)
        k = Keeper(fake)
        d = plan(k, dict(states))
        self.assertEqual(actions(d), [("none", None)])  # nothing to wake
        k.execute(d, api_ok=True, tick_id="b15")
        self.assertEqual(fake.calls, [])  # no resume hammering in cooldown

    def test_b16_keeper_and_sentinel_both_down_recovery(self):
        # While both are down nothing can act (physical limit, see doc);
        # what must hold is recovery: state survives, replayed ticks do
        # not re-execute, and cold start resumes exactly the duty.
        with tempfile.TemporaryDirectory() as td:
            path = str(Path(td) / "keeper.json")
            fake = FakePlatform({"b": "suspended"})
            Keeper(fake, state_path=path).execute(
                [KeeperDecision("resume", "b", "prewarm")],
                api_ok=True, tick_id="before-outage")
            self.assertEqual(fake.calls, [("resume", "b")])
            # Long outage: every machine idle-paused.  Keeper returns.
            fake2 = FakePlatform({"a": "suspended", "b": "suspended",
                                  "c": "suspended"})
            k2 = Keeper(fake2, state_path=path)
            k2.execute([KeeperDecision("resume", "b", "prewarm")],
                       api_ok=True, tick_id="before-outage")  # replay
            self.assertEqual(fake2.calls, [])
            d = plan(k2, dict(fake2.states), into=0.0, until=105.0)
            k2.execute(d, api_ok=True, tick_id="after-outage")
            self.assertEqual(fake2.calls, [("resume", "a")])  # duty only

    def test_b17_platform_cap_lowered(self):
        # Cap cut 480 -> 90: effective duty shrinks, PAD line moves up.
        self.assertEqual(eff_duty_minutes(180, 480, pad_minutes=15), 180)
        self.assertEqual(eff_duty_minutes(180, 90, pad_minutes=15), 75)
        self.assertTrue(should_pad_handover(80, 90, pad_minutes=15))
        self.assertFalse(should_pad_handover(80, 480, pad_minutes=15))
        # Keeper hands over early under the lowered cap instead of
        # letting the duty run into a forced cooldown.
        fake = FakePlatform({"a": "running", "b": "suspended",
                             "c": "suspended"})
        d = plan(Keeper(fake), dict(fake.states), into=70.0, until=100.0,
                 run_minutes={"a": 80.0}, run_cap_minutes=90.0,
                 pad_minutes=15.0)
        self.assertIn(("resume", "b"), actions(d))
        self.assertTrue(any(x.reason == "pad_early_handover" for x in d), d)
        # And feasibility re-check flags parameter sets the lowered cap
        # made impossible.
        self.assertFalse(rotation_feasibility(
            2, shift_minutes=180, run_cap_minutes=60)["feasible"])

    def test_b18_traffic_burst_single_wake_invariant(self):
        # Burst-side limiting lives at the entry (see doc); the keeper
        # invariant under a flood of duplicate/extra decisions is:
        # at most one wake per tick, extras reported not executed.
        fake = FakePlatform({"b": "suspended", "c": "suspended"})
        decisions = [KeeperDecision("resume", "b", "burst")] * 50 + \
                    [KeeperDecision("resume", "c", "burst")]
        done = Keeper(fake).execute(decisions, api_ok=True, tick_id="b18")
        self.assertEqual(fake.calls, [("resume", "b")])
        self.assertTrue(any(x.startswith("skipped_extra_wake:resume:c")
                            for x in done), done)

    def test_b19_crawler_hitting_resting_machine(self):
        # Keeper never probes the resting machine (A11); if a crawler
        # already woke the next duty and its run clock is near the cap,
        # prewarm prefers a fully-rested cover candidate instead of
        # handing over to a machine about to cool down.
        fake = FakePlatform({"a": "running", "b": "running",
                             "c": "suspended"})
        d = plan(Keeper(fake), dict(fake.states), into=102.0, until=3.0,
                 run_minutes={"a": 100.0, "b": 110.0},
                 run_cap_minutes=120.0, pad_minutes=15.0)
        self.assertIn(("resume", "c"), actions(d))
        self.assertNotIn(("resume", "b"), actions(d))


if __name__ == "__main__":
    unittest.main()
