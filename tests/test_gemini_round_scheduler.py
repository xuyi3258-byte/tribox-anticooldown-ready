"""Regression tests for the Gemini-audit round (scheduler/keeper).

Each test pins a verified-true audit item (or a same-class bug
found while sweeping the two files).  Items that turned out to
live in runtime/entry (handover state machine, entry-at floor,
not_ready_since, p95, candidate grace) are not covered here;
the keeper/scheduler-side analogues that DO exist are.
"""
import json
import os
import stat
import sys
import tempfile
import time
import unittest
import warnings
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))
import scheduler as _s
from keeper import (MAX_EXECUTED_TICKS, MAX_RETIRED_BOOTS, Heartbeat,
                    Keeper, KeeperDecision, _normalize_keeper_state,
                    heartbeat_is_fresh)
from scheduler import (FencingArbiter, PendingQueue, RefreshEpoch,
                       coordinator_deploy_window, generate_rotation,
                       load_config, may_touch, phase_offsets,
                       safe_window_minutes, should_pad_handover)


class FakeClient:
    def __init__(self, states=None):
        self.calls = []
        self.states = dict(states or {})

    def get_state(self, m):
        return self.states.get(m, "suspended")

    def resume(self, m):
        self.calls.append(("resume", m))
        self.states[m] = "running"

    def suspend(self, m):
        self.calls.append(("suspend", m))
        self.states[m] = "suspended"

    def start(self, m):
        self.calls.append(("start", m))
        self.states[m] = "running"


class FencingResyncTests(unittest.TestCase):
    def test_jump_rejection_recorded_and_resync_recovers(self):
        arb = FencingArbiter()
        arb.issue("h1")
        # Legit peer advanced far while we were offline: observe
        # refuses (poisoning guard) but must not lock us out
        # forever -- rejection is recorded, resync is the path.
        self.assertFalse(arb.observe("peer", 5000))
        self.assertEqual(arb.last_observe_rejection,
                         ("peer", 5000, "jump"))
        self.assertEqual(arb.current(), (1, "h1"))
        # CAS guard: wrong expected_current fails.
        self.assertFalse(arb.resync("peer", 5000, expected_current=99))
        self.assertTrue(arb.resync("peer", 5000, expected_current=1))
        self.assertEqual(arb.current(), (5000, "peer"))
        self.assertIsNone(arb.last_observe_rejection)
        # Forward-only and capped.
        self.assertFalse(arb.resync("peer", 5000))
        self.assertFalse(arb.resync("peer", 10 ** 12))

    def test_resync_persists_across_restart(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "fence.json"
            arb = FencingArbiter(state_path=path)
            arb.issue("h1")
            self.assertTrue(arb.resync("peer", 9999))
            self.assertEqual(
                FencingArbiter(state_path=path).current(),
                (9999, "peer"))

    def test_near_exhaustion_warning_and_headroom(self):
        arb = FencingArbiter(max_fence=1005)
        self.assertEqual(arb.headroom(), 1005)
        self.assertFalse(arb.exhaustion_warning())
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            for _ in range(6):
                arb.issue("h")
        self.assertTrue(any("nearly exhausted" in str(w.message)
                            for w in caught))
        self.assertEqual(arb.headroom(), 999)
        self.assertTrue(arb.exhaustion_warning())

    def test_disk_regression_and_holder_conflict_refused(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "fence.json"
            arb = FencingArbiter(state_path=path)
            arb.issue("h1")
            arb.issue("h1")
            # File reset backwards (stale restore): refuse.
            path.write_text(json.dumps(
                {"current_token": 1, "current_holder": "h1"}))
            with self.assertRaises(RuntimeError):
                arb.current()
            # Same token, different holder: split-brain, refuse.
            path.write_text(json.dumps(
                {"current_token": 2, "current_holder": "other"}))
            with self.assertRaises(RuntimeError):
                arb.current()

    def test_require_existing_and_dangling_symlink(self):
        with tempfile.TemporaryDirectory() as td:
            missing = Path(td) / "fence.json"
            with self.assertRaises(FileNotFoundError):
                FencingArbiter(state_path=missing,
                               require_existing=True)
            target = Path(td) / "real.json"
            target.write_text("{}")
            link = Path(td) / "link.json"
            link.symlink_to(target)
            target.unlink()
            with self.assertRaises(RuntimeError):
                FencingArbiter(state_path=link)


class PendingQueueCorruptTests(unittest.TestCase):
    def test_corruption_is_loud_and_counted(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "q.json"
            path.write_text("{corrupt")
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                q = PendingQueue(path)
            self.assertEqual(q.corrupt_isolation_count, 1)
            self.assertIn("Error", q.last_corrupt_error)
            self.assertTrue(any("corrupt pending queue" in
                                str(w.message) for w in caught))
            self.assertTrue(q.isolated_corrupt_path.exists())

    def test_corrupt_files_capped(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "q.json"
            for i in range(9):
                path.write_text("{corrupt %d" % i)
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore")
                    q = PendingQueue(path)
            corrupt = list(Path(td).glob("q.json.corrupt.*"))
            self.assertLessEqual(
                len(corrupt), _s.PENDING_QUEUE_MAX_CORRUPT_FILES)
            self.assertTrue(q.isolated_corrupt_path.exists())

    def test_item_cap_refuses_enqueue_and_isolates_oversize_file(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "q.json"
            items = [{"id": f"i{n}", "target": f"t{n}",
                      "payload": {}, "status": "pending"}
                     for n in range(_s.PENDING_QUEUE_MAX_ITEMS + 1)]
            path.write_text(json.dumps(items))
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                q = PendingQueue(path)
            self.assertIsNotNone(q.isolated_corrupt_path)
            self.assertEqual(len(q), 0)

    def test_save_past_file_cap_refused_not_isolated_later(self):
        # Enqueueing until the file would pass the read cap
        # must refuse the save, not write a file the next load
        # isolates wholesale.  Shrink the cap for the test.
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "q.json"
            q = PendingQueue(path)
            q.enqueue("a", {"v": "x" * 5000})
            orig = _s.PENDING_QUEUE_MAX_FILE_BYTES
            _s.PENDING_QUEUE_MAX_FILE_BYTES = 6000
            try:
                with self.assertRaises(ValueError):
                    q.enqueue("b", {"v": "y" * 5000})
            finally:
                _s.PENDING_QUEUE_MAX_FILE_BYTES = orig
            # Disk and memory still agree; queue still loads.
            self.assertEqual(len(PendingQueue(path)), 1)

    def test_signature_cache_and_external_change_seen(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "q.json"
            q1 = PendingQueue(path)
            q1.enqueue("a", {"v": 1})
            q2 = PendingQueue(path)
            q2.enqueue("b", {"v": 2})
            # q1 must see q2's write (signature changed)...
            self.assertEqual(len(q1.pending()), 2)
            # ...and repeated reads of an unchanged file work.
            self.assertEqual(len(q1.pending()), 2)
            claimed = q1.claim(now=1000)
            self.assertTrue(q1.mark_done(
                claimed["id"], claimed["claim_token"]))

    def test_oversized_int_sentinel_never_retained(self):
        # Oversized int in unknown junk: stripped, queue loads,
        # re-save works (sentinel never reaches the encoder).
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "q.json"
            big = "9" * 5000
            path.write_text(
                '[{"id": "i1", "target": "a", "payload": {},'
                ' "status": "pending", "junk": ' + big + "}]")
            q = PendingQueue(path)
            self.assertIsNone(q.isolated_corrupt_path)
            q.enqueue("b", {"v": 1})
            self.assertEqual(len(PendingQueue(path)), 2)
            # Oversized int as claim_token: corruption, isolated.
            path.write_text(
                '[{"id": "i1", "target": "a", "payload": {},'
                ' "status": "pending", "claim_token": ' + big +
                ', "claim_expires_at": 9999999999}]')
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                q2 = PendingQueue(path)
            self.assertIsNotNone(q2.isolated_corrupt_path)

    def test_claim_token_validation(self):
        with tempfile.TemporaryDirectory() as td:
            q = PendingQueue(Path(td) / "q.json")
            q.enqueue("a", {})
            claimed = q.claim(now=1000)
            for bad in (None, "", "x" * 300, "tökén", 123):
                self.assertFalse(q.mark_done(claimed["id"], bad))
                self.assertFalse(q.renew_claim(
                    claimed["id"], bad, now=1001))
                self.assertFalse(q.release_claim(
                    claimed["id"], bad))
            self.assertTrue(q.mark_done(
                claimed["id"], claimed["claim_token"]))


class ExecutedTicksCapacityTests(unittest.TestCase):
    def test_capacity_covers_seven_days_at_60s_tick(self):
        # 7 days at one tick/minute = 10,080 ticks; the ledger
        # must retain all of them (old cap: 1,000 ~ 16.7 h).
        now = time.time()
        ticks = {f"tick-{n}": now - n * 60
                 for n in range(10_080)}
        pruned = Keeper._pruned_ticks(ticks, now=now)
        self.assertEqual(len(pruned), 10_080)
        self.assertGreaterEqual(MAX_EXECUTED_TICKS, 10_080)

    def test_age_and_byte_bounds(self):
        now = time.time()
        old = {"ancient": now - 8 * 24 * 3600, "fresh": now}
        self.assertEqual(set(Keeper._pruned_ticks(old, now=now)),
                         {"fresh"})
        long_ids = {("t" * 250) + str(n): now - n
                    for n in range(MAX_EXECUTED_TICKS)}
        pruned = Keeper._pruned_ticks(long_ids, now=now)
        self.assertLess(len(pruned), MAX_EXECUTED_TICKS)
        self.assertLessEqual(
            sum(len(k) + 32 for k in pruned), 768 * 1024)


class NormalizeRejectTests(unittest.TestCase):
    def _state(self, **over):
        base = {"heartbeats": {}, "executed_ticks": {},
                "tick_seq": 0, "pending_intent": None,
                "retired_boots": {}}
        base.update(over)
        return base

    def test_retired_boots_over_cap_rejected_not_truncated(self):
        boots = [f"boot-{n}" for n in range(MAX_RETIRED_BOOTS + 1)]
        with self.assertRaises(ValueError):
            _normalize_keeper_state(
                self._state(retired_boots={"a": boots}))

    def test_future_timestamps_rejected_not_clamped(self):
        future = time.time() + 100_000
        with self.assertRaises(ValueError):
            _normalize_keeper_state(
                self._state(executed_ticks={"t": future}))
        with self.assertRaises(ValueError):
            _normalize_keeper_state(self._state(pending_intent={
                "tick_id": "t", "seq": 1, "at": future,
                "actions": [["resume", "b", "x"]]}))
        with self.assertRaises(ValueError):
            _normalize_keeper_state(self._state(heartbeats={"a": {
                "machine_id": "a", "boot_id": "b", "seq": 0,
                "monotonic_ts": 1.0, "wall_ts": future,
                "fence_token": 0, "state": "running"}}))

    def test_heartbeat_missing_fence_or_state_rejected(self):
        hb = {"machine_id": "a", "boot_id": "b", "seq": 0,
              "monotonic_ts": 1.0, "wall_ts": time.time()}
        with self.assertRaises(ValueError):
            _normalize_keeper_state(self._state(heartbeats={"a": hb}))

    def test_pending_intent_digest_tamper_rejected(self):
        with tempfile.TemporaryDirectory() as td:
            path = str(Path(td) / "k.json")
            client = FakeClient({"a": "running", "b": "suspended"})
            keeper = Keeper(client, state_path=path)

            class Crash(FakeClient):
                def resume(self, m):
                    # Process death, not a caught API error:
                    # execute() must not ledger/clear the intent.
                    raise SystemExit("crash mid-tick")
            keeper.client = Crash({"a": "running", "b": "suspended"})
            with self.assertRaises(SystemExit):
                keeper.execute([KeeperDecision("resume", "b", "x")],
                               api_ok=True, tick_id="t-1")
            # Intent persisted with digest before the call.
            data = json.loads(Path(path).read_text())
            self.assertIn("digest", data["pending_intent"])
            # Tamper with the actions: load must refuse replay.
            data["pending_intent"]["actions"] = \
                [["suspend", "a", "evil"]]
            Path(path).write_text(json.dumps(data))
            with self.assertRaises(ValueError):
                Keeper(FakeClient(), state_path=path)


class PendingIntentBlockingTests(unittest.TestCase):
    def test_info_and_explicit_discard_unblocks(self):
        with tempfile.TemporaryDirectory() as td:
            path = str(Path(td) / "k.json")
            keeper = Keeper(FakeClient(), state_path=path)
            keeper._pending_intent = {
                "tick_id": "t-old", "seq": 1,
                "actions": [["resume", "b", "x"]],
                "at": time.time() - 600}
            keeper._persist()
            out = keeper.execute(
                [KeeperDecision("resume", "c", "y")],
                api_ok=True, tick_id="t-new")
            self.assertEqual(out, ["pending_intent_unresolved:t-old"])
            info = keeper.pending_intent_info()
            self.assertEqual(info["tick_id"], "t-old")
            self.assertGreaterEqual(info["age_seconds"], 590)
            # Wrong tick id cannot discard.
            self.assertFalse(keeper.discard_pending_intent("t-nope"))
            self.assertTrue(keeper.discard_pending_intent("t-old"))
            self.assertIsNone(keeper.pending_intent_info())
            # Discarded tick is ledgered: never replays.
            out = keeper.execute(
                [KeeperDecision("resume", "b", "x")],
                api_ok=True, tick_id="t-old")
            self.assertEqual(out, [])
            # New work unblocked.
            out = keeper.execute(
                [KeeperDecision("resume", "c", "y")],
                api_ok=True, tick_id="t-new")
            self.assertEqual(out, ["resume:c:y"])


class ExecuteBudgetTests(unittest.TestCase):
    def test_max_duration_stops_new_calls_and_keeps_intent(self):
        with tempfile.TemporaryDirectory() as td:
            path = str(Path(td) / "k.json")

            class Slow(FakeClient):
                def get_state(self, m):
                    time.sleep(0.05)
                    return super().get_state(m)
            client = Slow({"a": "running", "b": "suspended"})
            keeper = Keeper(client, state_path=path)
            out = keeper.execute(
                [KeeperDecision("resume", "b", "x"),
                 KeeperDecision("suspend", "a", "y")],
                api_ok=True, tick_id="t-slow",
                max_duration_seconds=0.01)
            # First call starts inside budget; the suspend must
            # not start after it, and the tick stays retryable.
            self.assertTrue(any(o.startswith("timeout:")
                                for o in out), out)
            self.assertNotIn(("suspend", "a"), client.calls)
            self.assertIsNotNone(keeper.pending_intent_info())
            # Retry without budget completes via recovery.
            keeper.client = FakeClient(
                {"a": "running", "b": "running"})
            out = keeper.execute([], api_ok=True, tick_id="t-slow")
            self.assertIn("suspend:a:y", out)


class MayTouchAgeTests(unittest.TestCase):
    def test_stale_state_never_touches(self):
        base = dict(api_ok=True, is_duty=True,
                    minutes_into_shift=10, eff_duty=105)
        self.assertTrue(may_touch("running", **base))
        self.assertTrue(may_touch(
            "running", state_age_seconds=60, **base))
        self.assertFalse(may_touch(
            "running", state_age_seconds=10_000, **base))
        self.assertFalse(may_touch(
            "running", state_age_seconds=-1, **base))
        self.assertFalse(coordinator_deploy_window(
            50, 105, coordinator_state="running",
            state_age_seconds=10_000))
        self.assertTrue(coordinator_deploy_window(
            50, 105, coordinator_state="running",
            state_age_seconds=10))

    def test_giant_prewarm_cannot_touch_resting(self):
        self.assertFalse(may_touch(
            "running", api_ok=True, is_duty=False,
            minutes_until_own_shift=10 ** 9,
            prewarm_minutes=10 ** 12))

    def test_plan_stale_snapshot_plans_nothing(self):
        keeper = Keeper(FakeClient())
        decisions = keeper.plan(
            api_ok=True,
            states={"a": "down", "b": "suspended"},
            duty_id="a", next_duty_id="b",
            minutes_into_shift=10, eff_duty=105,
            minutes_until_handover=95,
            states_age_seconds=10_000)
        self.assertEqual(
            [(d.action, d.reason) for d in decisions],
            [("none", "stale_state_fail_closed")])


class RefreshEpochTests(unittest.TestCase):
    def test_require_existing_dangling_and_alias_lock(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "epoch.json"
            with self.assertRaises(FileNotFoundError):
                RefreshEpoch(state_path=str(path),
                             require_existing=True)
            epoch = RefreshEpoch(state_path=str(path))
            shift = epoch.begin_shift("a")
            # Symlink alias shares state (and lock) with target.
            link = Path(td) / "link.json"
            link.symlink_to(path)
            alias = RefreshEpoch(state_path=str(link))
            self.assertEqual(alias.current_epoch, shift)
            self.assertTrue(alias.claim("a", shift, "job"))
            self.assertFalse(epoch.claim("a", shift, "job"))
            # Dangling symlink refuses to reset.
            path.unlink()
            with self.assertRaises(RuntimeError):
                RefreshEpoch(state_path=str(link))

    def test_epoch_and_job_caps(self):
        epoch = RefreshEpoch(current_epoch=RefreshEpoch.MAX_EPOCH,
                             owner="a")
        with self.assertRaises(RuntimeError):
            epoch.begin_shift("b")
        with self.assertRaises(ValueError):
            RefreshEpoch(current_epoch=RefreshEpoch.MAX_EPOCH + 1)


class SymlinkAliasTests(unittest.TestCase):
    def test_same_file_alias_symlink_plus_hardlink(self):
        with tempfile.TemporaryDirectory() as td:
            real = Path(td) / "real.json"
            real.write_text("{}")
            hard = Path(td) / "hard.json"
            os.link(real, hard)
            link = Path(td) / "link.json"
            link.symlink_to(real)
            self.assertTrue(_s._same_file_alias(link, hard))
            other = Path(td) / "other.json"
            other.write_text("{}")
            self.assertFalse(_s._same_file_alias(link, other))

    def test_atomic_write_permissions_and_nested_dirs(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "a" / "b" / "c" / "state.json"
            _s._atomic_write_json(path, {"x": 1})
            self.assertEqual(
                stat.S_IMODE(path.stat().st_mode), 0o600)
            self.assertEqual(json.loads(path.read_text()), {"x": 1})
            with self.assertRaises(ValueError):
                _s._atomic_write_json(
                    Path(td) / "big.json",
                    {"x": "y" * (_s.MAX_STATE_FILE_BYTES + 1)})

    def test_lockfile_symlink_refused(self):
        with tempfile.TemporaryDirectory() as td:
            victim = Path(td) / "victim"
            victim.write_text("keep")
            lock = Path(td) / "state.json.lock"
            lock.symlink_to(victim)
            with self.assertRaises(OSError):
                with _s._file_lock(Path(td) / "state.json"):
                    pass
            self.assertEqual(victim.read_text(), "keep")


class HeartbeatDriftTests(unittest.TestCase):
    def test_monotonic_jump_poisons_no_longer(self):
        now = time.time()
        prev = Heartbeat("a", "boot", 10, 1000.0, now - 60)
        forged = Heartbeat("a", "boot", 11, 1000.0 + 3600, now)
        self.assertFalse(heartbeat_is_fresh(prev, forged,
                                            now_wall=now))
        legit = Heartbeat("a", "boot", 11, 1060.0, now)
        self.assertTrue(heartbeat_is_fresh(prev, legit,
                                           now_wall=now))

    def test_seq_jump_rate_bounded(self):
        now = time.time()
        prev = Heartbeat("a", "boot", 10, 1000.0, now - 1)
        forged = Heartbeat("a", "boot", 10 + 50_000, 1001.0, now)
        self.assertFalse(heartbeat_is_fresh(prev, forged,
                                            now_wall=now))
        # Long outage: seq and wall grow together, still fresh.
        prev_old = Heartbeat("a", "boot", 10, 1000.0, now - 86_400)
        back = Heartbeat("a", "boot", 10 + 50_000,
                         1000.0 + 86_400, now)
        self.assertTrue(heartbeat_is_fresh(prev_old, back,
                                           now_wall=now))

    def test_retired_boots_kept_beyond_16(self):
        keeper = Keeper(FakeClient())
        first = Heartbeat.new("a")
        self.assertTrue(keeper.observe_heartbeat(first))
        current = first
        for _ in range(20):
            current = Heartbeat.new("a")
            self.assertTrue(keeper.observe_heartbeat(current))
        # The very first boot is still retired (cap is 64).
        replay = Heartbeat("a", first.boot_id, 0,
                           time.monotonic(), time.time())
        self.assertFalse(keeper.observe_heartbeat(replay))


class PlanMultiFaultTests(unittest.TestCase):
    def _plan(self, states, **kw):
        kw.setdefault("duty_id", "a")
        kw.setdefault("next_duty_id", "b")
        return Keeper(FakeClient()).plan(
            api_ok=True, states=states,
            minutes_into_shift=10, eff_duty=105,
            minutes_until_handover=95, **kw)

    def _wakes(self, decisions):
        return [(d.action, d.machine_id) for d in decisions
                if d.action in ("resume", "start")]

    def test_continuous_multi_machine_faults(self):
        # Duty down, next cooldown, candidate suspended: wake
        # exactly one cover.
        d = self._plan({"a": "down", "b": "cooldown",
                        "c": "suspended", "d": "suspended"})
        self.assertEqual(self._wakes(d), [("resume", "c")])
        # That cover dies too, next still cooldown: next cover.
        d = self._plan({"a": "down", "b": "cooldown",
                        "c": "down", "d": "suspended"})
        self.assertEqual(self._wakes(d), [("resume", "d")])
        # Duty down with everyone else unavailable still
        # cold-starts the duty itself (liveness).
        d = self._plan({"a": "down", "b": "cooldown",
                        "c": "cooldown", "d": "down"})
        self.assertEqual(self._wakes(d), [("start", "a")])
        # Duty in cooldown (cannot start) and no cover:
        # explicit no_cover, no wake, no touching cooldown
        # machines.
        d = self._plan({"a": "cooldown", "b": "cooldown",
                        "c": "cooldown", "d": "down"})
        self.assertEqual(self._wakes(d), [])
        self.assertEqual([(x.action, x.reason) for x in d],
                         [("none", "no_cover_available")])
        # Unknown states anywhere relevant: fail closed.
        d = self._plan({"a": "down", "b": None,
                        "c": "suspended", "d": "suspended"})
        self.assertEqual(self._wakes(d), [])

    def test_excluded_candidate_tiers_no_oscillation(self):
        states = {"a": "down", "b": "cooldown",
                  "c": "suspended", "d": "suspended"}
        # Excluded c is skipped while rested d exists, every
        # tick (no oscillation back to the flapping machine).
        for _ in range(3):
            d = self._plan(states, cover_excluded_ids=["c"])
            self.assertEqual(self._wakes(d), [("resume", "d")])
        # Only the excluded machine left: last-resort wake.
        d = self._plan({"a": "down", "b": "cooldown",
                        "c": "suspended", "d": "down"},
                       cover_excluded_ids=["c"])
        self.assertEqual(self._wakes(d), [("resume", "c")])
        # Recently-suspended + excluded: emergency still wakes
        # when nobody is serving (availability over hysteresis).
        d = self._plan({"a": "down", "b": "cooldown",
                        "c": "suspended", "d": "down"},
                       cover_excluded_ids=["c"],
                       recently_suspended_ids=["c"])
        self.assertEqual(self._wakes(d), [("resume", "c")])
        # But while a cover is confirmed serving, the recent
        # machine is NOT re-woken (wake/suspend alternation).
        d = self._plan(
            {"a": "down", "b": "cooldown",
             "c": "suspended", "d": "running"},
            serving_id="d", serving_confirmed=True,
            minutes_since_serving_switch=10,
            recently_suspended_ids=["c"],
            run_minutes={"d": 10}, run_cap_minutes=480)
        self.assertEqual(self._wakes(d), [])

    def test_serving_unconfirmed_does_not_drag_forever(self):
        # Serving cover running but unconfirmed, duty down:
        # emergency cover wake still happens (next suspended).
        d = self._plan(
            {"a": "down", "b": "suspended",
             "c": "suspended", "d": "running"},
            serving_id="d", serving_confirmed=False)
        self.assertEqual(self._wakes(d), [("resume", "b")])
        # Cold start with only recently-suspended next duty:
        # duty itself wakes, system does not stay dead.
        d = self._plan(
            {"a": "suspended", "b": "suspended"},
            recently_suspended_ids=["b"])
        self.assertEqual(self._wakes(d), [("resume", "a")])


class NumericBoundsTests(unittest.TestCase):
    def test_rotation_bounds(self):
        with self.assertRaises(ValueError):
            phase_offsets(["a", "b"], 10 ** 9)
        with self.assertRaises(ValueError):
            generate_rotation(["a", "b"], 180, rounds=10 ** 9)
        with self.assertRaises(ValueError):
            generate_rotation("ab", 180)
        with self.assertRaises(ValueError):
            safe_window_minutes(10 ** 9)
        with self.assertRaises(ValueError):
            should_pad_handover(10, 10 ** 9)
        self.assertTrue(should_pad_handover(10 ** 6, 480))

    def test_coordinator_in_all(self):
        self.assertIn("coordinator_deploy_window", _s.__all__)

    def test_load_config_holder_and_provider_type(self):
        config = {
            "machines": [
                {"id": "machine-a", "role": "service",
                 "base_url": "https://machine-a.provider.internal"},
                {"id": "machine-b", "role": "service",
                 "base_url": "https://machine-b.provider.internal"}],
            "keeper": {"holder_id": 123},
        }
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "config.json"
            path.write_text(json.dumps(config))
            with self.assertRaises(ValueError):
                load_config(path)
            config["keeper"] = {"holder_id": ""}
            config["machines"][0]["provider"] = {"type": "bogus"}
            path.write_text(json.dumps(config))
            with self.assertRaises(ValueError):
                load_config(path)
            config["machines"][0]["provider"] = {"type": "instabox"}
            path.write_text(json.dumps(config))
            load_config(path)  # clean config still loads


if __name__ == "__main__":
    unittest.main()
