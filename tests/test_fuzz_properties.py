"""Property/fuzz tests: invariants that must hold for ANY input mix.

Seeded random exploration of Keeper.plan / execute / heartbeat /
feasibility -- the class of bug external reviewers kept finding one
at a time (double wake, suspend-the-duty, crash on malformed input)
is asserted as an invariant over thousands of random cases instead.
"""
import random
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))
from keeper import Heartbeat, Keeper, KeeperDecision, heartbeat_is_fresh  # noqa: E402
from scheduler import rotation_feasibility  # noqa: E402

STATES = ["running", "suspended", "cooldown", "down", None, "bogus"]


class FakeClient:
    def __init__(self):
        self.calls = []

    def get_state(self, m):
        return "running"

    def resume(self, m):
        self.calls.append(("resume", m))

    def suspend(self, m):
        self.calls.append(("suspend", m))

    def start(self, m):
        self.calls.append(("start", m))


class PlanInvariantFuzz(unittest.TestCase):
    def test_plan_invariants_random(self):
        rng = random.Random(20261219)
        ids = ["a", "b", "c"]
        for _ in range(4000):
            states = {i: rng.choice(STATES) for i in ids}
            duty = rng.choice(ids)
            nxt = rng.choice(ids + [None])
            prev = rng.choice(ids + [None])
            k = Keeper(FakeClient(), prewarm_minutes=rng.choice([0, 5, 15]))
            d = k.plan(
                api_ok=rng.random() < 0.9, states=states, duty_id=duty,
                next_duty_id=nxt,
                minutes_into_shift=rng.uniform(-10, 200),
                eff_duty=rng.choice([0, 85, 105, 180]),
                minutes_until_handover=rng.uniform(-30, 200),
                prev_duty_id=prev,
                minutes_since_handover=rng.choice([None, rng.uniform(0, 30)]),
            )
            wakes = {x.machine_id for x in d if x.action in ("resume", "start")}
            self.assertLessEqual(len(wakes), 1, (states, duty, nxt, d))
            for x in d:
                if x.action == "suspend":
                    self.assertNotEqual(x.machine_id, duty, (states, duty, d))
                    self.assertEqual(states.get(x.machine_id), "running")
                if x.action in ("resume", "start"):
                    self.assertIn(states.get(x.machine_id),
                                  ("suspended", "down"), (states, d))
                if x.action == "probe":
                    self.assertEqual(x.machine_id, duty)
                    self.assertEqual(states.get(duty), "running")

    def test_plan_malformed_inputs_fail_closed(self):
        k = Keeper(FakeClient())
        for bad in (float("nan"), float("inf"), None, "x", True):
            d = k.plan(api_ok=True, states={"a": "suspended"}, duty_id="a",
                       next_duty_id="b", minutes_into_shift=0, eff_duty=105,
                       minutes_until_handover=bad)
            self.assertEqual([(x.action, x.reason) for x in d],
                             [("none", "invalid_input_fail_closed")])

    def test_heartbeat_replay_fuzz(self):
        rng = random.Random(7)
        hb = Heartbeat.new("a")
        for _ in range(500):
            cur = Heartbeat(
                "a", rng.choice([hb.boot_id, "other-boot"]),
                rng.choice([0, 1, 2, -1, True]),
                hb.monotonic_ts + rng.uniform(-5, 5),
                hb.wall_ts + rng.uniform(-200, 200))
            fresh = heartbeat_is_fresh(hb, cur, now_wall=hb.wall_ts + 10)
            if isinstance(cur.seq, bool) or cur.seq < 0:
                self.assertFalse(fresh)
            if cur.boot_id != hb.boot_id and cur.wall_ts < hb.wall_ts - 5:
                self.assertFalse(fresh)

    def test_feasibility_monotone_in_machines(self):
        # More machines never makes a feasible rotation infeasible
        # (rest window and cooldown cover both grow with N).
        rng = random.Random(3)
        for _ in range(200):
            kw = dict(pad_minutes=rng.choice([5, 15, 35]),
                      cooldown_minutes=rng.choice([20, 60, 135]),
                      prewarm_minutes=rng.choice([5, 25]))
            feas = [rotation_feasibility(n, 180, 120, **kw)["feasible"]
                    for n in (2, 3, 4, 5)]
            self.assertEqual(feas, sorted(feas), (kw, feas))


class PlanCoverPadFuzz(unittest.TestCase):
    def test_plan_cover_pad_fleet_invariants_random(self):
        rng = random.Random(20261220)
        ids = ["a", "b", "c", "d"]
        for _ in range(3000):
            states = {i: rng.choice(STATES) for i in ids}
            duty = rng.choice(ids)
            nxt = rng.choice(ids + [None])
            prev = rng.choice(ids + [None])
            k = Keeper(FakeClient(), prewarm_minutes=rng.choice([0, 5, 15]))
            d = k.plan(
                api_ok=True, states=states, duty_id=duty,
                next_duty_id=nxt,
                minutes_into_shift=rng.uniform(0, 200),
                eff_duty=rng.choice([85, 105, 180]),
                minutes_until_handover=rng.uniform(-30, 200),
                prev_duty_id=prev,
                minutes_since_handover=rng.choice([None, rng.uniform(0, 30)]),
                fleet_ids=ids,
                run_minutes={i: rng.uniform(0, 200) for i in ids},
                run_cap_minutes=120,
                pad_minutes=rng.choice([0, 15, 45]),
            )
            wakes = [x for x in d if x.action in ("resume", "start")]
            self.assertLessEqual(len(wakes), 1, (states, duty, nxt, d))
            for x in wakes:
                self.assertIn(states.get(x.machine_id),
                              ("suspended", "down"), (states, d))
                self.assertNotEqual(
                    x.machine_id, duty if x.action == "resume"
                    and states.get(duty) == "running" else None)
            for x in d:
                if x.action == "suspend":
                    self.assertNotEqual(x.machine_id, duty)
                    self.assertEqual(states.get(x.machine_id), "running")

    def test_execute_whitelist_single_wake_random(self):
        rng = random.Random(99)
        actions = ["probe", "resume", "suspend", "start", "none",
                    "destroy", "reboot"]
        for trial in range(500):
            states = {m: rng.choice(
                ["running", "suspended", "cooldown", "down"])
                for m in "abcd"}
            client = FakeClient()
            client.states = dict(states)
            # stateful fake local to this test
            class Stateful:
                def __init__(self, st):
                    self.states = dict(st); self.calls = []
                def get_state(self, m):
                    return self.states.get(m, "suspended")
                def resume(self, m):
                    self.calls.append(("resume", m))
                    self.states[m] = "running"
                def start(self, m):
                    self.calls.append(("start", m))
                    self.states[m] = "running"
                def suspend(self, m):
                    self.calls.append(("suspend", m))
                    self.states[m] = "suspended"
            client = Stateful(states)
            decisions = [KeeperDecision(rng.choice(actions),
                                        rng.choice(list("abcd")),
                                        "r")
                         for _ in range(rng.randint(0, 6))]
            out = Keeper(client).execute(decisions, api_ok=True,
                                         tick_id=f"t{trial}")
            wakes = [c for c in client.calls if c[0] in ("resume", "start")]
            self.assertLessEqual(len(wakes), 1, (decisions, out))
            for action, _m in client.calls:
                self.assertIn(action, ("resume", "start", "suspend"))


if __name__ == "__main__":
    unittest.main()
