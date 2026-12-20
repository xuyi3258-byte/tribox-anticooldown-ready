"""Feasibility-formula checks + simulation regression assertions.

The sim assertions pin the headline claim (extreme scenario: zero
dual/all cooldown at N=2 and N=3, fixed seed) and the e2e fault
-injection magnitude, so a scheduling/runtime change that silently
reintroduces simultaneous cooldown -- or makes the documented
simulation numbers stale -- fails loudly.  (No CI is claimed for
this repo; these run via the local unittest command in README.)
"""
import importlib.util
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from scheduler import rotation_feasibility  # noqa: E402


class FeasibilityTest(unittest.TestCase):
    def test_default_example_feasible_at_n3(self):
        r = rotation_feasibility(3, 180, 120)
        self.assertTrue(r["feasible"], r)
        self.assertEqual(r["eff_duty_minutes"], 105)
        self.assertEqual(r["rest_window_minutes"], 205)

    def test_n2_short_eff_duty_infeasible(self):
        # eff duty 40 -> resting window 35, barely above idle+prewarm.
        r = rotation_feasibility(2, 180, 55)
        self.assertFalse(r["feasible"])
        self.assertTrue(any("resting window" in p for p in r["problems"]))

    def test_long_cooldown_not_coverable_at_n2(self):
        r = rotation_feasibility(2, 180, 120, cooldown_minutes=135)
        self.assertFalse(r["feasible"])
        self.assertTrue(any("cooldown" in p for p in r["problems"]))

    def test_cooldown_cover_deducts_prewarm(self):
        # eff=105, prewarm=5, N=2: cover window is 100 minutes.
        self.assertFalse(rotation_feasibility(
            2, 180, 120, cooldown_minutes=101)["feasible"])
        self.assertTrue(rotation_feasibility(
            2, 180, 120, cooldown_minutes=100)["feasible"])

    def test_pad_must_absorb_scheduler_jitter(self):
        r = rotation_feasibility(
            3, 180, 120, scheduler_max_delay_minutes=20)
        self.assertFalse(r["feasible"])
        self.assertTrue(any("jitter" in p for p in r["problems"]))
        ok = rotation_feasibility(
            3, 180, 120, pad_minutes=35, prewarm_minutes=25,
            scheduler_max_delay_minutes=20)
        self.assertTrue(ok["feasible"], ok)


class SimRegressionTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location(
            "sim_n", ROOT / "sim" / "sim_n.py")
        cls.sim = importlib.util.module_from_spec(spec)
        sys.modules["sim_n"] = cls.sim  # dataclasses resolve via sys.modules
        spec.loader.exec_module(cls.sim)

    def test_extreme_no_dual_or_all_cooldown_n2_n3(self):
        for n in (2, 3):
            r = self.sim.simulate(n, crawler=False, seed=42)
            self.assertEqual(r.dual_cooldown_events, 0, f"N={n}")
            self.assertEqual(r.all_cooldown_events, 0, f"N={n}")

    def test_simulate_days_explicit(self):
        # Regression: "90-day" runs once simulated 30 days over a
        # 90-day denominator.  Length is now an explicit argument.
        r = self.sim.simulate(3, crawler=False, seed=42, days=2)
        self.assertEqual(r.days, 2)
        self.assertEqual(r.total_minutes, 2 * 24 * 60)
        with self.assertRaises(ValueError):
            self.sim.simulate(3, crawler=False, seed=42, days=0)

    def test_pick_next_mirrors_plan_cover_choice(self):
        Machine = self.sim.Machine
        def fleet(states, runs=None):
            ms = [Machine(i) for i in range(len(states))]
            for m, st in zip(ms, states):
                m.state = st
            for i, run in (runs or {}).items():
                ms[i].run_continuous = run
            return ms
        # next suspended wins
        self.assertEqual(self.sim.pick_next(
            fleet(["running", "suspended", "suspended"]), 0), 1)
        # next cooldown: first suspended cover in rotation order
        self.assertEqual(self.sim.pick_next(
            fleet(["down", "cooldown", "suspended", "suspended"]), 0), 2)
        # next running at PAD line + suspended cover: cover wins
        self.assertEqual(self.sim.pick_next(
            fleet(["running", "running", "suspended"], {1: 110}), 0), 2)
        # next running with room: next (no wake needed)
        self.assertEqual(self.sim.pick_next(
            fleet(["running", "running", "suspended"], {1: 10}), 0), 1)
        # nobody available
        self.assertIsNone(self.sim.pick_next(
            fleet(["down", "cooldown", "down"]), 0))

    def test_e2e_fault_injection_magnitude_pinned(self):
        # Pins sim/EXTREME_RESULTS.md + README e2e numbers
        # (14 days: 1 unavailable minute / 99.995% by serving
        # machine, dual-cooldown 0, max one wake per tick,
        # cooldown machine-minutes 0, 191 suspends) at magnitude
        # level.  The cooldown/suspend pins are the degraded-cycle
        # regression guard: before the serving-aware retire
        # suspend, the outgoing machine cooled down at its cap
        # almost every shift after the machine-down fault (5760
        # cooldown machine-minutes, only 104 suspends for 191
        # handovers).  If these numbers move materially, update
        # the docs and this pin together -- do not just widen it.
        spec = importlib.util.spec_from_file_location(
            "extreme", ROOT / "sim" / "extreme.py")
        extreme = importlib.util.module_from_spec(spec)
        sys.modules["extreme"] = extreme
        spec.loader.exec_module(extreme)
        r = extreme.e2e_fault_injection()
        self.assertEqual(r["dual_cooldown_minutes"], 0)
        self.assertLessEqual(r["max_wakes_one_tick"], 1)
        self.assertLessEqual(r["unavailable_minutes"], 10)
        self.assertGreaterEqual(r["availability"], 99.9)
        self.assertLessEqual(r["cooldown_machine_minutes"], 120)
        self.assertGreaterEqual(r["suspend_calls"], 150)
        self.assertLessEqual(r["suspend_calls"], 250)

    def test_prewarm_modelled(self):
        r = self.sim.simulate(3, crawler=False, seed=42, days=30)
        self.assertGreater(r.prewarm_resumes, 0)
        self.assertGreater(r.handovers, 0)
        # Most handovers are prewarmed; missed prewarms are the
        # API-outage minority, not the norm.
        self.assertGreater(r.prewarm_resumes, r.handovers // 2)


if __name__ == "__main__":
    unittest.main()
