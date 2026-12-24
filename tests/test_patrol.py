import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from patrol import (  # noqa: E402
    AlertDeduper,
    ObservationCounters,
    config_completeness,
    may_probe_peer_status,
    normalize_status,
    parse_status_payload,
    pending_reconcile_decision,
    unreachable_alert_decision,
)

ROSTER = ["machine-a", "machine-b", "machine-c"]
RECEIVERS = {name: f"https://{name}.example.com/receive"
             for name in ROSTER}


class ConfigCompletenessTests(unittest.TestCase):
    def test_complete_roster_not_degraded(self):
        result = config_completeness(ROSTER, "machine-a", RECEIVERS)
        self.assertFalse(result["degraded"])
        self.assertEqual(result["missing"], [])
        self.assertEqual(result["reasons"], [])

    def test_missing_one_peer_is_persistent_degraded(self):
        receivers = {k: v for k, v in RECEIVERS.items()
                     if k != "machine-c"}
        result = config_completeness(ROSTER, "machine-a", receivers)
        self.assertTrue(result["degraded"])
        self.assertEqual(result["missing"], ["machine-c"])
        self.assertIn("missing_receivers", result["reasons"])

    def test_missing_self_receiver_degrades(self):
        receivers = {k: v for k, v in RECEIVERS.items()
                     if k != "machine-a"}
        result = config_completeness(ROSTER, "machine-a", receivers)
        self.assertTrue(result["degraded"])
        self.assertEqual(result["missing"], ["machine-a"])

    def test_self_not_in_roster_degrades_even_with_receivers(self):
        result = config_completeness(ROSTER, "machine-z", RECEIVERS)
        self.assertTrue(result["degraded"])
        self.assertIn("self_not_in_roster", result["reasons"])

    def test_empty_or_useless_receiver_is_invalid_not_coverage(self):
        for bad in ("", "   ", None, True, {}, {"endpoint": ""},
                    {"other": "x"}, 42):
            receivers = dict(RECEIVERS, **{"machine-b": bad})
            result = config_completeness(ROSTER, "machine-a", receivers)
            self.assertTrue(result["degraded"], bad)
            self.assertEqual(result["invalid"], ["machine-b"], bad)

    def test_mapping_receiver_with_endpoint_is_valid(self):
        receivers = dict(RECEIVERS,
                         **{"machine-b": {"endpoint": "https://x.example.com"}})
        self.assertFalse(
            config_completeness(ROSTER, "machine-a", receivers)["degraded"])

    def test_unknown_receiver_degrades(self):
        receivers = dict(RECEIVERS,
                         **{"machine-old": "https://old.example.com"})
        result = config_completeness(ROSTER, "machine-a", receivers)
        self.assertTrue(result["degraded"])
        self.assertEqual(result["unknown"], ["machine-old"])

    def test_malformed_arguments_raise(self):
        with self.assertRaises(ValueError):
            config_completeness([], "machine-a", RECEIVERS)
        with self.assertRaises(ValueError):
            config_completeness(["machine-a", "machine-a"],
                                "machine-a", RECEIVERS)
        with self.assertRaises(ValueError):
            config_completeness("machine-a", "machine-a", RECEIVERS)
        with self.assertRaises(ValueError):
            config_completeness(ROSTER, "", RECEIVERS)
        with self.assertRaises(ValueError):
            config_completeness(ROSTER, "machine-a", ["machine-a"])


class PendingReconcileTests(unittest.TestCase):
    def decide(self, pending, peer, *, eff=True, window=False):
        return pending_reconcile_decision(
            pending, peer, peer_is_effective_duty=eff,
            in_handover_window=window)

    def test_peer_equal_or_newer_clears_without_resend(self):
        self.assertEqual(self.decide(1000, 1000)["action"], "clear")
        self.assertEqual(self.decide(1000, 1001)["action"], "clear")

    def test_peer_behind_resends(self):
        result = self.decide(1000, 999)
        self.assertEqual(result["action"], "resend")
        self.assertEqual(result["peer_epoch"], 999.0)

    def test_iso_generated_at_parsed_as_epoch(self):
        # 1970-01-01T00:16:40Z == epoch 1000.
        result = self.decide(1000, "1970-01-01T00:16:40Z")
        self.assertEqual(result["action"], "clear")
        self.assertEqual(result["peer_epoch"], 1000.0)
        result = self.decide(1001, "1970-01-01T01:16:40+01:00")
        self.assertEqual(result["action"], "resend")

    def test_unparseable_never_clears(self):
        for bad in (None, "", "not-a-time", "2026-01-01T00:00:00",
                    True, {}, [], -5, float("nan"), float("inf")):
            result = self.decide(1000, bad)
            self.assertEqual(result["action"], "hold", bad)
            self.assertEqual(result["reason"],
                             "peer_generated_at_unparseable", bad)

    def test_resting_peer_is_never_probed_or_cleared(self):
        # Even values that would clear must hold outside an
        # allowed window: reconciliation must not become a
        # resting-machine probe.
        result = self.decide(1000, 2000, eff=False, window=False)
        self.assertEqual(result["action"], "hold")
        self.assertEqual(result["reason"],
                         "peer_not_probeable_do_not_touch")
        self.assertIsNone(result["peer_epoch"])

    def test_handover_window_allows_reconcile(self):
        result = self.decide(1000, 2000, eff=False, window=True)
        self.assertEqual(result["action"], "clear")

    def test_may_probe_gate(self):
        self.assertTrue(may_probe_peer_status(
            peer_is_effective_duty=True, in_handover_window=False))
        self.assertTrue(may_probe_peer_status(
            peer_is_effective_duty=False, in_handover_window=True))
        self.assertFalse(may_probe_peer_status(
            peer_is_effective_duty=False, in_handover_window=False))
        with self.assertRaises(ValueError):
            may_probe_peer_status(peer_is_effective_duty=1,
                                  in_handover_window=False)

    def test_bad_pending_epoch_raises(self):
        for bad in (-1, "1000", True, None, float("nan")):
            with self.assertRaises(ValueError):
                self.decide(bad, 2000)


class AlertDeduperTests(unittest.TestCase):
    def test_first_alert_notifies_repeat_suppressed(self):
        deduper = AlertDeduper()
        first = deduper.observe("machine-b:unreachable", "alerting",
                                1000, detail={"duration_seconds": 240})
        self.assertTrue(first["notify"])
        self.assertEqual(first["detail"], {"duration_seconds": 240})
        self.assertEqual(first["last_notified"], 1000.0)
        second = deduper.observe("machine-b:unreachable", "alerting", 1060)
        self.assertFalse(second["notify"])
        self.assertEqual(second["last_notified"], 1000.0)

    def test_signatures_are_independent(self):
        deduper = AlertDeduper()
        self.assertTrue(deduper.observe("a:fault", "alerting", 100)["notify"])
        self.assertTrue(deduper.observe("b:fault", "alerting", 100)["notify"])
        self.assertFalse(deduper.observe("a:fault", "alerting", 200)["notify"])
        deduper.observe("a:fault", "healthy", 300)
        # b is still open; a is a new incident and notifies again.
        self.assertFalse(deduper.observe("b:fault", "alerting", 400)["notify"])
        self.assertTrue(deduper.observe("a:fault", "alerting", 400)["notify"])

    def test_only_healthy_clears(self):
        for state in ("unchecked", "sleeping", "unreachable"):
            deduper = AlertDeduper()
            deduper.observe("sig", "alerting", 100)
            kept = deduper.observe("sig", state, 200)
            self.assertFalse(kept["notify"], state)
            self.assertEqual(kept["last_notified"], 100.0, state)
            self.assertFalse(
                deduper.observe("sig", "alerting", 300)["notify"], state)
            deduper.observe("sig", "healthy", 400)
            self.assertTrue(
                deduper.observe("sig", "alerting", 500)["notify"], state)

    def test_unchecked_before_any_alert_does_not_notify_or_arm(self):
        deduper = AlertDeduper()
        result = deduper.observe("sig", "unchecked", 100)
        self.assertFalse(result["notify"])
        self.assertIsNone(result["last_notified"])
        self.assertTrue(deduper.observe("sig", "alerting", 200)["notify"])

    def test_renotify_interval(self):
        deduper = AlertDeduper(renotify_after_seconds=3600)
        self.assertTrue(deduper.observe("sig", "alerting", 0)["notify"])
        self.assertFalse(deduper.observe("sig", "alerting", 3599)["notify"])
        again = deduper.observe("sig", "alerting", 3600)
        self.assertTrue(again["notify"])
        self.assertEqual(again["last_notified"], 3600.0)

    def test_clock_backwards_never_renotifies(self):
        deduper = AlertDeduper(renotify_after_seconds=60)
        deduper.observe("sig", "alerting", 1000)
        self.assertFalse(deduper.observe("sig", "alerting", 500)["notify"])

    def test_recovery_notification_opt_in(self):
        quiet = AlertDeduper()
        quiet.observe("sig", "alerting", 100)
        self.assertFalse(quiet.observe("sig", "healthy", 200)["notify"])
        loud = AlertDeduper(notify_recovery=True)
        loud.observe("sig", "alerting", 100)
        recovered = loud.observe("sig", "healthy", 200)
        self.assertTrue(recovered["notify"])
        self.assertTrue(recovered["recovery"])
        # Healthy again with nothing open: no second recovery.
        self.assertFalse(loud.observe("sig", "healthy", 300)["notify"])

    def test_state_round_trip(self):
        deduper = AlertDeduper(renotify_after_seconds=3600)
        deduper.observe("sig", "alerting", 100)
        restored = AlertDeduper.from_dict(deduper.to_dict())
        self.assertEqual(restored.open_signatures(), {"sig": 100.0})
        self.assertFalse(restored.observe("sig", "alerting", 200)["notify"])
        with self.assertRaises(ValueError):
            AlertDeduper.from_dict({"last_notified": {"sig": "soon"}})
        with self.assertRaises(ValueError):
            AlertDeduper.from_dict({"surprise": {}})

    def test_bad_inputs_raise(self):
        deduper = AlertDeduper()
        with self.assertRaises(ValueError):
            deduper.observe("", "alerting", 100)
        with self.assertRaises(ValueError):
            deduper.observe("sig", "probably-fine", 100)
        with self.assertRaises(ValueError):
            deduper.observe("sig", "alerting", -1)
        with self.assertRaises(ValueError):
            AlertDeduper(renotify_after_seconds=0)


class UnreachableGraceTests(unittest.TestCase):
    def decide(self, **overrides):
        kwargs = {"unreachable_since": 1000, "now": 1060,
                  "consecutive_unreachable_rounds": 1,
                  "just_woken_at": 1000}
        kwargs.update(overrides)
        return unreachable_alert_decision(**kwargs)

    def test_within_grace_first_round_is_log_only(self):
        result = self.decide()
        self.assertFalse(result["alert"])
        self.assertTrue(result["log_only"])
        self.assertEqual(result["duration_seconds"], 60.0)
        self.assertEqual(result["reason"], "within_wake_grace")

    def test_grace_boundary_still_grace_then_alerts(self):
        self.assertFalse(self.decide(now=1180)["alert"])  # exactly 180s
        result = self.decide(now=1181)
        self.assertTrue(result["alert"])
        self.assertEqual(result["reason"], "grace_expired")
        self.assertEqual(result["duration_seconds"], 181.0)

    def test_second_consecutive_round_alerts_inside_grace(self):
        result = self.decide(consecutive_unreachable_rounds=2)
        self.assertTrue(result["alert"])
        self.assertEqual(result["reason"], "consecutive_rounds")
        self.assertEqual(result["duration_seconds"], 60.0)

    def test_no_wake_time_measures_grace_from_unreachable_since(self):
        result = self.decide(just_woken_at=None, now=1200)
        self.assertTrue(result["alert"])
        self.assertEqual(result["duration_seconds"], 200.0)

    def test_not_unreachable_never_alerts(self):
        result = self.decide(unreachable_since=None,
                             consecutive_unreachable_rounds=5, now=99999)
        self.assertFalse(result["alert"])
        self.assertFalse(result["log_only"])

    def test_future_since_clamped_by_clock_skew(self):
        result = self.decide(unreachable_since=2000, now=1500,
                             just_woken_at=2000)
        self.assertFalse(result["alert"])
        self.assertEqual(result["duration_seconds"], 0.0)

    def test_custom_grace_and_bad_inputs(self):
        self.assertTrue(self.decide(now=1031, grace_seconds=30)["alert"])
        with self.assertRaises(ValueError):
            self.decide(consecutive_unreachable_rounds=0)
        with self.assertRaises(ValueError):
            self.decide(consecutive_unreachable_rounds=True)
        with self.assertRaises(ValueError):
            self.decide(grace_seconds=-1)


class ObservationCountersTests(unittest.TestCase):
    def test_counts_zero_filled_and_windowed(self):
        counters = ObservationCounters()
        self.assertTrue(counters.begin_window("round-1"))
        self.assertFalse(counters.begin_window("round-1"))
        counters.record("status_fetch_failed")
        counters.record("status_fetch_failed", 2)
        counters.record("eff_unconfirmed")
        snapshot = counters.snapshot()
        self.assertEqual(snapshot["window_id"], "round-1")
        self.assertEqual(snapshot["counts"], {
            "status_fetch_failed": 3,
            "pad_probe_failed": 0,
            "eff_unconfirmed": 1,
        })
        self.assertTrue(counters.begin_window("round-2"))
        self.assertEqual(counters.snapshot()["counts"],
                         {"status_fetch_failed": 0,
                          "pad_probe_failed": 0,
                          "eff_unconfirmed": 0})

    def test_unknown_counter_and_bad_amount_raise(self):
        counters = ObservationCounters()
        with self.assertRaises(ValueError):
            counters.record("status_fetch_failde")  # typo must not fork
        with self.assertRaises(ValueError):
            counters.record("pad_probe_failed", 0)
        with self.assertRaises(ValueError):
            counters.record("pad_probe_failed", True)

    def test_state_round_trip(self):
        counters = ObservationCounters(window_id="round-1")
        counters.record("pad_probe_failed", 4)
        restored = ObservationCounters.from_dict(counters.to_dict())
        self.assertEqual(restored.snapshot(), counters.snapshot())
        self.assertFalse(restored.begin_window("round-1"))
        with self.assertRaises(ValueError):
            ObservationCounters.from_dict(
                {"counts": {"invented_counter": 1}})
        with self.assertRaises(ValueError):
            ObservationCounters.from_dict(
                {"counts": {"pad_probe_failed": -1}})


class StatusEnumTests(unittest.TestCase):
    KNOWN = ("ok", "collision", "cooldown", "unreachable")

    def test_exact_known_status(self):
        self.assertEqual(normalize_status("collision", self.KNOWN),
                         {"status": "collision", "stale": False,
                          "raw": "collision"})

    def test_stale_variant_keeps_stale_flag(self):
        # The core lesson: collision-stale must not collapse
        # into a live collision.
        result = normalize_status("collision-stale", self.KNOWN)
        self.assertEqual(result["status"], "collision")
        self.assertTrue(result["stale"])
        self.assertEqual(result["raw"], "collision-stale")

    def test_listing_variant_as_known_still_marks_stale(self):
        result = normalize_status(
            "collision-stale", self.KNOWN + ("collision-stale",))
        self.assertTrue(result["stale"])

    def test_unknown_status_rejected_not_passed_through(self):
        for bad in ("meltdown", "collision-ish", "unknown-stale",
                    "collision-stale-stale", "", "  ", None, 3, True):
            with self.assertRaises(ValueError, msg=repr(bad)):
                normalize_status(bad, self.KNOWN)

    def test_payload_normalised_copy_and_whole_rejection(self):
        payload = {"status": "collision-stale", "machine": "machine-b"}
        result = parse_status_payload(payload, self.KNOWN)
        self.assertEqual(result["status"], "collision")
        self.assertTrue(result["status_stale"])
        self.assertEqual(result["status_raw"], "collision-stale")
        self.assertEqual(payload["status"], "collision-stale")  # untouched
        with self.assertRaises(ValueError):
            parse_status_payload({"status": "meltdown", "machine": "x"},
                                 self.KNOWN)
        with self.assertRaises(ValueError):
            parse_status_payload({"machine": "x"}, self.KNOWN)
        with self.assertRaises(ValueError):
            parse_status_payload("collision", self.KNOWN)

    def test_custom_field_name(self):
        result = parse_status_payload({"state": "ok"}, self.KNOWN,
                                      field="state")
        self.assertEqual(result["state"], "ok")
        self.assertFalse(result["state_stale"])


if __name__ == "__main__":
    unittest.main()
