import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from scheduler import (  # noqa: E402
    FencingArbiter,
    PENDING_QUEUE_MAX_PAYLOAD_EXPANDED_SIZE,
    PENDING_QUEUE_MAX_PAYLOAD_INT_DIGITS,
    coordinator_deploy_window,
    PendingQueue,
    RefreshEpoch,
    eff_duty_minutes,
    generate_pool_rotation,
    generate_rotation,
    may_touch,
    phase_offsets,
    refresh_plan,
    safe_window_minutes,
    should_pad_handover,
    load_config,
    rotation_feasibility,
)
from keeper import Heartbeat, Keeper, heartbeat_is_fresh  # noqa: E402


class RotationTests(unittest.TestCase):
    def test_phase_offset_is_one_shift_each(self):
        # Duty-start offsets match generate_rotation start times/gantt.
        self.assertEqual(
            phase_offsets(["a", "b", "c"], 105), {"a": 0.0, "b": 105.0, "c": 210.0}
        )
        table = generate_rotation(["a", "b", "c"], 105)
        self.assertEqual([e["phase_offset_minutes"] for e in table],
                         [e["start_minutes"] for e in table])

    def test_rotation_round_robin_and_resting(self):
        table = generate_rotation(["a", "b", "c"], 180, rounds=2)
        self.assertEqual([e["duty"] for e in table], ["a", "b", "c", "a", "b", "c"])
        self.assertEqual(table[0]["standby"], "b")
        self.assertEqual(table[0]["resting"], ["c"])
        self.assertEqual(table[1]["start_minutes"], 180)

    def test_rotation_requires_two(self):
        with self.assertRaises(ValueError):
            generate_rotation(["only"], 180)

    def test_pool_rotation_four_plus(self):
        table = generate_pool_rotation(["a", "b", "c", "d"], 180)
        self.assertEqual(table[0]["duty"], "a")
        self.assertEqual(table[0]["standby"], ["b"])
        self.assertEqual(sorted(table[0]["resting"]), ["c", "d"])
        with self.assertRaises(ValueError):
            generate_pool_rotation(["a", "b", "c"], 180)


class EffDutyTests(unittest.TestCase):
    def test_eff_duty_capped_by_pad(self):
        self.assertEqual(eff_duty_minutes(180, 120, pad_minutes=15), 105)
        self.assertEqual(eff_duty_minutes(180, 480, pad_minutes=15), 180)
        self.assertEqual(eff_duty_minutes(180, 240, pad_minutes=15), 180)

    def test_safe_window_two_machine_tight(self):
        self.assertEqual(safe_window_minutes(180, pad_minutes=45), 90)

    def test_pad_handover(self):
        self.assertTrue(should_pad_handover(105, 120, pad_minutes=15))
        self.assertFalse(should_pad_handover(104, 120, pad_minutes=15))
        # Misconfigured pad >= cap must not be trivially true below 0.
        self.assertFalse(should_pad_handover(-1, 10, pad_minutes=15))
        self.assertTrue(should_pad_handover(0, 10, pad_minutes=15))
        with self.assertRaises(ValueError):
            should_pad_handover(0, 120, pad_minutes=-5)


class MayTouchTests(unittest.TestCase):
    def test_duty_inside_eff_window(self):
        self.assertTrue(
            may_touch("running", api_ok=True, is_duty=True,
                      minutes_into_shift=10, eff_duty=105)
        )
        self.assertFalse(
            may_touch("running", api_ok=True, is_duty=True,
                      minutes_into_shift=106, eff_duty=105)
        )

    def test_fail_closed_on_unknown_api(self):
        self.assertFalse(
            may_touch("running", api_ok=False, is_duty=True,
                      minutes_into_shift=10, eff_duty=105)
        )

    def test_never_touch_non_running(self):
        for state in ("suspended", "cooldown", "down", None, "unknown"):
            self.assertFalse(
                may_touch(state, api_ok=True, is_duty=True,
                          minutes_into_shift=10, eff_duty=105)
            )

    def test_resting_only_in_prewarm_window(self):
        self.assertFalse(
            may_touch("running", api_ok=True, is_duty=False,
                      minutes_until_own_shift=60, prewarm_minutes=5)
        )
        self.assertTrue(
            may_touch("running", api_ok=True, is_duty=False,
                      minutes_until_own_shift=3, prewarm_minutes=5)
        )
        self.assertFalse(
            may_touch("running", api_ok=True, is_duty=False,
                      minutes_until_own_shift=None, prewarm_minutes=5)
        )


class FencingTests(unittest.TestCase):
    def test_monotonic_and_holder(self):
        arb = FencingArbiter()
        t1 = arb.issue("machine-a")
        self.assertTrue(arb.accept("machine-a", t1))
        t2 = arb.issue("machine-b")
        self.assertGreater(t2, t1)
        self.assertFalse(arb.accept("machine-a", t1))  # stale holder/token
        self.assertTrue(arb.accept("machine-b", t2))

    def test_observe_rejects_stale_and_over_max(self):
        arb = FencingArbiter(max_fence=100)
        arb.issue("machine-a")
        self.assertFalse(arb.observe("machine-b", 1))  # not newer
        self.assertFalse(arb.observe("machine-b", 10_000))  # over fence cap
        self.assertTrue(arb.observe("machine-b", 50))
        self.assertFalse(arb.accept("machine-a", 1))
        self.assertTrue(arb.accept("machine-b", 50))


class PendingQueueTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "pending.json"

    def tearDown(self):
        self.tmp.cleanup()

    def test_supersede_only_same_target(self):
        q = PendingQueue(self.path)
        q.enqueue("machine-a", {"v": 1})
        q.enqueue("machine-b", {"v": 1})
        q.enqueue("machine-a", {"v": 2})
        pending = q.pending()
        self.assertEqual(len(pending), 2)
        by_target = {p["target"]: p["payload"]["v"] for p in pending}
        self.assertEqual(by_target, {"machine-a": 2, "machine-b": 1})

    def test_pending_never_truncated(self):
        q = PendingQueue(self.path)
        for i in range(200):
            q.enqueue(f"machine-{i}", {"v": i})
        self.assertEqual(len(q.pending()), 200)
        reloaded = PendingQueue(self.path)
        self.assertEqual(len(reloaded.pending()), 200)

    def test_atomic_write_no_tmp_leftovers(self):
        q = PendingQueue(self.path)
        q.enqueue("machine-a", {"v": 1})
        leftovers = [p.name for p in Path(self.tmp.name).iterdir() if p.name not in ("pending.json", "pending.json.lock")]  # lockfile is intentional
        self.assertEqual(leftovers, [])
        self.assertEqual(json.loads(self.path.read_text())[0]["target"], "machine-a")

    def test_corrupt_file_isolated_not_crash(self):
        self.path.write_text("{not json", encoding="utf-8")
        q = PendingQueue(self.path)
        self.assertEqual(q.pending(), [])
        self.assertIsNotNone(q.isolated_corrupt_path)
        self.assertTrue(q.isolated_corrupt_path.exists())
        q.enqueue("machine-a", {"v": 1})  # queue usable after isolation
        self.assertEqual(len(q.pending()), 1)

    def test_mark_done(self):
        q = PendingQueue(self.path)
        item = q.enqueue("machine-a", {"v": 1})
        self.assertTrue(q.mark_done(item["id"]))
        self.assertEqual(q.pending(), [])
        # A done item is not superseded away by a later enqueue.
        q.enqueue("machine-a", {"v": 2})
        self.assertEqual(len(q), 2)

    @staticmethod
    def _nested(depth):
        # A dict nested exactly ``depth`` containers deep.
        value = {}
        for _ in range(depth - 1):
            value = {"n": value}
        return value

    def test_item_unknown_keys_stripped_even_deeply_nested(self):
        # Unknown item keys are stripped on load, however deep:
        # retained junk would crash deepcopy in pending()/mark_done
        # and be re-persisted by the next save.
        self.path.write_text(json.dumps([{
            "id": "item-1", "target": "machine-a",
            "payload": {"v": 1}, "status": "pending",
            "junk": self._nested(300)}]), encoding="utf-8")
        q = PendingQueue(self.path)
        self.assertIsNone(q.isolated_corrupt_path)
        self.assertEqual(q.pending(), [{
            "id": "item-1", "target": "machine-a",
            "payload": {"v": 1}, "status": "pending"}])
        self.assertTrue(q.mark_done("item-1"))
        q.enqueue("machine-b", {"v": 2})
        self.assertNotIn("junk", self.path.read_text(encoding="utf-8"))

    def test_payload_depth_over_64_isolated_as_corrupt(self):
        # Depth exactly at the cap loads; one level over is
        # corruption -> isolate-and-restart, never a deepcopy
        # RecursionError on the first queue operation.  The audit
        # also applies on reload, not just construction.
        for depth, loads in ((64, True), (65, False)):
            with self.subTest(depth=depth):
                self.path.write_text(json.dumps([{
                    "id": "item-1", "target": "machine-a",
                    "payload": self._nested(depth),
                    "status": "pending"}]), encoding="utf-8")
                q = PendingQueue(self.path)
                if loads:
                    self.assertIsNone(q.isolated_corrupt_path)
                    self.assertEqual(len(q.pending()), 1)
                else:
                    self.assertEqual(q.pending(), [])
                    self.assertIsNotNone(q.isolated_corrupt_path)
                    self.assertTrue(q.isolated_corrupt_path.exists())
                    q.enqueue("machine-a", {"v": 1})  # usable again
                    self.assertEqual(len(q.pending()), 1)
        q = PendingQueue(self.path)
        self.path.write_text(json.dumps([{
            "id": "item-2", "target": "machine-a",
            "payload": self._nested(200),
            "status": "pending"}]), encoding="utf-8")
        self.assertEqual(q.pending(), [])  # reload isolates it
        self.assertIsNotNone(q.isolated_corrupt_path)

    def test_enqueue_refuses_deep_or_cyclic_payload(self):
        q = PendingQueue(self.path)
        q.enqueue("machine-a", {"v": 1})
        before = self.path.read_text(encoding="utf-8")
        with self.assertRaises(ValueError):
            q.enqueue("machine-b", self._nested(65))
        cyclic = {}
        cyclic["self"] = cyclic
        with self.assertRaises(ValueError):
            q.enqueue("machine-b", cyclic)
        # Refused up front: nothing stored, file untouched, and a
        # payload at exactly the cap is still accepted.
        self.assertEqual(self.path.read_text(encoding="utf-8"), before)
        self.assertEqual(len(q.pending()), 1)
        q.enqueue("machine-b", self._nested(64))
        self.assertEqual(len(q.pending()), 2)

    @staticmethod
    def _dag(doublings, leaf):
        # Shallow DAG: each level reuses the same sub-object twice,
        # so depth is doublings+1 and unique nodes are O(doublings),
        # but the expanded tree has 2**doublings leaf occurrences.
        node = leaf
        for _ in range(doublings):
            node = {"l": node, "r": node}
        return node

    def test_enqueue_refuses_dag_expansion_file_untouched(self):
        # Regression: a depth-only audit memoising shared structure
        # passed these, then JSON re-encode expanded them
        # exponentially.  Expanded occurrences (nodes + string
        # lengths) are counted instead, aborting over the cap.
        q = PendingQueue(self.path)
        q.enqueue("machine-a", {"v": 1})
        before = self.path.read_bytes()
        limit = PENDING_QUEUE_MAX_PAYLOAD_EXPANDED_SIZE
        oversized = (
            # Depth 18, ~131k expanded leaf occurrences.
            self._dag(17, {"v": 1}),
            # Node count alone is small; the shared 1000-char
            # string occurs 128 times -> 128k expanded chars.
            self._dag(7, {"v": "x" * 1000}),
            # Flat but wider than the cap.
            {"v": [0] * (limit + 1)},
            # One string over the cap (root+key+value nodes incl.).
            {"v": "x" * (limit - 3)},
        )
        for payload in oversized:
            with self.assertRaises(ValueError):
                q.enqueue("machine-b", payload)
            # Refused up front: file byte-identical, queue intact.
            self.assertEqual(self.path.read_bytes(), before)
            self.assertEqual(len(q.pending()), 1)
        # Exactly at the cap is still accepted:
        # {"v": s} counts root 1 + key 1+len("v") + value 1+len(s).
        q.enqueue("machine-b", {"v": "x" * (limit - 4)})
        self.assertEqual(len(q.pending()), 2)

    def test_shared_substructure_under_limit_accepted(self):
        # Sharing itself is fine under the cap: it is stored,
        # expanded on disk, and reloads as the equivalent tree.
        shared = {"v": "x" * 100}
        q = PendingQueue(self.path)
        q.enqueue("machine-a", {"l": shared, "r": shared})
        expected = {"l": {"v": "x" * 100}, "r": {"v": "x" * 100}}
        self.assertEqual(q.pending()[0]["payload"], expected)
        reloaded = PendingQueue(self.path)
        self.assertIsNone(reloaded.isolated_corrupt_path)
        self.assertEqual(reloaded.pending()[0]["payload"], expected)

    def test_load_expanded_size_over_limit_isolated_as_corrupt(self):
        # On disk there is no sharing, but a shallow payload can
        # still be over the expanded cap (huge string / very wide
        # list): isolate-and-restart like other corruption, on
        # construction and on reload alike.
        limit = PENDING_QUEUE_MAX_PAYLOAD_EXPANDED_SIZE
        for payload in ({"v": "x" * limit}, {"v": [0] * limit}):
            self.path.write_text(json.dumps([{
                "id": "item-1", "target": "machine-a",
                "payload": payload, "status": "pending"}]),
                encoding="utf-8")
            q = PendingQueue(self.path)
            self.assertEqual(q.pending(), [])
            self.assertIsNotNone(q.isolated_corrupt_path)
            self.assertTrue(q.isolated_corrupt_path.exists())
            q.enqueue("machine-a", {"v": 1})  # usable again
            self.assertEqual(len(q.pending()), 1)
        q = PendingQueue(self.path)
        self.path.write_text(json.dumps([{
            "id": "item-2", "target": "machine-a",
            "payload": {"v": "x" * limit},
            "status": "pending"}]), encoding="utf-8")
        self.assertEqual(q.pending(), [])  # reload isolates it
        self.assertIsNotNone(q.isolated_corrupt_path)


class PendingQueueClaimTests(unittest.TestCase):
    """Atomic claim token/lease: supersede only unclaimed,
    mark_done validates the token, single-executor semantics."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "pending.json"

    def tearDown(self):
        self.tmp.cleanup()

    def test_claim_atomic_across_instances_and_mark_done_token(self):
        q1, q2 = PendingQueue(self.path), PendingQueue(self.path)
        q1.enqueue("machine-a", {"v": 1})
        q1.enqueue("machine-b", {"v": 1})
        first = q1.claim(lease_seconds=100, now=1000)
        second = q2.claim(lease_seconds=100, now=1000)
        # Two claimers never take the same item.
        self.assertEqual(
            {first["target"], second["target"]},
            {"machine-a", "machine-b"})
        self.assertTrue(first["claim_token"])
        self.assertEqual(first["claim_expires_at"], 1100)
        self.assertIsNone(q1.claim(now=1000))
        # Claimed = in flight: hidden from pending() by default.
        self.assertEqual(q1.pending(now=1000), [])
        self.assertEqual(
            len(q1.pending(now=1000, include_claimed=True)), 2)
        # mark_done validates: no token / wrong token refused,
        # the current token completes and clears the claim.
        self.assertFalse(q1.mark_done(first["id"]))
        self.assertFalse(q1.mark_done(first["id"], "wrong-token"))
        self.assertTrue(
            q2.mark_done(first["id"], first["claim_token"]))
        self.assertFalse(
            q1.mark_done(first["id"], first["claim_token"]))
        on_disk = json.loads(self.path.read_text(encoding="utf-8"))
        done = [i for i in on_disk if i["id"] == first["id"]][0]
        self.assertEqual(done["status"], "done")
        self.assertNotIn("claim_token", done)

    def test_concurrent_claim_exactly_one_winner(self):
        import threading
        q = PendingQueue(self.path)
        q.enqueue("machine-a", {"v": 1})
        results, barrier = [], threading.Barrier(8)

        def claimer():
            barrier.wait(timeout=10)
            results.append(PendingQueue(self.path).claim(
                lease_seconds=100, now=1000))

        threads = [threading.Thread(target=claimer)
                   for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)
        winners = [r for r in results if r is not None]
        self.assertEqual(len(winners), 1)

    def test_supersede_only_unclaimed_and_per_target_order(self):
        q = PendingQueue(self.path)
        q.enqueue("machine-a", {"v": 1})
        claimed = q.claim(lease_seconds=100, now=1000)
        # Newer deployment must not supersede the live claim;
        # it queues behind it and is not claimable out of order.
        q.enqueue("machine-a", {"v": 2}, now=1010)
        items = q.pending(now=1010, include_claimed=True)
        self.assertEqual([i["payload"]["v"] for i in items], [1, 2])
        self.assertIsNone(q.claim("machine-a", now=1010))
        # The unclaimed item behind the claim IS supersedeable.
        q.enqueue("machine-a", {"v": 3}, now=1020)
        items = q.pending(now=1020, include_claimed=True)
        self.assertEqual([i["payload"]["v"] for i in items], [1, 3])
        # Other targets still claim while machine-a is in flight.
        q.enqueue("machine-b", {"v": 1}, now=1020)
        self.assertEqual(
            q.claim(now=1020)["target"], "machine-b")
        # After the claim completes, the queued item is next.
        self.assertTrue(
            q.mark_done(claimed["id"], claimed["claim_token"]))
        nxt = q.claim("machine-a", now=1030)
        self.assertEqual(nxt["payload"]["v"], 3)

    def test_expired_claim_reclaim_and_stale_token_refused(self):
        q = PendingQueue(self.path)
        q.enqueue("machine-a", {"v": 1})
        first = q.claim(lease_seconds=10, now=1000)
        self.assertIsNone(q.claim(now=1005))  # lease still live
        second = q.claim(lease_seconds=10, now=1011)
        self.assertEqual(second["id"], first["id"])
        self.assertNotEqual(
            second["claim_token"], first["claim_token"])
        # The stale holder can no longer complete/renew/release.
        self.assertFalse(
            q.mark_done(first["id"], first["claim_token"]))
        self.assertFalse(q.renew_claim(
            first["id"], first["claim_token"], now=1012))
        self.assertFalse(
            q.release_claim(first["id"], first["claim_token"]))
        self.assertTrue(
            q.mark_done(second["id"], second["claim_token"]))

    def test_expired_claim_is_supersedeable(self):
        q = PendingQueue(self.path)
        q.enqueue("machine-a", {"v": 1})
        claimed = q.claim(lease_seconds=10, now=1000)
        q.enqueue("machine-a", {"v": 2}, now=1011)
        self.assertEqual(
            [i["payload"]["v"] for i in q.pending(now=1011)], [2])
        self.assertFalse(
            q.mark_done(claimed["id"], claimed["claim_token"]))

    def test_far_future_claim_expiry_counts_as_expired(self):
        # No lease this queue issues exceeds 30 days, so an
        # expiry beyond now + 30d + 300s skew cannot be one of
        # ours: it counts as expired (reclaimable /
        # supersedeable), not as a claim wedging the item for
        # years and not as corruption to isolate.  Exactly at
        # the bound (max lease from a clock 300s ahead) is live.
        now = 1_000_000
        bound = now + 30 * 86400 + 300

        def write_claim(expiry, token="tok"):
            self.path.write_text(json.dumps([{
                "id": "i1", "target": "machine-a",
                "payload": {"v": 1}, "status": "pending",
                "claim_token": token,
                "claim_expires_at": expiry}]), encoding="utf-8")
            return PendingQueue(self.path)

        # At the bound: still live -- hidden from pending(),
        # not reclaimable, not supersedeable.
        q = write_claim(bound)
        self.assertIsNone(q.isolated_corrupt_path)
        self.assertEqual(q.pending(now=now), [])
        self.assertIsNone(q.claim(now=now))
        q.enqueue("machine-a", {"v": 2}, now=now)
        self.assertEqual(
            [i["payload"]["v"] for i in
             q.pending(now=now, include_claimed=True)], [1, 2])
        # One second past the bound: expired -- visible,
        # reclaimable under a NEW token, old token refused.
        q = write_claim(bound + 1)
        self.assertIsNone(q.isolated_corrupt_path)
        self.assertEqual(len(q.pending(now=now)), 1)
        reclaimed = q.claim(lease_seconds=10, now=now)
        self.assertEqual(reclaimed["id"], "i1")
        self.assertNotEqual(reclaimed["claim_token"], "tok")
        self.assertFalse(q.mark_done("i1", "tok"))
        self.assertTrue(
            q.mark_done("i1", reclaimed["claim_token"]))
        # Absurdly far future: supersedeable like a lapsed lease.
        q = write_claim(9999999999)
        q.enqueue("machine-a", {"v": 2}, now=now)
        self.assertEqual(
            [i["payload"]["v"] for i in q.pending(now=now)], [2])
        self.assertFalse(q.mark_done("i1", "tok"))

    def test_unrepresentable_claim_expiry_counts_as_expired(self):
        # 10**400 (float() overflows) and 1e999 (parses to +inf)
        # cannot be leases this queue issued: like a finite
        # far-future expiry they count as already expired --
        # NOT corruption isolating the whole queue.  The expiry
        # is normalised to a representable 0.0 on load and the
        # claim token is retained until a reclaim/supersede
        # replaces it (holder can still complete meanwhile).
        now = 1_000_000
        for expiry_text in (str(10 ** 400), "1e999"):
            def write_queue():
                self.path.write_text(
                    '[{"id": "i1", "target": "machine-a",'
                    ' "payload": {"v": 1}, "status": "pending",'
                    ' "claim_token": "tok",'
                    f' "claim_expires_at": {expiry_text}}},'
                    ' {"id": "i2", "target": "machine-b",'
                    ' "payload": {"v": 2}, "status": "pending"}]',
                    encoding="utf-8")
                return PendingQueue(self.path)

            with self.subTest(expiry=expiry_text, case="retained"):
                q = write_queue()
                self.assertIsNone(q.isolated_corrupt_path)
                # Expired: visible in pending(), token retained,
                # expiry normalised to a representable value,
                # the other target's item untouched.
                items = q.pending(now=now)
                self.assertEqual([i["id"] for i in items],
                                 ["i1", "i2"])
                self.assertEqual(items[0]["claim_token"], "tok")
                self.assertEqual(items[0]["claim_expires_at"], 0.0)
                # A save re-persists the normalised, representable
                # expiry (no Infinity / 400-digit integer on disk).
                q.enqueue("machine-c", {"v": 9}, now=now)
                on_disk = json.loads(
                    self.path.read_text(encoding="utf-8"))
                self.assertEqual(
                    [i for i in on_disk if i["id"] == "i1"][0]
                    ["claim_expires_at"], 0.0)
                # Holder can still complete with the old token.
                self.assertTrue(q.mark_done("i1", "tok"))
            with self.subTest(expiry=expiry_text, case="reclaim"):
                q = write_queue()
                reclaimed = q.claim(lease_seconds=10, now=now)
                self.assertEqual(reclaimed["id"], "i1")
                self.assertNotEqual(reclaimed["claim_token"], "tok")
                self.assertFalse(q.mark_done("i1", "tok"))
                self.assertTrue(
                    q.mark_done("i1", reclaimed["claim_token"]))
            with self.subTest(expiry=expiry_text, case="supersede"):
                q = write_queue()
                q.enqueue("machine-a", {"v": 3}, now=now)
                self.assertEqual(
                    [i["payload"]["v"] for i in q.pending(now=now)],
                    [2, 3])
                self.assertFalse(q.mark_done("i1", "tok"))
        # Negative unrepresentable / bool expiry is still
        # corruption, isolated like any other malformed claim.
        for expiry_text in (str(-(10 ** 400)), "-1e999", "true"):
            with self.subTest(expiry=expiry_text, case="corrupt"):
                self.path.write_text(
                    '[{"id": "i1", "target": "machine-a",'
                    ' "payload": {"v": 1}, "status": "pending",'
                    ' "claim_token": "tok",'
                    f' "claim_expires_at": {expiry_text}}}]',
                    encoding="utf-8")
                q = PendingQueue(self.path)
                self.assertEqual(
                    q.pending(include_claimed=True), [])
                self.assertIsNotNone(q.isolated_corrupt_path)

    def test_oversized_int_claim_expiry_counts_as_expired(self):
        # >4300-digit expiry: a plain json.loads refuses the
        # whole file (int conversion limit) before the
        # far-future-expiry rule can run, isolating every
        # other pending item with it.  The loader caps such
        # integers into a sentinel and _normalise_claim_expiry
        # classifies by sign: positive = already expired
        # (normalised 0.0, token retained, other items kept),
        # negative = corruption.  4300 digits is the fixed
        # cap (chunk-parsed exact); 4301/5001 exercise the
        # sentinel.  The lowered-process-limit (640) round
        # trip is test_lowered_process_int_limit_fixed_cap.
        now = 1_000_000
        for digits in (4300, 4301, 5001):
            with self.subTest(digits=digits):
                self.path.write_text(
                    '[{"id": "i1", "target": "machine-a",'
                    ' "payload": {"v": 1}, "status": "pending",'
                    ' "claim_token": "tok",'
                    f' "claim_expires_at": {"9" * digits}}},'
                    ' {"id": "i2", "target": "machine-b",'
                    ' "payload": {"v": 2}, "status": "pending"}]',
                    encoding="utf-8")
                q = PendingQueue(self.path)
                self.assertIsNone(q.isolated_corrupt_path)
                items = q.pending(now=now)
                self.assertEqual([i["id"] for i in items],
                                 ["i1", "i2"])
                self.assertEqual(items[0]["claim_token"], "tok")
                self.assertEqual(items[0]["claim_expires_at"], 0.0)
                # Re-save persists the normalised expiry; the
                # sentinel never reaches disk or a reload.
                q.enqueue("machine-c", {"v": 9}, now=now)
                on_disk = json.loads(
                    self.path.read_text(encoding="utf-8"))
                self.assertEqual(
                    [i for i in on_disk if i["id"] == "i1"][0]
                    ["claim_expires_at"], 0.0)
                self.assertTrue(q.mark_done("i1", "tok"))
                self.assertEqual(
                    [i["id"] for i in
                     PendingQueue(self.path).pending(now=now)],
                    ["i2", on_disk[-1]["id"]])
            with self.subTest(digits=digits, sign="negative"):
                self.path.write_text(
                    '[{"id": "i1", "target": "machine-a",'
                    ' "payload": {"v": 1}, "status": "pending",'
                    ' "claim_token": "tok",'
                    f' "claim_expires_at": -{"9" * digits}}}]',
                    encoding="utf-8")
                q = PendingQueue(self.path)
                self.assertEqual(
                    q.pending(include_claimed=True), [])
                self.assertIsNotNone(q.isolated_corrupt_path)
        # An oversized int in an unknown junk key is stripped
        # with the junk (schema rebuild), other items retained;
        # in a schema field it fails the type check and the
        # file is isolated like any other corruption.
        self.path.write_text(
            '[{"id": "i1", "target": "machine-a",'
            ' "payload": {"v": 1}, "status": "pending",'
            f' "junk": {{"deep": [{"9" * 5001}]}}}},'
            ' {"id": "i2", "target": "machine-b",'
            ' "payload": {"v": 2}, "status": "pending"}]',
            encoding="utf-8")
        q = PendingQueue(self.path)
        self.assertIsNone(q.isolated_corrupt_path)
        self.assertEqual([i["id"] for i in q.pending(now=now)],
                         ["i1", "i2"])
        self.path.write_text(
            f'[{{"id": {"9" * 5001}, "target": "machine-a",'
            ' "payload": {}, "status": "pending"}]',
            encoding="utf-8")
        q = PendingQueue(self.path)
        self.assertEqual(q.pending(include_claimed=True), [])
        self.assertIsNotNone(q.isolated_corrupt_path)

    def test_queue_path_resolved_at_construction(self):
        # Relative / symlink-alias paths resolve once, so a
        # later chdir (or another spelling of the same queue)
        # cannot split one queue into two files/two locks.
        import os
        real_dir = Path(self.tmp.name) / "real"
        real_dir.mkdir()
        link_dir = Path(self.tmp.name) / "link"
        try:
            link_dir.symlink_to(real_dir, target_is_directory=True)
        except (OSError, NotImplementedError):
            self.skipTest("symlinks unavailable")
        cwd = os.getcwd()
        try:
            os.chdir(self.tmp.name)
            q = PendingQueue("link/../real/pending.json")
            self.assertEqual(
                q.path, (real_dir / "pending.json").resolve())
            q.enqueue("machine-a", {"v": 1})
            # After chdir elsewhere the same queue is still used.
            os.chdir(real_dir)
            self.assertEqual(
                [i["target"] for i in q.pending()], ["machine-a"])
            q.enqueue("machine-b", {"v": 1})
            self.assertTrue((real_dir / "pending.json").exists())
            self.assertFalse((Path(self.tmp.name)
                              / "pending.json").exists())
            # The alias spelling sees the same items.
            alias = PendingQueue(link_dir / "pending.json")
            self.assertEqual(alias.path, q.path)
            self.assertEqual(len(alias.pending()), 2)
        finally:
            os.chdir(cwd)

    def test_release_and_renew_require_current_token(self):
        q = PendingQueue(self.path)
        q.enqueue("machine-a", {"v": 1})
        claimed = q.claim(lease_seconds=10, now=1000)
        self.assertFalse(q.renew_claim(
            claimed["id"], "wrong", lease_seconds=50, now=1001))
        self.assertTrue(q.renew_claim(
            claimed["id"], claimed["claim_token"],
            lease_seconds=50, now=1001))
        item = q.pending(now=1001, include_claimed=True)[0]
        self.assertEqual(item["claim_expires_at"], 1051)
        self.assertFalse(
            q.release_claim(claimed["id"], "wrong"))
        self.assertTrue(
            q.release_claim(claimed["id"], claimed["claim_token"]))
        # Released: claimable/pending again; the old token is
        # stale, tokenless legacy completion works.
        self.assertEqual(len(q.pending(now=1002)), 1)
        self.assertFalse(
            q.mark_done(claimed["id"], claimed["claim_token"]))
        self.assertTrue(q.mark_done(claimed["id"]))

    def test_claim_argument_validation(self):
        q = PendingQueue(self.path)
        q.enqueue("machine-a", {"v": 1})
        for kwargs in ({"lease_seconds": 0},
                       {"lease_seconds": float("nan")},
                       {"lease_seconds": -1},
                       {"now": -1}):
            with self.assertRaises(ValueError, msg=str(kwargs)):
                q.claim(**kwargs)
        with self.assertRaises(ValueError):
            q.claim("")
        # Refused claims left the item claimable.
        self.assertIsNotNone(q.claim(now=1000))

    def test_malformed_claim_on_disk_isolated_as_corrupt(self):
        base = {"id": "i1", "target": "machine-a",
                "payload": {"v": 1}, "status": "pending"}
        variants = [
            {**base, "claim_token": "tok"},          # half pair
            {**base, "claim_expires_at": 2000},      # half pair
            {**base, "status": "done", "claim_token": "tok",
             "claim_expires_at": 2000},              # claim on done
            {**base, "claim_token": "",
             "claim_expires_at": 2000},              # empty token
            {**base, "claim_token": "tok",
             "claim_expires_at": "soon"},            # bad expiry
            {**base, "claim_token": "tok",
             "claim_expires_at": -5},                # negative expiry
        ]
        for item in variants:
            with self.subTest(item=item):
                self.path.write_text(
                    json.dumps([item]), encoding="utf-8")
                q = PendingQueue(self.path)
                self.assertEqual(q.pending(), [])
                self.assertIsNotNone(q.isolated_corrupt_path)
        # Duplicate claim tokens across items are corruption.
        self.path.write_text(json.dumps([
            {**base, "claim_token": "tok",
             "claim_expires_at": 2000},
            {**base, "id": "i2", "claim_token": "tok",
             "claim_expires_at": 2000}]), encoding="utf-8")
        q = PendingQueue(self.path)
        self.assertEqual(q.pending(), [])
        self.assertIsNotNone(q.isolated_corrupt_path)

    def test_non_ascii_claim_token_never_crashes_and_load_rejects(self):
        # Presented side: a non-ASCII / lone-surrogate / oversized
        # / non-string token simply does not match.  It must
        # never raise (hmac.compare_digest on non-ASCII str
        # raises TypeError) and never wedge the claimed item.
        q = PendingQueue(self.path)
        q.enqueue("machine-a", {"v": 1})
        claimed = q.claim(lease_seconds=100, now=1000)
        for bad in ("tökén", "\ud800", "x" * 300, b"bytes", 123,
                    None, " " + claimed["claim_token"]):
            with self.subTest(token=repr(bad)):
                self.assertFalse(q.mark_done(claimed["id"], bad))
                self.assertFalse(q.renew_claim(
                    claimed["id"], bad, now=1001))
                self.assertFalse(
                    q.release_claim(claimed["id"], bad))
        self.assertTrue(
            q.mark_done(claimed["id"], claimed["claim_token"]))
        # Load side: tokens are generated (uuid hex), so the
        # on-disk charset is printable ASCII without whitespace.
        # Non-ASCII / padded / control / oversized is corruption
        # (isolated), never adopted.
        base = {"id": "i1", "target": "machine-a",
                "payload": {"v": 1}, "status": "pending",
                "claim_expires_at": 9999999999}
        for token in ("tökén", " tok", "tok ", "tok en",
                      "tok\x7f", "tok\n", "x" * 257):
            with self.subTest(token=repr(token)):
                self.path.write_text(json.dumps(
                    [{**base, "claim_token": token}]),
                    encoding="utf-8")
                q = PendingQueue(self.path)
                self.assertEqual(
                    q.pending(include_claimed=True), [])
                self.assertIsNotNone(q.isolated_corrupt_path)
        # A printable-ASCII punctuation token still loads and
        # completes with exactly that token.
        self.path.write_text(json.dumps(
            [{**base, "claim_token": "tok-1_ABC.def~"}]),
            encoding="utf-8")
        q = PendingQueue(self.path)
        self.assertIsNone(q.isolated_corrupt_path)
        self.assertFalse(q.mark_done("i1", "tok-1_ABC.def"))
        self.assertTrue(q.mark_done("i1", "tok-1_ABC.def~"))

    def test_target_trimmed_rejected_unified(self):
        # One rule for enqueue/pending/claim/load: padded (or
        # empty / non-string / lone-surrogate) targets are
        # rejected, never trimmed into a second spelling of the
        # same machine.  pending()/claim() with no target (None)
        # still mean "all targets".
        q = PendingQueue(self.path)
        q.enqueue("machine-a", {"v": 1})
        before = self.path.read_bytes()
        for bad in (" machine-a", "machine-a ", " machine-a ",
                    "\tmachine-a\n", "", "   ", 123, "\ud800a"):
            with self.subTest(target=repr(bad)):
                with self.assertRaises(ValueError):
                    q.enqueue(bad, {"v": 2})
                with self.assertRaises(ValueError):
                    q.pending(bad)
                with self.assertRaises(ValueError):
                    q.claim(bad)
        with self.assertRaises(ValueError):
            q.enqueue(None, {"v": 2})
        # Refused enqueues never touched the queue file, and the
        # original item is still the one claimable head.
        self.assertEqual(self.path.read_bytes(), before)
        self.assertEqual(
            [i["target"] for i in q.pending()], ["machine-a"])
        self.assertEqual(q.claim(now=1000)["target"], "machine-a")
        # Internal whitespace is part of the identity, allowed.
        q.enqueue("machine a", {"v": 1})
        self.assertEqual(
            len(q.pending("machine a")), 1)
        # Load side: a padded target on disk (pending or done)
        # is corruption, isolated like any other.
        for item in (
                {"id": "i1", "target": " machine-a",
                 "payload": {}, "status": "pending"},
                {"id": "i1", "target": "machine-a ",
                 "payload": {}, "status": "pending"},
                {"id": "i1", "target": " machine-a ",
                 "payload": {}, "status": "done"}):
            with self.subTest(item=item):
                self.path.write_text(
                    json.dumps([item]), encoding="utf-8")
                q = PendingQueue(self.path)
                self.assertEqual(q.pending(), [])
                self.assertIsNotNone(q.isolated_corrupt_path)


class ConfigAliasTests(unittest.TestCase):
    """load_config: legacy alias cooldown_tiers alone still
    works; alias + run_cap_tiers together fail closed."""

    def test_alias_and_new_key_together_rejected(self):
        base = {"machines": [
            {"id": "a", "role": "service", "account": "A"},
            {"id": "b", "role": "service", "account": "B"}]}
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "c.json"

            def load(extra):
                p.write_text(json.dumps({**base, **extra}))
                return load_config(p)

            # Alias alone: normalised to the new key.
            cfg = load({"cooldown_tiers": [120, 240]})
            self.assertEqual(cfg["run_cap_tiers"], [120.0, 240.0])
            self.assertNotIn("cooldown_tiers", cfg)
            # New key alone: unchanged.
            cfg = load({"run_cap_tiers": [120, 240]})
            self.assertEqual(cfg["run_cap_tiers"], [120.0, 240.0])
            # Both together: rejected even when equal, and even
            # when one side is null -- never silently prefer one
            # spelling over the other.
            for extra in (
                    {"run_cap_tiers": [120, 240],
                     "cooldown_tiers": [120, 240]},
                    {"run_cap_tiers": [120, 240],
                     "cooldown_tiers": [999]},
                    {"run_cap_tiers": None,
                     "cooldown_tiers": [120, 240]},
                    {"run_cap_tiers": [120, 240],
                     "cooldown_tiers": None}):
                with self.subTest(extra=extra):
                    with self.assertRaises(ValueError):
                        load(extra)


    def test_cooldown_minutes_is_max_of_scalar_and_worst_tier(self):
        # Planning scalar = max(explicit scalar, worst tier):
        # a scalar above the worst tier must not be shrunk to
        # the tier, and an invalid scalar must error instead of
        # being silently overwritten by the tier value.
        base = {"machines": [
            {"id": "a", "role": "service", "account": "A"},
            {"id": "b", "role": "service", "account": "B"}]}
        tiers = [15, 75, 135]
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "c.json"

            def load(extra):
                p.write_text(json.dumps({**base, **extra}))
                return load_config(p)

            self.assertEqual(load({
                "cooldown_minutes": 200,
                "cooldown_tier_minutes": tiers,
            })["cooldown_minutes"], 200.0)
            self.assertEqual(load({
                "cooldown_minutes": 60,
                "cooldown_tier_minutes": tiers,
            })["cooldown_minutes"], 135.0)
            self.assertEqual(load({
                "cooldown_tier_minutes": tiers,
            })["cooldown_minutes"], 135.0)
            self.assertEqual(load({
                "cooldown_minutes": 135,
                "cooldown_tier_minutes": tiers,
            })["cooldown_minutes"], 135.0)
            self.assertEqual(load({
                "cooldown_minutes": 0,
                "cooldown_tier_minutes": tiers,
            })["cooldown_minutes"], 135.0)
            # Invalid explicit scalar + tiers: error, never masked.
            for bad in (-5, "60", True, None, 10 ** 400):
                with self.subTest(cooldown_minutes=repr(bad)):
                    with self.assertRaises(ValueError):
                        load({"cooldown_minutes": bad,
                              "cooldown_tier_minutes": tiers})


class UnknownConfigKeyTests(unittest.TestCase):
    """Unknown keys are a startup error at every schema level:
    a typo must never silently leave the default running.
    ``_``-prefixed annotations are always allowed."""

    BASE = {"machines": [
        {"id": "a", "role": "service", "account": "A"},
        {"id": "b", "role": "service", "account": "B"}]}

    def _load(self, td, data, *, bom=False):
        p = Path(td) / "c.json"
        raw = json.dumps(data).encode("utf-8")
        p.write_bytes((b"\xef\xbb\xbf" if bom else b"") + raw)
        return load_config(p)

    def test_typo_at_every_level_refused_with_hint(self):
        import copy
        cases = []
        top = copy.deepcopy(self.BASE)
        top["shift_minuts"] = 180
        cases.append((top, "shift_minuts", "shift_minutes"))
        section = copy.deepcopy(self.BASE)
        section["keeper"] = {"tick_second": 60}
        cases.append((section, "keeper.tick_second", "tick_seconds"))
        pad = copy.deepcopy(self.BASE)
        pad["pad_skip"] = {"pad_minute": 15}
        cases.append((pad, "pad_skip.pad_minute", "pad_minutes"))
        machine = copy.deepcopy(self.BASE)
        machine["machines"][0]["base_urll"] = "https://a.internal"
        cases.append((machine, "base_urll", "base_url"))
        provider = copy.deepcopy(self.BASE)
        provider["machines"][0]["provider"] = {
            "type": "instabox", "ready_timout_seconds": 300}
        cases.append((provider, "ready_timout_seconds",
                      "ready_timeout_seconds"))
        platform = copy.deepcopy(self.BASE)
        platform["platform"] = {"type": "instabox",
                                "api_key_envv": "ACCOUNT_A_API_KEY"}
        cases.append((platform, "platform.api_key_envv",
                      "api_key_env"))
        handover = copy.deepcopy(self.BASE)
        handover["handover"] = {"enabled": True,
                                "drain_second": 30}
        cases.append((handover, "handover.drain_second",
                      "drain_seconds"))
        # Derived output keys are not input keys.
        derived = copy.deepcopy(self.BASE)
        derived["sentinel_machines"] = []
        cases.append((derived, "sentinel_machines", None))
        with tempfile.TemporaryDirectory() as td:
            for data, needle, hint in cases:
                with self.subTest(unknown=needle):
                    with self.assertRaises(ValueError) as cm:
                        self._load(td, data)
                    self.assertIn(needle, str(cm.exception))
                    if hint:
                        self.assertIn(f"did you mean '{hint}'",
                                      str(cm.exception))

    def test_all_unknowns_reported_together(self):
        data = {**self.BASE, "shift_minuts": 1,
                "keeper": {"tick_second": 60}}
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ValueError) as cm:
                self._load(td, data)
        self.assertIn("shift_minuts", str(cm.exception))
        self.assertIn("keeper.tick_second", str(cm.exception))

    def test_annotations_and_bom_allowed(self):
        import copy
        data = copy.deepcopy(self.BASE)
        data["_comment"] = "docs"
        data["_shift_comment"] = "annotations start with _"
        data["keeper"] = {"_comment": "docs", "tick_seconds": 60}
        data["machines"][0]["_comment"] = "docs"
        data["machines"][0]["provider"] = {
            "_comment": "docs", "type": "instabox"}
        data["platform"] = {"_comment": "docs", "type": "instabox"}
        with tempfile.TemporaryDirectory() as td:
            cfg = self._load(td, data, bom=True)
        self.assertEqual(cfg["keeper"]["tick_seconds"], 60)

    def test_tick_seconds_floor_5_boundary(self):
        # Config floor matches runtime/--interval: below 5s the
        # keeper would hammer the platform API every tick.
        import copy
        with tempfile.TemporaryDirectory() as td:
            for bad in (0, 1, 4.999):
                data = copy.deepcopy(self.BASE)
                data["keeper"] = {"tick_seconds": bad}
                with self.subTest(tick_seconds=bad):
                    with self.assertRaises(ValueError) as cm:
                        self._load(td, data)
                    self.assertIn("keeper.tick_seconds must be >= 5",
                                  str(cm.exception))
            for good in (5, 5.0, 60):
                data = copy.deepcopy(self.BASE)
                data["keeper"] = {"tick_seconds": good}
                with self.subTest(tick_seconds=good):
                    cfg = self._load(td, data)
                    self.assertEqual(
                        cfg["keeper"]["tick_seconds"], good)


    def test_generic_only_keys_judged_in_type_context(self):
        import copy
        # generic_http-only key on an instabox machine: dead
        # config, refused (not silently ignored).
        data = copy.deepcopy(self.BASE)
        data["machines"][0]["provider"] = {
            "type": "instabox", "paths": {}, "auth_header": "X"}
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ValueError) as cm:
                self._load(td, data)
        self.assertIn("provider.paths does not apply to provider "
                      "type instabox", str(cm.exception))
        self.assertIn("provider.auth_header does not apply",
                      str(cm.exception))
        # Same keys on generic_http, and inherited generic type
        # from platform, are live and load.
        for mutate in (
                lambda d: d["machines"][0].update(provider={
                    "type": "generic_http", "paths": {},
                    "auth_header": "Authorization"}),
                lambda d: (d.update(platform={
                    "type": "generic_http", "paths": {}}),
                    d["machines"][0].update(
                        provider={"state_field": "status"})),
                # platform generic-only defaults feeding ONE
                # generic machine in a mixed fleet are live.
                lambda d: (d.update(platform={
                    "type": "instabox", "paths": {}}),
                    d["machines"][1].update(
                        provider={"type": "generic_http"}))):
            data = copy.deepcopy(self.BASE)
            mutate(data)
            with tempfile.TemporaryDirectory() as td:
                self._load(td, data)  # must not raise
        # platform defaults no generic machine inherits: dead.
        data = copy.deepcopy(self.BASE)
        data["platform"] = {"type": "instabox", "max_attempts": 2}
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ValueError) as cm:
                self._load(td, data)
        self.assertIn("platform.max_attempts does not apply",
                      str(cm.exception))

    def test_provider_non_object_merged_into_problems(self):
        import copy
        # One report names EVERYTHING: top typo, platform and
        # provider non-objects, inapplicable and unknown keys on
        # the other machine -- no early raise discarding the rest.
        data = copy.deepcopy(self.BASE)
        data["shift_minuts"] = 1
        data["platform"] = "instabox"
        data["machines"][0]["provider"] = "instabox"
        data["machines"][1]["provider"] = {
            "type": "instabox", "auth_header": "X",
            "bogus_key": 1}
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ValueError) as cm:
                self._load(td, data)
        msg = str(cm.exception)
        for needle in ("shift_minuts", "platform must be an object",
                       "machines['a'].provider must be an object",
                       "auth_header does not apply", "bogus_key"):
            self.assertIn(needle, msg)

    def test_config_bounded_read_fifo_and_oversize(self):
        import os
        import scheduler as _s
        with tempfile.TemporaryDirectory() as td:
            fifo = Path(td, "c.json")
            os.mkfifo(fifo)
            # Must refuse promptly, never hang on open/read.
            with self.assertRaises(OSError) as cm:
                load_config(fifo)
            self.assertIn("not a regular file", str(cm.exception))
            big = Path(td, "big.json")
            big.write_bytes(b" " * (_s.MAX_CONFIG_BYTES + 1))
            with self.assertRaises(OSError) as cm:
                load_config(big)
            self.assertIn("config cap", str(cm.exception))
            # Directory likewise a clean OSError.
            with self.assertRaises(OSError):
                load_config(Path(td))


class LoadsStrictDuplicateKeyTests(unittest.TestCase):
    def test_duplicate_keys_rejected_at_any_level(self):
        import scheduler as _s
        for text in (
                '{"a": 1, "a": 2}',
                '{"a": {"b": 1, "b": 2}}',
                '[{"x": 1, "x": 2}]',
                # Escaped spelling colliding after decoding.
                r'{"a": 1, "\u0061": 2}',
                '{"running_since": {"m": 1}, '
                '"running_since": {}}'):
            with self.subTest(text=text):
                with self.assertRaises(ValueError):
                    _s._loads_strict(text)
        # Same key in DIFFERENT objects is fine.
        self.assertEqual(
            _s._loads_strict('{"a": {"k": 1}, "b": {"k": 2}}'),
            {"a": {"k": 1}, "b": {"k": 2}})

    def test_duplicate_key_queue_file_isolated(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "pending.json"
            path.write_text(
                '[{"id": "i1", "target": "a", "payload": {},'
                ' "status": "pending", "status": "done"}]',
                encoding="utf-8")
            q = PendingQueue(path)
            self.assertEqual(q.pending(), [])
            self.assertIsNotNone(q.isolated_corrupt_path)


class PayloadAuditHardeningTests(unittest.TestCase):
    """Queue payload audit: big ints count by decimal digits
    (keys included), lone surrogates are refused everywhere, and
    payload values/keys are strict JSON types."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "pending.json"
        self.queue = PendingQueue(self.path)
        self.queue.enqueue("machine-a", {"v": 1})
        self.before = self.path.read_bytes()

    def tearDown(self):
        self.tmp.cleanup()

    def assert_enqueue_refused(self, target, payload):
        with self.assertRaises(ValueError):
            self.queue.enqueue(target, payload)
        # Refused up front: file byte-identical, queue intact.
        self.assertEqual(self.path.read_bytes(), self.before)
        self.assertEqual(len(self.queue.pending()), 1)

    def assert_load_isolated(self, raw_text):
        self.path.write_text(raw_text, encoding="utf-8")
        q = PendingQueue(self.path)
        self.assertEqual(q.pending(), [])
        self.assertIsNotNone(q.isolated_corrupt_path)
        self.assertTrue(q.isolated_corrupt_path.exists())
        q.enqueue("machine-a", {"v": 1})  # usable again
        self.assertEqual(len(q.pending()), 1)

    def test_big_int_counts_by_digits_including_keys(self):
        import scheduler as _s
        limit = PENDING_QUEUE_MAX_PAYLOAD_EXPANDED_SIZE
        # A single integer is digit-capped (4300, the fixed
        # queue cap) well below the expanded-size cap:
        # at the cap passes, one digit over is refused by
        # name, sign excluded.  Expanded counting by digits
        # still binds across occurrences (shared-int case
        # below): 24 x (1 node + 4000 digits) + framing is
        # under the expanded cap, 25 is over it.
        cap = PENDING_QUEUE_MAX_PAYLOAD_INT_DIGITS
        self.assertEqual(cap, 4300)
        self.assertIsNone(_s._payload_problem({"v": 10 ** (cap - 1)}))
        self.assertIn("4300 digits",
                      _s._payload_problem({"v": 10 ** cap}))
        self.assertIsNone(_s._payload_problem({"v": -(10 ** (cap - 1))}))
        self.assertIn("4300 digits",
                      _s._payload_problem({"v": -(10 ** cap)}))
        self.assertIsNone(
            _s._payload_problem({"v": [10 ** 3999] * 24}))
        self.assertIsNotNone(
            _s._payload_problem({"v": [10 ** 3999] * 25}))
        # Keys count too: a big numeric string key by its length,
        # and a big-int key is refused outright (keys must be str).
        # root 1 + key 1+len + value 1+1 digit = limit at len-4.
        self.assertIsNone(_s._payload_problem({"9" * (limit - 4): 1}))
        self.assertIsNotNone(_s._payload_problem({"9" * (limit - 3): 1}))
        self.assert_enqueue_refused("machine-b", {10 ** 200000: 1})
        # One huge int is one node but 200001 encoded digits.
        self.assert_enqueue_refused("machine-b", {"v": 10 ** 200000})
        # A shared big int is re-counted at every occurrence:
        # 30 x (1 node + 4001 digits) is over the cap, 24 is not,
        # and the under-cap payload round-trips through disk.
        big = 10 ** 4000
        self.assert_enqueue_refused("machine-b", {"v": [big] * 30})
        self.queue.enqueue("machine-b", {"v": [big] * 24})
        reloaded = PendingQueue(self.path)
        self.assertIsNone(reloaded.isolated_corrupt_path)
        by_target = {p["target"]: p["payload"] for p in reloaded.pending()}
        self.assertEqual(by_target["machine-b"], {"v": [big] * 24})
        # On disk there is no sharing, but repeated big ints in
        # the file still sum by digits: over the cap isolates.
        self.assert_load_isolated(json.dumps([{
            "id": "item-1", "target": "machine-a",
            "payload": {"v": [int("9" * 4000)] * 30},
            "status": "pending"}]))

    def test_oversized_int_payload_refused_not_rewritten(self):
        # 4300 digits: at the fixed cap; stored and reloaded
        # EXACTLY (chunked, so also at a lowered process
        # limit -- see the 640 test below).  4301/5001: the
        # audit refuses -- enqueue raises explicitly before
        # touching the file, and on disk the file is isolated
        # with the original digits intact in the isolated
        # copy (never capped/truncated into a different value
        # and silently kept).  Sign does not count as a digit.
        for digits in (4300, 4301, 5001):
            with self.subTest(digits=digits, where="enqueue"):
                if digits == 4300:
                    # Separate queue: the refused cases below
                    # byte-compare self.path against self.before.
                    other = PendingQueue(
                        Path(self.tmp.name) / "other.json")
                    other.enqueue(
                        "machine-b", {"v": 10 ** (digits - 1)})
                    reloaded = PendingQueue(other.path)
                    self.assertIsNone(
                        reloaded.isolated_corrupt_path)
                    self.assertEqual(
                        reloaded.pending()[0]["payload"],
                        {"v": 10 ** (digits - 1)})
                else:
                    # The disk subtest of the previous size
                    # overwrote self.path; restore the fixture.
                    self.path.write_bytes(self.before)
                    with self.assertRaisesRegex(
                            ValueError, "4300 digits"):
                        self.queue.enqueue(
                            "machine-b",
                            {"v": [-(10 ** (digits - 1))]})
                    self.assertEqual(
                        self.path.read_bytes(), self.before)
                    self.assertEqual(
                        len(self.queue.pending()), 1)
            with self.subTest(digits=digits, where="disk"):
                raw = (
                    '[{"id": "i1", "target": "machine-a",'
                    f' "payload": {{"v": {"9" * digits}}},'
                    ' "status": "pending"},'
                    ' {"id": "i2", "target": "machine-b",'
                    ' "payload": {"v": 2}, "status": "pending"}]')
                self.path.write_text(raw, encoding="utf-8")
                q = PendingQueue(self.path)
                if digits == 4300:
                    self.assertIsNone(q.isolated_corrupt_path)
                    items = q.pending()
                    self.assertEqual(
                        [i["id"] for i in items], ["i1", "i2"])
                    self.assertEqual(
                        items[0]["payload"]["v"],
                        int("9" * digits))
                else:
                    self.assertEqual(q.pending(), [])
                    self.assertIsNotNone(
                        q.isolated_corrupt_path)
                    # Original value preserved for forensics,
                    # not silently rewritten.
                    self.assertEqual(
                        q.isolated_corrupt_path.read_text(
                            encoding="utf-8"), raw)
        # A done item's oversized payload is audited too.
        self.assert_load_isolated(
            '[{"id": "i1", "target": "machine-a",'
            f' "payload": {{"v": {"9" * 4301}}},'
            ' "status": "done"}]')

    def test_queue_json_text_matches_json_dumps(self):
        # The chunked-int encoder is byte-identical to
        # json.dumps(indent=2, ensure_ascii=False,
        # allow_nan=False) for queue schema/audited-payload
        # types -- only the integer conversion differs (and
        # only where json.dumps would raise).  Outside those
        # exact types it fails closed instead of taking
        # json's tuple/int-key coercions.
        import scheduler as _s
        for value in (
                [], {}, [1, {"a": [True, False, None, 1.5,
                                   1e20, -0.0, "x\né\"\\",
                                   [], {}]}, -123],
                {"k": "v", "": {"nested": [0, -1]}},
                [10 ** 400, -(10 ** 399), 10 ** 4299]):
            with self.subTest(value=repr(value)[:40]):
                self.assertEqual(
                    _s._queue_json_text(value),
                    json.dumps(value, ensure_ascii=False,
                               indent=2, allow_nan=False))
        for bad in ([(1, 2)], [{1: "x"}], [object()]):
            with self.subTest(bad=repr(bad)[:30]):
                with self.assertRaises(TypeError):
                    _s._queue_json_text(bad)
        with self.assertRaises(ValueError):
            _s._queue_json_text([float("inf")])

    def test_lowered_process_int_limit_fixed_cap(self):
        # The 4300-digit cap is FIXED queue口径, not this
        # process's int<->str limit: at the minimum
        # configurable limit (PYTHONINTMAXSTRDIGITS=640) a
        # 1000-digit (and a 4300-digit) payload integer must
        # still enqueue, save, reload and re-save EXACTLY,
        # and a 1000-digit claim_expires_at must still
        # classify as expired -- chunked parse/encode, never
        # by raising the process limit (asserted unchanged
        # at the end).  Over-cap behaviour is unchanged:
        # payload refused by name before touching the file,
        # positive expiry sentinel-normalised, negative
        # expiry isolated.
        import os
        import subprocess
        script = r'''
import sys, tempfile
from pathlib import Path
assert sys.get_int_max_str_digits() == 640
from scheduler import PendingQueue
now = 1_000_000
with tempfile.TemporaryDirectory() as td:
    td = Path(td)
    # Enqueue + reload + claim/mark_done re-save, exact.
    p = td / "q.json"
    q = PendingQueue(p)
    big = 10 ** 999                      # 1000 digits
    q.enqueue("machine-a", {"v": big, "w": -big}, now=now)
    text = p.read_text(encoding="utf-8")
    assert ("1" + "0" * 999) in text
    assert ("-" + "1" + "0" * 999) in text
    q = PendingQueue(p)
    assert q.isolated_corrupt_path is None
    assert q.pending(now=now)[0]["payload"] == {
        "v": big, "w": -big}
    claimed = q.claim(now=now)
    assert claimed["payload"] == {"v": big, "w": -big}
    assert q.mark_done(claimed["id"],
                       claimed["claim_token"])
    assert PendingQueue(p).pending(now=now) == []
    # At the fixed cap: 4300 digits round-trips too.
    p2 = td / "cap.json"
    PendingQueue(p2).enqueue(
        "machine-a", {"v": 10 ** 4299}, now=now)
    q2 = PendingQueue(p2)
    assert q2.isolated_corrupt_path is None
    assert q2.pending(now=now)[0]["payload"] == {
        "v": 10 ** 4299}
    # Over the cap: refused by name, file byte-identical
    # (not a conversion-limit explosion mid-save).
    before = p2.read_bytes()
    try:
        q2.enqueue("machine-b", {"v": 10 ** 4300}, now=now)
    except ValueError as exc:
        assert "4300 digits" in str(exc), exc
    else:
        raise AssertionError("over-cap enqueue accepted")
    assert p2.read_bytes() == before
    # On-disk 1000-digit payload: loads exact, survives a
    # re-save triggered by another enqueue.
    p.write_text(
        '[{"id": "i1", "target": "machine-a",'
        ' "payload": {"v": ' + "9" * 1000 + '},'
        ' "status": "pending"}]', encoding="utf-8")
    q = PendingQueue(p)
    assert q.isolated_corrupt_path is None
    assert q.pending(now=now)[0]["payload"] == {
        "v": 10 ** 1000 - 1}
    q.enqueue("machine-b", {"v": 2}, now=now)
    q = PendingQueue(p)
    assert q.isolated_corrupt_path is None
    by_id = {i["id"]: i for i in q.pending(now=now)}
    assert by_id["i1"]["payload"] == {"v": 10 ** 1000 - 1}
    # On-disk expiry at 1000 / 4300 / 5001 digits: positive
    # counts as expired (normalised 0.0, token retained,
    # other items kept), never whole-queue isolation.
    for digits in (1000, 4300, 5001):
        p.write_text(
            '[{"id": "i1", "target": "machine-a",'
            ' "payload": {"v": 1}, "status": "pending",'
            ' "claim_token": "tok",'
            ' "claim_expires_at": ' + "9" * digits + '},'
            ' {"id": "i2", "target": "machine-b",'
            ' "payload": {"v": 2}, "status": "pending"}]',
            encoding="utf-8")
        q = PendingQueue(p)
        assert q.isolated_corrupt_path is None, digits
        items = q.pending(now=now)
        assert [i["id"] for i in items] == ["i1", "i2"]
        assert items[0]["claim_token"] == "tok"
        assert items[0]["claim_expires_at"] == 0.0
        q.enqueue("machine-c", {"v": 9}, now=now)
        assert q.mark_done("i1", "tok")
    # Negative expiry is corruption at every size.
    for digits in (1000, 5001):
        p.write_text(
            '[{"id": "i1", "target": "machine-a",'
            ' "payload": {}, "status": "pending",'
            ' "claim_token": "tok",'
            ' "claim_expires_at": -' + "9" * digits + '}]',
            encoding="utf-8")
        q = PendingQueue(p)
        assert q.isolated_corrupt_path is not None, digits
        assert q.pending(include_claimed=True) == []
    # A 1000-digit integer in an unknown junk key is
    # stripped with the junk; in a schema field it fails
    # the type check and isolates -- neither explodes the
    # parse at the lowered limit.
    p.write_text(
        '[{"id": "i1", "target": "machine-a",'
        ' "payload": {"v": 1}, "status": "pending",'
        ' "junk": {"deep": [' + "9" * 1000 + ']}},'
        ' {"id": "i2", "target": "machine-b",'
        ' "payload": {"v": 2}, "status": "pending"}]',
        encoding="utf-8")
    q = PendingQueue(p)
    assert q.isolated_corrupt_path is None
    assert [i["id"] for i in q.pending(now=now)] == [
        "i1", "i2"]
    p.write_text(
        '[{"id": ' + "9" * 1000 + ','
        ' "target": "machine-a", "payload": {},'
        ' "status": "pending"}]', encoding="utf-8")
    q = PendingQueue(p)
    assert q.isolated_corrupt_path is not None
# The library never raised the operator's limit.
assert sys.get_int_max_str_digits() == 640
print("QUEUE_640_OK")
'''
        src = Path(__file__).parent.parent / "src"
        proc = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True, text=True, timeout=60,
            env={**os.environ,
                 "PYTHONINTMAXSTRDIGITS": "640",
                 "PYTHONPATH": str(src)})
        self.assertEqual(proc.returncode, 0,
                         proc.stdout + proc.stderr)
        self.assertIn("QUEUE_640_OK", proc.stdout)

    def test_lone_surrogates_refused_everywhere(self):
        import scheduler as _s
        # A valid pair decodes to one code point and is fine.
        self.assertEqual(_s._loads_strict(r'"\ud83d\ude00"'), "\U0001f600")
        for text in (r'"\ud800"', r'"\udc00"', r'"\ud800A"',
                     r'"\udc00\ud800"', r'{"\ud800": 1}',
                     r'["ok", {"k": "\udfff"}]',
                     # Deep nesting: the scan is iterative, so it
                     # rejects instead of RecursionError-crashing.
                     '{"a":' * 500 + r'"\ud800"' + "}" * 500):
            with self.subTest(text=text[:24]):
                with self.assertRaises(ValueError):
                    _s._loads_strict(text)
        # Enqueue: target, payload value, payload key, nested.
        self.assert_enqueue_refused("\ud800", {"v": 1})
        self.assert_enqueue_refused("machine-b", {"v": "\ud800"})
        self.assert_enqueue_refused("machine-b", {"\udc00": 1})
        self.assert_enqueue_refused("machine-b", {"v": ["ok", "\udfff"]})
        # A real astral character is not a lone surrogate.
        self.queue.enqueue("machine-\U0001f600", {"v": "\U0001f600"})
        self.assertEqual(len(self.queue.pending()), 2)
        # Load: surrogate in payload value/key, in target, or in
        # an unknown junk key all isolate-and-restart.
        for raw in (
                r'[{"id": "i1", "target": "a", "status": "pending",'
                r' "payload": {"v": "\ud800"}}]',
                r'[{"id": "i1", "target": "a", "status": "pending",'
                r' "payload": {"\ud800": 1}}]',
                r'[{"id": "i1", "target": "\ud800", "status": "pending",'
                r' "payload": {}}]',
                r'[{"id": "i1", "target": "a", "status": "pending",'
                r' "payload": {}, "junk": "\ud800"}]'):
            with self.subTest(raw=raw[:40]):
                self.assert_load_isolated(raw)

    def test_payload_strict_json_types(self):
        from collections import OrderedDict

        class StrSub(str):
            pass

        bad_payloads = (
            {"v": (1, 2)},                 # tuple reloads as list
            {"v": [(1, 2)]},
            {"v": {1, 2}},
            {"v": b"bytes"},
            {"v": bytearray(b"bytes")},
            {"v": object()},
            {"v": OrderedDict(k=1)},       # exact types only: a
            {"v": StrSub("x")},            # subclass can lie to
            {1: "x"},                      # the audit; non-str
            {True: "x"},                   # keys reload as
            {None: "x"},                   # strings ("true"/
            {1.5: "x"},                    # "null"/...), and
            {(1, 2): "x"},                 # {1: .., "1": ..}
            {1: "x", "1": "y"},            # writes duplicate keys
            {"v": float("nan")},
            {"v": float("inf")},
            {"v": float("-inf")},
            {"v": [float("nan")]},
        )
        for payload in bad_payloads:
            with self.subTest(payload=repr(payload)[:40]):
                self.assert_enqueue_refused("machine-b", payload)
        # Every JSON type, nested, round-trips unchanged.
        good = {"s": "x", "i": -3, "f": 1.5, "b": True, "n": None,
                "l": [1, "x", False, None, 2.5], "d": {"k": "v"}}
        self.queue.enqueue("machine-b", good)
        reloaded = PendingQueue(self.path)
        self.assertIsNone(reloaded.isolated_corrupt_path)
        by_target = {p["target"]: p["payload"] for p in reloaded.pending()}
        self.assertEqual(by_target["machine-b"], good)
        # A JSON number that overflows to inf on parse (1e999 is
        # not the Infinity literal parse_constant rejects) is
        # corruption on load, isolated like anything else.
        for raw in (
                r'[{"id": "i1", "target": "a", "status": "pending",'
                r' "payload": {"v": 1e999}}]',
                r'[{"id": "i1", "target": "a", "status": "pending",'
                r' "payload": {"v": -1e999}}]'):
            with self.subTest(raw=raw[:40]):
                self.assert_load_isolated(raw)


class RefreshTests(unittest.TestCase):
    def test_two_machine_delegates_to_duty(self):
        plan = refresh_plan(2)
        self.assertEqual(plan["mode"], "duty_local")
        self.assertTrue(plan["epoch_guard"])
        self.assertEqual(refresh_plan(3)["mode"], "coordinator")

    def test_epoch_prevents_double_run(self):
        epoch = RefreshEpoch()
        e1 = epoch.begin_shift("machine-a")
        self.assertTrue(epoch.mark_ran("machine-a", e1, "hourly"))
        self.assertFalse(epoch.mark_ran("machine-a", e1, "hourly"))
        e2 = epoch.begin_shift("machine-b")
        # Late timer on the old duty with the old epoch is rejected.
        self.assertFalse(epoch.should_run("machine-a", e1, "hourly"))
        self.assertTrue(epoch.should_run("machine-b", e2, "hourly"))


class FakeClient:
    def __init__(self):
        self.calls = []

    def get_state(self, machine_id):
        self.calls.append(("get_state", machine_id))
        return "running"

    def resume(self, machine_id):
        self.calls.append(("resume", machine_id))

    def suspend(self, machine_id):
        self.calls.append(("suspend", machine_id))

    def start(self, machine_id):
        self.calls.append(("start", machine_id))


class CoordinatorWindowTests(unittest.TestCase):
    def test_only_middle_of_shift(self):
        # eff duty 105, guard 45 -> window is minutes 45..60 only.
        self.assertFalse(coordinator_deploy_window(10, 105, coordinator_state="suspended"))
        self.assertTrue(coordinator_deploy_window(50, 105, coordinator_state="suspended"))
        self.assertTrue(coordinator_deploy_window(50, 105, coordinator_state="running"))
        self.assertFalse(coordinator_deploy_window(90, 105, coordinator_state="running"))

    def test_fail_closed_states(self):
        self.assertFalse(coordinator_deploy_window(50, 105, coordinator_state=None))
        self.assertFalse(coordinator_deploy_window(50, 105, coordinator_state="cooldown"))
        self.assertFalse(coordinator_deploy_window(50, 105, coordinator_state="down"))
        self.assertFalse(
            coordinator_deploy_window(50, 105, coordinator_state="running", api_ok=False)
        )

    def test_no_window_when_guard_eats_shift(self):
        self.assertFalse(coordinator_deploy_window(45, 90, coordinator_state="running"))


class KeeperTests(unittest.TestCase):
    def test_fail_closed_no_actions_when_api_unknown(self):
        client = FakeClient()
        keeper = Keeper(client)
        decisions = keeper.plan(
            api_ok=False,
            states={"machine-a": None, "machine-b": None},
            duty_id="machine-a",
            next_duty_id="machine-b",
            minutes_into_shift=10,
            eff_duty=105,
            minutes_until_handover=3,
        )
        self.assertEqual([(d.action, d.machine_id) for d in decisions], [("none", None)])
        self.assertEqual(keeper.execute(decisions, api_ok=False), [])
        self.assertEqual(client.calls, [])

    def test_prewarm_resume_only_when_known_suspended(self):
        keeper = Keeper(FakeClient())
        decisions = keeper.plan(
            api_ok=True,
            states={"machine-a": "running", "machine-b": "suspended"},
            duty_id="machine-a",
            next_duty_id="machine-b",
            minutes_into_shift=100,
            eff_duty=105,
            minutes_until_handover=3,
        )
        actions = {(d.action, d.machine_id) for d in decisions}
        self.assertIn(("resume", "machine-b"), actions)
        self.assertIn(("probe", "machine-a"), actions)

    def test_resting_machine_never_touched(self):
        client = FakeClient()
        keeper = Keeper(client)
        decisions = keeper.plan(
            api_ok=True,
            states={"machine-a": "running", "machine-b": "suspended", "machine-c": "running"},
            duty_id="machine-a",
            next_duty_id="machine-b",
            minutes_into_shift=10,
            eff_duty=105,
            minutes_until_handover=95,
        )
        self.assertTrue(all(d.machine_id != "machine-c" for d in decisions))

    def test_cold_start_resumes_suspended_duty(self):
        # Fresh deployment / cooldown just ended: duty suspended, nobody
        # running.  Without this the system stays dead forever.
        keeper = Keeper(FakeClient())
        decisions = keeper.plan(
            api_ok=True,
            states={"machine-a": "suspended", "machine-b": "suspended"},
            duty_id="machine-a",
            next_duty_id="machine-b",
            minutes_into_shift=0,
            eff_duty=105,
            minutes_until_handover=105,
        )
        self.assertIn(("resume", "machine-a"), {(d.action, d.machine_id) for d in decisions})
        # But if next is already running, do not resume duty (handover instead).
        decisions = keeper.plan(
            api_ok=True,
            states={"machine-a": "suspended", "machine-b": "running"},
            duty_id="machine-a",
            next_duty_id="machine-b",
            minutes_into_shift=0,
            eff_duty=105,
            minutes_until_handover=105,
        )
        self.assertNotIn(("resume", "machine-a"), {(d.action, d.machine_id) for d in decisions})

    def test_late_prewarm_after_missed_window(self):
        keeper = Keeper(FakeClient())
        decisions = keeper.plan(
            api_ok=True,
            states={"machine-a": "running", "machine-b": "suspended"},
            duty_id="machine-a",
            next_duty_id="machine-b",
            minutes_into_shift=120,
            eff_duty=105,
            minutes_until_handover=-15,
        )
        self.assertIn(("resume", "machine-b"), {(d.action, d.machine_id) for d in decisions})

    def test_post_handover_suspend_only_prev_duty(self):
        keeper = Keeper(FakeClient())
        decisions = keeper.plan(
            api_ok=True,
            states={"machine-a": "running", "machine-b": "running", "machine-c": "suspended"},
            duty_id="machine-b",
            next_duty_id="machine-c",
            minutes_into_shift=10,
            eff_duty=105,
            minutes_until_handover=95,
            prev_duty_id="machine-a",
            minutes_since_handover=6,
        )
        self.assertIn(("suspend", "machine-a"), {(d.action, d.machine_id) for d in decisions})
        # Too early: no suspend yet.
        decisions = keeper.plan(
            api_ok=True,
            states={"machine-a": "running", "machine-b": "running", "machine-c": "suspended"},
            duty_id="machine-b",
            next_duty_id="machine-c",
            minutes_into_shift=3,
            eff_duty=105,
            minutes_until_handover=102,
            prev_duty_id="machine-a",
            minutes_since_handover=3,
        )
        self.assertNotIn("suspend", {d.action for d in decisions})

    def test_heartbeat_freshness(self):
        hb1 = Heartbeat.new("machine-a")
        hb2 = hb1.advance()
        self.assertTrue(heartbeat_is_fresh(hb1, hb2))
        # Replay of the same heartbeat is not fresh.
        self.assertFalse(heartbeat_is_fresh(hb2, hb2))
        # Stale wall clock is not fresh.
        self.assertFalse(
            heartbeat_is_fresh(None, hb2, now_wall=hb2.wall_ts + 10_000)
        )


class ReviewFixTests(unittest.TestCase):
    def test_cold_start_fail_closed_on_unknown_or_running_other(self):
        k = Keeper(FakeClient())
        base = dict(api_ok=True, duty_id="a", next_duty_id="b",
                    minutes_into_shift=0, eff_duty=105, minutes_until_handover=105)
        for states in ({"a": "suspended", "b": None},
                       {"a": "suspended", "b": "suspended", "c": "running"},
                       {"a": "suspended", "b": "suspended", "c": None}):
            d = k.plan(states=states, **base)
            self.assertNotIn(("resume", "a"), {(x.action, x.machine_id) for x in d}, states)
        # duty down + next suspended: cover resumes NEXT only --
        # starting duty too would wake two machines in one tick.
        d = k.plan(states={"a": "down", "b": "suspended"}, **base)
        self.assertEqual({(x.action, x.machine_id) for x in d
                          if x.action in ("resume", "start")}, {("resume", "b")})
        d = k.plan(states={"a": "down", "b": "cooldown"}, **base)
        self.assertIn(("start", "a"), {(x.action, x.machine_id) for x in d})

    def test_post_handover_suspend_requires_duty_running(self):
        k = Keeper(FakeClient())
        d = k.plan(api_ok=True, states={"a": "running", "b": "suspended", "c": "suspended"},
                   duty_id="b", next_duty_id="c", minutes_into_shift=10, eff_duty=105,
                   minutes_until_handover=95, prev_duty_id="a", minutes_since_handover=6)
        self.assertNotIn("suspend", {x.action for x in d})
        self.assertTrue(any("skipped_duty_not_running" in x.reason for x in d))

    def test_strict_numeric_validation(self):
        with self.assertRaises(ValueError): FencingArbiter(max_fence=1.5)
        with self.assertRaises(ValueError): rotation_feasibility(2.5, 180, 120)
        with self.assertRaises(ValueError): rotation_feasibility(2, 180, 120, margin_minutes=float("nan"))
        e = RefreshEpoch(); ep = e.begin_shift("a")
        self.assertFalse(e.should_run("a", True, "j"))
        self.assertFalse(e.should_run("a", -1, "j"))
        self.assertFalse(e.mark_ran("a", float(ep), "j"))

    def test_queue_missing_file_clears_ghosts_and_oserror_propagates(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "p.json"
            q = PendingQueue(path); q.enqueue("a", {})
            path.unlink()
            self.assertEqual(len(q), 0)
            self.assertEqual(q.pending(), [])

    def test_load_config_single_source(self):
        cfg = load_config(Path(__file__).parent.parent / "config.example.json",
                          allow_placeholders=True)
        self.assertEqual(cfg["run_cap_tiers"], [120.0, 240.0, 480.0])
        self.assertEqual(cfg["cooldown_minutes"], 135.0)  # worst tier
        self.assertEqual(cfg["machine_to_account"]["machine-a"], "A")
        self.assertEqual(cfg["sentinel_machines"][0]["baseUrl"],
                         "https://machine-a.example.com")

    def test_heartbeat_skew_and_retired_boot(self):
        hb1 = Heartbeat.new("a"); hb2 = hb1.advance()
        self.assertTrue(heartbeat_is_fresh(hb1, hb2, now_wall=hb2.wall_ts - 3))
        self.assertFalse(heartbeat_is_fresh(hb1, hb2, now_wall=hb2.wall_ts - 60))
        k = Keeper(FakeClient())
        self.assertTrue(k.observe_heartbeat(hb1))
        hb_new_boot = Heartbeat.new("a")
        self.assertTrue(k.observe_heartbeat(hb_new_boot))
        # Replay from the retired boot is rejected even if "fresh".
        self.assertFalse(k.observe_heartbeat(hb2))
        # Fence below arbiter current token rejected on first sight.
        arb = FencingArbiter(); arb.issue("h"); arb.issue("h")
        k2 = Keeper(FakeClient(), arbiter=arb)
        self.assertFalse(k2.observe_heartbeat(Heartbeat.new("b", fence_token=1)))



class Round6SchedulerTests(unittest.TestCase):
    def test_epoch_should_run_cross_process(self):
        with tempfile.TemporaryDirectory() as td:
            path=str(Path(td)/"e.json")
            e1=RefreshEpoch(state_path=path); e2=RefreshEpoch(state_path=path)
            ep=e1.begin_shift("a")
            self.assertTrue(e2.should_run("a",ep,"job"))
            self.assertTrue(e1.mark_ran("a",ep,"job"))
            self.assertFalse(e2.should_run("a",ep,"job"))
            ep2=e1.begin_shift("b")
            self.assertFalse(e2.should_run("a",ep,"job"))
            self.assertTrue(e2.should_run("b",ep2,"job"))
    def test_write_failure_does_not_tear_memory(self):
        import scheduler as _s
        arb=FencingArbiter(); arb.issue("h1")
        orig=_s._atomic_write_json
        arb2_path=None
        with tempfile.TemporaryDirectory() as td:
            arb2=FencingArbiter(state_path=Path(td)/"f.json"); arb2.issue("h1")
            _s._atomic_write_json=lambda *a,**k: (_ for _ in ()).throw(OSError("disk full"))
            try:
                with self.assertRaises(OSError): arb2.issue("h2")
            finally:
                _s._atomic_write_json=orig
            self.assertEqual(arb2.current(),(1,"h1"))
    def test_queue_isolation_failure_fail_closed_and_oserror(self):
        with tempfile.TemporaryDirectory() as td:
            path=Path(td)/"p.json"; path.write_text("{corrupt")
            import scheduler as _s
            orig=_s.os.replace
            _s.os.replace=lambda *a,**k: (_ for _ in ()).throw(OSError("nope"))
            try:
                with self.assertRaises(RuntimeError): PendingQueue(path)
            finally:
                _s.os.replace=orig
            self.assertEqual(path.read_text(),"{corrupt")  # evidence intact
        # OSError on read propagates (not isolated as corruption)
        with tempfile.TemporaryDirectory() as td:
            path=Path(td)/"p.json"; q=PendingQueue(path); q.enqueue("a",{})
            path.chmod(0)
            try:
                import os as _os
                if _os.geteuid()==0:
                    self.skipTest("root ignores chmod")
                with self.assertRaises(OSError): q.pending()
            finally:
                path.chmod(0o600)
    def test_load_config_strict(self):
        import json as _json
        base={"machines":[{"id":"a","role":"service","account":"A",
                           "base_url":"https://a.example.org"},
                          {"id":"b","role":"service","account":"B"}]}
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/"c.json"
            for mutate in (
                lambda d: d.update(keeper="nope"),
                lambda d: d.update(pad_skip=[1]),
                lambda d: d.update(shift_minutes=0),
                lambda d: d.update(run_cap_minutes=-1),
                lambda d: d.update(cooldown_minutes=-5),
                lambda d: d["machines"][0].update(base_url="https://x.example.net."),
            ):
                import copy; d=copy.deepcopy(base); mutate(d)
                p.write_text(_json.dumps(d))
                with self.assertRaises(ValueError): load_config(p)
    def test_feasibility_prewarm_jitter(self):
        r=rotation_feasibility(3,180,120,pad_minutes=35,
                               scheduler_max_delay_minutes=20)
        self.assertFalse(r["feasible"])
        self.assertTrue(any("prewarm" in p for p in r["problems"]))
        ok=rotation_feasibility(3,180,120,pad_minutes=35,prewarm_minutes=25,
                                scheduler_max_delay_minutes=20)
        self.assertTrue(ok["feasible"],ok)


class AuditFixSchedulerTests(unittest.TestCase):
    def test_may_touch_boundary_and_strict_api_ok(self):
        # Half-open [0, eff): at exactly eff the shift has ended.
        self.assertFalse(may_touch("running", api_ok=True, is_duty=True,
                                   minutes_into_shift=105, eff_duty=105))
        self.assertTrue(may_touch("running", api_ok=True, is_duty=True,
                                  minutes_into_shift=104.9, eff_duty=105))
        for bad in (1, "yes", None):
            self.assertFalse(may_touch("running", api_ok=bad, is_duty=True,
                                       minutes_into_shift=10, eff_duty=105))
        self.assertFalse(may_touch("running", api_ok=True, is_duty=1,
                                   minutes_into_shift=10, eff_duty=105))

    def test_flock_timeout_fail_closed(self):
        import fcntl, os, scheduler as _s
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "state.json"
            fd = os.open(str(path) + ".lock", os.O_CREAT | os.O_RDWR, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX)
            try:
                with self.assertRaises(TimeoutError):
                    with _s._file_lock(path, timeout_seconds=0.2):
                        pass
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN); os.close(fd)
            with _s._file_lock(path, timeout_seconds=1):
                pass  # free lock acquires fine

    def test_epoch_claim_atomic_and_state_validation(self):
        with tempfile.TemporaryDirectory() as td:
            path = str(Path(td) / "e.json")
            e1 = RefreshEpoch(state_path=path)
            e2 = RefreshEpoch(state_path=path)
            ep = e1.begin_shift("a")
            self.assertTrue(e1.claim("a", ep, "job"))
            self.assertFalse(e2.claim("a", ep, "job"))  # exactly once
            self.assertFalse(e1.claim("a", ep, ""))
            # corrupt ran entry (future epoch) refuses to load
            data = json.loads(Path(path).read_text())
            data["ran"] = [[ep + 5, "job"]]
            Path(path).write_text(json.dumps(data))
            with self.assertRaises(ValueError):
                RefreshEpoch(state_path=path)
            # missing file at construction = new; disappearing later raises
            path2 = str(Path(td) / "e2.json")
            e3 = RefreshEpoch(state_path=path2)
            self.assertTrue(Path(path2).exists())
            Path(path2).unlink()
            with self.assertRaises(RuntimeError):
                e3.begin_shift("a")

    def test_fence_observe_jump_cap_and_missing_state(self):
        arb = FencingArbiter(max_fence=10**9)
        arb.issue("h1")
        self.assertFalse(arb.observe("evil", 10**6))  # poison jump
        self.assertTrue(arb.observe("h2", 50))
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "f.json"
            a = FencingArbiter(state_path=path)
            self.assertTrue(path.exists())  # created at construction
            a.issue("h1")
            path.unlink()
            with self.assertRaises(RuntimeError):
                a.issue("h2")

    def test_queue_duplicate_id_and_nan_payload(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "p.json"
            q = PendingQueue(path)
            item = q.enqueue("a", {"v": 1})
            data = json.loads(path.read_text())
            data.append(dict(data[0]))  # duplicate id
            path.write_text(json.dumps(data))
            q2 = PendingQueue(path)
            self.assertEqual(q2.pending(), [])  # isolated as corrupt
            self.assertIsNotNone(q2.isolated_corrupt_path)
            with self.assertRaises(ValueError):
                q2.enqueue("a", {"v": float("nan")})  # allow_nan=False
            self.assertEqual(q2.pending(), [])

    def test_load_config_sections_and_urls(self):
        base = {"machines": [
            {"id": "a", "role": "service", "account": "A",
             "base_url": "https://a.provider.internal"},
            {"id": "b", "role": "service", "account": "B",
             "base_url": "https://b.provider.internal"}]}
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "c.json"
            def check(mutate, **kw):
                import copy; d = copy.deepcopy(base); mutate(d)
                p.write_text(json.dumps(d))
                with self.assertRaises(ValueError):
                    load_config(p, **kw)
            check(lambda d: d.update(sentinel=[]))
            check(lambda d: d.update(entry="nope"))
            check(lambda d: d.update(keeper=None))
            check(lambda d: d.update(run_cap_tiers=[]))
            check(lambda d: d.update(run_cap_tiers=[120, 120]))
            check(lambda d: d.update(cooldown_tier_minutes=[]))
            check(lambda d: d.update(sentinel={
                "enabled": True, "base_url": "http://x.provider.internal"}))
            check(lambda d: d.update(sentinel={
                "enabled": True, "base_url": "https://user:pw@x.provider.internal"}))
            check(lambda d: d.update(entry={
                "webhook_url": "https://hooks.example.com/x"}))
            check(lambda d: d.update(entry={"webhook_url": "not-a-url"}))
            check(lambda d: d["machines"][0].update(
                base_url="ftp://a.provider.internal"))
            # valid sentinel/entry pass
            import copy; d = copy.deepcopy(base)
            d.update(sentinel={"enabled": True,
                               "base_url": "https://s.provider.internal"},
                     entry={"webhook_url": "https://h.provider.internal/x",
                            "target_file": "/tmp/entry.json"})
            p.write_text(json.dumps(d))
            load_config(p)

    def test_feasibility_cooldown_deducts_prewarm(self):
        # N=2, eff=105, prewarm=5: cover is 100, not 105.
        r = rotation_feasibility(2, 180, 120, cooldown_minutes=102)
        self.assertFalse(r["feasible"], r)
        self.assertTrue(any("cooldown" in x for x in r["problems"]))
        r = rotation_feasibility(2, 180, 120, cooldown_minutes=100)
        self.assertTrue(r["feasible"], r)



class EntryTokenEnvTests(unittest.TestCase):
    """Audit item 8: entry.token_env "" (no-auth webhook) is valid;
    sentinel.token_env "" is not."""

    def test_entry_token_env_empty_allowed_sentinel_not(self):
        base = {"machines": [
            {"id": "a", "role": "service", "account": "A",
             "base_url": "https://a.provider.internal"},
            {"id": "b", "role": "service", "account": "B",
             "base_url": "https://b.provider.internal"}]}
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "c.json"
            import copy
            d = copy.deepcopy(base)
            d["entry"] = {"webhook_url": "https://h.provider.internal/x",
                          "token_env": ""}
            p.write_text(json.dumps(d))
            load_config(p)  # must not raise
            d = copy.deepcopy(base)
            d["sentinel"] = {"enabled": False, "token_env": ""}
            p.write_text(json.dumps(d))
            with self.assertRaises(ValueError):
                load_config(p)
            d = copy.deepcopy(base)
            d["entry"] = {"token_env": "bad-name"}
            p.write_text(json.dumps(d))
            with self.assertRaises(ValueError):
                load_config(p)




class HugeIntAndMayTouchRelevanceTests(unittest.TestCase):
    """10**400 must Fail-Closed, never OverflowError; may_touch
    relevance flags admit serving/cover/candidate only."""

    HUGE = 10 ** 400

    def test_may_touch_huge_numbers_fail_closed(self):
        self.assertFalse(may_touch(
            "running", api_ok=True, is_duty=True,
            minutes_into_shift=self.HUGE, eff_duty=105))
        self.assertFalse(may_touch(
            "running", api_ok=True, is_duty=False,
            minutes_until_own_shift=self.HUGE, prewarm_minutes=5))
        self.assertFalse(may_touch(
            "running", api_ok=True, is_duty=False,
            minutes_until_own_shift=3, prewarm_minutes=self.HUGE))

    def test_may_touch_relevance_flags(self):
        # Resting running machine: no relevance, no touch.
        self.assertFalse(may_touch(
            "running", api_ok=True, is_duty=False,
            minutes_until_own_shift=60, prewarm_minutes=5))
        for flag in ("is_serving", "is_cover",
                     "is_handover_candidate"):
            self.assertTrue(may_touch(
                "running", api_ok=True, is_duty=False,
                **{flag: True}), flag)
            # Still Fail-Closed on unknown API / non-running /
            # non-bool flag.
            self.assertFalse(may_touch(
                "running", api_ok=False, is_duty=False,
                **{flag: True}), flag)
            self.assertFalse(may_touch(
                "suspended", api_ok=True, is_duty=False,
                **{flag: True}), flag)
            self.assertFalse(may_touch(
                "running", api_ok=True, is_duty=False,
                **{flag: 1}), flag)

    def test_finite_helpers_huge_raise_value_error_not_overflow(self):
        with self.assertRaises(ValueError):
            eff_duty_minutes(self.HUGE, 120, pad_minutes=15)
        with self.assertRaises(ValueError):
            should_pad_handover(self.HUGE, 120, pad_minutes=15)
        with self.assertRaises(ValueError):
            safe_window_minutes(self.HUGE, pad_minutes=45)
        self.assertFalse(coordinator_deploy_window(
            self.HUGE, 105, coordinator_state="running"))
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "c.json"
            p.write_text(json.dumps({
                "machines": [
                    {"id": "a", "role": "service"},
                    {"id": "b", "role": "service"}],
                "shift_minutes": self.HUGE}))
            with self.assertRaises(ValueError):
                load_config(p)


class LoadConfigSentinelAlignmentTests(unittest.TestCase):
    """load_config mirrors the sentinel machine-table口径:
    canonical duplicate base_url, query/fragment, port 0,
    account <= 16, the sentinel placeholder hosts, and the
    handover section type.  A config that loads must not
    produce a sentinel table the sentinel itself refuses."""

    BASE = {"machines": [
        {"id": "a", "role": "service", "account": "A",
         "base_url": "https://a.provider.internal"},
        {"id": "b", "role": "service", "account": "B",
         "base_url": "https://b.provider.internal"}]}

    def _load(self, mutate=None, **kw):
        import copy
        d = copy.deepcopy(self.BASE)
        if mutate:
            mutate(d)
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "c.json"
            p.write_text(json.dumps(d))
            return load_config(p, **kw)

    def _rejects(self, mutate, **kw):
        with self.assertRaises(ValueError):
            self._load(mutate, **kw)

    def test_canonical_form_written_back(self):
        cfg = self._load(lambda d: (
            d["machines"][0].update(
                base_url="HTTPS://A.Provider.Internal.:0443/prefix/"),
            d.update(sentinel={
                "enabled": True,
                "base_url": "https://S.Provider.Internal.:443/"})))
        self.assertEqual(cfg["machines"][0]["base_url"],
                         "https://a.provider.internal/prefix")
        self.assertEqual(cfg["sentinel_machines"][0]["baseUrl"],
                         "https://a.provider.internal/prefix")
        self.assertEqual(cfg["sentinel"]["base_url"],
                         "https://s.provider.internal")
        # Percent-escape of an unreserved char canonicalises;
        # IPv6 compresses and drops the default port.
        cfg = self._load(lambda d: (
            d["machines"][0].update(
                base_url="https://a.provider.internal/%70refix"),
            d["machines"][1].update(
                base_url="https://[0:0::1]:443/")))
        self.assertEqual(cfg["machines"][0]["base_url"],
                         "https://a.provider.internal/prefix")
        self.assertEqual(cfg["machines"][1]["base_url"],
                         "https://[::1]")

    def test_duplicate_base_url_after_canonicalisation(self):
        for dup in ("https://a.provider.internal",
                    "https://A.provider.internal.:443/",
                    "https://a.provider.internal:0443"):
            with self.subTest(dup=dup):
                self._rejects(lambda d, dup=dup:
                              d["machines"][1].update(base_url=dup))
        # Path-prefix spellings of one machine collide too.
        self._rejects(lambda d: (
            d["machines"][0].update(
                base_url="https://same.provider.internal/p/"),
            d["machines"][1].update(
                base_url="https://same.provider.internal/%70")))
        # Distinct paths on one host are distinct base URLs.
        self._load(lambda d: (
            d["machines"][0].update(
                base_url="https://same.provider.internal/a"),
            d["machines"][1].update(
                base_url="https://same.provider.internal/b")))
        # Duplicate is a format error: allow_placeholders
        # does not waive it.
        self._rejects(lambda d: (
            d["machines"][0].update(
                base_url="https://a.example.com"),
            d["machines"][1].update(
                base_url="https://a.example.com/")),
            allow_placeholders=True)

    def test_hostname_ascii_punycode_and_label_whitelist(self):
        # Same口径 as the entry layer: strict ASCII DNS labels,
        # IDN only in punycode.  Non-ASCII is refused, never
        # IDNA-encoded here -- Python's codec maps faß -> fass
        # while the sentinel's URL parser punycodes it to
        # xn--fa-hia, so the faß / xn--fa-hia twins would name
        # two different hosts to two consumers instead of
        # colliding as the duplicate they are; ς is lossy-mapped
        # to σ.  Label charset is a whitelist (a^b / a|b /
        # underscore / edge hyphens are not hostnames), and the
        # dotted-quad test is ASCII digits only (Arabic-Indic
        # digits pass isdigit()/int() but are not an IPv4
        # literal).
        for bad in ("https://faß.provider.internal",
                    "https://ς.provider.internal",
                    "https://a^b.provider.internal",
                    "https://a|b.provider.internal",
                    "https://a_b.provider.internal",
                    "https://-a.provider.internal",
                    "https://a-.provider.internal",
                    "https://a..provider.internal",
                    "https://a.provider.internal..",
                    "https://١٢٧.٠.٠.١",
                    "https://a.b.c.١٢٣",
                    "https://a.provider.0x7f"):
            with self.subTest(bad=bad):
                self._rejects(lambda d, bad=bad:
                              d["machines"][0].update(base_url=bad))
        # The twin pair together is refused (the non-ASCII
        # spelling), not loaded as two distinct machines.
        self._rejects(lambda d: (
            d["machines"][0].update(
                base_url="https://faß.provider.internal"),
            d["machines"][1].update(
                base_url="https://xn--fa-hia.provider.internal")))
        # allow_placeholders waives only the placeholder test,
        # never the hostname format.
        self._rejects(lambda d: d["machines"][0].update(
            base_url="https://faß.example.com"),
            allow_placeholders=True)
        # Every URL field shares the rule, not just machines.
        self._rejects(lambda d: d.update(sentinel={
            "enabled": True,
            "base_url": "https://faß.provider.internal"}))
        self._rejects(lambda d: d.update(entry={
            "webhook_url": "https://a^b.provider.internal/hook"}))
        # Punycode spelling loads and is kept canonical; one
        # trailing root dot normalises away; a strict dotted
        # quad and hyphenated labels are fine.
        cfg = self._load(lambda d: d["machines"][0].update(
            base_url="https://XN--FA-HIA.Provider.Internal./"))
        self.assertEqual(cfg["machines"][0]["base_url"],
                         "https://xn--fa-hia.provider.internal")
        cfg = self._load(lambda d: d["machines"][0].update(
            base_url="https://127.0.0.1:8443"))
        self.assertEqual(cfg["machines"][0]["base_url"],
                         "https://127.0.0.1:8443")
        self._load(lambda d: d["machines"][0].update(
            base_url="https://a-b1.provider.internal"))

    def test_query_fragment_port_and_spelling_rejected(self):
        for bad in ("https://a.provider.internal?x=1",
                    "https://a.provider.internal?",
                    "https://a.provider.internal#frag",
                    "https://a.provider.internal#",
                    "https://a.provider.internal:0",
                    "https://a.provider.internal:000",
                    "https://a.provider.internal:",
                    "https://a.provider.internal:99999",
                    "https://a.provider.internal:44x3",
                    "https://@a.provider.internal",
                    "https://user@a.provider.internal",
                    "https://a.provider.internal\\path",
                    "https://a.provider.internal/a b",
                    "https://a.provider.internal/a/../b",
                    "https://a.provider.internal/%2e%2e/b",
                    "https://a.provider.internal//b",
                    "https://a.provider.internal/%zz",
                    "https://999.1.1.1",
                    "https://0177.0.0.1",
                    "https://0x7f.1",
                    "https://%65xample.com",
                    "https://" + "a" * 510 + ".provider.internal"):
            with self.subTest(bad=bad):
                self._rejects(lambda d, bad=bad:
                              d["machines"][0].update(base_url=bad))
        # Format rules bind even for placeholder configs.
        self._rejects(lambda d: d["machines"][0].update(
            base_url="https://a.example.com?x=1"),
            allow_placeholders=True)
        self._rejects(lambda d: d["machines"][0].update(
            base_url="https://a.example.com:0"),
            allow_placeholders=True)

    def test_placeholder_hosts_match_sentinel(self):
        for host in ("a.example.com", "example.org", "x.example.net",
                     "a.example", "a.invalid", "a.internal.test",
                     "a.localhost", "placeholder.provider.internal",
                     "my-placeholder-host.provider.internal",
                     "replace-me.provider.internal",
                     "your-machine.provider.internal",
                     "your_machine.provider.internal"):
            with self.subTest(host=host):
                self._rejects(lambda d, host=host:
                              d["machines"][0].update(
                                  base_url=f"https://{host}"))
        # allow_placeholders waives only the placeholder test.
        cfg = self._load(lambda d: d["machines"][0].update(
            base_url="https://a.internal.test"),
            allow_placeholders=True)
        self.assertEqual(cfg["machines"][0]["base_url"],
                         "https://a.internal.test")

    def test_account_label_capped_at_16(self):
        self._load(lambda d: d["machines"][0].update(
            account="A" * 16))
        for bad in ("A" * 17, "", "a", "A-1", 7):
            with self.subTest(account=bad):
                self._rejects(lambda d, bad=bad:
                              d["machines"][0].update(account=bad))

    def test_handover_section_must_be_object(self):
        for bad in ([], "nope", None, 1, True):
            with self.subTest(handover=bad):
                self._rejects(lambda d, bad=bad:
                              d.update(handover=bad))
        self._load(lambda d: d.update(handover={}))
        cfg = self._load(lambda d: d.update(
            handover={"enabled": True, "drain_seconds": 30}))
        self.assertTrue(cfg["handover"]["enabled"])

    def test_sentinel_and_entry_urls_same_rules(self):
        # sentinel.base_url: query / port 0 / placeholder-when-
        # enabled rejected like a machine base_url.
        for bad in ("https://s.provider.internal?x=1",
                    "https://s.provider.internal:0",
                    "https://s.internal.test"):
            with self.subTest(bad=bad):
                self._rejects(lambda d, bad=bad: d.update(sentinel={
                    "enabled": True, "base_url": bad}))
        # Disabled sentinel may still carry a placeholder base
        # (format rules still bind).
        self._load(lambda d: d.update(sentinel={
            "enabled": False,
            "base_url": "https://sentinel.example.com"}))
        self._rejects(lambda d: d.update(sentinel={
            "enabled": False,
            "base_url": "https://sentinel.example.com?x=1"}))
        # entry.webhook_url: same format/placeholder口径,
        # operator spelling (trailing slash) preserved.
        for bad in ("https://h.provider.internal/hook?x=1",
                    "https://h.provider.internal:0/hook",
                    "https://h.internal.test/hook"):
            with self.subTest(bad=bad):
                self._rejects(lambda d, bad=bad: d.update(entry={
                    "webhook_url": bad}))
        cfg = self._load(lambda d: d.update(entry={
            "webhook_url": "https://H.Provider.Internal/hook/"}))
        self.assertEqual(cfg["entry"]["webhook_url"],
                         "https://H.Provider.Internal/hook/")

    def test_semicolon_path_segment_not_swallowed(self):
        # urlparse split ";params" off the LAST segment, so
        # "/a;b" canonicalised to "/a" ("/;x" to "/") while
        # "/a;b/" and "/a;b/c" kept it -- disagreeing with
        # the sentinel's URL parser, falsely colliding
        # "/a;b" with "/a" as duplicates and falsely
        # separating "/a;b" from "/a;b/".  urlsplit keeps
        # the whole path in every position.
        for raw, canonical in (
                # Last segment carries the ";params".
                ("https://a.provider.internal/prefix;x",
                 "https://a.provider.internal/prefix;x"),
                ("https://a.provider.internal/prefix;",
                 "https://a.provider.internal/prefix;"),
                ("https://a.provider.internal/;x",
                 "https://a.provider.internal/;x"),
                # Non-last segment (already kept before).
                ("https://a.provider.internal/prefix;x/more",
                 "https://a.provider.internal/prefix;x/more"),
                # Trailing slash strips, ";..." stays.
                ("https://a.provider.internal/prefix;x/",
                 "https://a.provider.internal/prefix;x"),
                ("https://a.provider.internal/prefix;x/more/",
                 "https://a.provider.internal/prefix;x/more")):
            with self.subTest(raw=raw):
                cfg = self._load(lambda d, raw=raw:
                                 d["machines"][0].update(
                                     base_url=raw))
                self.assertEqual(cfg["machines"][0]["base_url"],
                                 canonical)
                self.assertEqual(
                    cfg["sentinel_machines"][0]["baseUrl"],
                    canonical)
        # Duplicate pairs: trailing-slash spelling of one
        # ";..." base collides; the bare prefix is a
        # DIFFERENT base and must load alongside it.
        self._rejects(lambda d: (
            d["machines"][0].update(
                base_url="https://same.provider.internal/a;b"),
            d["machines"][1].update(
                base_url="https://same.provider.internal/a;b/")))
        self._rejects(lambda d: (
            d["machines"][0].update(
                base_url="https://same.provider.internal/a;b/c"),
            d["machines"][1].update(
                base_url="https://same.provider.internal/a;b/c/")))
        cfg = self._load(lambda d: (
            d["machines"][0].update(
                base_url="https://same.provider.internal/a;b"),
            d["machines"][1].update(
                base_url="https://same.provider.internal/a")))
        self.assertEqual(
            [m["base_url"] for m in cfg["machines"]],
            ["https://same.provider.internal/a;b",
             "https://same.provider.internal/a"])
        # sentinel.base_url shares the canonicaliser: its
        # ";..." segment survives into the heartbeat base.
        cfg = self._load(lambda d: d.update(sentinel={
            "enabled": True,
            "base_url": "https://s.provider.internal/hb;x/"}))
        self.assertEqual(cfg["sentinel"]["base_url"],
                         "https://s.provider.internal/hb;x")

    def test_semicolon_duplicate_pairs_python_js_differential(self):
        # The same duplicate/distinct pairs through
        # load_config (Python) and the sentinel Worker's
        # machine-table validation (JS, via /health
        # configError): both sides must agree on every pair.
        import os
        import shutil
        import subprocess
        node = shutil.which("node")
        if node is None:
            self.skipTest("node unavailable for JS differential")
        pairs = [
            ("https://same.provider.internal/a;b",
             "https://same.provider.internal/a;b/"),
            ("https://same.provider.internal/a;b",
             "https://same.provider.internal/a"),
            ("https://same.provider.internal/a;b/c",
             "https://same.provider.internal/a;b/c/"),
            ("https://same.provider.internal/a;b/c",
             "https://same.provider.internal/a/c"),
            ("https://same.provider.internal/;x",
             "https://same.provider.internal/"),
            ("https://same.provider.internal/a;",
             "https://same.provider.internal/a"),
            ("https://same.provider.internal/a;b",
             "https://SAME.provider.internal.:443/a;b"),
        ]
        python_dup = []
        for url_a, url_b in pairs:
            try:
                self._load(lambda d, a=url_a, b=url_b: (
                    d["machines"][0].update(base_url=a),
                    d["machines"][1].update(base_url=b)))
                python_dup.append(False)
            except ValueError:
                python_dup.append(True)
        script = """
globalThis.caches = { default: {
  async match() { return null; }, async put() {} } };
const worker = (await import(process.env.WORKER_URL)).default;
let input = "";
for await (const chunk of process.stdin) input += chunk;
const pairs = JSON.parse(input);
const out = [];
for (const [a, b] of pairs) {
  const env = {
    SENTINEL_MODE: "probe_only",
    SENTINEL_TOKEN: "test-token-not-real",
    SENTINEL_MACHINES_JSON: JSON.stringify([
      { id: "machine-a", account: "A", role: "service", baseUrl: a },
      { id: "machine-b", account: "B", role: "service", baseUrl: b }]),
    SENTINEL_KV: { async get() { return null; },
                   async put() {} },
  };
  const res = await worker.fetch(
    new Request("https://sentinel.example.test/health"), env);
  const body = await res.json();
  out.push(body.configError ===
           "machines_table_duplicate_base_url");
}
console.log(JSON.stringify(out));
"""
        worker = (Path(__file__).parent.parent
                  / "sentinel" / "worker.js")
        proc = subprocess.run(
            [node, "--input-type=module", "-e", script],
            input=json.dumps(pairs), capture_output=True,
            text=True, timeout=60,
            env={**os.environ, "WORKER_URL": worker.as_uri()})
        self.assertEqual(proc.returncode, 0, proc.stderr)
        js_dup = json.loads(proc.stdout.strip())
        self.assertEqual(python_dup, js_dup, pairs)
        # And the agreed verdicts are the expected ones, not
        # a shared wrong answer.
        self.assertEqual(
            python_dup,
            [True, False, True, False, False, False, True])

    def test_semicolon_dot_segment_rejected_differential(self):
        # A ";params" suffix must not hide a dot segment:
        # consumers that strip path params before resolving
        # (Java servlet containers and friends) read
        # "/a/..;x" as "/a/.." and serve the parent, so the
        # allowlisted/probed prefix would not be the prefix
        # actually reached.  Split each segment on "%2f"/
        # "%5c" FIRST, then strip each piece's own ";..."
        # (";" or "%3b", whichever first) and "%2e"-
        # normalise, in EVERY position (first /
        # middle / last / trailing-slash).  Near misses stay
        # legal: ";..." itself is part of the path ("/;x",
        # "/a/;.." -- params naming ".." is not a dot
        # segment), and a head that is not exactly "."/".."
        # ("...;x", "..a;x", "a..;x") is an ordinary segment.
        # Same table through load_config (Python) and the
        # sentinel Worker's machine-table validation (JS):
        # both sides must agree on every spelling, and the
        # agreed verdicts must be the expected ones.
        bad_paths = (
            "/a/..;x", "/a/.;x", "/a/..;", "/a/.;",
            "/..;x/b", "/a/..;x/b", "/.;x/b",
            "/a/..;x/", "/a/..;x;y",
            "/%2e%2e;x", "/%2E.;x", "/.%2e;x", "/%2e;x",
            "/a/..%3bx", "/a/..%3Bx", "/a/.%3bx",
            "/a/%2e%2e%3bx", "/a/%2e%3b%2e",
            "/..%3b/b", "/a/..%3b/b",
        )
        good_paths = (
            "/a;b", "/a;b/c", "/;x", "/a/;..", "/a/%3b..",
            "/a/...;x", "/a/..a;x", "/a/a..;x", "/a/.a;x",
            "/a/a.;x", "/a/b%3bc",
        )
        urls = ["https://a.provider.internal" + path
                for path in bad_paths + good_paths]
        expected_bad = ([True] * len(bad_paths)
                        + [False] * len(good_paths))
        python_bad = []
        for url in urls:
            try:
                self._load(lambda d, u=url: d["machines"][0]
                           .update(base_url=u))
                python_bad.append(False)
            except ValueError:
                python_bad.append(True)
        self.assertEqual(python_bad, expected_bad, urls)
        # Every URL field shares the canonicaliser, not just
        # machines: sentinel.base_url / entry.webhook_url
        # refuse the same spellings.
        self._rejects(lambda d: d.update(sentinel={
            "enabled": True,
            "base_url": "https://s.provider.internal/a/..;x"}))
        self._rejects(lambda d: d.update(entry={
            "webhook_url":
                "https://h.provider.internal/a/..%3bx"}))
        import os
        import shutil
        import subprocess
        node = shutil.which("node")
        if node is None:
            self.skipTest("node unavailable for JS differential")
        script = """
globalThis.caches = { default: {
  async match() { return null; }, async put() {} } };
const worker = (await import(process.env.WORKER_URL)).default;
let input = "";
for await (const chunk of process.stdin) input += chunk;
const urls = JSON.parse(input);
const out = [];
let n = 0;
for (const url of urls) {
  const env = {
    SENTINEL_MODE: "probe_only",
    SENTINEL_TOKEN: "test-token-not-real",
    SENTINEL_MACHINES_JSON: JSON.stringify([
      { id: "machine-a", account: "A", role: "service", baseUrl: url },
      { id: "machine-b", account: "B", role: "service",
        baseUrl: "https://b.provider.internal" }]),
    SENTINEL_KV: { async get() { return null; },
                   async put() {} },
  };
  // Distinct client IP per spelling: /health is rate
  // limited per IP and the table outgrows one bucket.
  const res = await worker.fetch(
    new Request("https://sentinel.example.test/health", {
      headers: { "cf-connecting-ip": "192.0.2." + (++n) } }), env);
  const body = await res.json();
  out.push(body.configError);
}
console.log(JSON.stringify(out));
"""
        worker = (Path(__file__).parent.parent
                  / "sentinel" / "worker.js")
        proc = subprocess.run(
            [node, "--input-type=module", "-e", script],
            input=json.dumps(urls), capture_output=True,
            text=True, timeout=60,
            env={**os.environ, "WORKER_URL": worker.as_uri()})
        self.assertEqual(proc.returncode, 0, proc.stderr)
        js_errors = json.loads(proc.stdout.strip())
        self.assertEqual(
            js_errors,
            ["machines_table_invalid_base_url" if bad else None
             for bad in expected_bad], urls)

    def test_encoded_separator_dot_segment_differential(self):
        # An encoded separator must not splice a dot segment
        # into a base-URL path, and ";params" must not
        # shield one either: split each segment on
        # "%2f"/"%5c" FIRST, then strip each piece's own
        # ";params" (";"/"%3b", whichever first) and
        # "%2e"-normalise its head; a "."/".." head is
        # refused.  "/a%2f.." and "/..%5cb" are "/a/.." /
        # "../b", and "/a;b%2f.." is "/a;b/.." -> "/a/..",
        # to a consumer that decodes the separator before
        # stripping params/resolving -- params in an
        # earlier piece do not shield a later piece (the
        # old strip-params-first order waved "/a;b%2f.."
        # and "/;a%2f.." through; both are bad below).
        # Near misses stay legal only where the dot is
        # inside its OWN piece's params ("/a;..%2fb",
        # "/a%3b..%2fb", "/a;b%2f;.."), plus "a%2fb"
        # (ordinary pieces), a bare "/%2f" (empty pieces,
        # retained) and "a%2f%2fb".  The SAME table also
        # locks the
        # adapter API-base alignment (instabox/generic
        # _validate_base_url: ";params" stripping, "%2e"
        # ./.. and empty "//" segments, which they used to
        # accept), runtime._valid_https_url, and BOTH entry
        # forms (core _valid_base_url and the generated
        # Worker's validBaseUrl).  Every side must agree on
        # every spelling, and the agreed verdicts must be
        # the expected ones.
        bad_paths = (
            # Plain / %2e / ;params dot segments and empty
            # segments (the adapter alignment half).
            "/a/../b", "/a/./b", "/..", "/.", "/a/..", "/a/.",
            "/%2e%2e/b", "/%2E/b", "/a/%2e./b", "/a//b",
            "//a", "/a//b/", "/a/..;x", "/a/..%3bx",
            "/%2e%2e;x", "/a%2", "/a%zz",
            # %2f/%5c-spliced dot pieces, every position.
            "/a%2f..", "/a%2f.", "/..%2fb", "/.%2fb",
            "/%2e%2e%2fb", "/a%2F..", "/a%5c..", "/..%5cb",
            "/a%5C%2e%2e", "/%2f..", "/..%2f", "/%5c.",
            "/a/b%2f..%2fc", "/a%2f..;x", "/a%2f..%3bx",
            "/a%2f%2e;x", "/..%2f..", "/.%5c..",
            "/a%2f..%5cb", "/%2e%2f..", "/a/%2f..",
            # Params BEFORE the encoded separator do not
            # shield the dot piece after it (";" and
            # "%3b" params, "%2f"/"%5c" either case, dot
            # spelled plain/"%2e", with/without its own
            # params, first/middle/last/trailing-slash,
            # repeated separators).
            "/a;b%2f..", "/a;b%2f.", "/a;b%5c..",
            "/a;b%5C%2e%2e", "/a;b%2F..", "/a%3bb%2f..",
            "/a%3Bb%5c.", "/;a%2f..", "/;x%2f.",
            "/%3bx%2f..", "/a;b%2f%2e%2e", "/a;b%2f%2E.",
            "/a;b%2f.%2e", "/a;b%2f%2e", "/a;b%2f..;x",
            "/a;b%2f..%3bx", "/a;b%2f.;x", "/x/a;b%2f../y",
            "/a;b%2f../", "/a;b%2fc%2f..", "/a;b%2f%2f..",
            "/a;b%5c..%5cc", "/a;b;c%2f..", "/..;x%2fb",
            "/.%3bx%2fb",
        )
        good_paths = (
            "", "/", "/a/b", "/a;b", "/;x", "/a/;..",
            "/a/%3b..", "/...;x", "/..a;x", "/a..",
            "/a%2fb", "/a%2Fb/c", "/%2f", "/%2F", "/%5c",
            "/a%5cb", "/a%2f%2fb", "/%2f%2f", "/%5c%5c",
            "/a/..b%2fc..",
            "/a/%2e%2e%2e", "/a/.%2eb", "/x%2f...", "/x%2f..a",
            "/a//", "//", "/%2f/", "/a%252f..",
            "/a%2f;%2e%2e",
            # Dot only inside its OWN piece's params, or
            # a near-miss head after params+separator:
            # retained, not dot segments.
            "/a;..%2fb", "/a;.%5cb", "/a%3b..%2fb",
            "/a%3b.%2fb", "/;..%2fb", "/a;b%2f;..",
            "/a;b%2f%3b..", "/a;b%2f;%2e%2e",
            "/a;b%2fc..", "/a;b%2f...", "/a;b%2f..a",
            "/a;b%2fa..", "/a;b%2f%2e%2e%2e",
            "/a;b%2f.%2eb", "/a;b%2f", "/a;b%5c",
            "/;x%2fb", "/a;b%2fc;d", "/a;b%252f..",
            "/a;b%2f..b;c",
        )
        urls = ["https://a.provider.internal" + path
                for path in bad_paths + good_paths]
        expected_bad = ([True] * len(bad_paths)
                        + [False] * len(good_paths))
        # load_config (machines; sentinel.base_url /
        # entry.webhook_url share the canonicaliser).
        python_bad = []
        for url in urls:
            try:
                self._load(lambda d, u=url: d["machines"][0]
                           .update(base_url=u))
                python_bad.append(False)
            except ValueError:
                python_bad.append(True)
        self.assertEqual(python_bad, expected_bad, urls)
        self._rejects(lambda d: d.update(sentinel={
            "enabled": True,
            "base_url": "https://s.provider.internal/a%2f.."}))
        self._rejects(lambda d: d.update(entry={
            "webhook_url":
                "https://h.provider.internal/..%5cb"}))
        self._rejects(lambda d: d.update(sentinel={
            "enabled": True,
            "base_url": "https://s.provider.internal/a;b%2f.."}))
        self._rejects(lambda d: d.update(entry={
            "webhook_url":
                "https://h.provider.internal/;a%5c.."}))
        # A bare "/%2f" is retained (canonical "%2F"), not
        # decoded into a separator or dropped.
        cfg = self._load(lambda d: d["machines"][0].update(
            base_url="https://a.provider.internal/%2f"))
        self.assertEqual(cfg["machines"][0]["base_url"],
                         "https://a.provider.internal/%2F")
        # Both adapters + runtime, same table.
        sys.path.insert(
            0, str(Path(__file__).parent.parent / "examples"))
        import generic_http_adapter
        import instabox_adapter
        import runtime
        for module in (instabox_adapter, generic_http_adapter):
            adapter_bad = []
            for url in urls:
                try:
                    kept = module._validate_base_url(
                        url, allow_http_loopback=False)
                    self.assertEqual(kept, url)  # retained
                    adapter_bad.append(False)
                except module.PlatformUnknownError:
                    adapter_bad.append(True)
            self.assertEqual(adapter_bad, expected_bad,
                             (module.__name__, urls))
        self.assertEqual(
            [not runtime._valid_https_url(url) for url in urls],
            expected_bad, urls)
        # Entry core, same table ("a%2fb" / bare "/%2f" are
        # retained as spelled, not decoded or dropped).
        import entry_proxy
        self.assertEqual(
            [entry_proxy._valid_base_url(url) is None
             for url in urls],
            expected_bad, urls)
        self.assertEqual(
            entry_proxy._valid_base_url(
                "https://a.provider.internal/%2f"),
            "https://a.provider.internal/%2f")
        # Constructor level: the spliced spelling never
        # reaches the network, "/%2f" is kept as spelled.
        with self.assertRaises(
                instabox_adapter.PlatformUnknownError):
            instabox_adapter.InstaBoxAdapter(
                api_base="https://api.provider.internal/a;b%2f..",
                api_key="sk-test-not-real",
                sleep=lambda _s: None)
        with self.assertRaises(
                instabox_adapter.PlatformUnknownError):
            instabox_adapter.InstaBoxAdapter(
                api_base="https://api.provider.internal/a%2f..",
                api_key="k-test", opener=lambda *a, **k: None,
                sleep=lambda _s: None)
        adapter = instabox_adapter.InstaBoxAdapter(
            api_base="https://api.provider.internal/%2f",
            api_key="k-test", opener=lambda *a, **k: None,
            sleep=lambda _s: None)
        self.assertTrue(adapter._base.endswith("/%2f"))
        # Sentinel Worker machine table (JS), same table.
        import os
        import shutil
        import subprocess
        node = shutil.which("node")
        if node is None:
            self.skipTest("node unavailable for JS differential")
        script = """
globalThis.caches = { default: {
  async match() { return null; }, async put() {} } };
const worker = (await import(process.env.WORKER_URL)).default;
let input = "";
for await (const chunk of process.stdin) input += chunk;
const urls = JSON.parse(input);
const out = [];
let n = 0;
for (const url of urls) {
  const env = {
    SENTINEL_MODE: "probe_only",
    SENTINEL_TOKEN: "test-token-not-real-0123456789",
    SENTINEL_MACHINES_JSON: JSON.stringify([
      { id: "machine-a", account: "A", role: "service", baseUrl: url },
      { id: "machine-b", account: "B", role: "service",
        baseUrl: "https://b.provider.internal" }]),
    SENTINEL_KV: { async get() { return null; },
                   async put() {} },
  };
  const res = await worker.fetch(
    new Request("https://sentinel.example.test/health", {
      headers: { "cf-connecting-ip": "192.0.2." + (++n) } }), env);
  const body = await res.json();
  out.push(body.configError);
}
console.log(JSON.stringify(out));
"""
        worker = (Path(__file__).parent.parent
                  / "sentinel" / "worker.js")
        proc = subprocess.run(
            [node, "--input-type=module", "-e", script],
            input=json.dumps(urls), capture_output=True,
            text=True, timeout=60,
            env={**os.environ, "WORKER_URL": worker.as_uri()})
        self.assertEqual(proc.returncode, 0, proc.stderr)
        js_errors = json.loads(proc.stdout.strip())
        self.assertEqual(
            js_errors,
            ["machines_table_invalid_base_url" if bad else None
             for bad in expected_bad], urls)
        # Generated entry Worker, same table.  The rendered
        # code is executed verbatim; the appended export is
        # test-only (validBaseUrl is not a public export),
        # so the full table runs against the exact function
        # visitors' allowlist/payload URLs pass through.
        # (The public fetch surface is covered separately
        # in test_entry_proxy's Worker harness.)
        entry_script = """
const { validBaseUrl } =
  await import(process.env.ENTRY_WORKER_URL);
let input = "";
for await (const chunk of process.stdin) input += chunk;
const urls = JSON.parse(input);
console.log(JSON.stringify(
  urls.map((url) => validBaseUrl(url) === null)));
"""
        with tempfile.TemporaryDirectory() as td:
            entry_worker = Path(td, "entry-worker.mjs")
            entry_worker.write_text(
                entry_proxy.render_worker(
                    {"machine-a":
                     "https://a.provider.internal"},
                    "www.example.com")
                + "\nexport { validBaseUrl };\n")
            proc = subprocess.run(
                [node, "--input-type=module", "-e",
                 entry_script],
                input=json.dumps(urls), capture_output=True,
                text=True, timeout=60,
                env={**os.environ,
                     "ENTRY_WORKER_URL":
                     entry_worker.as_uri()})
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(
            json.loads(proc.stdout.strip()), expected_bad,
            urls)

    def test_machine_id_sentinel_entry_alignment(self):
        # Id口径 = sentinel table (1-128, no "..") intersect
        # entry layer (alphanumeric first, then
        # [A-Za-z0-9._-]): refused at load_config, so a
        # generated sentinel table can never carry an id the
        # sentinel/entry layer rejects.  allow_placeholders
        # waives only placeholder hosts, never the id format.
        for bad in ("..", "a..b", ".", "x" * 129,
                    "-machine", ".machine", "_machine",
                    "machine a", " machine", "machine ",
                    "machine/a", "machine\\a", "machiné",
                    "", 7, None):
            with self.subTest(machine_id=repr(bad)):
                self._rejects(
                    lambda d, bad=bad:
                    d["machines"][0].update(id=bad))
                self._rejects(
                    lambda d, bad=bad:
                    d["machines"][0].update(id=bad),
                    allow_placeholders=True)
        for good in ("a", "1", "machine-a", "machine_a.b-1",
                     "x" * 128):
            with self.subTest(machine_id=good):
                cfg = self._load(
                    lambda d, good=good:
                    d["machines"][0].update(id=good))
                self.assertEqual(
                    cfg["sentinel_machines"][0]["id"], good)


class BoundedStateReadTests(unittest.TestCase):
    """State files share one bounded regular-file read:
    O_NONBLOCK + fstat + cap; non-regular/oversize is corrupt
    (ValueError / queue isolate), never a hang or a reset.
    PendingQueue's cap is deliberately wide."""

    def test_epoch_and_fence_fifo_and_oversize_are_corrupt(self):
        import os
        import scheduler as _s
        with tempfile.TemporaryDirectory() as td:
            for name, make in (
                    ("epoch", lambda path: RefreshEpoch(
                        state_path=str(path))),
                    ("fence", lambda path: FencingArbiter(
                        state_path=path))):
                fifo = Path(td, f"{name}.fifo")
                os.mkfifo(fifo)
                with self.assertRaises(ValueError) as cm:
                    make(fifo)  # prompt, never hangs on open
                self.assertIn("not a regular file", str(cm.exception))
                big = Path(td, f"{name}-big.json")
                big.write_bytes(b" " * (_s.MAX_STATE_FILE_BYTES + 1))
                with self.assertRaises(ValueError) as cm:
                    make(big)
                self.assertIn("state cap", str(cm.exception))
                with self.assertRaises(ValueError):
                    make(Path(td))  # directory likewise
            # Missing still means new deployment, not corruption.
            RefreshEpoch(state_path=str(Path(td, "new-epoch.json")))
            FencingArbiter(state_path=Path(td, "new-fence.json"))

    def test_keeper_state_fifo_is_corrupt(self):
        import os
        with tempfile.TemporaryDirectory() as td:
            fifo = Path(td, "keeper.json")
            os.mkfifo(fifo)

            class _Client:
                def get_state(self, mid):
                    return "running"

            with self.assertRaises(ValueError) as cm:
                Keeper(_Client(), state_path=str(fifo))
            self.assertIn("not a regular file", str(cm.exception))

    def test_queue_fifo_and_oversize_isolated_wide_cap_loads(self):
        import os
        import scheduler as _s
        with tempfile.TemporaryDirectory() as td:
            path = Path(td, "pending.json")
            os.mkfifo(path)
            q = PendingQueue(path)  # corrupt -> isolate, no hang
            self.assertEqual(q.pending(), [])
            self.assertIsNotNone(q.isolated_corrupt_path)
            q.enqueue("machine-a", {"v": 1})  # usable after
            self.assertEqual(len(q.pending()), 1)
            # Oversize past the WIDE cap: isolated whole (sparse
            # file: fstat size alone refuses it, nothing read).
            with open(path, "wb") as fh:
                fh.truncate(_s.PENDING_QUEUE_MAX_FILE_BYTES + 1)
            q = PendingQueue(path)
            self.assertEqual(q.pending(), [])
            self.assertIsNotNone(q.isolated_corrupt_path)
            self.assertGreater(
                q.isolated_corrupt_path.stat().st_size,
                _s.PENDING_QUEUE_MAX_FILE_BYTES)
            # A healthy queue well past the ordinary 1 MiB state
            # cap loads: 20 near-max payloads, each under the
            # per-payload expanded cap.
            items = [{"id": f"item-{i}", "target": f"machine-{i}",
                      "payload": {"v": "x" * 90000},
                      "status": "pending"} for i in range(20)]
            path.write_text(json.dumps(items), encoding="utf-8")
            self.assertGreater(path.stat().st_size,
                               _s.MAX_STATE_FILE_BYTES)
            q = PendingQueue(path)
            self.assertIsNone(q.isolated_corrupt_path)
            self.assertEqual(len(q.pending()), 20)

    def test_queue_permission_error_propagates_not_isolated(self):
        # Genuine IO errors stay OSError: fail-closed, the file
        # is NOT quarantined as corrupt.
        from unittest import mock
        import scheduler as _s
        with tempfile.TemporaryDirectory() as td:
            path = Path(td, "pending.json")
            path.write_text("[]", encoding="utf-8")
            with mock.patch.object(
                    _s, "_read_state_text",
                    side_effect=PermissionError("denied")):
                with self.assertRaises(PermissionError):
                    PendingQueue(path)
            self.assertTrue(path.exists())
            self.assertEqual(
                [p.name for p in Path(td).iterdir()
                 if "corrupt" in p.name], [])



class FleetHandoverCapsAndReadyUrlTests(unittest.TestCase):
    """Fleet/handover numeric caps, feasibility overflow, and
    ready_url cross-machine rules (load_config layer)."""

    BASE = {"machines": [
        {"id": "a", "role": "service", "account": "A",
         "base_url": "https://a.provider.internal"},
        {"id": "b", "role": "service", "account": "B",
         "base_url": "https://b.provider.internal"}]}

    def _load(self, data):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "c.json"
            p.write_text(json.dumps(data), encoding="utf-8")
            return load_config(p)

    def test_fleet_and_handover_giants_refused(self):
        import copy
        cases = []
        for key in ("shift_minutes", "run_cap_minutes",
                    "idle_pause_minutes", "cooldown_minutes",
                    "prewarm_minutes"):
            d = copy.deepcopy(self.BASE); d[key] = 1e308
            cases.append((d, key))
        d = copy.deepcopy(self.BASE)
        d["run_cap_tiers"] = [120, 1e308]; cases.append((d, "run_cap_tiers"))
        d = copy.deepcopy(self.BASE)
        d["pad_skip"] = {"pad_minutes": 100001}
        cases.append((d, "pad_skip.pad_minutes"))
        d = copy.deepcopy(self.BASE)
        d["machines"][0]["provider"] = {"run_cap_minutes": 1e308}
        cases.append((d, "run_cap_minutes"))
        d = copy.deepcopy(self.BASE)
        d["keeper"] = {"tick_seconds": 3601}
        cases.append((d, "keeper.tick_seconds"))
        d = copy.deepcopy(self.BASE)
        d["keeper"] = {"api_timeout_seconds": 31}
        cases.append((d, "keeper.api_timeout_seconds"))
        d = copy.deepcopy(self.BASE)
        d["keeper"] = {"max_consecutive_failures": 100001}
        cases.append((d, "max_consecutive_failures"))
        for key, bad in (("drain_seconds", 86401),
                         ("entry_timeout_seconds", 3601),
                         ("entry_timeout_seconds", 0),
                         ("startup_margin_seconds", 1e308),
                         ("fault_exclude_minutes", 100001)):
            d = copy.deepcopy(self.BASE)
            d["handover"] = {"enabled": True, key: bad}
            cases.append((d, f"handover.{key}"))
        d = copy.deepcopy(self.BASE)
        d["handover"] = {"enabled": "yes"}
        cases.append((d, "handover.enabled"))
        for data, marker in cases:
            with self.subTest(marker=marker):
                with self.assertRaises(ValueError) as cm:
                    self._load(data)
                self.assertIn(marker, str(cm.exception))
        # Boundary values still load.
        d = copy.deepcopy(self.BASE)
        d.update({"shift_minutes": 100000, "cooldown_minutes": 100000})
        d["handover"] = {"enabled": True, "drain_seconds": 86400,
                         "entry_timeout_seconds": 3600,
                         "fault_exclude_minutes": 100000,
                         "startup_margin_seconds": 3600}
        self._load(d)

    def test_feasibility_giants_clean_value_error_not_inf(self):
        # 1e308 shift/cap used to give rest_window=inf and
        # feasible=True; huge N OverflowError'd.
        for args in ((3, 1e308, 1e308), (10 ** 400, 180, 120),
                     (100001, 180, 120)):
            with self.subTest(args=args):
                with self.assertRaises(ValueError):
                    rotation_feasibility(*args, pad_minutes=0)
        with self.assertRaises(ValueError):
            rotation_feasibility(3, 180, 120, cooldown_minutes=1e308)
        with self.assertRaises(ValueError):
            eff_duty_minutes(1e308, 120)
        r = rotation_feasibility(3, 180, 120)
        self.assertTrue(r["feasible"])

    def test_platform_ready_url_refused(self):
        import copy
        d = copy.deepcopy(self.BASE)
        d["platform"] = {"type": "instabox",
                         "ready_url": "https://a.provider.internal/readyz"}
        with self.assertRaises(ValueError) as cm:
            self._load(d)
        self.assertIn("platform.ready_url", str(cm.exception))
        # Even when every machine overrides it (dead config).
        for m in d["machines"]:
            m["provider"] = {
                "ready_url": f"https://{m['id']}.provider.internal/readyz"}
        with self.assertRaises(ValueError):
            self._load(d)
        d["platform"]["ready_url"] = ""
        self._load(d)  # unset spelling fine

    def test_ready_url_shared_and_pointing_at_other_machine(self):
        import copy
        # Same endpoint, canonical spellings (case/:443/slash).
        d = copy.deepcopy(self.BASE)
        d["machines"][0]["provider"] = {
            "ready_url": "https://READY.provider.internal/readyz"}
        d["machines"][1]["provider"] = {
            "ready_url": "https://ready.provider.internal:443/readyz/"}
        with self.assertRaises(ValueError) as cm:
            self._load(d)
        self.assertIn("share provider.ready_url", str(cm.exception))
        # a's probe under b's base_url: wakes b, reports b.
        d = copy.deepcopy(self.BASE)
        d["machines"][0]["provider"] = {
            "ready_url": "https://b.provider.internal/readyz"}
        with self.assertRaises(ValueError) as cm:
            self._load(d)
        self.assertIn("points at machine 'b'", str(cm.exception))
        # Own base and a neutral host are fine; path-routed
        # fleet on one host judges by longest prefix.
        d = copy.deepcopy(self.BASE)
        d["machines"][0]["base_url"] = "https://host.provider.internal/a"
        d["machines"][1]["base_url"] = "https://host.provider.internal/b"
        d["machines"][0]["provider"] = {
            "ready_url": "https://host.provider.internal/a/readyz"}
        d["machines"][1]["provider"] = {
            "ready_url": "https://host.provider.internal/b/readyz"}
        self._load(d)
        d["machines"][0]["provider"] = {
            "ready_url": "https://host.provider.internal/b/readyz"}
        with self.assertRaises(ValueError):
            self._load(d)

if __name__ == "__main__":
    unittest.main()
