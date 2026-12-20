"""Gemini-audit round regressions: entry floor-reset protocol,
handover hard deadline / flap anchoring / rollback anchor,
IP-literal metadata refusal, destination canonicalisation,
p95 interpolation, shadow zero-write, TargetFile stamp,
_http_post_json watchdog bounds, monotonic/heartbeat clamps.

Self-contained fixtures (no import of the other test modules).
Accepted fake hosts use *.provider.internal; IP literals are
documentation/private/metadata addresses used only as strings
-- nothing here opens a network connection.
"""
import gzip
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

import runtime as rt  # noqa: E402
import entry_proxy as ep  # noqa: E402
from runtime import KeeperRunner, rotation_slot  # noqa: E402

NOW = 1_800_000_000.0
UPSTREAMS = {"machine-a": "https://a.provider.internal",
             "machine-b": "https://b.provider.internal",
             "machine-c": "https://c.provider.internal"}


def cfg():
    return {
        "platform": {"type": "instabox"},
        "machines": [
            {"id": "machine-a", "role": "service", "account": "A",
             "base_url": "https://machine-a.provider.internal"},
            {"id": "machine-b", "role": "service", "account": "B",
             "base_url": "https://machine-b.provider.internal"},
            {"id": "machine-c", "role": "service", "account": "C",
             "base_url": "https://machine-c.provider.internal"},
        ],
        "shift_minutes": 180, "run_cap_minutes": 120,
        "idle_pause_minutes": 30, "cooldown_minutes": 60,
        "prewarm_minutes": 5,
        "pad_skip": {"pad_minutes": 15, "guard_minutes": 45},
        "rotation": {"anchor_epoch": 0},
        "keeper": {"fail_closed": True, "tick_seconds": 60,
                   "suspend_after_minutes": 5,
                   "holder_id": "keeper-test"},
        "sentinel": {"enabled": False},
        "entry": {},
    }


def handover_cfg(**over):
    c = cfg()
    c["handover"] = {"enabled": True, "drain_seconds": 0,
                     "entry_timeout_seconds": 60,
                     "fault_exclude_minutes": 60,
                     "startup_margin_seconds": 60}
    c["handover"].update(over)
    for m in c["machines"]:
        m["provider"] = {
            "type": "instabox",
            "api_base_env": f"ACCOUNT_{m['account']}_API_BASE",
            "api_key_env": f"ACCOUNT_{m['account']}_API_KEY",
            "ready_timeout_seconds": 120,
            "app_ready_timeout_seconds": 120,
            "poll_interval_seconds": 5, "ready_path": "/readyz",
            "run_cap_minutes": 120, "cooldown_minutes": 60}
    return c


class FakePlatform:
    def __init__(self, states):
        self.states = dict(states)
        self.calls = []

    def get_state(self, mid):
        return self.states[mid]

    def get_all_states(self):
        return dict(self.states)

    def resume(self, mid):
        self.calls.append(("resume", mid))
        self.states[mid] = "running"

    def suspend(self, mid):
        self.calls.append(("suspend", mid))
        self.states[mid] = "suspended"

    def start(self, mid):
        self.calls.append(("start", mid))
        self.states[mid] = "running"


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.entries = []
        self.ready = {"machine-a": True, "machine-b": True,
                      "machine-c": True}

    def runner(self, fake, c=None, state_dir=None, execute=True,
               **kw):
        kw.setdefault("entry_push", self.entries.append)
        kw.setdefault("ready_probe",
                      lambda mid: self.ready.get(mid, False))
        return KeeperRunner(c or handover_cfg(), fake,
                            state_dir=state_dir or self.tmp.name,
                            execute=execute, clock=lambda: 0.0, **kw)

    def write_state(self, name, data, state_dir=None):
        Path(state_dir or self.tmp.name, name).write_text(
            json.dumps(data))


class TestIpLiteralMetadata(Base):
    METADATA = [
        "https://169.254.169.254/hook",
        "https://169.254.170.2/hook",
        "https://100.100.100.200/hook",
        "https://[fd00:ec2::254]/hook",
        "https://[fe80::a9fe:a9fe]/hook",
        "https://[::ffff:169.254.169.254]/hook",
        "https://169.254.1.1/hook",          # link-local
        "https://224.0.0.1/hook",            # multicast
        "https://0.0.0.0/hook",              # unspecified
    ]
    LEGAL_PRIVATE = [
        "https://10.0.0.5/hook",             # RFC1918
        "https://172.16.0.5/hook",
        "https://192.168.1.5/hook",
        "https://100.64.0.5/hook",           # CGNAT / Tailscale
        "https://127.0.0.1/hook",            # loopback
        "https://[::1]/hook",
        "https://[fd00::5]/hook",            # ULA (not metadata)
        "https://224.provider.internal/hook",      # numeric-label DNS
        "https://fe80.provider.internal/hook",
    ]

    def test_runtime_and_entry_refuse_metadata_keep_private(self):
        for url in self.METADATA:
            self.assertFalse(rt._valid_https_url(url), url)
            self.assertIsNone(ep._valid_base_url(url), url)
        for url in self.LEGAL_PRIVATE:
            self.assertTrue(rt._valid_https_url(url), url)
            self.assertIsNotNone(ep._valid_base_url(url), url)

    def test_worker_template_carries_metadata_refusal(self):
        js = ep.render_worker(UPSTREAMS, "entry.provider.internal")
        self.assertIn("169.254.169.254", js)
        self.assertIn("100.100.100.200", js)


class TestDuplicateCanonicalUpstream(Base):
    def test_render_inputs_refuse_duplicate(self):
        with self.assertRaises(ValueError):
            ep._validated_render_inputs(
                {"machine-a": "https://a.provider.internal",
                 "machine-b": "https://A.provider.internal.:443/"},
                "entry.provider.internal")

    def test_load_upstreams_refuse_duplicate(self):
        with self.assertRaises(SystemExit):
            ep.load_upstreams(None, [
                "machine-a=https://a.provider.internal",
                "machine-b=https://a.provider.internal/"])


class TestDestinationCanonicalisation(Base):
    def test_webhook_spellings_one_identity(self):
        key = KeeperRunner._entry_dest_key
        a = key("https://Hook.Provider.Internal.:443/%7eentry",
                "webhook")
        b = key("https://hook.provider.internal/~entry", "webhook")
        self.assertEqual(a, b)
        # Trailing slash is a different route; double-encoding
        # stays double-encoded (one decode layer contract).
        self.assertNotEqual(
            key("https://h.provider.internal/hook", "webhook"),
            key("https://h.provider.internal/hook/", "webhook"))
        self.assertNotEqual(
            key("https://h.provider.internal/%252e", "webhook"),
            key("https://h.provider.internal/%2e", "webhook"))

    def test_file_symlink_retarget_changes_identity(self):
        td = Path(self.tmp.name)
        one, two = td / "one.json", td / "two.json"
        one.write_text("{}")
        two.write_text("{}")
        link = td / "entry.json"
        link.symlink_to(one)
        key = KeeperRunner._entry_dest_key
        before = key(str(link), "file")
        self.assertEqual(before, key(str(one), "file"))
        link.unlink()
        link.symlink_to(two)
        self.assertNotEqual(before, key(str(link), "file"))


class TestFloorResetProtocol(Base):
    def test_higher_fence_lower_at_accepted_old_fence_refused(self):
        # Floor persisted from before a clock correction: fence 7
        # with a far-future at.  The keeper's recovery push is a
        # NEW fence with at=now; (fence, at) lexicographic
        # ordering must accept it, or traffic sticks on the old
        # duty forever.  The old fence stays refused.
        floor = Path(self.tmp.name, "floor.json")
        floor.write_text(json.dumps(
            {"fence": 7, "at": NOW + 100000, "duty": "machine-a"}))
        store = ep.TargetStore(UPSTREAMS, max_age=3600,
                               state_path=floor, clock=lambda: NOW)
        store.offer({"duty": "machine-b", "next": "machine-c",
                     "fence": 8, "at": int(NOW), "ready": True},
                    now=NOW)
        self.assertEqual(store.current(now=NOW).duty, "machine-b")
        with self.assertRaises(ep.TargetRejected):
            store.offer({"duty": "machine-a", "next": "machine-b",
                         "fence": 7, "at": int(NOW + 200000),
                         "ready": True}, now=NOW)


class TestNotReadyFlapping(Base):
    def observe(self, run, at, ready):
        self.ready["machine-a"] = ready
        run._probe_cache = {}   # new tick: fresh probe results
        run._probe_serving = "machine-a"
        run._observe_readiness(
            {"machine-a": "running", "machine-b": "suspended",
             "machine-c": "suspended"}, at, ["machine-a"])

    def test_single_jitter_clears_repeated_flap_anchors(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        self.observe(run, 0, False)
        self.observe(run, 10, True)      # single jitter recovery
        self.assertNotIn("machine-a", run._not_ready_since)
        self.observe(run, 20, False)
        self.observe(run, 30, True)      # flap 2
        self.assertNotIn("machine-a", run._not_ready_since)
        self.observe(run, 40, False)
        self.observe(run, 50, True)      # flap 3: anchor at 0
        self.assertEqual(run._not_ready_since["machine-a"], 0)
        # One ready probe does not confirm a flapping serving.
        states = {"machine-a": "running"}
        self.assertFalse(run._serving_confirmed(
            "machine-a", states, 50))
        self.observe(run, 60, False)     # episode survives
        self.assertEqual(run._not_ready_since["machine-a"], 0)
        self.observe(run, 70, True)      # recovery attempt stamps
        self.assertIn("machine-a", run._not_ready_since)
        self.observe(run, 105, True)     # sustained >= 30s: clear
        self.assertNotIn("machine-a", run._not_ready_since)
        self.assertTrue(run._serving_confirmed(
            "machine-a", states, 105))


class TestHandoverHardDeadline(Base):
    def record(self, **extra):
        base = {"id": "h-hard", "from_id": "machine-a",
                "to_id": "machine-b", "phase": "DRAIN_OLD",
                "shift_index": 0, "created_at": 0, "updated_at": 0,
                "phase_entered_at": 0, "switch_started_at": 0,
                "verified_at": 0, "entry_switched": True,
                "entry_channels": {"callback": True},
                "history": []}
        base.update(extra)
        return base

    def test_flapping_candidate_past_hard_deadline_rolls_back(self):
        # Anchored flapping episode, candidate ready this tick
        # but not sustained, handover far past overall+entry+
        # drain: must terminate FAILED (node fault), old kept.
        self.write_state("handover-state.json", {
            "active": self.record(
                candidate_not_ready_since=0,
                candidate_flap_since=0,
                candidate_not_ready_flaps=3),
            "last": None})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=700)   # overall 600, hard 660
        self.assertEqual(r["handover"]["phase"], "FAILED")
        self.assertIn("machine-b", r["excluded_nodes"])
        self.assertNotIn(("suspend", "machine-a"), fake.calls)

    def test_drain_gate_push_failure_past_hard_deadline_fails(self):
        # Current destinations never switched (no entry-state)
        # and the re-push keeps failing past the hard clock:
        # terminal FAILED, not a node fault, old unsuspended.
        self.write_state("handover-state.json", {
            "active": self.record(entry_destinations={
                "callback": KeeperRunner._entry_dest_key(
                    "callback", "callback")}),
            "last": None})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})

        def boom(payload):
            raise RuntimeError("entry down")

        run = self.runner(fake, entry_push=boom)
        r = run.tick(now=700)
        self.assertEqual(r["handover"]["phase"], "FAILED")
        self.assertNotIn("machine-b", r["excluded_nodes"])
        self.assertNotIn(("suspend", "machine-a"), fake.calls)


class TestRollbackAnchor(Base):
    def test_anchor_is_a_rollback_party(self):
        parties = KeeperRunner._rollback_parties({
            "from_id": "machine-a", "to_id": "machine-b",
            "last_confirmed_healthy_id": "machine-c"})
        self.assertEqual(parties,
                         {"machine-a", "machine-b", "machine-c"})

    def test_anchor_recorded_at_creation(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        run.tick(now=100 * 60)   # prewarm window: handover starts
        active = run._handover_active or run._handover_last
        self.assertIsNotNone(active)
        self.assertEqual(active.get("last_confirmed_healthy_id"),
                         "machine-a")


class TestP95(Base):
    def test_outlier_interpolated_not_max(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        run._startup_samples = {"machine-a": [60.0] * 19 + [7200.0]}
        # Interpolated p95 = 417s -> (417+60)/60 = 7.95m, not the
        # eff/2 cap one outlier used to pin for 20 handovers.
        self.assertAlmostEqual(
            run.dynamic_prewarm_minutes("machine-a"), 7.95, places=2)
        run._startup_samples = {"machine-a": [600.0]}
        self.assertAlmostEqual(
            run.dynamic_prewarm_minutes("machine-a"), 11.0)

    def test_load_discards_samples_above_record_cap(self):
        self.write_state("startup-stats.json", {"samples": {
            "machine-a": [60.0, 7201.0, 1e308]}})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        self.assertEqual(run._startup_samples.get("machine-a"),
                         [60.0])


class TestShadowZeroWrite(Base):
    def snapshot(self, root):
        out = {}
        for p in sorted(Path(root).rglob("*")):
            if p.is_file():
                st = p.stat()
                out[str(p.relative_to(root))] = (
                    p.read_bytes(), st.st_mtime_ns, st.st_ino)
        return out

    def test_shadow_creates_nothing(self):
        state_dir = Path(self.tmp.name, "nope", "state")
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        beats = []
        run = self.runner(fake, state_dir=str(state_dir),
                          execute=False,
                          heartbeat_post=lambda *a: beats.append(a))
        run.tick(now=0)
        self.assertFalse(state_dir.exists())
        self.assertEqual(fake.calls, [])
        self.assertEqual(self.entries, [])
        self.assertEqual(beats, [])

    def test_shadow_leaves_existing_state_untouched(self):
        self.write_state("duty-state.json",
                         {"running_since": {"machine-a": 99999},
                          "not_ready_since": {"machine-a": 99999}})
        self.write_state("entry-target.json",
                         {"duty": "machine-a", "fence": 3, "at": 10})
        before = self.snapshot(self.tmp.name)
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake, execute=False)
        run.tick(now=0)
        self.assertEqual(before, self.snapshot(self.tmp.name))
        self.assertEqual(fake.calls, [])
        self.assertEqual(self.entries, [])


class TestTargetFileStamp(Base):
    def test_stamp_sees_retarget_and_metadata_change(self):
        td = Path(self.tmp.name)
        one, two = td / "one.json", td / "two.json"
        one.write_text("{}")
        two.write_text("{}")
        stamp_time = 1_700_000_000
        os.utime(one, (stamp_time, stamp_time))
        os.utime(two, (stamp_time, stamp_time))
        link = td / "entry.json"
        link.symlink_to(one)
        store = ep.TargetStore(UPSTREAMS, clock=lambda: NOW)
        tf = ep.TargetFile(link, store)
        first = tf._stat_stamp()
        self.assertEqual(len(first), 5)   # dev, ino, mtime, ctime, size
        link.unlink()
        link.symlink_to(two)              # same size + mtime
        self.assertNotEqual(first, tf._stat_stamp())
        before = tf._stat_stamp()
        os.chmod(two, 0o600)              # metadata-only change
        self.assertNotEqual(before, tf._stat_stamp())


class TestHttpPostJson(Base):
    def opener(self, open_fn, captured):
        class Opener:
            def open(self, req, timeout=None):
                captured["headers"] = dict(req.header_items())
                return open_fn(req)
        return Opener()

    def test_gzip_body_drained_not_decompressed_identity_asked(self):
        captured = {}

        class Resp:
            status = 200

            def read(self, n):
                return gzip.compress(b"x" * 100000)[:n]

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        with mock.patch.object(
                rt.urllib.request, "build_opener",
                return_value=self.opener(lambda req: Resp(),
                                         captured)):
            status = rt._http_post_json(
                "https://entry.provider.internal/hook", {}, "tok")
        self.assertEqual(status, 200)
        self.assertEqual(captured["headers"].get("Accept-encoding"),
                         "identity")

    def test_https_handler_registers_sockets(self):
        captured = {}

        class Resp:
            status = 200

            def read(self, n):
                return b""

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def fake_build(*handlers):
            captured["handlers"] = handlers
            return self.opener(lambda req: Resp(), captured)

        with mock.patch.object(rt.urllib.request, "build_opener",
                               fake_build):
            rt._http_post_json(
                "https://entry.provider.internal/hook", {}, "tok")
        https = [h for h in captured["handlers"]
                 if isinstance(h, rt.urllib.request.HTTPSHandler)]
        self.assertEqual(len(https), 1)
        # Subclass (socket-registering), not the stock handler.
        self.assertIsNot(type(https[0]),
                         rt.urllib.request.HTTPSHandler)

    def test_worker_cap_refuses_instead_of_piling_threads(self):
        # Drain every free slot (a prior slow-drip worker may
        # still hold one); then the next POST must refuse.
        acquired = []
        while rt._HTTP_POST_WORKERS.acquire(blocking=False):
            acquired.append(True)
        self.assertTrue(acquired)
        try:
            started = time.monotonic()
            with self.assertRaises(TimeoutError):
                rt._http_post_json(
                    "https://entry.provider.internal/hook", {},
                    "tok", timeout_seconds=5)
            self.assertLess(time.monotonic() - started, 1.0)
        finally:
            for _ in acquired:
                rt._HTTP_POST_WORKERS.release()

    def test_status_past_deadline_is_not_success(self):
        captured = {}

        class Resp:
            status = 200

            def read(self, n):
                return b""

            def close(self):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def slow_open(req):
            time.sleep(0.4)
            return Resp()

        with mock.patch.object(
                rt.urllib.request, "build_opener",
                return_value=self.opener(slow_open, captured)):
            with self.assertRaises(TimeoutError):
                rt._http_post_json(
                    "https://entry.provider.internal/hook", {},
                    "tok", timeout_seconds=0.1)


class TestClocks(Base):
    def test_run_sleep_clamped_when_monotonic_steps_back(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        ticks = iter([1000.0, 0.0, 0.0, 30.0])
        run = self.runner(fake, execute=False,
                          monotonic=lambda: next(ticks))
        run.tick = lambda now=None: {}
        sleeps = []
        run.run(interval_seconds=60, max_ticks=2,
                sleep=sleeps.append)
        self.assertEqual(len(sleeps), 1)
        self.assertLessEqual(sleeps[0], 60)
        self.assertGreaterEqual(sleeps[0], 0)

    def test_heartbeat_resumed_at_never_future(self):
        c = handover_cfg()
        c["sentinel"] = {"enabled": True,
                         "base_url":
                             "https://sentinel.provider.internal",
                         "token_env": "SENTINEL_TOKEN_TEST"}
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        bodies = []
        run = self.runner(
            fake, c,
            heartbeat_post=lambda url, body, tok:
                bodies.append(body) or 200)
        run._running_since = {"machine-a": 99999.0}
        slot = rotation_slot(run.service_ids, eff_duty=run.eff,
                             anchor_epoch=0, now=500)
        with mock.patch.dict(os.environ,
                             {"SENTINEL_TOKEN_TEST":
                              "tok-0123456789abcdef"}):
            run._send_heartbeat(slot, 1,
                                {"machine-a": "running"},
                                "machine-a", 500)
        self.assertEqual(bodies[0]["dutyResumedAt"], 500)


if __name__ == "__main__":
    unittest.main()
