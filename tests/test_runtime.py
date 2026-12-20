"""Turnkey runtime integration tests: fake platform, end-to-end ticks.

Fake hosts that must be ACCEPTED use *.provider.internal (.internal
is ICANN-reserved for private use, never delegated): RFC 2606
example.*/.test hosts are rejected by the placeholder guards by
design, so accepted-host fixtures cannot use them.
"""
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

from runtime import KeeperRunner, check_adapter, rotation_slot  # noqa: E402


def cfg(anchor=0):
    return {
        "platform": {"type": "instabox"},
        "machines": [
            {"id": "machine-a", "role": "service", "account": "A",
             "base_url": "https://a.example.org"},
            {"id": "machine-b", "role": "service", "account": "B",
             "base_url": "https://b.example.org"},
            {"id": "machine-c", "role": "service", "account": "C",
             "base_url": "https://c.example.org"},
        ],
        "shift_minutes": 180, "run_cap_minutes": 120,
        "idle_pause_minutes": 30, "cooldown_minutes": 60,
        "prewarm_minutes": 5,
        "pad_skip": {"pad_minutes": 15, "guard_minutes": 45},
        "rotation": {"anchor_epoch": anchor},
        "keeper": {"fail_closed": True, "tick_seconds": 60,
                   "suspend_after_minutes": 5,
                   "holder_id": "keeper-test"},
        "sentinel": {"enabled": False},
        "entry": {},
    }


class FakePlatform:
    def __init__(self, states):
        self.states = dict(states)
        self.calls = []
        self.fail = False

    def get_state(self, mid):
        if self.fail:
            raise RuntimeError("api down")
        return self.states[mid]

    def get_all_states(self):
        if self.fail:
            return {m: "unknown" for m in self.states}
        return dict(self.states)

    def resume(self, mid):
        self.calls.append(("resume", mid)); self.states[mid] = "running"

    def suspend(self, mid):
        self.calls.append(("suspend", mid)); self.states[mid] = "suspended"

    def start(self, mid):
        self.calls.append(("start", mid)); self.states[mid] = "running"


class TestRotationSlot(unittest.TestCase):
    def test_duty_rotates_and_timings(self):
        ids = ["a", "b", "c"]
        s0 = rotation_slot(ids, eff_duty=105, anchor_epoch=0, now=0)
        self.assertEqual((s0.duty_id, s0.next_duty_id, s0.prev_duty_id),
                         ("a", "b", "c"))
        s1 = rotation_slot(ids, eff_duty=105, anchor_epoch=0, now=105 * 60)
        self.assertEqual(s1.duty_id, "b")
        self.assertAlmostEqual(s1.minutes_into_shift, 0)
        s2 = rotation_slot(ids, eff_duty=105, anchor_epoch=0, now=100 * 60)
        self.assertAlmostEqual(s2.minutes_until_handover, 5)

    def test_negative_time_before_anchor(self):
        s = rotation_slot(["a", "b"], eff_duty=60, anchor_epoch=3600, now=0)
        self.assertEqual(s.duty_id, "b")  # floor division, no crash


class TestRunner(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def runner(self, fake, execute=False, **kw):
        return KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                            execute=execute, clock=lambda: 0.0, **kw)

    def test_shadow_never_executes(self):
        fake = FakePlatform({"machine-a": "suspended",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        r = self.runner(fake).tick(now=0)
        self.assertTrue(r["shadow"])
        self.assertEqual(fake.calls, [])
        self.assertTrue(any("cold_start" in p for p in r["plan"]))

    def test_execute_cold_start_then_handover_prewarm_suspend(self):
        fake = FakePlatform({"machine-a": "suspended",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake, execute=True)
        run.tick(now=0)
        self.assertEqual(fake.calls, [("resume", "machine-a")])
        # 100 min in: prewarm window (5 left) resumes b only
        run.tick(now=100 * 60)
        self.assertIn(("resume", "machine-b"), fake.calls)
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        # 110 min: b duty running, a prev running -> suspend a
        run.tick(now=110 * 60)
        self.assertIn(("suspend", "machine-a"), fake.calls)
        # resting c never touched
        self.assertFalse(any(m == "machine-c" for _, m in fake.calls))

    def test_api_failure_fail_closed(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        fake.fail = True
        r = self.runner(fake, execute=True).tick(now=0)
        self.assertFalse(r["api_ok"])
        self.assertEqual(fake.calls, [])

    def test_heartbeat_and_entry_push(self):
        # Execute mode: heartbeat + entry are side effects, shadow
        # must not send either (see test_shadow_is_read_only).
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        c = cfg()
        c["sentinel"] = {"enabled": True,
                         "base_url": "https://sentinel.provider.internal",
                         "token_env": "SENTINEL_TOKEN"}
        import os
        from unittest import mock
        posts, entries = [], []
        with mock.patch.dict(os.environ,
                             {"SENTINEL_TOKEN": "test-token-0123456789"}):
            run = KeeperRunner(
                c, fake, state_dir=self.tmp.name, execute=True,
                clock=lambda: 0.0,
                heartbeat_post=lambda u, b, s: posts.append((u, b, s)) or 200,
                entry_push=entries.append)
            run.tick(now=1000)
            run.tick(now=1060)
        self.assertEqual(len(posts), 2)
        self.assertLess(posts[0][1]["seq"], posts[1][1]["seq"])
        self.assertEqual(posts[0][1]["dutyId"], "machine-a")
        # Sentinel contract: duty status STRING, token via header
        # callable, dutyResumedAt = first-running time, not refreshed.
        self.assertEqual(posts[0][1]["platformStatus"], "running")
        self.assertEqual(posts[0][2], "test-token-0123456789")
        self.assertEqual(posts[0][1]["dutyResumedAt"], 1000)
        self.assertEqual(posts[1][1]["dutyResumedAt"], 1000)
        self.assertEqual(len(entries), 1)  # deduped until duty/fence change

    def test_check_read_only(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "cooldown"})
        result = check_adapter(cfg(), fake)
        self.assertTrue(result["ok"])
        self.assertEqual(fake.calls, [])

    def test_seq_survives_restart(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        r1 = self.runner(fake)
        self.assertEqual(r1._next_seq(), 1)
        r2 = self.runner(fake)
        self.assertEqual(r2._next_seq(), 2)

    def test_corrupt_duty_state_execute_fails_closed_untouched(self):
        # Corrupt duty-state must never reset running_since to
        # empty (run clock restarts, PAD lost) nor be overwritten
        # by the next commit: execute refuses to start and the
        # file stays byte-identical for inspection/repair.
        variants = [
            "{not json",
            # Duplicate key: last-wins would erase running_since.
            '{"running_since": {"machine-a": 0},'
            ' "running_since": {}}',
            '{"running_since": []}',
            '{"running_since": {"machine-a": "soon"}}',
            '{"running_since": {"machine-a": -5}}',
            '{"not_ready_since": {"machine-a": null}}',
            '["running_since"]',
        ]
        for text in variants:
            with self.subTest(text=text), \
                    tempfile.TemporaryDirectory() as td:
                path = Path(td, "duty-state.json")
                path.write_text(text, encoding="utf-8")
                fake = FakePlatform({"machine-a": "running",
                                     "machine-b": "suspended",
                                     "machine-c": "suspended"})
                with self.assertRaises(ValueError) as cm:
                    KeeperRunner(cfg(), fake, state_dir=td,
                                 execute=True, clock=lambda: 0.0)
                self.assertIn("corrupt duty-state",
                              str(cm.exception))
                self.assertEqual(path.read_text(encoding="utf-8"),
                                 text)
                self.assertEqual(fake.calls, [])

    def test_corrupt_duty_state_shadow_warns_and_never_writes(self):
        path = Path(self.tmp.name, "duty-state.json")
        text = '{"running_since": {"machine-a": 0},' \
               ' "running_since": {}}'
        path.write_text(text, encoding="utf-8")
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        with self.assertLogs("tribox.keeper",
                             level="WARNING") as logs:
            run = self.runner(fake)  # shadow
            r = run.tick(now=0)
        self.assertTrue(any("corrupt duty-state" in line
                            for line in logs.output))
        self.assertTrue(r["shadow"])
        self.assertEqual(fake.calls, [])
        self.assertEqual(path.read_text(encoding="utf-8"), text)

    def test_duty_state_corrupted_mid_run_execute_fails_closed(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake, execute=True)
        run.tick(now=0)
        self.assertEqual(run._running_since.get("machine-a"), 0)
        path = Path(self.tmp.name, "duty-state.json")
        path.write_text("{corrupt", encoding="utf-8")
        calls_before = list(fake.calls)
        with self.assertRaises(ValueError) as cm:
            run.tick(now=60)
        self.assertIn("corrupt duty-state", str(cm.exception))
        # Not overwritten with a fresh running_since, no writes.
        self.assertEqual(path.read_text(encoding="utf-8"),
                         "{corrupt")
        self.assertEqual(fake.calls, calls_before)

    def test_legacy_partial_duty_state_still_loads(self):
        # Missing sections are legacy, not corruption; a missing
        # file is a new deployment.
        Path(self.tmp.name, "duty-state.json").write_text(
            json.dumps({"running_since": {"machine-a": 0}}),
            encoding="utf-8")
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake, execute=True)
        self.assertIsNone(run._duty_state_error)
        self.assertEqual(run._running_since, {"machine-a": 0.0})
        self.assertEqual(run._not_ready_since, {})
        self.assertEqual(run._last_suspend_at, {})


class TestInitWizard(unittest.TestCase):
    def test_init_generates_loadable_config(self):
        import keeper_main
        with tempfile.TemporaryDirectory() as td:
            rc = keeper_main.main([
                "--init", "--config", f"{td}/config.json",
                "--env-file", f"{td}/.env", "--machines", "3"])
            self.assertEqual(rc, 0)
            data = json.loads(Path(f"{td}/config.json").read_text())
            self.assertEqual(len(data["machines"]), 3)
            self.assertIn("ACCOUNT_A_API_KEY",
                          Path(f"{td}/.env").read_text())
            # second init refuses overwrite
            self.assertEqual(keeper_main.main([
                "--init", "--config", f"{td}/config.json",
                "--env-file", f"{td}/.env"]), 1)

    def test_generate_sentinel(self):
        import keeper_main
        with tempfile.TemporaryDirectory() as td:
            keeper_main.main(["--init", "--config", f"{td}/config.json",
                              "--env-file", f"{td}/.env"])
            # Placeholder machines are refused.
            rc = keeper_main.main([
                "--config", f"{td}/config.json",
                "--generate-sentinel", f"{td}/wrangler.toml"])
            self.assertEqual(rc, 2)
            self.assertFalse(Path(f"{td}/wrangler.toml").exists())
            # Fill real base_urls -> generation works, parent dirs made.
            data = json.loads(Path(f"{td}/config.json").read_text())
            for m in data["machines"]:
                m["base_url"] = f"https://{m['id']}.provider.internal"
            Path(f"{td}/config.json").write_text(json.dumps(data))
            rc = keeper_main.main([
                "--config", f"{td}/config.json",
                "--generate-sentinel", f"{td}/sub/wrangler.toml"])
            self.assertEqual(rc, 0)
            self.assertIn("SENTINEL_MACHINES_JSON",
                          Path(f"{td}/sub/wrangler.toml").read_text())
            # Existing file is not overwritten without --force.
            rc = keeper_main.main([
                "--config", f"{td}/config.json",
                "--generate-sentinel", f"{td}/sub/wrangler.toml"])
            self.assertEqual(rc, 1)

class TestGenerateSentinelLimits(unittest.TestCase):
    """Sentinel table generation: id口径 and the 64-machine
    cap are refused at generation time, not written into a
    wrangler.toml the sentinel would reject whole."""

    def _config(self, td, machines):
        cfg = {"machines": machines}
        Path(f"{td}/config.json").write_text(json.dumps(cfg))
        return f"{td}/config.json"

    @staticmethod
    def _machines(count):
        return [{"id": f"machine-{i}", "role": "service",
                 "account": f"A{i}" if i < 10 else f"B{i}",
                 "base_url": f"https://m{i}.provider.internal"}
                for i in range(count)]

    def test_over_64_machines_refused_at_generation(self):
        import keeper_main
        from scheduler import load_config
        with tempfile.TemporaryDirectory() as td:
            # 65 machines still LOAD (a fleet that never uses
            # the sentinel is legitimate)...
            config = self._config(td, self._machines(65))
            self.assertEqual(
                len(load_config(config)["machines"]), 65)
            # ...but generation refuses, writing nothing.
            rc = keeper_main.main([
                "--config", config,
                "--generate-sentinel", f"{td}/wrangler.toml"])
            self.assertEqual(rc, 2)
            self.assertFalse(Path(f"{td}/wrangler.toml").exists())
            # Exactly 64 generates.
            config = self._config(td, self._machines(64))
            rc = keeper_main.main([
                "--config", config,
                "--generate-sentinel", f"{td}/wrangler.toml"])
            self.assertEqual(rc, 0)
            self.assertIn(
                "SENTINEL_MACHINES_JSON",
                Path(f"{td}/wrangler.toml").read_text())

    def test_bad_machine_ids_refused_at_generation(self):
        import keeper_main
        for bad in ("..", "a..b", "x" * 129,
                    "-machine", ".machine", "_machine"):
            with self.subTest(machine_id=bad), \
                    tempfile.TemporaryDirectory() as td:
                machines = self._machines(2)
                machines[0]["id"] = bad
                config = self._config(td, machines)
                rc = keeper_main.main([
                    "--config", config,
                    "--generate-sentinel", f"{td}/wrangler.toml"])
                self.assertEqual(rc, 2)
                self.assertFalse(
                    Path(f"{td}/wrangler.toml").exists())


class TestShadowReadOnly(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def test_shadow_is_read_only(self):
        import os
        from unittest import mock
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        c = cfg()
        c["sentinel"] = {"enabled": True,
                         "base_url": "https://sentinel.provider.internal",
                         "token_env": "SENTINEL_TOKEN"}
        posts, entries = [], []
        with mock.patch.dict(os.environ,
                             {"SENTINEL_TOKEN": "test-token-0123456789"}):
            run = KeeperRunner(
                c, fake, state_dir=self.tmp.name, execute=False,
                clock=lambda: 0.0,
                heartbeat_post=lambda u, b, s: posts.append(b) or 200,
                entry_push=entries.append)
            r = run.tick(now=0)
        self.assertTrue(r["shadow"])
        self.assertIsNone(r["fence"])       # no token issued
        self.assertEqual(posts, [])         # no heartbeat
        self.assertEqual(entries, [])       # no entry push
        self.assertEqual(fake.calls, [])
        # No state files written by the shadow tick.
        self.assertEqual(list(Path(self.tmp.name).glob("*.json")), [])

    def test_shadow_reports_existing_own_fence_read_only(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                     execute=True, clock=lambda: 0.0).tick(now=0)
        r = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                         execute=False, clock=lambda: 0.0).tick(now=60)
        self.assertEqual(r["fence"], 1)  # read back, not re-issued

    def test_same_holder_restart_adopts_token(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        r1 = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                          execute=True, clock=lambda: 0.0).tick(now=0)
        r2 = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                          execute=True, clock=lambda: 0.0).tick(now=60)
        self.assertEqual(r1["fence"], r2["fence"])

    def test_fenced_out_keeper_stands_down(self):
        fake = FakePlatform({"machine-a": "suspended",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0,
                           holder_id="keeper-one")
        run.tick(now=0)
        # Another holder takes over; this process must not fight back.
        run.arbiter.issue("keeper-two")
        fake.calls.clear()
        fake.states["machine-a"] = "suspended"
        r = run.tick(now=60)
        self.assertIsNone(r["fence"])
        self.assertEqual(fake.calls, [])


class TestHeartbeatContract(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def _runner(self, token, posts):
        import os
        from unittest import mock
        fake = FakePlatform({"machine-a": "suspended",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        c = cfg()
        c["sentinel"] = {"enabled": True,
                         "base_url": "https://sentinel.provider.internal",
                         "token_env": "SENTINEL_TOKEN"}
        ctx = mock.patch.dict(os.environ, {"SENTINEL_TOKEN": token})
        ctx.start()
        self.addCleanup(ctx.stop)
        return KeeperRunner(
            c, fake, state_dir=self.tmp.name, execute=True,
            clock=lambda: 0.0,
            heartbeat_post=lambda u, b, s: posts.append((u, b, s)) or 200)

    def test_placeholder_and_short_token_rejected(self):
        for token in ("replace-me", "short", ""):
            posts = []
            self._runner(token, posts).tick(now=0)
            self.assertEqual(posts, [], token)

    def test_corrupt_seq_fail_closed_not_reset(self):
        posts = []
        run = self._runner("test-token-0123456789", posts)
        Path(self.tmp.name, "heartbeat-seq.json").write_text("{corrupt")
        with self.assertRaises(ValueError):
            run._next_seq()
        # And a fresh runner refuses to send rather than replay seq 1.
        posts2 = []
        run2 = self._runner("test-token-0123456789", posts2)
        with self.assertRaises(ValueError):
            run2._next_seq()

    def test_http_post_uses_sentinel_header(self):
        import runtime
        captured = {}

        class Resp:
            status = 200
            def read(self, n): return b"{}"
            def __enter__(self): return self
            def __exit__(self, *a): return False

        class Opener:
            def open(self, req, timeout=None):
                captured.update(dict(req.header_items()))
                return Resp()

        from unittest import mock
        with mock.patch.object(runtime.urllib.request, "build_opener",
                               return_value=Opener()):
            runtime._http_post_json(
                "https://sentinel.provider.internal/heartbeat", {},
                "tok-0123456789abcdef", header_name="X-Sentinel-Token",
                header_value="tok-0123456789abcdef")
        self.assertEqual(captured.get("X-sentinel-token"),
                         "tok-0123456789abcdef")
        self.assertNotIn("Authorization", captured)

    def test_http_post_https_scheme_case_insensitive(self):
        # Validators accept HTTPS:// (load_config preserves
        # the operator's webhook spelling); the sender must
        # not refuse it, and must send to the same URL with
        # only the scheme normalised to lowercase.
        import runtime
        captured = {}

        class Resp:
            status = 200
            def read(self, n): return b"{}"
            def __enter__(self): return self
            def __exit__(self, *a): return False

        class Opener:
            def open(self, req, timeout=None):
                captured["url"] = req.full_url
                return Resp()

        from unittest import mock
        with mock.patch.object(runtime.urllib.request,
                               "build_opener",
                               return_value=Opener()):
            for url in ("HTTPS://entry.provider.internal/hook",
                        "Https://entry.provider.internal/hook"):
                self.assertEqual(
                    runtime._http_post_json(url, {}, "tok"), 200)
                self.assertEqual(
                    captured["url"],
                    "https://entry.provider.internal/hook")
            for url in ("http://entry.provider.internal/hook",
                        "https:/entry.provider.internal/hook",
                        None, 123):
                with self.assertRaises(ValueError, msg=repr(url)):
                    runtime._http_post_json(url, {}, "tok")


class TestPendingRecovery(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def test_pending_replayed_with_original_tick_id(self):
        fake = FakePlatform({"machine-a": "suspended",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        # Simulate a crash after intent persisted, before resume ran.
        Path(self.tmp.name, "keeper.json").write_text(json.dumps({
            "heartbeats": {}, "executed_ticks": {}, "tick_seq": 1,
            "pending_intent": {
                "tick_id": "tick-crashed-1", "seq": 1,
                "actions": [["resume", "machine-a",
                             "duty_suspended_cold_start"]],
                "at": 0},
            "retired_boots": {}}))
        run = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0)
        r = run.tick(now=0)
        self.assertEqual(fake.calls, [("resume", "machine-a")])
        self.assertTrue(any("resume:machine-a" in x
                            for x in r["recovered"]))
        self.assertIsNone(r["pending_blocked"])

    def test_same_minute_new_decision_not_swallowed(self):
        fake = FakePlatform({"machine-a": "suspended",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0)
        run.tick(now=0)                       # resume a
        fake.states["machine-a"] = "suspended"  # externally suspended
        run.tick(now=30)                      # same minute, new decision
        self.assertEqual(fake.calls, [("resume", "machine-a"),
                                      ("resume", "machine-a")])


class TestEntryPush(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def test_entry_only_when_duty_running_and_retries(self):
        import os
        from unittest import mock
        fake = FakePlatform({"machine-a": "suspended",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        c = cfg()
        c["entry"] = {"webhook_url": "https://entry.provider.internal/hook",
                      "token_env": "ENTRY_TOKEN"}
        statuses = [500, 200]
        posts = []
        with mock.patch.dict(os.environ,
                             {"ENTRY_TOKEN": "entry-token-0123456789"}):
            run = KeeperRunner(
                c, fake, state_dir=self.tmp.name, execute=True,
                clock=lambda: 0.0,
                entry_post=lambda u, b, s: posts.append(b)
                or statuses.pop(0))
            # Tick 1 resumes duty (confirmed running after), webhook
            # 500 -> not success. Tick 2 retries -> 200. Tick 3 dedup.
            run.tick(now=0)
            run.tick(now=60)
            run.tick(now=120)
        self.assertEqual(len(posts), 2)
        self.assertEqual(posts[0]["duty"], "machine-a")

    def test_entry_file_mode(self):
        import stat
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        target = Path(self.tmp.name, "entry.json")
        c = cfg()
        c["entry"] = {"target_file": str(target), "file_mode": "0640"}
        KeeperRunner(c, fake, state_dir=self.tmp.name, execute=True,
                     clock=lambda: 0.0).tick(now=0)
        self.assertEqual(stat.S_IMODE(target.stat().st_mode), 0o640)
        self.assertEqual(json.loads(target.read_text())["duty"],
                         "machine-a")

    def test_malformed_sentinel_entry_do_not_crash_tick(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        c = cfg()
        c["sentinel"] = "not-a-dict"
        c["entry"] = ["not", "a", "dict"]
        r = KeeperRunner(c, fake, state_dir=self.tmp.name, execute=True,
                         clock=lambda: 0.0).tick(now=0)
        self.assertEqual(r["duty"], "machine-a")


class TestFeasibilityAndCrossChecks(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.fake = FakePlatform({"machine-a": "running",
                                  "machine-b": "suspended",
                                  "machine-c": "suspended"})

    def test_execute_refuses_infeasible_shadow_allows(self):
        c = cfg()
        c["cooldown_minutes"] = 100000  # resting window impossible
        KeeperRunner(c, self.fake, state_dir=self.tmp.name,
                     execute=False, clock=lambda: 0.0)  # shadow ok
        with self.assertRaises(ValueError):
            KeeperRunner(c, self.fake, state_dir=self.tmp.name,
                         execute=True, clock=lambda: 0.0)

    def test_cross_checks(self):
        for mutate in (
                lambda c: c.update(prewarm_minutes=200),
                lambda c: c["keeper"].update(suspend_after_minutes=104),
                lambda c: c["keeper"].update(tick_seconds=600),
                lambda c: c["rotation"].update(anchor_epoch=-5),
                lambda c: c["rotation"].update(anchor_epoch=99999999999),
        ):
            c = cfg()
            mutate(c)
            with self.assertRaises(ValueError):
                KeeperRunner(c, self.fake, state_dir=self.tmp.name,
                             execute=False, clock=lambda: 0.0)

    def test_run_loop_failure_threshold_and_monotonic(self):
        run = KeeperRunner(cfg(), self.fake, state_dir=self.tmp.name,
                           execute=False, clock=lambda: 0.0,
                           monotonic=lambda: 100.0)
        sleeps = []
        calls = {"n": 0}

        def boom(now=None):
            calls["n"] += 1
            raise RuntimeError("boom")
        run.tick = boom
        with self.assertRaises(RuntimeError):
            run.run(interval_seconds=60, max_consecutive_failures=3,
                    sleep=sleeps.append)
        self.assertEqual(calls["n"], 3)
        self.assertEqual(sleeps, [60.0, 60.0])  # monotonic elapsed 0


class TestAtomicWriteDirFsyncBestEffort(unittest.TestCase):
    """Directory fsync after os.replace is best-effort: the
    rename has landed, so its failure must not tear caller
    state (disk updated, caller told it failed)."""

    def test_dir_fsync_failure_does_not_fail_write(self):
        import os
        from unittest import mock
        import runtime
        with tempfile.TemporaryDirectory() as td:
            path = Path(td, "state.json")
            real_fsync = os.fsync
            calls = {"n": 0}

            def flaky_fsync(fd):
                calls["n"] += 1
                if calls["n"] > 1:
                    raise OSError("dir fsync unsupported")
                return real_fsync(fd)

            with mock.patch.object(runtime.os, "fsync",
                                   flaky_fsync):
                runtime._atomic_write_json_mode(
                    path, {"fence": 1}, 0o600)
            self.assertEqual(json.loads(path.read_text()),
                             {"fence": 1})


class TestKeeperMainHelpers(unittest.TestCase):
    def test_env_file_parsing(self):
        import keeper_main
        import os
        from unittest import mock
        with tempfile.TemporaryDirectory() as td:
            env = Path(td, ".env")
            env.write_bytes(
                b"\xef\xbb\xbf# comment\n"
                b"export FOO=bar\n"
                b"QUOTED='a b'\n"
                b'DQUOTED="x\\ny"\n'
                b"INLINE=value # trailing comment\n"
                b"BAD-NAME=nope\n"
                b"NOEQUALS\n")
            with mock.patch.dict(os.environ, {}, clear=True):
                keeper_main._load_env_file(env)
                self.assertEqual(os.environ["FOO"], "bar")
                self.assertEqual(os.environ["QUOTED"], "a b")
                self.assertEqual(os.environ["DQUOTED"], "x\ny")
                self.assertEqual(os.environ["INLINE"], "value")
                self.assertNotIn("BAD-NAME", os.environ)

    def test_env_quoted_value_trailing_comment(self):
        import keeper_main
        import os
        from unittest import mock
        with tempfile.TemporaryDirectory() as td:
            env = Path(td, ".env")
            env.write_text(
                'DQ="secret value" # trailing comment\n'
                "SQ='other secret' # trailing comment\n"
                'HASH="a # b" # comment after\n'
                "HASH_SQ='c # d'#comment no space\n"
                'ESC="a\\"b" # escaped quote inside\n'
                'EMPTY="" # empty quoted\n'
                "TAB=plain\t# tab comment\n")
            with mock.patch.dict(os.environ, {}, clear=True):
                keeper_main._load_env_file(env)
                self.assertEqual(os.environ["DQ"], "secret value")
                self.assertEqual(os.environ["SQ"], "other secret")
                # # inside quotes is data, not a comment.
                self.assertEqual(os.environ["HASH"], "a # b")
                self.assertEqual(os.environ["HASH_SQ"], "c # d")
                self.assertEqual(os.environ["ESC"], 'a"b')
                self.assertEqual(os.environ["EMPTY"], "")
                self.assertEqual(os.environ["TAB"], "plain")

    def test_env_malformed_quotes_hard_error_no_echo(self):
        import contextlib
        import io
        import keeper_main
        import os
        from unittest import mock
        secret = "s3cr3t-do-not-echo"
        bad_lines = [
            f'KEY="{secret}',            # unterminated double
            f"KEY='{secret}",            # unterminated single
            f'KEY="{secret}\'',          # mismatched close
            f"KEY='{secret}\"",          # mismatched close
            f'KEY="{secret}"junk',       # junk after close
            f'KEY="{secret}" junk',      # junk after close
            f"KEY='{secret}' 'extra'",   # second quoted segment
            f'KEY="',                    # lone quote
        ]
        with tempfile.TemporaryDirectory() as td:
            for line in bad_lines:
                env = Path(td, ".env")
                env.write_text(f"GOOD=applied-never\n{line}\n")
                with self.subTest(line=line.split("=")[1][:1]):
                    with mock.patch.dict(os.environ, {}, clear=True):
                        with self.assertRaises(ValueError) as cm:
                            keeper_main._load_env_file(env)
                        # Error names key/line, never the value;
                        # nothing from the file is applied.
                        self.assertNotIn(secret, str(cm.exception))
                        self.assertIn("KEY", str(cm.exception))
                        self.assertNotIn("GOOD", os.environ)
                        self.assertNotIn("KEY", os.environ)
            # Through main(): clean exit 2, secret not echoed.
            env = Path(td, ".env")
            env.write_text(f'KEY="{secret}\n')
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                rc = keeper_main.main(
                    ["--config", f"{td}/config.json",
                     "--env-file", str(env)])
            self.assertEqual(rc, 2)
            self.assertNotIn(secret, err.getvalue())

    def test_argparse_abbreviations_rejected(self):
        # allow_abbrev=False: --exec must not become --execute and
        # --force- must not become --force-env (which destroys
        # filled-in .env secrets).
        import contextlib
        import io
        import keeper_main
        for argv in (["--exec"], ["--force-"], ["--force-e"],
                     ["--onc"], ["--che"]):
            with self.subTest(argv=argv):
                with contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit) as cm:
                        keeper_main.main(argv)
                self.assertEqual(cm.exception.code, 2)

    def test_tick_seconds_floor_5_boundary(self):
        # Runtime floor matches config/--interval: 4.999 refused,
        # exactly 5 accepted (constructor and run loop alike).
        fake = FakePlatform({"machine-a": "suspended",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        with tempfile.TemporaryDirectory() as td:
            for bad in (0, 1, 4.999):
                c = cfg()
                c["keeper"]["tick_seconds"] = bad
                with self.subTest(tick_seconds=bad):
                    with self.assertRaises(ValueError) as cm:
                        KeeperRunner(c, fake, state_dir=td,
                                     clock=lambda: 0.0)
                    self.assertIn("[5, 3600]", str(cm.exception))
            c = cfg()
            c["keeper"]["tick_seconds"] = 5
            runner = KeeperRunner(c, fake, state_dir=td,
                                  clock=lambda: 0.0)
            self.assertEqual(runner.tick_seconds, 5)
            with self.assertRaises(ValueError):
                runner.run(interval_seconds=4.999, max_ticks=1,
                           sleep=lambda s: None)
            self.assertEqual(
                runner.run(interval_seconds=5, max_ticks=1,
                           sleep=lambda s: None), 1)

    def test_env_file_unreadable_exit_2(self):
        import keeper_main
        with tempfile.TemporaryDirectory() as td:
            env_dir = Path(td, "env-as-dir")
            env_dir.mkdir()
            rc = keeper_main.main(
                ["--config", f"{td}/config.json",
                 "--env-file", str(env_dir)])
            self.assertEqual(rc, 2)
            bad = Path(td, ".env")
            bad.write_bytes(b"\xff\xfeKEY=value\n")
            rc = keeper_main.main(
                ["--config", f"{td}/config.json",
                 "--env-file", str(bad)])
            self.assertEqual(rc, 2)

    def test_init_preflight_symlink_and_partial_refusal(self):
        import keeper_main
        with tempfile.TemporaryDirectory() as td:
            victim = Path(td, "victim.json")
            victim.write_text("victim")
            config = Path(td, "config.json")
            config.symlink_to(victim)
            env = Path(td, ".env")
            # Symlink config refused even with --force; neither
            # the victim nor a fresh .env is written.
            rc = keeper_main.main(
                ["--init", "--force", "--config", str(config),
                 "--env-file", str(env)])
            self.assertEqual(rc, 2)
            self.assertEqual(victim.read_text(), "victim")
            self.assertTrue(config.is_symlink())
            self.assertFalse(env.exists())
            # Env destination is a directory + --force-env: the
            # whole set is refused at preflight, config (which
            # would have been written first) stays unwritten.
            config.unlink()
            env.mkdir()
            rc = keeper_main.main(
                ["--init", "--force-env", "--config", str(config),
                 "--env-file", str(env)])
            self.assertEqual(rc, 2)
            self.assertFalse(config.exists())

    def test_init_force_never_clobbers_env(self):
        import keeper_main
        import stat
        with tempfile.TemporaryDirectory() as td:
            args = ["--init", "--config", f"{td}/config.json",
                    "--env-file", f"{td}/.env"]
            self.assertEqual(keeper_main.main(args), 0)
            self.assertEqual(
                stat.S_IMODE(Path(f"{td}/.env").stat().st_mode), 0o600)
            Path(f"{td}/.env").write_text("REAL_SECRET=keep-me\n")
            self.assertEqual(keeper_main.main(args + ["--force"]), 0)
            self.assertIn("keep-me", Path(f"{td}/.env").read_text())
            # --machines out of range is a clean error, not a clamp.
            self.assertEqual(keeper_main.main(
                ["--init", "--machines", "9", "--config", f"{td}/c2.json",
                 "--env-file", f"{td}/.env2"]), 2)

    def test_env_file_fifo_and_oversize_exit_2(self):
        import keeper_main
        import os
        with tempfile.TemporaryDirectory() as td:
            fifo = Path(td, ".env")
            os.mkfifo(fifo)
            # Prompt exit 2, never a hang on open/read.
            self.assertEqual(keeper_main.main(
                ["--config", f"{td}/config.json",
                 "--env-file", str(fifo)]), 2)
            big = Path(td, "big.env")
            big.write_bytes(b"K=V\n" * (
                keeper_main.MAX_ENV_FILE_BYTES // 4 + 1))
            self.assertEqual(keeper_main.main(
                ["--config", f"{td}/config.json",
                 "--env-file", str(big)]), 2)
            # Missing .env still fine (config error is what
            # remains, also exit 2 but not an env error).
            with self.assertRaises(OSError):
                keeper_main._load_env_file(fifo)
            keeper_main._load_env_file(Path(td, "missing.env"))

    def test_generated_commit_failure_rolls_back(self):
        import keeper_main
        import os
        from unittest import mock
        with tempfile.TemporaryDirectory() as td:
            config, env = Path(td, "config.json"), Path(td, ".env")
            config.write_text("old-config")
            env.write_text("old-secret")
            os.chmod(env, 0o600)
            real_replace = os.replace
            failed = []

            def flaky_replace(src, dst):
                if str(dst) == str(env) and not failed:
                    failed.append(dst)
                    raise OSError("commit boom")
                return real_replace(src, dst)

            with mock.patch.object(keeper_main.os, "replace",
                                   flaky_replace):
                with self.assertRaises(OSError) as cm:
                    keeper_main._write_generated_files([
                        (config, "new-config", 0o644, True),
                        (env, "new-secret", 0o600, True)])
            self.assertIn("rolled back", str(cm.exception))
            # Force-overwritten first file restored from backup
            # (content + mode), second untouched, no temp/backup
            # litter (a leftover .env backup would be a second
            # secrets copy).
            self.assertEqual(config.read_text(), "old-config")
            self.assertEqual(env.read_text(), "old-secret")
            import stat as _stat
            self.assertEqual(
                _stat.S_IMODE(env.stat().st_mode), 0o600)
            self.assertEqual({p.name for p in Path(td).iterdir()},
                             {"config.json", ".env"})
            # Newly created first file is removed on rollback.
            a, b = Path(td, "a"), Path(td, "b")
            real_link = os.link

            def flaky_link(src, dst):
                if str(dst) == str(b):
                    raise OSError("link boom")
                return real_link(src, dst)

            with mock.patch.object(keeper_main.os, "link",
                                   flaky_link):
                with self.assertRaises(OSError):
                    keeper_main._write_generated_files([
                        (a, "A", 0o644, False),
                        (b, "B", 0o644, False)])
            self.assertFalse(a.exists())
            self.assertFalse(b.exists())

    def test_generated_backup_cleanup_partial_no_fake_rollback(self):
        # Backup cleanup partly succeeds, then fails: a file
        # whose backup was already deleted CANNOT be rolled
        # back -- its new content must be left in place and
        # listed NOT rolled back, never deleted to fake a
        # rollback.  Originally-absent files still roll back
        # by removal, still-backed-up files by restore.
        import keeper_main
        import os
        from unittest import mock
        with tempfile.TemporaryDirectory() as td:
            fresh = Path(td, "fresh")          # originally absent
            cleaned = Path(td, "cleaned")      # backup cleaned
            kept = Path(td, "kept")            # cleanup fails
            cleaned.write_text("old-cleaned")
            kept.write_text("old-kept")
            real_unlink = os.unlink

            def flaky_unlink(path, *a, **kw):
                if ".kept.bak-" in str(path):
                    raise OSError("cleanup boom")
                return real_unlink(path, *a, **kw)

            with mock.patch.object(keeper_main.os, "unlink",
                                   flaky_unlink):
                with self.assertRaises(
                        keeper_main._GeneratedFileRefused) as cm:
                    keeper_main._write_generated_files([
                        (fresh, "new-fresh", 0o644, False),
                        (cleaned, "new-cleaned", 0o644, True),
                        (kept, "new-kept", 0o644, True)])
            msg = str(cm.exception)
            self.assertIn("rollback incomplete", msg)
            self.assertIn("already removed", msg)
            self.assertIn("NOT rolled back", msg)
            self.assertIn(str(cleaned), msg)
            # Originally absent: removed (real rollback).
            self.assertFalse(fresh.exists())
            # Backup already cleaned: NEW content left in
            # place, not deleted to impersonate a rollback.
            self.assertEqual(cleaned.read_text(), "new-cleaned")
            # Backup still present: original restored.
            self.assertEqual(kept.read_text(), "old-kept")
            self.assertEqual({p.name for p in Path(td).iterdir()},
                             {"cleaned", "kept"})

    def test_generated_alias_preflight_and_init_alias(self):
        import keeper_main
        import os
        with tempfile.TemporaryDirectory() as td:
            real = Path(td, "real")
            real.mkdir()
            linkd = Path(td, "linkd")
            linkd.symlink_to(real, target_is_directory=True)
            # Same file via symlinked parent (realpath alias).
            with self.assertRaises(
                    keeper_main._GeneratedFileRefused) as cm:
                keeper_main._write_generated_files([
                    (real / "x", "1", 0o644, True),
                    (linkd / "x", "2", 0o644, True)])
            self.assertIn("alias", str(cm.exception))
            self.assertFalse((real / "x").exists())
            # Hardlink alias (same inode, different realpaths).
            h1, h2 = Path(td, "h1"), Path(td, "h2")
            h1.write_text("keep")
            os.link(h1, h2)
            with self.assertRaises(
                    keeper_main._GeneratedFileRefused) as cm:
                keeper_main._write_generated_files([
                    (h1, "1", 0o644, True),
                    (h2, "2", 0o644, True)])
            self.assertIn("hardlinks", str(cm.exception))
            self.assertEqual(h1.read_text(), "keep")
            # --init --config/--env-file aliasing one file is
            # refused even though a kept .env is not a write
            # destination (--force must not clobber secrets).
            same = Path(td, "same")
            same.write_text("SECRET=keep-me\n")
            rc = keeper_main.main(
                ["--init", "--force", "--config", str(same),
                 "--env-file", str(Path(td, ".", "same"))])
            self.assertEqual(rc, 2)
            self.assertEqual(same.read_text(), "SECRET=keep-me\n")

    def test_dir_fsync_close_failure_swallowed_all_four(self):
        # scheduler/runtime/keeper/entry dir-fsync helpers are
        # best-effort WHOLE: a failing close() after a landed
        # rename must not raise and tear caller state.
        import keeper_main
        import os
        import runtime
        import scheduler
        import entry_proxy
        from unittest import mock
        real_close = os.close

        def close_then_fail(fd):
            real_close(fd)
            raise OSError("close boom")

        with tempfile.TemporaryDirectory() as td:
            for mod in (scheduler, runtime, keeper_main,
                        entry_proxy):
                with self.subTest(module=mod.__name__):
                    if mod is runtime:
                        # runtime inlines its dir fsync in the
                        # atomic JSON writer.
                        path = Path(td, "state.json")
                        with mock.patch.object(
                                runtime.os, "close",
                                close_then_fail):
                            runtime._atomic_write_json_mode(
                                path, {"fence": 1}, 0o600)
                        self.assertEqual(
                            json.loads(path.read_text()),
                            {"fence": 1})
                    else:
                        with mock.patch.object(
                                mod.os, "close", close_then_fail):
                            mod._fsync_dir_best_effort(Path(td))

    def test_interval_validation_no_traceback(self):
        import keeper_main
        with self.assertRaises(SystemExit) as cm:
            keeper_main.main(["--interval", "-5"])
        self.assertEqual(cm.exception.code, 2)
        with self.assertRaises(SystemExit):
            keeper_main.main(["--interval", "nan"])

    def test_build_adapter_instabox_env_mismatch(self):
        import keeper_main
        import os
        from unittest import mock
        c = cfg()
        env = {"INSTABOX_API_BASE": "https://api.provider.internal",
               "ACCOUNT_A_API_KEY": "key-a-0123456789",
               "ACCOUNT_A_MACHINE_ID": "machine-WRONG",
               "ACCOUNT_B_API_KEY": "key-b-0123456789",
               "ACCOUNT_B_MACHINE_ID": "machine-b",
               "ACCOUNT_C_API_KEY": "key-c-0123456789",
               "ACCOUNT_C_MACHINE_ID": "machine-c"}
        with mock.patch.dict(os.environ, env, clear=True):
            with self.assertRaises(ValueError):
                keeper_main.build_adapter(c)

    def test_build_adapter_filters_comments(self):
        import keeper_main
        c = cfg()
        c["platform"] = {"type": "generic_http", "_comment": "docs",
                         "base_url": "https://api.provider.internal",
                         "api_key_env": "PLATFORM_API_KEY",
                         "paths": {"_comment": "x",
                                   "get_state": "/m/{machine_id}",
                                   "resume": "/m/{machine_id}/resume",
                                   "suspend": "/m/{machine_id}/suspend",
                                   "start": "/m/{machine_id}/start"},
                         "state_map": {"_comment": "y",
                                       "running": "running",
                                       "suspended": "suspended",
                                       "cooldown": "cooldown",
                                       "down": "down"}}
        import os
        from unittest import mock
        with mock.patch.dict(os.environ,
                             {"PLATFORM_API_KEY": "key-0123456789abcdef"}):
            adapter = keeper_main.build_adapter(c)
        self.assertIsNotNone(adapter)


class TestHealthServer(unittest.TestCase):
    def test_health_and_404_and_concurrency_cap(self):
        import health_server
        import urllib.request
        import urllib.error
        server = health_server.create_server("127.0.0.1", 0,
                                             max_concurrent=4)
        port = server.server_address[1]
        import threading
        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        try:
            with urllib.request.urlopen(
                    f"http://127.0.0.1:{port}/health", timeout=5) as r:
                self.assertEqual(json.loads(r.read()), {"ok": True})
            with self.assertRaises(urllib.error.HTTPError) as cm:
                urllib.request.urlopen(
                    f"http://127.0.0.1:{port}/nope", timeout=5)
            self.assertEqual(cm.exception.code, 404)
        finally:
            server.shutdown()
            server.server_close()



class TestCoverServing(unittest.TestCase):
    """Audit item 1: emergency/prewarm cover is the actual serving
    machine for entry + heartbeat, persisted until the rotation
    duty is confirmed running again (recovery or handover)."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        import os
        from unittest import mock
        ctx = mock.patch.dict(
            os.environ, {"SENTINEL_TOKEN": "test-token-0123456789"})
        ctx.start()
        self.addCleanup(ctx.stop)
        self.posts, self.entries = [], []

    def _runner(self, fake):
        c = cfg()
        c["sentinel"] = {"enabled": True,
                         "base_url": "https://sentinel.provider.internal",
                         "token_env": "SENTINEL_TOKEN"}
        return KeeperRunner(
            c, fake, state_dir=self.tmp.name, execute=True,
            clock=lambda: 0.0,
            heartbeat_post=lambda u, b, s: self.posts.append(b) or 200,
            entry_push=self.entries.append,
            ready_probe=lambda mid: True)

    def test_emergency_cover_serves_until_duty_recovers(self):
        fake = FakePlatform({"machine-a": "cooldown",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self._runner(fake)
        r = run.tick(now=0)  # duty a cooldown -> cover b resumed
        self.assertEqual(fake.calls, [("resume", "machine-b")])
        self.assertEqual((r["serving"], r["cover"]),
                         ("machine-b", "machine-b"))
        # Heartbeat + entry point at the cover, not the down duty;
        # nextDutyId is never the serving machine itself.
        self.assertEqual(self.posts[-1]["dutyId"], "machine-b")
        self.assertEqual(self.posts[-1]["nextDutyId"], "machine-c")
        self.assertEqual(self.posts[-1]["platformStatus"], "running")
        self.assertEqual(self.entries[-1]["duty"], "machine-b")
        self.assertEqual(self.entries[-1]["next"], "machine-c")
        # Later tick, duty still cooldown: still cover (persisted,
        # not just the activation tick).
        r = run.tick(now=600)
        self.assertEqual(r["serving"], "machine-b")
        self.assertEqual(self.posts[-1]["dutyId"], "machine-b")
        # Keeper restart: override survives via serving-state.json.
        run2 = self._runner(fake)
        r = run2.tick(now=1200)
        self.assertEqual(r["serving"], "machine-b")
        self.assertEqual(self.posts[-1]["dutyId"], "machine-b")
        # Rotation duty recovers -> serving returns to it, entry
        # re-pushes the duty.
        fake.states["machine-a"] = "running"
        r = run2.tick(now=1800)
        self.assertEqual((r["serving"], r["cover"]), ("machine-a", None))
        self.assertEqual(self.posts[-1]["dutyId"], "machine-a")
        self.assertEqual(self.entries[-1]["duty"], "machine-a")

    def test_prewarm_cover_candidate_serves_across_handover(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "cooldown",
                             "machine-c": "suspended"})
        run = self._runner(fake)
        # 100 min in: prewarm window, next b unavailable -> cover c.
        r = run.tick(now=100 * 60)
        self.assertEqual(fake.calls, [("resume", "machine-c")])
        self.assertEqual(r["serving"], "machine-c")
        self.assertEqual(self.entries[-1]["duty"], "machine-c")
        self.assertEqual(self.posts[-1]["dutyId"], "machine-c")
        # Before handover the outgoing duty a is still running; the
        # prewarm cover must not flap back to it.
        r = run.tick(now=102 * 60)
        self.assertEqual(r["serving"], "machine-c")
        # Handover: rotation duty b is cooldown, cover c keeps
        # serving (entry/heartbeat stay on c); the superseded
        # outgoing a is retire-suspended after drain.
        r = run.tick(now=110 * 60)
        self.assertEqual((r["duty"], r["serving"]),
                         ("machine-b", "machine-c"))
        self.assertIn(("suspend", "machine-a"), fake.calls)
        self.assertEqual(self.posts[-1]["dutyId"], "machine-c")
        self.assertEqual(self.entries[-1]["duty"], "machine-c")
        # By the time rotation reaches c (210m) c has been running
        # since 100m, past the PAD line: PAD early handover wakes
        # a and serving switches to it instead of c cooling down.
        r = run.tick(now=215 * 60)
        self.assertEqual((r["duty"], r["serving"], r["cover"]),
                         ("machine-c", "machine-a", "machine-a"))
        self.assertEqual(self.posts[-1]["dutyId"], "machine-a")
        # Superseded duty c is retire-suspended after drain.
        r = run.tick(now=221 * 60)
        self.assertIn(("suspend", "machine-c"), fake.calls)
        self.assertEqual(r["serving"], "machine-a")

    def test_cover_already_running_inferred_and_cover_death(self):
        # Crash window: cover b already running, no persisted
        # override, duty a cooldown -> b is actual serving.
        fake = FakePlatform({"machine-a": "cooldown",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self._runner(fake)
        r = run.tick(now=0)
        self.assertEqual(r["serving"], "machine-b")
        self.assertEqual(self.entries[-1]["duty"], "machine-b")
        # Cover dies too -> next cover candidate c takes over.
        fake.states["machine-b"] = "cooldown"
        r = run.tick(now=600)
        self.assertIn(("resume", "machine-c"), fake.calls)
        self.assertEqual(r["serving"], "machine-c")
        self.assertEqual(self.entries[-1]["duty"], "machine-c")
        self.assertEqual(self.posts[-1]["dutyId"], "machine-c")


class TestServingRetireSuspend(unittest.TestCase):
    """Regression for the e2e degraded cycle: after a machine-down
    fault the outgoing machine must be actively suspended once the
    new serving machine is confirmed (and drained), instead of
    hitting the run cap and cooling down every shift."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def _runner(self, fake, **kw):
        return KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                            execute=True, clock=lambda: 0.0, **kw)

    def test_cover_serving_prev_suspended_after_drain(self):
        # Duty a down, prev c still running and at the PAD line
        # (was serving), cover b woken as relief: c is suspended
        # after the drain, not left to cool down, even though the
        # rotation duty never came up.
        fake = FakePlatform({"machine-a": "down",
                             "machine-b": "suspended",
                             "machine-c": "running"})
        Path(self.tmp.name, "duty-state.json").write_text(json.dumps(
            {"running_since": {"machine-c": 0}}))
        run = KeeperRunner(cfg(anchor=3600), fake,
                           state_dir=self.tmp.name, execute=True,
                           clock=lambda: 0.0)
        r = run.tick(now=110 * 60)  # duty a, prev c run 110 = PAD
        self.assertEqual(r["serving"], "machine-b")
        self.assertNotIn(("suspend", "machine-c"), fake.calls)
        run.tick(now=114 * 60)   # drain (5 min) not elapsed
        self.assertNotIn(("suspend", "machine-c"), fake.calls)
        r = run.tick(now=116 * 60)
        self.assertIn(("suspend", "machine-c"), fake.calls)
        self.assertEqual(r["serving"], "machine-b")
        self.assertEqual(fake.states["machine-c"], "suspended")

    def test_pad_cover_prev_serves_without_wake_suspend_jitter(self):
        # Duty a at the PAD line, next b down: prev c is woken as
        # cover and becomes serving.  Following ticks must not
        # suspend c (serving) and re-wake it alternately; instead
        # the superseded duty a is retired after drain.
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "down",
                             "machine-c": "suspended"})
        Path(self.tmp.name, "duty-state.json").write_text(json.dumps(
            {"running_since": {"machine-a": 0}}))
        # Anchor 60 min in: at t=110 duty a is 50 min into its
        # shift but has been running 110 min (woken externally
        # before the shift), i.e. past the PAD line cap-pad=105.
        run = KeeperRunner(cfg(anchor=3600), fake,
                           state_dir=self.tmp.name, execute=True,
                           clock=lambda: 0.0)
        r = run.tick(now=110 * 60)
        self.assertEqual(fake.calls, [("resume", "machine-c")])
        self.assertEqual(r["serving"], "machine-c")
        for t in range(111, 121):
            r = run.tick(now=t * 60)
            self.assertEqual(r["serving"], "machine-c", t)
        self.assertNotIn(("suspend", "machine-c"), fake.calls)
        self.assertEqual(fake.calls.count(("resume", "machine-c")), 1)
        self.assertIn(("suspend", "machine-a"), fake.calls)

    def test_relief_cover_not_flipped_back_at_boundary(self):
        # Relief cover c took over at 100m from old serving b
        # (run 105); at the 105m boundary rotation duty becomes b
        # again (run 105, at the PAD line).  Serving must stay on
        # fresh c and b must be retire-suspended, not flipped back
        # to b to cool down at its cap.
        fake = FakePlatform({"machine-a": "suspended",
                             "machine-b": "running",
                             "machine-c": "running"})
        Path(self.tmp.name, "serving-state.json").write_text(json.dumps(
            {"cover": {"machine_id": "machine-c", "kind": "emergency",
                       "reason": "serving_pad_early_handover_cover_candidate",
                       "rotation_duty": "machine-a", "shift_index": 0,
                       "since": 100 * 60},
             "cover_cleared_at": 0}))
        Path(self.tmp.name, "duty-state.json").write_text(json.dumps(
            {"running_since": {"machine-b": 0,
                               "machine-c": 100 * 60}}))
        run = self._runner(fake)
        r = run.tick(now=105 * 60)
        self.assertEqual((r["duty"], r["serving"]),
                         ("machine-b", "machine-c"))
        self.assertIn(("suspend", "machine-b"), fake.calls)

    def test_single_machine_down_many_shifts_no_cooldown_cycle(self):
        # Minute-by-minute fake platform (cap 120, cooldown 60,
        # idle-pause 30 for non-serving) with machine-a down the
        # whole run: the two survivors must hand over by active
        # suspend every shift, never by hitting the cap.
        class CapFake(FakePlatform):
            def __init__(self):
                super().__init__({"machine-a": "down",
                                  "machine-b": "suspended",
                                  "machine-c": "suspended"})
                self.run_min = {m: 0 for m in self.states}
                self.idle_min = {m: 0 for m in self.states}
                self.cooldown_until = {}
                self.cooldown_events = 0
                self.events = []  # (t, action, machine)
                self.t = 0

            def resume(self, mid):
                self.events.append((self.t, "resume", mid))
                if self.states[mid] != "running":
                    self.run_min[mid] = 0
                    self.idle_min[mid] = 0
                super().resume(mid)

            def suspend(self, mid):
                self.events.append((self.t, "suspend", mid))
                super().suspend(mid)
                self.run_min[mid] = 0
                self.idle_min[mid] = 0

            def advance(self, serving):
                for mid, st in list(self.states.items()):
                    if mid == "machine-a":
                        self.states[mid] = "down"
                    elif self.t < self.cooldown_until.get(mid, -1):
                        self.states[mid] = "cooldown"
                    elif st == "cooldown":
                        self.states[mid] = "suspended"
                        self.run_min[mid] = 0
                    elif st == "running":
                        self.run_min[mid] += 1
                        if self.run_min[mid] >= 120:
                            self.states[mid] = "cooldown"
                            self.cooldown_until[mid] = self.t + 60
                            self.cooldown_events += 1
                            self.run_min[mid] = 0
                            self.idle_min[mid] = 0
                        elif mid == serving:
                            self.idle_min[mid] = 0
                        else:
                            self.idle_min[mid] += 1
                            if self.idle_min[mid] >= 30:
                                self.states[mid] = "suspended"
                                self.run_min[mid] = 0
                                self.idle_min[mid] = 0

        fake = CapFake()
        run = self._runner(fake)
        unavailable = 0
        for t in range(640):  # >6 shifts of 105 min
            fake.t = t
            r = run.tick(now=t * 60.0)
            if fake.states[r["serving"]] != "running":
                unavailable += 1
            fake.advance(r["serving"])
        self.assertEqual(fake.cooldown_events, 0, fake.events)
        self.assertEqual(unavailable, 0)
        suspends = [e for e in fake.events if e[1] == "suspend"]
        self.assertGreaterEqual(len(suspends), 5, fake.events)
        # No wake/suspend jitter: a machine is never re-woken
        # within the hysteresis window after being suspended.
        last_suspend = {}
        for t, action, mid in fake.events:
            if action == "suspend":
                last_suspend[mid] = t
            elif mid in last_suspend:
                self.assertGreaterEqual(t - last_suspend[mid], 5,
                                        fake.events)


class TestPendingExpiry(unittest.TestCase):
    """Audit item 2: pending intent age cap + slot relevance."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def _write_pending(self, actions, at, tick_id="tick-old-1"):
        Path(self.tmp.name, "keeper.json").write_text(json.dumps({
            "heartbeats": {}, "executed_ticks": {}, "tick_seq": 1,
            "pending_intent": {"tick_id": tick_id, "seq": 1,
                               "actions": actions, "at": at},
            "retired_boots": {}}))

    def test_expired_intent_discarded_and_replanned(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        # Old suspend of the (still) duty: age alone kills it.
        self._write_pending(
            [["suspend", "machine-a", "post_handover_suspend"]], at=0)
        run = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0)
        r = run.tick(now=3600)  # age 3600s > 1800s cap
        self.assertEqual(r["pending_discarded"], "tick-old-1")
        self.assertIsNone(r["pending_blocked"])
        self.assertEqual(fake.calls, [])  # duty NOT suspended
        data = json.loads(Path(self.tmp.name, "keeper.json").read_text())
        self.assertIsNone(data["pending_intent"])

    def test_irrelevant_intent_discarded_even_when_young(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        # Young intent, but suspend targets the current duty (it was
        # the outgoing machine when written): relevance kills it.
        self._write_pending(
            [["suspend", "machine-a", "post_handover_suspend"]], at=3500)
        run = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0)
        r = run.tick(now=3600)
        self.assertEqual(r["pending_discarded"], "tick-old-1")
        self.assertEqual(fake.calls, [])

    def test_stale_resume_of_resting_machine_discarded(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        # Resume of resting c with duty running and no prewarm/cover
        # justification in the current slot.
        self._write_pending(
            [["resume", "machine-c", "prewarm_cover_candidate"]], at=500)
        run = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0)
        r = run.tick(now=600)
        self.assertEqual(r["pending_discarded"], "tick-old-1")
        self.assertEqual(fake.calls, [])  # c left resting

    @staticmethod
    def _deep(n):
        value = {"leaf": 1}
        for _ in range(n):
            value = {"n": value}
        return value

    def test_discard_rewrites_keeper_state_by_schema(self):
        # Deeply nested unknown keys (in the intent and at top
        # level) must not be retained or re-persisted by the
        # discard rewrite; every schema field is preserved.
        Path(self.tmp.name, "keeper.json").write_text(json.dumps({
            "heartbeats": {"machine-a": {
                "machine_id": "machine-a", "boot_id": "boot1",
                "seq": 3, "monotonic_ts": 1.0, "wall_ts": 3500.0,
                "fence_token": 0, "state": "running"}},
            "executed_ticks": {"tick-done-0": 100.0},
            "tick_seq": 7,
            "pending_intent": {
                "tick_id": "tick-old-1", "seq": 1,
                "actions": [["suspend", "machine-a",
                             "post_handover_suspend"]],
                "at": 0, "junk": self._deep(300)},
            "retired_boots": {"machine-a": ["old-boot"]},
            "topjunk": self._deep(300)}))
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0)
        # The runtime's own view of the intent is schema-only too.
        self.assertEqual(run._pending_intent(), {
            "tick_id": "tick-old-1", "seq": 1,
            "actions": [["suspend", "machine-a",
                         "post_handover_suspend"]],
            "at": 0.0})
        r = run.tick(now=3600)
        self.assertEqual(r["pending_discarded"], "tick-old-1")
        self.assertEqual(fake.calls, [])
        text = Path(self.tmp.name, "keeper.json").read_text()
        self.assertNotIn("junk", text)
        data = json.loads(text)
        self.assertEqual(set(data), {"heartbeats", "executed_ticks",
                                     "tick_seq", "pending_intent",
                                     "retired_boots"})
        self.assertIsNone(data["pending_intent"])
        self.assertEqual(data["executed_ticks"],
                         {"tick-done-0": 100.0, "tick-old-1": 3600})
        self.assertEqual(data["tick_seq"], 7)
        self.assertEqual(data["retired_boots"],
                         {"machine-a": ["old-boot"]})
        self.assertEqual(data["heartbeats"]["machine-a"]["boot_id"],
                         "boot1")

    def test_discard_malformed_deep_intent_after_construction(self):
        # A file mutated after construction into a malformed,
        # deeply nested intent is still discarded (not a
        # RecursionError / corrupt crash) and rewritten by schema.
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0)
        Path(self.tmp.name, "keeper.json").write_text(json.dumps({
            "heartbeats": {}, "executed_ticks": {}, "tick_seq": 1,
            "pending_intent": {
                "tick_id": "tick-old-1", "seq": 1,
                "actions": [["suspend", self._deep(300), "x"]],
                "at": 3500, "junk": self._deep(300)},
            "retired_boots": {}, "topjunk": self._deep(300)}))
        r = run.tick(now=3600)
        self.assertEqual(r["pending_discarded"], "tick-old-1")
        self.assertEqual(fake.calls, [])
        text = Path(self.tmp.name, "keeper.json").read_text()
        self.assertNotIn("junk", text)
        data = json.loads(text)
        self.assertIsNone(data["pending_intent"])
        self.assertEqual(data["executed_ticks"],
                         {"tick-old-1": 3600})

    def test_discarded_intent_replans_needed_work_same_tick(self):
        fake = FakePlatform({"machine-a": "suspended",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        # Expired cold-start intent: discarded, but re-plan in the
        # same tick still resumes the duty (no lost work).
        self._write_pending(
            [["resume", "machine-a", "duty_suspended_cold_start"]], at=0)
        run = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0)
        r = run.tick(now=7200)  # shift 1 duty is b now; cold-start b
        self.assertEqual(r["pending_discarded"], "tick-old-1")
        self.assertEqual(fake.calls, [("resume", "machine-b")])


class TestHeartbeatSeqIsolation(unittest.TestCase):
    """Audit item 3: seq fault skips heartbeat, never the tick/entry."""

    def test_corrupt_seq_tick_survives_and_entry_pushes(self):
        import os
        from unittest import mock
        with tempfile.TemporaryDirectory() as td:
            fake = FakePlatform({"machine-a": "running",
                                 "machine-b": "suspended",
                                 "machine-c": "suspended"})
            c = cfg()
            c["sentinel"] = {
                "enabled": True,
                "base_url": "https://sentinel.provider.internal",
                "token_env": "SENTINEL_TOKEN"}
            posts, entries = [], []
            with mock.patch.dict(
                    os.environ,
                    {"SENTINEL_TOKEN": "test-token-0123456789"}):
                run = KeeperRunner(
                    c, fake, state_dir=td, execute=True,
                    clock=lambda: 0.0,
                    heartbeat_post=lambda u, b, s: posts.append(b) or 200,
                    entry_push=entries.append)
                Path(td, "heartbeat-seq.json").write_text("{corrupt")
                r = run.tick(now=0)  # must not raise
            self.assertEqual(posts, [])       # heartbeat skipped
            self.assertEqual(len(entries), 1)  # entry still pushed
            self.assertEqual(entries[0]["duty"], "machine-a")
            self.assertEqual(r["serving"], "machine-a")


class TestEntryRefresh(unittest.TestCase):
    """Audit item 4: >1h periodic refresh; destination in dedupe key."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.fake = FakePlatform({"machine-a": "running",
                                  "machine-b": "suspended",
                                  "machine-c": "suspended"})

    def _webhook_runner(self, url, posts):
        c = cfg()
        c["entry"] = {"webhook_url": url, "token_env": ""}
        return KeeperRunner(
            c, self.fake, state_dir=self.tmp.name, execute=True,
            clock=lambda: 0.0,
            entry_post=lambda u, b, s: posts.append((u, b, s)) or 200)

    def test_refresh_after_one_hour_and_destination_change(self):
        posts = []
        run = self._webhook_runner(
            "https://entry.provider.internal/hook", posts)
        run.tick(now=0)
        run.tick(now=1800)
        run.tick(now=3600)   # exactly 1h: not yet (>1h refreshes)
        self.assertEqual(len(posts), 1)
        run.tick(now=3601)   # >1h: periodic refresh, fresh at
        self.assertEqual(len(posts), 2)
        self.assertEqual(posts[-1][1]["at"], 3601)
        self.assertEqual(posts[-1][2], "")  # token_env "" = no auth
        run.tick(now=3700)   # inside the new window: deduped
        self.assertEqual(len(posts), 2)
        # Destination change pushes immediately (key carries it),
        # even inside the refresh window and same duty/fence/shift.
        run2 = self._webhook_runner(
            "https://entry2.provider.internal/hook", posts)
        run2.tick(now=3800)
        self.assertEqual(len(posts), 3)
        self.assertEqual(posts[-1][0],
                         "https://entry2.provider.internal/hook")

    def test_legacy_entry_state_forces_one_refresh(self):
        # Pre-upgrade entry-state (key list, no at/destination) must
        # not dedupe forever: first tick refreshes once.
        Path(self.tmp.name, "entry-state.json").write_text(json.dumps(
            {"callback": ["machine-a", 1, 0]}))
        entries = []
        run = KeeperRunner(cfg(), self.fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0,
                           entry_push=entries.append)
        run.tick(now=0)
        run.tick(now=60)
        self.assertEqual(len(entries), 1)


def handover_cfg(**handover_over):
    c = cfg()
    c["handover"] = {"enabled": True, "drain_seconds": 0,
                     "entry_timeout_seconds": 60,
                     "fault_exclude_minutes": 60,
                     "startup_margin_seconds": 60}
    c["handover"].update(handover_over)
    for m in c["machines"]:
        m["base_url"] = f"https://{m['id']}.provider.internal"
        m["provider"] = {"type": "instabox",
                         "api_base_env": f"ACCOUNT_{m['account']}_API_BASE",
                         "api_key_env": f"ACCOUNT_{m['account']}_API_KEY",
                         "ready_timeout_seconds": 120,
                         "app_ready_timeout_seconds": 120,
                         "poll_interval_seconds": 5,
                         "ready_path": "/readyz",
                         "run_cap_minutes": 120, "cooldown_minutes": 60}
    c["machines"][2]["provider"].update({
        "type": "generic_http", "api_base_env": "CLOUD_C_API_BASE",
        "api_key_env": "CLOUD_C_API_KEY", "ready_timeout_seconds": 600,
        "app_ready_timeout_seconds": 600,
        "paths": {"get_state": "/v1/machines/{machine_id}",
                  "resume": "/v1/machines/{machine_id}/resume",
                  "suspend": "/v1/machines/{machine_id}/suspend",
                  "start": "/v1/machines/{machine_id}/start"},
        "state_map": {"RUNNING": "running", "PAUSED": "suspended",
                      "COOLING": "cooldown", "STOPPED": "down"}})
    return c


class DelayedPlatform(FakePlatform):
    """Resume is accepted but the instance only runs when flipped."""

    def resume(self, mid):
        self.calls.append(("resume", mid))


class TestHandoverStateMachine(unittest.TestCase):
    """Cross-cloud handover: ready (not the clock) switches traffic;
    failures keep the old machine serving and unsuspended."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.entries = []
        self.ready = {"machine-a": True, "machine-b": True,
                      "machine-c": True}

    def runner(self, fake, c=None, **kw):
        return KeeperRunner(
            c or handover_cfg(), fake, state_dir=self.tmp.name,
            execute=True, clock=lambda: 0.0,
            entry_push=self.entries.append,
            ready_probe=lambda mid: self.ready.get(mid, False), **kw)

    def test_happy_path_phases_entry_after_ready_then_suspend(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=100 * 60)  # prewarm window, eff=105
        self.assertEqual(fake.calls, [("resume", "machine-b"),
                                      ("suspend", "machine-a")])
        self.assertEqual([e["duty"] for e in self.entries], ["machine-b"])
        self.assertEqual(r["serving"], "machine-b")
        phases = [h["phase"] for h in r["handover"]["history"]]
        self.assertEqual(phases, ["PREPARE", "RESUME_NEXT", "WAIT_PROVIDER",
                                  "WAIT_APP_READY", "SWITCH_TRAFFIC",
                                  "VERIFY_ENTRY", "DRAIN_OLD",
                                  "SUSPEND_OLD", "COMPLETE"])
        self.assertEqual(r["handover"]["phase"], "COMPLETE")
        # Persisted: a fresh runner sees the completed record.
        run2 = self.runner(fake)
        self.assertEqual(run2._handover_last["phase"], "COMPLETE")
        self.assertIsNone(run2._handover_active)

    def test_ready_not_clock_boundary_passes_old_keeps_serving(self):
        fake = DelayedPlatform({"machine-a": "running",
                                "machine-b": "suspended",
                                "machine-c": "suspended"})
        c = handover_cfg()
        c["machines"][1]["provider"]["ready_timeout_seconds"] = 600
        run = self.runner(fake, c)
        r = run.tick(now=100 * 60)
        self.assertEqual(r["handover"]["phase"], "WAIT_PROVIDER")
        self.assertEqual(r["serving"], "machine-a")
        # Shift boundary (105m) passes while b is not ready: entry
        # must stay on a, a must not be suspended by the clock.
        r = run.tick(now=106 * 60)
        self.assertEqual(r["duty"], "machine-b")
        self.assertEqual(r["serving"], "machine-a")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertTrue(all(e["duty"] == "machine-a"
                            for e in self.entries))
        # b finally ready after the boundary; switch happens now,
        # driven by readiness, not by the clock.
        fake.states["machine-b"] = "running"
        r = run.tick(now=107 * 60)
        self.assertEqual(r["handover"]["phase"], "COMPLETE")
        self.assertEqual(r["serving"], "machine-b")
        self.assertIn(("suspend", "machine-a"), fake.calls)
        # Startup sample (6000 -> 6420) recorded for dynamic prewarm.
        self.assertEqual(run._startup_samples["machine-b"], [420.0])

    def test_provider_timeout_old_kept_node_excluded_alternative(self):
        fake = DelayedPlatform({"machine-a": "running",
                                "machine-b": "suspended",
                                "machine-c": "suspended"})
        run = self.runner(fake)
        run.tick(now=100 * 60)
        r = run.tick(now=100 * 60 + 121)  # b ready_timeout=120
        self.assertEqual(r["handover"]["phase"], "FAILED")
        self.assertTrue(r["handover"]["node_fault"])
        self.assertEqual(r["serving"], "machine-a")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertIn("machine-b", r["excluded_nodes"])
        # Next tick: fault-exited b is skipped, c is the candidate.
        fake.states["machine-c"] = "suspended"
        r = run.tick(now=100 * 60 + 122)
        self.assertIn(("resume", "machine-c"), fake.calls)
        self.assertEqual(r["handover"]["to_id"], "machine-c")

    def test_app_ready_timeout_old_kept_entry_stays(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        self.ready["machine-b"] = False  # running but app never ready
        run = self.runner(fake)
        r = run.tick(now=100 * 60)
        self.assertEqual(r["handover"]["phase"], "WAIT_APP_READY")
        self.assertEqual(r["serving"], "machine-a")
        r = run.tick(now=100 * 60 + 121)
        self.assertEqual(r["handover"]["phase"], "FAILED")
        self.assertIn("app not ready", r["handover"]["error"])
        self.assertEqual(r["serving"], "machine-a")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertTrue(all(e["duty"] == "machine-a"
                            for e in self.entries))

    def test_entry_failure_old_not_suspended(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})

        def boom(payload):
            self.entries.append(payload)
            raise RuntimeError("entry down")

        run = KeeperRunner(
            handover_cfg(), fake, state_dir=self.tmp.name, execute=True,
            clock=lambda: 0.0, entry_push=boom,
            ready_probe=lambda mid: True)
        r = run.tick(now=100 * 60)
        self.assertEqual(r["handover"]["phase"], "SWITCH_TRAFFIC")
        r = run.tick(now=100 * 60 + 61)  # entry_timeout=60
        self.assertEqual(r["handover"]["phase"], "FAILED")
        self.assertFalse(r["handover"]["node_fault"])
        self.assertEqual(r["serving"], "machine-a")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertEqual(fake.states["machine-a"], "running")

    def test_crash_recovery_resumes_persisted_phase(self):
        fake = DelayedPlatform({"machine-a": "running",
                                "machine-b": "suspended",
                                "machine-c": "suspended"})
        run = self.runner(fake)
        run.tick(now=100 * 60)
        self.assertEqual(fake.calls, [("resume", "machine-b")])
        # Keeper "crashes"; a new process recovers from disk state.
        fake.states["machine-b"] = "running"
        run2 = self.runner(fake)
        self.assertEqual(run2._handover_active["phase"], "WAIT_PROVIDER")
        r = run2.tick(now=100 * 60 + 30)
        self.assertEqual(r["handover"]["phase"], "COMPLETE")
        # Resume was not re-issued after recovery.
        self.assertEqual(fake.calls.count(("resume", "machine-b")), 1)
        self.assertEqual(r["serving"], "machine-b")

    def test_dynamic_prewarm_widens_from_startup_samples(self):
        fake = DelayedPlatform({"machine-a": "running",
                                "machine-b": "suspended",
                                "machine-c": "suspended"})
        run = self.runner(fake)
        run._record_startup_sample("machine-b", 600.0)
        self.assertAlmostEqual(run.dynamic_prewarm_minutes("machine-b"),
                               11.0)  # (600+60)/60, above static 5
        # 11 minutes before handover (94m) already triggers resume.
        run.tick(now=94 * 60)
        self.assertIn(("resume", "machine-b"), fake.calls)

    def test_weakest_node_cap_plans_rotation(self):
        c = handover_cfg()
        c["machines"][2]["provider"]["run_cap_minutes"] = 90
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake, c)
        self.assertEqual(run.eff, 75.0)  # min(120,120,90) - pad 15


class TestHandoverMandatoryFixes(unittest.TestCase):
    """Review must-fixes 1-9: FAILED protection, per-phase candidate
    death rollback, ready-gated cover/entry, unknown-state relevance
    + phase deadlines, exclusion last-resort, continuous-run due,
    reload + fence re-checks, terminal derivation, disk-first."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.entries = []
        self.ready = {"machine-a": True, "machine-b": True,
                      "machine-c": True}

    def runner(self, fake, c=None, state_dir=None, entry_push=None):
        return KeeperRunner(
            c or handover_cfg(), fake,
            state_dir=state_dir or self.tmp.name,
            execute=True, clock=lambda: 0.0,
            entry_push=entry_push or self.entries.append,
            ready_probe=lambda mid: self.ready.get(mid, False))

    def write_state(self, name, data, state_dir=None):
        Path(state_dir or self.tmp.name, name).write_text(json.dumps(data))

    # 1. FAILED: old machine protected from plain plan suspend.
    def test_failed_old_protected_from_plan_suspend_until_alternative(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "cooldown"})
        self.ready["machine-b"] = False
        run = self.runner(fake)
        run.tick(now=100 * 60)
        r = run.tick(now=100 * 60 + 121)  # app-ready timeout -> FAILED
        self.assertEqual(r["handover"]["phase"], "FAILED")
        # Rotation moved to b (running, not ready); plan wants to
        # suspend prev a, but a is the actual serving machine.
        r = run.tick(now=106 * 60)
        self.assertEqual((r["duty"], r["serving"]),
                         ("machine-b", "machine-a"))
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertEqual(self.entries[-1]["duty"], "machine-a")
        self.assertIs(self.entries[-1]["ready"], True)
        # Alternative candidate recovers: handover a->c completes,
        # only then is a suspended, after entry promoted c.
        fake.states["machine-c"] = "suspended"
        r = run.tick(now=107 * 60)
        self.assertEqual(r["serving"], "machine-c")
        self.assertEqual(fake.calls[-2:], [("resume", "machine-c"),
                                           ("suspend", "machine-a")])
        self.assertEqual((self.entries[-1]["duty"],
                          self.entries[-1]["ready"]),
                         ("machine-c", True))

    # 2. Candidate death / not-ready in SWITCH/VERIFY/DRAIN/SUSPEND_OLD.
    def test_candidate_death_each_switch_phase_rolls_back(self):
        # SWITCH_TRAFFIC: entry failed once, then candidate dies.
        with tempfile.TemporaryDirectory() as td:
            entries = []

            def boom(payload):
                entries.append(payload)
                if payload["duty"] == "machine-b":
                    raise RuntimeError("entry down")

            fake = FakePlatform({"machine-a": "running",
                                 "machine-b": "suspended",
                                 "machine-c": "suspended"})
            run = self.runner(fake, state_dir=td, entry_push=boom)
            r = run.tick(now=100 * 60)
            self.assertEqual(r["handover"]["phase"], "SWITCH_TRAFFIC")
            fake.states["machine-b"] = "cooldown"
            r = run.tick(now=100 * 60 + 30)
            self.assertEqual(r["handover"]["phase"], "FAILED")
            self.assertTrue(r["handover"]["node_fault"])
            self.assertEqual(r["serving"], "machine-a")
            self.assertNotIn(("suspend", "machine-a"), fake.calls)
            self.assertIn("machine-b", r["excluded_nodes"])
        # VERIFY_ENTRY: candidate stops being app-ready at switch.
        with tempfile.TemporaryDirectory() as td:
            entries = []

            def flip_ready(payload):
                entries.append(payload)
                if payload["duty"] == "machine-b":
                    self.ready["machine-b"] = False

            fake = FakePlatform({"machine-a": "running",
                                 "machine-b": "suspended",
                                 "machine-c": "suspended"})
            run = self.runner(fake, state_dir=td, entry_push=flip_ready)
            r = run.tick(now=100 * 60)
            # One failed probe at VERIFY is a jitter, not a death:
            # grace pending, no FAILED, no exclusion, old serving.
            self.assertEqual(r["handover"]["phase"], "VERIFY_ENTRY")
            self.assertNotIn("machine-b", r["excluded_nodes"])
            self.assertEqual(r["serving"], "machine-a")
            self.assertNotIn(("suspend", "machine-a"), fake.calls)
            # Still failing past the grace: rollback + fault-exit.
            r = run.tick(now=100 * 60 + 31)
            self.assertEqual(r["handover"]["phase"], "FAILED")
            self.assertTrue(r["handover"]["node_fault"])
            self.assertEqual(r["serving"], "machine-a")
            self.assertNotIn(("suspend", "machine-a"), fake.calls)
            self.assertEqual(entries[-1]["duty"], "machine-a")
            self.assertIs(entries[-1]["ready"], True)
            self.ready["machine-b"] = True
        # DRAIN_OLD: candidate dies while draining.
        with tempfile.TemporaryDirectory() as td:
            self.entries = []
            fake = FakePlatform({"machine-a": "running",
                                 "machine-b": "suspended",
                                 "machine-c": "suspended"})
            run = self.runner(fake, handover_cfg(drain_seconds=600),
                              state_dir=td)
            r = run.tick(now=100 * 60)
            self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
            self.assertEqual(r["serving"], "machine-b")
            fake.states["machine-b"] = "down"
            r = run.tick(now=101 * 60)
            self.assertEqual(r["handover"]["phase"], "FAILED")
            self.assertEqual(r["serving"], "machine-a")
            self.assertNotIn(("suspend", "machine-a"), fake.calls)
            self.assertEqual(self.entries[-1]["duty"], "machine-a")
            self.assertIs(self.entries[-1]["ready"], True)
        # SUSPEND_OLD: suspend attempt failed, then candidate
        # not-ready: no second suspend, rollback, fault-exit.
        class SuspendFailOnce(FakePlatform):
            def suspend(self, mid):
                self.calls.append(("suspend", mid))
                raise RuntimeError("suspend api down")

        with tempfile.TemporaryDirectory() as td:
            self.entries = []
            fake = SuspendFailOnce({"machine-a": "running",
                                    "machine-b": "suspended",
                                    "machine-c": "suspended"})
            run = self.runner(fake, state_dir=td)
            r = run.tick(now=100 * 60)
            self.assertEqual(r["handover"]["phase"], "SUSPEND_OLD")
            self.ready["machine-b"] = False
            r = run.tick(now=101 * 60)
            # First failed probe: grace pending, no rollback yet,
            # and crucially no second suspend of the old machine.
            self.assertEqual(r["handover"]["phase"], "SUSPEND_OLD")
            self.assertNotIn("machine-b", r["excluded_nodes"])
            self.assertEqual(fake.calls.count(("suspend", "machine-a")), 1)
            r = run.tick(now=101 * 60 + 31)  # continuous failure
            self.assertEqual(r["handover"]["phase"], "FAILED")
            self.assertTrue(r["handover"]["node_fault"])
            self.assertEqual(r["serving"], "machine-a")
            self.assertEqual(fake.calls.count(("suspend", "machine-a")), 1)
            self.assertEqual(fake.states["machine-a"], "running")
            self.assertEqual(self.entries[-1]["duty"], "machine-a")
            self.ready["machine-b"] = True

    # 3. Cover wake ready-gate, timeout alternative, entry ready flag.
    def test_cover_wake_not_serving_until_ready_then_timeout_alternative(self):
        fake = FakePlatform({"machine-a": "cooldown",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        self.ready["machine-b"] = False
        run = self.runner(fake)
        r = run.tick(now=0)  # emergency cover b woken, not app-ready
        self.assertEqual(fake.calls, [("resume", "machine-b")])
        self.assertEqual(r["serving"], "machine-a")  # not switched
        self.assertEqual(self.entries, [])  # entry not pointed at b
        r = run.tick(now=60)  # inside app-ready budget: wait, no c wake
        self.assertEqual(fake.calls, [("resume", "machine-b")])
        self.assertEqual(r["serving"], "machine-a")
        r = run.tick(now=121)  # b timed out: fault-exit, wake c
        self.assertIn("machine-b", r["excluded_nodes"])
        self.assertEqual(fake.calls[-1], ("resume", "machine-c"))
        self.assertEqual(r["serving"], "machine-c")
        self.assertEqual((self.entries[-1]["duty"],
                          self.entries[-1]["ready"]),
                         ("machine-c", True))

    def test_entry_ready_false_then_true_promotion_not_deduped(self):
        fake = FakePlatform({"machine-a": "suspended",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        self.ready["machine-a"] = False
        run = self.runner(fake)
        r = run.tick(now=0)  # cold start a, running but not ready
        self.assertEqual(r["serving"], "machine-a")
        self.assertEqual((self.entries[-1]["duty"],
                          self.entries[-1]["ready"]),
                         ("machine-a", False))
        self.ready["machine-a"] = True
        run.tick(now=60)
        self.assertEqual((self.entries[-1]["duty"],
                          self.entries[-1]["ready"]),
                         ("machine-a", True))

    # 4. Unknown unrelated machine; phase deadlines; no blind wake.
    def test_unknown_unrelated_machine_does_not_freeze_handover(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "unknown"})
        run = self.runner(fake)
        r = run.tick(now=100 * 60)
        self.assertFalse(r["api_ok"])  # c unknown, reported honestly
        self.assertEqual(r["handover"]["phase"], "COMPLETE")
        self.assertEqual(r["serving"], "machine-b")
        self.assertIn(("suspend", "machine-a"), fake.calls)

    def test_unknown_candidate_waits_then_deadline_faults_alternative(self):
        record = {"id": "h1", "from_id": "machine-a",
                  "to_id": "machine-b", "phase": "PREPARE",
                  "shift_index": 0, "created_at": 0, "updated_at": 0,
                  "phase_entered_at": 0, "history": []}
        self.write_state("handover-state.json",
                         {"active": record, "last": None})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "unknown",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=60)  # unknown candidate: wait, never blind-wake
        self.assertEqual(r["handover"]["phase"], "PREPARE")
        self.assertEqual(fake.calls, [])
        self.assertEqual(r["serving"], "machine-a")
        r = run.tick(now=121)  # phase deadline: fault-exit b, keep a
        self.assertEqual(r["handover"]["phase"], "FAILED")
        self.assertTrue(r["handover"]["node_fault"])
        self.assertEqual(r["serving"], "machine-a")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        r = run.tick(now=122)  # alternative c takes over
        self.assertEqual(r["serving"], "machine-c")
        self.assertIn(("resume", "machine-c"), fake.calls)

    def test_unknown_candidate_in_suspend_old_never_suspends_old(self):
        record = {"id": "h2", "from_id": "machine-a",
                  "to_id": "machine-b", "phase": "SUSPEND_OLD",
                  "shift_index": 0, "created_at": 0, "updated_at": 0,
                  "phase_entered_at": 0, "switch_started_at": 0,
                  "verified_at": 0, "suspend_started_at": 0,
                  "entry_switched": True,
                  "entry_channels": {"callback": True}, "history": []}
        self.write_state("handover-state.json",
                         {"active": record, "last": None})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "unknown",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=60)
        self.assertEqual(r["handover"]["phase"], "SUSPEND_OLD")
        self.assertEqual(fake.calls, [])  # old NOT suspended
        r = run.tick(now=121)  # deadline: rollback to a, fault-exit b
        self.assertEqual(r["handover"]["phase"], "FAILED")
        self.assertEqual(r["serving"], "machine-a")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertEqual(self.entries[-1]["duty"], "machine-a")
        self.assertIs(self.entries[-1]["ready"], True)

    # 5. Exclusion-aware emergency cover + last resort.
    def test_excluded_cover_skipped_for_healthy_and_last_resort(self):
        self.write_state("node-health.json", {"nodes": {
            "machine-b": {"excluded_until": 100000,
                          "last_failure_at": 0, "failures": 1}}})
        fake = FakePlatform({"machine-a": "cooldown",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=0)  # healthy c, not excluded b
        self.assertEqual(fake.calls, [("resume", "machine-c")])
        self.assertEqual(r["serving"], "machine-c")
        # No healthy alternative: exclusion degrades to priority.
        with tempfile.TemporaryDirectory() as td:
            self.entries = []
            self.write_state("node-health.json", {"nodes": {
                "machine-b": {"excluded_until": 100000,
                              "last_failure_at": 0, "failures": 1}}},
                state_dir=td)
            fake = FakePlatform({"machine-a": "cooldown",
                                 "machine-b": "suspended",
                                 "machine-c": "cooldown"})
            run = self.runner(fake, state_dir=td)
            r = run.tick(now=0)
            self.assertEqual(fake.calls, [("resume", "machine-b")])
            self.assertEqual(r["serving"], "machine-b")
            self.assertNotIn("machine-b", r["excluded_nodes"])

    # 6. Continuous-run due: cover / early-started duty / plan PAD.
    def test_cover_hands_over_by_continuous_run_not_full_rotation(self):
        fake = FakePlatform({"machine-a": "cooldown",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=0)  # cover b serving from t=0
        self.assertEqual(r["serving"], "machine-b")
        # b run=100m = cap120-pad15-prewarm5: due b->c even though
        # rotation duty is still a and b's own shift has not begun.
        r = run.tick(now=100 * 60)
        self.assertEqual(r["duty"], "machine-a")
        self.assertEqual(r["serving"], "machine-c")
        self.assertEqual(fake.calls, [("resume", "machine-b"),
                                      ("resume", "machine-c"),
                                      ("suspend", "machine-b")])

    def test_early_started_duty_hands_over_by_run_and_plan_pad(self):
        # Duty a started 30m before the anchor: at 70m into the
        # shift its run is 100m, so handover is due well before the
        # rotation prewarm window (35m still to go).
        self.write_state("duty-state.json",
                         {"running_since": {"machine-a": 1800}})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        c = handover_cfg()
        c["rotation"] = {"anchor_epoch": 3600}
        run = self.runner(fake, c)
        r = run.tick(now=3600 + 70 * 60)
        self.assertGreater(r["minutes_until_handover"], 5)
        self.assertEqual(r["serving"], "machine-b")
        self.assertIn(("resume", "machine-b"), fake.calls)
        # Legacy plan receives run_minutes/run_cap: PAD wake fires.
        with tempfile.TemporaryDirectory() as td:
            self.write_state("duty-state.json",
                             {"running_since": {"machine-a": 2400}},
                             state_dir=td)
            fake = FakePlatform({"machine-a": "running",
                                 "machine-b": "suspended",
                                 "machine-c": "suspended"})
            legacy = cfg()
            legacy["rotation"] = {"anchor_epoch": 3600}
            run = KeeperRunner(legacy, fake, state_dir=td, execute=True,
                               clock=lambda: 0.0,
                               entry_push=self.entries.append)
            r = run.tick(now=3600 + 90 * 60)  # run 110m >= cap120-pad15
            self.assertTrue(any("pad_early_handover" in p
                                for p in r["plan"]), r["plan"])
            self.assertIn(("resume", "machine-b"), fake.calls)

    # 7. Reload inside tick lock + fence re-checks before writes.
    def test_tick_reloads_persisted_handover_state(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        # Another keeper persisted a DRAIN_OLD handover after this
        # process started; the tick must act on disk truth.
        record = {"id": "h3", "from_id": "machine-a",
                  "to_id": "machine-b", "phase": "DRAIN_OLD",
                  "shift_index": 0, "created_at": 0, "updated_at": 0,
                  "phase_entered_at": 0, "switch_started_at": 0,
                  "verified_at": 0, "entry_switched": True,
                  "entry_channels": {"callback": True}, "history": []}
        self.write_state("handover-state.json",
                         {"active": record, "last": None})
        r = run.tick(now=60)
        self.assertEqual(r["handover"]["phase"], "COMPLETE")
        self.assertEqual(r["serving"], "machine-b")
        self.assertIn(("suspend", "machine-a"), fake.calls)

    def test_fence_lost_mid_handover_stops_writes_no_suspend(self):
        entries = []
        holder = {}

        def steal_fence(payload):
            entries.append(payload)
            if payload["duty"] == "machine-b":
                holder["run"].arbiter.issue("keeper-two")

        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake, entry_push=steal_fence)
        holder["run"] = run
        r = run.tick(now=100 * 60)
        self.assertIn("handover:fenced", r["executed"])
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertEqual(fake.states["machine-a"], "running")
        disk = json.loads(
            Path(self.tmp.name, "handover-state.json").read_text())
        self.assertEqual(disk["active"]["phase"], "SWITCH_TRAFFIC")
        # Direct perform guard: stale token cannot resume either.
        from runtime import _FenceLost
        run._active_token = r["fence"]
        with self.assertRaises(_FenceLost):
            run._perform("machine-c", "resume")
        self.assertNotIn(("resume", "machine-c"), fake.calls)
        run._active_token = None

    # 8. Terminal derivation after crash (cover/exclusion/rollback).
    def test_complete_terminal_derives_cover_and_clears_exclusion(self):
        last = {"id": "h4", "from_id": "machine-a", "to_id": "machine-b",
                "phase": "COMPLETE", "shift_index": 0, "created_at": 0,
                "finished_at": 100, "verified_at": 90,
                "entry_switched": True,
                "entry_channels": {"callback": True},
                "cover_after": {"machine_id": "machine-b",
                                "kind": "prewarm",
                                "reason": "handover_complete",
                                "rotation_duty": "machine-a",
                                "shift_index": 0, "since": 100},
                "history": []}
        self.write_state("handover-state.json",
                         {"active": None, "last": last})
        self.write_state("node-health.json", {"nodes": {
            "machine-b": {"excluded_until": 100000,
                          "last_failure_at": 0, "failures": 1}}})
        # serving-state.json deliberately absent (crash window).
        fake = FakePlatform({"machine-a": "suspended",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=120)
        self.assertEqual(r["serving"], "machine-b")
        self.assertEqual(self.entries[-1]["duty"], "machine-b")
        self.assertNotIn("machine-b", r["excluded_nodes"])

    def test_failed_terminal_derives_exclusion_and_entry_rollback(self):
        last = {"id": "h5", "from_id": "machine-a", "to_id": "machine-b",
                "phase": "FAILED", "shift_index": 0, "created_at": 0,
                "finished_at": 100, "node_fault": True,
                "error": "candidate died", "entry_switched": True,
                "entry_channels": {"callback": True}, "history": []}
        self.write_state("handover-state.json",
                         {"active": None, "last": last})
        # node-health.json deliberately absent (crash window).
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        self.ready["machine-b"] = False
        run = self.runner(fake)
        self.assertIn("machine-b", run.excluded_nodes(120))
        r = run.tick(now=120)
        # Entry rolled back to a first, then alternative c serves.
        self.assertEqual((self.entries[0]["duty"],
                          self.entries[0]["ready"]),
                         ("machine-a", True))
        self.assertEqual(r["serving"], "machine-c")
        self.assertIn("machine-b", r["excluded_nodes"])

    # 9. Disk-first: save failures roll back, old phase retained.
    def test_failed_save_failure_keeps_old_phase_and_serving(self):
        import runtime as rt
        from unittest import mock
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        self.ready["machine-b"] = False
        run = self.runner(fake)
        run.tick(now=100 * 60)  # WAIT_APP_READY
        original = rt._atomic_write_json

        def fail_failed(path, payload):
            if path.name == "handover-state.json" and isinstance(
                    payload, dict) and (payload.get("last") or {}).get(
                        "phase") == "FAILED":
                raise OSError("disk full")
            return original(path, payload)

        with mock.patch.object(rt, "_atomic_write_json", fail_failed):
            r = run.tick(now=106 * 60)  # duty b, app timeout, FAILED save fails
        self.assertIn("handover:save_failed", r["executed"])
        self.assertEqual(r["serving"], "machine-a")  # never unready b
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertEqual(run._handover_active["phase"], "WAIT_APP_READY")
        disk = json.loads(
            Path(self.tmp.name, "handover-state.json").read_text())
        self.assertEqual(disk["active"]["phase"], "WAIT_APP_READY")
        self.assertIsNone(disk["last"])

    def test_transition_save_failure_old_phase_then_recovers(self):
        import runtime as rt
        from unittest import mock
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        original = rt._atomic_write_json

        def fail_verify(path, payload):
            if path.name == "handover-state.json" and isinstance(
                    payload, dict) and (payload.get("active") or {}).get(
                        "phase") == "VERIFY_ENTRY":
                raise OSError("disk full")
            return original(path, payload)

        with mock.patch.object(rt, "_atomic_write_json", fail_verify):
            r = run.tick(now=100 * 60)
        self.assertEqual(r["handover"]["phase"], "SWITCH_TRAFFIC")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertEqual(r["serving"], "machine-a")
        r = run.tick(now=100 * 60 + 30)  # save works again: completes
        self.assertEqual(r["handover"]["phase"], "COMPLETE")
        self.assertEqual(r["serving"], "machine-b")

    def test_cover_save_failure_rolls_back_memory_and_retries(self):
        import runtime as rt
        from unittest import mock
        fake = FakePlatform({"machine-a": "cooldown",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0,
                           entry_push=self.entries.append)
        original = rt._atomic_write_json

        def fail_cover(path, payload):
            if path.name == "serving-state.json":
                raise OSError("disk full")
            return original(path, payload)

        with mock.patch.object(rt, "_atomic_write_json", fail_cover):
            r = run.tick(now=0)
        self.assertEqual(r["serving"], "machine-b")
        self.assertIsNone(run._cover)  # memory rolled back with disk
        self.assertTrue(run._cover_dirty)
        r = run.tick(now=60)  # retry persists the cover
        self.assertEqual(r["serving"], "machine-b")
        self.assertEqual(run._cover["machine_id"], "machine-b")
        self.assertFalse(run._cover_dirty)


    def test_failed_entry_verified_lifts_protection(self):
        last = {"id": "h6", "from_id": "machine-a", "to_id": "machine-b",
                "phase": "FAILED", "shift_index": 1, "created_at": 0,
                "finished_at": 100, "node_fault": False,
                "error": "drain failed", "verified_at": 90,
                "entry_switched": True,
                "entry_channels": {"callback": True}, "history": []}
        self.write_state("handover-state.json",
                         {"active": None, "last": last})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=120 * 60)  # duty b ready+verified: a may go
        self.assertEqual(r["serving"], "machine-b")
        self.assertIn(("suspend", "machine-a"), fake.calls)

    def test_excluded_candidate_last_resort_handover_at_pad_line(self):
        self.write_state("duty-state.json",
                         {"running_since": {"machine-a": 1800}})
        self.write_state("node-health.json", {"nodes": {
            "machine-b": {"excluded_until": 100000,
                          "last_failure_at": 0, "failures": 1}}})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "cooldown"})
        c = handover_cfg()
        c["rotation"] = {"anchor_epoch": 3600}
        run = self.runner(fake, c)
        r = run.tick(now=3600 + 75 * 60)  # a run 105m = cap-pad
        self.assertEqual(r["serving"], "machine-b")
        self.assertIn(("resume", "machine-b"), fake.calls)

    def test_terminal_save_failures_derive_and_recover(self):
        import runtime as rt
        from unittest import mock
        # Node-health save fails during FAILED: exclusion derives
        # from the terminal record, incl. after restart.
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        self.ready["machine-b"] = False
        run = self.runner(fake)
        run.tick(now=100 * 60)
        original = rt._atomic_write_json

        def fail_node_health(path, payload):
            if path.name == "node-health.json":
                raise OSError("disk full")
            return original(path, payload)

        with mock.patch.object(rt, "_atomic_write_json",
                               fail_node_health):
            r = run.tick(now=100 * 60 + 121)
        self.assertEqual(r["handover"]["phase"], "FAILED")
        self.assertIn("machine-b", r["excluded_nodes"])
        run2 = self.runner(fake)
        self.assertIn("machine-b", run2.excluded_nodes(100 * 60 + 121))
        # COMPLETE save fails: old phase retained, retry completes.
        with tempfile.TemporaryDirectory() as td:
            self.entries = []
            self.ready["machine-b"] = True
            fake = FakePlatform({"machine-a": "running",
                                 "machine-b": "suspended",
                                 "machine-c": "suspended"})
            run = self.runner(fake, state_dir=td)

            def fail_complete(path, payload):
                if path.name == "handover-state.json" and isinstance(
                        payload, dict) and (payload.get("last") or {}
                                            ).get("phase") == "COMPLETE":
                    raise OSError("disk full")
                return original(path, payload)

            with mock.patch.object(rt, "_atomic_write_json",
                                   fail_complete):
                r = run.tick(now=100 * 60)
            self.assertEqual(r["handover"]["phase"], "SUSPEND_OLD")
            r = run.tick(now=100 * 60 + 30)
            self.assertEqual(r["handover"]["phase"], "COMPLETE")
            self.assertEqual(r["serving"], "machine-b")

    def test_entry_bookkeeping_save_failure_repushes(self):
        import runtime as rt
        from unittest import mock
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0,
                           entry_push=self.entries.append)
        original = rt._atomic_write_json

        def fail_entry_state(path, payload):
            if path.name == "entry-state.json":
                raise OSError("disk full")
            return original(path, payload)

        with mock.patch.object(rt, "_atomic_write_json",
                               fail_entry_state):
            run.tick(now=0)
        self.assertEqual(len(self.entries), 1)
        run.tick(now=60)  # bookkeeping never landed: re-push, then dedupe
        self.assertEqual(len(self.entries), 2)
        run.tick(now=120)
        self.assertEqual(len(self.entries), 2)


class TestStateMachineReviewFixes(unittest.TestCase):
    """State-machine re-review must-fixes: single-probe jitter vs
    continuous failure, exclusion vs healthy due candidate, FAILED
    rollback serving, last-resort urgent threshold."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.entries = []
        self.ready = {"machine-a": True, "machine-b": True,
                      "machine-c": True}

    def runner(self, fake, c=None, state_dir=None):
        return KeeperRunner(
            c or handover_cfg(), fake,
            state_dir=state_dir or self.tmp.name,
            execute=True, clock=lambda: 0.0,
            entry_push=self.entries.append,
            ready_probe=lambda mid: self.ready.get(mid, False))

    def write_state(self, name, data, state_dir=None):
        Path(state_dir or self.tmp.name, name).write_text(json.dumps(data))

    # 1a. Long-serving a, ONE failed /readyz: no resume b, no
    # exclusion, no entry switch; recovery does not jump back
    # (it never left).  Continuous failure past the timeout does
    # fault-exit a and wake the cover.
    def test_single_probe_failure_long_serving_then_continuous(self):
        self.write_state("duty-state.json",
                         {"running_since": {"machine-a": 0}})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=50 * 60)
        self.assertEqual(r["serving"], "machine-a")
        self.ready["machine-a"] = False  # single jitter
        r = run.tick(now=51 * 60)
        self.assertEqual(fake.calls, [])  # b NOT resumed
        self.assertEqual(r["serving"], "machine-a")
        self.assertEqual(r["excluded_nodes"], {})  # a NOT excluded
        self.assertTrue(all(e["duty"] == "machine-a"
                            for e in self.entries))  # entry not switched
        self.ready["machine-a"] = True  # recovery: no jump anywhere
        r = run.tick(now=52 * 60)
        self.assertEqual(fake.calls, [])
        self.assertEqual(r["serving"], "machine-a")
        self.assertEqual((self.entries[-1]["duty"],
                          self.entries[-1]["ready"]),
                         ("machine-a", True))
        # Continuous failure: streak starts at 53m; at exactly the
        # 120s timeout it has not timed out yet, past it it has.
        self.ready["machine-a"] = False
        for minute in (53, 54, 55):
            r = run.tick(now=minute * 60)
            self.assertEqual(fake.calls, [], minute)
            self.assertEqual(r["serving"], "machine-a")
            self.assertNotIn("machine-a", r["excluded_nodes"])
        run = self.runner(fake)  # restart: streak persists on disk
        r = run.tick(now=56 * 60)  # 180s continuous > 120s timeout
        self.assertEqual(fake.calls, [("resume", "machine-b")])
        self.assertEqual(r["serving"], "machine-b")
        self.assertIn("machine-a", r["excluded_nodes"])
        self.assertEqual(self.entries[-1]["duty"], "machine-b")

    # 1b. SWITCH/DRAIN candidate jitter does not kill the handover;
    # continuous failure past the grace rolls back + excludes.
    def test_switch_and_drain_jitter_grace_then_continuous_rollback(self):
        def record(phase, **extra):
            base = {"id": "h-jitter", "from_id": "machine-a",
                    "to_id": "machine-b", "phase": phase,
                    "shift_index": 0, "created_at": 0, "updated_at": 0,
                    "phase_entered_at": 0, "switch_started_at": 0,
                    "history": []}
            base.update(extra)
            return base

        # SWITCH_TRAFFIC jitter, then recovery completes.
        self.write_state("handover-state.json", {
            "active": record("SWITCH_TRAFFIC", entry_switched=False),
            "last": None})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        self.ready["machine-b"] = False
        run = self.runner(fake)
        r = run.tick(now=60)
        self.assertEqual(r["handover"]["phase"], "SWITCH_TRAFFIC")
        self.assertEqual(r["serving"], "machine-a")
        self.assertEqual(fake.calls, [])
        self.assertNotIn("machine-b", r["excluded_nodes"])
        self.ready["machine-b"] = True
        r = run.tick(now=90)
        self.assertEqual(r["handover"]["phase"], "COMPLETE")
        self.assertEqual(r["serving"], "machine-b")
        self.assertEqual(fake.calls, [("suspend", "machine-a")])
        # SWITCH_TRAFFIC continuous failure: grace, then FAILED.
        with tempfile.TemporaryDirectory() as td:
            self.entries = []
            self.write_state("handover-state.json", {
                "active": record("SWITCH_TRAFFIC", entry_switched=False),
                "last": None}, state_dir=td)
            fake = FakePlatform({"machine-a": "running",
                                 "machine-b": "running",
                                 "machine-c": "suspended"})
            self.ready["machine-b"] = False
            run = self.runner(fake, state_dir=td)
            r = run.tick(now=60)
            self.assertEqual(r["handover"]["phase"], "SWITCH_TRAFFIC")
            r = run.tick(now=89)  # 29s continuous: still grace
            self.assertEqual(r["handover"]["phase"], "SWITCH_TRAFFIC")
            self.assertNotIn("machine-b", r["excluded_nodes"])
            run = self.runner(fake, state_dir=td)  # grace persists
            r = run.tick(now=90)  # 30s grace reached: rollback
            self.assertEqual(r["handover"]["phase"], "FAILED")
            self.assertIn("machine-b", r["excluded_nodes"])
            self.assertEqual(r["serving"], "machine-a")
            self.assertEqual(fake.calls, [])  # old never suspended
            self.assertEqual(self.entries[-1]["duty"], "machine-a")
        # DRAIN_OLD jitter, then recovery completes.
        with tempfile.TemporaryDirectory() as td:
            self.entries = []
            self.write_state("handover-state.json", {
                "active": record("DRAIN_OLD", verified_at=0,
                                 entry_switched=True,
                                 entry_channels={"callback": True}),
                "last": None}, state_dir=td)
            fake = FakePlatform({"machine-a": "running",
                                 "machine-b": "running",
                                 "machine-c": "suspended"})
            self.ready["machine-b"] = False
            run = self.runner(fake, state_dir=td)
            r = run.tick(now=60)
            self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
            # Old machine still ready, so it serves during the
            # grace; the handover itself is not killed.
            self.assertEqual(r["serving"], "machine-a")
            self.assertEqual(fake.calls, [])  # old not suspended
            self.assertNotIn("machine-b", r["excluded_nodes"])
            self.ready["machine-b"] = True
            r = run.tick(now=90)
            self.assertEqual(r["handover"]["phase"], "COMPLETE")
            self.assertEqual(r["serving"], "machine-b")
            self.assertEqual(fake.calls, [("suspend", "machine-a")])
        # DRAIN_OLD continuous failure rolls entry back to old.
        with tempfile.TemporaryDirectory() as td:
            self.entries = []
            self.write_state("handover-state.json", {
                "active": record("DRAIN_OLD", verified_at=0,
                                 entry_switched=True,
                                 entry_channels={"callback": True}),
                "last": None}, state_dir=td)
            fake = FakePlatform({"machine-a": "running",
                                 "machine-b": "running",
                                 "machine-c": "suspended"})
            self.ready["machine-b"] = False
            run = self.runner(fake, state_dir=td)
            r = run.tick(now=60)
            self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
            r = run.tick(now=90)
            self.assertEqual(r["handover"]["phase"], "FAILED")
            self.assertIn("machine-b", r["excluded_nodes"])
            self.assertEqual(r["serving"], "machine-a")
            self.assertEqual(fake.calls, [])
            self.assertEqual((self.entries[-1]["duty"],
                              self.entries[-1]["ready"]),
                             ("machine-a", True))
        self.ready["machine-b"] = True

    # 2. Excluded plan target + healthy due candidate: defer to
    # the state machine; never wake excluded b one tick and
    # healthy c the next.
    def test_excluded_target_defers_to_healthy_due_candidate(self):
        c = handover_cfg()
        c["machines"][0]["provider"]["app_ready_timeout_seconds"] = 30
        self.write_state("duty-state.json",
                         {"running_since": {"machine-a": 0}})
        self.write_state("node-health.json", {"nodes": {
            "machine-b": {"excluded_until": 100000,
                          "last_failure_at": 0, "failures": 1}}})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake, c)
        r = run.tick(now=98 * 60)  # a ready, c not due yet
        self.assertEqual(fake.calls, [])
        self.assertEqual(r["serving"], "machine-a")
        self.ready["machine-a"] = False
        r = run.tick(now=99 * 60)  # streak starts; c still not due
        self.assertEqual(fake.calls, [])
        self.assertEqual(r["serving"], "machine-a")
        # 100m: a continuous failure past 30s, rotation prewarm
        # window, plan target b is excluded, healthy c is due.
        r = run.tick(now=100 * 60)
        self.assertEqual([call for call in fake.calls
                          if call[0] == "resume"],
                         [("resume", "machine-c")])  # never b
        self.assertEqual(r["serving"], "machine-c")
        self.assertIn("machine-a", r["excluded_nodes"])
        self.assertIn("machine-b", r["excluded_nodes"])
        self.assertEqual(self.entries[-1]["duty"], "machine-c")
        calls = list(fake.calls)
        r = run.tick(now=101 * 60)  # no second wake next tick
        self.assertEqual(fake.calls, calls)
        self.assertEqual(r["serving"], "machine-c")

    # 3. FAILED + entry rolled back: candidate recovering ready
    # does not flip serving back; old keeps serving, unsuspended.
    def test_failed_rollback_candidate_recovery_keeps_old_serving(self):
        last = {"id": "h-rollback", "from_id": "machine-a",
                "to_id": "machine-b", "phase": "FAILED",
                "shift_index": 1, "created_at": 0, "finished_at": 100,
                "node_fault": False, "error": "drain failed",
                "verified_at": 90, "entry_switched": True,
                "entry_channels": {"callback": True},
                "entry_rolled_back": True, "history": []}
        self.write_state("handover-state.json",
                         {"active": None, "last": last})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "cooldown"})
        self.ready["machine-b"] = False
        run = self.runner(fake)
        states = dict(fake.states)
        self.ready["machine-b"] = True
        self.assertFalse(run._failed_entry_verified(last, states))
        self.assertTrue(run._failed_entry_verified(
            dict(last, entry_rolled_back=False), states))
        self.ready["machine-b"] = False
        r = run.tick(now=106 * 60)  # duty b, candidate not ready
        self.assertEqual(r["serving"], "machine-a")
        self.assertEqual(fake.calls, [])
        self.ready["machine-b"] = True  # candidate recovers
        r = run.tick(now=111 * 60)  # plan would suspend prev a
        self.assertEqual(r["serving"], "machine-a")  # no flip to b
        self.assertEqual(fake.calls, [])  # a not suspended
        self.assertTrue(all(e["duty"] == "machine-a"
                            for e in self.entries))

    # 4. Last-resort urgent threshold includes the candidate's
    # dynamic prewarm, for excluded and avoided candidates alike:
    # a slow starter wakes at cap-pad-prewarm, not at the PAD line.
    def test_last_resort_slow_candidate_wakes_at_due_threshold(self):
        # Excluded slow candidate b (dynamic prewarm 11m):
        # threshold run = 120 - 15 - 11 = 94m.
        c = handover_cfg()
        c["rotation"] = {"anchor_epoch": 3600}
        self.write_state("duty-state.json",
                         {"running_since": {"machine-a": 1800}})
        self.write_state("node-health.json", {"nodes": {
            "machine-b": {"excluded_until": 100000,
                          "last_failure_at": 0, "failures": 1}}})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "cooldown"})
        run = self.runner(fake, c)
        run._record_startup_sample("machine-b", 600.0)
        self.assertAlmostEqual(run.dynamic_prewarm_minutes("machine-b"),
                               11.0)
        r = run.tick(now=3600 + 63 * 60)  # a run 93m: not yet due
        self.assertEqual(fake.calls, [])
        self.assertEqual(r["serving"], "machine-a")
        r = run.tick(now=3600 + 64 * 60)  # a run 94m: due threshold
        self.assertIn(("resume", "machine-b"), fake.calls)
        self.assertEqual(r["serving"], "machine-b")
        self.assertIn(("suspend", "machine-a"), fake.calls)
        # Avoided slow candidate (entry failure this shift, same
        # threshold; retry is not deferred to the PAD line).
        with tempfile.TemporaryDirectory() as td:
            self.entries = []
            self.write_state("duty-state.json",
                             {"running_since": {"machine-a": 1800}},
                             state_dir=td)
            last = {"id": "h-avoid", "from_id": "machine-a",
                    "to_id": "machine-b", "phase": "FAILED",
                    "shift_index": 0, "created_at": 0,
                    "finished_at": 100, "node_fault": False,
                    "error": "entry switch failed",
                    "entry_switched": False, "history": []}
            self.write_state("handover-state.json",
                             {"active": None, "last": last},
                             state_dir=td)
            fake = FakePlatform({"machine-a": "running",
                                 "machine-b": "suspended",
                                 "machine-c": "cooldown"})
            run = self.runner(fake, c, state_dir=td)
            run._record_startup_sample("machine-b", 600.0)
            r = run.tick(now=3600 + 63 * 60)
            self.assertEqual(fake.calls, [])
            self.assertEqual(r["serving"], "machine-a")
            r = run.tick(now=3600 + 64 * 60)
            self.assertIn(("resume", "machine-b"), fake.calls)
            self.assertEqual(r["serving"], "machine-b")



class TestFinalRoundStateMachineFixes(unittest.TestCase):
    """Final-round fixes: no second cover wake beside an active
    handover, SWITCH crash-window entry rollback, verified
    candidates exempt from the overall deadline, legacy entry
    retire gating, future-timestamp clamp, destination-change
    drain clock."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.entries = []
        self.ready = {"machine-a": True, "machine-b": True,
                      "machine-c": True}

    def runner(self, fake, c=None, state_dir=None, entry_push=None):
        return KeeperRunner(
            c or handover_cfg(), fake,
            state_dir=state_dir or self.tmp.name,
            execute=True, clock=lambda: 0.0,
            entry_push=entry_push or self.entries.append,
            ready_probe=lambda mid: self.ready.get(mid, False))

    def write_state(self, name, data, state_dir=None):
        Path(state_dir or self.tmp.name, name).write_text(
            json.dumps(data))

    def active_record(self, phase, **over):
        record = {"id": "h-final", "from_id": "machine-a",
                  "to_id": "machine-b", "phase": phase,
                  "shift_index": 0, "created_at": 5900,
                  "updated_at": 5950, "phase_entered_at": 5950,
                  "history": []}
        record.update(over)
        return record

    # 1. Active handover: fallback/substitution/plan wakes defer.
    def test_wait_provider_serving_down_no_fallback_cover(self):
        self.write_state("handover-state.json", {
            "active": self.active_record(
                "WAIT_PROVIDER", resume_started_at=5950),
            "last": None})
        fake = FakePlatform({"machine-a": "down",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=6000)  # duty down, candidate still coming
        self.assertEqual(fake.calls, [])  # c NOT woken beside b
        self.assertEqual(r["handover"]["phase"], "WAIT_PROVIDER")
        # Candidate lands: handover completes, still no c wake.
        fake.states["machine-b"] = "running"
        r = run.tick(now=6030)
        self.assertEqual(r["handover"]["phase"], "COMPLETE")
        self.assertEqual(r["serving"], "machine-b")
        self.assertNotIn(("resume", "machine-c"), fake.calls)

    def test_wait_provider_serving_timeout_no_fallback_cover(self):
        self.write_state("handover-state.json", {
            "active": self.active_record(
                "WAIT_PROVIDER", resume_started_at=5950),
            "last": None})
        self.write_state("duty-state.json", {
            "running_since": {"machine-a": 5000},
            "not_ready_since": {"machine-a": 5800}})
        self.ready["machine-a"] = False  # serving timed out (>120s)
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=6000)
        self.assertEqual(fake.calls, [])  # no fallback c wake
        self.assertEqual(r["handover"]["phase"], "WAIT_PROVIDER")
        self.assertNotIn("machine-a", r["excluded_nodes"])
        fake.states["machine-b"] = "running"
        r = run.tick(now=6030)
        self.assertEqual(r["handover"]["phase"], "COMPLETE")
        self.assertEqual(fake.calls, [("suspend", "machine-a")])
        self.assertEqual(r["serving"], "machine-b")

    def test_switch_candidate_ready_no_fallback_cover(self):
        self.write_state("handover-state.json", {
            "active": self.active_record(
                "SWITCH_TRAFFIC", switch_started_at=5950),
            "last": None})
        self.write_state("duty-state.json", {
            "running_since": {"machine-a": 5000},
            "not_ready_since": {"machine-a": 5800}})
        self.ready["machine-a"] = False  # serving timed out
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",  # candidate ready
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=6000)
        # Switch lands on the ready candidate; c never woken.
        self.assertEqual(fake.calls, [("suspend", "machine-a")])
        self.assertEqual(r["handover"]["phase"], "COMPLETE")
        self.assertEqual((self.entries[-1]["duty"],
                          self.entries[-1]["ready"]),
                         ("machine-b", True))

    def test_active_handover_defers_substitution_and_pending(self):
        # Substitution branch: an excluded plan target must not be
        # substituted with a healthy cover beside the handover.
        self.write_state("handover-state.json", {
            "active": self.active_record(
                "WAIT_PROVIDER", resume_started_at=5950),
            "last": None})
        self.write_state("node-health.json", {"nodes": {
            "machine-c": {"excluded_until": 100000,
                          "last_failure_at": 0, "failures": 1}}})
        fake = FakePlatform({"machine-a": "down",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        from keeper import KeeperDecision
        kept = run._filter_plan_writes(
            run.slot(6000), dict(fake.states), 6000, "machine-a",
            None, [KeeperDecision(
                "resume", "machine-c", "duty_unavailable_cover")])
        self.assertEqual(kept, [])
        # Pending-intent replay of a cover wake is discarded, not
        # replayed beside the active handover.
        with tempfile.TemporaryDirectory() as td:
            self.write_state("handover-state.json", {
                "active": self.active_record(
                    "WAIT_PROVIDER", resume_started_at=5950),
                "last": None}, state_dir=td)
            self.write_state("keeper.json", {
                "heartbeats": {}, "executed_ticks": {}, "tick_seq": 1,
                "pending_intent": {
                    "tick_id": "tick-crashed-cover", "seq": 1,
                    "actions": [["resume", "machine-c",
                                 "duty_unavailable_cover"]],
                    "at": 5950},
                "retired_boots": {}}, state_dir=td)
            fake = FakePlatform({"machine-a": "down",
                                 "machine-b": "suspended",
                                 "machine-c": "suspended"})
            run = self.runner(fake, state_dir=td)
            r = run.tick(now=6000)
            self.assertEqual(r["pending_discarded"],
                             "tick-crashed-cover")
            self.assertEqual(fake.calls, [])
            self.assertEqual(r["handover"]["phase"], "WAIT_PROVIDER")

    def test_active_candidate_known_bad_defers_then_fallback(self):
        # No exception for a known-bad candidate: the handover
        # terminates this tick, fallback cover fires the next --
        # one tick of delay, never two wakes in flight.
        self.write_state("handover-state.json", {
            "active": self.active_record(
                "WAIT_PROVIDER", resume_started_at=5950),
            "last": None})
        fake = FakePlatform({"machine-a": "down",
                             "machine-b": "down",  # candidate bad
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=6000)
        self.assertEqual(r["handover"]["phase"], "FAILED")
        self.assertEqual(fake.calls, [])
        r = run.tick(now=6030)
        self.assertEqual(fake.calls, [("resume", "machine-c")])
        self.assertEqual(r["serving"], "machine-c")

    # 2. SWITCH entry push landed, crash before recording it,
    #    candidate then dies: entry must roll back.
    def test_switch_crash_window_candidate_death_rolls_back(self):
        self.write_state("handover-state.json", {
            "active": self.active_record(
                "SWITCH_TRAFFIC", switch_started_at=5950),
            "last": None})  # no entry_switched / entry_channels
        # The push DID land at the entry layer before the crash.
        self.entries.append({"duty": "machine-b", "ready": True})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "cooldown",  # candidate died
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=6000)
        self.assertEqual(r["handover"]["phase"], "FAILED")
        self.assertTrue(r["handover"]["node_fault"])
        self.assertTrue(r["handover"]["entry_rolled_back"])
        self.assertEqual((self.entries[-1]["duty"],
                          self.entries[-1]["ready"]),
                         ("machine-a", True))
        self.assertEqual(r["serving"], "machine-a")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertNotIn(("resume", "machine-c"), fake.calls)

    def test_failed_switch_started_derives_force_rollback(self):
        # Terminal derivation from switch_started_at alone, and
        # the force rollback is not swallowed by entry dedup even
        # though bookkeeping already claims the old machine.
        import hashlib
        last = {"id": "h-crash", "from_id": "machine-a",
                "to_id": "machine-b", "phase": "FAILED",
                "shift_index": 0, "created_at": 0,
                "switch_started_at": 50, "finished_at": 100,
                "node_fault": False, "error": "candidate died",
                "history": []}  # entry_switched never recorded
        self.write_state("handover-state.json",
                         {"active": None, "last": last})
        dest = hashlib.sha256(b"callback").hexdigest()[:16]
        self.write_state("entry-state.json", {"callback": {
            "key": ["machine-a", 1, 0, dest, True],
            "at": 50, "since": 50}})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "down",
                             "machine-c": "cooldown"})
        run = self.runner(fake)
        self.assertTrue(run._entry_rollback_needed)
        r = run.tick(now=120)
        self.assertEqual((self.entries[0]["duty"],
                          self.entries[0]["ready"]),
                         ("machine-a", True))  # force push landed
        self.assertTrue(r["handover"]["entry_rolled_back"])
        self.assertEqual(r["serving"], "machine-a")
        self.assertEqual(fake.calls, [])

    # 3. Overall deadline vs verified candidate / node_fault.
    def test_drain_old_past_overall_deadline_completes(self):
        # Keeper down across the overall deadline (created 0,
        # overall ~630s) with a verified candidate in DRAIN_OLD:
        # resume and complete, never fault-exit the candidate.
        record = {"id": "h-drain", "from_id": "machine-a",
                  "to_id": "machine-b", "phase": "DRAIN_OLD",
                  "shift_index": 0, "created_at": 0, "updated_at": 0,
                  "phase_entered_at": 0, "switch_started_at": 0,
                  "verified_at": 0, "entry_switched": True,
                  "entry_channels": {"callback": True}, "history": []}
        self.write_state("handover-state.json",
                         {"active": record, "last": None})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake, handover_cfg(drain_seconds=30))
        r = run.tick(now=1000)
        # No entry-state survived, so the current destination's
        # switch age is unknown: gate pushes ready:true first and
        # waits a fresh drain (non-terminal, old not suspended),
        # even past the overall deadline.
        self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
        self.assertEqual((self.entries[-1]["duty"],
                          self.entries[-1]["ready"]),
                         ("machine-b", True))
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        r = run.tick(now=1030)
        self.assertEqual(r["handover"]["phase"], "COMPLETE")
        self.assertEqual(r["serving"], "machine-b")
        self.assertNotIn("machine-b", r["excluded_nodes"])
        self.assertEqual(fake.calls.count(("suspend", "machine-a")), 1)
        # VERIFY_ENTRY with every channel successful is likewise
        # exempt: it verifies and completes after the outage.
        with tempfile.TemporaryDirectory() as td:
            self.entries = []
            record = dict(record, phase="VERIFY_ENTRY")
            del record["verified_at"]
            self.write_state("handover-state.json",
                             {"active": record, "last": None},
                             state_dir=td)
            fake = FakePlatform({"machine-a": "running",
                                 "machine-b": "running",
                                 "machine-c": "suspended"})
            run = self.runner(fake, state_dir=td)
            r = run.tick(now=1000)
            self.assertEqual(r["handover"]["phase"], "COMPLETE")
            self.assertNotIn("machine-b", r["excluded_nodes"])

    def test_drain_old_candidate_truly_dead_past_overall(self):
        record = {"id": "h-drain-dead", "from_id": "machine-a",
                  "to_id": "machine-b", "phase": "DRAIN_OLD",
                  "shift_index": 0, "created_at": 0, "updated_at": 0,
                  "phase_entered_at": 0, "switch_started_at": 0,
                  "verified_at": 0, "entry_switched": True,
                  "entry_channels": {"callback": True}, "history": []}
        self.write_state("handover-state.json",
                         {"active": record, "last": None})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "down",  # truly dead
                             "machine-c": "suspended"})
        run = self.runner(fake, handover_cfg(drain_seconds=30))
        r = run.tick(now=1000)  # past overall: candidate_bad decides
        self.assertEqual(r["handover"]["phase"], "FAILED")
        self.assertTrue(r["handover"]["node_fault"])
        self.assertIn("machine-b", r["excluded_nodes"])
        self.assertEqual((self.entries[-1]["duty"],
                          self.entries[-1]["ready"]),
                         ("machine-a", True))
        self.assertNotIn(("suspend", "machine-a"), fake.calls)

    def test_switch_overall_timeout_is_not_node_fault(self):
        record = {"id": "h-switch", "from_id": "machine-a",
                  "to_id": "machine-b", "phase": "SWITCH_TRAFFIC",
                  "shift_index": 0, "created_at": 0, "updated_at": 0,
                  "phase_entered_at": 0, "switch_started_at": 0,
                  "entry_switched": False,
                  "entry_channels": {"callback": False},
                  "history": []}
        self.write_state("handover-state.json",
                         {"active": record, "last": None})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",  # candidate fine
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=1000)  # overall + phase deadline exceeded
        self.assertEqual(r["handover"]["phase"], "FAILED")
        # Entry-layer failure, aligned with the phase deadline:
        # not the node's fault, candidate not excluded.
        self.assertFalse(r["handover"]["node_fault"])
        self.assertNotIn("machine-b", r["excluded_nodes"])
        self.assertEqual(self.entries[-1]["duty"], "machine-a")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)

    # 4. Legacy entry retire gating + preflight.
    def test_legacy_entry_no_probe_never_retires_old(self):
        entries = []
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0,
                           entry_push=entries.append)  # no probe
        r = run.tick(now=110 * 60)  # b duty, a prev, both running
        self.assertEqual(r["serving"], "machine-b")
        self.assertNotIn("ready", entries[-1])  # pending at entry
        run.tick(now=120 * 60)  # drain since push long elapsed
        # Entry may still have a as current: a must not be retired.
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertEqual(fake.states["machine-a"], "running")
        # Shadow preview must not promise the retire either.
        with tempfile.TemporaryDirectory() as td:
            shadow = KeeperRunner(
                cfg(), FakePlatform({"machine-a": "running",
                                     "machine-b": "running",
                                     "machine-c": "suspended"}),
                state_dir=td, execute=False, clock=lambda: 0.0,
                entry_push=lambda payload: None)
            r = shadow.tick(now=120 * 60)
            self.assertFalse(any(p.startswith("suspend:")
                                 for p in r["plan"]), r["plan"])

    def test_legacy_entry_with_probe_retires_after_promotion(self):
        with tempfile.TemporaryDirectory() as td:
            entries = []
            fake = FakePlatform({"machine-a": "running",
                                 "machine-b": "running",
                                 "machine-c": "suspended"})
            run = KeeperRunner(cfg(), fake, state_dir=td,
                               execute=True, clock=lambda: 0.0,
                               entry_push=entries.append,
                               ready_probe=lambda mid: True)
            run.tick(now=110 * 60)
            self.assertIs(entries[-1]["ready"], True)
            self.assertNotIn(("suspend", "machine-a"), fake.calls)
            run.tick(now=116 * 60)  # promotion + drain elapsed
            self.assertIn(("suspend", "machine-a"), fake.calls)

    def test_preflight_legacy_entry_without_probe(self):
        import keeper_main
        import os
        import time as _time
        from unittest import mock
        env = {"ACCOUNT_A_API_BASE": "https://api-a.provider.internal",
               "ACCOUNT_A_API_KEY": "key-a-0123456789",
               "ACCOUNT_A_MACHINE_ID": "machine-a",
               "ACCOUNT_B_API_BASE": "https://api-b.provider.internal",
               "ACCOUNT_B_API_KEY": "key-b-0123456789",
               "ACCOUNT_B_MACHINE_ID": "machine-b",
               "CLOUD_C_API_BASE": "https://api-c.provider.internal",
               "CLOUD_C_API_KEY": "key-c-0123456789"}
        c = handover_cfg()
        c["rotation"] = {"anchor_epoch": int(_time.time())}
        c["handover"] = {"enabled": False}
        c["entry"] = {"target_file": "/tmp/entry.json"}
        for m in c["machines"]:
            m.pop("base_url", None)  # no ready probe anywhere
        with mock.patch.dict(os.environ, env, clear=True):
            errors, _ = keeper_main.preflight(c, execute=True)
            self.assertTrue(any("handover.enabled" in e
                                and "ready probe" in e
                                for e in errors), errors)
            # Shadow / --check: strong warning, not an error.
            errors, warnings = keeper_main.preflight(c)
            self.assertFalse(any("ready probe" in e for e in errors))
            self.assertTrue(any("ready probe" in w
                                for w in warnings), warnings)
            errors, warnings = keeper_main.preflight(
                c, execute=True, check=True)
            self.assertFalse(any("ready probe" in e for e in errors))
            self.assertTrue(any("ready probe" in w
                                for w in warnings), warnings)
            # Legacy with NO entry channel: unaffected.
            c["entry"] = {}
            errors, warnings = keeper_main.preflight(c, execute=True)
            self.assertEqual(errors, [])
            self.assertFalse(any("ready probe" in w
                                 for w in warnings), warnings)
            # Legacy entry WITH a ready probe: fine.
            c["entry"] = {"target_file": "/tmp/entry.json"}
            for m in c["machines"]:
                m["base_url"] = f"https://{m['id']}.provider.internal"
            errors, _ = keeper_main.preflight(c, execute=True)
            self.assertEqual(errors, [])

    # Cheap fixes: future clamp + destination-change drain.
    def test_future_duty_timestamps_clamped_to_now(self):
        self.write_state("duty-state.json", {
            "running_since": {"machine-a": 9999},
            "not_ready_since": {"machine-a": 9999,
                                "machine-b": 9999},
            "last_suspend_at": {"machine-c": 9999}})
        self.ready["machine-a"] = False
        self.ready["machine-b"] = False
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        run.tick(now=0)
        self.assertEqual(run._running_since["machine-a"], 0)
        # Duty a's future streak clamps to now; resting b (next
        # duty, far outside its prewarm window) is not probed
        # (A11) and its unobserved streak is cleared, not kept.
        self.assertEqual(run._not_ready_since["machine-a"], 0)
        self.assertNotIn("machine-b", run._not_ready_since)
        self.assertEqual(run._last_suspend_at["machine-c"], 0)
        self.assertIn("machine-c", run._recently_suspended_ids(0))
        disk = json.loads(
            Path(self.tmp.name, "duty-state.json").read_text())
        self.assertTrue(all(at <= 0 for times in disk.values()
                            for at in times.values()), disk)

    def test_entry_destination_change_restarts_drain_clock(self):
        posts = []

        def webhook_runner(url):
            c = cfg()
            c["entry"] = {"webhook_url": url, "token_env": ""}
            return KeeperRunner(
                c, FakePlatform({"machine-a": "running",
                                 "machine-b": "suspended",
                                 "machine-c": "suspended"}),
                state_dir=self.tmp.name, execute=True,
                clock=lambda: 0.0,
                entry_post=lambda u, b, s: posts.append((u, b)) or 200,
                ready_probe=lambda mid: True)

        run = webhook_runner("https://entry.provider.internal/hook")
        run.tick(now=0)
        self.assertEqual(
            run._entry_switch_age_minutes("machine-a", 3600), 60.0)
        # Destination changed: the old push switched the OLD
        # destination; drain for the new one has not started.
        run2 = webhook_runner("https://entry2.provider.internal/hook")
        self.assertIsNone(
            run2._entry_switch_age_minutes("machine-a", 3800))
        run2.tick(now=3800)
        self.assertEqual(len(posts), 2)
        self.assertEqual(
            run2._entry_switch_age_minutes("machine-a", 3800), 0.0)
        self.assertEqual(
            run2._entry_switch_age_minutes("machine-a", 4100), 5.0)

class TestPreflightAndMixedBuild(unittest.TestCase):
    def _env(self):
        return {
            "ACCOUNT_A_API_BASE": "https://api-a.provider.internal",
            "ACCOUNT_A_API_KEY": "key-a-0123456789",
            "ACCOUNT_A_MACHINE_ID": "machine-a",
            "ACCOUNT_B_API_BASE": "https://api-b.provider.internal",
            "ACCOUNT_B_API_KEY": "key-b-0123456789",
            "ACCOUNT_B_MACHINE_ID": "machine-b",
            "CLOUD_C_API_BASE": "https://api-c.provider.internal",
            "CLOUD_C_API_KEY": "key-c-0123456789",
        }

    def test_preflight_ok_placeholder_clock_mapping(self):
        import keeper_main
        import os
        import time as _time
        from unittest import mock
        c = handover_cfg()
        c["rotation"] = {"anchor_epoch": int(_time.time())}
        with mock.patch.dict(os.environ, self._env(), clear=True):
            errors, _ = keeper_main.preflight(c, execute=True)
            self.assertEqual(errors, [])
            # Placeholder secret blocks startup.
            with mock.patch.dict(os.environ,
                                 {"CLOUD_C_API_KEY": "replace-me"}):
                errors, _ = keeper_main.preflight(c, execute=True)
            self.assertTrue(any("CLOUD_C_API_KEY" in e for e in errors))
            # Env mapping naming another machine blocks startup.
            with mock.patch.dict(
                    os.environ, {"ACCOUNT_A_MACHINE_ID": "machine-x"}):
                errors, _ = keeper_main.preflight(c, execute=True)
            self.assertTrue(any("does not name" in e for e in errors))
            # Future anchor = clock/config wrong.
            c2 = handover_cfg()
            c2["rotation"] = {"anchor_epoch": int(_time.time()) + 86400}
            errors, _ = keeper_main.preflight(c2, execute=True)
            self.assertTrue(any("future" in e for e in errors))

    def test_build_adapter_mixed_registry(self):
        import keeper_main
        import os
        from unittest import mock
        from provider_registry import ProviderRegistry
        with mock.patch.dict(os.environ, self._env(), clear=True):
            adapter = keeper_main.build_adapter(handover_cfg())
        self.assertIsInstance(adapter, ProviderRegistry)
        self.assertEqual(adapter.provider_type("machine-a"), "instabox")
        self.assertEqual(adapter.provider_type("machine-c"), "generic_http")
        self.assertEqual(adapter.spec("machine-c").ready_timeout_seconds,
                         600)

    def test_generic_pcfg_legacy_registry_shared_normalise(self):
        # Legacy (platform-only) and registry (per-machine
        # provider) pcfg share one filter/normalise step:
        # common spec keys never reach the adapter as unknown
        # keys, timeout/credential-env have ONE source with
        # spec precedence, and no auth alias/empty-header
        # residue survives beside the resolved value.
        import keeper_main
        import os
        from unittest import mock
        paths = {"state": "/m/{machine_id}",
                 "resume": "/m/{machine_id}/resume",
                 "suspend": "/m/{machine_id}/suspend",
                 "start": "/m/{machine_id}/start"}
        common = {"ready_path": "/readyz", "ready_expect": "ok",
                  "app_ready_required": True,
                  "ready_timeout_seconds": 600,
                  "app_ready_timeout_seconds": 600,
                  "poll_interval_seconds": 5,
                  "run_cap_minutes": 120, "cooldown_minutes": 60}
        state_map = {"RUNNING": "running", "PAUSED": "suspended",
                     "COOLING": "cooldown", "STOPPED": "down"}
        env = dict(self._env(),
                   PLATFORM_API_KEY="key-0123456789abcdef",
                   OLD_KEY="old-0123456789abcdef")
        # Legacy: every common key + every timeout/auth alias
        # spelling at once.  api_timeout_seconds (9) beats
        # timeout_seconds (7), timeout (5) and keeper (11);
        # api_key_env beats auth_env; empty auth_header falls
        # back to the adapter default, not an invalid header.
        legacy = {
            "platform": {"type": "generic_http",
                         "base_url":
                             "https://api.provider.internal",
                         "auth_env": "OLD_KEY",
                         "secret_env": "OLD_KEY",
                         "api_key_env": "PLATFORM_API_KEY",
                         "auth_header": "", "timeout": 5,
                         "timeout_seconds": 7,
                         "api_timeout_seconds": 9,
                         "paths": dict(paths),
                         "state_map": dict(state_map), **common},
            "keeper": {"api_timeout_seconds": 11},
            "machines": [
                {"id": "machine-a", "role": "service"},
                {"id": "machine-b", "role": "service"}]}
        with mock.patch.dict(os.environ, env, clear=True):
            adapter = keeper_main.build_adapter(legacy)
        self.assertEqual(adapter._timeout, 9.0)
        self.assertEqual(adapter._auth_header, "Authorization")
        self.assertEqual(adapter._auth_prefix, "Bearer ")
        self.assertEqual(adapter._paths["get_state"],
                         "/m/{machine_id}")
        self.assertEqual(adapter._state_map["paused"], "suspended")
        self.assertEqual(adapter._allowed,
                         frozenset({"machine-a", "machine-b"}))
        # Legacy timeout precedence falls through each alias,
        # then keeper, then the spec default 10; credential
        # default is PLATFORM_API_KEY (validate_specs' name),
        # not the adapter's standalone PROVIDER_API_KEY.
        for over, want in (({"timeout_seconds": 7, "timeout": 5}, 7.0),
                           ({"timeout": 5}, 5.0), ({}, 11.0)):
            cfg = {"platform": {"type": "generic_http",
                                "base_url":
                                    "https://api.provider.internal",
                                "paths": dict(paths), **over},
                   "keeper": {"api_timeout_seconds": 11},
                   "machines": legacy["machines"]}
            with mock.patch.dict(os.environ, env, clear=True):
                self.assertEqual(
                    keeper_main.build_adapter(cfg)._timeout, want,
                    over)
        cfg = {"platform": {"type": "generic_http",
                            "base_url":
                                "https://api.provider.internal",
                            "paths": dict(paths)},
               "machines": legacy["machines"]}
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertEqual(
                keeper_main.build_adapter(cfg)._timeout, 10.0)
        # Registry: platform timeout/auth_env residue must not
        # shadow the machine's resolved spec values (adapter
        # timeout == spec timeout, one source), and a custom
        # auth_header with no prefix gets the bare-key default.
        reg = handover_cfg()
        reg["platform"] = {"type": "generic_http",
                           "auth_env": "OLD_KEY", "timeout": 5,
                           "paths": dict(paths), **common}
        reg["keeper"] = {"api_timeout_seconds": 11}
        machine_c = reg["machines"][2]["provider"]
        machine_c.update({"paths": dict(paths),
                          "api_timeout_seconds": 9,
                          "auth_header": "X-API-Key",
                          "base_url":
                              "https://api-c.provider.internal"})
        with mock.patch.dict(os.environ, env, clear=True):
            adapter = keeper_main.build_adapter(reg)
        client = adapter.clients["machine-c"]
        self.assertEqual(client._timeout, 9.0)
        self.assertEqual(
            client._timeout,
            adapter.spec("machine-c").api_timeout_seconds)
        self.assertEqual(client._auth_header, "X-API-Key")
        self.assertEqual(client._auth_prefix, "")
        self.assertEqual(client._base,
                         "https://api-c.provider.internal")
        # Truly unknown keys still fail closed in the adapter
        # on both paths (filtering is not a whitelist).
        bad = {"platform": {"type": "generic_http",
                            "base_url":
                                "https://api.provider.internal",
                            "paths": dict(paths), "timout": 5},
               "machines": legacy["machines"]}
        with mock.patch.dict(os.environ, env, clear=True):
            with self.assertRaises(Exception) as cm:
                keeper_main.build_adapter(bad)
        self.assertIn("timout", str(cm.exception))

    def test_declared_allowed_machine_ids_validated_in_pcfg(self):
        # A hand-written allowed_machine_ids is never silently
        # filtered away by _generic_pcfg and replaced with the
        # derived allowlist: contradictory declarations are
        # startup errors on legacy and registry paths alike
        # (duplicates / bare string / unhashable entries are
        # clean ValueError, not TypeError or a silent pass).
        import copy
        import keeper_main
        import os
        from unittest import mock
        paths = {"get_state": "/m/{machine_id}",
                 "resume": "/m/{machine_id}/resume",
                 "suspend": "/m/{machine_id}/suspend",
                 "start": "/m/{machine_id}/start"}
        env = dict(self._env(),
                   PLATFORM_API_KEY="platform-0123456789")
        legacy = {"platform": {"type": "generic_http",
                               "base_url":
                                   "https://api.provider.internal",
                               "paths": dict(paths)},
                  "machines": [
                      {"id": "machine-a", "role": "service"},
                      {"id": "machine-b", "role": "service"}]}
        # Legacy derived == fleet: exact agreement required
        # (order-free); anything else refuses.
        for declared in (["machine-a"],
                         ["machine-a", "machine-b", "machine-a"],
                         "machine-a", [["machine-a"], "machine-b"],
                         [123, "machine-b"], [], None,
                         ["machine-a", "machine-x"]):
            cfg = copy.deepcopy(legacy)
            cfg["platform"]["allowed_machine_ids"] = declared
            with self.subTest(declared=repr(declared)):
                with mock.patch.dict(os.environ, env, clear=True):
                    with self.assertRaises(ValueError):
                        keeper_main.build_adapter(cfg)
        cfg = copy.deepcopy(legacy)
        cfg["platform"]["allowed_machine_ids"] = [
            "machine-b", "machine-a"]
        with mock.patch.dict(os.environ, env, clear=True):
            adapter = keeper_main.build_adapter(cfg)
        self.assertEqual(adapter._allowed,
                         frozenset({"machine-a", "machine-b"}))
        # Registry: a platform fleet declaration is valid for
        # per-machine clients (narrowed to [mid], never
        # widened past the declaration)...
        reg = handover_cfg()
        reg["platform"] = {
            "allowed_machine_ids": ["machine-a", "machine-b",
                                    "machine-c"]}
        with mock.patch.dict(os.environ, env, clear=True):
            adapter = keeper_main.build_adapter(reg)
        self.assertEqual(
            adapter.clients["machine-c"]._allowed,
            frozenset({"machine-c"}))
        # ...but a declaration excluding the machine itself,
        # naming a non-fleet id, or duplicated refuses --
        # on the generic machine and on an instabox machine.
        for index, declared in (
                (2, ["machine-a"]),
                (2, ["machine-c", "machine-x"]),
                (2, ["machine-c", "machine-c"]),
                (0, ["machine-b"]),
                (0, "machine-a")):
            cfg = handover_cfg()
            cfg["machines"][index]["provider"][
                "allowed_machine_ids"] = declared
            with self.subTest(index=index,
                              declared=repr(declared)):
                with mock.patch.dict(os.environ, env, clear=True):
                    with self.assertRaises(ValueError):
                        keeper_main.build_adapter(cfg)

    def test_init_generates_handover_and_provider_blocks(self):
        import keeper_main
        with tempfile.TemporaryDirectory() as td:
            rc = keeper_main.main([
                "--init", "--config", f"{td}/config.json",
                "--env-file", f"{td}/.env", "--machines", "3",
                "--coordinator"])
            self.assertEqual(rc, 0)
            data = json.loads(Path(f"{td}/config.json").read_text())
            service = [m for m in data["machines"]
                       if m["role"] == "service"]
            self.assertEqual(len(service), 3)
            self.assertTrue(all("provider" in m for m in service))
            self.assertTrue(data["handover"]["enabled"])
            coord = [m for m in data["machines"]
                     if m["role"] == "coordinator"]
            self.assertEqual(len(coord), 1)


class TestClampGateInferenceEntryAt(unittest.TestCase):
    """State-machine 3 + partner 1: handover/node-health numeric
    validation + future clamp, destination change during
    DRAIN/SUSPEND, N>=4 entry-evidence cover inference, strictly
    monotonic entry at (real TargetStore acceptance)."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.entries = []
        self.ready = {"machine-a": True, "machine-b": True,
                      "machine-c": True, "machine-d": True}

    def runner(self, fake, c=None, state_dir=None, entry_push=None,
               **kw):
        return KeeperRunner(
            c or handover_cfg(), fake,
            state_dir=state_dir or self.tmp.name,
            execute=True, clock=lambda: 0.0,
            entry_push=entry_push if entry_push is not None
            else self.entries.append,
            ready_probe=lambda mid: self.ready.get(mid, False), **kw)

    def write_state(self, name, data, state_dir=None):
        Path(state_dir or self.tmp.name, name).write_text(
            json.dumps(data))

    def record(self, phase, **over):
        rec = {"id": "h-clamp", "from_id": "machine-a",
               "to_id": "machine-b", "phase": phase,
               "shift_index": 0, "created_at": 5900,
               "updated_at": 5950, "phase_entered_at": 5950,
               "history": []}
        rec.update(over)
        return rec

    # 1. Bad numeric values: clean corrupt error, no crash loop.
    def test_bad_handover_and_node_health_numbers_fail_closed(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        bad_records = [
            self.record("WAIT_PROVIDER", created_at="x"),
            self.record("WAIT_PROVIDER",
                        resume_started_at=float("inf")),
            self.record("DRAIN_OLD", verified_at=float("nan")),
            self.record("DRAIN_OLD", verified_at=-5),
            self.record("WAIT_PROVIDER", shift_index=1.5),
            self.record("DRAIN_OLD",
                        entry_channels={"callback": "yes"}),
            self.record("WAIT_PROVIDER",
                        history=[{"phase": "PREPARE", "at": "x"}]),
        ]
        for rec in bad_records:
            with tempfile.TemporaryDirectory() as td:
                self.write_state("handover-state.json",
                                 {"active": rec, "last": None},
                                 state_dir=td)
                with self.assertRaises(ValueError) as cm:
                    self.runner(fake, state_dir=td)
                self.assertIn("corrupt handover state", str(cm.exception))
        for health in ({"excluded_until": "x"},
                       {"excluded_until": float("inf")},
                       {"last_failure_at": -1},
                       {"failures": 1.5}):
            with tempfile.TemporaryDirectory() as td:
                self.write_state("node-health.json", {"nodes": {
                    "machine-b": health}}, state_dir=td)
                with self.assertRaises(ValueError) as cm:
                    self.runner(fake, state_dir=td)
                self.assertIn("corrupt node-health state",
                              str(cm.exception))
        # Shadow does not crash on the same corrupt record.
        with tempfile.TemporaryDirectory() as td:
            self.write_state("handover-state.json", {
                "active": self.record("WAIT_PROVIDER",
                                      created_at="x"),
                "last": None}, state_dir=td)
            shadow = KeeperRunner(
                handover_cfg(), fake, state_dir=td, execute=False,
                clock=lambda: 0.0, entry_push=self.entries.append,
                ready_probe=lambda mid: True)
            r = shadow.tick(now=6000)
            self.assertEqual(r["serving"], "machine-a")
            self.assertEqual(fake.calls, [])

    def test_wait_provider_future_timestamps_clamped_persisted(self):
        self.write_state("handover-state.json", {
            "active": self.record(
                "WAIT_PROVIDER", created_at=999999,
                updated_at=999999, phase_entered_at=999999,
                resume_started_at=999999,
                history=[{"phase": "WAIT_PROVIDER", "at": 999999}]),
            "last": None})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=6000)
        # Deadline runs from the clamp, not the future stamp:
        # still waiting at 6000, clamped values persisted.
        self.assertEqual(r["handover"]["phase"], "WAIT_PROVIDER")
        disk = json.loads(Path(
            self.tmp.name, "handover-state.json").read_text())
        self.assertEqual(disk["active"]["created_at"], 6000)
        self.assertEqual(disk["active"]["resume_started_at"], 6000)
        self.assertEqual(disk["active"]["history"][0]["at"], 6000)
        r = run.tick(now=6120)  # clamp + ready_timeout, not past it
        self.assertEqual(r["handover"]["phase"], "WAIT_PROVIDER")
        r = run.tick(now=6121)  # no infinite defer past the clamp
        self.assertEqual(r["handover"]["phase"], "FAILED")
        self.assertTrue(r["handover"]["node_fault"])
        self.assertNotIn(("suspend", "machine-a"), fake.calls)

    def test_drain_verified_future_clamped_drain_from_clamp(self):
        import hashlib
        dest = hashlib.sha256(b"callback").hexdigest()[:16]
        self.write_state("entry-state.json", {"callback": {
            "key": ["machine-b", 1, 0, dest, True],
            "at": 5950, "since": 5950}})
        self.write_state("handover-state.json", {
            "active": self.record(
                "DRAIN_OLD", switch_started_at=5950,
                verified_at=999999, entry_switched=True,
                entry_channels={"callback": True}),
            "last": None})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake, handover_cfg(drain_seconds=30))
        r = run.tick(now=6000)
        self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
        disk = json.loads(Path(
            self.tmp.name, "handover-state.json").read_text())
        self.assertEqual(disk["active"]["verified_at"], 6000)
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        r = run.tick(now=6029)
        self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
        r = run.tick(now=6030)  # drain from clamp elapses: completes
        self.assertEqual(r["handover"]["phase"], "COMPLETE")
        self.assertIn(("suspend", "machine-a"), fake.calls)

    def test_node_health_future_times_clamped_persisted(self):
        self.write_state("node-health.json", {"nodes": {
            "machine-b": {"excluded_until": 999999,
                          "last_failure_at": 999999,
                          "cleared_at": 999999, "failures": 1}}})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=0)
        # Event times clamp to now; excluded_until (legitimately
        # future) bounds to one exclusion window from now.
        self.assertEqual(r["excluded_nodes"], {"machine-b": 3600.0})
        disk = json.loads(Path(
            self.tmp.name, "node-health.json").read_text())
        health = disk["nodes"]["machine-b"]
        self.assertEqual(health["excluded_until"], 3600.0)
        self.assertEqual(health["last_failure_at"], 0)
        self.assertEqual(health["cleared_at"], 0)

    # 2. Destination changed / channel added during DRAIN/SUSPEND.
    def test_destination_change_during_drain_repushes_and_redrains(self):
        posts = []

        def webhook_runner(url):
            c = handover_cfg(drain_seconds=30)
            c["entry"] = {"webhook_url": url, "token_env": ""}
            return KeeperRunner(
                c, fake, state_dir=self.tmp.name, execute=True,
                clock=lambda: 0.0, entry_push=None,
                entry_post=lambda u, b, s: posts.append((u, dict(b)))
                or 200,
                ready_probe=lambda mid: True)

        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = webhook_runner("https://entry.provider.internal/hook")
        r = run.tick(now=6000)
        self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
        self.assertEqual(posts[-1][0],
                         "https://entry.provider.internal/hook")
        # Destination changes mid-drain: current destination has
        # no switch yet, so push ready:true there and re-drain;
        # the old machine must not suspend on the old switch.
        run2 = webhook_runner("https://entry2.provider.internal/hook")
        r = run2.tick(now=6010)
        self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
        self.assertEqual(posts[-1][0],
                         "https://entry2.provider.internal/hook")
        self.assertEqual((posts[-1][1]["duty"],
                          posts[-1][1]["ready"]),
                         ("machine-b", True))
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        r = run2.tick(now=6039)
        self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        r = run2.tick(now=6040)  # fresh drain elapsed
        self.assertEqual(r["handover"]["phase"], "COMPLETE")
        self.assertIn(("suspend", "machine-a"), fake.calls)

    def test_channel_added_during_drain_and_push_failure_nonterminal(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake, handover_cfg(drain_seconds=30))
        r = run.tick(now=6000)  # callback-only switch, DRAIN_OLD
        self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
        # A webhook channel is added mid-drain and its push fails:
        # non-terminal, old unsuspended, even past every deadline.
        posts = []
        c = handover_cfg(drain_seconds=30)
        c["entry"] = {"webhook_url":
                      "https://entry.provider.internal/hook",
                      "token_env": ""}
        run2 = KeeperRunner(
            c, fake, state_dir=self.tmp.name, execute=True,
            clock=lambda: 0.0, entry_push=self.entries.append,
            entry_post=lambda u, b, s: posts.append((u, dict(b))) or 500,
            ready_probe=lambda mid: True)
        r = run2.tick(now=6010)
        self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
        self.assertTrue(posts)  # new channel was pushed ready:true
        self.assertEqual((posts[-1][1]["duty"],
                          posts[-1][1]["ready"]),
                         ("machine-b", True))
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        r = run2.tick(now=7000)  # past overall: still not terminal
        self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        # Push recovers: switch lands, fresh drain, then complete.
        run3 = KeeperRunner(
            c, fake, state_dir=self.tmp.name, execute=True,
            clock=lambda: 0.0, entry_push=self.entries.append,
            entry_post=lambda u, b, s: posts.append((u, dict(b))) or 200,
            ready_probe=lambda mid: True)
        r = run3.tick(now=7010)
        self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
        r = run3.tick(now=7040)
        self.assertEqual(r["handover"]["phase"], "COMPLETE")
        self.assertIn(("suspend", "machine-a"), fake.calls)

    def test_destination_change_during_suspend_old_gates_suspend(self):
        import hashlib
        old_dest = hashlib.sha256(
            b"https://entry.provider.internal/hook").hexdigest()[:16]
        self.write_state("entry-state.json", {"webhook": {
            "key": ["machine-b", 1, 0, old_dest, True],
            "at": 5900, "since": 5900}})
        self.write_state("handover-state.json", {
            "active": self.record(
                "SUSPEND_OLD", created_at=5800, switch_started_at=5900,
                verified_at=5900, entry_switched=True,
                entry_channels={"webhook": True}),
            "last": None})
        posts = []
        c = handover_cfg(drain_seconds=30)
        c["entry"] = {"webhook_url":
                      "https://entry2.provider.internal/hook",
                      "token_env": ""}
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = KeeperRunner(
            c, fake, state_dir=self.tmp.name, execute=True,
            clock=lambda: 0.0, entry_push=None,
            entry_post=lambda u, b, s: posts.append((u, dict(b))) or 200,
            ready_probe=lambda mid: True)
        r = run.tick(now=6000)
        self.assertEqual(r["handover"]["phase"], "SUSPEND_OLD")
        self.assertEqual(posts[-1][0],
                         "https://entry2.provider.internal/hook")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        r = run.tick(now=6030)
        self.assertEqual(r["handover"]["phase"], "COMPLETE")
        self.assertIn(("suspend", "machine-a"), fake.calls)

    # 3. N>=4 cover inference from entry-state evidence.
    def cfg4(self):
        c = handover_cfg()
        import copy as _copy
        machine_d = _copy.deepcopy(c["machines"][1])
        machine_d.update({"id": "machine-d", "account": "D",
                          "base_url":
                          "https://machine-d.provider.internal"})
        machine_d["provider"].update({
            "api_base_env": "ACCOUNT_D_API_BASE",
            "api_key_env": "ACCOUNT_D_API_KEY"})
        c["machines"].append(machine_d)
        return c

    def test_n4_cover_inference_from_entry_evidence(self):
        import hashlib
        dest = hashlib.sha256(b"callback").hexdigest()[:16]

        def scenario(states, evidence, ready_over=None):
            with tempfile.TemporaryDirectory() as td:
                entries = []
                self.write_state("entry-state.json", {"callback": {
                    "key": [evidence, 1, 0, dest, True],
                    "at": 0, "since": 0}}, state_dir=td)
                ready = dict(self.ready)
                ready.update(ready_over or {})
                fake = FakePlatform(states)
                run = KeeperRunner(
                    self.cfg4(), fake, state_dir=td, execute=True,
                    clock=lambda: 0.0, entry_push=entries.append,
                    ready_probe=lambda mid: ready.get(mid, False))
                return run.tick(now=0), fake

        # Next b idle-running, cover c actually serving (entry
        # evidence): serving is c, not b and not down duty a.
        r, fake = scenario(
            {"machine-a": "down", "machine-b": "running",
             "machine-c": "running", "machine-d": "suspended"},
            "machine-c")
        self.assertEqual(r["serving"], "machine-c")
        self.assertEqual(fake.calls, [])
        # Next unavailable, two others running: evidence names d.
        r, fake = scenario(
            {"machine-a": "down", "machine-b": "cooldown",
             "machine-c": "running", "machine-d": "running"},
            "machine-d")
        self.assertEqual(r["serving"], "machine-d")
        # Evidence candidate not app-ready verified: never inferred
        # (Fail-Closed on the down duty rather than switching
        # serving to an unready machine).
        r, fake = scenario(
            {"machine-a": "down", "machine-b": "cooldown",
             "machine-c": "running", "machine-d": "running"},
            "machine-c", ready_over={"machine-c": False})
        self.assertEqual(r["serving"], "machine-a")

    # 4. Entry at strictly monotonic, real TargetStore acceptance.
    def target_store(self):
        import entry_proxy
        return entry_proxy.TargetStore({
            f"machine-{x}": f"https://machine-{x}.provider.internal"
            for x in "abc"})

    def test_same_tick_rollback_then_switch_accepted_by_target_store(self):
        last = {"id": "h-rb", "from_id": "machine-a",
                "to_id": "machine-b", "phase": "FAILED",
                "shift_index": 0, "created_at": 0,
                "switch_started_at": 50, "finished_at": 100,
                "node_fault": True, "error": "candidate died",
                "entry_switched": True,
                "entry_channels": {"callback": True}, "history": []}
        self.write_state("handover-state.json",
                         {"active": None, "last": last})
        store = self.target_store()
        offered = []

        def offer(payload):
            offered.append(dict(payload))
            store.offer(payload, now=120)

        self.ready["machine-b"] = False
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake, entry_push=offer)
        r = run.tick(now=120)  # rollback to a, then switch to c
        self.assertEqual([p["duty"] for p in offered],
                         ["machine-a", "machine-c"])
        self.assertLess(offered[0]["at"], offered[1]["at"])
        self.assertEqual(store.current(now=120).duty, "machine-c")
        self.assertEqual(r["serving"], "machine-c")

    def test_switch_failure_same_tick_rollback_accepted(self):
        self.write_state("handover-state.json", {
            "active": self.record(
                "SWITCH_TRAFFIC", created_at=0, updated_at=0,
                phase_entered_at=0, switch_started_at=0,
                entry_switched=False,
                entry_channels={"callback": False}),
            "last": None})
        store = self.target_store()
        offered = []

        def offer_then_fail(payload):
            offered.append(dict(payload))
            store.offer(payload, now=61)  # entry layer accepted it
            if payload["duty"] == "machine-b":
                raise RuntimeError("webhook 500 after accepting")

        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake, entry_push=offer_then_fail)
        r = run.tick(now=61)  # switch fails past deadline -> rollback
        self.assertEqual([p["duty"] for p in offered],
                         ["machine-b", "machine-a"])
        self.assertLess(offered[0]["at"], offered[1]["at"])
        self.assertEqual(store.current(now=61).duty, "machine-a")
        self.assertEqual(r["handover"]["phase"], "FAILED")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)

    def test_entry_at_monotonic_across_restart_dedup_refresh(self):
        entries = []
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0,
                           entry_push=entries.append)
        run.tick(now=100)
        run.tick(now=160)  # deduped: no push, no at allocated
        self.assertEqual([e["at"] for e in entries], [100])
        # Restart in the same second, duty changes to cover b:
        # at bumps past the persisted floor instead of reusing 100.
        fake2 = FakePlatform({"machine-a": "cooldown",
                              "machine-b": "running",
                              "machine-c": "suspended"})
        run2 = KeeperRunner(cfg(), fake2, state_dir=self.tmp.name,
                            execute=True, clock=lambda: 0.0,
                            entry_push=entries.append)
        r = run2.tick(now=100)
        self.assertEqual(r["serving"], "machine-b")
        self.assertEqual(entries[-1]["duty"], "machine-b")
        self.assertGreater(entries[-1]["at"], 100)
        run2.tick(now=160)  # deduped again
        self.assertEqual(len(entries), 2)
        run2.tick(now=3701)  # >1h refresh, fresh at
        self.assertEqual(entries[-1]["at"], 3701)
        ats = [e["at"] for e in entries]
        self.assertEqual(ats, sorted(ats))
        self.assertEqual(len(set(ats)), len(ats))

    def test_corrupt_entry_at_fail_closed_then_recovers(self):
        Path(self.tmp.name, "entry-at.json").write_text("{corrupt")
        entries = []
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0,
                           entry_push=entries.append)
        r = run.tick(now=0)  # push Fail-Closed, tick survives
        self.assertEqual(entries, [])
        self.assertEqual(r["serving"], "machine-a")
        Path(self.tmp.name, "entry-at.json").unlink()
        run.tick(now=60)  # repaired: push lands
        self.assertEqual([e["duty"] for e in entries], ["machine-a"])


class TestFutureEntryFloorOverflowFallback(unittest.TestCase):
    """State-machine 3 + partner 1, round 2: future entry-state
    since wedging DRAIN, future entry-at floor poisoning (fence
    bump recovery), huge-int OverflowError in the loaders / cover
    since, and the serving-switch-age fallback bypass."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.entries = []
        self.ready = {"machine-a": True, "machine-b": True,
                      "machine-c": True}

    def runner(self, fake, c=None, state_dir=None, entry_push=None,
               **kw):
        return KeeperRunner(
            c or handover_cfg(), fake,
            state_dir=state_dir or self.tmp.name,
            execute=True, clock=lambda: 0.0,
            entry_push=entry_push if entry_push is not None
            else self.entries.append,
            ready_probe=lambda mid: self.ready.get(mid, False), **kw)

    def write_state(self, name, data, state_dir=None):
        Path(state_dir or self.tmp.name, name).write_text(
            json.dumps(data))

    def record(self, phase, **over):
        rec = {"id": "h-future", "from_id": "machine-a",
               "to_id": "machine-b", "phase": phase,
               "shift_index": 0, "created_at": 5900,
               "updated_at": 5950, "phase_entered_at": 5950,
               "history": []}
        rec.update(over)
        return rec

    def dest(self, destination="callback"):
        import hashlib
        return hashlib.sha256(
            destination.encode("utf-8")).hexdigest()[:16]

    # 1. Future entry-state since: clamp on reload, drain from
    #    the clamp, then COMPLETE + suspend the old machine.
    def test_entry_state_future_since_clamped_drain_completes(self):
        self.write_state("entry-state.json", {"callback": {
            "key": ["machine-b", 1, 0, self.dest(), True],
            "at": 6100, "since": 6100, "payload_at": 6100}})
        self.write_state("serving-state.json", {
            "cover": None, "cover_cleared_at": 6100})
        self.write_state("handover-state.json", {
            "active": self.record(
                "DRAIN_OLD", switch_started_at=5950,
                verified_at=5950, entry_switched=True,
                entry_channels={"callback": True}),
            "last": None})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake, handover_cfg(drain_seconds=30))
        r = run.tick(now=6000)
        self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        # Clamped values persisted by the fence-holding tick.
        disk = json.loads(Path(
            self.tmp.name, "entry-state.json").read_text())
        self.assertEqual(
            (disk["callback"]["at"], disk["callback"]["since"],
             disk["callback"]["payload_at"]), (6000, 6000, 6000))
        serving = json.loads(Path(
            self.tmp.name, "serving-state.json").read_text())
        self.assertEqual(serving["cover_cleared_at"], 6000)
        r = run.tick(now=6029)  # drain from clamp not yet elapsed
        self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        r = run.tick(now=6030)  # clamp + drain: completes
        self.assertEqual(r["handover"]["phase"], "COMPLETE")
        self.assertIn(("suspend", "machine-a"), fake.calls)

    def test_same_target_future_since_not_preserved_on_push(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=6000)
        # Skew that bypassed the reload clamp (in-memory future
        # since): a same-target force push must restart since at
        # now, not carry the future value forward forever.
        run._entry_done = {"callback": {
            "key": ["machine-b", r["fence"], 0, self.dest(), True],
            "at": 6100.0, "since": 6100.0, "payload_at": 6100.0}}
        run._active_token = r["fence"]
        try:
            results = run._push_entry(
                run.slot(6000), r["fence"], dict(fake.states),
                "machine-b", 6000, force=True, ready=True)
        finally:
            run._active_token = None
        self.assertEqual(results, {"callback": True})
        self.assertEqual(self.entries[-1]["duty"], "machine-b")
        self.assertEqual(
            run._entry_done["callback"]["since"], 6000)

    # 2. Future entry-at floor: bump fence, reallocate at=now,
    #    real TargetStore accepts the cutover; old fence is stale.
    def target_store(self):
        import entry_proxy
        return entry_proxy.TargetStore({
            f"machine-{x}": f"https://machine-{x}.provider.internal"
            for x in "abc"})

    def test_clock_jump_forward_corrected_bump_fence_cutover(self):
        import entry_proxy
        store = self.target_store()
        offered, offer_now = [], [100000]

        def offer(payload):
            offered.append(dict(payload))
            store.offer(payload, now=offer_now[0])

        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(fake, entry_push=offer)
        r = run.tick(now=100000)  # clock jumped forward
        self.assertEqual((r["fence"], offered[-1]["at"]), (1, 100000))
        self.assertEqual(store.current(now=100000).duty, "machine-a")
        # Clock corrected; duty a is down, cover b must take over.
        fake.states.update({"machine-a": "cooldown",
                            "machine-b": "running"})
        offer_now[0] = 6000
        r = run.tick(now=6000)
        self.assertEqual(r["serving"], "machine-b")
        self.assertEqual(r["fence"], 2)  # bumped, not clamped
        self.assertEqual((offered[-1]["duty"],
                          offered[-1]["fence"]), ("machine-b", 2))
        self.assertAlmostEqual(offered[-1]["at"], 6000, delta=1)
        # The real entry layer accepts the cutover despite the
        # far-future (fence 1, at 100000) high-water mark...
        self.assertEqual(store.current(now=6000).duty, "machine-b")
        floor = json.loads(Path(
            self.tmp.name, "entry-at.json").read_text())
        self.assertAlmostEqual(floor["at"], 6000, delta=1)
        # ...and a delayed old-fence push is refused stale_fence.
        with self.assertRaises(entry_proxy.TargetRejected) as cm:
            store.offer({"duty": "machine-a", "next": "machine-b",
                         "fence": 1, "at": 6000, "ready": True},
                        now=6000)
        self.assertEqual(cm.exception.reason, "stale_fence")

    def test_future_entry_state_seed_also_bumps_fence(self):
        # No entry-at.json: the seed comes from entry-state
        # at/payload_at alone.  Same recovery must fire (the
        # reload clamp must not erase the evidence first).
        store = self.target_store()
        store.offer({"duty": "machine-a", "next": "machine-b",
                     "fence": 1, "at": 100000, "ready": True},
                    now=100000)
        offered = []

        def offer(payload):
            offered.append(dict(payload))
            store.offer(payload, now=6000)

        fake = FakePlatform({"machine-a": "cooldown",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake, entry_push=offer)
        self.write_state("entry-state.json", {"callback": {
            "key": ["machine-a", 1, 0, self.dest(), True],
            "at": 100000, "since": 100000, "payload_at": 100000}})
        self.assertFalse(Path(
            self.tmp.name, "entry-at.json").exists())
        r = run.tick(now=6000)
        self.assertEqual((r["serving"], r["fence"]),
                         ("machine-b", 2))
        self.assertEqual(store.current(now=6000).duty, "machine-b")
        self.assertAlmostEqual(offered[-1]["at"], 6000, delta=1)

    # 3. Huge integers: duty/entry/serving/startup loaders and
    #    cover since must not OverflowError.
    def test_huge_int_loaders_and_cover_since_do_not_crash(self):
        huge = 10 ** 400
        # duty-state loader
        with tempfile.TemporaryDirectory() as td:
            self.write_state("duty-state.json", {
                "running_since": {"machine-a": huge},
                "not_ready_since": {"machine-b": huge},
                "last_suspend_at": {"machine-c": huge}},
                state_dir=td)
            fake = FakePlatform({"machine-a": "running",
                                 "machine-b": "suspended",
                                 "machine-c": "suspended"})
            # A huge timestamp is corrupt duty-state now (not a
            # silently dropped record): shadow warns/ticks
            # read-only, execute refuses, file untouched.
            before = Path(td, "duty-state.json").read_bytes()
            with self.assertLogs("tribox.keeper",
                                 level="WARNING"):
                run = KeeperRunner(
                    handover_cfg(), fake, state_dir=td,
                    execute=False, clock=lambda: 0.0,
                    ready_probe=lambda mid: True)
                r = run.tick(now=0)
            self.assertEqual(r["serving"], "machine-a")
            self.assertIn("corrupt duty-state",
                          run._duty_state_error)
            self.assertEqual(run._running_since, {})
            self.assertEqual(run._not_ready_since, {})
            self.assertEqual(run._last_suspend_at, {})
            self.assertEqual(
                Path(td, "duty-state.json").read_bytes(), before)
            with self.assertRaises(ValueError):
                self.runner(fake, state_dir=td)  # execute=True
        # entry-state loader
        with tempfile.TemporaryDirectory() as td:
            entries = []
            self.write_state("entry-state.json", {"callback": {
                "key": ["machine-b", 1, 0, self.dest(), True],
                "at": huge, "since": huge, "payload_at": huge}},
                state_dir=td)
            fake = FakePlatform({"machine-a": "running",
                                 "machine-b": "suspended",
                                 "machine-c": "suspended"})
            run = self.runner(fake, state_dir=td,
                              entry_push=entries.append)
            r = run.tick(now=0)  # record dropped, push lands
            self.assertEqual(r["serving"], "machine-a")
            self.assertEqual(entries[-1]["duty"], "machine-a")
        # serving-state loader + cover since
        with tempfile.TemporaryDirectory() as td:
            self.write_state("serving-state.json", {
                "cover": {"machine_id": "machine-b",
                          "kind": "emergency",
                          "reason": "duty_unavailable_cover",
                          "rotation_duty": "machine-a",
                          "shift_index": 0, "since": huge},
                "cover_cleared_at": huge}, state_dir=td)
            fake = FakePlatform({"machine-a": "cooldown",
                                 "machine-b": "running",
                                 "machine-c": "suspended"})
            run = self.runner(fake, state_dir=td)
            r = run.tick(now=6000)
            self.assertEqual(r["serving"], "machine-b")
            disk = json.loads(Path(
                td, "serving-state.json").read_text())
            self.assertEqual(disk["cover"]["since"], 6000)
            self.assertEqual(disk["cover_cleared_at"], 0.0)
        # startup-stats loader
        with tempfile.TemporaryDirectory() as td:
            self.write_state("startup-stats.json", {"samples": {
                "machine-a": [huge],
                "machine-b": [huge, 60]}}, state_dir=td)
            fake = FakePlatform({"machine-a": "running",
                                 "machine-b": "suspended",
                                 "machine-c": "suspended"})
            run = self.runner(fake, state_dir=td)
            self.assertEqual(run._startup_samples,
                             {"machine-a": [],
                              "machine-b": [60.0]})
            r = run.tick(now=0)
            self.assertEqual(r["serving"], "machine-a")

    # 4. Serving-switch-age fallback must not bypass an
    #    unswitched entry layer.
    def complete_record(self):
        return self.record(
            "COMPLETE", shift_index=1, updated_at=6300,
            phase_entered_at=6300, switch_started_at=6000,
            verified_at=6000, finished_at=6300,
            entry_switched=True,
            entry_channels={"callback": True}, cover_after=None)

    def test_fallback_malformed_entry_config_never_retires(self):
        self.write_state("handover-state.json", {
            "active": None, "last": self.complete_record()})
        c = handover_cfg()
        c["entry"] = "bogus"  # malformed: destinations is None
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = KeeperRunner(c, fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0,
                           entry_push=None,
                           ready_probe=lambda mid: True)
        # Verified handover record must not substitute for an
        # entry switch that cannot even be described.
        self.assertIsNone(run._serving_switch_age_minutes(
            run.slot(6600), "machine-b", dict(fake.states), 6600))
        r = run.tick(now=6600)  # b duty, a prev, drain long past
        self.assertEqual(r["serving"], "machine-b")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertEqual(fake.states["machine-a"], "running")

    def test_fallback_channel_swap_residual_never_retires(self):
        # file -> webhook swap: a residual "file" record survives
        # but the current webhook destination never switched.
        # The verified record (old destination) must not retire a
        # before the webhook push lands and drains.
        self.write_state("handover-state.json", {
            "active": None, "last": self.complete_record()})
        self.write_state("entry-state.json", {"file": {
            "key": ["machine-b", 1, 1,
                    self.dest("/tmp/old-entry.json"), True],
            "at": 6000, "since": 6000, "payload_at": 6000}})
        posts = []
        c = handover_cfg()
        c["entry"] = {"webhook_url":
                      "https://entry.provider.internal/hook",
                      "token_env": ""}
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = KeeperRunner(
            c, fake, state_dir=self.tmp.name, execute=True,
            clock=lambda: 0.0, entry_push=None,
            entry_post=lambda u, b, s: posts.append((u, dict(b)))
            or 200,
            ready_probe=lambda mid: True)
        self.assertIsNone(run._serving_switch_age_minutes(
            run.slot(6600), "machine-b", dict(fake.states), 6600))
        r = run.tick(now=6600)
        self.assertEqual(r["serving"], "machine-b")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertEqual(fake.states["machine-a"], "running")
        # The webhook switch itself is pushed this tick.
        self.assertEqual((posts[-1][1]["duty"],
                          posts[-1][1]["ready"]),
                         ("machine-b", True))
        # Sanity: with destinations well-formed and NO residual
        # entry-state at all, the verified-record fallback still
        # applies (bookkeeping genuinely lost after the switch).
        with tempfile.TemporaryDirectory() as td:
            self.write_state("handover-state.json", {
                "active": None, "last": self.complete_record()},
                state_dir=td)
            run2 = self.runner(
                FakePlatform({"machine-a": "running",
                              "machine-b": "running",
                              "machine-c": "suspended"}),
                state_dir=td)
            self.assertEqual(run2._serving_switch_age_minutes(
                run2.slot(6600), "machine-b",
                {"machine-a": "running", "machine-b": "running",
                 "machine-c": "suspended"}, 6600), 5.0)

    # 5. Fallback channel-name mismatch: the record switched
    # only "file", the current channel is "callback" -- no
    # evidence the current destination ever switched, so no
    # fallback; push first, drain afresh, then retire.
    def test_fallback_channel_name_mismatch_pushes_and_redrains(self):
        record = self.complete_record()
        record["entry_channels"] = {"file": True}
        self.write_state("handover-state.json", {
            "active": None, "last": record})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        self.assertIsNone(run._serving_switch_age_minutes(
            run.slot(6600), "machine-b", dict(fake.states), 6600))
        r = run.tick(now=6600)
        self.assertEqual(r["serving"], "machine-b")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        # The current (callback) destination is pushed this tick.
        self.assertEqual((self.entries[-1]["duty"],
                          self.entries[-1]["ready"]),
                         ("machine-b", True))
        self.assertEqual(run._entry_switch_age_minutes(
            "machine-b", 6600), 0.0)
        r = run.tick(now=6900)  # fresh drain (5m) elapsed
        self.assertIn(("suspend", "machine-a"), fake.calls)
        # Subset the other way is fine: record switched callback
        # plus a since-removed file channel (even recorded False);
        # current names {callback} are a subset, all True.
        with tempfile.TemporaryDirectory() as td:
            record2 = self.complete_record()
            record2["entry_channels"] = {"callback": True,
                                         "file": False}
            self.write_state("handover-state.json", {
                "active": None, "last": record2}, state_dir=td)
            run2 = self.runner(
                FakePlatform({"machine-a": "running",
                              "machine-b": "running",
                              "machine-c": "suspended"}),
                state_dir=td)
            self.assertEqual(run2._serving_switch_age_minutes(
                run2.slot(6600), "machine-b",
                {"machine-a": "running", "machine-b": "running",
                 "machine-c": "suspended"}, 6600), 5.0)

    # 6. Present-but-corrupt / empty / all-invalid entry-state is
    # NOT "bookkeeping lost": no fallback, push + re-drain.
    def test_fallback_corrupt_empty_invalid_entry_state_redrains(self):
        variants = {
            "corrupt": "{corrupt",
            "empty": "{}",
            "all_invalid": json.dumps(
                {"callback": {"key": "bogus", "at": "x"}}),
            "non_object": json.dumps(["callback"]),
        }
        for name, content in variants.items():
            with self.subTest(variant=name), \
                    tempfile.TemporaryDirectory() as td:
                self.entries = []
                self.write_state("handover-state.json", {
                    "active": None, "last": self.complete_record()},
                    state_dir=td)
                Path(td, "entry-state.json").write_text(content)
                fake = FakePlatform({"machine-a": "running",
                                     "machine-b": "running",
                                     "machine-c": "suspended"})
                run = self.runner(fake, state_dir=td)
                self.assertIsNone(run._serving_switch_age_minutes(
                    run.slot(6600), "machine-b",
                    dict(fake.states), 6600))
                r = run.tick(now=6600)
                self.assertEqual(r["serving"], "machine-b")
                self.assertNotIn(("suspend", "machine-a"), fake.calls)
                self.assertEqual((self.entries[-1]["duty"],
                                  self.entries[-1]["ready"]),
                                 ("machine-b", True))
                self.assertEqual(run._entry_switch_age_minutes(
                    "machine-b", 6600), 0.0)
                run.tick(now=6900)  # re-drain elapsed: retire
                self.assertIn(("suspend", "machine-a"), fake.calls)

    # 7. Entry-at floor exactly at the future-skew boundary
    # (floor == now+300, and floor == now+300-0.001) must recover
    # instead of allocating a future at; a DRAIN_OLD file-channel
    # cutover still lands and completes after its fresh drain.
    def test_entry_at_boundary_drain_file_cutover_not_lost(self):
        for floor in (6300, 6299.999):
            with self.subTest(floor=floor), \
                    tempfile.TemporaryDirectory() as td:
                target = Path(td, "entry-target.json")
                c = handover_cfg(drain_seconds=30)
                c["entry"] = {"target_file": str(target)}
                self.write_state("handover-state.json", {
                    "active": self.record(
                        "DRAIN_OLD", switch_started_at=5950,
                        verified_at=5950, entry_switched=True,
                        entry_channels={"file": True}),
                    "last": None}, state_dir=td)
                self.write_state("entry-at.json", {"at": floor},
                                 state_dir=td)
                fake = FakePlatform({"machine-a": "running",
                                     "machine-b": "running",
                                     "machine-c": "suspended"})
                run = KeeperRunner(
                    c, fake, state_dir=td, execute=True,
                    clock=lambda: 0.0, entry_push=None,
                    ready_probe=lambda mid: True)
                r = run.tick(now=6000)
                self.assertEqual(r["fence"], 2)  # bumped, not clamped
                self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
                self.assertNotIn(("suspend", "machine-a"), fake.calls)
                payload = json.loads(target.read_text())
                self.assertEqual((payload["duty"], payload["ready"],
                                  payload["fence"]),
                                 ("machine-b", True, 2))
                # Reallocated at now (1ms monotonic bump), never
                # the future floor / beyond the entry skew.
                self.assertLessEqual(payload["at"], 6000.001)
                self.assertLess(payload["at"], floor)
                r = run.tick(now=6030)  # fresh drain elapsed
                self.assertEqual(r["handover"]["phase"], "COMPLETE")
                self.assertIn(("suspend", "machine-a"), fake.calls)
                payload = json.loads(target.read_text())
                self.assertEqual(payload["duty"], "machine-b")


class TestProbeScopeA11AndSeqCap(unittest.TestCase):
    """A11 probe scope at N=4 (resting running machines are
    never probed), per-tick probe cache consistency, and the
    seq counter cap."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.entries = []
        self.probes = []

    def cfg4(self):
        c = handover_cfg()
        c["machines"].append(
            {"id": "machine-d", "role": "service", "account": "D",
             "base_url": "https://machine-d.provider.internal",
             "provider": {"type": "instabox",
                          "api_base_env": "ACCOUNT_D_API_BASE",
                          "api_key_env": "ACCOUNT_D_API_KEY",
                          "ready_timeout_seconds": 120,
                          "app_ready_timeout_seconds": 120,
                          "poll_interval_seconds": 5,
                          "ready_path": "/readyz",
                          "run_cap_minutes": 120,
                          "cooldown_minutes": 60}})
        return c

    def runner4(self, fake, ready=None, state_dir=None):
        def probe(mid):
            self.probes.append(mid)
            return True if ready is None else ready.get(mid, False)
        return KeeperRunner(
            self.cfg4(), fake,
            state_dir=state_dir or self.tmp.name,
            execute=True, clock=lambda: 0.0,
            entry_push=self.entries.append, ready_probe=probe)

    def test_n4_resting_running_machines_never_probed(self):
        # Duty a serving; next b and resting c/d all running
        # (externally woken) far outside any prewarm window.
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "running",
                             "machine-d": "running"})
        run = self.runner4(fake)
        r = run.tick(now=0)
        self.assertEqual(r["serving"], "machine-a")
        self.assertEqual(self.probes, ["machine-a"])  # once, duty
        self.assertEqual(fake.calls, [])
        r = run.tick(now=60)
        self.assertEqual(self.probes, ["machine-a", "machine-a"])
        self.assertEqual(self.entries[-1]["duty"], "machine-a")
        self.assertIs(self.entries[-1]["ready"], True)

    def test_n4_prewarm_next_and_active_candidate_probed_rest_not(self):
        # Prewarm window: next b may be probed, resting c/d not.
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "running",
                             "machine-d": "running"})
        run = self.runner4(fake)
        run.tick(now=100 * 60)  # 5m to handover: prewarm window
        self.assertIn("machine-b", self.probes)
        self.assertNotIn("machine-c", self.probes)
        self.assertNotIn("machine-d", self.probes)
        # Active handover candidate c may be probed; resting
        # b/d (running) may not.
        with tempfile.TemporaryDirectory() as td:
            self.probes = []
            self.entries = []
            Path(td, "handover-state.json").write_text(json.dumps({
                "active": {"id": "h-a11", "from_id": "machine-a",
                           "to_id": "machine-c",
                           "phase": "WAIT_APP_READY",
                           "shift_index": 0, "created_at": 0,
                           "updated_at": 0, "phase_entered_at": 0,
                           "resume_started_at": 0, "history": []},
                "last": None}))
            fake = FakePlatform({"machine-a": "running",
                                 "machine-b": "running",
                                 "machine-c": "running",
                                 "machine-d": "running"})
            run = self.runner4(fake, state_dir=td)
            r = run.tick(now=0)
            self.assertIn("machine-c", self.probes)
            self.assertNotIn("machine-b", self.probes)
            self.assertNotIn("machine-d", self.probes)
            self.assertEqual(r["handover"]["phase"], "COMPLETE")
            self.assertEqual(r["serving"], "machine-c")

    def test_probe_result_cached_consistent_within_tick(self):
        # Ready flips after the first probe of the tick: every
        # consumer still sees the first answer (one probe), the
        # next tick re-probes and sees the flip.
        calls = []

        def flipping(mid):
            calls.append(mid)
            return len(calls) == 1

        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "running",
                             "machine-d": "running"})
        run = KeeperRunner(
            self.cfg4(), fake, state_dir=self.tmp.name,
            execute=True, clock=lambda: 0.0,
            entry_push=self.entries.append, ready_probe=flipping)
        r = run.tick(now=0)
        self.assertEqual(calls, ["machine-a"])
        self.assertEqual(r["serving"], "machine-a")
        self.assertIs(self.entries[-1]["ready"], True)
        run.tick(now=60)
        self.assertEqual(calls, ["machine-a", "machine-a"])
        self.assertIs(self.entries[-1]["ready"], False)

    def test_seq_counter_above_cap_is_corrupt_explicit(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        Path(self.tmp.name, "heartbeat-seq.json").write_text(
            json.dumps({"seq": 1_000_000_001}))
        run = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0,
                           entry_push=self.entries.append)
        with self.assertRaises(ValueError) as cm:
            run._next_seq()
        self.assertIn("cap", str(cm.exception))
        # At the cap: allocation past it is refused, file intact.
        Path(self.tmp.name, "heartbeat-seq.json").write_text(
            json.dumps({"seq": 1_000_000_000}))
        run2 = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                            execute=True, clock=lambda: 0.0,
                            entry_push=self.entries.append)
        with self.assertRaises(ValueError) as cm:
            run2._next_seq()
        self.assertIn("cap", str(cm.exception))
        self.assertEqual(json.loads(Path(
            self.tmp.name, "heartbeat-seq.json").read_text()),
            {"seq": 1_000_000_000})


class TestStaleFailedDestinationIdentityEntryAt(unittest.TestCase):
    """State-machine 3+1 round 3: stale FAILED relevance gate,
    fallback destination identity, and entry-at recovery
    persist-failure accounting."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.entries = []
        self.probes = []
        self.ready = {"machine-a": True, "machine-b": True,
                      "machine-c": True}

    def runner(self, fake, c=None, state_dir=None, entry_push=None,
               **kw):
        def probe(mid):
            self.probes.append(mid)
            return self.ready.get(mid, False)
        return KeeperRunner(
            c or handover_cfg(), fake,
            state_dir=state_dir or self.tmp.name,
            execute=True, clock=lambda: 0.0,
            entry_push=self.entries.append if entry_push is None
            else entry_push,
            ready_probe=probe, **kw)

    def write_state(self, name, data, state_dir=None):
        Path(state_dir or self.tmp.name, name).write_text(
            json.dumps(data))

    def dest(self, destination="callback"):
        import hashlib
        return hashlib.sha256(
            destination.encode("utf-8")).hexdigest()[:16]

    def failed_record(self, **over):
        rec = {"id": "h-stale", "from_id": "machine-a",
               "to_id": "machine-b", "phase": "FAILED",
               "shift_index": 0, "created_at": 0,
               "finished_at": 100, "node_fault": False,
               "error": "entry switch failed",
               "switch_started_at": 90, "entry_switched": True,
               "entry_channels": {"callback": True}, "history": []}
        rec.update(over)
        return rec

    def entry_state(self, machine_id, shift, at, state_dir=None):
        self.write_state("entry-state.json", {"callback": {
            "key": [machine_id, 1, shift, self.dest(), True],
            "at": at, "since": at, "payload_at": at}},
            state_dir=state_dir)

    # 1. Stale FAILED superseded: base serving (duty c) AND entry
    # evidence both point at ready third party c.  The record
    # must not probe a/b, protect a, flip serving to a, or roll
    # entry back to a -- for both the protection shape (switch
    # never verified) and the takeover shape (verified on b).
    def test_stale_failed_superseded_by_third_party_ready(self):
        for name, over in (
                ("protection", {}),
                ("takeover", {"verified_at": 90})):
            with self.subTest(shape=name), \
                    tempfile.TemporaryDirectory() as td:
                self.entries, self.probes = [], []
                self.write_state("handover-state.json", {
                    "active": None,
                    "last": self.failed_record(**over)},
                    state_dir=td)
                # Entry switched ready:true to c; duty is c
                # (shift 2), a/b still running ready (resting).
                self.entry_state("machine-c", 2, 12000, td)
                fake = FakePlatform({"machine-a": "running",
                                     "machine-b": "running",
                                     "machine-c": "running"})
                run = self.runner(fake, state_dir=td)
                r = run.tick(now=12600)
                self.assertEqual(r["serving"], "machine-c")
                self.assertEqual(self.probes, ["machine-c"])
                self.assertEqual(fake.calls, [])  # no suspend/wake
                self.assertEqual(self.entries, [])  # no rollback

    def test_failed_from_still_serving_cross_shift_protected(self):
        # Duty moved to b, but a is still actually serving (entry
        # points at a, b suspended/excluded): protection is
        # retained across the shift, entry rolls back to a, and
        # the alternative c is relieved in -- a is not suspended.
        self.write_state("handover-state.json", {
            "active": None,
            "last": self.failed_record(
                node_fault=True, created_at=6200,
                switch_started_at=6250, finished_at=6300)})
        self.entry_state("machine-a", 1, 6300)
        fake = DelayedPlatform({"machine-a": "running",
                                "machine-b": "suspended",
                                "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=106 * 60)  # duty b, a prev still serving
        self.assertEqual(r["serving"], "machine-a")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertIn(("resume", "machine-c"), fake.calls)
        self.assertEqual(self.entries[0]["duty"], "machine-a")
        self.assertNotIn("machine-b", self.probes)

    def test_failed_entry_points_from_base_third_still_relevant(self):
        # Base duty c ready, but entry evidence still points at
        # from a: traffic is on a, protection/rollback stand.
        self.write_state("handover-state.json", {
            "active": None, "last": self.failed_record()})
        self.entry_state("machine-a", 2, 12000)
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "running"})
        run = self.runner(fake)
        r = run.tick(now=12600)
        self.assertEqual(r["serving"], "machine-a")
        self.assertEqual(fake.calls, [])  # suspends all deferred
        self.assertEqual(self.entries[0]["duty"], "machine-a")
        self.assertNotIn("machine-b", self.probes)

    def test_failed_base_third_not_ready_does_not_supersede(self):
        # Entry points at c and duty is c, but c is not app-ready:
        # a ready old machine keeps serving under protection.
        self.ready["machine-c"] = False
        self.write_state("handover-state.json", {
            "active": None, "last": self.failed_record()})
        self.entry_state("machine-c", 2, 12000)
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "running"})
        run = self.runner(fake)
        r = run.tick(now=12600)
        self.assertEqual(r["serving"], "machine-a")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertEqual(self.entries[0]["duty"], "machine-a")
        self.assertNotIn("machine-b", self.probes)

    # 2. Fallback destination identity.
    def complete_record(self, **over):
        rec = {"id": "h-dest", "from_id": "machine-a",
               "to_id": "machine-b", "phase": "COMPLETE",
               "shift_index": 1, "created_at": 5900,
               "updated_at": 6300, "phase_entered_at": 6300,
               "switch_started_at": 6000, "verified_at": 6000,
               "finished_at": 6300, "entry_switched": True,
               "entry_channels": {"webhook": True},
               "cover_after": None, "history": []}
        rec.update(over)
        return rec

    def webhook_runner(self, record, url, state_dir, posts):
        self.write_state("handover-state.json",
                         {"active": None, "last": record},
                         state_dir=state_dir)
        c = handover_cfg()
        c["entry"] = {"webhook_url": url, "token_env": ""}
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = KeeperRunner(
            c, fake, state_dir=state_dir, execute=True,
            clock=lambda: 0.0, entry_push=None,
            entry_post=lambda u, b, s: posts.append((u, dict(b)))
            or 200,
            ready_probe=lambda mid: True)
        return run, fake

    def test_fallback_destination_changed_or_legacy_redrains(self):
        new_url = "https://entry-new.provider.internal/hook"
        variants = {
            # Same channel name, destination changed since the
            # verified switch: hash mismatch, no fallback.
            "changed": {"webhook": self.dest(
                "https://entry-old.provider.internal/hook")},
            # Legacy record with no destination hash at all:
            # proves nothing about the webhook destination.
            "legacy_no_hash": None,
            # A non-string hash ({"webhook": 12345}) is no longer
            # a redrain variant: entry_destinations is validated
            # str->str on load and Fail-Closes as corrupt (see
            # test_handover_schema_strip_destinations_and_nonfinite).
        }
        for name, hashes in variants.items():
            with self.subTest(variant=name), \
                    tempfile.TemporaryDirectory() as td:
                posts = []
                record = self.complete_record()
                if hashes is not None:
                    record["entry_destinations"] = hashes
                run, fake = self.webhook_runner(
                    record, new_url, td, posts)
                # No entry-state at all (bookkeeping lost), yet
                # the verified record must not retire a: the
                # current destination never provably switched.
                self.assertIsNone(run._serving_switch_age_minutes(
                    run.slot(6600), "machine-b", dict(fake.states),
                    6600))
                r = run.tick(now=6600)  # duty b, a prev, drain past
                self.assertEqual(r["serving"], "machine-b")
                self.assertNotIn(("suspend", "machine-a"), fake.calls)
                # Current destination pushed first, drain afresh.
                self.assertEqual((posts[-1][0], posts[-1][1]["duty"],
                                  posts[-1][1]["ready"]),
                                 (new_url, "machine-b", True))
                self.assertEqual(run._entry_switch_age_minutes(
                    "machine-b", 6600), 0.0)
                run.tick(now=6900)  # fresh drain elapsed: retire
                self.assertIn(("suspend", "machine-a"), fake.calls)

    def test_fallback_destination_hash_match_still_applies(self):
        url = "https://entry.provider.internal/hook"
        with tempfile.TemporaryDirectory() as td:
            posts = []
            record = self.complete_record(
                entry_destinations={"webhook": self.dest(url)})
            run, fake = self.webhook_runner(record, url, td, posts)
            self.assertEqual(run._serving_switch_age_minutes(
                run.slot(6600), "machine-b", dict(fake.states),
                6600), 5.0)
            r = run.tick(now=6600)
            self.assertEqual(r["serving"], "machine-b")
            self.assertIn(("suspend", "machine-a"), fake.calls)

    def test_fallback_malformed_destination_never_applies(self):
        # Hash matches the malformed destination string, yet a
        # destination no push could have switched never counts.
        variants = {
            "webhook_http": (
                {"webhook_url": "http://entry.provider.internal/hook",
                 "token_env": ""},
                {"webhook": True},
                {"webhook": self.dest(
                    "http://entry.provider.internal/hook")}),
            "file_non_string": (
                {"target_file": 12345},
                {"file": True},
                {"file": self.dest("12345")}),
        }
        for name, (entry, channels, hashes) in variants.items():
            with self.subTest(variant=name), \
                    tempfile.TemporaryDirectory() as td:
                record = self.complete_record(
                    entry_channels=channels,
                    entry_destinations=hashes)
                self.write_state("handover-state.json",
                                 {"active": None, "last": record},
                                 state_dir=td)
                c = handover_cfg()
                c["entry"] = entry
                fake = FakePlatform({"machine-a": "running",
                                     "machine-b": "running",
                                     "machine-c": "suspended"})
                run = KeeperRunner(
                    c, fake, state_dir=td, execute=True,
                    clock=lambda: 0.0, entry_push=None,
                    entry_post=lambda u, b, s: 200,
                    ready_probe=lambda mid: True)
                self.assertIsNone(run._serving_switch_age_minutes(
                    run.slot(6600), "machine-b", dict(fake.states),
                    6600))
                r = run.tick(now=6600)
                self.assertEqual(r["serving"], "machine-b")
                self.assertNotIn(("suspend", "machine-a"), fake.calls)
                self.assertEqual(fake.states["machine-a"], "running")

    def test_destination_hashes_recorded_switch_verify_drain(self):
        # Switch: happy-path handover over file+webhook+callback
        # records every channel's destination hash.
        target = Path(self.tmp.name, "entry-target.json")
        url = "https://entry.provider.internal/hook"
        c = handover_cfg()
        c["entry"] = {"target_file": str(target),
                      "webhook_url": url, "token_env": ""}
        posts = []
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        run = self.runner(
            fake, c, entry_post=lambda u, b, s: posts.append(u) or 200)
        r = run.tick(now=100 * 60)
        self.assertEqual(r["handover"]["phase"], "COMPLETE")
        self.assertEqual(r["handover"]["entry_destinations"], {
            "file": self.dest(str(target)),
            "webhook": self.dest(url),
            "callback": self.dest("callback")})
        # Drain: destination changed during DRAIN_OLD; the gate
        # re-push records the NEW hash and re-drains.
        with tempfile.TemporaryDirectory() as td:
            new_url = "https://entry-new.provider.internal/hook"
            record = self.complete_record(
                phase="DRAIN_OLD", finished_at=None,
                entry_destinations={"webhook": self.dest(url)})
            del record["finished_at"], record["cover_after"]
            self.write_state("handover-state.json",
                             {"active": record, "last": None},
                             state_dir=td)
            posts = []
            c = handover_cfg(drain_seconds=30)
            c["entry"] = {"webhook_url": new_url, "token_env": ""}
            fake = FakePlatform({"machine-a": "running",
                                 "machine-b": "running",
                                 "machine-c": "suspended"})
            run = KeeperRunner(
                c, fake, state_dir=td, execute=True,
                clock=lambda: 0.0, entry_push=None,
                entry_post=lambda u, b, s: posts.append(u) or 200,
                ready_probe=lambda mid: True)
            r = run.tick(now=6000)
            self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
            self.assertEqual(
                r["handover"]["entry_destinations"],
                {"webhook": self.dest(new_url)})
            self.assertEqual(posts, [new_url])
            self.assertNotIn(("suspend", "machine-a"), fake.calls)
            r = run.tick(now=6030)  # fresh drain elapsed
            self.assertEqual(r["handover"]["phase"], "COMPLETE")
            self.assertIn(("suspend", "machine-a"), fake.calls)
        # Verify: legacy hashless record, but entry-state proves
        # the current destination switched -- hash recorded at
        # verify, drain runs from verified_at.
        with tempfile.TemporaryDirectory() as td:
            record = self.complete_record(phase="VERIFY_ENTRY")
            del record["finished_at"], record["cover_after"]
            del record["verified_at"]
            self.write_state("handover-state.json",
                             {"active": record, "last": None},
                             state_dir=td)
            self.write_state("entry-state.json", {"webhook": {
                "key": ["machine-b", 1, 0, self.dest(url), True],
                "at": 5970, "since": 5970, "payload_at": 5970}},
                state_dir=td)
            c = handover_cfg(drain_seconds=30)
            c["entry"] = {"webhook_url": url, "token_env": ""}
            fake = FakePlatform({"machine-a": "running",
                                 "machine-b": "running",
                                 "machine-c": "suspended"})
            run = KeeperRunner(
                c, fake, state_dir=td, execute=True,
                clock=lambda: 0.0, entry_push=None,
                entry_post=lambda u, b, s: 200,
                ready_probe=lambda mid: True)
            r = run.tick(now=6000)
            self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
            self.assertEqual(
                r["handover"]["entry_destinations"],
                {"webhook": self.dest(url)})
            self.assertNotIn(("suspend", "machine-a"), fake.calls)

    # 3. Entry-at recovery persist failure: the future at is
    # refused, channels report False, nothing is booked switched,
    # drain/suspend do not advance; next tick recovery retries.
    def test_entry_at_recovery_persist_failure_no_future_booking(self):
        import runtime as rt
        from unittest import mock
        record = self.complete_record(
            phase="DRAIN_OLD", entry_channels={"callback": True})
        del record["finished_at"], record["cover_after"]
        record.update({"created_at": 5900, "updated_at": 5950,
                       "phase_entered_at": 5950,
                       "switch_started_at": 5950,
                       "verified_at": 5950})
        self.write_state("handover-state.json",
                         {"active": record, "last": None})
        self.write_state("entry-at.json", {"at": 100000})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake, handover_cfg(drain_seconds=30))
        original = rt._atomic_write_json
        failed = []

        def fail_first_entry_at(path, payload):
            if path.name == "entry-at.json" and not failed:
                failed.append(path.name)
                raise OSError("disk full")  # recovery reset only
            return original(path, payload)

        with mock.patch.object(rt, "_atomic_write_json",
                               fail_first_entry_at):
            r = run.tick(now=6000)
        self.assertEqual(failed, ["entry-at.json"])
        self.assertEqual(r["fence"], 2)  # bumped before persist
        self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
        self.assertIn("handover:entry_drain_wait:machine-b",
                      r["executed"])
        self.assertEqual(self.entries, [])  # no future payload
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        # Nothing booked switched, floor untouched by allocation.
        self.assertFalse(Path(
            self.tmp.name, "entry-state.json").exists())
        self.assertEqual(json.loads(Path(
            self.tmp.name, "entry-at.json").read_text()),
            {"at": 100000})
        # Next tick: recovery retries and lands, push at ~now,
        # fresh drain, then complete + suspend.
        r = run.tick(now=6030)
        self.assertEqual(r["fence"], 3)
        self.assertEqual(r["handover"]["phase"], "DRAIN_OLD")
        self.assertEqual(self.entries[-1]["duty"], "machine-b")
        self.assertLessEqual(self.entries[-1]["at"], 6030.001)
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        r = run.tick(now=6060)
        self.assertEqual(r["handover"]["phase"], "COMPLETE")
        self.assertIn(("suspend", "machine-a"), fake.calls)

    def test_allocate_entry_at_future_boundary_refused(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        self.write_state("entry-at.json", {"at": 6299.998})
        run = self.runner(fake)
        # floor + 0.001 == now + skew - 0.001 exactly: allowed.
        self.assertAlmostEqual(run._allocate_entry_at(6000),
                               6299.999, places=6)
        # Next allocation would exceed the boundary: refused,
        # persisted floor unchanged.
        with self.assertRaises(ValueError):
            run._allocate_entry_at(6000)
        self.assertAlmostEqual(json.loads(Path(
            self.tmp.name, "entry-at.json").read_text())["at"],
            6299.999, places=6)


class TestFailedRollbackBookkeeping(unittest.TestCase):
    """FAILED rollback accounting: a pending entry rollback must be
    force-resolved against the ACTUAL serving machine (from OR to)
    with ready:true -- dedup must not swallow it and the old machine
    must not be retire-suspended before it resolves -- and a tick-end
    ready:false / legacy (ready-absent) push must never be booked as
    entry_rolled_back (only ready:true, or no channel at all, counts).
    An alternative handover overwriting ``last`` (FAILED pre- or
    post-switch, or COMPLETE) must inherit an unresolved obligation
    explicitly -- parties merged -- instead of erasing it.  A
    terminal record carrying that obligation without a valid
    finished_at, and any corrupt handover state in execute mode
    (legacy included), Fail-Closed; shadow only warns.
    """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.entries = []
        self.ready = {"machine-a": True, "machine-b": True,
                      "machine-c": True}
        self.entry_fails = False

    def write_state(self, name, data, state_dir=None):
        Path(state_dir or self.tmp.name, name).write_text(
            json.dumps(data))

    def dest(self, destination="callback"):
        import hashlib
        return hashlib.sha256(
            destination.encode("utf-8")).hexdigest()[:16]

    def failed_record(self, **over):
        rec = {"id": "h-rollback-bookkeeping",
               "from_id": "machine-a", "to_id": "machine-b",
               "phase": "FAILED", "shift_index": 0, "created_at": 0,
               "finished_at": 100, "node_fault": False,
               "error": "entry switch failed",
               "switch_started_at": 90, "entry_switched": True,
               "entry_channels": {"callback": True}, "history": []}
        rec.update(over)
        return rec

    def active_record(self, from_id, to_id, phase="PREPARE",
                      created_at=110, shift_index=0, **over):
        rec = {"id": f"h-alt-{from_id}-{to_id}",
               "from_id": from_id, "to_id": to_id, "phase": phase,
               "shift_index": shift_index, "created_at": created_at,
               "updated_at": created_at,
               "phase_entered_at": created_at, "history": []}
        rec.update(over)
        return rec

    def entry_state(self, machine_id, shift, at, state_dir=None):
        self.write_state("entry-state.json", {"callback": {
            "key": [machine_id, 1, shift, self.dest(), True],
            "at": at, "since": at, "payload_at": at}},
            state_dir=state_dir)

    def push(self, payload):
        self.entries.append(dict(payload))
        if self.entry_fails:
            raise RuntimeError("entry down")

    def runner(self, fake, c=None, entry_push="default",
               state_dir=None, **kw):
        if entry_push == "default":
            entry_push = self.push
        return KeeperRunner(
            c or handover_cfg(), fake,
            state_dir=state_dir or self.tmp.name,
            execute=True, clock=lambda: 0.0, entry_push=entry_push,
            ready_probe=lambda mid: self.ready.get(mid, False), **kw)

    # 1a. Serving is the FAILED *to* machine (entry-verified
    # takeover, failure was later): the rollback ambiguity must
    # still be force-resolved by pushing the actual serving
    # machine ready:true, even though entry dedup bookkeeping
    # already claims exactly that target.
    def test_rollback_needed_serving_to_force_pushes_despite_dedup(self):
        self.write_state("handover-state.json", {
            "active": None,
            "last": self.failed_record(
                verified_at=6000, switch_started_at=6000,
                finished_at=6300, error="drain failed")})
        # Dedup bookkeeping already claims b ready:true since
        # 6300: a normal tick-end push would be swallowed.
        self.entry_state("machine-b", 1, 6300)
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        self.assertTrue(run._entry_rollback_needed)
        r = run.tick(now=6600)  # duty/serving b, a prev, drain past
        self.assertEqual(r["serving"], "machine-b")
        self.assertEqual(
            [(e["duty"], e.get("ready")) for e in self.entries],
            [("machine-b", True)])  # force push landed, not deduped
        # Booked as resolved TO the serving machine (not rolled
        # back to the old one) and the flag cleared; serving
        # stays on b and the drained old machine may retire.
        self.assertTrue(r["handover"]["entry_rolled_back"])
        self.assertEqual(
            r["handover"]["entry_rollback_resolved_to"], "machine-b")
        self.assertFalse(run._entry_rollback_needed)
        self.assertIn(("suspend", "machine-a"), fake.calls)

    # 1b. While that resolution has not landed (entry push
    # failing), the old machine must not be retire-suspended;
    # once a later tick's force push succeeds the mark clears
    # and retire may proceed.
    def test_rollback_unresolved_blocks_retire_suspend_of_old(self):
        self.write_state("handover-state.json", {
            "active": None,
            "last": self.failed_record(
                verified_at=6000, switch_started_at=6000,
                finished_at=6300, error="drain failed")})
        self.entry_state("machine-b", 1, 6300)
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        self.entry_fails = True
        r = run.tick(now=6600)
        self.assertEqual(r["serving"], "machine-b")
        self.assertTrue(self.entries)  # force push attempted...
        self.assertTrue(all(e["duty"] == "machine-b"
                            and e.get("ready") is True
                            for e in self.entries))
        # ...but never landed: no retire-suspend, mark retained.
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertEqual(fake.states["machine-a"], "running")
        self.assertFalse(r["handover"].get("entry_rolled_back"))
        self.assertTrue(run._entry_rollback_needed)
        # Entry layer recovers: force push resolves, mark clears,
        # and the (long-drained) retire suspend may now proceed.
        self.entry_fails = False
        r = run.tick(now=6660)
        self.assertTrue(r["handover"]["entry_rolled_back"])
        self.assertEqual(
            r["handover"]["entry_rollback_resolved_to"], "machine-b")
        self.assertFalse(run._entry_rollback_needed)
        self.assertIn(("suspend", "machine-a"), fake.calls)

    # 1c. A stored pending retire-suspend of the old machine must
    # not replay before the rollback resolves either (pending
    # replay runs before the early force push in a tick).
    def test_rollback_unresolved_discards_pending_retire_suspend(self):
        self.write_state("handover-state.json", {
            "active": None,
            "last": self.failed_record(
                verified_at=6000, switch_started_at=6000,
                finished_at=6300, error="drain failed")})
        self.entry_state("machine-b", 1, 6300)
        self.write_state("keeper.json", {
            "heartbeats": {}, "executed_ticks": {}, "tick_seq": 1,
            "pending_intent": {
                "tick_id": "tick-pending-retire", "seq": 1,
                "actions": [["suspend", "machine-a",
                             "post_handover_suspend"]],
                "at": 6540},
            "retired_boots": {}})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        self.entry_fails = True  # rollback cannot resolve this tick
        r = run.tick(now=6600)
        self.assertEqual(r["pending_discarded"],
                         "tick-pending-retire")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertEqual(fake.states["machine-a"], "running")
        self.assertTrue(run._entry_rollback_needed)

    # 1d. Legacy mode, serving=to, no ready probe: the rollback
    # can never resolve ready:true, so the old machine must not
    # be retire-suspended on dedup bookkeeping alone, and the
    # legacy force push retries instead of being deduped away.
    def test_legacy_rollback_unresolved_blocks_retire_suspend(self):
        self.write_state("handover-state.json", {
            "active": None,
            "last": self.failed_record(
                verified_at=6000, switch_started_at=6000,
                finished_at=6300, error="drain failed")})
        self.entry_state("machine-b", 1, 6300)
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0,
                           entry_push=self.push)  # legacy, no probe
        self.assertTrue(run._entry_rollback_needed)
        r = run.tick(now=6600)  # duty/serving b, a prev, drain past
        self.assertEqual(r["serving"], "machine-b")
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertEqual(fake.states["machine-a"], "running")
        self.assertEqual(len(self.entries), 1)
        self.assertNotIn("ready", self.entries[-1])
        self.assertTrue(run._entry_rollback_needed)
        run.tick(now=6660)  # force retry, still no retire
        self.assertEqual(len(self.entries), 2)
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        self.assertTrue(run._entry_rollback_needed)

    # 2a. Tick-end rollback push that lands ready:false (serving
    # from machine running but not app-ready) is pending at the
    # entry layer, not a completed rollback: do not book
    # entry_rolled_back, keep rollback_needed, retry next tick.
    def test_tick_end_ready_false_not_booked_rolled_back(self):
        self.write_state("handover-state.json", {
            "active": None, "last": self.failed_record()})
        self.ready["machine-a"] = False
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "down",
                             "machine-c": "cooldown"})
        run = self.runner(fake)
        self.assertTrue(run._entry_rollback_needed)
        r = run.tick(now=120)  # duty/serving a, not app-ready
        self.assertEqual(r["serving"], "machine-a")
        self.assertEqual(
            [(e["duty"], e.get("ready")) for e in self.entries],
            [("machine-a", False)])
        self.assertFalse(r["handover"].get("entry_rolled_back"))
        self.assertTrue(run._entry_rollback_needed)
        # Retry once ready: force ready:true resolves and books.
        self.ready["machine-a"] = True
        r = run.tick(now=180)
        self.assertEqual((self.entries[-1]["duty"],
                          self.entries[-1].get("ready")),
                         ("machine-a", True))
        self.assertTrue(r["handover"]["entry_rolled_back"])
        self.assertFalse(run._entry_rollback_needed)

    # 2b. Same for serving=to: generalising the force push to the
    # to machine must not book a ready:false landing as resolved.
    def test_tick_end_ready_false_serving_to_not_booked(self):
        self.write_state("handover-state.json", {
            "active": None,
            "last": self.failed_record(
                verified_at=6000, switch_started_at=6000,
                finished_at=6300, error="drain failed")})
        self.ready["machine-b"] = False
        fake = FakePlatform({"machine-a": "down",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake)
        r = run.tick(now=6600)  # duty/serving b, not app-ready
        self.assertEqual(r["serving"], "machine-b")
        self.assertEqual(
            [(e["duty"], e.get("ready")) for e in self.entries],
            [("machine-b", False)])
        self.assertFalse(r["handover"].get("entry_rolled_back"))
        self.assertTrue(run._entry_rollback_needed)
        self.ready["machine-b"] = True
        r = run.tick(now=6660)
        self.assertEqual((self.entries[-1]["duty"],
                          self.entries[-1].get("ready")),
                         ("machine-b", True))
        self.assertTrue(r["handover"]["entry_rolled_back"])
        self.assertFalse(run._entry_rollback_needed)

    # 2c. Legacy mode (no ready probe): the payload omits ready,
    # which is pending/trial at the entry layer -- never booked
    # as rolled back; the force push retries every tick instead
    # of being deduped away.
    def test_tick_end_legacy_ready_absent_not_booked_and_retries(self):
        self.write_state("handover-state.json", {
            "active": None, "last": self.failed_record()})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "down",
                             "machine-c": "suspended"})
        run = KeeperRunner(cfg(), fake, state_dir=self.tmp.name,
                           execute=True, clock=lambda: 0.0,
                           entry_push=self.push)  # legacy, no probe
        self.assertTrue(run._entry_rollback_needed)
        r = run.tick(now=120)
        self.assertEqual(r["serving"], "machine-a")
        self.assertEqual(len(self.entries), 1)
        self.assertNotIn("ready", self.entries[-1])
        self.assertFalse(r["handover"].get("entry_rolled_back"))
        self.assertTrue(run._entry_rollback_needed)
        r = run.tick(now=180)  # retry, not deduped
        self.assertEqual(len(self.entries), 2)
        self.assertNotIn("ready", self.entries[-1])
        self.assertFalse(r["handover"].get("entry_rolled_back"))
        self.assertTrue(run._entry_rollback_needed)

    # 2d. No entry channel configured at all: there is nothing
    # ambiguous to resolve, so the (vacuously all-successful)
    # tick-end rollback IS booked even while serving is not
    # app-ready.
    def test_tick_end_no_channel_books_rolled_back(self):
        self.write_state("handover-state.json", {
            "active": None, "last": self.failed_record()})
        self.ready["machine-a"] = False
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "down",
                             "machine-c": "cooldown"})
        run = self.runner(fake, entry_push=None)  # no channel
        self.assertTrue(run._entry_rollback_needed)
        r = run.tick(now=120)
        self.assertEqual(r["serving"], "machine-a")
        self.assertEqual(self.entries, [])
        self.assertTrue(r["handover"]["entry_rolled_back"])
        self.assertFalse(run._entry_rollback_needed)

    # 2e. No channel, serving=to not app-ready: same vacuous
    # all-success booking at tick end.
    def test_tick_end_no_channel_serving_to_books(self):
        self.write_state("handover-state.json", {
            "active": None,
            "last": self.failed_record(
                verified_at=6000, switch_started_at=6000,
                finished_at=6300, error="drain failed")})
        self.ready["machine-b"] = False
        fake = FakePlatform({"machine-a": "down",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        run = self.runner(fake, entry_push=None)  # no channel
        self.assertTrue(run._entry_rollback_needed)
        r = run.tick(now=6600)
        self.assertEqual(r["serving"], "machine-b")
        self.assertTrue(r["handover"]["entry_rolled_back"])
        self.assertFalse(run._entry_rollback_needed)

    # 3a. Alternative handover overwrites ``last``: old a->b
    # rollback unresolved (entry down), alternative a->c fails
    # BEFORE its own switch, so the new record alone requires
    # no rollback.  The obligation must be inherited explicitly
    # (without the old verified_at/entry_channels), survive a
    # restart, and resolve on the entry-recovery tick by a
    # force ready:true push of the actual serving machine (a)
    # that dedup bookkeeping would otherwise swallow.
    def test_alternative_fail_inherits_unresolved_rollback(self):
        for restart in (False, True):
            with self.subTest(restart=restart), \
                    tempfile.TemporaryDirectory() as td:
                self.entries, self.entry_fails = [], True
                self.ready = {"machine-a": True, "machine-b": True,
                              "machine-c": True}
                self.write_state("handover-state.json", {
                    "active": self.active_record("machine-a",
                                                 "machine-c"),
                    "last": self.failed_record(verified_at=95)},
                    state_dir=td)
                # Dedup bookkeeping already claims a ready:true.
                self.entry_state("machine-a", 0, 90, state_dir=td)
                fake = FakePlatform({"machine-a": "running",
                                     "machine-b": "down",
                                     "machine-c": "cooldown"})
                run = self.runner(fake, state_dir=td)
                self.assertTrue(run._entry_rollback_needed)
                r = run.tick(now=120)  # entry down; a->c fails
                self.assertEqual(r["serving"], "machine-a")
                last = r["handover"]
                self.assertEqual((last["phase"], last["from_id"],
                                  last["to_id"]),
                                 ("FAILED", "machine-a", "machine-c"))
                inherited = last["entry_rollback_inherited_from"]
                self.assertEqual(
                    (inherited["id"], inherited["from_id"],
                     inherited["to_id"]),
                    ("h-rollback-bookkeeping", "machine-a",
                     "machine-b"))
                self.assertEqual(inherited["parties"],
                                 ["machine-a", "machine-b",
                                  "machine-c"])
                # Obligation inherited, old switch evidence not:
                # no fake verified takeover / drain credit for c.
                self.assertNotIn("verified_at", last)
                self.assertNotIn("entry_channels", last)
                self.assertNotIn("switch_started_at", last)
                self.assertFalse(last.get("entry_rolled_back"))
                self.assertTrue(run._entry_rollback_required(last))
                self.assertTrue(
                    run._rollback_pending_for_serving("machine-a"))
                self.assertTrue(run._entry_rollback_needed)
                self.assertTrue(self.entries)
                self.assertTrue(all(
                    e["duty"] == "machine-a" and e.get("ready") is True
                    for e in self.entries))
                if restart:
                    run = self.runner(fake, state_dir=td)
                    self.assertTrue(run._entry_rollback_needed)
                    self.assertTrue(run._rollback_pending_for_serving(
                        "machine-a"))
                # Entry layer recovers: exactly one force push
                # lands despite dedup claiming a since t=90, and
                # the resolution is booked to the serving machine.
                self.entry_fails = False
                self.entries = []
                r = run.tick(now=180)
                self.assertEqual(
                    [(e["duty"], e.get("ready")) for e in self.entries],
                    [("machine-a", True)])
                self.assertTrue(r["handover"]["entry_rolled_back"])
                self.assertEqual(
                    r["handover"]["entry_rollback_resolved_to"],
                    "machine-a")
                self.assertFalse(run._entry_rollback_needed)

    # 3b. Symmetric serving=to: old a->b switch verified, b is
    # actually serving, rollback unresolved (entry down);
    # alternative b->c fails pre-switch and overwrites ``last``.
    # The inherited obligation must still force-push b (the old
    # to machine) ready:true on recovery, resolved_to=b, and
    # must not inherit verified_at/entry_channels onto b->c
    # (that would fake a verified takeover by c).
    def test_alternative_fail_inherits_rollback_serving_to(self):
        self.entry_fails = True
        self.write_state("handover-state.json", {
            "active": self.active_record(
                "machine-b", "machine-c", created_at=6400,
                shift_index=1),
            "last": self.failed_record(
                verified_at=6000, switch_started_at=6000,
                finished_at=6300, error="drain failed")})
        self.entry_state("machine-b", 1, 6300)  # dedup claims b
        fake = FakePlatform({"machine-a": "cooldown",
                             "machine-b": "running",
                             "machine-c": "cooldown"})
        run = self.runner(fake)
        r = run.tick(now=6600)  # duty/serving b; entry down, b->c fails
        self.assertEqual(r["serving"], "machine-b")
        last = r["handover"]
        self.assertEqual((last["phase"], last["from_id"],
                          last["to_id"]),
                         ("FAILED", "machine-b", "machine-c"))
        inherited = last["entry_rollback_inherited_from"]
        self.assertEqual((inherited["from_id"], inherited["to_id"]),
                         ("machine-a", "machine-b"))
        self.assertNotIn("verified_at", last)
        self.assertNotIn("entry_channels", last)
        self.assertTrue(run._entry_rollback_required(last))
        self.assertTrue(run._rollback_pending_for_serving("machine-b"))
        self.assertTrue(run._entry_rollback_needed)
        # Restart: obligation derived from the persisted record.
        run = self.runner(fake)
        self.assertTrue(run._entry_rollback_needed)
        self.assertTrue(run._rollback_pending_for_serving("machine-b"))
        self.entry_fails = False
        self.entries = []
        r = run.tick(now=6660)  # entry recovers
        self.assertEqual(r["serving"], "machine-b")
        self.assertEqual(
            [(e["duty"], e.get("ready")) for e in self.entries],
            [("machine-b", True)])  # force push, not deduped
        self.assertTrue(r["handover"]["entry_rolled_back"])
        self.assertEqual(
            r["handover"]["entry_rollback_resolved_to"], "machine-b")
        self.assertFalse(run._entry_rollback_needed)

    # 3c. COMPLETE overwrite, same check: alternative a->c
    # completes (its own switch verified) while the old a->b
    # rollback is unresolved -- a was not app-ready, so the
    # early force push could not resolve it first.  The
    # COMPLETE record inherits the obligation; when the
    # tick-end force push of the actual serving machine (c,
    # the COMPLETE to machine) fails, it stays owed across a
    # restart and resolves by force push despite dedup.
    def test_complete_inherits_unresolved_rollback(self):
        self.ready["machine-a"] = False
        self.write_state("handover-state.json", {
            "active": self.active_record(
                "machine-a", "machine-c", phase="WAIT_APP_READY"),
            "last": self.failed_record(verified_at=95)})
        self.entry_state("machine-a", 0, 90)
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "down",
                             "machine-c": "running"})
        # Entry switch to c lands, then the entry layer drops:
        # the tick-end resolution force push fails.
        c_pushes = {"n": 0, "fail_after_first": True}

        def flaky(payload):
            self.entries.append(dict(payload))
            if payload["duty"] == "machine-c":
                c_pushes["n"] += 1
                if c_pushes["n"] > 1 and c_pushes["fail_after_first"]:
                    raise RuntimeError("entry down")

        run = self.runner(fake, entry_push=flaky)
        r = run.tick(now=120)
        self.assertEqual(r["serving"], "machine-c")
        last = r["handover"]
        self.assertEqual((last["phase"], last["from_id"],
                          last["to_id"]),
                         ("COMPLETE", "machine-a", "machine-c"))
        inherited = last["entry_rollback_inherited_from"]
        self.assertEqual((inherited["from_id"], inherited["to_id"]),
                         ("machine-a", "machine-b"))
        # The COMPLETE record's OWN switch evidence is its own
        # (verified at completion), not the old record's t=95.
        self.assertEqual(last["verified_at"], 120)
        self.assertEqual(last["entry_channels"], {"callback": True})
        self.assertFalse(last.get("entry_rolled_back"))
        self.assertTrue(run._entry_rollback_required(last))
        self.assertTrue(run._rollback_pending_for_serving("machine-c"))
        self.assertTrue(run._entry_rollback_needed)
        self.assertEqual(
            [(e["duty"], e.get("ready")) for e in self.entries],
            [("machine-c", True), ("machine-c", True)])
        # Restart with entry recovered: derivation restores the
        # owed force push; dedup (c claimed since t=120) must
        # not swallow it.
        fake.states["machine-a"] = "cooldown"
        c_pushes["fail_after_first"] = False
        run = self.runner(fake, entry_push=flaky)
        self.assertTrue(run._entry_rollback_needed)
        self.assertTrue(run._rollback_pending_for_serving("machine-c"))
        self.entries = []
        r = run.tick(now=180)
        self.assertEqual(r["serving"], "machine-c")
        self.assertEqual(
            [(e["duty"], e.get("ready")) for e in self.entries],
            [("machine-c", True)])
        self.assertTrue(r["handover"]["entry_rolled_back"])
        self.assertEqual(
            r["handover"]["entry_rollback_resolved_to"], "machine-c")
        self.assertFalse(run._entry_rollback_needed)

    # 3d. Own-switch failure ALSO merges the inherited parties:
    # alternative a->c fails AFTER its own switch started, so its
    # own obligation alone names only {a, c} -- but entry may
    # still point at the old a->b candidate b.  b (running) must
    # stay a rollback party: pending for serving=b, protected
    # from retire-suspend while a serves, across a restart,
    # until the force push resolves the merged obligation.
    def test_own_switch_failure_merges_inherited_parties(self):
        self.entry_fails = True
        self.write_state("handover-state.json", {
            "active": self.active_record(
                "machine-a", "machine-c", phase="SWITCH_TRAFFIC",
                switch_started_at=115),
            "last": self.failed_record(verified_at=95)})
        self.entry_state("machine-a", 0, 90)
        # b is fault-excluded from candidacy (its earlier failure)
        # so no fresh alternative handover masks the resolution
        # below; it is still running, and entry may point at it.
        self.write_state("node-health.json", {"nodes": {
            "machine-b": {"excluded_until": 1000,
                          "last_failure_at": 90, "failures": 1}}})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "cooldown"})  # candidate died
        run = self.runner(fake)
        r = run.tick(now=120)  # entry down; a->c fails post-switch
        last = r["handover"]
        self.assertEqual((last["phase"], last["from_id"],
                          last["to_id"]),
                         ("FAILED", "machine-a", "machine-c"))
        inherited = last["entry_rollback_inherited_from"]
        self.assertEqual(
            (inherited["id"], inherited["from_id"],
             inherited["to_id"], inherited["parties"]),
            ("h-rollback-bookkeeping", "machine-a", "machine-b",
             ["machine-a", "machine-b", "machine-c"]))
        self.assertTrue(run._own_entry_rollback_required(last))
        self.assertTrue(run._entry_rollback_required(last))
        self.assertTrue(run._entry_rollback_needed)
        # b is a party in its own right, not just via a/c:
        # pending whichever party actually serves, and every
        # other party protected while one of them serves.
        for serving in ("machine-a", "machine-b", "machine-c"):
            self.assertTrue(
                run._rollback_pending_for_serving(serving), serving)
        self.assertEqual(
            run._rollback_protected_old_ids("machine-a"),
            {"machine-b", "machine-c"})
        self.assertEqual(
            run._rollback_protected_old_ids("machine-b"),
            {"machine-a", "machine-c"})
        # Running b is not retire-suspended while unresolved.
        self.assertEqual(
            [c for c in fake.calls if c[0] == "suspend"], [])
        self.assertEqual(fake.states["machine-b"], "running")
        # Restart: merged parties are derived from the persisted
        # record, and a further entry-down tick still protects
        # running b instead of planning its retire-suspend.
        run = self.runner(fake)
        self.assertTrue(run._entry_rollback_needed)
        self.assertTrue(run._rollback_pending_for_serving("machine-b"))
        self.assertEqual(
            run._rollback_protected_old_ids("machine-a"),
            {"machine-b", "machine-c"})
        r = run.tick(now=150)
        self.assertEqual(r["serving"], "machine-a")
        self.assertEqual(
            [c for c in fake.calls if c[0] == "suspend"], [])
        self.assertEqual(fake.states["machine-b"], "running")
        self.assertTrue(run._entry_rollback_needed)
        # Entry recovers: one force push of the actual serving
        # machine resolves own + inherited ambiguity together.
        self.entry_fails = False
        self.entries = []
        r = run.tick(now=180)
        self.assertEqual(
            [(e["duty"], e.get("ready")) for e in self.entries],
            [("machine-a", True)])
        self.assertTrue(r["handover"]["entry_rolled_back"])
        self.assertEqual(
            r["handover"]["entry_rollback_resolved_to"], "machine-a")
        self.assertFalse(run._entry_rollback_needed)
        self.assertEqual(
            run._rollback_protected_old_ids("machine-a"), set())

    # 4a. Protected set = ALL rollback parties except serving.
    # Chained record b->c inherited a->b, serving=a (an
    # inherited party): entry may still point at b or c, so
    # neither plan writes nor pending-intent replay may
    # suspend either while the rollback is unresolved.  The
    # pending retire-suspend of c is otherwise fully relevant
    # (prev duty, serving confirmed, drain past), so only the
    # party protection can discard it.
    def test_protected_parties_block_pending_replay_and_restart(self):
        self.write_state("handover-state.json", {
            "active": None,
            "last": self.failed_record(
                from_id="machine-b", to_id="machine-c",
                switch_started_at=None, entry_switched=False,
                entry_rollback_inherited_from={
                    "id": "h-old-a-b", "from_id": "machine-a",
                    "to_id": "machine-b",
                    "parties": ["machine-a", "machine-b",
                                "machine-c"]})})
        self.entry_state("machine-a", 0, 0)
        self.write_state("keeper.json", {
            "heartbeats": {}, "executed_ticks": {}, "tick_seq": 1,
            "pending_intent": {
                "tick_id": "tick-pending-party", "seq": 1,
                "actions": [["suspend", "machine-c",
                             "post_handover_suspend"]],
                "at": 330},
            "retired_boots": {}})
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "running"})
        run = self.runner(fake)
        self.assertEqual(
            run._rollback_protected_old_ids("machine-a"),
            {"machine-b", "machine-c"})
        self.assertEqual(
            run._rollback_protected_old_ids("machine-b"),
            {"machine-a", "machine-c"})
        self.assertEqual(
            run._rollback_protected_old_ids("machine-c"),
            {"machine-a", "machine-b"})
        # Restart: protection is derived from the record, and
        # the stored pending suspend of party c is discarded,
        # not replayed, while entry cannot resolve it.
        run = self.runner(fake)
        self.assertEqual(
            run._rollback_protected_old_ids("machine-a"),
            {"machine-b", "machine-c"})
        self.entry_fails = True
        r = run.tick(now=360)
        self.assertEqual(r["pending_discarded"],
                         "tick-pending-party")
        self.assertEqual(
            [c for c in fake.calls if c[0] == "suspend"], [])
        self.assertEqual(fake.states["machine-b"], "running")
        self.assertEqual(fake.states["machine-c"], "running")
        self.assertTrue(run._entry_rollback_needed)
        # Resolution lifts the protection.
        self.entry_fails = False
        self.entries = []
        r = run.tick(now=420)
        self.assertEqual(
            [(e["duty"], e.get("ready")) for e in self.entries],
            [("machine-a", True)])
        self.assertTrue(r["handover"]["entry_rolled_back"])
        self.assertFalse(run._entry_rollback_needed)
        self.assertEqual(
            run._rollback_protected_old_ids("machine-a"), set())

    # 4b. Chain: a->b unresolved, alternative a->c fails
    # pre-switch and inherits; a further alternative a->b fails
    # pre-switch and must inherit the whole chain (parties
    # still a/b/c, incl. c which the newest record never
    # names), across restarts, until entry recovers.
    def test_chained_inheritance_preserves_all_parties(self):
        self.entry_fails = True
        self.write_state("handover-state.json", {
            "active": self.active_record("machine-a", "machine-c"),
            "last": self.failed_record(verified_at=95)})
        self.entry_state("machine-a", 0, 90)
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "down",
                             "machine-c": "cooldown"})
        run = self.runner(fake)
        r = run.tick(now=120)  # a->c fails, inherits a->b
        last = r["handover"]
        self.assertEqual(last["entry_rollback_inherited_from"]
                         ["parties"],
                         ["machine-a", "machine-b", "machine-c"])
        # Next alternative a->b, loaded by a fresh keeper.
        self.write_state("handover-state.json", {
            "active": self.active_record("machine-a", "machine-b",
                                         created_at=130),
            "last": last})
        run = self.runner(fake)
        self.assertEqual(
            run._rollback_protected_old_ids("machine-a"),
            {"machine-b", "machine-c"})
        r = run.tick(now=180)  # a->b fails pre-switch (b down)
        last = r["handover"]
        self.assertEqual((last["phase"], last["from_id"],
                          last["to_id"]),
                         ("FAILED", "machine-a", "machine-b"))
        inherited = last["entry_rollback_inherited_from"]
        self.assertEqual((inherited["from_id"], inherited["to_id"]),
                         ("machine-a", "machine-c"))
        self.assertEqual(inherited["parties"],
                         ["machine-a", "machine-b", "machine-c"])
        self.assertTrue(run._entry_rollback_needed)
        # Restart + entry recovery: one force push resolves the
        # whole chain, booked to the actual serving machine.
        run = self.runner(fake)
        self.assertTrue(run._entry_rollback_needed)
        self.assertEqual(
            run._rollback_protected_old_ids("machine-a"),
            {"machine-b", "machine-c"})
        self.entry_fails = False
        self.entries = []
        r = run.tick(now=240)
        self.assertEqual(
            [(e["duty"], e.get("ready")) for e in self.entries],
            [("machine-a", True)])
        self.assertTrue(r["handover"]["entry_rolled_back"])
        self.assertEqual(
            r["handover"]["entry_rollback_resolved_to"], "machine-a")
        self.assertFalse(run._entry_rollback_needed)

    # 4c. Same-second retry reuses the handover id (same
    # shift/from/to, int(now) id): id equality must not skip
    # inheritance when the retry fails pre-switch.
    def test_same_second_same_id_retry_still_inherits(self):
        same_id = "handover-0-machine-a-machine-c-110"
        self.entry_fails = True
        self.write_state("handover-state.json", {
            "active": self.active_record(
                "machine-a", "machine-c", created_at=110,
                id=same_id),
            "last": self.failed_record(
                id=same_id, to_id="machine-c", created_at=110,
                switch_started_at=112, finished_at=115)})
        self.entry_state("machine-a", 0, 90)
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "down",
                             "machine-c": "cooldown"})
        run = self.runner(fake)
        r = run.tick(now=120)  # retry fails pre-switch
        last = r["handover"]
        self.assertEqual(last["id"], same_id)
        inherited = last["entry_rollback_inherited_from"]
        self.assertEqual(
            (inherited["id"], inherited["from_id"],
             inherited["to_id"], inherited["parties"]),
            (same_id, "machine-a", "machine-c",
             ["machine-a", "machine-c"]))
        self.assertTrue(run._entry_rollback_required(last))
        self.assertTrue(run._entry_rollback_needed)
        run = self.runner(fake)  # restart derives it again
        self.assertTrue(run._entry_rollback_needed)
        self.entry_fails = False
        self.entries = []
        r = run.tick(now=180)
        self.assertEqual(
            [(e["duty"], e.get("ready")) for e in self.entries],
            [("machine-a", True)])
        self.assertTrue(r["handover"]["entry_rolled_back"])
        self.assertFalse(run._entry_rollback_needed)

    # 5a. A non-terminal active record must not preset a booked
    # rollback resolution: that would erase its own switch
    # ambiguity before any force push lands.  Fail-Closed at
    # load (execute + handover mode raises).
    def test_nonterminal_active_preset_resolution_rejected(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        for over in (
                {"entry_rolled_back": True},
                {"entry_rolled_back": True,
                 "entry_rollback_resolved_to": "machine-a"},
                {"entry_rollback_resolved_to": "machine-a"}):
            with self.subTest(over=over), \
                    tempfile.TemporaryDirectory() as td:
                self.write_state("handover-state.json", {
                    "active": self.active_record(
                        "machine-a", "machine-b",
                        phase="WAIT_APP_READY", **over),
                    "last": None}, state_dir=td)
                with self.assertRaises(ValueError):
                    self.runner(fake, state_dir=td)

    # 5b. Terminal active promoted over an unresolved ``last``
    # inherits the obligation (parties merged, even when the
    # promoted record has its own switch obligation), across
    # restarts, instead of erasing it.
    def test_terminal_active_promotion_inherits_unresolved_last(self):
        self.entry_fails = True
        self.write_state("handover-state.json", {
            "active": self.active_record(
                "machine-a", "machine-c", phase="FAILED",
                finished_at=115),
            "last": self.failed_record(verified_at=95)})
        self.entry_state("machine-a", 0, 90)
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "down",
                             "machine-c": "cooldown"})
        run = self.runner(fake)
        self.assertIsNone(run._handover_active)
        last = run._handover_last
        self.assertEqual((last["phase"], last["to_id"]),
                         ("FAILED", "machine-c"))
        inherited = last["entry_rollback_inherited_from"]
        self.assertEqual((inherited["from_id"], inherited["to_id"],
                          inherited["parties"]),
                         ("machine-a", "machine-b",
                          ["machine-a", "machine-b", "machine-c"]))
        self.assertTrue(run._entry_rollback_needed)
        self.assertEqual(
            run._rollback_protected_old_ids("machine-a"),
            {"machine-b", "machine-c"})
        run = self.runner(fake)  # restart re-derives inheritance
        self.assertTrue(run._entry_rollback_needed)
        r = run.tick(now=120)  # entry down: still owed, no suspend
        self.assertTrue(run._entry_rollback_needed)
        self.assertEqual(
            [c for c in fake.calls if c[0] == "suspend"], [])
        self.entry_fails = False
        self.entries = []
        r = run.tick(now=180)
        self.assertEqual(
            [(e["duty"], e.get("ready")) for e in self.entries],
            [("machine-a", True)])
        self.assertTrue(r["handover"]["entry_rolled_back"])
        self.assertEqual(
            r["handover"]["entry_rollback_resolved_to"], "machine-a")
        self.assertFalse(run._entry_rollback_needed)
        # Own-obligation promotion merges parties too: serving
        # the old to machine b is a rollback party, protected
        # set is every other party.
        with tempfile.TemporaryDirectory() as td:
            self.write_state("handover-state.json", {
                "active": self.failed_record(
                    to_id="machine-c", created_at=110,
                    switch_started_at=112, finished_at=115),
                "last": self.failed_record(verified_at=95)},
                state_dir=td)
            run = self.runner(fake, state_dir=td)
            self.assertEqual(
                run._handover_last["entry_rollback_inherited_from"]
                ["parties"],
                ["machine-a", "machine-b", "machine-c"])
            self.assertTrue(
                run._rollback_pending_for_serving("machine-b"))
            self.assertEqual(
                run._rollback_protected_old_ids("machine-b"),
                {"machine-a", "machine-c"})
            run = self.runner(fake, state_dir=td)  # restart
            self.assertTrue(run._entry_rollback_needed)
            self.assertEqual(
                run._rollback_protected_old_ids("machine-b"),
                {"machine-a", "machine-c"})

    # 5c. Promotion that cannot inherit -- already claims a
    # booked resolution, or lacks finished_at for derivation --
    # Fail-Closes instead of erasing the unresolved ``last``.
    # A resolved ``last`` promotes as before (control).
    def test_terminal_active_promotion_fail_closed(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "down",
                             "machine-c": "cooldown"})
        for active in (
                self.active_record(
                    "machine-a", "machine-c", phase="FAILED",
                    finished_at=115, entry_rolled_back=True,
                    entry_rollback_resolved_to="machine-a"),
                self.active_record(
                    "machine-a", "machine-c", phase="COMPLETE",
                    finished_at=115, entry_rolled_back=True,
                    entry_rollback_resolved_to="machine-c"),
                self.active_record(
                    "machine-a", "machine-c", phase="FAILED")):
            with self.subTest(phase=active["phase"],
                              rolled=active.get("entry_rolled_back")), \
                    tempfile.TemporaryDirectory() as td:
                self.write_state("handover-state.json", {
                    "active": active,
                    "last": self.failed_record(verified_at=95)},
                    state_dir=td)
                with self.assertRaises(ValueError):
                    self.runner(fake, state_dir=td)
        with tempfile.TemporaryDirectory() as td:
            self.write_state("handover-state.json", {
                "active": self.active_record(
                    "machine-a", "machine-c", phase="FAILED",
                    finished_at=115, entry_rolled_back=True,
                    entry_rollback_resolved_to="machine-a"),
                "last": self.failed_record(
                    verified_at=95, entry_rolled_back=True,
                    entry_rollback_resolved_to="machine-a")},
                state_dir=td)
            run = self.runner(fake, state_dir=td)  # control: ok
            self.assertIsNone(run._handover_active)
            self.assertEqual(run._handover_last["to_id"], "machine-c")
            self.assertFalse(run._entry_rollback_needed)

    # 6. A terminal record carrying an UNRESOLVED entry rollback
    # without a valid finished_at Fail-Closes at load: restart
    # derivation keys on finished_at, so accepting it would
    # silently drop the obligation (no force push, no party
    # protection).  Covers own FAILED, inherited-only FAILED
    # and COMPLETE-inherited, in ``last`` and in the active slot
    # awaiting promotion.  Legacy compatibility: records owing
    # nothing (plain COMPLETE / pre-switch FAILED / booked
    # resolution) and non-terminal in-flight records legitimately
    # lack finished_at and still load.
    def test_terminal_unresolved_invalid_finished_at_fail_closed(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "down",
                             "machine-c": "cooldown"})
        inherited = {"id": "h-old-a-b", "from_id": "machine-a",
                     "to_id": "machine-b",
                     "parties": ["machine-a", "machine-b",
                                 "machine-c"]}

        def without_finished(record):
            record = dict(record)
            del record["finished_at"]
            return record

        bad = [
            ("last FAILED own, missing",
             {"active": None,
              "last": without_finished(self.failed_record())}),
            ("last FAILED own, null",
             {"active": None,
              "last": self.failed_record(finished_at=None)}),
            ("last FAILED own, string",
             {"active": None,
              "last": self.failed_record(finished_at="100")}),
            ("last FAILED own, negative",
             {"active": None,
              "last": self.failed_record(finished_at=-1)}),
            ("last FAILED own, NaN",
             {"active": None,
              "last": self.failed_record(
                  finished_at=float("nan"))}),
            ("last FAILED inherited-only, missing",
             {"active": None,
              "last": without_finished(self.failed_record(
                  from_id="machine-b", to_id="machine-c",
                  switch_started_at=None, entry_switched=False,
                  entry_channels=None,
                  entry_rollback_inherited_from=inherited))}),
            ("last COMPLETE inherited, missing",
             {"active": None,
              "last": without_finished(self.failed_record(
                  phase="COMPLETE", to_id="machine-c",
                  verified_at=95,
                  entry_rollback_inherited_from=inherited))}),
            ("last COMPLETE inherited, null",
             {"active": None,
              "last": self.failed_record(
                  phase="COMPLETE", to_id="machine-c",
                  verified_at=95, finished_at=None,
                  entry_rollback_inherited_from=inherited)}),
            ("active FAILED own, missing",
             {"active": without_finished(self.failed_record(
                  to_id="machine-c", created_at=110,
                  switch_started_at=112)),
              "last": None}),
            ("active FAILED inherited-only, missing",
             {"active": without_finished(self.failed_record(
                  from_id="machine-b", to_id="machine-c",
                  switch_started_at=None, entry_switched=False,
                  entry_channels=None,
                  entry_rollback_inherited_from=inherited)),
              "last": None}),
            ("active COMPLETE inherited, missing",
             {"active": without_finished(self.failed_record(
                  phase="COMPLETE", to_id="machine-c",
                  verified_at=95,
                  entry_rollback_inherited_from=inherited)),
              "last": None}),
            ("active FAILED own, missing, over unresolved last",
             {"active": without_finished(self.failed_record(
                  to_id="machine-c", created_at=110,
                  switch_started_at=112)),
              "last": self.failed_record(verified_at=95)}),
        ]
        for label, state in bad:
            for c in (handover_cfg(), cfg()):  # handover + legacy
                with self.subTest(label=label,
                                  handover=bool(c.get("handover"))), \
                        tempfile.TemporaryDirectory() as td:
                    self.write_state("handover-state.json", state,
                                     state_dir=td)
                    with self.assertRaises(ValueError) as cm:
                        self.runner(fake, c, state_dir=td)
                    self.assertIn("corrupt handover state",
                                  str(cm.exception))
        # Controls: nothing owed / not terminal yet / valid stamp.
        controls = [
            ("plain COMPLETE, no finished_at",
             {"active": None,
              "last": without_finished(self.failed_record(
                  phase="COMPLETE", to_id="machine-c",
                  verified_at=95))}, False),
            ("pre-switch FAILED, no finished_at",
             {"active": None,
              "last": without_finished(self.failed_record(
                  switch_started_at=None, entry_switched=False,
                  entry_channels=None))}, False),
            ("resolved FAILED, no finished_at",
             {"active": None,
              "last": without_finished(self.failed_record(
                  entry_rolled_back=True,
                  entry_rollback_resolved_to="machine-a"))}, False),
            ("unresolved FAILED, valid finished_at",
             {"active": None, "last": self.failed_record()}, True),
            ("non-terminal active switch, no finished_at",
             {"active": self.active_record(
                  "machine-a", "machine-c", phase="SWITCH_TRAFFIC",
                  switch_started_at=115),
              "last": None}, False),
        ]
        for label, state, needed in controls:
            with self.subTest(label=label), \
                    tempfile.TemporaryDirectory() as td:
                self.write_state("handover-state.json", state,
                                 state_dir=td)
                run = self.runner(fake, state_dir=td)
                self.assertEqual(run._entry_rollback_needed, needed)

    # 7. ANY handover load error Fail-Closes EVERY execute mode
    # (handover enabled, explicitly disabled, and legacy with no
    # handover section -- legacy still honours rollback
    # protection from the record), at construction and on the
    # per-tick reload; shadow only warns and keeps reporting.
    def test_handover_load_error_execute_fail_closed_shadow_warns(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        corrupt = [
            ("not json", "{not json"),
            ("bad record", json.dumps({
                "active": self.active_record(
                    "machine-a", "machine-b", created_at="x"),
                "last": None})),
            ("terminal unresolved, no finished_at", json.dumps({
                "active": None,
                "last": {k: v for k, v in
                         self.failed_record().items()
                         if k != "finished_at"}})),
        ]
        configs = [("handover", handover_cfg()),
                   ("handover disabled", handover_cfg(enabled=False)),
                   ("legacy", cfg())]
        for label, payload in corrupt:
            for cname, c in configs:
                with self.subTest(label=label, config=cname), \
                        tempfile.TemporaryDirectory() as td:
                    Path(td, "handover-state.json").write_text(payload)
                    with self.assertRaises(ValueError) as cm:
                        self.runner(fake, c, state_dir=td)
                    self.assertIn("corrupt handover state",
                                  str(cm.exception))
                    # Shadow: warns, still ticks, touches nothing.
                    self.entries = []
                    with self.assertLogs("tribox.keeper",
                                         level="WARNING") as logs:
                        shadow = KeeperRunner(
                            c, fake, state_dir=td, execute=False,
                            clock=lambda: 0.0, entry_push=self.push,
                            ready_probe=lambda mid: True)
                        r = shadow.tick(now=120)
                    self.assertTrue(any(
                        "corrupt handover state" in line
                        for line in logs.output))
                    self.assertTrue(r["shadow"])
                    self.assertEqual(r["serving"], "machine-a")
                    self.assertEqual(fake.calls, [])
                    self.assertEqual(self.entries, [])
        # Reload path: corruption appearing mid-run Fail-Closes
        # the next execute tick (legacy included) before any
        # platform/entry write; shadow keeps warning only.
        for cname, c in configs:
            with self.subTest(reload=cname), \
                    tempfile.TemporaryDirectory() as td:
                run = self.runner(fake, c, state_dir=td)
                run.tick(now=120)
                Path(td, "handover-state.json").write_text("{broken")
                fake.calls, self.entries = [], []
                with self.assertRaises(ValueError) as cm:
                    run.tick(now=180)
                self.assertIn("corrupt handover state",
                              str(cm.exception))
                self.assertEqual(fake.calls, [])
                self.assertEqual(self.entries, [])
            with self.subTest(reload_shadow=cname), \
                    tempfile.TemporaryDirectory() as td:
                shadow = KeeperRunner(
                    c, fake, state_dir=td, execute=False,
                    clock=lambda: 0.0, entry_push=self.push,
                    ready_probe=lambda mid: True)
                shadow.tick(now=120)
                Path(td, "handover-state.json").write_text("{broken")
                fake.calls, self.entries = [], []
                with self.assertLogs("tribox.keeper",
                                     level="WARNING") as logs:
                    r = shadow.tick(now=180)
                self.assertTrue(any(
                    "corrupt handover state" in line
                    for line in logs.output))
                self.assertTrue(r["shadow"])
                self.assertEqual(fake.calls, [])
                self.assertEqual(self.entries, [])
        # The save-failure recovery reload is no exception: a
        # handover record that turns corrupt there Fail-Closes
        # the execute tick instead of letting the tick-end entry
        # push proceed on the stale in-memory record.
        import runtime as rt
        from unittest import mock
        with tempfile.TemporaryDirectory() as td:
            self.ready["machine-b"] = False
            run = self.runner(fake, state_dir=td)
            run.tick(now=100 * 60)  # WAIT_APP_READY for b
            original = rt._atomic_write_json

            def corrupt_then_fail(path, payload):
                if path.name == "handover-state.json" and isinstance(
                        payload, dict) and (
                        payload.get("last") or {}).get(
                        "phase") == "FAILED":
                    Path(path).write_text("{torn")
                    raise OSError("disk full")
                return original(path, payload)

            with mock.patch.object(rt, "_atomic_write_json",
                                   corrupt_then_fail):
                with self.assertRaises(ValueError) as cm:
                    run.tick(now=106 * 60)  # FAILED save fails
            self.assertIn("corrupt handover state", str(cm.exception))
            self.assertNotIn(("suspend", "machine-a"), fake.calls)

    # 8. A NON-TERMINAL active handover under disabled/legacy
    # handover Fail-Closes every execute construction and
    # per-tick reload: there is no state machine to advance it,
    # and the legacy keeper plan must never execute over an
    # in-flight handover.  Shadow only warns and reports its
    # read-only plan.  Controls: the same record under enabled
    # handover loads for resumption, and a TERMINAL active
    # record under legacy still promotes (rollback derivation).
    def test_legacy_nonterminal_active_fail_closed_shadow_warns(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        configs = [("handover disabled", handover_cfg(enabled=False)),
                   ("legacy", cfg())]
        for cname, c in configs:
            for phase in ("PREPARE", "SWITCH_TRAFFIC", "DRAIN_OLD"):
                with self.subTest(config=cname, phase=phase), \
                        tempfile.TemporaryDirectory() as td:
                    self.write_state("handover-state.json", {
                        "active": self.active_record(
                            "machine-a", "machine-b", phase=phase),
                        "last": None}, state_dir=td)
                    fake.calls, self.entries = [], []
                    with self.assertRaises(ValueError) as cm:
                        self.runner(fake, c, state_dir=td)
                    self.assertIn("non-terminal active handover",
                                  str(cm.exception))
                    self.assertIn("disabled/legacy",
                                  str(cm.exception))
                    self.assertEqual(fake.calls, [])
                    self.assertEqual(self.entries, [])
                    # Shadow: warns, still ticks, touches nothing
                    # and leaves the state file byte-identical.
                    before = Path(
                        td, "handover-state.json").read_text()
                    with self.assertLogs("tribox.keeper",
                                         level="WARNING") as logs:
                        shadow = KeeperRunner(
                            c, fake, state_dir=td, execute=False,
                            clock=lambda: 0.0, entry_push=self.push,
                            ready_probe=lambda mid: True)
                        r = shadow.tick(now=120)
                    self.assertTrue(any(
                        "non-terminal active handover" in line
                        for line in logs.output))
                    self.assertTrue(r["shadow"])
                    self.assertEqual(r["serving"], "machine-a")
                    self.assertEqual(fake.calls, [])
                    self.assertEqual(self.entries, [])
                    self.assertEqual(
                        Path(td, "handover-state.json").read_text(),
                        before)
            # Reload path: the record appearing mid-run
            # Fail-Closes the next execute tick before any
            # platform/entry write; shadow keeps warning only.
            with self.subTest(reload=cname), \
                    tempfile.TemporaryDirectory() as td:
                run = self.runner(fake, c, state_dir=td)
                run.tick(now=120)
                self.write_state("handover-state.json", {
                    "active": self.active_record(
                        "machine-a", "machine-b",
                        phase="WAIT_APP_READY"),
                    "last": None}, state_dir=td)
                fake.calls, self.entries = [], []
                with self.assertRaises(ValueError) as cm:
                    run.tick(now=180)
                self.assertIn("non-terminal active handover",
                              str(cm.exception))
                self.assertEqual(fake.calls, [])
                self.assertEqual(self.entries, [])
            with self.subTest(reload_shadow=cname), \
                    tempfile.TemporaryDirectory() as td:
                shadow = KeeperRunner(
                    c, fake, state_dir=td, execute=False,
                    clock=lambda: 0.0, entry_push=self.push,
                    ready_probe=lambda mid: True)
                shadow.tick(now=120)
                self.write_state("handover-state.json", {
                    "active": self.active_record(
                        "machine-a", "machine-b",
                        phase="WAIT_APP_READY"),
                    "last": None}, state_dir=td)
                fake.calls, self.entries = [], []
                with self.assertLogs("tribox.keeper",
                                     level="WARNING") as logs:
                    r = shadow.tick(now=180)
                self.assertTrue(any(
                    "non-terminal active handover" in line
                    for line in logs.output))
                self.assertTrue(r["shadow"])
                self.assertEqual(fake.calls, [])
                self.assertEqual(self.entries, [])
        # Controls: enabled handover resumes the active record;
        # legacy promotes a terminal active record as before.
        with tempfile.TemporaryDirectory() as td:
            self.write_state("handover-state.json", {
                "active": self.active_record(
                    "machine-a", "machine-b", phase="WAIT_APP_READY"),
                "last": None}, state_dir=td)
            run = self.runner(fake, state_dir=td)
            self.assertEqual(run._handover_active["phase"],
                             "WAIT_APP_READY")
        with tempfile.TemporaryDirectory() as td:
            self.write_state("handover-state.json", {
                "active": self.failed_record(), "last": None},
                state_dir=td)
            run = self.runner(fake, cfg(), state_dir=td)
            self.assertIsNone(run._handover_active)
            self.assertEqual(run._handover_last["phase"], "FAILED")
            self.assertTrue(run._entry_rollback_needed)

    # 9. ``history: null`` (or absent) loads normalised to []
    # instead of crash-looping every transition/fail/complete
    # append on None; other non-list histories stay rejected.
    def test_history_null_normalised_no_crash_loop(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        # Fail path: WAIT_PROVIDER past its deadline appends the
        # FAILED history entry and commits a real list.
        self.write_state("handover-state.json", {
            "active": self.active_record(
                "machine-a", "machine-b", phase="WAIT_PROVIDER",
                created_at=0, resume_started_at=0, history=None),
            "last": None})
        run = self.runner(fake)
        self.assertEqual(run._handover_active["history"], [])
        r = run.tick(now=10000)
        self.assertEqual(r["handover"]["phase"], "FAILED")
        self.assertEqual(
            [h["phase"] for h in r["handover"]["history"]],
            ["FAILED"])
        self.assertNotIn(("suspend", "machine-a"), fake.calls)
        disk = json.loads(
            Path(self.tmp.name, "handover-state.json").read_text())
        self.assertIsInstance(disk["last"]["history"], list)
        run.tick(now=10120)  # next tick: no crash loop
        # Absent history on an active record advancing phases.
        with tempfile.TemporaryDirectory() as td:
            record = self.active_record(
                "machine-a", "machine-b", phase="PREPARE",
                created_at=100 * 60)
            del record["history"]
            self.write_state("handover-state.json", {
                "active": record, "last": None}, state_dir=td)
            fake2 = FakePlatform({"machine-a": "running",
                                  "machine-b": "suspended",
                                  "machine-c": "suspended"})
            run = self.runner(fake2, state_dir=td)
            self.assertEqual(run._handover_active["history"], [])
            run.tick(now=100 * 60)
            disk = json.loads(
                Path(td, "handover-state.json").read_text())
            record = disk["active"] or disk["last"]
            self.assertIsInstance(record["history"], list)
            self.assertTrue(record["history"])
        # Terminal ``last`` with history null: derivation and the
        # rollback booking both work, history stays a list.
        with tempfile.TemporaryDirectory() as td:
            self.write_state("handover-state.json", {
                "active": None,
                "last": self.failed_record(history=None)},
                state_dir=td)
            self.entry_state("machine-a", 0, 90, state_dir=td)
            self.entries = []
            run = self.runner(fake, state_dir=td)
            self.assertEqual(run._handover_last["history"], [])
            self.assertTrue(run._entry_rollback_needed)
            r = run.tick(now=120)
            self.assertTrue(r["handover"]["entry_rolled_back"])
            # (The tick may also complete an alternative handover
            # a->b, appending its phases; either way history is a
            # real list on disk, never the loaded null.)
            self.assertIsInstance(r["handover"]["history"], list)
            disk = json.loads(
                Path(td, "handover-state.json").read_text())
            self.assertIsInstance(disk["last"]["history"], list)
        # Non-list, non-null history is still corrupt.
        for history in ("x", {}, 123, [123]):
            with self.subTest(history=history), \
                    tempfile.TemporaryDirectory() as td:
                self.write_state("handover-state.json", {
                    "active": self.active_record(
                        "machine-a", "machine-b", history=history),
                    "last": None}, state_dir=td)
                with self.assertRaises(ValueError):
                    self.runner(fake, state_dir=td)

    # 10. cover_after is fully validated (prewarm requires an
    # integer shift_index; reason string-or-null; since finite
    # or null; rotation_duty a service machine or null) and
    # normalised to the known cover fields, so terminal
    # derivation / serving resolution never crash on it.
    def test_cover_after_full_validation_and_derivation(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})

        def complete(cover_after, **over):
            rec = self.failed_record(
                phase="COMPLETE", switch_started_at=80,
                verified_at=90, finished_at=100,
                cover_after=cover_after)
            rec.update(over)
            return rec

        def cover(**over):
            base = {"machine_id": "machine-b", "kind": "prewarm",
                    "reason": "handover_complete",
                    "rotation_duty": "machine-a",
                    "shift_index": 0, "since": 100}
            base.update(over)
            return base

        no_shift = cover()
        del no_shift["shift_index"]
        bad = [
            ("prewarm shift missing", no_shift),
            ("prewarm shift null", cover(shift_index=None)),
            ("prewarm shift bool", cover(shift_index=True)),
            ("prewarm shift float", cover(shift_index=0.0)),
            ("prewarm shift string", cover(shift_index="0")),
            ("prewarm shift NaN", cover(shift_index=float("nan"))),
            ("emergency shift string",
             cover(kind="emergency", shift_index="0")),
            ("reason int", cover(reason=123)),
            ("reason dict", cover(reason={"x": 1})),
            ("reason list", cover(reason=["x"])),
            ("reason bool", cover(reason=True)),
            ("since NaN", cover(since=float("nan"))),
            ("since inf", cover(since=float("inf"))),
            ("since -inf", cover(since=float("-inf"))),
            ("since negative", cover(since=-1)),
            ("since string", cover(since="100")),
            ("since bool", cover(since=True)),
            ("since list", cover(since=[100])),
            ("since huge int", cover(since=10 ** 400)),
            ("rotation_duty unknown",
             cover(rotation_duty="machine-x")),
            ("rotation_duty int", cover(rotation_duty=123)),
            ("rotation_duty dict", cover(rotation_duty={"x": 1})),
            ("machine unknown", cover(machine_id="machine-x")),
            ("kind bogus", cover(kind="bogus")),
            ("cover_after list", ["machine-b"]),
            ("cover_after string", "machine-b"),
        ]
        for label, cover_after in bad:
            with self.subTest(label=label), \
                    tempfile.TemporaryDirectory() as td:
                self.write_state("handover-state.json", {
                    "active": None, "last": complete(cover_after)},
                    state_dir=td)
                fake.calls, self.entries = [], []
                with self.assertRaises(ValueError) as cm:
                    self.runner(fake, state_dir=td)
                # NaN/Infinity values are rejected at parse time
                # (strict JSON) before cover_after validation.
                self.assertTrue(
                    "cover_after" in str(cm.exception)
                    or "non-finite" in str(cm.exception),
                    str(cm.exception))
                self.assertEqual(fake.calls, [])
        # Validation applies to the active slot too.
        with tempfile.TemporaryDirectory() as td:
            self.write_state("handover-state.json", {
                "active": self.active_record(
                    "machine-a", "machine-b",
                    cover_after=cover(reason={"x": 1})),
                "last": None}, state_dir=td)
            with self.assertRaises(ValueError):
                self.runner(fake, state_dir=td)
        # Shadow only warns on a bad cover_after and still ticks.
        with tempfile.TemporaryDirectory() as td:
            self.write_state("handover-state.json", {
                "active": None, "last": complete(no_shift)},
                state_dir=td)
            fake.calls, self.entries = [], []
            with self.assertLogs("tribox.keeper",
                                 level="WARNING") as logs:
                shadow = KeeperRunner(
                    handover_cfg(), fake, state_dir=td,
                    execute=False, clock=lambda: 0.0,
                    entry_push=self.push,
                    ready_probe=lambda mid: True)
                r = shadow.tick(now=120)
            self.assertTrue(any("cover_after" in line
                                for line in logs.output))
            self.assertTrue(r["shadow"])
            self.assertEqual(fake.calls, [])
            self.assertEqual(self.entries, [])
        # Null reason/since/rotation_duty are valid; unknown
        # keys are stripped on load, the derived cover serves,
        # and a restart keeps serving it.  (NaN/Infinity junk is
        # no longer stripped-and-accepted: strict parsing rejects
        # it as corrupt -- see test 11.)
        with tempfile.TemporaryDirectory() as td:
            self.write_state("handover-state.json", {
                "active": None,
                "last": complete(cover(
                    reason=None, since=None, rotation_duty=None,
                    junk=1, nested={"x": [1, 2]}))},
                state_dir=td)
            self.entries = []
            run = self.runner(fake, state_dir=td)
            self.assertEqual(
                set(run._handover_last["cover_after"]),
                {"machine_id", "kind", "reason", "rotation_duty",
                 "shift_index", "since"})
            r = run.tick(now=120)
            self.assertEqual(r["serving"], "machine-b")
            self.assertIsNone(run._cover["reason"])
            self.assertEqual(run._cover["shift_index"], 0)
            self.assertEqual(run._cover["since"], 120)
            serving = json.loads(
                Path(td, "serving-state.json").read_text())
            self.assertEqual(
                set(serving["cover"]),
                {"machine_id", "kind", "reason", "rotation_duty",
                 "shift_index", "since"})
            run = self.runner(fake, state_dir=td)  # restart
            self.assertEqual(run.tick(now=180)["serving"],
                             "machine-b")
        # Emergency cover_after may omit shift_index/reason/
        # since/rotation_duty: load fills them (shift from the
        # record) so derivation and resolution cannot crash.
        with tempfile.TemporaryDirectory() as td:
            self.write_state("handover-state.json", {
                "active": None,
                "last": complete({"machine_id": "machine-b",
                                  "kind": "emergency"})},
                state_dir=td)
            run = self.runner(fake, state_dir=td)
            self.assertEqual(run._cover["shift_index"], 0)
            self.assertIsNone(run._cover["reason"])
            self.assertIsNone(run._cover["since"])
            self.assertIsNone(run._cover["rotation_duty"])
            # Duty a recovered ready: emergency cover clears.
            self.assertEqual(run.tick(now=120)["serving"],
                             "machine-a")
            run = self.runner(fake, state_dir=td)  # restart
            self.assertEqual(run.tick(now=180)["serving"],
                             "machine-a")
        # Legacy COMPLETE without cover_after and a null record
        # shift_index derives a usable prewarm cover.
        with tempfile.TemporaryDirectory() as td:
            record = complete(None, shift_index=None)
            del record["cover_after"]
            self.write_state("handover-state.json", {
                "active": None, "last": record}, state_dir=td)
            run = self.runner(fake, state_dir=td)
            self.assertEqual(run._cover["shift_index"], 0)
            self.assertEqual(run._cover["reason"],
                             "handover_complete")
            self.assertEqual(run.tick(now=120)["serving"],
                             "machine-b")

    # 11. Schema normalisation + strict parsing for handover
    # records: unknown keys (deeply nested junk included) at
    # record / history-entry / inherited-marker level are
    # stripped on load so a transition/booking deepcopy and the
    # commit that re-persists the record cannot crash on them;
    # entry_destinations must map channel -> hash string; and
    # NaN/Infinity anywhere in the file (junk keys included) is
    # a clean corrupt-state error -- Fail-Closed in execute,
    # warn-and-tick in shadow -- never adopted or re-persisted.
    def test_handover_schema_strip_destinations_and_nonfinite(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})

        def deep(depth=600):
            junk = 1
            for _ in range(depth):
                junk = {"x": junk}
            return junk

        inherited = {"id": "h-old", "from_id": "machine-a",
                     "to_id": "machine-b",
                     "parties": ["machine-a", "machine-b",
                                 "machine-c"],
                     "junk": deep()}
        with tempfile.TemporaryDirectory() as td:
            self.write_state("handover-state.json", {
                "active": None,
                "last": self.failed_record(
                    entry_destinations={"callback": self.dest()},
                    entry_rollback_inherited_from=inherited,
                    history=[{"phase": "FAILED", "at": 100,
                              "note": "x", "junk": deep()}],
                    junk=deep())}, state_dir=td)
            self.entry_state("machine-a", 0, 90, state_dir=td)
            run = self.runner(fake, state_dir=td)
            self.assertNotIn("junk", run._handover_last)
            self.assertEqual(
                run._handover_last["history"],
                [{"phase": "FAILED", "at": 100, "note": "x"}])
            self.assertEqual(
                set(run._handover_last[
                    "entry_rollback_inherited_from"]),
                {"id", "from_id", "to_id", "parties"})
            self.assertEqual(
                run._handover_last["entry_destinations"],
                {"callback": self.dest()})
            # Rollback booking (deepcopy+commit) lands first; an
            # alternative handover may then complete in the same
            # tick and overwrite ``last`` -- either way no junk
            # survives to disk and nothing remains owed.
            run.tick(now=120)
            self.assertFalse(run._entry_rollback_needed)
            self.assertNotIn(
                '"junk"',
                Path(td, "handover-state.json").read_text())
        # An active record carrying deep junk advances phases
        # (transition deepcopy) instead of crash-looping.
        with tempfile.TemporaryDirectory() as td:
            fake2 = FakePlatform({"machine-a": "running",
                                  "machine-b": "suspended",
                                  "machine-c": "suspended"})
            self.write_state("handover-state.json", {
                "active": self.active_record(
                    "machine-a", "machine-b", phase="PREPARE",
                    created_at=100 * 60, junk=deep(),
                    history=[{"phase": "PREPARE", "at": 100 * 60,
                              "note": "", "junk": deep()}]),
                "last": None}, state_dir=td)
            run = self.runner(fake2, state_dir=td)
            run.tick(now=100 * 60)
            self.assertNotIn(
                '"junk"',
                Path(td, "handover-state.json").read_text())
        # entry_destinations / resolved_to schema violations are
        # corrupt (an unhashable resolved_to included: a clean
        # error, not a TypeError from the parties set test).
        bad = [
            ("destinations int value",
             {"entry_destinations": {"callback": 123}}),
            ("destinations nested value",
             {"entry_destinations": {"callback": {"x": 1}}}),
            ("destinations list value",
             {"entry_destinations": {"callback": ["x"]}}),
            ("destinations null value",
             {"entry_destinations": {"callback": None}}),
            ("destinations list",
             {"entry_destinations": ["callback"]}),
            ("destinations string",
             {"entry_destinations": "callback"}),
            ("resolved_to dict",
             {"entry_rolled_back": True,
              "entry_rollback_resolved_to": {"x": 1}}),
            ("resolved_to list",
             {"entry_rolled_back": True,
              "entry_rollback_resolved_to": ["machine-a"]}),
        ]
        for label, over in bad:
            with self.subTest(label=label), \
                    tempfile.TemporaryDirectory() as td:
                self.write_state("handover-state.json", {
                    "active": None,
                    "last": self.failed_record(**over)},
                    state_dir=td)
                fake.calls, self.entries = [], []
                with self.assertRaises(ValueError) as cm:
                    self.runner(fake, state_dir=td)
                self.assertIn("corrupt handover state",
                              str(cm.exception))
                self.assertEqual(fake.calls, [])
        # NaN/Infinity anywhere -- record junk, history junk,
        # inherited junk, cover_after junk, a destinations value
        # -- rejects the whole file at parse time.
        nonfinite = [
            ("record junk NaN",
             self.failed_record(junk=float("nan"))),
            ("record junk Infinity",
             self.failed_record(junk=float("inf"))),
            ("history junk -Infinity",
             self.failed_record(history=[
                 {"phase": "FAILED", "at": 100, "note": "x",
                  "junk": float("-inf")}])),
            ("inherited junk NaN",
             self.failed_record(
                 entry_rollback_inherited_from=dict(
                     inherited, junk=float("nan")))),
            ("destinations NaN value",
             self.failed_record(
                 entry_destinations={"callback": float("nan")})),
        ]
        for label, record in nonfinite:
            with self.subTest(label=label), \
                    tempfile.TemporaryDirectory() as td:
                self.write_state("handover-state.json", {
                    "active": None, "last": record}, state_dir=td)
                fake.calls, self.entries = [], []
                with self.assertRaises(ValueError) as cm:
                    self.runner(fake, state_dir=td)
                self.assertIn("corrupt handover state",
                              str(cm.exception))
                self.assertIn("non-finite", str(cm.exception))
                self.assertEqual(fake.calls, [])
                # Shadow only warns and still ticks, touching
                # nothing.
                with self.assertLogs("tribox.keeper",
                                     level="WARNING") as logs:
                    shadow = KeeperRunner(
                        handover_cfg(), fake, state_dir=td,
                        execute=False, clock=lambda: 0.0,
                        entry_push=self.push,
                        ready_probe=lambda mid: True)
                    r = shadow.tick(now=120)
                self.assertTrue(any(
                    "corrupt handover state" in line
                    for line in logs.output))
                self.assertTrue(r["shadow"])
                self.assertEqual(fake.calls, [])
                self.assertEqual(self.entries, [])

    # 12. Node-health and the serving cover get the same schema
    # normalisation as handover records / cover_after: unknown
    # keys (deep junk included) stripped, known fields validated
    # with each loader's existing semantics (node-health corrupt
    # = Fail-Closed execute+handover, warn in shadow/legacy;
    # serving cover malformed = ignored), NaN/Infinity rejected
    # at parse time, and a serving emergency cover may omit
    # shift_index/reason/since/rotation_duty like cover_after.
    def test_node_health_and_serving_cover_schema_normalisation(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})

        def deep(depth=600):
            junk = 1
            for _ in range(depth):
                junk = {"x": junk}
            return junk

        with tempfile.TemporaryDirectory() as td:
            self.write_state("node-health.json", {"nodes": {
                "machine-b": {"excluded_until": 10000,
                              "last_failure_at": 90, "cleared_at": 0,
                              "failures": 2, "last_error": "boom",
                              "junk": deep()},
                "machine-x": {"junk": deep()}}}, state_dir=td)
            run = self.runner(fake, state_dir=td)
            self.assertEqual(run._node_health, {
                "machine-b": {"excluded_until": 10000,
                              "last_failure_at": 90, "cleared_at": 0,
                              "failures": 2, "last_error": "boom"},
                "machine-x": {}})
            self.assertEqual(run.excluded_nodes(120),
                             {"machine-b": 10000.0})
            # Commit path (deepcopy + persist) carries no junk.
            self.assertTrue(run._clear_node_fault("machine-b",
                                                  now=120))
            self.assertNotIn(
                '"junk"', Path(td, "node-health.json").read_text())
        # NaN junk in node-health: corrupt, not stripped-accepted.
        with tempfile.TemporaryDirectory() as td:
            self.write_state("node-health.json", {"nodes": {
                "machine-b": {"excluded_until": 10000,
                              "junk": float("nan")}}}, state_dir=td)
            with self.assertRaises(ValueError) as cm:
                self.runner(fake, state_dir=td)
            self.assertIn("corrupt node-health state",
                          str(cm.exception))
            with self.assertLogs("tribox.keeper",
                                 level="WARNING") as logs:
                shadow = KeeperRunner(
                    handover_cfg(), fake, state_dir=td,
                    execute=False, clock=lambda: 0.0,
                    entry_push=self.push,
                    ready_probe=lambda mid: True)
                r = shadow.tick(now=0)
            self.assertTrue(any("corrupt node-health state" in line
                                for line in logs.output))
            self.assertEqual(r["serving"], "machine-a")
            # Legacy execute ignores node-health (warn only).
            run = self.runner(fake, cfg(), state_dir=td)
            self.assertEqual(run.tick(now=0)["serving"],
                             "machine-a")
        # Serving cover: deep unknown junk stripped, missing
        # auxiliary fields filled exactly like cover_after.
        with tempfile.TemporaryDirectory() as td:
            fake2 = FakePlatform({"machine-a": "cooldown",
                                  "machine-b": "running",
                                  "machine-c": "suspended"})
            self.write_state("serving-state.json", {
                "cover": {"machine_id": "machine-b",
                          "kind": "emergency", "junk": deep()},
                "cover_cleared_at": 0}, state_dir=td)
            run = self.runner(fake2, state_dir=td)
            self.assertEqual(run._cover, {
                "machine_id": "machine-b", "kind": "emergency",
                "reason": None, "rotation_duty": None,
                "shift_index": 0, "since": None})
            self.assertEqual(run.tick(now=0)["serving"],
                             "machine-b")
            serving = json.loads(
                Path(td, "serving-state.json").read_text())
            self.assertEqual(
                set(serving["cover"]),
                {"machine_id", "kind", "reason", "rotation_duty",
                 "shift_index", "since"})
            self.assertNotIn(
                '"junk"',
                Path(td, "serving-state.json").read_text())
        # Malformed auxiliary fields: cover ignored (existing
        # serving-state semantics), duty serves, no crash.
        def cover(**over):
            base = {"machine_id": "machine-b", "kind": "emergency",
                    "reason": "duty_unavailable_cover",
                    "rotation_duty": "machine-a",
                    "shift_index": 0, "since": 0}
            base.update(over)
            return base

        no_shift = cover(kind="prewarm")
        del no_shift["shift_index"]
        for label, bad_cover in [
                ("reason dict", cover(reason={"x": 1})),
                ("reason deep", cover(reason=deep())),
                ("since string", cover(since="0")),
                ("since huge int", cover(since=10 ** 400)),
                ("rotation unknown", cover(rotation_duty="machine-x")),
                ("prewarm shift missing", no_shift),
                ("kind bogus", cover(kind="bogus"))]:
            with self.subTest(label=label), \
                    tempfile.TemporaryDirectory() as td:
                self.write_state("serving-state.json", {
                    "cover": bad_cover, "cover_cleared_at": 0},
                    state_dir=td)
                run = self.runner(fake, state_dir=td)
                self.assertIsNone(run._cover)
                self.assertEqual(run.tick(now=0)["serving"],
                                 "machine-a")
        # NaN junk in serving-state: strict parse rejects the
        # file, the cover is ignored, the tick proceeds.
        with tempfile.TemporaryDirectory() as td:
            self.write_state("serving-state.json", {
                "cover": cover(junk=float("inf")),
                "cover_cleared_at": 0}, state_dir=td)
            run = self.runner(fake, state_dir=td)
            self.assertIsNone(run._cover)
            self.assertEqual(run.tick(now=0)["serving"],
                             "machine-a")

    # 13. Pathologically deep nesting in ANY state file becomes
    # that loader's usual corrupt/ignore outcome, never a
    # RecursionError crash: shadow construction + tick survive
    # every file at once and touch nothing; execute Fail-Closes
    # on the corrupt-class files (handover, node-health, duty,
    # keeper, fence, counters/entry-at via their stored errors)
    # and ignores the advisory ones (entry/serving/startup).
    def test_deep_nesting_loaders_corrupt_or_ignore_shadow_ok(self):
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "running",
                             "machine-c": "suspended"})
        deep_text = ('{"junk":' + '{"x":' * 20000 + "1"
                     + "}" * 20000 + "}")
        state_files = [
            "fence.json", "heartbeat-seq.json", "tick-counter.json",
            "duty-state.json", "entry-state.json", "entry-at.json",
            "serving-state.json", "handover-state.json",
            "startup-stats.json", "node-health.json", "keeper.json"]
        with tempfile.TemporaryDirectory() as td:
            for name in state_files:
                Path(td, name).write_text(deep_text)
            fake.calls, self.entries = [], []
            with self.assertLogs("tribox.keeper",
                                 level="WARNING") as logs:
                shadow = KeeperRunner(
                    handover_cfg(), fake, state_dir=td,
                    execute=False, clock=lambda: 0.0,
                    entry_push=self.push,
                    ready_probe=lambda mid: True)
                r = shadow.tick(now=120)
            self.assertTrue(r["shadow"])
            self.assertEqual(r["serving"], "machine-a")
            self.assertEqual(fake.calls, [])
            self.assertEqual(self.entries, [])
            self.assertTrue(any("corrupt handover state" in line
                                for line in logs.output))
            self.assertTrue(any("corrupt duty-state" in line
                                for line in logs.output))
            # Shadow wrote nothing: files byte-identical.
            for name in state_files:
                self.assertEqual(Path(td, name).read_text(),
                                 deep_text)
        # Execute: corrupt-class loaders Fail-Close cleanly.
        for name, needle in [
                ("handover-state.json", "corrupt handover state"),
                ("duty-state.json", "corrupt duty-state"),
                ("node-health.json", "corrupt node-health state")]:
            with self.subTest(file=name), \
                    tempfile.TemporaryDirectory() as td:
                Path(td, name).write_text(deep_text)
                with self.assertRaises(ValueError) as cm:
                    self.runner(fake, state_dir=td)
                self.assertIn(needle, str(cm.exception))
        for name in ("keeper.json", "fence.json"):
            with self.subTest(file=name), \
                    tempfile.TemporaryDirectory() as td:
                Path(td, name).write_text(deep_text)
                with self.assertRaises(ValueError):
                    self.runner(fake, state_dir=td)
        # Counter / entry-at corruption is stored as the loader
        # error that Fail-Closes their first use, not a crash at
        # construction and never a silent reset.
        with tempfile.TemporaryDirectory() as td:
            for name in ("heartbeat-seq.json", "tick-counter.json",
                         "entry-at.json"):
                Path(td, name).write_text(deep_text)
            run = self.runner(fake, state_dir=td)
            self.assertIn("corrupt", run._seq_error)
            self.assertIn("corrupt", run._tick_counter_error)
            self.assertIn("corrupt", run._entry_at_error)
        # Advisory loaders ignore the deep file and the tick
        # proceeds on live state.
        with tempfile.TemporaryDirectory() as td:
            for name in ("entry-state.json",
                         "serving-state.json", "startup-stats.json"):
                Path(td, name).write_text(deep_text)
            run = self.runner(fake, state_dir=td)
            self.assertEqual(run._entry_done, {})
            self.assertIsNone(run._cover)
            self.assertEqual(run.tick(now=0)["serving"],
                             "machine-a")
        # Moderately nested junk inside an entry-state key (the
        # decoder accepts it, deepcopy would not) drops that
        # channel record -- file stays "present" -- and the
        # entry push re-lands instead of crashing.
        with tempfile.TemporaryDirectory() as td:
            junk = 1
            for _ in range(600):
                junk = {"x": junk}
            self.write_state("entry-state.json", {"callback": {
                "key": ["machine-a", 1, 0, junk, True],
                "at": 0, "since": 0}}, state_dir=td)
            self.entries = []
            run = self.runner(fake, state_dir=td)
            self.assertEqual(run._entry_done, {})
            self.assertEqual(run._entry_state_status, "present")
            self.assertEqual(run.tick(now=0)["serving"],
                             "machine-a")
            self.assertEqual(
                [(e["duty"], e.get("ready")) for e in self.entries],
                [("machine-a", True)])



class TestHttpPostTotalDeadlineAndNoProxy(unittest.TestCase):
    """_http_post_json: total-deadline watchdog (slow drip in
    headers or body cannot pin the tick) + ProxyHandler({})
    (bearer never routed through the environment proxy)."""

    def _opener(self, open_fn, captured):
        class Opener:
            def open(self, req, timeout=None):
                captured["timeout"] = timeout
                return open_fn(req)
        return Opener()

    def test_no_environment_proxy_handler(self):
        import os
        import runtime
        from unittest import mock
        captured = {}

        class Resp:
            status = 200
            def read(self, n):
                return b""
            def __enter__(self):
                return self
            def __exit__(self, *a):
                return False

        def fake_build_opener(*handlers):
            captured["handlers"] = handlers
            return self._opener(lambda req: Resp(), captured)

        with mock.patch.dict(os.environ, {
                "https_proxy": "http://proxy.invalid:8080",
                "HTTPS_PROXY": "http://proxy.invalid:8080"}), \
                mock.patch.object(runtime.urllib.request,
                                  "build_opener", fake_build_opener):
            status = runtime._http_post_json(
                "https://sentinel.provider.internal/heartbeat", {},
                "tok-0123456789abcdef")
        self.assertEqual(status, 200)
        proxies = [hd for hd in captured["handlers"]
                   if isinstance(hd, runtime.urllib.request.ProxyHandler)]
        self.assertEqual(len(proxies), 1)
        self.assertEqual(proxies[0].proxies, {})

    def test_slow_drip_headers_and_body_hit_total_deadline(self):
        import runtime
        import time as _time
        from unittest import mock

        class SlowResp:
            status = 200
            def read1(self, n):
                _time.sleep(0.15)  # drip: each recv "succeeds"
                return b"x"
            def close(self):
                pass
            def __enter__(self):
                return self
            def __exit__(self, *a):
                return False

        def slow_open(req):
            _time.sleep(2)  # headers drip past the deadline
            return SlowResp()

        for open_fn in (slow_open, lambda req: SlowResp()):
            captured = {}
            with mock.patch.object(
                    runtime.urllib.request, "build_opener",
                    return_value=self._opener(open_fn, captured)):
                started = _time.monotonic()
                with self.assertRaises(TimeoutError):
                    runtime._http_post_json(
                        "https://entry.provider.internal/hook", {},
                        "tok-0123456789abcdef", timeout_seconds=0.35)
                # Freed at the total deadline, not whenever the
                # peer finishes dripping.
                self.assertLess(_time.monotonic() - started, 1.5)

    def test_bad_timeout_refused_before_network(self):
        import runtime
        from unittest import mock
        with mock.patch.object(runtime.urllib.request,
                               "build_opener") as build:
            for bad in (0, -1, float("nan"), float("inf"), True,
                        "10", 3601, 10 ** 400):
                with self.assertRaises(ValueError):
                    runtime._http_post_json(
                        "https://entry.provider.internal/hook", {},
                        "tok", timeout_seconds=bad)
            build.assert_not_called()


class TestHolderPlaceholderAndExplicitExecute(unittest.TestCase):
    PLACEHOLDERS = ("keeper-main-CHANGE-ME", "keeper-change-me-1",
                    "CHANGE-ME", "placeholder-keeper", "your-holder",
                    "example-1", "todo-keeper", "replace-me-x",
                    "changeme1")
    REAL = ("keeper-main", "keeper-a1", "keeper-todo",
            "myxxxkeeper", "host-01")

    def test_runtime_execute_refuses_placeholder_shadow_allows(self):
        import runtime
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        for holder in self.PLACEHOLDERS:
            self.assertTrue(
                runtime._is_placeholder_holder_id(holder), holder)
            with tempfile.TemporaryDirectory() as td:
                with self.assertRaises(ValueError) as cm:
                    KeeperRunner(cfg(), fake, state_dir=td,
                                 execute=True, holder_id=holder)
                self.assertIn("placeholder", str(cm.exception))
                # Shadow is read-only: allowed, writes nothing.
                run = KeeperRunner(cfg(), fake,
                                   state_dir=str(Path(td, "shadow")),
                                   execute=False, holder_id=holder)
                self.assertEqual(run.holder_id, holder)
        for holder in self.REAL:
            self.assertFalse(
                runtime._is_placeholder_holder_id(holder), holder)
            with tempfile.TemporaryDirectory() as td:
                KeeperRunner(cfg(), fake, state_dir=td,
                             execute=True, holder_id=holder)

    def test_resolve_holder_placeholder_not_explicit_no_fallthrough(self):
        import keeper_main
        import os
        from types import SimpleNamespace
        from unittest import mock
        # Flag placeholder wins over a real env value (the
        # unfinished edit must surface, not be papered over).
        with mock.patch.dict(os.environ,
                             {"KEEPER_HOLDER_ID": "keeper-real"}):
            holder, explicit = keeper_main._resolve_holder_id(
                SimpleNamespace(holder_id="keeper-main-CHANGE-ME"),
                {})
        self.assertEqual((holder, explicit),
                         ("keeper-main-CHANGE-ME", False))
        # Lowercase template in env (the old case-sensitive
        # CHANGE-ME check accepted this as explicit).
        with mock.patch.dict(os.environ,
                             {"KEEPER_HOLDER_ID": "keeper-change-me"}):
            holder, explicit = keeper_main._resolve_holder_id(
                SimpleNamespace(holder_id=None), {})
        self.assertFalse(explicit)
        # Config placeholder likewise; real values explicit.
        with mock.patch.dict(os.environ, {}, clear=True):
            holder, explicit = keeper_main._resolve_holder_id(
                SimpleNamespace(holder_id=None),
                {"keeper": {"holder_id": "your-holder"}})
            self.assertFalse(explicit)
            holder, explicit = keeper_main._resolve_holder_id(
                SimpleNamespace(holder_id=None),
                {"keeper": {"holder_id": "keeper-real"}})
            self.assertEqual((holder, explicit),
                             ("keeper-real", True))
            holder, explicit = keeper_main._resolve_holder_id(
                SimpleNamespace(holder_id=None), {})
            self.assertFalse(explicit)  # hostname-derived

    def test_preflight_non_explicit_holder_refuses_execute(self):
        import keeper_main
        errors, warnings = keeper_main.preflight(
            cfg(), execute=True, holder_explicit=False,
            holder_id="keeper-main-CHANGE-ME")
        self.assertTrue(any("placeholder" in e
                            and "refusing --execute" in e
                            for e in errors), errors)
        errors, warnings = keeper_main.preflight(
            cfg(), execute=True, holder_explicit=False,
            holder_id="keeper-somehost")
        self.assertTrue(any("derived from hostname" in e
                            and "refusing --execute" in e
                            for e in errors), errors)
        # Shadow / --check only warn.
        for kw in ({"execute": False}, {"execute": True,
                                        "check": True}):
            errors, warnings = keeper_main.preflight(
                cfg(), holder_explicit=False,
                holder_id="keeper-main-CHANGE-ME", **kw)
            self.assertFalse(any("holder id" in e for e in errors))
            self.assertTrue(any("holder id" in w and "placeholder" in w
                                for w in warnings), warnings)
        errors, warnings = keeper_main.preflight(
            cfg(), execute=True, holder_explicit=True,
            holder_id="keeper-real")
        self.assertFalse(any("holder id" in e for e in errors))
        self.assertFalse(any("holder id" in w for w in warnings))


class TestEnvDuplicateAndEscapeSinglePass(unittest.TestCase):
    def test_duplicate_key_errors_nothing_applied_no_values(self):
        import keeper_main
        import os
        from unittest import mock
        with tempfile.TemporaryDirectory() as td:
            env = Path(td, ".env")
            env.write_text(
                "FIRST=applied-maybe\n"
                "SECRET_KEY=first-secret-value\n"
                "export SECRET_KEY=second-secret-value\n",
                encoding="utf-8")
            with mock.patch.dict(os.environ, {}, clear=True):
                with self.assertRaises(ValueError) as cm:
                    keeper_main._load_env_file(env)
                # Nothing applied; neither value leaks.
                self.assertEqual(dict(os.environ), {})
            msg = str(cm.exception)
            self.assertIn("duplicate", msg)
            self.assertIn("SECRET_KEY", msg)
            self.assertNotIn("first-secret-value", msg)
            self.assertNotIn("second-secret-value", msg)
            # Duplicate is an error even when the real
            # environment already provides the key.
            with mock.patch.dict(os.environ,
                                 {"SECRET_KEY": "real-env"}):
                with self.assertRaises(ValueError):
                    keeper_main._load_env_file(env)
            # And main() exits 2, no traceback, no guessing.
            self.assertEqual(keeper_main.main(
                ["--config", f"{td}/config.json",
                 "--env-file", str(env)]), 2)

    def test_double_quote_escapes_single_pass(self):
        import keeper_main
        import os
        from unittest import mock
        with tempfile.TemporaryDirectory() as td:
            env = Path(td, ".env")
            env.write_text(
                'A="a\\\\nb"\n'   # file: a\\nb -> a\nb literal
                'B="a\\nb"\n'     # file: a\nb  -> a<LF>b
                'C="a\\\\\\"b"\n'  # file: a\\\"b -> a\"b
                'D="a\\"b"\n'     # file: a\"b  -> a"b
                'E="a\\\\b"\n'    # file: a\\b  -> a\b
                'F="a\\db"\n'     # unknown escape kept verbatim
                "G='a\\nb'\n",    # single quotes literal
                encoding="utf-8")
            with mock.patch.dict(os.environ, {}, clear=True):
                keeper_main._load_env_file(env)
                self.assertEqual(os.environ["A"], "a\\nb")
                self.assertEqual(os.environ["B"], "a\nb")
                self.assertEqual(os.environ["C"], 'a\\"b')
                self.assertEqual(os.environ["D"], 'a"b')
                self.assertEqual(os.environ["E"], "a\\b")
                self.assertEqual(os.environ["F"], "a\\db")
                self.assertEqual(os.environ["G"], "a\\nb")


class TestRuntimeStateBoundedReadCorruptRouting(unittest.TestCase):
    def test_fifo_and_oversize_state_files_are_corrupt(self):
        import os
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        with tempfile.TemporaryDirectory() as td:
            # Duty-state FIFO: execute Fail-Closes as corrupt,
            # promptly (no hang); shadow warns and stays up.
            os.mkfifo(Path(td, "duty-state.json"))
            with self.assertRaises(ValueError) as cm:
                KeeperRunner(cfg(), fake, state_dir=td,
                             execute=True)
            self.assertIn("corrupt duty-state", str(cm.exception))
            run = KeeperRunner(cfg(), fake, state_dir=td,
                               execute=False)
            self.assertIn("corrupt duty-state",
                          run._duty_state_error)
        with tempfile.TemporaryDirectory() as td:
            # Oversize counter: corrupt, never reset to 0.
            Path(td, "heartbeat-seq.json").write_bytes(
                b" " * (1024 * 1024 + 1))
            run = KeeperRunner(cfg(), fake, state_dir=td,
                               execute=False)
            self.assertIn("corrupt heartbeat seq state",
                          run._seq_error)
            with self.assertRaises(ValueError):
                run._next_seq()
        with tempfile.TemporaryDirectory() as td:
            # Keeper ledger FIFO: pending-intent read is corrupt
            # Fail-Closed, not "no pending".
            os.mkfifo(Path(td, "keeper.json"))
            run = KeeperRunner(cfg(), fake, state_dir=td,
                               execute=False)
            with self.assertRaises(ValueError) as cm:
                run._pending_intent()
            self.assertIn("corrupt keeper state",
                          str(cm.exception))
        with tempfile.TemporaryDirectory() as td:
            # Entry-state FIFO: present-but-corrupt (re-push),
            # never "missing" (which would enable the fallback).
            os.mkfifo(Path(td, "entry-state.json"))
            run = KeeperRunner(cfg(), fake, state_dir=td,
                               execute=False)
            self.assertEqual(run._entry_done, {})
            self.assertEqual(run._entry_state_status, "present")



class TestHolderExecuteAndPathAlias(unittest.TestCase):
    """KeeperRunner holder default None / execute bool /
    entry-target vs state alias / handover caps."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.fake = FakePlatform({"machine-a": "suspended",
                                  "machine-b": "suspended",
                                  "machine-c": "suspended"})

    def _cfg_no_holder(self):
        c = cfg()
        c["keeper"] = {"fail_closed": True, "tick_seconds": 60,
                       "suspend_after_minutes": 5}
        return c

    def test_execute_without_explicit_holder_refused(self):
        with self.assertRaises(ValueError) as cm:
            KeeperRunner(self._cfg_no_holder(), self.fake,
                         state_dir=self.tmp.name, execute=True)
        self.assertIn("holder_id is required", str(cm.exception))
        # Shadow without a holder still constructs (label only).
        run = KeeperRunner(self._cfg_no_holder(), self.fake,
                           state_dir=self.tmp.name, execute=False)
        self.assertEqual(run.holder_id, "keeper-main")
        # Explicit argument and explicit config holder both work.
        KeeperRunner(self._cfg_no_holder(), self.fake,
                     state_dir=self.tmp.name, execute=True,
                     holder_id="keeper-one")
        KeeperRunner(cfg(), self.fake, state_dir=self.tmp.name,
                     execute=True)  # keeper.holder_id in cfg()
        # Placeholder config holder still refused under execute.
        c = self._cfg_no_holder()
        c["keeper"]["holder_id"] = "keeper-main-CHANGE-ME"
        with self.assertRaises(ValueError):
            KeeperRunner(c, self.fake, state_dir=self.tmp.name,
                         execute=True)

    def test_execute_must_be_bool(self):
        for bad in ("false", "true", 1, 0, None, []):
            with self.subTest(execute=bad):
                with self.assertRaises(ValueError) as cm:
                    KeeperRunner(cfg(), self.fake,
                                 state_dir=self.tmp.name,
                                 execute=bad)
                self.assertIn("execute must be true/false",
                              str(cm.exception))

    def test_entry_target_aliasing_state_refused(self):
        import os as _os
        state = Path(self.tmp.name) / "state"
        state.mkdir()
        for target in (state / "fence.json",
                       state / "." / "handover-state.json",
                       state):
            c = cfg(); c["entry"] = {"target_file": str(target)}
            with self.subTest(target=target):
                with self.assertRaises(ValueError) as cm:
                    KeeperRunner(c, self.fake, state_dir=str(state),
                                 execute=False)
                self.assertIn("entry.target_file",
                              str(cm.exception))
        # Hardlink to a state file under another name.
        fence = state / "fence.json"
        fence.write_text("{}", encoding="utf-8")
        link = Path(self.tmp.name) / "entry.json"
        _os.link(fence, link)
        c = cfg(); c["entry"] = {"target_file": str(link)}
        with self.assertRaises(ValueError):
            KeeperRunner(c, self.fake, state_dir=str(state),
                         execute=False)
        # The templates' own entry.json inside state_dir is fine.
        c = cfg()
        c["entry"] = {"target_file": str(state / "entry.json")}
        KeeperRunner(c, self.fake, state_dir=str(state),
                     execute=False)

    def test_handover_giants_refused_in_runner(self):
        for key, bad in (("drain_seconds", 1e308),
                         ("entry_timeout_seconds", 3601),
                         ("fault_exclude_minutes", 100001),
                         ("startup_margin_seconds", 3601)):
            c = cfg()
            c["handover"] = {"enabled": True, key: bad}
            with self.subTest(key=key):
                with self.assertRaises(ValueError) as cm:
                    KeeperRunner(c, self.fake,
                                 state_dir=self.tmp.name,
                                 execute=False)
                self.assertIn(f"handover.{key}",
                              str(cm.exception))

    def test_runtime_path_pairwise_alias_preflight(self):
        import keeper_main
        root = Path(self.tmp.name)
        state = root / "state"
        state.mkdir()
        config = root / "config.json"
        config.write_text("{}")
        env = root / ".env"
        env.write_text("")
        c = cfg()
        # config == env (same file, two spellings) refused.
        errors, _ = keeper_main.preflight(
            c, state_dir=str(state), config_path=str(config),
            env_path=str(root / "." / "config.json"))
        self.assertTrue(any("alias" in e for e in errors), errors)
        # config aliasing a keeper state file refused.
        errors, _ = keeper_main.preflight(
            c, state_dir=str(state),
            config_path=str(state / "keeper.json"),
            env_path=str(env))
        self.assertTrue(any("alias" in e for e in errors), errors)
        # entry.target_file aliasing config/env/state refused.
        for target in (config, env, state / "fence.json", state):
            c2 = cfg()
            c2["entry"] = {"target_file": str(target)}
            errors, _ = keeper_main.preflight(
                c2, state_dir=str(state),
                config_path=str(config), env_path=str(env))
            self.assertTrue(any("alias" in e for e in errors),
                            (target, errors))
        # Legitimate layout: distinct files, entry in state dir.
        c["entry"] = {"target_file": str(state / "entry.json")}
        errors, _ = keeper_main.preflight(
            c, state_dir=str(state), config_path=str(config),
            env_path=str(env))
        self.assertFalse(any("alias" in e for e in errors), errors)
        # main() refuses config==env before loading either (2).
        self.assertEqual(keeper_main.main(
            ["--config", str(config), "--env-file", str(config),
             "--state-dir", str(state), "--once"]), 2)


class TestEnvHostConflictAndGeneratedModes(unittest.TestCase):
    """Host env vs .env disagreement is never silent, and
    generated files carrying ids/direct links are not
    world-readable."""

    def test_sensitive_conflict_errors_no_values_nothing_applied(self):
        import contextlib
        import io
        import keeper_main
        import os
        from unittest import mock
        with tempfile.TemporaryDirectory() as td:
            env = Path(td, ".env")
            env.write_text(
                "KEEPER_HOLDER_ID=file-holder\n"
                "ACCOUNT_A_API_KEY=file-value-1\n"
                "ACCOUNT_A_API_BASE=https://file.provider.internal\n"
                "ACCOUNT_A_MACHINE_ID=file-machine\n"
                "PLAIN=file-plain\n")
            host = {"KEEPER_HOLDER_ID": "host-holder",
                    "ACCOUNT_A_API_KEY": "host-value-1",
                    "ACCOUNT_A_API_BASE":
                    "https://host.provider.internal",
                    "ACCOUNT_A_MACHINE_ID": "host-machine"}
            with mock.patch.dict(os.environ, host, clear=True):
                with self.assertRaises(ValueError) as cm:
                    keeper_main._load_env_file(env)
                # Nothing from the file was applied.
                self.assertNotIn("PLAIN", os.environ)
                self.assertEqual(
                    os.environ["KEEPER_HOLDER_ID"], "host-holder")
            msg = str(cm.exception)
            for name in host:
                self.assertIn(name, msg)
            for value in ("file-holder", "host-holder",
                          "file-value-1", "host-value-1",
                          "file-machine", "host-machine",
                          "file.provider.internal",
                          "host.provider.internal"):
                self.assertNotIn(value, msg)
            # main() exits 2 cleanly on the conflict.
            err = io.StringIO()
            with mock.patch.dict(os.environ, host, clear=True), \
                    contextlib.redirect_stderr(err):
                rc = keeper_main.main(
                    ["--config", f"{td}/config.json",
                     "--env-file", str(env)])
            self.assertEqual(rc, 2)
            self.assertNotIn("host-value-1", err.getvalue())

    def test_nonsensitive_conflict_warns_host_wins_same_value_silent(self):
        import contextlib
        import io
        import keeper_main
        import os
        from unittest import mock
        with tempfile.TemporaryDirectory() as td:
            env = Path(td, ".env")
            env.write_text("PLAIN=file-plain\nSAME=agreed\n"
                           "FRESH=from-file\n")
            err = io.StringIO()
            with mock.patch.dict(
                    os.environ,
                    {"PLAIN": "host-plain", "SAME": "agreed"},
                    clear=True), \
                    contextlib.redirect_stderr(err):
                keeper_main._load_env_file(env)
                self.assertEqual(os.environ["PLAIN"], "host-plain")
                self.assertEqual(os.environ["SAME"], "agreed")
                self.assertEqual(os.environ["FRESH"], "from-file")
            warning = err.getvalue()
            self.assertIn("WARNING", warning)
            self.assertIn("PLAIN", warning)
            self.assertNotIn("SAME", warning)
            self.assertNotIn("host-plain", warning)
            self.assertNotIn("file-plain", warning)

    def test_init_config_and_sentinel_modes_0600(self):
        import keeper_main
        import stat
        with tempfile.TemporaryDirectory() as td:
            self.assertEqual(keeper_main.main([
                "--init", "--config", f"{td}/config.json",
                "--env-file", f"{td}/.env"]), 0)
            for name in ("config.json", ".env"):
                self.assertEqual(
                    stat.S_IMODE(Path(td, name).stat().st_mode),
                    0o600, name)
            data = json.loads(Path(f"{td}/config.json").read_text())
            self.assertEqual(data["entry"]["file_mode"], "0640")
            for m in data["machines"]:
                m["base_url"] = f"https://{m['id']}.provider.internal"
            Path(f"{td}/config.json").write_text(json.dumps(data))
            self.assertEqual(keeper_main.main([
                "--config", f"{td}/config.json",
                "--generate-sentinel", f"{td}/wrangler.toml"]), 0)
            self.assertEqual(
                stat.S_IMODE(Path(td, "wrangler.toml").stat().st_mode),
                0o600)

    def test_entry_target_default_mode_0640(self):
        import stat
        fake = FakePlatform({"machine-a": "running",
                             "machine-b": "suspended",
                             "machine-c": "suspended"})
        with tempfile.TemporaryDirectory() as td:
            target = Path(td, "entry.json")
            c = cfg()
            c["entry"] = {"target_file": str(target)}
            KeeperRunner(c, fake, state_dir=td, execute=True,
                         clock=lambda: 0.0).tick(now=0)
            self.assertEqual(
                stat.S_IMODE(target.stat().st_mode), 0o640)


if __name__ == "__main__":
    unittest.main()
