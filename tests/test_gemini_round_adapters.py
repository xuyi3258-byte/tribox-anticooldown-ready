"""Gemini-round regression tests: adapters / provider_registry /
keeper_main / sentinel.

Covers the verified-true items from that audit round: private /
metadata IP literals, double-encoded URL spellings in duplicate
checks and generic path templates, shadow zero-write, generated
file parent/alias handling, gzip + Content-Length + watchdog
races, heartbeat boot-window rolling, may_touch state-age TTL in
wait_until_ready, and pending-intent one-shot exit codes.
"""
import gzip
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

import generic_http_adapter as generic  # noqa: E402
import instabox_adapter as instabox  # noqa: E402
import keeper_main  # noqa: E402
import provider_registry as registry  # noqa: E402

BAD_IP_URLS = (
    "https://169.254.169.254/latest/meta-data",
    "https://169.254.170.2/v2/credentials",
    "https://100.100.100.200/latest/meta-data",
    "https://10.0.0.5/v1",
    "https://172.16.0.5/v1",
    "https://192.168.1.5/v1",
    "https://100.64.0.5/v1",
    "https://198.18.0.5/v1",
    "https://224.0.0.5/v1",
    "https://0.0.0.0/v1",
    "https://[fd00:ec2::254]/latest/meta-data",
    "https://[fe80::1]/v1",
    "https://[::ffff:169.254.169.254]/v1",
    "https://[::ffff:8.8.8.8]/v1",
    "https://[64:ff9b::a9fe:a9fe]/v1",
    "https://[2002:a9fe:a9fe::1]/v1",
    "https://[::]/v1",
)
GOOD_IP_URLS = (
    "https://8.8.8.8/v1",
    "https://127.0.0.1:8443/v1",
    "https://127.0.0.2:8443/v1",
    "https://[::1]:8443/v1",
    "https://[2001:db8::1]:8443/v1",
    "https://192.0.2.10/v1",
    "https://api.provider.internal/v1",
)


class IpLiteralTests(unittest.TestCase):
    def test_private_metadata_literals_refused_everywhere(self):
        for url in BAD_IP_URLS:
            with self.subTest(url=url):
                self.assertFalse(registry._valid_https_url(url))
                for module in (generic, instabox):
                    with self.assertRaises(module.PlatformUnknownError):
                        module._validate_base_url(
                            url, allow_http_loopback=False)

    def test_global_loopback_documentation_allowed(self):
        for url in GOOD_IP_URLS:
            with self.subTest(url=url):
                self.assertTrue(registry._valid_https_url(url))
                for module in (generic, instabox):
                    self.assertEqual(
                        module._validate_base_url(
                            url, allow_http_loopback=False), url)


def _cfg(ready_a, ready_b=None, base_b="https://b.provider.internal"):
    machines = [
        {"id": "machine-a", "role": "service",
         "base_url": "https://a.provider.internal",
         "provider": {"type": "instabox", "ready_url": ready_a}},
        {"id": "machine-b", "role": "service", "base_url": base_b,
         "provider": {"type": "instabox"}},
    ]
    if ready_b:
        machines[1]["provider"]["ready_url"] = ready_b
    return {"machines": machines}


class DedupCanonicalisationTests(unittest.TestCase):
    def test_encoded_separator_spellings_collide(self):
        for dup in ("https://a.provider.internal/x/y/readyz",
                    "https://a.provider.internal/x%2fy/readyz",
                    "https://a.provider.internal/x%252fy/readyz"):
            with self.subTest(dup=dup):
                with self.assertRaises(ValueError):
                    registry.specs_from_config(_cfg(
                        "https://a.provider.internal/x/y/readyz",
                        ready_b=dup))

    def test_loopback_aliases_collide(self):
        with self.assertRaises(ValueError):
            registry.specs_from_config(_cfg(
                "https://localhost:8443/readyz",
                ready_b="https://127.0.0.2:8443/readyz"))

    def test_double_encoded_prefix_points_at_other_machine(self):
        with self.assertRaises(ValueError):
            registry.specs_from_config(_cfg(
                "https://b.provider.internal/%2570refix/readyz",
                base_b="https://b.provider.internal/prefix"))

    def test_machine_id_shape_and_case_duplicate(self):
        cfg = _cfg("https://a.provider.internal/readyz")
        cfg["machines"][0]["id"] = "a%2fb"
        with self.assertRaises(ValueError):
            registry.specs_from_config(cfg)
        cfg = _cfg("https://a.provider.internal/readyz")
        cfg["machines"][1]["id"] = "Machine-A"
        with self.assertRaises(ValueError):
            registry.specs_from_config(cfg)


class GenericTemplateTests(unittest.TestCase):
    def _adapter(self, path):
        return generic.GenericHttpAdapter.from_config({
            "base_url": "https://api.provider.internal",
            "api_key_env": "PROVIDER_API_KEY",
            "paths": {"get_state": path,
                      "resume": "/m/{machine_id}/resume",
                      "suspend": "/m/{machine_id}/suspend",
                      "start": "/m/{machine_id}/start"},
            "allowed_machine_ids": ["machine-a"],
        }, environ={"PROVIDER_API_KEY": "key-not-real-123456"})

    def test_double_encoded_dot_template_refused(self):
        for path in ("/v1/%252e%252e/admin/{machine_id}",
                     "/v1/%2e%2e/admin/{machine_id}",
                     "/v1//{machine_id}",
                     "/v1/%zz/{machine_id}"):
            with self.subTest(path=path):
                with self.assertRaises(generic.PlatformUnknownError):
                    self._adapter(path)

    def test_percent_machine_id_refused_both_adapters(self):
        adapter = self._adapter("/m/{machine_id}")
        with self.assertRaises(generic.PlatformUnknownError):
            adapter.get_state("a%2fb")
        client = instabox.InstaBoxAdapter(
            api_base="https://api.provider.internal",
            api_key="key-not-real-123456",
            allowed_machine_ids=["machine-a"])
        with self.assertRaises(instabox.PlatformUnknownError):
            client.get_state("a%2fb")


class FakeResponse:
    def __init__(self, body, headers=None, status=200):
        self._body = body
        self.headers = headers or {}
        self.status = status
        self._sent = False

    def read1(self, _n):
        if self._sent:
            return b""
        self._sent = True
        return self._body

    def read(self, _n=-1):
        return self.read1(_n)

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _generic_with(response):
    return generic.GenericHttpAdapter.from_config({
        "base_url": "https://api.provider.internal",
        "api_key_env": "PROVIDER_API_KEY",
        "paths": {"get_state": "/m/{machine_id}",
                  "resume": "/m/{machine_id}/resume",
                  "suspend": "/m/{machine_id}/suspend",
                  "start": "/m/{machine_id}/start"},
        "allowed_machine_ids": ["machine-a"],
        "max_attempts": 1,
    }, environ={"PROVIDER_API_KEY": "key-not-real-123456"},
        opener=lambda req, timeout=None: response,
        sleep=lambda _s: None)


class BodyDecodingTests(unittest.TestCase):
    def test_unsolicited_gzip_decoded(self):
        body = gzip.compress(b'{"status": "running"}')
        adapter = _generic_with(FakeResponse(
            body, {"Content-Encoding": "gzip",
                   "Content-Length": str(len(body))}))
        self.assertEqual(adapter.get_state("machine-a"), "running")

    def test_gzip_bomb_and_truncation_refused(self):
        bomb = gzip.compress(b'{"status": "' + b"x" * 2_000_000 + b'"}')
        adapter = _generic_with(FakeResponse(
            bomb, {"Content-Encoding": "gzip"}))
        with self.assertRaises(generic.PlatformUnknownError):
            adapter.get_state("machine-a")
        truncated = gzip.compress(b'{"status": "running"}')[:10]
        adapter = _generic_with(FakeResponse(
            truncated, {"Content-Encoding": "gzip"}))
        with self.assertRaises(generic.PlatformUnknownError):
            adapter.get_state("machine-a")

    def test_content_length_mismatch_refused(self):
        adapter = _generic_with(FakeResponse(
            b'{"status": "running"}', {"Content-Length": "999"}))
        with self.assertRaises(generic.PlatformUnknownError):
            adapter.get_state("machine-a")

    def test_watchdog_result_after_deadline_refused(self):
        def slow():
            time.sleep(0.2)
            return "late"
        with self.assertRaises(generic.PlatformUnknownError):
            generic._run_before_deadline(
                slow, time.monotonic() + 0.05, "test call")

    def test_watchdog_thread_bound(self):
        class Alive:
            def is_alive(self):
                return True
        saved = set(generic._WATCHDOG_THREADS)
        try:
            generic._WATCHDOG_THREADS.clear()
            generic._WATCHDOG_THREADS.update(
                Alive() for _ in range(generic._MAX_WATCHDOG_THREADS))
            with self.assertRaises(generic.PlatformUnknownError):
                generic._run_before_deadline(
                    lambda: 1, time.monotonic() + 5, "test call")
        finally:
            generic._WATCHDOG_THREADS.clear()
            generic._WATCHDOG_THREADS.update(saved)


class WaitUntilReadyTtlTests(unittest.TestCase):
    def test_no_probe_on_stale_running_evidence(self):
        cfg = {"machines": [
            {"id": "machine-a", "role": "service",
             "base_url": "https://a.provider.internal",
             "provider": {"type": "instabox",
                          "poll_interval_seconds": 5,
                          "app_ready_timeout_seconds": 60}},
            {"id": "machine-b", "role": "service",
             "base_url": "https://b.provider.internal",
             "provider": {"type": "instabox"}}]}
        specs = registry.specs_from_config(cfg)
        states = ["running", "suspended"]

        class Client:
            def get_state(self, mid):
                return states.pop(0) if len(states) > 1 else states[0]

            def resume(self, mid):
                pass

            def suspend(self, mid):
                pass

            def start(self, mid):
                pass

        probes = []
        clock = {"t": 0.0}
        reg = registry.ProviderRegistry(
            specs, {"machine-a": Client(), "machine-b": Client()},
            ready_probe=lambda spec: probes.append(spec.machine_id)
            or False,
            clock=lambda: clock["t"],
            sleep=lambda s: clock.__setitem__("t", clock["t"] + s))
        result = reg.wait_until_ready("machine-a")
        self.assertFalse(result.ready)
        self.assertEqual(result.stage, "failed")
        self.assertIn("suspended", result.error)
        # Probes happened only while running evidence was fresh
        # (t=0 and t=5 with a 5s TTL); after the state refresh
        # showed suspended, no further probe was issued.
        self.assertEqual(len(probes), 2)


class KeeperMainTests(unittest.TestCase):
    def test_pending_blocked_exit_code(self):
        self.assertEqual(keeper_main._tick_exit_code(
            {"pending_blocked": "t-1"}, execute=True), 1)
        self.assertEqual(keeper_main._tick_exit_code(
            {"pending_blocked": "t-1"}, execute=False), 0)
        self.assertEqual(keeper_main._tick_exit_code(
            {"pending_blocked": None}, execute=True), 0)

    def test_generated_parent_mode_and_aliases(self):
        with tempfile.TemporaryDirectory() as td:
            target = Path(td, "sub", "deep", "config.json")
            keeper_main._write_generated_files(
                [(target, "{}", 0o600, False)])
            for directory in (Path(td, "sub"), Path(td, "sub", "deep")):
                self.assertEqual(
                    stat.S_IMODE(directory.stat().st_mode), 0o700)
            # Case-only alias in one generated set is refused.
            with self.assertRaises(keeper_main._GeneratedFileRefused):
                keeper_main._write_generated_files([
                    (Path(td, "Config.json"), "1", 0o600, True),
                    (Path(td, "config.json"), "2", 0o600, True)])
            # Symlink destination refused, target untouched.
            real = Path(td, "real.json")
            real.write_text("keep")
            link = Path(td, "link.json")
            link.symlink_to(real)
            with self.assertRaises(keeper_main._GeneratedFileRefused):
                keeper_main._write_generated_files(
                    [(link, "new", 0o600, True)])
            self.assertEqual(real.read_text(), "keep")

    def test_mkstemp_mode_before_fchmod(self):
        # mkstemp creates 0600, so widening to the final mode
        # happens before any content is written: no window in
        # which secret content sits in a world-readable temp.
        seen = []
        real_fchmod = os.fchmod

        def recording_fchmod(fd, mode):
            seen.append((stat.S_IMODE(os.fstat(fd).st_mode), mode))
            return real_fchmod(fd, mode)

        with tempfile.TemporaryDirectory() as td:
            with mock.patch.object(keeper_main.os, "fchmod",
                                   recording_fchmod):
                keeper_main._write_generated_files(
                    [(Path(td, "x"), "data", 0o644, False)])
        self.assertEqual(seen, [(0o600, 0o644)])

    def test_shadow_import_writes_no_bytecode(self):
        with tempfile.TemporaryDirectory() as td:
            src = Path(td, "src")
            examples = Path(td, "examples")
            src.mkdir()
            examples.mkdir()
            for path in (ROOT / "src").glob("*.py"):
                shutil.copy(path, src / path.name)
            shutil.copy(ROOT / "examples" / "keeper_main.py",
                        examples / "keeper_main.py")
            proc = subprocess.run(
                [sys.executable, str(examples / "keeper_main.py"),
                 "--help"], capture_output=True, text=True, timeout=60,
                env={k: v for k, v in os.environ.items()
                     if k != "PYTHONDONTWRITEBYTECODE"})
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(
                [str(p) for p in Path(td).rglob("__pycache__")], [])


class SentinelTests(unittest.TestCase):
    def test_sentinel_ip_dedup_and_boot_rolling(self):
        node = shutil.which("node")
        if node is None:
            self.skipTest("node unavailable")
        script = r"""
globalThis.caches = { default: {
  async match() { return null; }, async put() {} } };
const worker = (await import(process.env.WORKER_URL)).default;
const store = new Map();
const kv = { async get(k) { return store.get(k) ?? null; },
             async put(k, v) { store.set(k, JSON.parse(v)); } };
let n = 0;
const envFor = (machines) => ({
  SENTINEL_MODE: "probe_only", SENTINEL_TOKEN: "test-token-not-real",
  SENTINEL_MACHINES_JSON: JSON.stringify(machines),
  SENTINEL_KV: kv });
const health = async (env) => {
  const res = await worker.fetch(new Request(
    "https://sentinel.example.test/health",
    { headers: { "cf-connecting-ip": "192.0.2." + (++n) } }), env);
  return (await res.json()).configError;
};
const out = {};
out.private = await health(envFor([
  { id: "machine-a", role: "service",
    baseUrl: "https://169.254.169.254" },
  { id: "machine-b", role: "service",
    baseUrl: "https://b.provider.internal" }]));
out.dedup = await health(envFor([
  { id: "machine-a", role: "service",
    baseUrl: "https://a.provider.internal/x/y" },
  { id: "machine-b", role: "service",
    baseUrl: "https://a.provider.internal/x%252fy" }]));
out.good = await health(envFor([
  { id: "machine-a", role: "service",
    baseUrl: "https://a.provider.internal" },
  { id: "machine-b", role: "service",
    baseUrl: "https://b.provider.internal" }]));
// Boot rolling: old epoch -> unknown -> running(now) is a
// resume epoch; a second flap restamping now+2s inside the
// wake-retry cooldown must NOT renew the epoch.
const env = envFor([
  { id: "machine-a", role: "service",
    baseUrl: "https://a.provider.internal" },
  { id: "machine-b", role: "service",
    baseUrl: "https://b.provider.internal" }]);
const beat = async (body) => {
  const res = await worker.fetch(new Request(
    "https://sentinel.example.test/heartbeat", {
      method: "POST",
      headers: { "x-sentinel-token": "test-token-not-real",
        "cf-connecting-ip": "192.0.2." + (++n) },
      body: JSON.stringify(body) }), env);
  if (res.status !== 200) throw new Error("heartbeat " + res.status);
};
const nowS = Math.floor(Date.now() / 1000);
await beat({ dutyId: "machine-a", nextDutyId: "machine-b",
  fence: 1, seq: 1, platformStatus: "unknown", dutyResumedAt: 1 });
await beat({ dutyId: "machine-a", nextDutyId: "machine-b",
  fence: 1, seq: 2, platformStatus: "running", dutyResumedAt: nowS });
out.epoch1 = store.get("sentinel-state-v1").dutyResumedAt;
await beat({ dutyId: "machine-a", nextDutyId: "machine-b",
  fence: 1, seq: 3, platformStatus: "unknown",
  dutyResumedAt: nowS });
await beat({ dutyId: "machine-a", nextDutyId: "machine-b",
  fence: 1, seq: 4, platformStatus: "running",
  dutyResumedAt: nowS + 2 });
out.epoch2 = store.get("sentinel-state-v1").dutyResumedAt;
console.log(JSON.stringify(out));
"""
        proc = subprocess.run(
            [node, "--input-type=module", "-e", script],
            capture_output=True, text=True, timeout=60,
            env={**os.environ,
                 "WORKER_URL": (ROOT / "sentinel" / "worker.js").as_uri()})
        self.assertEqual(proc.returncode, 0, proc.stderr)
        out = json.loads(proc.stdout.strip())
        self.assertEqual(out["private"],
                         "machines_table_invalid_base_url")
        self.assertEqual(out["dedup"],
                         "machines_table_duplicate_base_url")
        self.assertIsNone(out["good"])
        self.assertEqual(out["epoch1"], out["epoch2"])


if __name__ == "__main__":
    unittest.main()
