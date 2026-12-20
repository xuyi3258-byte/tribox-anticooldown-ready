"""Cross-cloud provider registry tests.

Scenarios: per-machine provider type/env/state-map/timeouts, API
acceptance (incl. async 202) vs instance-running vs app-ready,
stage timeouts, fail-closed state mapping, placeholder/mapping
validation, and the shipped config example shape.

Fake hosts that must be ACCEPTED use *.provider.internal (.internal
is ICANN-reserved for private use, never delegated): RFC 2606
example.*/.test hosts are rejected by the placeholder guards by
design, so accepted-host fixtures cannot use them.
"""
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

from provider_registry import (  # noqa: E402
    ProviderRegistry, ProviderSpec, ProviderUnknownError,
    http_ready_probe, normalize_state_map, specs_from_config,
    validate_specs, weakest_run_cap_minutes,
    worst_cooldown_minutes)


def mixed_cfg():
    return {
        "platform": {"type": "instabox"},
        "machines": [
            {"id": "machine-a", "role": "service", "account": "A",
             "base_url": "https://a.provider.internal",
             "provider": {"type": "instabox",
                          "api_base_env": "ACCOUNT_A_API_BASE",
                          "api_key_env": "ACCOUNT_A_API_KEY",
                          "ready_timeout_seconds": 300,
                          "app_ready_timeout_seconds": 300,
                          "run_cap_minutes": 120,
                          "cooldown_minutes": 60}},
            {"id": "machine-b", "role": "service", "account": "B",
             "base_url": "https://b.provider.internal",
             "provider": {"type": "instabox",
                          "api_base_env": "ACCOUNT_B_API_BASE",
                          "api_key_env": "ACCOUNT_B_API_KEY",
                          "run_cap_minutes": 240}},
            {"id": "machine-c", "role": "service", "account": "C",
             "base_url": "https://c.provider.internal",
             "provider": {"type": "generic_http",
                          "api_base_env": "CLOUD_C_API_BASE",
                          "api_key_env": "CLOUD_C_API_KEY",
                          "auth_header": "Authorization",
                          "ready_timeout_seconds": 600,
                          "app_ready_timeout_seconds": 600,
                          "poll_interval_seconds": 10,
                          "api_timeout_seconds": 15,
                          "run_cap_minutes": 90,
                          "cooldown_minutes": 75,
                          "paths": {
                              "get_state": "/v1/machines/{machine_id}",
                              "resume": "/v1/machines/{machine_id}/resume",
                              "suspend": "/v1/machines/{machine_id}/suspend",
                              "start": "/v1/machines/{machine_id}/start"},
                          "state_map": {"RUNNING": "running",
                                        "PAUSED": "suspended",
                                        "COOLING": "cooldown",
                                        "STOPPED": "down"}}},
        ],
        "shift_minutes": 180, "run_cap_minutes": 120,
        "cooldown_minutes": 60, "prewarm_minutes": 5,
        "keeper": {"api_timeout_seconds": 10},
    }


GOOD_ENV = {
    "ACCOUNT_A_API_BASE": "https://api-a.provider.internal",
    "ACCOUNT_A_API_KEY": "key-a-0123456789",
    "ACCOUNT_A_MACHINE_ID": "machine-a",
    "ACCOUNT_B_API_BASE": "https://api-b.provider.internal",
    "ACCOUNT_B_API_KEY": "key-b-0123456789",
    "ACCOUNT_B_MACHINE_ID": "machine-b",
    "CLOUD_C_API_BASE": "https://api-c.provider.internal",
    "CLOUD_C_API_KEY": "key-c-0123456789",
}


class FakeClient:
    """One machine's provider client; scripted states/actions."""

    def __init__(self, states, *, resume_exc=None, resume_result=None):
        self.states = list(states)
        self.calls = []
        self.resume_exc = resume_exc
        self.resume_result = resume_result

    def get_state(self, mid):
        return self.states.pop(0) if len(self.states) > 1 \
            else self.states[0]

    def resume(self, mid):
        self.calls.append(("resume", mid))
        if self.resume_exc:
            raise self.resume_exc
        return self.resume_result

    def suspend(self, mid):
        self.calls.append(("suspend", mid))

    def start(self, mid):
        self.calls.append(("start", mid))


def registry(clients, *, probe=None):
    specs = specs_from_config(mixed_cfg())
    clock = {"t": 0.0}
    reg = ProviderRegistry(
        specs, clients, ready_probe=probe,
        clock=lambda: clock["t"],
        sleep=lambda s: clock.__setitem__("t", clock["t"] + s))
    return reg, clock


class TestSpecs(unittest.TestCase):
    def test_per_machine_type_env_map_timeouts(self):
        specs = specs_from_config(mixed_cfg())
        self.assertEqual(specs["machine-a"].provider_type, "instabox")
        self.assertEqual(specs["machine-c"].provider_type, "generic_http")
        self.assertEqual(specs["machine-c"].api_key_env, "CLOUD_C_API_KEY")
        self.assertEqual(specs["machine-c"].api_base_env, "CLOUD_C_API_BASE")
        self.assertEqual(specs["machine-c"].ready_timeout_seconds, 600)
        self.assertEqual(specs["machine-a"].ready_timeout_seconds, 300)
        self.assertEqual(specs["machine-c"].api_timeout_seconds, 15)
        self.assertEqual(specs["machine-a"].api_timeout_seconds, 10)
        self.assertEqual(specs["machine-c"].app_ready_url,
                         "https://c.provider.internal/readyz")
        # Weakest node plans the rotation; worst cooldown sizes cover.
        self.assertEqual(weakest_run_cap_minutes(mixed_cfg()), 90)
        self.assertEqual(worst_cooldown_minutes(mixed_cfg()), 75)

    def test_state_map_applied_and_unknown_fail_closed(self):
        clients = {m: FakeClient(["PAUSED"]) for m in
                   ("machine-a", "machine-b", "machine-c")}
        reg, _ = registry(clients)
        self.assertEqual(reg.get_state("machine-c"), "suspended")
        clients["machine-c"].states = ["WEIRD"]
        with self.assertRaises(ProviderUnknownError):
            reg.get_state("machine-c")
        # One cloud's unknown never masks the others.
        clients["machine-a"].states = ["running"]
        clients["machine-b"].states = ["suspended"]
        self.assertEqual(reg.get_all_states(),
                         {"machine-a": "running",
                          "machine-b": "suspended",
                          "machine-c": "unknown"})

    def test_validate_placeholder_mapping_and_state_map(self):
        errors, _ = validate_specs(mixed_cfg(), GOOD_ENV,
                                   handover_enabled=True)
        self.assertEqual(errors, [])
        bad = dict(GOOD_ENV, CLOUD_C_API_KEY="replace-me",
                   ACCOUNT_A_MACHINE_ID="machine-WRONG")
        errors, _ = validate_specs(mixed_cfg(), bad,
                                   handover_enabled=True)
        self.assertTrue(any("CLOUD_C_API_KEY" in e for e in errors))
        self.assertTrue(any("does not name this machine" in e
                            for e in errors))
        cfg = mixed_cfg()
        cfg["machines"][2]["provider"]["state_map"] = {"PAUSED": "suspended"}
        errors, _ = validate_specs(cfg, GOOD_ENV)
        self.assertTrue(any("never maps" in e for e in errors))
        cfg = mixed_cfg()
        cfg["machines"][0]["base_url"] = "https://machine-a.example.com"
        errors, _ = validate_specs(cfg, GOOD_ENV, handover_enabled=True)
        self.assertTrue(any("app-ready endpoint" in e for e in errors))

    def test_validate_allow_insecure_localhost_loopback_only(self):
        # The generic adapter's documented local-testing key
        # must be reachable through the keeper: preflight
        # (validate_specs) accepts exactly what construction
        # accepts -- http for a loopback host only, and only
        # with allow_insecure_localhost=true on a generic_http
        # machine.  Everything else stays https-only.
        paths = {a: "/v1/machines/{machine_id}"
                 + ("" if a == "get_state" else f"/{a}")
                 for a in ("get_state", "resume", "suspend", "start")}

        def cfg(flag="absent", ptype="generic_http",
                platform_flag="absent", literal=None):
            provider = {"type": ptype,
                        "api_base_env": "CLOUD_API_BASE",
                        "api_key_env": "CLOUD_API_KEY",
                        "paths": paths,
                        "state_map": {"RUNNING": "running",
                                      "PAUSED": "suspended"}}
            if flag != "absent":
                provider["allow_insecure_localhost"] = flag
            if literal:
                provider["base_url"] = literal
            config = {"machines": [
                {"id": mid, "role": "service",
                 "base_url": f"https://{mid}.provider.internal",
                 "provider": dict(provider)}
                for mid in ("machine-a", "machine-b")]}
            if platform_flag != "absent":
                config["platform"] = {
                    "type": ptype,
                    "allow_insecure_localhost": platform_flag}
            return config

        def errors_for(config, base):
            env = {"CLOUD_API_BASE": base,
                   "CLOUD_API_KEY": "key-0123456789abcdef"}
            return validate_specs(config, env)[0]

        for base in ("http://127.0.0.1:18080",
                     "http://localhost:18080",
                     "http://[::1]:18080",
                     "http://LOCALHOST.:18080/api",
                     "https://api.provider.internal"):
            self.assertEqual(errors_for(cfg(True), base), [], base)
        # Inherited from platform defaults; a per-machine
        # false overrides a platform true (same merge the
        # keeper builds the adapter from).
        self.assertEqual(
            errors_for(cfg(platform_flag=True),
                       "http://127.0.0.1:18080"), [])
        self.assertTrue(errors_for(
            cfg(False, platform_flag=True), "http://127.0.0.1:18080"))
        # Literal provider.base_url is judged the same way
        # when the env base is unset.
        self.assertEqual(errors_for(
            cfg(True, literal="http://localhost:18080"), ""), [])
        for config, base in (
                # No opt-in, or opt-in on the wrong type.
                (cfg(), "http://127.0.0.1:18080"),
                (cfg(False), "http://127.0.0.1:18080"),
                (cfg(True, ptype="instabox"),
                 "http://127.0.0.1:18080"),
                # Opt-in never widens past loopback, and every
                # other URL rule still applies.
                (cfg(True), "http://api.provider.internal"),
                (cfg(True), "http://127.0.0.2:18080"),
                (cfg(True), "http://0177.0.0.1:18080"),
                (cfg(True), "http://127.1:18080"),
                (cfg(True), "http://localhost.evil.internal"),
                (cfg(True), "http://foo.localhost:18080"),
                (cfg(True), "http://127.0.0.1:0"),
                (cfg(True), "http://127.0.0.1:18080/?x=1"),
                (cfg(True), "http://user@127.0.0.1:18080"),
                (cfg(True), "ftp://127.0.0.1")):
            errors = errors_for(config, base)
            self.assertTrue(
                any("API base" in e for e in errors), (base, errors))
        # Non-bool values are a config error at preflight,
        # not a truthy spelling construction then refuses.
        for flag in ("true", 1):
            errors = errors_for(cfg(flag),
                                "https://api.provider.internal")
            self.assertTrue(any(
                "allow_insecure_localhost must be true or false" in e
                for e in errors), errors)
        # End to end through the keeper (the unreachable path
        # this regresses): load_config whitelist, preflight
        # and adapter construction, registry and legacy
        # platform-only shapes alike.
        import os
        import tempfile
        from unittest import mock

        import keeper_main
        from scheduler import load_config
        provider = {"type": "generic_http",
                    "allow_insecure_localhost": True,
                    "paths": paths,
                    "state_map": {"RUNNING": "running",
                                  "PAUSED": "suspended"}}
        registry_cfg = {"machines": [
            {"id": mid, "role": "service",
             "base_url": f"https://{mid}.provider.internal",
             "provider": dict(provider)}
            for mid in ("machine-a", "machine-b")],
            "shift_minutes": 180, "run_cap_minutes": 480,
            "cooldown_minutes": 60}
        legacy_cfg = {"platform": dict(provider), "machines": [
            {"id": mid, "role": "service"}
            for mid in ("machine-a", "machine-b")]}
        env = {"PLATFORM_API_BASE": "http://127.0.0.1:18080",
               "PLATFORM_API_KEY": "key-0123456789abcdef"}
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "config.json"
            path.write_text(json.dumps(registry_cfg),
                            encoding="utf-8")
            loaded = load_config(path)
        with mock.patch.dict(os.environ, env):
            for config in (loaded, legacy_cfg):
                errors, _ = keeper_main.preflight(config)
                self.assertFalse(
                    [e for e in errors if "API base" in e], errors)
                adapter = keeper_main.build_adapter(config)
                clients = getattr(adapter, "clients", None)
                base = (clients["machine-a"]._base if clients
                        else adapter._base)
                self.assertEqual(base, "http://127.0.0.1:18080")

    def test_state_map_known_word_not_silently_bypassed(self):
        # Remapping a keeper word is a validation error, never a
        # silently ignored explicit map entry.
        cfg = mixed_cfg()
        cfg["machines"][2]["provider"]["state_map"] = {
            "running": "suspended", "paused": "running"}
        with self.assertRaises(ValueError):
            specs_from_config(cfg)
        errors, _ = validate_specs(cfg, GOOD_ENV)
        self.assertTrue(any("remaps keeper state" in e for e in errors),
                        errors)
        with self.assertRaises(ValueError):
            normalize_state_map({"RUNNING": "down"}, where="test")
        # Identity for a known word is fine.
        self.assertEqual(
            normalize_state_map({"running": "running"}, where="test"),
            {"running": "running"})
        # A keeper word outside the explicit map's keys AND values
        # does not bypass the vocabulary by identity.
        cfg = mixed_cfg()
        cfg["machines"][2]["provider"]["state_map"] = {
            "RUNNING": "running", "PAUSED": "suspended"}
        spec = specs_from_config(cfg)["machine-c"]
        self.assertEqual(spec.map_state("RUNNING"), "running")
        self.assertEqual(spec.map_state("PAUSED"), "suspended")
        # Adapter-normalized output (a value the map produces)
        # keeps its meaning.
        self.assertEqual(spec.map_state("suspended"), "suspended")
        for outside in ("cooldown", "down"):
            with self.assertRaises(ProviderUnknownError):
                spec.map_state(outside)
        # Registry level: the outside word is unknown, fail-closed,
        # and does not mask the other machines.
        clients = {m: FakeClient(["running"]) for m in
                   ("machine-a", "machine-b")}
        clients["machine-c"] = FakeClient(["down"])
        specs = specs_from_config(cfg)
        reg = ProviderRegistry(specs, clients)
        self.assertEqual(reg.get_all_states()["machine-c"], "unknown")
        # Explicit map is consulted first for a manually built spec.
        manual = ProviderSpec(
            machine_id="machine-x", provider_type="generic_http",
            state_map={"running": "suspended"},
            state_map_explicit=True)
        self.assertEqual(manual.map_state("running"), "suspended")


class TestGetAllStatesParallel(unittest.TestCase):
    """get_all_states: bounded parallel min(8, N), config order
    kept, per-machine failure isolation, and the shared-client
    thread-safety口径 (same object serialised, distinct objects
    concurrent)."""

    def _registry(self, clients):
        specs = {
            mid: ProviderSpec(machine_id=mid,
                              provider_type="instabox")
            for mid in clients}
        return ProviderRegistry(specs, clients)

    def test_bounded_parallel_order_and_isolation(self):
        import threading
        import time as _time
        n = 20
        lock = threading.Lock()
        active = {"now": 0, "peak": 0}

        class Slow:
            def __init__(self, idx):
                self.idx = idx

            def get_state(self, mid):
                with lock:
                    active["now"] += 1
                    active["peak"] = max(active["peak"],
                                         active["now"])
                try:
                    # Later machines answer FIRST: completion
                    # order must not leak into the result order.
                    _time.sleep(0.01 * (n - self.idx))
                    if self.idx == 3:
                        raise RuntimeError("cloud down")
                    return "running" if self.idx % 2 else "suspended"
                finally:
                    with lock:
                        active["now"] -= 1

        clients = {f"machine-{i:02d}": Slow(i) for i in range(n)}
        started = _time.monotonic()
        states = self._registry(clients).get_all_states()
        elapsed = _time.monotonic() - started
        self.assertEqual(list(states), list(clients))
        self.assertEqual(states["machine-03"], "unknown")
        self.assertEqual(states["machine-04"], "suspended")
        self.assertEqual(states["machine-05"], "running")
        # Bounded: never more than 8 at once; parallel: a serial
        # sweep would take sum(0.01..0.20) = 2.1s and peak at 1.
        self.assertLessEqual(active["peak"], 8)
        self.assertGreater(active["peak"], 1)
        self.assertLess(elapsed, 1.5)

    def test_shared_client_object_is_serialised(self):
        import threading
        import time as _time
        lock = threading.Lock()
        active = {"now": 0, "peak": 0}

        class Shared:
            def get_state(self, mid):
                with lock:
                    active["now"] += 1
                    active["peak"] = max(active["peak"],
                                         active["now"])
                try:
                    _time.sleep(0.02)
                    return "running"
                finally:
                    with lock:
                        active["now"] -= 1

        shared = Shared()
        clients = {f"machine-{i}": shared for i in range(6)}
        states = self._registry(clients).get_all_states()
        self.assertEqual(set(states.values()), {"running"})
        self.assertEqual(active["peak"], 1,
                         "same client object called concurrently")


class TestWaitUntilReady(unittest.TestCase):
    def _clients(self, c_states, **kw):
        clients = {m: FakeClient(["suspended"]) for m in
                   ("machine-a", "machine-b")}
        clients["machine-c"] = FakeClient(c_states, **kw)
        return clients

    def test_202_accepted_then_polls_running_then_app(self):
        # Resume raises HTTP 202 (adapter "unconfirmed" shape): that
        # is acceptance, then polling decides readiness.
        clients = self._clients(
            ["PAUSED", "PAUSED", "RUNNING"],
            resume_exc=RuntimeError("POST /resume -> HTTP 202 (async)"))
        probes = iter([False, True])
        reg, _ = registry(clients, probe=lambda spec: next(probes))
        accepted, ready = reg.resume_and_wait("machine-c")
        self.assertTrue(accepted.api_ok)
        self.assertTrue(accepted.accepted_async)
        self.assertEqual(accepted.status_code, 202)
        self.assertTrue(ready.ready)
        self.assertTrue(ready.api_ok)
        self.assertTrue(ready.instance_running)
        self.assertTrue(ready.app_ready)
        self.assertEqual(ready.stage, "ready")

    def test_api_success_is_not_readiness_provider_timeout(self):
        clients = self._clients(["PAUSED"])  # resume ok, never runs
        reg, _ = registry(clients, probe=lambda spec: True)
        accepted, ready = reg.resume_and_wait(
            "machine-c", ready_timeout_seconds=30,
            poll_interval_seconds=10)
        self.assertTrue(accepted.api_ok)
        self.assertFalse(accepted.accepted_async)
        self.assertFalse(ready.ready)
        self.assertFalse(ready.instance_running)
        self.assertEqual(ready.stage, "provider")

    def test_app_timeout_is_its_own_stage(self):
        clients = self._clients(["RUNNING"])
        reg, _ = registry(clients, probe=lambda spec: False)
        ready = reg.wait_until_ready(
            "machine-c", app_ready_timeout_seconds=20,
            poll_interval_seconds=10)
        self.assertFalse(ready.ready)
        self.assertTrue(ready.instance_running)
        self.assertFalse(ready.app_ready)
        self.assertEqual(ready.stage, "app")

    def test_cooldown_fails_fast_and_api_reject_skips_poll(self):
        clients = self._clients(["COOLING"])
        reg, _ = registry(clients, probe=lambda spec: True)
        ready = reg.wait_until_ready("machine-c")
        self.assertFalse(ready.ready)
        self.assertEqual(ready.stage, "failed")
        self.assertEqual(ready.polls, 1)
        clients = self._clients(
            ["PAUSED"], resume_exc=RuntimeError("HTTP 403 forbidden"))
        reg, _ = registry(clients, probe=lambda spec: True)
        accepted, ready = reg.resume_and_wait("machine-c")
        self.assertFalse(accepted.api_ok)
        self.assertIsNone(ready)

    def test_app_not_required(self):
        cfg = mixed_cfg()
        cfg["machines"][2]["provider"]["app_ready_required"] = False
        specs = specs_from_config(cfg)
        clients = {m: FakeClient(["suspended"]) for m in specs}
        clients["machine-c"] = FakeClient(["RUNNING"])
        reg = ProviderRegistry(specs, clients,
                               ready_probe=lambda spec: False)
        ready = reg.wait_until_ready("machine-c")
        self.assertTrue(ready.ready)
        self.assertIsNone(ready.app_ready)


class TestConfigExample(unittest.TestCase):
    def test_three_service_mixed_with_coordinator_note(self):
        data = json.loads((ROOT / "config.example.json").read_text())
        roles = [m["role"] for m in data["machines"]]
        self.assertEqual(roles, ["service", "service", "service"])
        types = [m["provider"]["type"] for m in data["machines"]]
        self.assertEqual(types, ["instabox", "instabox", "generic_http"])
        self.assertIn("_coordinator_comment", data)
        self.assertIn("coordinator", data["_coordinator_comment"])
        self.assertTrue(data["handover"]["enabled"])
        specs = specs_from_config(data)
        self.assertEqual(set(specs),
                         {"machine-a", "machine-b", "machine-c"})




class TestHugeIntFailClosed(unittest.TestCase):
    """10**400 in provider numbers: ValueError, never
    OverflowError."""

    HUGE = 10 ** 400

    def test_spec_huge_timeout_value_error(self):
        cfg = mixed_cfg()
        cfg["machines"][0]["provider"]["ready_timeout_seconds"] = \
            self.HUGE
        with self.assertRaises(ValueError):
            specs_from_config(cfg)
        cfg = mixed_cfg()
        cfg["machines"][0]["provider"]["run_cap_minutes"] = self.HUGE
        with self.assertRaises(ValueError):
            specs_from_config(cfg)

    def test_wait_until_ready_huge_timeout_value_error(self):
        specs = specs_from_config(mixed_cfg())
        clients = {m: FakeClient(["running"]) for m in specs}
        reg = ProviderRegistry(specs, clients,
                               ready_probe=lambda spec: True)
        with self.assertRaises(ValueError):
            reg.wait_until_ready(
                "machine-a", ready_timeout_seconds=self.HUGE)
        with self.assertRaises(ValueError):
            reg.wait_until_ready(
                "machine-a", poll_interval_seconds=self.HUGE)

    def test_wait_and_probe_giant_finite_caps(self):
        # Finite-but-giant values (1e308) and hand-built spec
        # fields get the same caps spec_from_machine enforces
        # (ready/app 3600, poll 60, api timeout 30): ValueError
        # / ProviderUnknownError, never a pinned wait, an
        # OverflowError, or a network touch.
        specs = specs_from_config(mixed_cfg())
        clients = {m: FakeClient(["running"]) for m in specs}
        reg = ProviderRegistry(specs, clients,
                               ready_probe=lambda spec: True)
        for kw in ({"ready_timeout_seconds": 3601},
                   {"ready_timeout_seconds": 1e308},
                   {"app_ready_timeout_seconds": 1e308},
                   {"app_ready_timeout_seconds": True},
                   {"poll_interval_seconds": 61},
                   {"poll_interval_seconds": 1e308},
                   {"poll_interval_seconds": float("nan")}):
            with self.subTest(kw=list(kw)):
                with self.assertRaises(ValueError):
                    reg.wait_until_ready("machine-a", **kw)
        # Caps themselves are accepted (already running+ready).
        result = reg.wait_until_ready(
            "machine-a", ready_timeout_seconds=3600,
            app_ready_timeout_seconds=3600,
            poll_interval_seconds=60)
        self.assertTrue(result.ready)
        for timeout in (31, 1e308, self.HUGE, True,
                        float("nan"), float("inf"), 0, -1):
            spec = ProviderSpec(
                machine_id="machine-a", provider_type="instabox",
                ready_url="https://a.provider.internal/readyz",
                api_timeout_seconds=timeout)
            with self.subTest(timeout=repr(timeout)):
                with self.assertRaises(ProviderUnknownError):
                    http_ready_probe(spec)


class TestHttpReadyProbeDeadline(unittest.TestCase):
    """api_timeout_seconds is a TOTAL probe deadline: a
    slow-drip body must not pin the tick (each recv would
    reset a plain per-socket timeout)."""

    def setUp(self):
        import http.server
        import threading
        import time as _time

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _drip(self, chunks, interval=0.05):
                try:
                    for chunk in chunks:
                        self.wfile.write(chunk)
                        self.wfile.flush()
                        _time.sleep(interval)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def do_GET(self):
                if self.path == "/header-drip":
                    # Status line + one header, then drip further
                    # header bytes without ever finishing them:
                    # each recv resets a per-socket timeout.
                    try:
                        self.connection.sendall(
                            b"HTTP/1.1 200 OK\r\n"
                            b"Content-Length: 5\r\n")
                        for _ in range(60):
                            self.connection.sendall(b"X")
                            _time.sleep(0.05)
                    except (BrokenPipeError, ConnectionResetError):
                        pass
                    return
                if self.path == "/short":
                    body = b"nope"
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                self.send_response(200)
                self.send_header("Content-Length", "100000")
                self.end_headers()
                if self.path == "/marker":
                    # Marker split across chunks, then drip on:
                    # probe must return as soon as it is found.
                    self._drip([b"rea", b"dy-marker"]
                               + [b"x"] * 60)
                else:  # /drip: never contains the marker
                    self._drip([b"x"] * 60)

        class Server(http.server.ThreadingHTTPServer):
            daemon_threads = True

        self.server = Server(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(
            target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.addCleanup(self.server.shutdown)
        self.addCleanup(self.server.server_close)

    def probe(self, path, expect="ready-marker", timeout=0.35):
        import time as _time
        spec = ProviderSpec(
            machine_id="machine-a", provider_type="instabox",
            base_url=f"http://127.0.0.1:{self.port}",
            ready_path=path, api_timeout_seconds=timeout,
            ready_expect=expect)
        started = _time.monotonic()
        result = http_ready_probe(spec)
        return result, _time.monotonic() - started

    def test_slow_drip_body_total_deadline_not_ready(self):
        # 60 bytes at 50ms intervals would take 3s to drip;
        # the 0.35s total deadline ends it as not-ready.
        result, elapsed = self.probe("/drip")
        self.assertFalse(result)
        self.assertGreaterEqual(elapsed, 0.25)
        self.assertLess(elapsed, 2.0)

    def test_slow_drip_headers_total_deadline_not_ready(self):
        result, elapsed = self.probe("/header-drip", expect="")
        self.assertFalse(result)
        self.assertGreaterEqual(elapsed, 0.25)
        self.assertLess(elapsed, 2.0)

    def test_marker_found_across_chunks_returns_early(self):
        result, elapsed = self.probe("/marker")
        self.assertTrue(result)
        self.assertLess(elapsed, 2.0)

    def test_no_expect_status_alone_no_body_read(self):
        result, elapsed = self.probe("/drip", expect="")
        self.assertTrue(result)
        self.assertLess(elapsed, 2.0)

    def test_eof_without_marker_not_ready(self):
        result, elapsed = self.probe("/short")
        self.assertFalse(result)
        self.assertLess(elapsed, 2.0)



class TestReadyEndpointCrossMachine(unittest.TestCase):
    """Effective app_ready_url dedup / pointing-at-other /
    platform.ready_url, at spec-build and validate layers."""

    def test_effective_endpoint_shared_via_base_and_ready_path(self):
        cfg = mixed_cfg()
        # b's explicit ready_url == a's base+ready_path.
        cfg["machines"][1]["provider"]["ready_url"] = \
            "https://A.provider.internal:443/readyz/"
        with self.assertRaises(ValueError) as cm:
            specs_from_config(cfg)
        self.assertIn("share app-ready endpoint", str(cm.exception))

    def test_ready_url_pointing_at_other_machine(self):
        cfg = mixed_cfg()
        cfg["machines"][0]["provider"]["ready_url"] = \
            "https://b.provider.internal/health"
        with self.assertRaises(ValueError) as cm:
            specs_from_config(cfg)
        self.assertIn("points at machine 'machine-b'",
                      str(cm.exception))

    def test_platform_ready_url_inherited_dedup_and_validate(self):
        cfg = mixed_cfg()
        cfg["platform"]["ready_url"] = \
            "https://ready.provider.internal/readyz"
        # Inherited by all: one shared effective endpoint.
        with self.assertRaises(ValueError):
            specs_from_config(cfg)
        # Overridden everywhere: specs build, validate refuses
        # the dead fleet-wide key.
        for m in cfg["machines"]:
            m["provider"]["ready_url"] = \
                f"https://{m['id']}.provider.internal/readyz"
        specs_from_config(cfg)
        errors, _ = validate_specs(cfg, environ=GOOD_ENV)
        self.assertTrue(
            any("platform.ready_url" in e for e in errors), errors)

    def test_hand_built_registry_specs_checked(self):
        specs = {
            "a": ProviderSpec(
                machine_id="a", provider_type="instabox",
                base_url="https://a.provider.internal"),
            "b": ProviderSpec(
                machine_id="b", provider_type="instabox",
                base_url="https://b.provider.internal",
                ready_url="https://a.provider.internal/readyz"),
        }
        with self.assertRaises(ValueError):
            ProviderRegistry(specs, {"a": FakeClient([]),
                                     "b": FakeClient([])})

if __name__ == "__main__":
    unittest.main()
