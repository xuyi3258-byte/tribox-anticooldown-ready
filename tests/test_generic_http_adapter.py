"""Unit tests for examples/generic_http_adapter.py (no network).

Fake hosts that must be ACCEPTED use *.provider.internal (.internal
is ICANN-reserved for private use, never delegated): RFC 2606
example.*/.test hosts are rejected by the placeholder guard by
design, so accepted-host fixtures cannot use them.
"""

import json
import math
import os
import sys
import unittest
import urllib.request
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "examples"))

from generic_http_adapter import (  # noqa: E402
    GenericHttpAdapter,
    PlatformUnknownError,
    _open_before_deadline,
    _read_capped,
    _run_before_deadline,
)

ENV = {"PROVIDER_API_KEY": "test-key-not-real"}


def cfg(**over):
    base = {
        "base_url": "https://api.provider.internal",
        "api_key_env": "PROVIDER_API_KEY",
        "paths": {
            "get_state": "/v1/machines/{machine_id}",
            "resume": "/v1/machines/{machine_id}/resume",
            "suspend": "/v1/machines/{machine_id}/suspend",
            "start": "/v1/machines/{machine_id}/start",
        },
        "state_field": "status",
        "state_map": {"running": "running", "paused": "suspended",
                      "cooling_down": "cooldown", "terminated": "down"},
    }
    base.update(over)
    return base


class FakeResponse:
    def __init__(self, status, payload, headers=None):
        self.status = status
        self.headers = headers or {}
        self._body = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
        self._pos = 0

    def read(self, n=-1):
        if n is None or n < 0:
            chunk, self._pos = self._body[self._pos:], len(self._body)
        else:
            chunk = self._body[self._pos:self._pos + n]
            self._pos += len(chunk)
        return chunk

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def make(responses, config=None, **kw):
    calls = []

    def opener(request, timeout=None):
        calls.append(request)
        item = responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    kw.setdefault("sleep", lambda _s: None)
    adapter = GenericHttpAdapter(config or cfg(), opener=opener,
                                 environ=ENV, **kw)
    return adapter, calls


class GenericAdapterTests(unittest.TestCase):
    def test_get_state_and_resume(self):
        adapter, calls = make([FakeResponse(200, {"status": "paused"}),
                               FakeResponse(200, {"ok": True})])
        self.assertEqual(adapter.get_state("machine-a"), "suspended")
        adapter.resume("machine-a")
        self.assertTrue(calls[1].get_header("Idempotency-key"))

    def test_slow_drip_deadline(self):
        import time as _t
        class Drip:
            def read(self, n=-1):
                _t.sleep(0.02)
                return b"x"
        with self.assertRaises(PlatformUnknownError):
            _read_capped(Drip(), 1_000_000, _t.monotonic() + 0.05)

    def test_ok_false_and_202_unknown(self):
        for payload in ({"ok": False}, {"success": False}):
            adapter, _ = make([FakeResponse(200, payload)])
            with self.assertRaises(PlatformUnknownError):
                adapter.resume("machine-a")
        adapter, calls = make([FakeResponse(202, {"ok": True})] * 3)
        with self.assertRaises(PlatformUnknownError):
            adapter.suspend("machine-a")
        self.assertEqual(len(calls), 1)

    def test_deep_bigint_duplicate_json_unknown(self):
        deep = b'{"status":"running","x":' + b"[" * 300 + b"]" * 300 + b"}"
        for body in (deep,
                     b'{"status":"running","n":123456789012345678901234567890}',
                     b'{"status":"running","status":"terminated"}',
                     b'{"status":"running","n":NaN}'):
            adapter, _ = make([FakeResponse(200, body)])
            with self.assertRaises(PlatformUnknownError, msg=body[:40]):
                adapter.get_state("machine-a")

    def test_static_headers_forbidden(self):
        for headers in ({"Authorization": "Bearer x"}, {"Cookie": "a=b"},
                        {"Idempotency-Key": "fixed"}, {"X-API-Key": "x"},
                        {"X-Custom": "a", "x-custom": "b"}):
            with self.assertRaises(PlatformUnknownError, msg=str(headers)):
                make([], cfg(headers=headers))
        # Custom idempotency header name is also forbidden statically.
        with self.assertRaises(PlatformUnknownError):
            make([], cfg(idempotency_header="X-Request-Id",
                         headers={"x-request-id": "fixed"}))
        make([], cfg(headers={"X-Api-Version": "2024-01"}))  # benign ok

    def test_placeholder_and_allowlist_types(self):
        for over in ({"base_url": "https://api.invalid"},
                     {"base_url": "https://your-api.provider.internal"},
                     {"allowed_machine_ids": "machine-a"},
                     {"allowed_machine_ids": [123]},
                     {"allowed_machine_ids": ["machine-a", "machine-a"]},
                     {"allowed_machine_ids": []}):
            with self.assertRaises(PlatformUnknownError, msg=str(over)):
                make([], cfg(**over))
        with self.assertRaises(PlatformUnknownError):
            GenericHttpAdapter(cfg(), environ={"PROVIDER_API_KEY": "${KEY}"})

    def test_base_port_ipv6_secret_ascii(self):
        for base in ("https://api.provider.internal:99999",
                     "https://api.provider.internal:0",
                     "https://[12345::1]",
                     "https://api_host.provider.internal"):
            with self.assertRaises(PlatformUnknownError, msg=base):
                make([], cfg(base_url=base))
        make([], cfg(base_url="https://[2001:db8::1]:8443"))
        make([], cfg(base_url="http://[::1]:8080",
                     allow_insecure_localhost=True))
        for key in ("kéy-not-real", "key with space"):
            with self.assertRaises(PlatformUnknownError, msg=key):
                GenericHttpAdapter(cfg(), environ={"PROVIDER_API_KEY": key})

    def test_machine_id_traversal_and_nested_id(self):
        adapter, calls = make([])
        for bad in ("../machine-a", "..", ".", "a/b", "a\\b", "a..b"):
            with self.assertRaises(PlatformUnknownError, msg=bad):
                adapter.get_state(bad)
        self.assertEqual(calls, [])
        for payload in ({"id": 7, "status": "running"},
                        {"data": {"id": {"x": 1}}, "status": "running"},
                        {"machine": {"id": "other"}, "status": "running"}):
            adapter, _ = make([FakeResponse(200, payload)])
            with self.assertRaises(PlatformUnknownError, msg=str(payload)):
                adapter.get_state("machine-a")

    def test_no_env_proxy_and_429_jitter(self):
        with mock.patch.dict(os.environ,
                             {"https_proxy": "http://127.0.0.1:9"}, clear=False):
            adapter = GenericHttpAdapter(cfg(), environ=ENV,
                                         sleep=lambda _s: None)
        handlers = adapter._opener.__self__.handlers
        self.assertFalse(any(isinstance(h, urllib.request.ProxyHandler)
                             for h in handlers))
        waits = []
        adapter, _ = make(
            [FakeResponse(429, {}, headers={"Retry-After": "5"}),
             FakeResponse(429, {}),
             FakeResponse(200, {"status": "running"})],
            sleep=waits.append)
        self.assertEqual(adapter.get_state("machine-a"), "running")
        self.assertGreaterEqual(waits[0], 5.0)
        self.assertTrue(2.0 <= waits[1] <= 3.0)

    def test_bodies_allow_nan_and_depth(self):
        deep = cur = {}
        for _ in range(15):
            cur["x"] = {}
            cur = cur["x"]
        for bodies in ({"resume": {"v": math.nan}},
                       {"resume": {"v": math.inf}},
                       {"resume": deep},
                       {"resume": {"v": object()}},
                       {"resume": {"v": 2 ** 70}}):
            with self.assertRaises(PlatformUnknownError, msg=str(bodies)[:60]):
                make([], cfg(bodies=bodies))
        adapter, calls = make([FakeResponse(200, {"ok": True})],
                              cfg(bodies={"resume": {"id": "{machine_id}"}}))
        adapter.resume("machine-a")
        self.assertEqual(json.loads(calls[0].data), {"id": "machine-a"})



class Review5GenericTests(unittest.TestCase):
    def test_nested_ok_false_string_false_unknown(self):
        for payload in ({"ok": True, "data": {"success": False}},
                        {"result": [{"ok": "False"}]},
                        {"data": {"data": {"ok": " false "}}},
                        {"machine": {"success": 0}},
                        {"ok": True, "history": [{"success": "FALSE"}]}):
            adapter, _ = make([FakeResponse(200, payload)])
            with self.assertRaises(PlatformUnknownError, msg=str(payload)):
                adapter.resume("machine-a")
        adapter, _ = make([FakeResponse(
            200, {"status": "running", "data": {"ok": "False"}})])
        with self.assertRaises(PlatformUnknownError):
            adapter.get_state("machine-a")
        # Nested true values are fine.
        adapter, _ = make([FakeResponse(
            200, {"ok": True, "data": {"success": "true"}})])
        adapter.resume("machine-a")

    def test_multi_wrapper_state_contradiction_unknown(self):
        for payload in (
                {"status": "running", "data": {"status": "paused"}},
                {"data": {"status": "running"},
                 "result": {"status": "paused"}},
                {"status": "running",
                 "data": {"data": {"status": "paused"}}},
                {"status": "running", "data": [{"status": "paused"}]},
                {"status": "running", "machine": {"phase": "paused"}},
                {"status": "running", "data": "paused"},  # scalar wrapper
                {"status": "running", "data": {"phase": "booting"}}):
            adapter, _ = make([FakeResponse(200, payload)])
            with self.assertRaises(PlatformUnknownError, msg=str(payload)):
                adapter.get_state("machine-a")
        # Agreeing wrappers still read fine.
        adapter, _ = make([FakeResponse(200, {
            "status": "running", "data": {"status": "running"},
            "result": [{"state": "running"}]})])
        self.assertEqual(adapter.get_state("machine-a"), "running")
        # state_field inside a wrapper vs contradictory root status.
        adapter, _ = make([FakeResponse(200, {
            "status": "paused", "data": {"status": "running"}})],
            cfg(state_field="data.status"))
        with self.assertRaises(PlatformUnknownError):
            adapter.get_state("machine-a")
        adapter, _ = make([FakeResponse(200, {"data": {"status": "running"}})],
                          cfg(state_field="data.status"))
        self.assertEqual(adapter.get_state("machine-a"), "running")

    def test_watchdog_absolute_deadline_headers_and_chunk_size(self):
        import time as _t
        # Slow-drip response headers: opener blocks in ONE call far
        # past the deadline (per-recv socket timeout never fires).
        def slow_opener(request, timeout=None):
            _t.sleep(0.6)
            return FakeResponse(200, {"status": "running"})
        start = _t.monotonic()
        with self.assertRaises(PlatformUnknownError):
            _open_before_deadline(slow_opener, object(), 10,
                                  start + 0.05, "headers")
        self.assertLess(_t.monotonic() - start, 0.35)
        # Slow-drip chunk-size line: a single blocking read1.
        class ChunkSizeDrip:
            def read1(self, n=-1):
                _t.sleep(0.6)
                return b"x"
            def read(self, n=-1):
                return self.read1(n)
        start = _t.monotonic()
        with self.assertRaises(PlatformUnknownError):
            _read_capped(ChunkSizeDrip(), 1_000_000, start + 0.05)
        self.assertLess(_t.monotonic() - start, 0.35)
        # Watchdog passes through values and exceptions unchanged.
        self.assertEqual(
            _run_before_deadline(lambda: 42, _t.monotonic() + 5, "x"), 42)
        def boom():
            raise ValueError("nope")
        with self.assertRaises(ValueError):
            _run_before_deadline(boom, _t.monotonic() + 5, "x")


if __name__ == "__main__":
    unittest.main()
