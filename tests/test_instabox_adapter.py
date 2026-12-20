"""Unit tests for examples/instabox_adapter.py (no network, fake opener).

Fake hosts that must be ACCEPTED use *.provider.internal (.internal
is ICANN-reserved for private use, never delegated): RFC 2606
example.*/.test hosts are rejected by the placeholder guard by
design, so accepted-host fixtures cannot use them (the placeholder
cases below still use api.invalid/api.test/api.example).
"""

import io
import json
import os
import sys
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "examples"))

from instabox_adapter import (  # noqa: E402
    InstaBoxAdapter,
    MultiAccountAdapter,
    PlatformUnknownError,
    _open_before_deadline,
    _read_capped,
    _run_before_deadline,
    adapter_from_env,
    machine_ids_from_env,
)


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


def make_adapter(responses, **kwargs):
    calls = []

    def opener(request, timeout=None):
        calls.append(request)
        item = responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    kwargs.setdefault("sleep", lambda _s: None)
    adapter = InstaBoxAdapter(
        api_base="https://api.provider.internal",
        api_key="test-key-not-real",
        opener=opener,
        **kwargs,
    )
    return adapter, calls


class AdapterTests(unittest.TestCase):
    def test_get_state_running(self):
        adapter, calls = make_adapter([FakeResponse(200, {"status": "running"})])
        self.assertEqual(adapter.get_state("machine-a"), "running")
        self.assertEqual(calls[0].get_header("X-api-key"), "test-key-not-real")

    def test_get_state_aliases_and_wrapper(self):
        adapter, _ = make_adapter([FakeResponse(200, {"machine": {"state": "paused"}})])
        self.assertEqual(adapter.get_state("machine-a"), "suspended")

    def test_unknown_status_raises_fail_closed(self):
        adapter, _ = make_adapter([FakeResponse(200, {"status": "frobnicate"})])
        with self.assertRaises(PlatformUnknownError):
            adapter.get_state("machine-a")

    def test_malformed_json_raises(self):
        adapter, _ = make_adapter([FakeResponse(200, b"not json")])
        with self.assertRaises(PlatformUnknownError):
            adapter.get_state("machine-a")

    def test_409_not_retried(self):
        err = urllib.error.HTTPError("u", 409, "conflict", {}, io.BytesIO(b"{}"))
        adapter, calls = make_adapter([err])
        with self.assertRaises(PlatformUnknownError):
            adapter.resume("machine-a")
        self.assertEqual(len(calls), 1)

    def test_5xx_retried_then_success_same_idempotency_key(self):
        adapter, calls = make_adapter(
            [FakeResponse(503, {}), FakeResponse(200, {})]
        )
        adapter.resume("machine-a")
        self.assertEqual(len(calls), 2)
        keys = [c.get_header("Idempotency-key") for c in calls]
        self.assertTrue(keys[0])
        self.assertEqual(keys[0], keys[1])

    def test_retries_capped_at_three(self):
        adapter, calls = make_adapter(
            [FakeResponse(503, {})] * 5, max_attempts=99
        )
        with self.assertRaises(PlatformUnknownError):
            adapter.get_state("machine-a")
        self.assertEqual(len(calls), 3)

    def test_env_required_and_placeholder_rejected(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(PlatformUnknownError):
                InstaBoxAdapter()
        with mock.patch.dict(
            os.environ,
            {"INSTABOX_API_BASE": "https://api.example.com",
             "INSTABOX_API_KEY": "k"},
            clear=True,
        ):
            with self.assertRaises(PlatformUnknownError):
                InstaBoxAdapter()

    def test_machine_ids_from_env(self):
        with mock.patch.dict(
            os.environ, {"INSTABOX_MACHINE_IDS": "machine-a, machine-b"}, clear=True
        ):
            self.assertEqual(machine_ids_from_env(), ["machine-a", "machine-b"])
        with mock.patch.dict(
            os.environ, {"INSTABOX_MACHINE_IDS": "only-one"}, clear=True
        ):
            with self.assertRaises(PlatformUnknownError):
                machine_ids_from_env()


def make_multi(responses_by_label, **kwargs):
    """Three accounts A/B/C, one machine each, fake openers per account."""
    calls = {label: [] for label in responses_by_label}

    def factory(label):
        queue = list(responses_by_label[label])

        def opener(request, timeout=None):
            calls[label].append(request)
            item = queue.pop(0)
            if isinstance(item, Exception):
                raise item
            return item

        return opener

    env = {"INSTABOX_API_BASE": "https://api.provider.internal"}
    for label in responses_by_label:
        env[f"ACCOUNT_{label}_API_KEY"] = f"key-{label.lower()}-not-real"
        env[f"ACCOUNT_{label}_MACHINE_ID"] = f"machine-{label.lower()}"
    with mock.patch.dict(os.environ, env, clear=True):
        adapter = MultiAccountAdapter.from_env(
            opener_factory=factory, sleep=lambda _s: None
        )
    return adapter, calls


class MultiAccountTests(unittest.TestCase):
    def test_routes_each_machine_to_its_own_account_key(self):
        adapter, calls = make_multi({
            "A": [FakeResponse(200, {"status": "running"})],
            "B": [FakeResponse(200, {"status": "paused"})],
            "C": [FakeResponse(200, {"status": "running"})],
        })
        self.assertEqual(adapter.get_all_states(), {
            "machine-a": "running",
            "machine-b": "suspended",
            "machine-c": "running",
        })
        for label in "ABC":
            self.assertEqual(len(calls[label]), 1)
            self.assertEqual(
                calls[label][0].get_header("X-api-key"),
                f"key-{label.lower()}-not-real",
            )
            self.assertIn(
                f"machine-{label.lower()}", calls[label][0].full_url
            )

    def test_cross_account_machine_rejected_without_network(self):
        adapter, calls = make_multi({"A": [], "B": [], "C": []})
        with self.assertRaises(PlatformUnknownError):
            adapter.get_state_for_account("A", "machine-b")
        with self.assertRaises(PlatformUnknownError):
            adapter.resume("machine-zzz")  # not in mapping at all
        self.assertEqual(calls, {"A": [], "B": [], "C": []})

    def test_bound_client_rejects_other_accounts_machine(self):
        adapter, calls = make_multi({"A": [], "B": [], "C": []})
        client_a = adapter._accounts["A"]
        with self.assertRaises(PlatformUnknownError):
            client_a.get_state("machine-b")
        with self.assertRaises(PlatformUnknownError):
            client_a.suspend("machine-c")
        self.assertEqual(calls["A"], [])

    def test_single_account_outage_isolated_as_unknown(self):
        adapter, _ = make_multi({
            "A": [FakeResponse(503, {})] * 3,
            "B": [FakeResponse(200, {"status": "running"})],
            "C": [FakeResponse(200, {"status": "paused"})],
        })
        self.assertEqual(adapter.get_all_states(), {
            "machine-a": "unknown",
            "machine-b": "running",
            "machine-c": "suspended",
        })

    def test_wrong_key_isolated_and_not_retried(self):
        err = urllib.error.HTTPError("u", 401, "unauthorized", {}, io.BytesIO(b"{}"))
        adapter, calls = make_multi({
            "A": [err],
            "B": [FakeResponse(200, {"status": "running"})],
            "C": [FakeResponse(200, {"status": "running"})],
        })
        states = adapter.get_all_states()
        self.assertEqual(states["machine-a"], "unknown")
        self.assertEqual(states["machine-b"], "running")
        self.assertEqual(len(calls["A"]), 1)  # 401 never retried

    def test_rate_limit_isolated_and_bounded(self):
        adapter, calls = make_multi({
            "A": [FakeResponse(429, {})] * 5,
            "B": [FakeResponse(200, {"status": "running"})],
            "C": [FakeResponse(200, {"status": "running"})],
        })
        states = adapter.get_all_states()
        self.assertEqual(states["machine-a"], "unknown")
        self.assertEqual(states["machine-c"], "running")
        self.assertEqual(len(calls["A"]), 3)  # bounded retries, then unknown
        self.assertEqual(len(calls["B"]), 1)  # other accounts unaffected

    def test_mapping_missing_or_partial_config_fails_closed(self):
        # Key without machine id.
        with mock.patch.dict(os.environ, {
            "INSTABOX_API_BASE": "https://api.provider.internal",
            "ACCOUNT_A_API_KEY": "key-a-not-real",
            "ACCOUNT_B_API_KEY": "key-b-not-real",
            "ACCOUNT_B_MACHINE_ID": "machine-b",
        }, clear=True):
            with self.assertRaises(PlatformUnknownError):
                MultiAccountAdapter.from_env()
        # Same machine claimed by two accounts.
        with mock.patch.dict(os.environ, {
            "INSTABOX_API_BASE": "https://api.provider.internal",
            "ACCOUNT_A_API_KEY": "key-a-not-real",
            "ACCOUNT_A_MACHINE_ID": "machine-x",
            "ACCOUNT_B_API_KEY": "key-b-not-real",
            "ACCOUNT_B_MACHINE_ID": "machine-x",
        }, clear=True):
            with self.assertRaises(PlatformUnknownError):
                MultiAccountAdapter.from_env()
        # No account vars at all.
        with mock.patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(PlatformUnknownError):
                MultiAccountAdapter.from_env()

    def test_typo_account_env_var_fails_closed_not_silent_drop(self):
        # ACCOUNT_C_KEY is a typo for ACCOUNT_C_API_KEY: account C must
        # not be silently ignored while A/B start up.
        with mock.patch.dict(os.environ, {
            "INSTABOX_API_BASE": "https://api.provider.internal",
            "ACCOUNT_A_API_KEY": "key-a-not-real",
            "ACCOUNT_A_MACHINE_ID": "machine-a",
            "ACCOUNT_B_API_KEY": "key-b-not-real",
            "ACCOUNT_B_MACHINE_ID": "machine-b",
            "ACCOUNT_C_KEY": "key-c-not-real",
            "ACCOUNT_C_MACHINE_ID": "machine-c",
        }, clear=True):
            with self.assertRaises(PlatformUnknownError):
                MultiAccountAdapter.from_env()
            with self.assertRaises(PlatformUnknownError):
                adapter_from_env()

    def test_unexpected_opener_exception_isolated_as_unknown(self):
        adapter, _ = make_multi({
            "A": [ValueError("custom opener bug")],
            "B": [FakeResponse(200, {"status": "running"})],
            "C": [FakeResponse(200, {"status": "running"})],
        })
        states = adapter.get_all_states()
        self.assertEqual(states["machine-a"], "unknown")
        self.assertEqual(states["machine-b"], "running")
        self.assertEqual(states["machine-c"], "running")

    def test_per_account_api_base_override(self):
        seen = {}

        def factory(label):
            def opener(request, timeout=None):
                seen[label] = request.full_url
                return FakeResponse(200, {"status": "running"})
            return opener

        with mock.patch.dict(os.environ, {
            "INSTABOX_API_BASE": "https://shared.provider.internal",
            "ACCOUNT_A_API_KEY": "key-a-not-real",
            "ACCOUNT_A_MACHINE_ID": "machine-a",
            "ACCOUNT_A_API_BASE": "https://a-only.provider.internal",
            "ACCOUNT_B_API_KEY": "key-b-not-real",
            "ACCOUNT_B_MACHINE_ID": "machine-b",
        }, clear=True):
            adapter = MultiAccountAdapter.from_env(
                opener_factory=factory, sleep=lambda _s: None
            )
        adapter.get_all_states()
        self.assertTrue(seen["A"].startswith("https://a-only.provider.internal/"))
        self.assertTrue(seen["B"].startswith("https://shared.provider.internal/"))

    def test_adapter_from_env_prefers_multi_then_legacy(self):
        with mock.patch.dict(os.environ, {
            "INSTABOX_API_BASE": "https://api.provider.internal",
            "ACCOUNT_A_API_KEY": "key-a-not-real",
            "ACCOUNT_A_MACHINE_ID": "machine-a",
            "ACCOUNT_B_API_KEY": "key-b-not-real",
            "ACCOUNT_B_MACHINE_ID": "machine-b",
        }, clear=True):
            self.assertIsInstance(adapter_from_env(), MultiAccountAdapter)
        with mock.patch.dict(os.environ, {
            "INSTABOX_API_BASE": "https://api.provider.internal",
            "INSTABOX_API_KEY": "key-not-real",
            "INSTABOX_MACHINE_IDS": "machine-a,machine-b",
        }, clear=True):
            legacy = adapter_from_env()
            self.assertIsInstance(legacy, InstaBoxAdapter)
            self.assertNotIsInstance(legacy, MultiAccountAdapter)


class GeminiReviewTests(unittest.TestCase):
    def test_ambiguous_state_words_are_unknown(self):
        for word in ("idle", "stopped", "offline"):
            with self.assertRaises(PlatformUnknownError):
                InstaBoxAdapter._extract_state({"status": word}, "machine-a")

    def test_placeholder_substring_does_not_kill_real_key(self):
        a = InstaBoxAdapter(api_base="https://api.provider.internal",
                            api_key="sk-xxx-replace-123-not-real",
                            opener=lambda *a, **k: None, sleep=lambda _s: None)
        self.assertIsNotNone(a)
        with self.assertRaises(PlatformUnknownError):
            InstaBoxAdapter(api_base="https://api.provider.internal", api_key="changeme",
                            opener=lambda *a, **k: None, sleep=lambda _s: None)

    def test_base_with_query_or_userinfo_rejected_and_nan_timeout(self):
        for base in ("https://api.provider.internal/?x=1", "https://u:p@api.provider.internal", "https://api.provider.internal/#f"):
            with self.assertRaises(PlatformUnknownError):
                InstaBoxAdapter(api_base=base, api_key="k-not-real",
                                opener=lambda *a, **k: None, sleep=lambda _s: None)
        with self.assertRaises(PlatformUnknownError):
            InstaBoxAdapter(api_base="https://api.provider.internal", api_key="k-not-real",
                            timeout_seconds=float("nan"),
                            opener=lambda *a, **k: None, sleep=lambda _s: None)

    def test_retry_after_http_date(self):
        import email.utils, time as _t
        from instabox_adapter import _retry_after_seconds
        future = email.utils.formatdate(_t.time() + 10, usegmt=True)
        self.assertTrue(0 < _retry_after_seconds({"Retry-After": future}) <= 30)

class ReviewFixAdapterTests(unittest.TestCase):
    def _adapter(self, opener):
        return InstaBoxAdapter(api_base="https://api.provider.internal", api_key="key-not-real",
                               opener=opener, sleep=lambda _s: None)
    def test_http_exception_is_unknown_not_crash(self):
        import http.client
        def opener(req, timeout=None): raise http.client.RemoteDisconnected("x")
        with self.assertRaises(PlatformUnknownError):
            self._adapter(opener).get_state("machine-a")
    def test_cooldown_until_ms_and_iso_and_desired_state(self):
        import time as _t, datetime
        future_ms = (_t.time() + 600) * 1000
        self.assertEqual(InstaBoxAdapter._extract_state(
            {"status": "running", "cooldownUntil": future_ms}, "m"), "cooldown")
        iso = datetime.datetime.fromtimestamp(_t.time() + 600, datetime.timezone.utc).isoformat()
        self.assertEqual(InstaBoxAdapter._extract_state(
            {"status": "running", "cooldown_until": iso}, "m"), "cooldown")
        self.assertEqual(InstaBoxAdapter._extract_state(
            {"status": "paused", "desiredState": "suspended"}, "m"), "suspended")
    def test_placeholder_subdomain_and_blank_key_and_bad_id(self):
        with self.assertRaises(PlatformUnknownError):
            InstaBoxAdapter(api_base="https://api.example.com", api_key="k",
                            opener=lambda *a, **k: None, sleep=lambda _s: None)
        with self.assertRaises(PlatformUnknownError):
            InstaBoxAdapter(api_base="https://api.provider.internal", api_key="   ",
                            opener=lambda *a, **k: None, sleep=lambda _s: None)
        a = self._adapter(lambda *x, **k: None)
        for bad in ("", " machine-a", "machine a", "x" * 200):
            with self.assertRaises(PlatformUnknownError):
                a.get_state(bad)
    def test_unrelated_account_env_ignored_lowercase_rejected(self):
        from instabox_adapter import _account_labels_from_env
        with mock.patch.dict(os.environ, {"ACCOUNT_ID": "123", "ACCOUNT_NAME": "x"}, clear=True):
            self.assertEqual(_account_labels_from_env(), set())
        with mock.patch.dict(os.environ, {"ACCOUNT_a_API_KEY": "k"}, clear=True):
            with self.assertRaises(PlatformUnknownError):
                _account_labels_from_env()


class Round6AdapterTests(unittest.TestCase):
    def test_cooldown_never_downgraded_and_strict_until(self):
        import time as _t
        self.assertEqual(InstaBoxAdapter._extract_state(
            {"status":"cooldown","desiredState":"suspended"},"m"),"cooldown")
        for bad in (float("nan"), float("inf"), True, {"x":1}, [1],
                    "2999-01-01T00:00:00"):  # naive ISO
            with self.assertRaises(PlatformUnknownError):
                InstaBoxAdapter._extract_state(
                    {"status":"running","cooldown_until":bad},"m")
        with self.assertRaises(PlatformUnknownError):  # outer id mismatch
            InstaBoxAdapter._extract_state(
                {"id":"other","data":{"status":"running"}},"m")
    def test_explicit_empty_and_url_tricks_and_retry_after(self):
        for kw in ({"api_base":""}, dict([("api_"+"key","")]),
                   {"api_base":"https://@api.provider.internal"},
                   {"api_base":"https://api.provider.internal?"}):
            args={"api_base":"https://api.provider.internal",("api_"+"key"):"k-test",
                  "opener":lambda *a,**k:None,"sleep":lambda _s:None}
            args.update(kw)
            with self.assertRaises(PlatformUnknownError):
                InstaBoxAdapter(**args)
        from instabox_adapter import _retry_after_seconds, _is_placeholder
        self.assertEqual(_retry_after_seconds({"Retry-After":"nan"}),0.0)
        self.assertEqual(_retry_after_seconds({"retry-after":"5"}),5.0)
        self.assertTrue(_is_placeholder("https://api.example.org."))
        self.assertTrue(_is_placeholder("https://x.example.net"))
    def test_env_typo_api_url_rejected(self):
        from instabox_adapter import _account_labels_from_env
        for name in ("ACCOUNT_C_API_URL","ACCOUNT_C_MACHIN_ID"):
            with mock.patch.dict(os.environ,{name:"x"},clear=True):
                with self.assertRaises(PlatformUnknownError):
                    _account_labels_from_env()


class Review5InstaboxTests(unittest.TestCase):
    def test_nested_ok_false_string_false_unknown(self):
        for payload in ({"ok": True, "data": {"success": False}},
                        {"result": [{"ok": "False"}]},
                        {"data": {"data": {"ok": " false "}}},
                        {"machine": {"success": 0}}):
            adapter, _ = make_adapter([FakeResponse(200, payload)])
            with self.assertRaises(PlatformUnknownError, msg=str(payload)):
                adapter.resume("machine-a")
        adapter, _ = make_adapter([FakeResponse(
            200, {"status": "running", "data": {"ok": "False"}})])
        with self.assertRaises(PlatformUnknownError):
            adapter.get_state("machine-a")

    def test_multi_wrapper_state_contradiction_unknown(self):
        ex = InstaBoxAdapter._extract_state
        for payload in (
                {"status": "running", "data": {"status": "paused"}},
                {"data": {"status": "running"},
                 "result": {"status": "down"}},
                {"status": "running",
                 "data": {"data": {"status": "paused"}}},
                {"status": "running", "data": [{"status": "paused"}]},
                {"machine": {"status": "running"},
                 "data": {"status": "cooldown"}},
                {"status": "running", "data": "paused"}):
            with self.assertRaises(PlatformUnknownError, msg=str(payload)):
                ex(payload, "machine-a")
        self.assertEqual(ex({
            "status": "running", "data": {"status": "running"},
            "result": [{"state": "active"}]}, "machine-a"), "running")
        adapter, _ = make_adapter([FakeResponse(200, {
            "data": {"status": "running"},
            "result": {"status": "paused"}})])
        with self.assertRaises(PlatformUnknownError):
            adapter.get_state("machine-a")

    def test_watchdog_absolute_deadline_headers_and_chunk_size(self):
        import time as _t
        def slow_opener(request, timeout=None):
            _t.sleep(0.6)
            return FakeResponse(200, {"status": "running"})
        start = _t.monotonic()
        with self.assertRaises(PlatformUnknownError):
            _open_before_deadline(slow_opener, object(), 10,
                                  start + 0.05, "headers")
        self.assertLess(_t.monotonic() - start, 0.35)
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
        self.assertEqual(
            _run_before_deadline(lambda: 42, _t.monotonic() + 5, "x"), 42)


if __name__ == "__main__":
    unittest.main()


class AuditFixTests(unittest.TestCase):
    def _adapter(self, responses, **kw):
        return make_adapter(responses, **kw)

    def test_slow_drip_read_deadline(self):
        import time as _t
        from instabox_adapter import _read_capped
        class Drip:
            def read(self, n=-1):
                _t.sleep(0.02)
                return b"x"
        with self.assertRaises(PlatformUnknownError):
            _read_capped(Drip(), 1_000_000, _t.monotonic() + 0.05)
        # Chunked normal read still reassembles.
        class Chunks:
            def __init__(self): self.parts = [b'{"status":', b'"running"}', b""]
            def read(self, n=-1): return self.parts.pop(0)
        self.assertEqual(_read_capped(Chunks(), 1000, _t.monotonic() + 5),
                         b'{"status":"running"}')

    def test_mutating_ok_false_and_202_unknown(self):
        for payload in ({"ok": False}, {"success": False}, {"ok": None}):
            adapter, _ = self._adapter([FakeResponse(200, payload)])
            with self.assertRaises(PlatformUnknownError):
                adapter.resume("machine-a")
        adapter, calls = self._adapter([FakeResponse(202, {"ok": True})] * 3)
        with self.assertRaises(PlatformUnknownError):
            adapter.resume("machine-a")
        self.assertEqual(len(calls), 1)  # never blind-retry a 202
        adapter, _ = self._adapter([FakeResponse(202, {"status": "running"})])
        with self.assertRaises(PlatformUnknownError):
            adapter.get_state("machine-a")

    def test_down_not_downgraded_and_contradictions_unknown(self):
        import time as _t
        ex = InstaBoxAdapter._extract_state
        self.assertEqual(ex({"status": "down", "desiredState": "suspended"}, "m"), "down")
        self.assertEqual(ex({"status": "down", "cooldown_until": _t.time() + 600}, "m"), "down")
        for payload in (
            {"status": "running", "state": "paused"},
            {"status": "running", "data": {"status": "down"}},
            {"status": 3},
            {"id": 123, "status": "running"},
            {"data": {"id": {"nested": 1}, "status": "running"}},
            {"machine": {"id": "other", "status": "running"}},
            {"status": "running", "desiredState": 5},
        ):
            with self.assertRaises(PlatformUnknownError, msg=str(payload)):
                ex(payload, "machine-a")

    def test_cooldown_magnitude_window(self):
        import time as _t
        ex = InstaBoxAdapter._extract_state
        for bad in (12345, _t.time() + 10 * 365 * 86400, _t.time() * 1e6,
                    "2999-01-01T00:00:00+00:00", -5):
            with self.assertRaises(PlatformUnknownError, msg=str(bad)):
                ex({"status": "running", "cooldown_until": bad}, "m")
        # Recently-expired cooldown is plausible: status stands.
        self.assertEqual(ex({"status": "running",
                             "cooldown_until": _t.time() - 600}, "m"), "running")
        with self.assertRaises(PlatformUnknownError):  # contradictory pair
            ex({"status": "suspended", "cooldown_until": _t.time() + 600,
                "cooldownUntil": _t.time() + 7200}, "m")

    def test_deep_bigint_duplicate_json_unknown(self):
        deep = b'{"status":"running","x":' + b"[" * 300 + b"]" * 300 + b"}"
        for body in (deep,
                     b'{"status":"running","n":123456789012345678901234567890}',
                     b'{"status":"running","status":"down"}',
                     b'{"status":"running","n":1e999}'):
            adapter, _ = self._adapter([FakeResponse(200, body)])
            with self.assertRaises(PlatformUnknownError, msg=body[:40]):
                adapter.get_state("machine-a")

    def test_placeholder_unified_and_allowlist_types(self):
        for key in ("${KEY}", "<your-key>", "your-key-123", "{{key}}"):
            with self.assertRaises(PlatformUnknownError, msg=key):
                InstaBoxAdapter(api_base="https://api.provider.internal", api_key=key,
                                opener=lambda *a, **k: None, sleep=lambda _s: None)
        for base in ("https://api.invalid", "https://api.test",
                     "https://your-api.provider.internal", "https://api.example"):
            with self.assertRaises(PlatformUnknownError, msg=base):
                InstaBoxAdapter(api_base=base, api_key="k-not-real",
                                opener=lambda *a, **k: None, sleep=lambda _s: None)
        for allowed in ("machine-a", [123], [None], ["machine-a", "machine-a"],
                        {"machine-a": 1}, 42):
            with self.assertRaises(PlatformUnknownError, msg=str(allowed)):
                InstaBoxAdapter(api_base="https://api.provider.internal",
                                api_key="k-not-real", allowed_machine_ids=allowed,
                                opener=lambda *a, **k: None, sleep=lambda _s: None)

    def test_base_port_ipv6_and_secret_ascii(self):
        for base in ("https://api.provider.internal:99999", "https://api.provider.internal:0",
                     "https://[12345::1]", "https://api_host.provider.internal",
                     "https://api.provider.internal:abc"):
            with self.assertRaises(PlatformUnknownError, msg=base):
                InstaBoxAdapter(api_base=base, api_key="k-not-real",
                                opener=lambda *a, **k: None, sleep=lambda _s: None)
        for base in ("https://[2001:db8::1]:8443", "https://127.0.0.1:8443"):
            InstaBoxAdapter(api_base=base, api_key="k-not-real",
                            opener=lambda *a, **k: None, sleep=lambda _s: None)
        for key in ("kéy-not-real", "key with space", "key\tTabbed"):
            with self.assertRaises(PlatformUnknownError, msg=key):
                InstaBoxAdapter(api_base="https://api.provider.internal", api_key=key,
                                opener=lambda *a, **k: None, sleep=lambda _s: None)

    def test_machine_id_traversal_rejected(self):
        adapter, calls = self._adapter([])
        for bad in ("../machine-a", "..", ".", "a/b", "a\\b", "a..b"):
            with self.assertRaises(PlatformUnknownError, msg=bad):
                adapter.get_state(bad)
        self.assertEqual(calls, [])

    def test_no_env_proxy_and_429_jitter(self):
        import urllib.request
        with mock.patch.dict(os.environ,
                             {"https_proxy": "http://127.0.0.1:9"}, clear=False):
            adapter = InstaBoxAdapter(api_base="https://api.provider.internal",
                                      api_key="k-not-real", sleep=lambda _s: None)
        handlers = adapter._opener.__self__.handlers
        self.assertFalse(any(isinstance(h, urllib.request.ProxyHandler)
                             for h in handlers))
        waits = []
        adapter, _ = make_adapter(
            [FakeResponse(429, {}, headers={"Retry-After": "5"}),
             FakeResponse(429, {}), FakeResponse(200, {"status": "running"})],
            sleep=waits.append)
        self.assertEqual(adapter.get_state("machine-a"), "running")
        self.assertGreaterEqual(waits[0], 5.0)  # Retry-After honoured
        self.assertTrue(2.0 <= waits[1] <= 3.0)  # backoff + jitter

    def test_timeout_attempts_types(self):
        for kw in ({"timeout_seconds": "10"}, {"timeout_seconds": True},
                   {"timeout_seconds": float("nan")},
                   {"timeout_seconds": float("inf")},
                   {"max_attempts": 2.5}, {"max_attempts": "3"},
                   {"max_attempts": True}):
            with self.assertRaises(PlatformUnknownError, msg=str(kw)):
                InstaBoxAdapter(api_base="https://api.provider.internal",
                                api_key="k-not-real",
                                opener=lambda *a, **k: None,
                                sleep=lambda _s: None, **kw)

    def test_giant_timeout_attempts_clamp_overflow_safe(self):
        # Giant finite timeouts/attempts clamp to the caps
        # (documented [1, 30] / [1, 3]) overflow-safely: a
        # 400-digit int must not OverflowError in isfinite/
        # float conversion on the way to the clamp.
        for kw, want in (({"timeout_seconds": 10 ** 400}, 30.0),
                         ({"timeout_seconds": 1e308}, 30.0),
                         ({"timeout_seconds": -(10 ** 400)}, 1.0),
                         ({"timeout_seconds": 0}, 1.0)):
            adapter = InstaBoxAdapter(
                api_base="https://api.provider.internal",
                api_key="k-not-real",
                opener=lambda *a, **k: None,
                sleep=lambda _s: None, **kw)
            self.assertEqual(adapter._timeout, want, kw)
        adapter = InstaBoxAdapter(
            api_base="https://api.provider.internal",
            api_key="k-not-real",
            opener=lambda *a, **k: None, sleep=lambda _s: None,
            max_attempts=10 ** 400)
        self.assertEqual(adapter._max_attempts, 3)
