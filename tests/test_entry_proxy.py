"""Visitor entry proxy tests: duty-only, fence/expiry, passive retry,
ready-gated seamless handover, draining, stale-if-error cache.

The fake transport records every upstream it is asked to contact;
several tests assert the resting machines are NEVER contacted --
that is the anti-cooldown property this layer exists for.  The
visitor simulation at the bottom hammers the proxy through a full
handover and asserts zero visitor-visible failures.
"""
import contextlib
import email.utils
import http.client
import io
import os
import shutil
import socket
import subprocess
import json
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "examples"))

import entry_proxy as ep  # noqa: E402

UPSTREAMS = {"machine-a": "https://a.example.org",
             "machine-b": "https://b.example.org",
             "machine-c": "https://c.example.org"}
NOW = 1_800_000_000.0


def payload(duty="machine-a", fence=7, at=NOW - 60, ready=None):
    data = {"duty": duty, "next": "machine-b", "fence": fence,
            "at": int(at)}
    if ready is not None:
        data["ready"] = ready
    return data


class FakeTransport:
    """Scripted transport: list of (status, headers, body) or
    UpstreamError, consumed in order; records contacted duty ids."""

    def __init__(self, script):
        self.script = list(script)
        self.contacted = []
        self.requests = []          # (duty, method, path, body)

    def __call__(self, target, method, path, headers, body):
        self.contacted.append(target.duty)
        self.requests.append((target.duty, method, path, body))
        item = self.script.pop(0) if self.script else (200, {}, [b"ok"])
        if isinstance(item, Exception):
            raise item
        status, headers, chunks = item
        return status, headers, iter(chunks)


def make_proxy(store, transport, **kw):
    kw.setdefault("sleep", lambda _s: None)
    kw.setdefault("pending_source",
                  lambda force: store.pending(now=NOW))
    kw.setdefault("promote", lambda t: store.promote(t, now=NOW))
    return ep.EntryProxy(lambda force: store.current(now=NOW),
                         transport, **kw)


class TestTargetStore(unittest.TestCase):
    def setUp(self):
        self.store = ep.TargetStore(UPSTREAMS, max_age=3600,
                                    clock=lambda: NOW)

    def test_accept_and_switch_duty_same_fence(self):
        # Fence is the keeper term; duty legitimately changes within
        # it at handover (newer at).  Legacy payload (no ready):
        # the successor is pending, old duty keeps serving until a
        # first-request trial promotes it.
        self.store.offer(payload("machine-a", at=NOW - 600), now=NOW)
        got = self.store.offer(payload("machine-b", at=NOW - 60), now=NOW)
        self.assertEqual(got.duty, "machine-b")
        self.assertEqual(self.store.current(now=NOW).duty, "machine-a")
        self.assertEqual(self.store.pending(now=NOW).duty, "machine-b")
        self.assertTrue(self.store.promote(got, now=NOW))
        self.assertEqual(self.store.current(now=NOW).base_url,
                         "https://b.example.org")
        self.assertIsNone(self.store.pending(now=NOW))

    def test_ready_flag_gates_cutover(self):
        self.store.offer(payload("machine-a", at=NOW - 600), now=NOW)
        # ready=false: prewarming, held pending, old keeps serving.
        self.store.offer(payload("machine-b", at=NOW - 300, ready=False),
                         now=NOW)
        self.assertEqual(self.store.current(now=NOW).duty, "machine-a")
        self.assertFalse(self.store.pending(now=NOW).ready)
        # ready=true (newer at): cut over at once.
        self.store.offer(payload("machine-b", at=NOW - 60, ready=True),
                         now=NOW)
        self.assertEqual(self.store.current(now=NOW).duty, "machine-b")
        self.assertIsNone(self.store.pending(now=NOW))
        with self.assertRaises(ep.TargetRejected) as cm:
            self.store.offer(payload("machine-c", at=NOW, ready="yes"),
                             now=NOW)
        self.assertEqual(cm.exception.reason, "bad_ready")

    def test_pending_expires_and_superseded_promote_refused(self):
        self.store.offer(payload("machine-a", at=NOW - 600), now=NOW)
        stale = self.store.offer(payload("machine-b", at=NOW - 300),
                                 now=NOW)
        self.store.offer(payload("machine-c", at=NOW - 60), now=NOW)
        # Keeper superseded b with c: a slow trial of b must not
        # promote it over c.
        self.assertFalse(self.store.promote(stale, now=NOW))
        self.assertEqual(self.store.pending(now=NOW).duty, "machine-c")
        # Expired pending is dropped, never trialled (may be resting).
        self.assertIsNone(self.store.pending(now=NOW + 3601))

    def test_stale_fence_rejected(self):
        self.store.offer(payload(fence=7), now=NOW)
        with self.assertRaises(ep.TargetRejected) as cm:
            self.store.offer(payload("machine-b", fence=6, at=NOW),
                             now=NOW)
        self.assertEqual(cm.exception.reason, "stale_fence")
        self.assertEqual(self.store.current(now=NOW).duty, "machine-a")

    def test_older_at_same_fence_rejected(self):
        # Delayed duplicate push must not roll traffic back to the
        # machine that just went off duty.
        self.store.offer(payload("machine-b", at=NOW - 60), now=NOW)
        with self.assertRaises(ep.TargetRejected) as cm:
            self.store.offer(payload("machine-a", at=NOW - 600), now=NOW)
        self.assertEqual(cm.exception.reason, "stale_at")

    def test_expired_and_future_rejected(self):
        with self.assertRaises(ep.TargetRejected) as cm:
            self.store.offer(payload(at=NOW - 3601), now=NOW)
        self.assertEqual(cm.exception.reason, "expired_target")
        with self.assertRaises(ep.TargetRejected) as cm:
            self.store.offer(payload(at=NOW + 3600), now=NOW)
        self.assertEqual(cm.exception.reason, "future_target")

    def test_huge_int_at_rejected_bad_at_not_overflow(self):
        # 10**400 is a valid JSON integer but float() conversion
        # overflows: parse_target must refuse it as bad_at, and
        # offer() must surface that, never an OverflowError crash.
        data = payload(ready=True)
        data["at"] = 10 ** 400
        with self.assertRaises(ep.TargetRejected) as cm:
            ep.parse_target(data, UPSTREAMS, now=NOW, max_age=3600)
        self.assertEqual(cm.exception.reason, "bad_at")
        with self.assertRaises(ep.TargetRejected) as cm:
            self.store.offer(data, now=NOW)
        self.assertEqual(cm.exception.reason, "bad_at")
        self.assertIsNone(self.store.current(now=NOW))

    def test_current_expires_at_request_time(self):
        self.store.offer(payload(at=NOW - 60), now=NOW)
        self.assertIsNotNone(self.store.current(now=NOW + 3500))
        self.assertIsNone(self.store.current(now=NOW + 3601))

    def test_allowlist_and_poisoned_url_rejected(self):
        with self.assertRaises(ep.TargetRejected):
            self.store.offer(payload("machine-z"), now=NOW)
        bad = payload()
        bad["base_url"] = "https://evil.example.org"
        with self.assertRaises(ep.TargetRejected) as cm:
            self.store.offer(bad, now=NOW)
        self.assertEqual(cm.exception.reason, "base_url_mismatch")
        with self.assertRaises(ep.TargetRejected):
            self.store.offer(payload(fence=ep.MAX_FENCE + 1), now=NOW)

    def test_fence_floor_persists_across_restart(self):
        with tempfile.TemporaryDirectory() as td:
            state = Path(td, "floor.json")
            s1 = ep.TargetStore(UPSTREAMS, max_age=3600,
                                state_path=state, clock=lambda: NOW)
            s1.offer(payload(fence=9), now=NOW)
            s2 = ep.TargetStore(UPSTREAMS, max_age=3600,
                                state_path=state, clock=lambda: NOW)
            with self.assertRaises(ep.TargetRejected):
                s2.offer(payload("machine-b", fence=8, at=NOW), now=NOW)

    def test_target_file_atomic_switch_and_torn_read(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td, "entry.json")
            tf = ep.TargetFile(path, self.store)
            self.assertIsNone(tf.refresh(wait=True))          # missing file
            path.write_text(json.dumps(payload("machine-a", at=NOW - 600)))
            self.assertEqual(tf.refresh(wait=True).duty, "machine-a")
            path.write_text(json.dumps(payload("machine-b", at=NOW - 60)))
            # Legacy push: successor pending, old duty still serving.
            self.assertEqual(tf.refresh(wait=True).duty, "machine-a")
            self.assertEqual(tf.pending(wait=True).duty, "machine-b")
            path.write_text(json.dumps(
                payload("machine-b", at=NOW - 30, ready=True)))
            self.assertEqual(tf.refresh(wait=True).duty, "machine-b")  # cutover
            path.write_text("{torn")
            # Torn read keeps the accepted target, does not crash.
            self.assertEqual(tf.refresh(force=True, wait=True).duty, "machine-b")


class TestProxyCore(unittest.TestCase):
    def setUp(self):
        self.store = ep.TargetStore(UPSTREAMS, max_age=3600,
                                    clock=lambda: NOW)
        self.store.offer(payload("machine-a"), now=NOW)

    def test_only_duty_contacted_never_resting(self):
        transport = FakeTransport([(200, {}, [b"hello"])])
        resp = make_proxy(self.store, transport).handle(
            "GET", "/", {"Host": "www.example.com"})
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.read_all(), b"hello")
        self.assertEqual(transport.contacted, ["machine-a"])

    def test_502_retry_same_duty_then_success(self):
        transport = FakeTransport([(502, {}, [b"bad"]),
                                   (200, {}, [b"ok"])])
        resp = make_proxy(self.store, transport).handle("GET", "/", {})
        self.assertEqual(resp.status, 200)
        self.assertEqual(transport.contacted,
                         ["machine-a", "machine-a"])

    def test_retry_picks_up_handover_target(self):
        # Handover instant: old duty 502s, keeper push lands, the
        # retry must go to the NEW duty -- and still never to the
        # resting third machine.
        store = self.store
        calls = []

        def source(force):
            if force:  # retry re-read: handover has landed
                store.offer(payload("machine-b", at=NOW - 30), now=NOW)
            return store.current(now=NOW)

        transport = FakeTransport([(502, {}, [b"bad"]),
                                   (200, {}, [b"new-duty"])])
        proxy = ep.EntryProxy(
            source, transport, sleep=lambda _s: None,
            pending_source=lambda force: store.pending(now=NOW),
            promote=lambda t: store.promote(t, now=NOW))
        resp = proxy.handle("GET", "/", {})
        self.assertEqual(resp.read_all(), b"new-duty")
        self.assertEqual(transport.contacted,
                         ["machine-a", "machine-b"])
        self.assertNotIn("machine-c", transport.contacted)
        self.assertEqual(calls, [])

    def test_no_failover_to_next_on_duty_failure(self):
        transport = FakeTransport(
            [ep.UpstreamError("refused", sent=False)] * 3)
        resp = make_proxy(self.store, transport).handle("GET", "/", {})
        self.assertEqual(resp.status, 503)
        self.assertEqual(resp.headers["Cache-Control"], "no-store")
        self.assertEqual(set(transport.contacted), {"machine-a"})

    def test_post_not_replayed_after_sent_or_502(self):
        transport = FakeTransport([(502, {}, [b"bad"]),
                                   (200, {}, [b"must-not-reach"])])
        resp = make_proxy(self.store, transport).handle(
            "POST", "/submit", {}, b"data")
        self.assertEqual(resp.status, 502)
        self.assertEqual(transport.contacted, ["machine-a"])
        transport2 = FakeTransport(
            [ep.UpstreamError("reset", sent=True),
             (200, {}, [b"must-not-reach"])])
        resp2 = make_proxy(self.store, transport2).handle(
            "POST", "/submit", {}, b"data")
        self.assertEqual(resp2.status, 503)
        self.assertEqual(transport2.contacted, ["machine-a"])

    def test_no_target_degrades_without_contacting_anyone(self):
        empty = ep.TargetStore(UPSTREAMS, clock=lambda: NOW)
        transport = FakeTransport([])
        resp = make_proxy(empty, transport).handle("GET", "/", {})
        self.assertEqual(resp.status, 503)
        self.assertEqual(transport.contacted, [])
        # Degradation page leaks no machine identity/URL.
        body = resp.read_all().decode()
        self.assertNotIn("machine-a", body)
        self.assertNotIn("example.org", body)

    def test_upgrade_refused_by_stdlib_proxy(self):
        transport = FakeTransport([])
        resp = make_proxy(self.store, transport).handle(
            "GET", "/ws", {"Upgrade": "websocket"})
        self.assertEqual(resp.status, 501)
        self.assertEqual(transport.contacted, [])


class TestCacheHeaders(unittest.TestCase):
    def test_static_cacheable_dynamic_no_store(self):
        self.assertEqual(
            ep.cache_control_for("GET", "/app.css?v=1", 200, {}, {}),
            "public, max-age=300, stale-if-error=3600")
        self.assertEqual(
            ep.cache_control_for("GET", "/api/items", 200, {}, {}),
            "no-store")
        self.assertEqual(  # personalised static: no shared cache
            ep.cache_control_for("GET", "/app.css", 200,
                                 {"Cookie": "s=1"}, {}),
            "no-store")
        self.assertEqual(
            ep.cache_control_for("POST", "/app.css", 200, {}, {}),
            "no-store")
        self.assertEqual(  # HEAD is cacheable like GET
            ep.cache_control_for("HEAD", "/app.css", 200, {}, {}),
            "public, max-age=300, stale-if-error=3600")
        self.assertEqual(  # Authorization: no shared cache
            ep.cache_control_for("GET", "/app.css", 200,
                                 {"Authorization": "Bearer x"}, {}),
            "no-store")
        self.assertEqual(  # Set-Cookie response: no public cache
            ep.cache_control_for("GET", "/app.css", 200, {},
                                 {"Set-Cookie": "s=1"}),
            "no-store")

    def test_upstream_passthrough_but_errors_never_cached(self):
        self.assertEqual(
            ep.cache_control_for("GET", "/x", 200, {},
                                 {"Cache-Control": "private, max-age=9"}),
            "private, max-age=9")
        self.assertEqual(
            ep.cache_control_for("GET", "/app.css", 500, {},
                                 {"Cache-Control": "public, max-age=9"}),
            "no-store")
        self.assertEqual(
            ep.cache_control_for("GET", "/app.css", 404, {}, {}),
            "no-store")

    def test_cache_header_applied_end_to_end(self):
        store = ep.TargetStore(UPSTREAMS, clock=lambda: NOW)
        store.offer(payload(), now=NOW)
        transport = FakeTransport([(200, {}, [b"css"])])
        resp = make_proxy(store, transport).handle("GET", "/a.css", {})
        self.assertEqual(resp.headers["Cache-Control"],
                         "public, max-age=300, stale-if-error=3600")


class TestGeneratedConfigs(unittest.TestCase):
    def test_templates_forbid_active_health_checks(self):
        nginx = ep.render_nginx(UPSTREAMS, "www.example.com")
        caddy = ep.render_caddy(UPSTREAMS, "www.example.com")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        for text in (nginx, caddy, worker):
            self.assertIn("NO active health check", text)
            self.assertIn("no-store", text)
        self.assertIn("proxy_next_upstream", nginx)
        self.assertIn("proxy_cache_use_stale", nginx)
        for text in (nginx, caddy, worker):
            self.assertIn("stale-if-error", text)
            self.assertIn("__tribox_entry_health", text)
            self.assertIn("ready", text)
        # Worker retries only GET/HEAD once sent; writes never replay.
        self.assertIn('["GET", "HEAD"]\n      .includes(requestMethod(request))',
                      worker)
        self.assertNotIn('"PUT"', worker)
        self.assertNotIn("health_check", nginx.replace(
            "Do NOT add `health_check`", ""))
        self.assertIn("do NOT set health_uri", caddy)
        self.assertIn("fence", worker)
        self.assertIn("TTL", nginx)
        # Only the duty upstream is wired in nginx/caddy; resting
        # machines must not appear as failover backends.
        self.assertNotIn("b.example.org", nginx)
        self.assertNotIn("b.example.org", caddy)

    def test_template_cache_aligned_with_core(self):
        # Same rule as cache_control_for in every template:
        # >=400 no-store; upstream Cache-Control passthrough on
        # success; static public only for GET/HEAD without
        # Cookie/Authorization/Set-Cookie; dynamic default
        # no-store.  No template may stamp public unconditionally.
        nginx = ep.render_nginx(UPSTREAMS, "www.example.com")
        caddy = ep.render_caddy(UPSTREAMS, "www.example.com")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        # nginx: map-computed headers, not a fixed public stamp.
        self.assertIn("map $status $entry_is_error", nginx)
        self.assertIn("add_header Cache-Control $entry_dynamic_cc",
                      nginx)
        self.assertIn("add_header Cache-Control $entry_static_cc",
                      nginx)
        self.assertIn('"0:0:0:1:0:0:0:0:0:0:0:1" "public, max-age=300, '
                      'stale-if-error=3600"', nginx)
        self.assertIn("proxy_cache_methods GET HEAD;", nginx)
        self.assertIn("proxy_cache_bypass $entry_has_cookie "
                      "$entry_has_authorization\n"
                      "            $entry_req_revalidate;", nginx)
        self.assertIn("$entry_has_set_cookie "
                      "$entry_upstream_is_error", nginx)
        self.assertNotIn('$upstream_http_cache_control always', nginx)
        self.assertNotIn('"public, max-age=300, '
                         'stale-if-error=3600" always', nginx)
        # Caddy: request matcher gates the static branch, and
        # handle_response gates on status/upstream/Set-Cookie.
        self.assertIn("@static_cacheable {", caddy)
        self.assertIn("method GET HEAD", caddy)
        self.assertIn("not header Cookie *", caddy)
        self.assertIn("not header Authorization *", caddy)
        self.assertIn("@error status 4xx 5xx 6xx 7xx 8xx 9xx",
                      caddy)
        self.assertIn("@upstream_cc header_regexp Cache-Control [^\\s,]", caddy)
        self.assertIn("@set_cookie header Set-Cookie *", caddy)
        self.assertIn('header Cache-Control "no-store"', caddy)
        self.assertNotIn("header @static Cache-Control", caddy)
        # Worker: static public checks the method, and the final
        # 502/503/504 retry path also forces no-store.
        self.assertIn('const statik = resp.status === 200',
                      worker)
        self.assertIn('errHeaders.set("cache-control", "no-store")',
                      worker)
        self.assertIn('if (resp.status >= 400\n'
                      '          || malformedCacheControl('
                      'headers.get("cache-control"))\n'
                      '          || badAge\n'
                      '          || requestNoStore || antiCache', worker)
        # nginx: hide the upstream Cache-Control in BOTH
        # locations so add_header replaces it -- exactly one
        # field reaches the visitor, like the core.
        self.assertEqual(
            nginx.count("proxy_hide_header Cache-Control;"), 2)
        # Stale policy alignment: must-revalidate /
        # stale-if-error=0 never enter the stale cache, dynamic
        # public/max-age alone never does, explicit
        # stale-if-error=N caps the window.  nginx/Caddy have no
        # binaries in this environment, so these are string
        # assertions on the generated templates (Worker is also
        # executed under node in TestWorkerTemplateExecution).
        self.assertIn("$entry_stale_forbidden", nginx)
        self.assertIn("$entry_no_explicit_stale", nginx)
        self.assertIn("proxy_cache_background_update off;", nginx)
        self.assertIn("proxy_cache_revalidate on;", nginx)
        self.assertIn("inactive=65m", nginx)
        self.assertNotIn("http_500", nginx)
        self.assertNotIn("proxy_ignore_headers", nginx.replace(
            "do NOT\n# proxy_ignore_headers", "").replace(
            "Do NOT\n# proxy_ignore_headers", "").replace(
            "do not proxy_ignore_headers", ""))
        self.assertIn("must-revalidate", caddy)
        self.assertIn("stale-if-error=0", caddy)
        self.assertIn("never enters the stale cache", caddy)
        self.assertIn("fence_floor_v2", worker)
        self.assertIn("t.at < floor.at", worker)
        self.assertIn("parseCacheControl", worker)
        self.assertIn("must-revalidate", worker)
        # Request-side Cache-Control (nginx/Caddy aligned with
        # the core): request no-cache/Pragma revalidates
        # (bypass), request no-store bypasses + never stores +
        # never gets a public grant; Caddy's static branch
        # excludes request no-store so it cannot stamp public.
        self.assertIn("map $http_cache_control "
                      "$entry_req_no_store", nginx)
        self.assertIn("map $http_cache_control "
                      "$entry_req_no_cache", nginx)
        self.assertIn("map $http_pragma "
                      "$entry_req_pragma_no_cache", nginx)
        self.assertEqual(
            nginx.count("$entry_req_revalidate;"), 2)
        self.assertEqual(
            nginx.count("$entry_req_no_store"), 8)  # maps+key+use
        # Duplicated lifetime directives: nginx never stores
        # them and emits no-store (core/Worker collapse to min).
        self.assertIn("map $upstream_http_cache_control "
                      "$entry_cc_dup_lifetime", nginx)
        self.assertIn("map $upstream_http_age $entry_dup_age",
                      nginx)
        self.assertEqual(nginx.count("$entry_dup_header"), 6)
        self.assertIn('"0:1:0:0:0:0" $upstream_http_cache_control',
                      nginx)
        self.assertIn("not header_regexp Cache-Control "
                      "(?i)(^|,)\\s*no-store(\\s|,|;|=|$)", caddy)
        # The public grant lives only inside the static branch
        # that the no-store matcher gates.
        static_branch = caddy.split("handle @static_cacheable", 1)[1]
        self.assertIn(
            'header Cache-Control "public, max-age=300, '
            'stale-if-error=3600"', static_branch)


    def test_templates_no_store_branch_host_sni_and_bad_cc(self):
        # M1/M2/M3/M4 template alignment.  No nginx/caddy
        # binaries in this environment: string assertions plus
        # regex simulation of the generated map/header_down
        # patterns (PCRE/RE2 subset used here == Python re).
        import re
        nginx = ep.render_nginx(UPSTREAMS, "www.example.com")
        caddy = ep.render_caddy(UPSTREAMS, "www.example.com")

        def nginx_map_pattern(name):
            lines = nginx.splitlines()
            i = [j for j, l in enumerate(lines)
                 if name + " {" in l][0]
            return lines[i + 1].strip()[2:-3]  # strip ~* and " 1;"

        # M1 nginx: malformed lifetime map, folded into the
        # dup-header guard (never stored + emitted no-store).
        self.assertIn("map $upstream_http_cache_control "
                      "$entry_cc_malformed", nginx)
        self.assertIn('map "$entry_cc_dup_lifetime:$entry_dup_age'
                      ':$entry_cc_malformed" $entry_dup_header',
                      nginx)
        malformed = re.compile(
            nginx_map_pattern("$entry_cc_malformed"), re.I)
        for value, bad in [
                ("public, max-age=300", False),
                ('max-age="300"', False),
                ("s-maxage=60, max-age=30", False),
                ("public, max-age=-5", True),
                ("max-age=abc", True),
                ("max-age=12a", True),
                ("public, max-age", True),
                ("max-age=", True),
                ("stale-if-error=-1", True),
                # Junk AFTER the value: malformed, never a
                # prefix read (stale=0 must not slip past
                # the stale-forbidden guard, max-age junk
                # must not pass as a grant).
                ("stale-if-error=0 junk", True),
                ('stale-if-error="0" junk', True),
                ('stale-if-error="0 junk"', True),
                ("stale-if-error=0;", True),
                ('stale-if-error="0";', True),
                ('stale-if-error="0" ;', True),
                ("max-age=300 junk", True),
                ('max-age="300"junk', True),
                ("max-age=300;", True),
                ("max-age=300 ;", True),
                ('max-age="300', True),
                ('max-age=""', True),
                ('max-age=" 300"', True),
                ('max-age="300 "', True),
                ("public, stale-if-error=0 junk, max-age=300",
                 True),
                # Legal spaces / quotes / leading zeros.
                ('stale-if-error = "060"', False),
                ("stale-if-error=00", False),
                ("max-age = 0300 , public", False),
                ('max-age="0300" , public', False),
                ("x-max-age=abc", False)]:
            self.assertEqual(bool(malformed.search(value)), bad,
                             value)
        # M2 nginx: Connection nomination maps; nominated CC
        # cannot pass through, nominated cache headers never
        # store (proxy_no_cache in both locations).
        self.assertIn('map "$upstream_http_connection,'
                      '$upstream_http_proxy_connection"\n'
                      '    $entry_conn_cc', nginx)
        self.assertIn('map "$upstream_http_connection,'
                      '$upstream_http_proxy_connection"\n'
                      '    $entry_conn_cache_headers', nginx)
        conn = re.compile(
            nginx_map_pattern("$entry_conn_cache_headers"), re.I)
        for value, hit in [("keep-alive", False),
                           ("Cache-Control", True),
                           ("keep-alive, Age", True),
                           ("x-age", False),
                           ("close, expires", True)]:
            self.assertEqual(bool(conn.search(value)), hit, value)
        self.assertEqual(
            nginx.count("$entry_conn_cache_headers;"), 2)
        self.assertIn('"0:0:1:1:0:0:0:0:0:1:0:1" "public, '
                      'max-age=300, stale-if-error=3600"', nginx)
        # M3 nginx: request max-age=0 map joins revalidate.
        self.assertIn("map $http_cache_control "
                      "$entry_req_max_age_zero", nginx)
        self.assertIn(":$entry_req_max_age_zero\"", nginx)
        zero = re.compile(
            nginx_map_pattern("$entry_req_max_age_zero"), re.I)
        for value, hit in [("max-age=0", True),
                           ("max-age=00, no-cache", True),
                           ("max-age=0abc", False),
                           ("max-age=10", False)]:
            self.assertEqual(bool(zero.search(value)), hit, value)
        # M4 nginx: Host + SNI name the duty machine in BOTH
        # locations, visitor Host in X-Forwarded-Host; the
        # rewrite comment keeps all three kinds in sync.
        self.assertEqual(nginx.count(
            "proxy_set_header Host a.example.org;"), 2)
        self.assertEqual(nginx.count(
            "proxy_set_header X-Forwarded-Host $host;"), 2)
        self.assertEqual(nginx.count("proxy_ssl_server_name on;"), 2)
        self.assertEqual(nginx.count(
            "proxy_ssl_name a.example.org;"), 2)
        self.assertNotIn("proxy_set_header Host $host;", nginx)
        self.assertIn("ALL THREE kinds", nginx)

        # M1 Caddy: request no-store split FIRST into its own
        # branch; its handle_response excludes upstream CC and
        # forces no-store (errors included -- one unconditional
        # handle_response, no @error/@upstream_cc in it).
        self.assertLess(caddy.index("@request_no_store"),
                        caddy.index("@static_cacheable"))
        no_store_branch = caddy.split(
            "handle @request_no_store", 1)[1].split(
                "@static_cacheable", 1)[0]
        self.assertIn("exclude Cache-Control", no_store_branch)
        self.assertIn('header Cache-Control "no-store"',
                      no_store_branch)
        self.assertNotIn("@upstream_cc", no_store_branch)
        self.assertNotIn("public, max-age", no_store_branch)
        # M1 Caddy: duplicated Age intercepted by response
        # matcher in static+dynamic; duplicated/malformed
        # lifetime rewritten to no-store by header_down regexp.
        self.assertEqual(caddy.count("@dup_age header Age *,*"), 2)
        self.assertEqual(caddy.count(
            "handle_response @dup_age"), 2)
        self.assertEqual(caddy.count(
            "header_down Cache-Control `"), 2)
        pat = re.search(r"header_down Cache-Control `([^`]+)`",
                        caddy).group(1)
        bad_cc = re.compile(pat)
        for value, bad in [
                ("public, max-age=300", False),
                ("max-age=300, s-maxage=60", False),
                ("public, max-age=300, max-age=10", True),
                ("stale-if-error=0, stale-if-error=3600", True),
                ("max-age=-5", True),
                ("max-age=abc", True),
                ("public, max-age", True),
                ("stale-if-error=0 junk", True),
                ('stale-if-error="0" junk', True),
                ('stale-if-error="0 junk"', True),
                ("stale-if-error=0;", True),
                ('stale-if-error="0";', True),
                ("max-age=300 junk", True),
                ('max-age="300"junk', True),
                ("max-age=300;", True),
                ('max-age="300', True),
                ('stale-if-error = "060"', False),
                ("max-age = 0300 , public", False),
                ("must-revalidate, max-age=0", False)]:
            self.assertEqual(bool(bad_cc.match(value)), bad, value)
        # M4 Caddy: all six reverse_proxy blocks name the
        # same duty and set Host to the upstream hostport.
        self.assertEqual(caddy.count(
            "reverse_proxy https://a.example.org"), 6)
        self.assertEqual(caddy.count(
            "            header_up Host {upstream_hostport}"), 6)
        self.assertEqual(caddy.count(
            "            header_up X-Forwarded-Host {host}"), 6)
        self.assertIn("All SIX reverse_proxy blocks", caddy)

    def test_caddy_error_status_4xx_to_9xx_forced_no_store(self):
        # Visitor audit 2: a duty answering 600-999 is an
        # error, never a grant passthrough.  @error must
        # cover 4xx-9xx in BOTH the static and dynamic
        # branches and force no-store before @upstream_cc /
        # the static grant.  NOTE: no caddy binary is
        # available in this environment (shutil.which(
        # "caddy") is None here), so -- like the other
        # template tests -- this is string assertions plus
        # a Python simulation of the status-matcher tokens,
        # NOT a parse/reload by Caddy itself; the template
        # header says to verify with a real binary.
        import re
        caddy = ep.render_caddy(UPSTREAMS, "www.example.com")
        self.assertEqual(
            caddy.count("@error status 4xx 5xx 6xx 7xx 8xx 9xx"),
            2)
        self.assertNotIn("@error status 4xx 5xx\n", caddy)
        tokens = re.search(r"@error status ([0-9x ]+)",
                           caddy).group(1).split()
        self.assertEqual(tokens,
                         ["4xx", "5xx", "6xx", "7xx", "8xx", "9xx"])
        def matches(code):
            return any(t.endswith("xx")
                       and code // 100 == int(t[0])
                       for t in tokens)
        for code in (400, 404, 499, 500, 502, 599, 600, 699,
                     700, 799, 800, 899, 900, 999):
            self.assertTrue(matches(code), code)
        for code in (100, 101, 199, 200, 301, 399, 1000):
            self.assertFalse(matches(code), code)
        blocks = re.findall(
            r"handle_response @error \{\n(.*?)\n            \}",
            caddy, re.S)
        self.assertEqual(len(blocks), 2)
        for block in blocks:
            self.assertIn("exclude Cache-Control", block)
            self.assertIn('header Cache-Control "no-store"',
                          block)
            self.assertIn("copy_response", block)
            self.assertNotIn("public, max-age", block)
        errors = [m.start() for m in
                  re.finditer(r"@error status", caddy)]
        grants = [m.start() for m in
                  re.finditer(r"@upstream_cc header_regexp",
                              caddy)]
        self.assertEqual(len(errors), 2)
        self.assertEqual(len(grants), 2)
        self.assertLess(errors[0], grants[0])
        self.assertLess(errors[0],
                        caddy.index("@status_200 status 200"))
        self.assertLess(errors[1], grants[1])
        # Template limitation labelled: 1xx/101 cannot be
        # intercepted (requested-upgrade passthrough,
        # unsolicited 101 not refused here), >999 is not a
        # matchable final response and falls to
        # handle_errors no-store -- verify with a binary.
        self.assertIn("TEMPLATE LIMITATION (status outside "
                      "400-999)", caddy)
        self.assertIn("UNSOLICITED 101", caddy)
        self.assertIn("handle_errors below answers "
                      "no-store 503", caddy)
        self.assertIn("no caddy binary parses it", caddy)

    def test_init_writes_files_and_refuses_overwrite(self):
        with tempfile.TemporaryDirectory() as td:
            out = Path(td, "entry")
            written = ep.generate_entry_configs(
                out, UPSTREAMS, "www.example.com")
            self.assertEqual({p.name for p in written},
                             {"entry-nginx.conf", "entry-Caddyfile",
                              "entry-worker.js",
                              "entry-target.example.json"})
            with self.assertRaises(SystemExit):
                ep.generate_entry_configs(out, UPSTREAMS,
                                          "www.example.com")


class TestLoadUpstreamsAndCheckTarget(unittest.TestCase):
    def test_load_upstreams_only_service_role(self):
        # The coordinator must never enter the duty allowlist:
        # a target naming it would send visitors to the control
        # machine.  Missing/other roles are excluded too.
        cfg = {"machines": [
            {"id": "machine-a", "role": "service",
             "base_url": "https://a.example.org"},
            {"id": "machine-b", "role": "service",
             "base_url": "https://b.example.org"},
            {"id": "machine-c", "role": "coordinator",
             "base_url": "https://c.example.org"},
            {"id": "machine-d",
             "base_url": "https://d.example.org"},
            {"id": "machine-e", "role": "service"},
        ]}
        with tempfile.TemporaryDirectory() as td:
            path = Path(td, "config.json")
            path.write_text(json.dumps(cfg))
            upstreams = ep.load_upstreams(str(path), [])
        self.assertEqual(upstreams, {
            "machine-a": "https://a.example.org",
            "machine-b": "https://b.example.org"})
        store = ep.TargetStore(upstreams, clock=lambda: NOW)
        with self.assertRaises(ep.TargetRejected) as cm:
            store.offer(payload("machine-c"), now=NOW)
        self.assertEqual(cm.exception.reason,
                         "duty_not_in_allowlist")

    def test_config_machines_non_list_refused(self):
        # Shape regression: machines as a dict/str used to
        # iterate into zero extracted service machines -- an
        # EMPTY allowlist, which parse_target reads as "no
        # allowlist" and then trusts a payload base_url
        # (silent downgrade); machines as int/None crashed
        # with a TypeError traceback.  Every non-list shape
        # is a clean SystemExit, even beside --upstream
        # (malformed shape, not merely an empty extraction
        # --upstream may supplement).
        for machines in ({"id": "machine-a", "role": "service",
                          "base_url": "https://a.example.org"},
                         "machine-a", 123, None, True):
            for upstream in ([], ["machine-b=https://b.example.org"]):
                with self.subTest(machines=type(machines).__name__,
                                  upstream=bool(upstream)), \
                        tempfile.TemporaryDirectory() as td:
                    path = Path(td, "config.json")
                    path.write_text(json.dumps({"machines": machines}))
                    with self.assertRaises(SystemExit) as cm:
                        ep.load_upstreams(str(path), upstream)
                    self.assertIn("machines must be a list",
                                  str(cm.exception))

    def test_config_zero_service_refused_without_upstream(self):
        # --config given but zero service machines extracted
        # (missing/empty machines, only coordinator, service
        # missing id/base_url, missing role, non-object
        # entries): starting anyway would silently downgrade
        # to the empty allowlist and trust payload base_url.
        # Refuse without --upstream; an explicit --upstream
        # with a new id supplements and is the allowlist.
        zero_service = {
            "machines_missing": {},
            "machines_empty": {"machines": []},
            "only_coordinator": {"machines": [
                {"id": "machine-c", "role": "coordinator",
                 "base_url": "https://c.example.org"}]},
            "service_no_base_url": {"machines": [
                {"id": "machine-a", "role": "service"}]},
            "service_no_id": {"machines": [
                {"role": "service",
                 "base_url": "https://a.example.org"}]},
            "missing_role": {"machines": [
                {"id": "machine-a",
                 "base_url": "https://a.example.org"}]},
            "non_object_entries": {"machines": ["machine-a", 123]},
        }
        for name, cfg in zero_service.items():
            with self.subTest(shape=name), \
                    tempfile.TemporaryDirectory() as td:
                path = Path(td, "config.json")
                path.write_text(json.dumps(cfg))
                with self.assertRaises(SystemExit) as cm:
                    ep.load_upstreams(str(path), [])
                self.assertIn("no role=service machine",
                              str(cm.exception))
                self.assertEqual(
                    ep.load_upstreams(
                        str(path),
                        ["machine-b=https://b.example.org"]),
                    {"machine-b": "https://b.example.org"})

    def test_duplicate_ids_refused_never_last_wins(self):
        # A repeated id used to silently overwrite the
        # allowlisted URL (last wins).  Refuse every repeat:
        # within the config (any role, complete or not),
        # within --upstream, and across config/--upstream
        # (--upstream supplements new ids, never overrides).
        service_a = {"id": "machine-a", "role": "service",
                     "base_url": "https://a.example.org"}
        duplicate_configs = {
            "service_twice_other_url": [service_a, dict(
                service_a, base_url="https://evil.example.org")],
            "service_twice_same_url": [service_a, dict(service_a)],
            "service_and_coordinator": [service_a, dict(
                service_a, role="coordinator")],
            "coordinator_and_service": [
                dict(service_a, role="coordinator"), service_a],
            "incomplete_and_complete": [
                {"id": "machine-a", "role": "service"}, service_a],
            # Extraction stringifies ids, so 1 and "1" are
            # the same allowlist key and must collide here.
            "id_type_collision": [
                {"id": 1, "role": "service",
                 "base_url": "https://a.example.org"},
                {"id": "1", "role": "service",
                 "base_url": "https://evil.example.org"}],
        }
        for name, machines in duplicate_configs.items():
            with self.subTest(shape=name), \
                    tempfile.TemporaryDirectory() as td:
                path = Path(td, "config.json")
                path.write_text(json.dumps({"machines": machines}))
                with self.assertRaises(SystemExit) as cm:
                    ep.load_upstreams(str(path), [])
                self.assertIn("duplicate machine id",
                              str(cm.exception))
        with self.assertRaises(SystemExit) as cm:
            ep.load_upstreams(None, ["machine-a=https://a.example.org",
                                     "machine-a=https://evil.example.org"])
        self.assertIn("duplicate machine id", str(cm.exception))
        with tempfile.TemporaryDirectory() as td:
            path = Path(td, "config.json")
            path.write_text(json.dumps({"machines": [service_a]}))
            # Config id repeated by --upstream: no override,
            # even with the identical URL.
            for url in ("https://evil.example.org",
                        "https://a.example.org"):
                with self.subTest(upstream_url=url):
                    with self.assertRaises(SystemExit) as cm:
                        ep.load_upstreams(
                            str(path), [f"machine-a={url}"])
                    self.assertIn("duplicate machine id",
                                  str(cm.exception))
            # A NEW id supplements the config allowlist.
            self.assertEqual(
                ep.load_upstreams(
                    str(path), ["machine-b=https://b.example.org"]),
                {"machine-a": "https://a.example.org",
                 "machine-b": "https://b.example.org"})
            # The coordinator's id is in the same namespace:
            # --upstream must not smuggle it into the duty
            # allowlist beside a valid service config.
            path.write_text(json.dumps({"machines": [
                service_a,
                {"id": "machine-c", "role": "coordinator",
                 "base_url": "https://c.example.org"}]}))
            with self.assertRaises(SystemExit) as cm:
                ep.load_upstreams(
                    str(path), ["machine-c=https://c.example.org"])
            self.assertIn("duplicate machine id", str(cm.exception))

    def test_check_target_read_only_never_writes_floor(self):
        # --check-target validates against the saved floor but
        # must not create or advance the state file: merely
        # checking a target cannot change what serving accepts.
        now = int(time.time())
        with tempfile.TemporaryDirectory() as td:
            target = Path(td, "entry.json")
            state = Path(td, "floor.json")
            target.write_text(json.dumps(
                {"duty": "machine-a", "fence": 9, "at": now,
                 "ready": True}))
            argv = ["--check-target", "--target-file", str(target),
                    "--state-file", str(state),
                    "--upstream", "machine-a=https://a.example.org"]
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(ep.main(argv), 0)
            self.assertFalse(state.exists(),
                             "check-target created the floor file")
            # Existing floor is enforced (fence 9 < 10 rejected)
            # and left byte-for-byte unchanged.
            state.write_text(json.dumps({"fence": 10, "at": now}))
            before = state.read_bytes()
            with contextlib.redirect_stdout(io.StringIO()), \
                    contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(ep.main(argv), 1)
            self.assertEqual(state.read_bytes(), before)
            # No stray temp files from a half-done persist either.
            self.assertEqual({p.name for p in Path(td).iterdir()},
                             {"entry.json", "floor.json"})

    def test_strict_json_boundaries_fail_closed_not_crash(self):
        # Every file the entry reads (floor state, target file,
        # --config) is strict JSON: Python's json.loads would
        # otherwise accept NaN/Infinity (even in a field the
        # shape checks ignore), invalid UTF-8 escaped the floor
        # constructor (UnicodeDecodeError is not an OSError),
        # and nesting deep enough to exhaust the decoder raised
        # RecursionError straight through refresh()/startup.
        # All of them must fail closed, never crash, and never
        # be silently accepted/reset.
        # The C scanner's effective nesting threshold is well
        # above getrecursionlimit() (thousands of levels parse
        # fine at the default limit), so go far past both.
        deep = "[" * (sys.getrecursionlimit() * 32)
        deep += "]" * (sys.getrecursionlimit() * 32)
        poisons = {
            "invalid_utf8": b"\xff\xfe{",
            "deep_nesting": deep.encode(),
            "nan_extra_field": (
                b'{"fence": 7, "at": %d, "x": NaN}' % int(NOW)),
            "infinity": b'{"fence": 7, "at": Infinity}',
            "neg_infinity": b'{"fence": 7, "at": -Infinity}',
        }
        # Floor state: floor_broken, every offer refused.
        for name, raw in poisons.items():
            with self.subTest(boundary="floor", poison=name), \
                    tempfile.TemporaryDirectory() as td:
                state = Path(td, "floor.json")
                state.write_bytes(raw)
                with contextlib.redirect_stderr(io.StringIO()):
                    store = ep.TargetStore(
                        UPSTREAMS, max_age=3600, state_path=state,
                        clock=lambda: NOW)
                with self.assertRaises(ep.TargetRejected) as cm:
                    store.offer(payload(fence=9, ready=True), now=NOW)
                self.assertEqual(cm.exception.reason,
                                 "floor_state_unreadable")
                self.assertIsNone(store.current(now=NOW))
        # Target file: unreadable, previously accepted duty
        # keeps serving, and a later valid push recovers.
        with tempfile.TemporaryDirectory() as td:
            path = Path(td, "entry.json")
            store = ep.TargetStore(UPSTREAMS, max_age=3600,
                                   clock=lambda: NOW)
            target_file = ep.TargetFile(path, store)
            path.write_text(json.dumps(
                payload("machine-a", at=NOW - 600, ready=True)))
            self.assertEqual(target_file.refresh(wait=True).duty, "machine-a")
            target_poisons = dict(poisons)
            target_poisons["nan_extra_field"] = (
                b'{"duty": "machine-b", "fence": 8, "at": %d,'
                b' "ready": true, "x": NaN}' % int(NOW))
            target_poisons["deep_nesting"] = (
                '{"duty": ' + deep + "}").encode()
            for name, raw in target_poisons.items():
                with self.subTest(boundary="target", poison=name):
                    path.write_bytes(raw)
                    self.assertEqual(
                        target_file.refresh(force=True, wait=True).duty,
                        "machine-a")
                    self.assertEqual(target_file.last_error,
                                     "target_file_unreadable")
            path.write_text(json.dumps(
                payload("machine-b", at=NOW - 60, ready=True)))
            self.assertEqual(target_file.refresh(wait=True).duty, "machine-b")
            self.assertIsNone(target_file.last_error)
        # --config: clean SystemExit refusal, no traceback and
        # no guessed/empty allowlist to start serving with.
        for name, raw in poisons.items():
            with self.subTest(boundary="config", poison=name), \
                    tempfile.TemporaryDirectory() as td:
                path = Path(td, "config.json")
                path.write_bytes(raw)
                with self.assertRaises(SystemExit):
                    ep.load_upstreams(str(path), [])


class TestAllowlistHardening(unittest.TestCase):
    """Allowlist audit groups: template charset/escaping,
    base-url canonicalisation, duplicate JSON keys, and
    load_upstreams id/base_url shape -- one口径 in the
    core, nginx, Caddy and Worker forms."""

    def test_render_charset_refused_all_templates(self):
        # Id / hostname / public-host values are interpolated
        # bare into nginx server_name/upstream/Host/SNI, the
        # Caddy site address/reverse_proxy lines and Worker
        # comments+mapping: config punctuation, whitespace,
        # template-literal breakouts and non-ASCII must be
        # refused by EVERY renderer, not escaped in one.
        renders = (ep.render_nginx, ep.render_caddy,
                   ep.render_worker)
        for bad_id in ("a`};evil();//", "machine a",
                       " machine-a", "machine-a ", "__proto__",
                       "", "a/b", "a${evil}", "a;b", "-machine",
                       "a" * 129):
            for render in renders:
                with self.subTest(bad_id=bad_id,
                                  render=render.__name__):
                    with self.assertRaises(ValueError):
                        render({bad_id: "https://a.example.org"},
                               "www.example.com")
        for bad_host in ("www.example.com; } evil {",
                         "www.example.com\n evil()",
                         "https://www.example.com",
                         "www.example.com:8443",
                         "*.example.com", "www_example.com",
                         "é.example.com", "", "www..example.com",
                         "-www.example.com", "www.example.com-",
                         "999.1.1.1", "example.123",
                         # Numeric TLD, four labels, but not
                         # all numeric: refused, never an
                         # int() ValueError crash (core) or a
                         # NaN wave-through (Worker).
                         "a.b.c.123", "1.2.x.4",
                         "www.example.1.2"):
            for render in renders:
                with self.subTest(bad_host=bad_host,
                                  render=render.__name__):
                    with self.assertRaises(ValueError):
                        render(UPSTREAMS, bad_host)
        for bad_url in ("https://a_b.example.org",
                        "https://a.example.org;evil",
                        "https://a.example.org}evil",
                        "https://%65vil.example.org",
                        "https://a.b.c.123",
                        "https://1.2.x.4"):
            for render in renders:
                with self.subTest(bad_url=bad_url,
                                  render=render.__name__):
                    with self.assertRaises(ValueError):
                        render({"machine-a": bad_url},
                               "www.example.com")
        with self.assertRaises(ValueError):
            ep.render_worker(["https://a.example.org"],
                             "www.example.com")
        with self.assertRaises(ValueError):
            ep.render_worker({123: "https://a.example.org"},
                             "www.example.com")
        # Generation: clean SystemExit, and nothing written
        # (the output directory is not even created).
        with tempfile.TemporaryDirectory() as td:
            out = Path(td, "entry")
            with self.assertRaises(SystemExit):
                ep.generate_entry_configs(
                    out, UPSTREAMS, "www.example.com;evil")
            self.assertFalse(out.exists())
            with self.assertRaises(SystemExit):
                ep.generate_entry_configs(
                    out, {"a`evil": "https://a.example.org"},
                    "www.example.com")
            self.assertFalse(out.exists())

    def test_generate_non_https_upstream_refused_no_files(self):
        # Generated templates are https-only (nginx
        # proxy_pass https://duty + SNI, Worker validBaseUrl
        # https-only): an http loopback base_url -- valid
        # for the core proxy's own dev serving -- must be
        # refused loudly at generation, like a path prefix,
        # never silently scheme-upgraded in nginx or
        # embedded as a Worker mapping the Worker itself
        # refuses.  Every upstream is checked, not just the
        # first/duty one, and a refused generation writes
        # nothing (no directory, no partial set, and with
        # force=True no overwrite of what is already there).
        # Core serving口径 is unchanged: http loopback is
        # still a valid base_url for entry_proxy itself.
        self.assertEqual(
            ep._valid_base_url("http://127.0.0.1:8080"),
            "http://127.0.0.1:8080")
        renders = (ep.render_nginx, ep.render_caddy,
                   ep.render_worker)
        non_https = (
            {"machine-a": "http://127.0.0.1:8080"},
            {"machine-a": "http://localhost:8080"},
            {"machine-a": "http://[::1]:8080"},
            {"machine-a": "HTTP://LOCALHOST:8080"},
            # Mixed fleet: the non-https machine is not the
            # duty/first entry and must still refuse.
            {"machine-a": "https://a.example.org",
             "machine-b": "http://127.0.0.1:8080"},
        )
        for upstreams in non_https:
            for render in renders:
                with self.subTest(upstreams=upstreams,
                                  render=render.__name__):
                    with self.assertRaises(ValueError) as cm:
                        render(upstreams, "www.example.com")
                    self.assertIn("not https", str(cm.exception))
                    self.assertIn("https-only",
                                  str(cm.exception))
            with self.subTest(upstreams=upstreams,
                              generate=True), \
                    tempfile.TemporaryDirectory() as td:
                out = Path(td, "entry")
                with self.assertRaises(SystemExit) as cm:
                    ep.generate_entry_configs(
                        out, upstreams, "www.example.com")
                self.assertIn("not https", str(cm.exception))
                self.assertFalse(out.exists(),
                                 "refused generation wrote files")
                # Pre-existing output + force: still nothing
                # written or overwritten.
                out.mkdir()
                sentinel = out / "entry-nginx.conf"
                sentinel.write_text("keep me")
                with self.assertRaises(SystemExit):
                    ep.generate_entry_configs(
                        out, upstreams, "www.example.com",
                        force=True)
                self.assertEqual(
                    {p.name for p in out.iterdir()},
                    {"entry-nginx.conf"})
                self.assertEqual(sentinel.read_text(), "keep me")

    def test_worker_mapping_escaped_js_literal(self):
        worker = ep.render_worker(
            {"machine-a": "https://A.example.org.:443/"},
            "www.example.com.")
        # Fallback mapping is a double-quoted JS string
        # literal (data for JSON.parse), never a template
        # literal an id/URL could break out of; values and
        # the public host render canonicalised.
        self.assertIn('env.ENTRY_UPSTREAMS_JSON || "{', worker)
        self.assertNotIn("ENTRY_UPSTREAMS_JSON || `{", worker)
        self.assertIn("Public name: www.example.com\n", worker)
        import re
        literal = re.search(
            r'env\.ENTRY_UPSTREAMS_JSON \|\| '
            r'("(?:\\.|[^"\\])*")', worker, re.S).group(1)
        self.assertEqual(
            json.loads(json.loads(literal)),
            {"machine-a": "https://a.example.org"})
        # The literal helper itself round-trips breakout
        # spellings as inert data.
        evil = 'a` ${evil()} " \\ \n \u2028 </script>'
        self.assertEqual(
            json.loads(ep._js_string_literal(evil)), evil)
        nginx = ep.render_nginx(
            {"machine-a": "https://A.example.org.:443/"},
            "www.example.com.")
        self.assertIn("server_name www.example.com;", nginx)
        self.assertIn(
            "proxy_set_header Host a.example.org;", nginx)
        self.assertIn("proxy_ssl_name a.example.org;", nginx)
        caddy = ep.render_caddy(
            {"machine-a": "https://A.example.org.:443/"},
            "www.example.com.")
        self.assertIn("\nwww.example.com {", caddy)
        self.assertIn("reverse_proxy https://a.example.org",
                      caddy)

    def test_valid_base_url_rejects_and_normalises(self):
        bad = (
            "https://a.example.org?", "https://a.example.org#",
            "https://a.example.org?x=1",
            "https://a.example.org#frag",
            "https://a.example.org\\path",
            "https://a.example.org\\@evil.example.org",
            " https://a.example.org", "https://a.example.org ",
            "https://a.example.org\t", "https://a.example.org ",
            "https://a_b.example.org", "https://-bad.example.org",
            "https://bad-.example.org", "https://.example.org",
            "https://example..org", "https://%65vil.example.org",
            "https://999.1.1.1", "https://0x7f.1",
            "https://0177.0.0.1", "https://example.123",
            # Numeric TLD + four labels, earlier labels not
            # numeric: None, never int() ValueError.
            "https://a.b.c.123", "https://1.2.x.4",
            "https://www.example.1.2",
            "https://é.example.org", "https://[v1.fe]",
            "https://[::1%25eth0]", "https://@a.example.org",
            "https://user@a.example.org",
            "https://a.example.org:/p", "https://a.example.org:0",
            "https://a.example.org:99999",
            "https://a.example.org:44x3",
            "https:a.example.org", "https:///a.example.org",
            "ftp://a.example.org", "http://a.example.org",
            "https://a.example.org/a/../b",
            "https://a.example.org/%2e%2e/b",
            # A ";params" suffix (";" or "%3b") does not
            # hide a dot segment, in any position -- same
            # table as load_config/sentinel/Worker.
            "https://a.example.org/a/..;x", "https://a.example.org/a/.;x",
            "https://a.example.org/a/..;", "https://a.example.org/a/.;",
            "https://a.example.org/..;x/b", "https://a.example.org/a/..;x/b",
            "https://a.example.org/.;x/b", "https://a.example.org/a/..;x/",
            "https://a.example.org/a/..;x;y", "https://a.example.org/%2e%2e;x",
            "https://a.example.org/%2E.;x", "https://a.example.org/.%2e;x",
            "https://a.example.org/%2e;x", "https://a.example.org/a/..%3bx",
            "https://a.example.org/a/..%3Bx", "https://a.example.org/a/.%3bx",
            "https://a.example.org/a/%2e%2e%3bx", "https://a.example.org/a/%2e%3b%2e",
            "https://a.example.org/..%3b/b", "https://a.example.org/a/..%3b/b",
            # An encoded separator does not splice a dot
            # segment in either, and params before it do
            # not shield one: segment split on %2f/%5c
            # FIRST, then each piece's own params stripped
            # and %2e-normalised -- same table as
            # load_config/sentinel/Worker (full differential
            # in test_scheduler).
            "https://a.example.org/a%2f..", "https://a.example.org/a%2f.",
            "https://a.example.org/..%2fb", "https://a.example.org/.%2fb",
            "https://a.example.org/%2e%2e%2fb", "https://a.example.org/a%2F..",
            "https://a.example.org/a%5c..", "https://a.example.org/..%5cb",
            "https://a.example.org/a%5C%2e%2e", "https://a.example.org/%2f..",
            "https://a.example.org/..%2f", "https://a.example.org/%5c.",
            "https://a.example.org/a%2f..;x", "https://a.example.org/a%2f..%3bx",
            "https://a.example.org/a/%2f..",
            # Params before the separator: no shield.
            "https://a.example.org/a;b%2f..", "https://a.example.org/a;b%5c.",
            "https://a.example.org/a%3bb%2f..", "https://a.example.org/;a%2f..",
            "https://a.example.org/a;b%2f%2e%2e", "https://a.example.org/a;b%2f..;x",
            "https://a.example.org//b",
            "https://a.example.org/%zz",
            "https://a.example.org/{evil}",
            "https://a.example.org/`evil`",
            "", None, 123, ["https://a.example.org"],
            {"url": "https://a.example.org"}, True,
        )
        for url in bad:
            with self.subTest(url=url):
                self.assertIsNone(ep._valid_base_url(url))
        good = {
            "https://a.example.org": "https://a.example.org",
            "https://A.example.org.:443/":
                "https://a.example.org",
            "https://a.example.org:8443/prefix/":
                "https://a.example.org:8443/prefix",
            "https://[0:0::1]:443/": "https://[::1]",
            "https://xn--nxasmq6b.example":
                "https://xn--nxasmq6b.example",
            "https://localhost": "https://localhost",
            "http://127.0.0.1:8080": "http://127.0.0.1:8080",
            "http://[::1]:80/": "http://[::1]",
            # Near misses: ";..." is part of the path,
            # params naming ".." is not a dot segment,
            # and a head that is not exactly "."/".."
            # is an ordinary segment.
            "https://a.example.org/a;b":
                "https://a.example.org/a;b",
            "https://a.example.org/a;b/c":
                "https://a.example.org/a;b/c",
            "https://a.example.org/;x":
                "https://a.example.org/;x",
            "https://a.example.org/a/;..":
                "https://a.example.org/a/;..",
            "https://a.example.org/a/%3b..":
                "https://a.example.org/a/%3b..",
            "https://a.example.org/a/...;x":
                "https://a.example.org/a/...;x",
            "https://a.example.org/a/..a;x":
                "https://a.example.org/a/..a;x",
            "https://a.example.org/a/a..;x":
                "https://a.example.org/a/a..;x",
            "https://a.example.org/a/.a;x":
                "https://a.example.org/a/.a;x",
            "https://a.example.org/a/a.;x":
                "https://a.example.org/a/a.;x",
            "https://a.example.org/a/b%3bc":
                "https://a.example.org/a/b%3bc",
            # Encoded-separator near misses: ordinary
            # pieces, empty pieces (bare /%2f retained as
            # spelled), and a dot inside its OWN piece's
            # params are not dot segments.
            "https://a.example.org/a%2fb":
                "https://a.example.org/a%2fb",
            "https://a.example.org/%2f":
                "https://a.example.org/%2f",
            "https://a.example.org/%5c":
                "https://a.example.org/%5c",
            "https://a.example.org/a%5cb":
                "https://a.example.org/a%5cb",
            "https://a.example.org/a%2f%2fb":
                "https://a.example.org/a%2f%2fb",
            "https://a.example.org/a;..%2fb":
                "https://a.example.org/a;..%2fb",
            "https://a.example.org/a%2f;%2e%2e":
                "https://a.example.org/a%2f;%2e%2e",
            "https://a.example.org/a%3b..%2fb":
                "https://a.example.org/a%3b..%2fb",
            "https://a.example.org/a;b%2f;..":
                "https://a.example.org/a;b%2f;..",
            "https://a.example.org/a;b%2f%3b..":
                "https://a.example.org/a;b%2f%3b..",
            "https://a.example.org/a;b%2f...":
                "https://a.example.org/a;b%2f...",
            "https://a.example.org/a;b%2f..a":
                "https://a.example.org/a;b%2f..a",
        }
        for url, canonical in good.items():
            with self.subTest(url=url):
                self.assertEqual(ep._valid_base_url(url),
                                 canonical)
        # _valid_hostname itself: numeric-TLD four-label
        # names with a non-numeric label return None (an
        # int() ValueError here would crash validation
        # instead of refusing); a strict dotted quad and
        # an ordinary DNS name still pass.
        for host in ("a.b.c.123", "1.2.x.4", "www.example.1.2",
                     "999.1.1.1", "0177.0.0.1", "example.123"):
            with self.subTest(host=host):
                self.assertIsNone(ep._valid_hostname(host))
        self.assertEqual(ep._valid_hostname("1.2.3.4"), "1.2.3.4")
        self.assertEqual(ep._valid_hostname("A.Example.org."),
                         "a.example.org")
        # Payload base_url must be a string: a list spelling
        # the allowlisted URL is never coerced into a match.
        for value in (["https://a.example.org"],
                      {"url": "https://a.example.org"}, 123,
                      True, " https://a.example.org",
                      "https://a.example.org?"):
            data = payload(ready=True)
            data["base_url"] = value
            with self.subTest(value=value):
                with self.assertRaises(ep.TargetRejected) as cm:
                    ep.parse_target(data, UPSTREAMS, now=NOW,
                                    max_age=3600)
                self.assertEqual(cm.exception.reason,
                                 "bad_base_url")
        # Canonical spellings of the allowlisted URL match.
        data = payload(ready=True)
        data["base_url"] = "https://A.example.org.:443/"
        self.assertEqual(
            ep.parse_target(data, UPSTREAMS, now=NOW,
                            max_age=3600).base_url,
            "https://a.example.org")
        # Duty itself is an id-charset string.
        for duty in ("machine a", " machine-a", "__proto__",
                     123, None, ""):
            data = payload(ready=True)
            data["duty"] = duty
            with self.subTest(duty=duty):
                with self.assertRaises(ep.TargetRejected) as cm:
                    ep.parse_target(data, UPSTREAMS, now=NOW,
                                    max_age=3600)
                self.assertEqual(cm.exception.reason, "bad_duty")

    def test_hex_ipv4_last_label_refused_not_overbroad(self):
        # A hex LAST label ((?i)^0x[0-9a-f]*$) is not
        # all-numeric, so the numeric-TLD check alone waves
        # it through as a DNS name while WHATWG-URL /
        # inet_aton-style parsers read it as an IPv4 part
        # (127.0.0.0x1 == loopback there).  Core and the
        # generated Worker refuse it, bare 0x (no hex
        # digits) included; a hex-looking label elsewhere
        # and a non-hex tail stay legal ordinary names.
        refused = ("127.0.0.0x1", "127.0.0.0X1",
                   "example.0x7f", "example.0X7F",
                   "1.2.3.0x", "example.0x", "example.0x.",
                   "0x7f000001", "0xABCDEF", "0x", "0X")
        for host in refused:
            with self.subTest(host=host):
                self.assertIsNone(ep._valid_hostname(host))
                self.assertIsNone(
                    ep._valid_base_url(f"https://{host}"))
                self.assertIsNone(
                    ep._valid_base_url(f"https://{host}:8443/p"))
        allowed = {
            "0x7f.example.com": "0x7f.example.com",
            "0xg": "0xg",
            "example.0xg": "example.0xg",
            "0xg.example.com": "0xg.example.com",
            "example.0x7fg": "example.0x7fg",
        }
        for host, canonical in allowed.items():
            with self.subTest(host=host):
                self.assertEqual(ep._valid_hostname(host),
                                 canonical)
                self.assertEqual(
                    ep._valid_base_url(f"https://{host}"),
                    f"https://{canonical}")
        # Generation (nginx/Caddy/Worker) goes through the
        # same core validation for upstream + public host:
        # a hex-last-label value is refused by every
        # renderer, the not-overbroad names render fine.
        renders = (ep.render_nginx, ep.render_caddy,
                   ep.render_worker)
        for render in renders:
            with self.subTest(render=render.__name__):
                with self.assertRaises(ValueError):
                    render({"machine-a":
                            "https://127.0.0.0x1"},
                           "www.example.com")
                with self.assertRaises(ValueError):
                    render(UPSTREAMS, "example.0x7f")
                render({"machine-a":
                        "https://0x7f.example.com"},
                       "0xg.example.com")
        # The Worker runtime guard itself, as generated.
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        self.assertIn(
            "/^0x[0-9a-f]*$/i.test(labels[labels.length - 1])",
            worker)

    def test_duplicate_json_keys_refused_everywhere(self):
        # Top level, nested, and escaped-spelling duplicates.
        for raw in ('{"duty": "machine-a", "duty": "machine-b"}',
                    '{"x": {"fence": 1, "fence": 2}}',
                    '{"duty": "machine-a", "\\u0064uty": '
                    '"machine-b"}'):
            with self.subTest(raw=raw):
                with self.assertRaises(ValueError):
                    ep._strict_json_loads(raw)
        # --config: a duplicated machines/base_url key is a
        # clean SystemExit even beside --upstream (never
        # last-wins onto the evil URL).
        for raw in (
                '{"machines": [], "machines": [{"id": '
                '"machine-a", "role": "service", "base_url": '
                '"https://a.example.org"}]}',
                '{"machines": [{"id": "machine-a", "role": '
                '"service", "base_url": '
                '"https://a.example.org", "base_url": '
                '"https://evil.example.org"}]}'):
            with tempfile.TemporaryDirectory() as td:
                path = Path(td, "config.json")
                path.write_text(raw)
                with self.assertRaises(SystemExit):
                    ep.load_upstreams(
                        str(path),
                        ["machine-b=https://b.example.org"])
        # Target file: duplicate duty keeps the previously
        # accepted duty serving, reported unreadable.
        with tempfile.TemporaryDirectory() as td:
            path = Path(td, "entry.json")
            store = ep.TargetStore(UPSTREAMS, max_age=3600,
                                   clock=lambda: NOW)
            target_file = ep.TargetFile(path, store)
            path.write_text(json.dumps(
                payload("machine-a", at=NOW - 600, ready=True)))
            self.assertEqual(target_file.refresh(wait=True).duty,
                             "machine-a")
            path.write_text(
                '{"duty": "machine-a", "duty": "machine-b", '
                f'"fence": 8, "at": {int(NOW)}, '
                '"ready": true}')
            self.assertEqual(
                target_file.refresh(force=True, wait=True).duty,
                "machine-a")
            self.assertEqual(target_file.last_error,
                             "target_file_unreadable")
            # Floor file: duplicate fence is corrupt-floor
            # fail-closed, never a silent reset/last-wins.
            state = Path(td, "floor.json")
            state.write_text(
                f'{{"fence": 7, "fence": 99, '
                f'"at": {int(NOW)}, "duty": "machine-a"}}')
            with contextlib.redirect_stderr(io.StringIO()):
                floored = ep.TargetStore(
                    UPSTREAMS, max_age=3600, state_path=state,
                    clock=lambda: NOW)
            with self.assertRaises(ep.TargetRejected) as cm:
                floored.offer(payload(fence=100, ready=True),
                              now=NOW)
            self.assertEqual(cm.exception.reason,
                             "floor_state_unreadable")

    def test_load_upstreams_service_url_and_id_types(self):
        def load(machines, upstream=()):
            with tempfile.TemporaryDirectory() as td:
                path = Path(td, "config.json")
                path.write_text(json.dumps(
                    {"machines": machines}))
                return ep.load_upstreams(str(path),
                                         list(upstream))

        service = {"id": "machine-a", "role": "service",
                   "base_url": "https://a.example.org"}
        # Present-but-invalid service base_url: SystemExit,
        # even when --upstream could supplement, and even
        # beside a valid service machine.
        for bad_url in ("https://a_b.example.org",
                        "https://a.example.org?",
                        " https://a.example.org", "",
                        ["https://a.example.org"], 123,
                        {"url": "https://a.example.org"}, True):
            bad = dict(service, id="machine-b",
                       base_url=bad_url)
            for machines, upstream in (
                    ([bad], ["machine-c=https://c.example.org"]),
                    ([service, bad], [])):
                with self.subTest(bad_url=bad_url,
                                  machines=len(machines)):
                    with self.assertRaises(SystemExit) as cm:
                        load(machines, upstream)
                    self.assertIn("invalid base_url",
                                  str(cm.exception))
        # Coordinator base_url is not allowlist material.
        self.assertEqual(
            load([service,
                  {"id": "machine-c", "role": "coordinator",
                   "base_url": "not a url"}]),
            {"machine-a": "https://a.example.org"})
        # Missing/None service base_url keeps the
        # zero-service口径: --upstream may supplement.
        self.assertEqual(
            load([dict(service, base_url=None)],
                 ["machine-b=https://b.example.org"]),
            {"machine-b": "https://b.example.org"})
        # Canonicalised on the way in.
        self.assertEqual(
            load([dict(service,
                       base_url="https://A.example.org.:443/")]),
            {"machine-a": "https://a.example.org"})
        # Present-but-invalid id (any role): SystemExit,
        # never str()-coerced.  Bool is not a number.
        for bad_id in (True, False, 1.5, -1, "", "  ",
                       " machine-a", "machine-a ",
                       "machine a", ["machine-a"],
                       {"x": 1}, "a" * 129, "__proto__"):
            for role in ("service", "coordinator"):
                with self.subTest(bad_id=bad_id, role=role):
                    with self.assertRaises(SystemExit) as cm:
                        load([dict(service, id=bad_id,
                                   role=role)],
                             ["machine-b=https://b.example.org"])
                    self.assertIn("machine id",
                                  str(cm.exception))
        # Numeric ids normalise to their string form.
        self.assertEqual(
            load([dict(service, id=1),
                  dict(service, id=0,
                       base_url="https://b.example.org"),
                  dict(service, id=2.0,
                       base_url="https://c.example.org")]),
            {"1": "https://a.example.org",
             "0": "https://b.example.org",
             "2": "https://c.example.org"})
        # --upstream: same id charset, canonical URL stored.
        for item in ("machine a=https://a.example.org",
                     "__proto__=https://a.example.org",
                     " machine-a=https://a.example.org",
                     "=https://a.example.org"):
            with self.subTest(item=item):
                with self.assertRaises(SystemExit):
                    ep.load_upstreams(None, [item])
        self.assertEqual(
            ep.load_upstreams(
                None,
                ["machine-a=https://A.example.org.:443/"]),
            {"machine-a": "https://a.example.org"})

    def test_worker_allowlist_groups_node(self):
        node = shutil.which("node")
        if node is None:
            self.skipTest("node not available for Worker template")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        harness = r"""
import worker from "./entry-worker.mjs";
const kv = new Map();
const cache = new Map();
let fetchCalls = [];
globalThis.caches = { default: {
  async match(req) {
    const hit = cache.get(req.url);
    return hit ? hit.clone() : undefined;
  },
  async put(req, resp) { cache.set(req.url, resp.clone()); },
}};
const now = Math.floor(Date.now() / 1000);
const env = {
  ENTRY_KV: {
    async get(k) { return kv.has(k) ? kv.get(k) : null; },
    async put(k, v) { kv.set(k, v); },
  },
};
globalThis.fetch = async (url, init) => {
  fetchCalls.push(String(url));
  return new Response("body:" + new URL(url).pathname,
    { status: 200,
      headers: [["cache-control", "no-store"]] });
};
function assert(cond, msg) { if (!cond) throw new Error(msg); }
async function runCase(name, upstreamsJson, dutyRaw,
                       expectStatus, expectFetchPrefix) {
  kv.clear(); cache.clear(); fetchCalls = [];
  if (upstreamsJson === undefined)
    delete env.ENTRY_UPSTREAMS_JSON;
  else env.ENTRY_UPSTREAMS_JSON = upstreamsJson;
  kv.set("duty", dutyRaw);
  const waits = [];
  const resp = await worker.fetch(
    new Request("https://www.example.com/api"), env,
    { waitUntil(p) { waits.push(p); } });
  await Promise.all(waits);
  await resp.text();
  assert(resp.status === expectStatus,
    name + ": status " + resp.status);
  if (expectFetchPrefix === null)
    assert(fetchCalls.length === 0,
      name + ": fetched " + fetchCalls);
  else
    assert(fetchCalls.length > 0
      && fetchCalls[0].startsWith(expectFetchPrefix),
      name + ": fetch " + fetchCalls);
}
const duty = (extra) => JSON.stringify(Object.assign(
  { duty: "machine-a", fence: 7, at: now, ready: true },
  extra || {}));
const mapA = JSON.stringify(
  { "machine-a": "https://a.example.org" });
// Embedded fallback mapping (escaped literal) serves.
await runCase("fallback", undefined, duty(), 200,
  "https://a.example.org/");
// Allowlist Array refused: duty "0" must not index a list.
await runCase("array-allowlist",
  JSON.stringify(["https://a.example.org"]),
  JSON.stringify({ duty: "0", fence: 7, at: now,
                   ready: true }),
  503, null);
// Duplicate keys: env allowlist, KV duty (incl. nested and
// escaped spellings), stored floor.
await runCase("dup-env",
  '{"machine-a":"https://a.example.org",'
    + '"machine-a":"https://evil.example.org"}',
  duty(), 503, null);
await runCase("dup-duty", mapA,
  '{"duty":"machine-a","duty":"machine-b","fence":7,'
    + '"at":' + now + ',"ready":true}',
  503, null);
await runCase("dup-nested", mapA,
  '{"duty":"machine-a","fence":7,"at":' + now
    + ',"ready":true,"x":{"a":1,"a":2}}',
  503, null);
await runCase("dup-escaped", mapA,
  '{"duty":"machine-a","\\u0064uty":"machine-b",'
    + '"fence":7,"at":' + now + ',"ready":true}',
  503, null);
kv.clear(); cache.clear(); fetchCalls = [];
env.ENTRY_UPSTREAMS_JSON = mapA;
kv.set("duty", duty());
kv.set("fence_floor_v2",
  '{"fence":7,"fence":99,"at":' + now
    + ',"duty":"machine-a"}');
{
  const waits = [];
  const resp = await worker.fetch(
    new Request("https://www.example.com/api"), env,
    { waitUntil(p) { waits.push(p); } });
  await Promise.all(waits); await resp.text();
  assert(resp.status === 503 && fetchCalls.length === 0,
    "dup-floor refused");
}
// Payload base_url must be a string, never coerced.
for (const [name, value] of [
    ["array", ["https://a.example.org"]],
    ["object", { url: "https://a.example.org" }],
    ["number", 123], ["null", null], ["bool", true]])
  await runCase("payload-" + name, mapA,
    duty({ base_url: value }), 503, null);
// Canonical payload/allowlist spellings match and fetch
// the canonical form.
await runCase("payload-canonical", mapA,
  duty({ base_url: "https://A.example.org.:443/" }), 200,
  "https://a.example.org/");
await runCase("allowlist-canonical",
  JSON.stringify(
    { "machine-a": "https://A.example.org.:443/" }),
  duty(), 200, "https://a.example.org/");
// Whitespace / ? / # / backslash / illegal host in the
// allowlist value or the payload: refused, no fetch.
for (const bad of [" https://a.example.org",
    "https://a.example.org ", "https://a.example.org\t",
    "https://a.example.org?", "https://a.example.org#",
    "https://a.example.org\\path",
    "https://a_b.example.org", "https://%65vil.example.org",
    "https://0x7f.1", "https://0177.0.0.1",
    // Hex IPv4 last label ((?i)^0x[0-9a-f]*$), bare 0x
    // included: not all-numeric, so the numeric-TLD check
    // alone would wave it in as a DNS name.
    "https://127.0.0.0x1", "https://127.0.0.0X1",
    "https://example.0x7f", "https://example.0X7F",
    "https://1.2.3.0x", "https://example.0x",
    "https://0x7f000001", "https://0x",
    // Numeric TLD, four labels, not all numeric: refused
    // (Number("a") is NaN; NaN > 255 must not wave it in).
    "https://a.b.c.123", "https://1.2.x.4",
    "https://www.example.1.2",
    "https://é.example.org", "https://a.example.org:0",
    "https://@a.example.org", "https:a.example.org",
    // A ";params" suffix (";" or "%3b") does not
    // hide a dot segment, in any position -- same
    // table as the core _valid_base_url above.
    "https://a.example.org/a/..;x", "https://a.example.org/a/.;x",
    "https://a.example.org/a/..;", "https://a.example.org/a/.;",
    "https://a.example.org/..;x/b", "https://a.example.org/a/..;x/b",
    "https://a.example.org/.;x/b", "https://a.example.org/a/..;x/",
    "https://a.example.org/a/..;x;y", "https://a.example.org/%2e%2e;x",
    "https://a.example.org/%2E.;x", "https://a.example.org/.%2e;x",
    "https://a.example.org/%2e;x", "https://a.example.org/a/..%3bx",
    "https://a.example.org/a/..%3Bx", "https://a.example.org/a/.%3bx",
    "https://a.example.org/a/%2e%2e%3bx", "https://a.example.org/a/%2e%3b%2e",
    "https://a.example.org/..%3b/b", "https://a.example.org/a/..%3b/b",
    // Encoded-separator spliced dot segments: segment
    // split on %2f/%5c FIRST, each piece's own params
    // stripped, %2e-normalised -- same table as the
    // core above (params before the separator, as in
    // /a;b%2f.., do not shield the dot piece).
    "https://a.example.org/a%2f..", "https://a.example.org/a%2f.",
    "https://a.example.org/..%2fb", "https://a.example.org/.%2fb",
    "https://a.example.org/%2e%2e%2fb", "https://a.example.org/a%2F..",
    "https://a.example.org/a%5c..", "https://a.example.org/..%5cb",
    "https://a.example.org/a%5C%2e%2e", "https://a.example.org/%2f..",
    "https://a.example.org/..%2f", "https://a.example.org/%5c.",
    "https://a.example.org/a%2f..;x", "https://a.example.org/a%2f..%3bx",
    "https://a.example.org/a/%2f..",
    "https://a.example.org/a;b%2f..", "https://a.example.org/a;b%5c.",
    "https://a.example.org/a%3bb%2f..", "https://a.example.org/;a%2f..",
    "https://a.example.org/a;b%2f%2e%2e"])
  await runCase("bad-allowlist " + bad,
    JSON.stringify({ "machine-a": bad }), duty(), 503, null);
for (const bad of [" https://a.example.org",
    "https://a.example.org?", "https://a.example.org#x",
    "https://a.example.org\\", "https://a_b.example.org",
    "https://a.b.c.123", "https://1.2.x.4",
    "https://127.0.0.0x1", "https://example.0x",
    // Payload base_url: ";params" dot segments too.
    "https://a.example.org/a/..;x",
    "https://a.example.org/a/..%3bx",
    "https://a.example.org/%2e%2e;x",
    // ...and %2f/%5c-spliced ones, params-shielded too.
    "https://a.example.org/a%2f..",
    "https://a.example.org/..%5cb",
    "https://a.example.org/a;b%2f.."])
  await runCase("bad-payload " + bad, mapA,
    duty({ base_url: bad }), 503, null);
// Hex guard is last-label only, not overbroad: a
// hex-looking label elsewhere and a non-hex tail are
// ordinary names and fetch normally.
for (const good of ["https://0x7f.example.com",
    "https://example.0xg", "https://0xg.example.com",
    // ";params" near misses fetch normally, path
    // preserved exactly as allowlisted.
    "https://a.example.org/a;b", "https://a.example.org/a;b/c",
    "https://a.example.org/;x", "https://a.example.org/a/;..",
    "https://a.example.org/a/%3b..", "https://a.example.org/a/...;x",
    "https://a.example.org/a/..a;x", "https://a.example.org/a/a..;x",
    "https://a.example.org/a/.a;x", "https://a.example.org/a/a.;x",
    "https://a.example.org/a/b%3bc",
    // Encoded-separator near misses fetch normally:
    // a%2fb, a bare /%2f, dot inside its own piece's
    // params.
    "https://a.example.org/a%2fb", "https://a.example.org/%2f",
    "https://a.example.org/%5c", "https://a.example.org/a%5cb",
    "https://a.example.org/a%2f%2fb",
    "https://a.example.org/a;..%2fb",
    "https://a.example.org/a%3b..%2fb",
    "https://a.example.org/a;b%2f;..",
    "https://a.example.org/a;b%2f%3b.."])
  await runCase("good-allowlist " + good,
    JSON.stringify({ "machine-a": good }), duty(), 200,
    good + "/");
// Own-property lookup: prototype names name nothing
// unless the map itself carries the id.
await runCase("constructor-absent", mapA,
  JSON.stringify({ duty: "constructor", fence: 7, at: now,
                   ready: true }),
  503, null);
await runCase("constructor-present",
  JSON.stringify({ "constructor": "https://a.example.org" }),
  JSON.stringify({ duty: "constructor", fence: 7, at: now,
                   ready: true }),
  200, "https://a.example.org/");
console.log("WORKER_ALLOWLIST_OK");
"""
        with tempfile.TemporaryDirectory() as td:
            Path(td, "entry-worker.mjs").write_text(worker)
            Path(td, "harness.mjs").write_text(harness)
            run = subprocess.run(
                [node, str(Path(td, "harness.mjs"))],
                capture_output=True, text=True, timeout=30)
            self.assertEqual(run.returncode, 0,
                             run.stdout + run.stderr)
            self.assertIn("WORKER_ALLOWLIST_OK", run.stdout)


class TestSeamlessHandover(unittest.TestCase):
    def setUp(self):
        self.store = ep.TargetStore(UPSTREAMS, max_age=3600,
                                    clock=lambda: NOW)
        self.store.offer(payload("machine-a", at=NOW - 600), now=NOW)

    def test_ready_false_pending_never_contacted_until_ready(self):
        self.store.offer(payload("machine-b", at=NOW - 300, ready=False),
                         now=NOW)
        transport = FakeTransport([(200, {}, [b"old"]),
                                   (200, {}, [b"new"])])
        proxy = make_proxy(self.store, transport)
        self.assertEqual(proxy.handle("GET", "/", {}).read_all(), b"old")
        # Prewarming successor was not touched at all.
        self.assertEqual(transport.contacted, ["machine-a"])
        self.store.offer(payload("machine-b", at=NOW - 60, ready=True),
                         now=NOW)
        self.assertEqual(proxy.handle("GET", "/", {}).read_all(), b"new")
        self.assertEqual(transport.contacted, ["machine-a", "machine-b"])

    def test_trial_failure_falls_back_throttles_then_promotes(self):
        # Legacy push: pending b not actually serving yet.  The
        # trialling visitor still gets a 200 from the old duty.
        self.store.offer(payload("machine-b", at=NOW - 60), now=NOW)
        clock = [1000.0]
        transport = FakeTransport([(503, {}, [b"starting"]),
                                   (200, {}, [b"old"]),
                                   (200, {}, [b"old-again"]),
                                   (200, {}, [b"new"]),
                                   (200, {}, [b"new-again"])])
        proxy = make_proxy(self.store, transport,
                           clock=lambda: clock[0], trial_interval=10.0)
        self.assertEqual(proxy.handle("GET", "/", {}).read_all(), b"old")
        self.assertEqual(self.store.current(now=NOW).duty, "machine-a")
        # Throttled: continuous visitors do not hammer the prewarm
        # machine; they are served by the old duty meanwhile.
        self.assertEqual(proxy.handle("GET", "/", {}).read_all(),
                         b"old-again")
        self.assertEqual(transport.contacted,
                         ["machine-b", "machine-a", "machine-a"])
        clock[0] += 11
        self.assertEqual(proxy.handle("GET", "/", {}).read_all(), b"new")
        self.assertEqual(self.store.current(now=NOW).duty, "machine-b")
        self.assertEqual(proxy.handle("GET", "/", {}).read_all(),
                         b"new-again")
        self.assertNotIn("machine-c", transport.contacted)

    def test_trial_connection_error_falls_back_to_old(self):
        self.store.offer(payload("machine-b", at=NOW - 60), now=NOW)
        transport = FakeTransport(
            [ep.UpstreamError("refused", sent=False),
             (200, {}, [b"old"])])
        resp = make_proxy(self.store, transport).handle("GET", "/", {})
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.read_all(), b"old")
        self.assertEqual(transport.contacted, ["machine-b", "machine-a"])

    def test_write_during_pending_goes_to_old_duty_once(self):
        self.store.offer(payload("machine-b", at=NOW - 60), now=NOW)
        transport = FakeTransport([(201, {}, [b"created"])])
        resp = make_proxy(self.store, transport).handle(
            "POST", "/submit", {}, b"data")
        self.assertEqual(resp.status, 201)
        self.assertEqual(transport.requests,
                         [("machine-a", "POST", "/submit", b"data")])

    def test_unsent_write_retries_to_pending_sent_write_never(self):
        self.store.offer(payload("machine-b", at=NOW - 60), now=NOW)
        # Connection to old duty never established: nothing sent,
        # so the write may take the pending duty as its trial.
        transport = FakeTransport(
            [ep.UpstreamError("refused", sent=False),
             (201, {}, [b"created-on-new"])])
        resp = make_proxy(self.store, transport).handle(
            "POST", "/submit", {}, b"data")
        self.assertEqual(resp.status, 201)
        self.assertEqual(transport.contacted, ["machine-a", "machine-b"])
        self.assertEqual(self.store.current(now=NOW).duty, "machine-b")
        # PUT/DELETE with a 502 response: sent, never replayed.
        for method in ("PUT", "DELETE", "PATCH"):
            t2 = FakeTransport([(502, {}, [b"bad"]),
                                (200, {}, [b"must-not-reach"])])
            r2 = make_proxy(self.store, t2).handle(method, "/x", {}, b"d")
            self.assertEqual(r2.status, 502, method)
            self.assertEqual(len(t2.contacted), 1, method)

    def test_head_trial_promotes(self):
        self.store.offer(payload("machine-b", at=NOW - 60), now=NOW)
        transport = FakeTransport([(200, {}, [])])
        resp = make_proxy(self.store, transport).handle("HEAD", "/", {})
        self.assertEqual(resp.status, 200)
        self.assertEqual(transport.contacted, ["machine-b"])
        self.assertEqual(self.store.current(now=NOW).duty, "machine-b")

    def test_old_duty_drains_inflight_new_requests_go_new(self):
        transport = FakeTransport([(200, {}, [b"chunk1-", b"chunk2"]),
                                   (200, {}, [b"new-duty"])])
        proxy = make_proxy(self.store, transport)
        slow = proxy.handle("GET", "/slow", {})   # pinned to old duty
        self.store.offer(payload("machine-b", at=NOW - 60, ready=True),
                         now=NOW)
        fresh = proxy.handle("GET", "/", {})
        self.assertEqual(fresh.read_all(), b"new-duty")
        # Old duty draining: its in-flight request still completes.
        self.assertEqual(proxy.inflight(), {"machine-a": 1})
        self.assertEqual(proxy.draining(), ["machine-a"])
        self.assertEqual(slow.read_all(), b"chunk1-chunk2")
        self.assertEqual(proxy.inflight(), {})
        self.assertEqual(proxy.draining(), [])

    def test_health_endpoint_contacts_no_backend(self):
        transport = FakeTransport([])
        proxy = make_proxy(self.store, transport)
        resp = proxy.handle("GET", ep.HEALTH_PATH, {})
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.read_all(), b'{"ok":true}')
        self.assertEqual(transport.contacted, [])
        empty = ep.TargetStore(UPSTREAMS, clock=lambda: NOW)
        resp2 = make_proxy(empty, transport).handle(
            "GET", ep.HEALTH_PATH, {})
        self.assertEqual(resp2.status, 503)
        self.assertEqual(transport.contacted, [])


class TestStaticCacheStale(unittest.TestCase):
    def setUp(self):
        self.store = ep.TargetStore(UPSTREAMS, max_age=3600,
                                    clock=lambda: NOW)
        self.store.offer(payload("machine-a"), now=NOW)
        self.clock = [1000.0]

    def proxy(self, transport, **kw):
        return make_proxy(self.store, transport,
                          clock=lambda: self.clock[0], **kw)

    def test_fresh_hit_and_head_serve_without_backend(self):
        transport = FakeTransport([(200, {}, [b"css-body"])])
        proxy = self.proxy(transport)
        self.assertEqual(proxy.handle("GET", "/app.css", {}).read_all(),
                         b"css-body")
        # Continuous visitor traffic: fresh hits touch no backend,
        # so they cannot disturb duty or resting machines.
        self.assertEqual(proxy.handle("GET", "/app.css", {}).read_all(),
                         b"css-body")
        head = proxy.handle("HEAD", "/app.css", {})
        self.assertEqual(head.status, 200)
        self.assertEqual(head.read_all(), b"")
        self.assertEqual(transport.contacted, ["machine-a"])

    def test_stale_if_error_serves_static_not_dynamic(self):
        transport = FakeTransport(
            [(200, {}, [b"css-body"])]
            + [ep.UpstreamError("refused", sent=False)] * 6)
        proxy = self.proxy(transport)
        proxy.handle("GET", "/app.css", {}).read_all()
        self.clock[0] += 301          # past fresh, inside stale window
        resp = proxy.handle("GET", "/app.css", {})
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.read_all(), b"css-body")
        self.assertIn("stale-if-error", resp.headers["Cache-Control"])
        self.assertIn("Warning", resp.headers)
        # Dynamic page: never cached, never served stale.
        resp2 = proxy.handle("GET", "/api/items", {})
        self.assertEqual(resp2.status, 503)
        self.assertNotIn("machine-c", transport.contacted)

    def test_stale_window_expiry_degrades(self):
        transport = FakeTransport(
            [(200, {}, [b"css"])]
            + [ep.UpstreamError("refused", sent=False)] * 3)
        proxy = self.proxy(transport)
        proxy.handle("GET", "/app.css", {}).read_all()
        self.clock[0] += 300 + 3600 + 1
        self.assertEqual(proxy.handle("GET", "/app.css", {}).status, 503)

    def test_personalised_and_private_never_cached(self):
        transport = FakeTransport([(200, {}, [b"one"]),
                                   (200, {}, [b"two"]),
                                   (200, {}, [b"three"]),
                                   (200, {}, [b"four"])])
        proxy = self.proxy(transport)
        proxy.handle("GET", "/app.css", {"Cookie": "s=1"}).read_all()
        proxy.handle("GET", "/app.css", {"Cookie": "s=1"}).read_all()
        proxy.handle("GET", "/api/items", {}).read_all()
        proxy.handle("GET", "/api/items", {}).read_all()
        self.assertEqual(len(transport.contacted), 4)


class TestVisitorSimulation(unittest.TestCase):
    """Continuous visitors through a full handover: prewarm overlap,
    failing trials, promotion, old duty suspend.  Zero failures."""

    def test_continuous_visitors_zero_failures_through_handover(self):
        import time as _time
        store = ep.TargetStore(UPSTREAMS, max_age=3600,
                               clock=lambda: NOW)
        store.offer(payload("machine-a", at=NOW - 600), now=NOW)
        state = {"b_ready": False, "a_down": False}
        lock = threading.Lock()
        contacted, post_bodies = [], []

        def backend(target, method, path, headers, body):
            with lock:
                contacted.append(target.duty)
                if target.duty == "machine-b" and not state["b_ready"]:
                    return 503, {}, iter([b"starting"])
                if target.duty == "machine-a" and state["a_down"]:
                    raise ep.UpstreamError("refused", sent=False)
                if method == "POST":
                    post_bodies.append(body)
            return 200, {}, iter([f"{target.duty}:{path}".encode()])

        proxy = ep.EntryProxy(
            lambda force: store.current(now=NOW), backend,
            pending_source=lambda force: store.pending(now=NOW),
            promote=lambda t: store.promote(t, now=NOW),
            retries=3, retry_delay=0.01, trial_interval=0.05)
        failures, counts = [], [0] * 8
        stop = threading.Event()

        def visitor(idx):
            n = 0
            while not stop.is_set():
                n += 1
                for method, path, body in (
                        ("GET", "/", b""),
                        ("GET", "/app.css", b""),
                        ("POST", "/submit", f"v{idx}-{n}".encode())):
                    try:
                        resp = proxy.handle(method, path, {}, body)
                        resp.read_all()
                        if resp.status != 200:
                            failures.append((method, path, resp.status))
                    except Exception as exc:  # noqa: BLE001
                        failures.append((method, path, repr(exc)))
                    counts[idx] += 1

        threads = [threading.Thread(target=visitor, args=(i,),
                                     daemon=True) for i in range(8)]
        for t in threads:
            t.start()
        try:
            _time.sleep(0.2)                       # steady on old duty
            store.offer(payload("machine-b", at=NOW - 300, ready=False),
                        now=NOW)                   # prewarm overlap
            _time.sleep(0.2)
            with lock:
                self.assertNotIn("machine-b", contacted,
                                 "ready=false successor was contacted")
            store.offer(payload("machine-b", at=NOW - 200), now=NOW)
            _time.sleep(0.3)   # trials fail, visitors fall back to old
            state["b_ready"] = True
            deadline = _time.time() + 3
            while store.current(now=NOW).duty != "machine-b":
                self.assertLess(_time.time(), deadline,
                                "trial never promoted the new duty")
                _time.sleep(0.02)
            state["a_down"] = True     # old duty suspends after drain
            _time.sleep(0.3)
        finally:
            stop.set()
            for t in threads:
                t.join(timeout=5)
        self.assertEqual(failures, [])
        self.assertGreater(sum(counts), 100)
        self.assertNotIn("machine-c", contacted)   # resting untouched
        self.assertEqual(len(post_bodies), len(set(post_bodies)),
                         "a write body was replayed")
        resp = proxy.handle("GET", "/", {})
        self.assertEqual(resp.read_all(), b"machine-b:/")


class TestRealHttpRoundTrip(unittest.TestCase):
    def test_proxies_to_loopback_duty(self):
        class Upstream(BaseHTTPRequestHandler):
            def do_GET(self):
                body = b"duty-body"
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *a):
                pass

        upstream = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
        threading.Thread(target=upstream.serve_forever,
                         daemon=True).start()
        try:
            port = upstream.server_address[1]
            store = ep.TargetStore(
                {"machine-a": f"http://127.0.0.1:{port}"},
                clock=lambda: NOW)
            store.offer(payload(), now=NOW)
            proxy = ep.EntryProxy(lambda force: store.current(now=NOW),
                                  sleep=lambda _s: None)
            entry = ThreadingHTTPServer(("127.0.0.1", 0),
                                        ep.make_handler(proxy))
            threading.Thread(target=entry.serve_forever,
                             daemon=True).start()
            try:
                import http.client
                conn = http.client.HTTPConnection(
                    "127.0.0.1", entry.server_address[1], timeout=5)
                conn.request("GET", "/")
                resp = conn.getresponse()
                self.assertEqual(resp.status, 200)
                self.assertEqual(resp.read(), b"duty-body")
                self.assertEqual(resp.getheader("Cache-Control"),
                                 "no-store")
                conn.close()
            finally:
                entry.shutdown()
                entry.server_close()
        finally:
            upstream.shutdown()
            upstream.server_close()

    def test_visitor_keepalive_survives_handover_upstream_closes(self):
        # Same visitor connection before/after cutover: first lands
        # on old duty, second on new duty, no reconnect, no failure.
        # Upstream connections are per-request Connection: close so
        # no pool pins traffic to the draining old duty.  The health
        # path is answered by the entry and hits no upstream.
        seen = {"a": [], "b": []}

        def upstream_cls(name):
            class Upstream(BaseHTTPRequestHandler):
                def do_GET(self):
                    seen[name].append(self.headers.get("Connection"))
                    body = name.encode()
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

                def log_message(self, *a):
                    pass
            return Upstream

        servers = {}
        upstreams = {}
        for name, mid in (("a", "machine-a"), ("b", "machine-b")):
            srv = ThreadingHTTPServer(("127.0.0.1", 0), upstream_cls(name))
            threading.Thread(target=srv.serve_forever, daemon=True).start()
            servers[name] = srv
            upstreams[mid] = f"http://127.0.0.1:{srv.server_address[1]}"
        try:
            store = ep.TargetStore(upstreams, clock=lambda: NOW)
            store.offer(payload("machine-a", at=NOW - 600), now=NOW)
            proxy = make_proxy(store, ep.http_transport())
            entry = ThreadingHTTPServer(("127.0.0.1", 0),
                                        ep.make_handler(proxy))
            threading.Thread(target=entry.serve_forever,
                             daemon=True).start()
            try:
                import http.client
                conn = http.client.HTTPConnection(
                    "127.0.0.1", entry.server_address[1], timeout=5)
                conn.request("GET", "/")
                resp = conn.getresponse()
                self.assertEqual(resp.read(), b"a")
                store.offer(payload("machine-b", at=NOW - 60,
                                    ready=True), now=NOW)
                conn.request("GET", "/")       # same keepalive conn
                resp = conn.getresponse()
                self.assertEqual(resp.status, 200)
                self.assertEqual(resp.read(), b"b")
                conn.request("GET", ep.HEALTH_PATH)
                resp = conn.getresponse()
                self.assertEqual(resp.status, 200)
                self.assertEqual(resp.read(), b'{"ok":true}')
                conn.close()
                self.assertEqual(seen, {"a": ["close"], "b": ["close"]})
            finally:
                entry.shutdown()
                entry.server_close()
        finally:
            for srv in servers.values():
                srv.shutdown()
                srv.server_close()



def _raising_body(exc):
    def gen():
        raise exc
        yield b""  # pragma: no cover
    return gen()


class TestReadyPromotion(unittest.TestCase):
    def setUp(self):
        self.store = ep.TargetStore(UPSTREAMS, max_age=3600,
                                    clock=lambda: NOW)
        self.store.offer(payload("machine-a", at=NOW - 600), now=NOW)

    def test_ready_true_same_fence_at_promotes_pending(self):
        # Keeper verifies readiness and re-pushes the SAME
        # fence/at with ready:true: entry must cut over at once.
        self.store.offer(payload("machine-b", at=NOW - 60,
                                 ready=False), now=NOW)
        self.assertEqual(self.store.current(now=NOW).duty, "machine-a")
        self.store.offer(payload("machine-b", at=NOW - 60,
                                 ready=True), now=NOW)
        self.assertEqual(self.store.current(now=NOW).duty, "machine-b")
        self.assertIsNone(self.store.pending(now=NOW))

    def test_ready_true_still_fence_at_allowlist_checked(self):
        self.store.offer(payload("machine-b", at=NOW - 60,
                                 ready=True), now=NOW)
        # Older at, same fence, ready:true: rollback refused.
        with self.assertRaises(ep.TargetRejected):
            self.store.offer(payload("machine-a", at=NOW - 600,
                                     ready=True), now=NOW)
        # Lower fence ready:true: refused.
        with self.assertRaises(ep.TargetRejected):
            self.store.offer(payload("machine-a", fence=6, at=NOW,
                                     ready=True), now=NOW)
        # Allowlist mismatch ready:true: refused.
        bad = payload("machine-c", at=NOW, ready=True)
        bad["base_url"] = "https://evil.example.org"
        with self.assertRaises(ep.TargetRejected):
            self.store.offer(bad, now=NOW)
        self.assertEqual(self.store.current(now=NOW).duty, "machine-b")

    def test_ready_true_pending_source_promotes_without_trial(self):
        # A pending source surfacing ready:true directly: the
        # proxy promotes it before contacting it (no trial), and
        # a fresh static cache hit still observes the promotion.
        pending = ep.DutyTarget("machine-b", 7, NOW - 60,
                                "https://b.example.org", ready=True)
        promoted = []
        transport = FakeTransport([(200, {}, [b"css"]),
                                   (200, {}, [b"from-b"])])
        state = {"pending": None}
        proxy = ep.EntryProxy(
            lambda force: self.store.current(now=NOW), transport,
            pending_source=lambda force: state["pending"],
            promote=lambda t: promoted.append(t.duty) or True,
            sleep=lambda _s: None)
        self.assertEqual(proxy.handle("GET", "/app.css", {}).read_all(),
                         b"css")
        state["pending"] = pending
        # Fresh cache hit: no backend, but promotion observed.
        self.assertEqual(proxy.handle("GET", "/app.css", {}).read_all(),
                         b"css")
        self.assertEqual(promoted, ["machine-b"])
        self.assertEqual(transport.contacted, ["machine-a"])


class TestTrialThrottleAndFirstChunk(unittest.TestCase):
    def setUp(self):
        self.store = ep.TargetStore(UPSTREAMS, max_age=3600,
                                    clock=lambda: NOW)
        self.store.offer(payload("machine-a", at=NOW - 600), now=NOW)
        self.clock = [1000.0]

    def proxy(self, transport, **kw):
        kw.setdefault("clock", lambda: self.clock[0])
        kw.setdefault("trial_interval", 10.0)
        return make_proxy(self.store, transport, **kw)

    def test_unsent_write_force_trial_still_throttled(self):
        self.store.offer(payload("machine-b", at=NOW - 60), now=NOW)
        transport = FakeTransport([
            (503, {}, [b"starting"]),          # GET trial on b
            (200, {}, [b"old"]),               # fallback a
            ep.UpstreamError("refused", sent=False),  # POST to a
            (201, {}, [b"created-on-a"]),      # retry: a, NOT b
        ])
        proxy = self.proxy(transport)
        self.assertEqual(proxy.handle("GET", "/", {}).read_all(),
                         b"old")
        resp = proxy.handle("POST", "/submit", {}, b"data")
        self.assertEqual(resp.status, 201)
        self.assertEqual(resp.read_all(), b"created-on-a")
        # force_trial did not bypass the interval: b trialled once.
        self.assertEqual(transport.contacted,
                         ["machine-b", "machine-a",
                          "machine-a", "machine-a"])
        self.assertEqual(self.store.current(now=NOW).duty, "machine-a")

    def test_no_current_trial_still_throttled(self):
        # Pending successor with no serving duty (e.g. old duty
        # pointer expired): trials still pass the same throttle.
        pending = ep.DutyTarget("machine-b", 7, NOW - 60,
                                "https://b.example.org", ready=None)
        promoted = []
        transport = FakeTransport([(503, {}, [b"starting"]),
                                   (200, {}, [b"new"])])
        proxy = ep.EntryProxy(
            lambda force: None, transport,
            pending_source=lambda force: pending,
            promote=lambda t: promoted.append(t.duty) or True,
            clock=lambda: self.clock[0], trial_interval=10.0,
            retries=0, sleep=lambda _s: None)
        self.assertEqual(proxy.handle("GET", "/", {}).status, 503)
        # Throttled: pending is NOT contacted again immediately.
        self.assertEqual(proxy.handle("GET", "/", {}).status, 503)
        self.assertEqual(transport.contacted, ["machine-b"])
        self.clock[0] += 11
        self.assertEqual(proxy.handle("GET", "/", {}).read_all(),
                         b"new")
        self.assertEqual(promoted, ["machine-b"])

    def test_new_pending_identity_does_not_reset_throttle(self):
        self.store.offer(payload("machine-b", at=NOW - 120), now=NOW)
        transport = FakeTransport([(503, {}, [b"starting"]),
                                   (200, {}, [b"old"]),
                                   (200, {}, [b"old-again"]),
                                   (200, {}, [b"from-c"])])
        proxy = self.proxy(transport)
        proxy.handle("GET", "/", {}).read_all()
        self.store.offer(payload("machine-c", at=NOW - 60), now=NOW)
        # A re-push naming a different successor is still a trial
        # and still throttled; old duty serves meanwhile.
        self.assertEqual(proxy.handle("GET", "/", {}).read_all(),
                         b"old-again")
        self.assertNotIn("machine-c", transport.contacted)
        self.clock[0] += 11
        self.assertEqual(proxy.handle("GET", "/", {}).read_all(),
                         b"from-c")

    def test_trial_first_chunk_failure_falls_back_no_promote(self):
        self.store.offer(payload("machine-b", at=NOW - 60), now=NOW)
        transport = FakeTransport([
            (200, {}, _raising_body(
                ep.UpstreamError("reset", sent=True))),
            (200, {}, [b"old"]),
        ])
        resp = self.proxy(transport).handle("GET", "/", {})
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.read_all(), b"old")
        self.assertEqual(transport.contacted,
                         ["machine-b", "machine-a"])
        self.assertEqual(self.store.current(now=NOW).duty, "machine-a")

    def test_get_first_chunk_failure_retries_then_stale(self):
        transport = FakeTransport([
            (200, {}, _raising_body(
                ep.UpstreamError("timeout", sent=True))),
            (200, {}, [b"recovered"]),
        ])
        resp = self.proxy(transport).handle("GET", "/", {})
        self.assertEqual(resp.read_all(), b"recovered")
        self.assertEqual(transport.contacted,
                         ["machine-a", "machine-a"])

    def test_get_first_chunk_failure_serves_stale(self):
        store = self.store
        clock = [1000.0]
        transport = FakeTransport([
            (200, {}, [b"css"]),
            (200, {}, _raising_body(
                ep.UpstreamError("reset", sent=True))),
        ])
        proxy = make_proxy(store, transport,
                           clock=lambda: clock[0], retries=0)
        proxy.handle("GET", "/app.css", {}).read_all()
        clock[0] += 301
        resp = proxy.handle("GET", "/app.css", {})
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.read_all(), b"css")
        self.assertIn("Warning", resp.headers)

    def test_write_first_chunk_failure_never_replayed(self):
        transport = FakeTransport([
            (201, {}, _raising_body(
                ep.UpstreamError("reset", sent=True))),
            (201, {}, [b"must-not-reach"]),
        ])
        resp = self.proxy(transport).handle("POST", "/x", {}, b"d")
        self.assertEqual(resp.status, 503)
        self.assertEqual(transport.contacted, ["machine-a"])

    def test_trial_promotes_only_after_first_chunk(self):
        self.store.offer(payload("machine-b", at=NOW - 60), now=NOW)

        def body():
            yield b"first-"
            raise ep.UpstreamError("reset", sent=True)

        transport = FakeTransport([(200, {}, body())])
        resp = self.proxy(transport).handle("GET", "/", {})
        # First chunk proved the successor: promoted.  The
        # mid-body failure then surfaces to the reader (the HTTP
        # handler turns it into a clean connection close).
        self.assertEqual(self.store.current(now=NOW).duty, "machine-b")
        with self.assertRaises(ep.UpstreamError):
            resp.read_all()


class TestStaleCacheControl(unittest.TestCase):
    def setUp(self):
        self.store = ep.TargetStore(UPSTREAMS, max_age=3600,
                                    clock=lambda: NOW)
        self.store.offer(payload("machine-a"), now=NOW)
        self.clock = [1000.0]

    def proxy(self, transport, **kw):
        kw.setdefault("retries", 0)
        return make_proxy(self.store, transport,
                          clock=lambda: self.clock[0],
                          wall_clock=lambda: NOW, **kw)

    def test_parse_cache_control(self):
        d = ep.parse_cache_control(ep.HeaderList([
            ("Cache-Control", "public, max-age=10"),
            ("Cache-Control", "must-revalidate, stale-if-error=0")]))
        self.assertEqual(d["max-age"], "10")
        self.assertIn("must-revalidate", d)
        self.assertEqual(d["stale-if-error"], "0")

    def test_dynamic_public_max_age_never_stale_cached(self):
        transport = FakeTransport([
            (200, {"Cache-Control": "public, max-age=300"},
             [b"one"]),
            (200, {"Cache-Control": "public, max-age=300"},
             [b"two"]),
            ep.UpstreamError("refused", sent=False),
        ])
        proxy = self.proxy(transport)
        self.assertEqual(proxy.handle("GET", "/api", {}).read_all(),
                         b"one")
        # Not even fresh-cached: dynamic public/max-age alone
        # does not enter this cache at all.
        self.assertEqual(proxy.handle("GET", "/api", {}).read_all(),
                         b"two")
        self.assertEqual(proxy.handle("GET", "/api", {}).status, 503)

    def test_dynamic_explicit_stale_if_error_served_stale(self):
        transport = FakeTransport([
            (200, {"Cache-Control":
                   "max-age=10, stale-if-error=60"},
             [b"dyn"]),
            ep.UpstreamError("refused", sent=False),
        ])
        proxy = self.proxy(transport)
        proxy.handle("GET", "/api", {}).read_all()
        fresh = proxy.handle("GET", "/api", {})
        self.assertNotIn("public", fresh.headers["Cache-Control"])
        self.clock[0] += 11
        resp = proxy.handle("GET", "/api", {})
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.read_all(), b"dyn")
        self.assertIn("Warning", resp.headers)

    def test_static_must_revalidate_and_stale_zero_never_stale(self):
        for cc in ("public, max-age=10, must-revalidate",
                   "public, max-age=10, stale-if-error=0"):
            transport = FakeTransport([
                (200, {"Cache-Control": cc}, [b"css"]),
                ep.UpstreamError("refused", sent=False),
            ])
            proxy = self.proxy(transport)
            proxy.handle("GET", "/app.css", {}).read_all()
            self.clock[0] += 5
            # Fresh hit still works within max-age.
            self.assertEqual(
                proxy.handle("GET", "/app.css", {}).read_all(), b"css")
            self.clock[0] += 6
            self.assertEqual(
                proxy.handle("GET", "/app.css", {}).status, 503, cc)
            self.clock[0] = 1000.0

    def test_static_stale_if_error_seconds_caps_window(self):
        transport = FakeTransport([
            (200, {"Cache-Control":
                   "public, max-age=10, stale-if-error=10"},
             [b"css"]),
            ep.UpstreamError("refused", sent=False),
            ep.UpstreamError("refused", sent=False),
        ])
        proxy = self.proxy(transport)
        proxy.handle("GET", "/app.css", {}).read_all()
        self.clock[0] += 15          # stale, inside the 10s cap
        resp = proxy.handle("GET", "/app.css", {})
        self.assertEqual(resp.read_all(), b"css")
        self.assertIn("stale-if-error=5",
                      resp.headers["Cache-Control"])
        self.clock[0] += 6           # past max-age + cap
        self.assertEqual(proxy.handle("GET", "/app.css", {}).status,
                         503)

    def test_must_revalidate_with_explicit_stale_exception(self):
        transport = FakeTransport([
            (200, {"Cache-Control":
                   "public, max-age=10, must-revalidate, "
                   "stale-if-error=60"}, [b"css"]),
            ep.UpstreamError("refused", sent=False),
        ])
        proxy = self.proxy(transport)
        proxy.handle("GET", "/app.css", {}).read_all()
        self.clock[0] += 11
        self.assertEqual(proxy.handle("GET", "/app.css", {}).read_all(),
                         b"css")

    def test_age_and_date_deducted_from_freshness(self):
        for extra in ({"Age": "90"},
                      {"Date": email.utils.formatdate(NOW - 90, usegmt=True)}):
            headers = {"Cache-Control": "public, max-age=100"}
            headers.update(extra)
            transport = FakeTransport([
                (200, headers, [b"css"]),
                ep.UpstreamError("refused", sent=False),
            ])
            proxy = self.proxy(transport)
            proxy.handle("GET", "/app.css", {}).read_all()
            self.clock[0] += 5       # age 95: still fresh
            fresh = proxy.handle("GET", "/app.css", {})
            self.assertEqual(fresh.read_all(), b"css")
            self.assertNotIn("Warning", fresh.headers)
            self.assertGreaterEqual(int(fresh.headers["Age"]), 95)
            self.clock[0] += 6       # age 101: stale, not fresh
            stale = proxy.handle("GET", "/app.css", {})
            self.assertEqual(stale.read_all(), b"css")
            self.assertIn("Warning", stale.headers)
            self.clock[0] = 1000.0

    def test_already_too_old_response_not_stored(self):
        transport = FakeTransport([
            (200, {"Cache-Control":
                   "public, max-age=100, stale-if-error=60",
                   "Age": "10000"}, [b"css"]),
            ep.UpstreamError("refused", sent=False),
        ])
        proxy = self.proxy(transport)
        proxy.handle("GET", "/app.css", {}).read_all()
        self.assertEqual(proxy.handle("GET", "/app.css", {}).status,
                         503)

    def test_s_maxage_overrides_max_age(self):
        transport = FakeTransport([
            (200, {"Cache-Control":
                   "public, max-age=1000, s-maxage=10, "
                   "stale-if-error=60"}, [b"css"]),
            ep.UpstreamError("refused", sent=False),
        ])
        proxy = self.proxy(transport)
        proxy.handle("GET", "/app.css", {}).read_all()
        self.clock[0] += 11
        resp = proxy.handle("GET", "/app.css", {})
        self.assertIn("Warning", resp.headers)   # stale, not fresh

    def test_multi_value_response_headers_preserved_core(self):
        transport = FakeTransport([(200, ep.HeaderList([
            ("Set-Cookie", "a=1; Path=/"),
            ("Set-Cookie", "b=2; Path=/"),
            ("X-Test", "1"), ("X-Test", "2"),
        ]), [b"ok"])])
        resp = self.proxy(transport).handle("GET", "/", {})
        self.assertEqual(resp.headers.get_all("Set-Cookie"),
                         ["a=1; Path=/", "b=2; Path=/"])
        self.assertEqual(resp.headers.get_all("x-test"), ["1", "2"])
        self.assertIsInstance(resp.headers, list)


class _QuietServer(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address):
        self.errors.append(request)


class TestRealHttpFraming(unittest.TestCase):
    def start(self, handler_cls):
        server = _QuietServer(("127.0.0.1", 0), handler_cls)
        server.errors = []
        threading.Thread(target=server.serve_forever,
                         daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server

    def entry_for(self, upstreams, store, transport=None):
        proxy = ep.EntryProxy(
            lambda force: store.current(now=NOW),
            transport or ep.http_transport(),
            pending_source=lambda force: store.pending(now=NOW),
            promote=lambda t: store.promote(t, now=NOW),
            sleep=lambda _s: None)
        return self.start(ep.make_handler(proxy))

    def test_chunked_post_decoded_and_keepalive_next_request(self):
        seen = {}

        class Upstream(BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get("Content-Length") or 0)
                seen["body"] = self.rfile.read(length)
                seen["te"] = self.headers.get("Transfer-Encoding")
                body = b"echo:" + seen["body"]
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                body = b"second"
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *a):
                pass

        upstream = self.start(Upstream)
        store = ep.TargetStore(
            {"machine-a":
             f"http://127.0.0.1:{upstream.server_address[1]}"},
            clock=lambda: NOW)
        store.offer(payload(), now=NOW)
        entry = self.entry_for(None, store)
        conn = http.client.HTTPConnection(
            "127.0.0.1", entry.server_address[1], timeout=5)
        conn.putrequest("POST", "/submit")
        conn.putheader("Transfer-Encoding", "chunked")
        conn.endheaders()
        conn.send(b"5\r\nhello\r\n6;ext=1\r\n world\r\n"
                  b"0\r\nX-Trailer: t\r\n\r\n")
        resp = conn.getresponse()
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.read(), b"echo:hello world")
        self.assertEqual(seen, {"body": b"hello world", "te": None})
        conn.request("GET", "/")       # same keepalive connection
        resp = conn.getresponse()
        self.assertEqual(resp.read(), b"second")
        conn.close()

    def test_bad_framing_rejected_before_upstream_and_closed(self):
        hits = []

        class Upstream(BaseHTTPRequestHandler):
            def do_POST(self):
                hits.append(1)
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")

            def log_message(self, *a):
                pass

        upstream = self.start(Upstream)
        store = ep.TargetStore(
            {"machine-a":
             f"http://127.0.0.1:{upstream.server_address[1]}"},
            clock=lambda: NOW)
        store.offer(payload(), now=NOW)
        entry = self.entry_for(None, store)
        for raw in (
                b"POST / HTTP/1.1\r\nHost: x\r\n"
                b"Transfer-Encoding: chunked\r\n\r\n"
                b"zz\r\nhello\r\n0\r\n\r\n",
                b"POST / HTTP/1.1\r\nHost: x\r\n"
                b"Content-Length: 5\r\n"
                b"Transfer-Encoding: chunked\r\n\r\n"
                b"0\r\n\r\n"):
            sock = socket.create_connection(
                ("127.0.0.1", entry.server_address[1]), timeout=5)
            sock.sendall(raw)
            data = b""
            while True:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                data += chunk
            sock.close()
            self.assertIn(b" 400 ", data.split(b"\r\n", 1)[0] + b" ")
        self.assertEqual(hits, [])     # upstream never contacted

    def test_head_204_304_keepalive_next_request(self):
        class Upstream(BaseHTTPRequestHandler):
            def do_HEAD(self):
                self.send_response(200)
                self.send_header("Content-Length", "5")
                self.end_headers()

            def do_GET(self):
                if self.path == "/204":
                    self.send_response(204)
                    self.end_headers()
                elif self.path == "/304":
                    self.send_response(304)
                    self.send_header("Content-Length", "5")
                    self.send_header("ETag", '"x"')
                    self.end_headers()
                else:
                    body = b"alive"
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

            def log_message(self, *a):
                pass

        upstream = self.start(Upstream)
        store = ep.TargetStore(
            {"machine-a":
             f"http://127.0.0.1:{upstream.server_address[1]}"},
            clock=lambda: NOW)
        store.offer(payload(), now=NOW)
        entry = self.entry_for(None, store)
        conn = http.client.HTTPConnection(
            "127.0.0.1", entry.server_address[1], timeout=5)
        for method, path, status in (("HEAD", "/", 200),
                                     ("GET", "/204", 204),
                                     ("GET", "/304", 304)):
            conn.request(method, path)
            resp = conn.getresponse()
            self.assertEqual(resp.status, status, (method, path))
            self.assertIsNone(resp.getheader("Transfer-Encoding"),
                              (method, path))
            self.assertEqual(resp.read(), b"")
            conn.request("GET", "/ok")   # same connection still sane
            resp = conn.getresponse()
            self.assertEqual(resp.status, 200)
            self.assertEqual(resp.read(), b"alive")
        conn.close()

    def test_multiple_set_cookie_real_http(self):
        class Upstream(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Set-Cookie", "a=1; Path=/")
                self.send_header("Set-Cookie", "b=2; Path=/")
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")

            def log_message(self, *a):
                pass

        upstream = self.start(Upstream)
        store = ep.TargetStore(
            {"machine-a":
             f"http://127.0.0.1:{upstream.server_address[1]}"},
            clock=lambda: NOW)
        store.offer(payload(), now=NOW)
        entry = self.entry_for(None, store)
        conn = http.client.HTTPConnection(
            "127.0.0.1", entry.server_address[1], timeout=5)
        conn.request("GET", "/")
        resp = conn.getresponse()
        cookies = [v for k, v in resp.getheaders()
                   if k.lower() == "set-cookie"]
        self.assertEqual(cookies, ["a=1; Path=/", "b=2; Path=/"])
        self.assertEqual(resp.read(), b"ok")
        conn.close()

    def test_body_mid_disconnect_clean_close_server_survives(self):
        class Upstream(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path == "/partial":
                    self.send_response(200)
                    self.send_header("Content-Length", "100")
                    self.end_headers()
                    self.wfile.write(b"partial-")
                    self.wfile.flush()
                    self.close_connection = True
                    self.connection.close()
                else:
                    body = b"alive"
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

            def log_message(self, *a):
                pass

        upstream = self.start(Upstream)
        store = ep.TargetStore(
            {"machine-a":
             f"http://127.0.0.1:{upstream.server_address[1]}"},
            clock=lambda: NOW)
        store.offer(payload(), now=NOW)
        entry = self.entry_for(None, store)
        conn = http.client.HTTPConnection(
            "127.0.0.1", entry.server_address[1], timeout=5)
        conn.request("GET", "/partial")
        resp = conn.getresponse()
        self.assertEqual(resp.status, 200)
        with self.assertRaises(http.client.IncompleteRead):
            resp.read()
        conn.close()
        # Handler closed cleanly: no traceback via handle_error,
        # and the entry still serves the next visitor.
        self.assertEqual(entry.errors, [])
        conn = http.client.HTTPConnection(
            "127.0.0.1", entry.server_address[1], timeout=5)
        conn.request("GET", "/ok")
        resp = conn.getresponse()
        self.assertEqual(resp.read(), b"alive")
        conn.close()

    def test_first_chunk_disconnect_retries_real_http(self):
        hits = [0]

        class Upstream(BaseHTTPRequestHandler):
            def do_GET(self):
                hits[0] += 1
                if hits[0] == 1:
                    self.send_response(200)
                    self.send_header("Content-Length", "100")
                    self.end_headers()
                    self.wfile.flush()
                    self.close_connection = True
                    self.connection.close()
                else:
                    body = b"recovered"
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

            def log_message(self, *a):
                pass

        upstream = self.start(Upstream)
        store = ep.TargetStore(
            {"machine-a":
             f"http://127.0.0.1:{upstream.server_address[1]}"},
            clock=lambda: NOW)
        store.offer(payload(), now=NOW)
        entry = self.entry_for(None, store)
        conn = http.client.HTTPConnection(
            "127.0.0.1", entry.server_address[1], timeout=5)
        conn.request("GET", "/")
        resp = conn.getresponse()
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.read(), b"recovered")
        self.assertEqual(hits[0], 2)
        conn.close()

    def test_upstream_read_timeout_configurable(self):
        class Upstream(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Length", "4")
                self.end_headers()
                self.wfile.flush()
                time.sleep(0.6)
                try:
                    self.wfile.write(b"late")
                except OSError:
                    pass

            def log_message(self, *a):
                pass

        upstream = self.start(Upstream)
        store = ep.TargetStore(
            {"machine-a":
             f"http://127.0.0.1:{upstream.server_address[1]}"},
            clock=lambda: NOW)
        store.offer(payload(), now=NOW)
        proxy = ep.EntryProxy(
            lambda force: store.current(now=NOW),
            ep.http_transport(read_timeout=0.1),
            retries=0, sleep=lambda _s: None)
        started = time.monotonic()
        resp = proxy.handle("GET", "/", {})
        self.assertLess(time.monotonic() - started, 0.55)
        self.assertEqual(resp.status, 503)
        with self.assertRaises(ValueError):
            ep.http_transport(read_timeout=0)
        # CLI exposes the knob (SSE/long-poll can raise it).
        out = subprocess.run(
            [sys.executable, str(ROOT / "examples" / "entry_proxy.py"),
             "--help"], capture_output=True, text=True, timeout=10)
        self.assertIn("--upstream-read-timeout", out.stdout)
        self.assertIn("SSE", out.stdout)

    def test_ready_true_promotes_before_old_suspend_integration(self):
        # Keeper payload -> target file -> entry -> old machine
        # down: the visitor request after suspend still succeeds
        # on the new duty, because ready:true promoted it first.
        def upstream_cls(name, hits):
            class Upstream(BaseHTTPRequestHandler):
                def do_GET(self):
                    hits.append(name)
                    body = name.encode()
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

                def log_message(self, *a):
                    pass
            return Upstream

        hits_a, hits_b = [], []
        srv_a = self.start(upstream_cls("a", hits_a))
        srv_b = self.start(upstream_cls("b", hits_b))
        upstreams = {
            "machine-a": f"http://127.0.0.1:{srv_a.server_address[1]}",
            "machine-b": f"http://127.0.0.1:{srv_b.server_address[1]}",
        }
        base = int(time.time())
        with tempfile.TemporaryDirectory() as td:
            target_path = Path(td, "entry.json")
            store = ep.TargetStore(upstreams)
            target_file = ep.TargetFile(target_path, store)
            proxy = ep.EntryProxy(
                lambda force: target_file.refresh(force=force),
                ep.http_transport(),
                pending_source=lambda force: target_file.pending(
                    force=force),
                promote=target_file.promote,
                sleep=lambda _s: None)
            entry = self.start(ep.make_handler(proxy))
            port = entry.server_address[1]

            def get():
                conn = http.client.HTTPConnection(
                    "127.0.0.1", port, timeout=5)
                conn.request("GET", "/")
                resp = conn.getresponse()
                body = resp.read()
                conn.close()
                return resp.status, body

            def push(duty, at, ready, **extra):
                data = {"duty": duty, "next": "machine-b",
                        "fence": 7, "at": at, "ready": ready}
                data.update(extra)
                target_path.write_text(json.dumps(data))

            def get_until(expected):
                # Target pickup is asynchronous (visitor threads
                # never wait on the floor fsync): poll briefly
                # for the background refresh to land.
                deadline = time.monotonic() + 5
                while True:
                    result = get()
                    if result == expected \
                            or time.monotonic() > deadline:
                        return result
                    time.sleep(0.02)

            push("machine-a", base, True)
            self.assertEqual(get_until((200, b"a")), (200, b"a"))
            push("machine-b", base + 1, False)   # prewarming
            self.assertEqual(get(), (200, b"a"))
            self.assertEqual(hits_b, [])         # never contacted
            push("machine-b", base + 2, True)    # keeper verified
            self.assertEqual(get_until((200, b"b")), (200, b"b"))
            # Entry has promoted BEFORE the old machine suspends.
            self.assertEqual(store.current().duty, "machine-b")
            srv_a.shutdown()
            srv_a.server_close()
            self.assertEqual(get(), (200, b"b"))  # old down: fine
            # A delayed ready:true rollback / poisoned push is
            # still refused after promotion.
            push("machine-a", base + 1, True)
            self.assertEqual(get(), (200, b"b"))
            push("machine-a", base + 3, True,
                 base_url="https://evil.example.org")
            self.assertEqual(get(), (200, b"b"))


class TestVisitorLayerReviewFixes(unittest.TestCase):
    """Regression tests for the visitor-layer re-review: streaming
    first chunk, interim 1xx, cache-header breaks, upstream
    framing conflicts, invalid ports / transport normalisation,
    and fail-closed fence-floor persistence.  Real sockets where
    the bug lives on the wire."""

    def start(self, handler_cls):
        server = _QuietServer(("127.0.0.1", 0), handler_cls)
        server.errors = []
        threading.Thread(target=server.serve_forever,
                         daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server

    def raw_upstream(self, handler):
        """Raw TCP upstream: handler(conn, index) per connection."""
        listener = socket.socket()
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", 0))
        listener.listen(16)
        listener.settimeout(0.2)
        self.addCleanup(listener.close)
        hits = []

        def serve():
            while True:
                try:
                    conn, _ = listener.accept()
                except socket.timeout:
                    continue
                except OSError:
                    return
                index = len(hits)
                hits.append(index)
                try:
                    conn.settimeout(5)
                    handler(conn, index)
                except (OSError, AssertionError):
                    pass
                finally:
                    try:
                        conn.close()
                    except OSError:
                        pass

        threading.Thread(target=serve, daemon=True).start()
        return listener.getsockname()[1], hits

    @staticmethod
    def read_request(conn):
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = conn.recv(4096)
            if not chunk:
                break
            data += chunk
        head, _, rest = data.partition(b"\r\n\r\n")
        length = 0
        for line in head.split(b"\r\n")[1:]:
            if line.lower().startswith(b"content-length:"):
                length = int(line.split(b":", 1)[1])
        while len(rest) < length:
            chunk = conn.recv(4096)
            if not chunk:
                break
            rest += chunk
        return head

    def entry_for_port(self, port, **proxy_kw):
        store = ep.TargetStore(
            {"machine-a": f"http://127.0.0.1:{port}"},
            clock=lambda: NOW)
        store.offer(payload(), now=NOW)
        proxy = ep.EntryProxy(
            lambda force: store.current(now=NOW),
            ep.http_transport(),
            pending_source=lambda force: store.pending(now=NOW),
            promote=lambda t: store.promote(t, now=NOW),
            sleep=lambda _s: None, **proxy_kw)
        return self.start(ep.make_handler(proxy))

    def fake_proxy(self, transport, clock, **kw):
        store = ep.TargetStore(UPSTREAMS, max_age=3600,
                               clock=lambda: NOW)
        store.offer(payload("machine-a"), now=NOW)
        kw.setdefault("retries", 0)
        return make_proxy(store, transport,
                          clock=lambda: clock[0],
                          wall_clock=lambda: NOW, **kw)

    # 1. Streaming first chunk ----------------------------------
    def test_sse_first_event_not_held_until_buffer_fills(self):
        release = threading.Event()
        self.addCleanup(release.set)

        def handler(conn, index):
            self.read_request(conn)
            conn.sendall(
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: text/event-stream\r\n"
                b"Transfer-Encoding: chunked\r\n\r\n"
                b"d\r\ndata: hello\n\n\r\n")
            release.wait(5)
            conn.sendall(b"d\r\ndata: world\n\n\r\n0\r\n\r\n")

        port, _ = self.raw_upstream(handler)
        entry = self.entry_for_port(port)
        sock = socket.create_connection(
            ("127.0.0.1", entry.server_address[1]), timeout=5)
        self.addCleanup(sock.close)
        started = time.monotonic()
        sock.sendall(b"GET /events HTTP/1.1\r\nHost: x\r\n\r\n")
        data = b""
        sock.settimeout(2)
        while b"hello" not in data:
            chunk = sock.recv(4096)
            self.assertTrue(chunk, "entry closed before first event")
            data += chunk
        # First event arrived while upstream still holds the
        # stream open -- read(65536) would have waited for more.
        self.assertLess(time.monotonic() - started, 1.5)
        self.assertFalse(release.is_set())
        release.set()
        while b"0\r\n\r\n" not in data:
            chunk = sock.recv(4096)
            if not chunk:
                break
            data += chunk
        self.assertIn(b"world", data)

    # 2. Interim 1xx ---------------------------------------------
    def test_interim_1xx_skipped_final_response_keepalive(self):
        def handler(conn, index):
            self.read_request(conn)
            conn.sendall(
                b"HTTP/1.1 100 Continue\r\n\r\n"
                b"HTTP/1.1 103 Early Hints\r\n"
                b"Link: </app.css>; rel=preload\r\n\r\n"
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n"
                b"Cache-Control: no-store\r\n\r\nok")

        port, hits = self.raw_upstream(handler)
        entry = self.entry_for_port(port)
        conn = http.client.HTTPConnection(
            "127.0.0.1", entry.server_address[1], timeout=5)
        for _ in range(2):       # visitor keepalive stays aligned
            conn.request("GET", "/")
            resp = conn.getresponse()
            self.assertEqual(resp.status, 200)
            self.assertEqual(resp.read(), b"ok")
        conn.close()
        self.assertEqual(len(hits), 2)

    def test_101_is_final_not_skipped(self):
        def handler(conn, index):
            self.read_request(conn)
            conn.sendall(
                b"HTTP/1.1 101 Switching Protocols\r\n"
                b"Upgrade: websocket\r\nConnection: Upgrade\r\n\r\n")

        port, _ = self.raw_upstream(handler)
        target = ep.DutyTarget(
            duty="machine-a", fence=7, at=NOW,
            base_url=f"http://127.0.0.1:{port}")
        status, headers, body = ep.http_transport()(
            target, "GET", "/", {}, b"")
        self.assertEqual(status, 101)
        self.assertEqual(b"".join(body), b"")

    # 4. Cache breaks ---------------------------------------------
    def test_multi_cache_control_fields_merged_and_honoured(self):
        clock = [1000.0]
        transport = FakeTransport([
            (200, ep.HeaderList([
                ("Cache-Control", "public, max-age=10"),
                ("Cache-Control", "must-revalidate"),
                ("Content-Length", "3")]), [b"css"]),
            ep.UpstreamError("refused", sent=False),
        ])
        proxy = self.fake_proxy(transport, clock)
        resp = proxy.handle("GET", "/app.css", {})
        # One merged field carrying BOTH fields' directives.
        self.assertEqual(resp.headers.get_all("Cache-Control"),
                         ["public, max-age=10, must-revalidate"])
        self.assertEqual(resp.read_all(), b"css")
        clock[0] += 5
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"css")      # fresh hit
        clock[0] += 6
        # must-revalidate from the SECOND field forbids stale.
        self.assertEqual(proxy.handle("GET", "/app.css", {}).status,
                         503)

    def test_s_maxage_does_not_pollute_browser_max_age(self):
        # s-maxage long, max-age short: shared-fresh hit must not
        # hand the browser the s-maxage remainder as max-age.
        clock = [1000.0]
        transport = FakeTransport([
            (200, {"Cache-Control":
                   "public, max-age=10, s-maxage=1000, "
                   "stale-if-error=60"}, [b"css"]),
        ])
        proxy = self.fake_proxy(transport, clock)
        proxy.handle("GET", "/app.css", {}).read_all()
        clock[0] += 20
        fresh = proxy.handle("GET", "/app.css", {})
        self.assertEqual(fresh.read_all(), b"css")
        self.assertNotIn("Warning", fresh.headers)
        self.assertIn("max-age=0", fresh.headers["Cache-Control"])
        self.assertEqual(transport.contacted, ["machine-a"])
        # Reverse: max-age long, s-maxage short: browser keeps
        # its own long grant on a shared-fresh hit.
        clock = [1000.0]
        transport = FakeTransport([
            (200, {"Cache-Control":
                   "public, max-age=1000, s-maxage=10, "
                   "stale-if-error=60"}, [b"css"]),
            ep.UpstreamError("refused", sent=False),
        ])
        proxy = self.fake_proxy(transport, clock)
        proxy.handle("GET", "/app.css", {}).read_all()
        clock[0] += 5
        fresh = proxy.handle("GET", "/app.css", {})
        max_age = int(fresh.headers["Cache-Control"]
                      .split("max-age=")[1].split(",")[0])
        self.assertGreaterEqual(max_age, 990)
        clock[0] += 6            # shared copy now stale
        stale = proxy.handle("GET", "/app.css", {})
        self.assertIn("Warning", stale.headers)

    def test_freshness_anchored_at_headers_not_slow_body(self):
        clock = [1000.0]

        def slow_body():
            yield b"a"
            clock[0] += 50       # body takes 50s to arrive
            yield b"b"

        transport = FakeTransport([
            (200, {"Cache-Control":
                   "public, max-age=10, stale-if-error=60",
                   "Content-Length": "2"}, slow_body()),
            ep.UpstreamError("refused", sent=False),
        ])
        proxy = self.fake_proxy(transport, clock)
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"ab")
        # 50s after headers the copy is stale (fresh was 10s),
        # not fresh-for-another-10s from body completion.
        resp = proxy.handle("GET", "/app.css", {})
        self.assertEqual(transport.contacted,
                         ["machine-a", "machine-a"])
        self.assertIn("Warning", resp.headers)
        self.assertEqual(resp.read_all(), b"ab")

    def test_malformed_max_age_no_store_never_default_cached(self):
        for cc in ("public, max-age=-5",
                   "public, max-age=abc",
                   "public, max-age=100, s-maxage=-5",
                   "public, max-age=100, stale-if-error=-1"):
            with self.subTest(cc=cc):
                self.assertEqual(
                    ep.cache_control_for(
                        "GET", "/app.css", 200, {},
                        {"Cache-Control": cc}),
                    "no-store")
                clock = [1000.0]
                transport = FakeTransport([
                    (200, {"Cache-Control": cc}, [b"one"]),
                    (200, {"Cache-Control": cc}, [b"two"]),
                    ep.UpstreamError("refused", sent=False),
                ])
                proxy = self.fake_proxy(transport, clock)
                resp = proxy.handle("GET", "/app.css", {})
                self.assertEqual(
                    resp.headers["Cache-Control"], "no-store")
                self.assertEqual(resp.read_all(), b"one")
                # Not cached at all: no fresh hit, no stale.
                self.assertEqual(proxy.handle("GET", "/app.css", {})
                                 .read_all(), b"two")
                self.assertEqual(
                    proxy.handle("GET", "/app.css", {}).status, 503)

    # 5. Upstream framing ------------------------------------------
    def test_conflicting_content_length_fails_whole_response(self):
        def handler(conn, index):
            self.read_request(conn)
            if index == 0:
                conn.sendall(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n"
                    b"Content-Length: 2\r\n\r\nhello")
            else:
                conn.sendall(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n"
                    b"Cache-Control: no-store\r\n\r\nok")

        port, hits = self.raw_upstream(handler)
        entry = self.entry_for_port(port)
        conn = http.client.HTTPConnection(
            "127.0.0.1", entry.server_address[1], timeout=5)
        conn.request("GET", "/")
        resp = conn.getresponse()
        # Retried whole, never a 2-byte truncation of "hello".
        self.assertEqual((resp.status, resp.read()), (200, b"ok"))
        conn.close()
        self.assertEqual(len(hits), 2)

    def test_conflicting_framing_write_not_replayed_stale_served(self):
        # Write: conflict fails the response, body never replayed.
        def conflict(conn, index):
            self.read_request(conn)
            conn.sendall(
                b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n"
                b"Content-Length: 2\r\n\r\nhello")

        port, hits = self.raw_upstream(conflict)
        entry = self.entry_for_port(port)
        conn = http.client.HTTPConnection(
            "127.0.0.1", entry.server_address[1], timeout=5)
        conn.request("POST", "/submit", body=b"data")
        resp = conn.getresponse()
        self.assertEqual(resp.status, 503)
        resp.read()
        conn.close()
        self.assertEqual(len(hits), 1)
        # Stale: a framing conflict counts as upstream failure,
        # so an in-window stale copy is served instead.
        def prime_then_conflict(conn, index):
            self.read_request(conn)
            if index == 0:
                conn.sendall(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n"
                    b"Cache-Control: public, max-age=0, "
                    b"stale-if-error=60\r\n\r\ncss")
            else:
                conn.sendall(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n"
                    b"Content-Length: 2\r\n\r\nhello")

        port, hits = self.raw_upstream(prime_then_conflict)
        entry = self.entry_for_port(port, retries=0)
        conn = http.client.HTTPConnection(
            "127.0.0.1", entry.server_address[1], timeout=5)
        conn.request("GET", "/app.css")
        resp = conn.getresponse()
        self.assertEqual(resp.read(), b"css")
        conn.request("GET", "/app.css")
        resp = conn.getresponse()
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.read(), b"css")
        self.assertIsNotNone(resp.getheader("Warning"))
        conn.close()

    def test_chunked_drops_upstream_cl_identical_cl_dedupes(self):
        def handler(conn, index):
            self.read_request(conn)
            if index == 0:
                conn.sendall(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n"
                    b"Content-Length: 2\r\n"
                    b"Cache-Control: no-store\r\n\r\nok")
            elif index == 1:
                # Chunked body "hello" but a lying CL: the CL
                # must not frame the visitor response.
                conn.sendall(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 999\r\n"
                    b"Transfer-Encoding: chunked\r\n"
                    b"Cache-Control: no-store\r\n\r\n"
                    b"5\r\nhello\r\n0\r\n\r\n")
            else:
                conn.sendall(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n"
                    b"Cache-Control: no-store\r\n\r\nalive")

        port, _ = self.raw_upstream(handler)
        entry = self.entry_for_port(port)
        conn = http.client.HTTPConnection(
            "127.0.0.1", entry.server_address[1], timeout=5)
        conn.request("GET", "/")
        resp = conn.getresponse()
        self.assertEqual([v for k, v in resp.getheaders()
                          if k.lower() == "content-length"], ["2"])
        self.assertEqual(resp.read(), b"ok")
        conn.request("GET", "/")
        resp = conn.getresponse()
        self.assertIsNone(resp.getheader("Content-Length"))
        self.assertEqual(resp.getheader("Transfer-Encoding"),
                         "chunked")
        self.assertEqual(resp.read(), b"hello")
        conn.request("GET", "/ok")   # keepalive still aligned
        resp = conn.getresponse()
        self.assertEqual(resp.read(), b"alive")
        conn.close()

    def test_malformed_framing_and_body_mismatch_core(self):
        clock = [1000.0]
        # Malformed CL / non-chunked TE: whole response fails,
        # GET retries to a good response.
        for headers in ({"Content-Length": "abc"},
                        {"Content-Length": "-3"},
                        {"Transfer-Encoding": "gzip",
                         "Content-Length": "2"},
                        ep.HeaderList([("Content-Length", "5, 2")])):
            transport = FakeTransport([
                (200, headers, [b"hello"]),
                (200, {"Content-Length": "2"}, [b"ok"]),
            ])
            proxy = self.fake_proxy(transport, clock, retries=1)
            self.assertEqual(proxy.handle("GET", "/", {})
                             .read_all(), b"ok", headers)
        # Empty body short of declared length: fails BEFORE
        # committing, so the retry still reaches the visitor.
        transport = FakeTransport([
            (200, {"Content-Length": "5"}, []),
            (200, {"Content-Length": "2"}, [b"ok"]),
        ])
        proxy = self.fake_proxy(transport, clock, retries=1)
        self.assertEqual(proxy.handle("GET", "/", {}).read_all(),
                         b"ok")
        # Overrun first chunk: same pre-commit failure.
        transport = FakeTransport([
            (200, {"Content-Length": "2"}, [b"hello"]),
            (200, {"Content-Length": "2"}, [b"ok"]),
        ])
        proxy = self.fake_proxy(transport, clock, retries=1)
        self.assertEqual(proxy.handle("GET", "/", {}).read_all(),
                         b"ok")
        # Short body after first chunk: truncation surfaces as
        # UpstreamError and is never cached as complete.
        transport = FakeTransport([
            (200, {"Cache-Control": "public, max-age=100",
                   "Content-Length": "5"}, [b"he"]),
            (200, {"Cache-Control": "public, max-age=100",
                   "Content-Length": "3"}, [b"css"]),
        ])
        proxy = self.fake_proxy(transport, clock)
        resp = proxy.handle("GET", "/app.css", {})
        with self.assertRaises(ep.UpstreamError):
            resp.read_all()
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"css")
        self.assertEqual(len(transport.contacted), 2)

    # 8. Invalid port / transport normalisation --------------------
    def test_invalid_port_base_url_rejected_everywhere(self):
        for url in ("https://a.example.org:99999",
                    "https://a.example.org:0",
                    "https://a.example.org:abc"):
            with self.subTest(url=url):
                data = payload()
                data["base_url"] = url
                with self.assertRaises(ep.TargetRejected) as cm:
                    ep.parse_target(data, {}, now=NOW, max_age=3600)
                self.assertEqual(cm.exception.reason, "bad_base_url")
                with self.assertRaises(ep.TargetRejected) as cm:
                    ep.parse_target(
                        payload(), {"machine-a": url},
                        now=NOW, max_age=3600)
                self.assertEqual(cm.exception.reason,
                                 "duty_not_in_allowlist")
                with self.assertRaises(SystemExit):
                    ep.load_upstreams(
                        None, [f"machine-a={url}"])
                with tempfile.TemporaryDirectory() as td:
                    with self.assertRaises(SystemExit):
                        ep.generate_entry_configs(
                            Path(td, "entry"), {"machine-a": url},
                            "www.example.com")
        # A hand-built target bypassing validation still fails as
        # a normalised, unsent UpstreamError in the transport.
        target = ep.DutyTarget(
            duty="machine-a", fence=7, at=NOW,
            base_url="http://127.0.0.1:99999")
        with self.assertRaises(ep.UpstreamError) as cm:
            ep.http_transport()(target, "GET", "/", {}, b"")
        self.assertFalse(cm.exception.sent)

    def test_transport_exceptions_normalised_never_penetrate(self):
        clock = [1000.0]
        # GET: arbitrary transport exception retries like a
        # connection failure.
        transport = FakeTransport([
            RuntimeError("boom"),
            (200, {"Content-Length": "2"}, [b"ok"]),
        ])
        proxy = self.fake_proxy(transport, clock, retries=1)
        self.assertEqual(proxy.handle("GET", "/", {}).read_all(),
                         b"ok")
        # Exhausted: degradation, not the raw exception.
        transport = FakeTransport([ValueError("bad port")] * 3)
        proxy = self.fake_proxy(transport, clock, retries=2)
        self.assertEqual(proxy.handle("GET", "/", {}).status, 503)
        # Write: unknown failure counts as sent, never replayed.
        transport = FakeTransport([
            RuntimeError("boom"),
            (200, {}, [b"must-not-reach"]),
        ])
        proxy = self.fake_proxy(transport, clock, retries=2)
        self.assertEqual(
            proxy.handle("POST", "/submit", {}, b"data").status, 503)
        self.assertEqual(transport.contacted, ["machine-a"])
        # Stale copy beats a normalised transport failure.
        transport = FakeTransport([
            (200, {"Cache-Control":
                   "public, max-age=0, stale-if-error=60"},
             [b"css"]),
            RuntimeError("boom"),
        ])
        proxy = self.fake_proxy(transport, clock)
        proxy.handle("GET", "/app.css", {}).read_all()
        clock[0] += 1
        stale = proxy.handle("GET", "/app.css", {})
        self.assertEqual(stale.read_all(), b"css")
        self.assertIn("Warning", stale.headers)
        # Malformed transport returns are normalised too.
        for bad in [("200", {}, [b"bad"]), None, (200, None, None)]:
            calls = []

            def flaky(target, method, path, headers, body,
                      bad=bad, calls=calls):
                calls.append(1)
                if len(calls) == 1:
                    return bad
                return 200, {"Content-Length": "2"}, iter([b"ok"])

            proxy = self.fake_proxy(flaky, clock, retries=1)
            self.assertEqual(proxy.handle("GET", "/", {})
                             .read_all(), b"ok", bad)

    # 9. Fail-closed floor persistence ------------------------------
    def test_floor_persist_failure_refuses_new_old_duty_continues(self):
        with tempfile.TemporaryDirectory() as td:
            state = Path(td, "floor.json")
            store = ep.TargetStore(UPSTREAMS, max_age=3600,
                                   state_path=state,
                                   clock=lambda: NOW)
            store.offer(payload("machine-a", at=NOW - 600,
                                ready=True), now=NOW)
            # Sabotage persistence: state path becomes a directory,
            # so the atomic replace cannot land.
            state.unlink()
            state.mkdir()
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                with self.assertRaises(ep.TargetRejected) as cm:
                    store.offer(payload("machine-b", at=NOW - 60,
                                        ready=True), now=NOW)
            self.assertEqual(cm.exception.reason,
                             "floor_persist_failed")
            self.assertIn("WARNING", err.getvalue())
            # Old duty keeps serving; nothing half-accepted.
            self.assertEqual(store.current(now=NOW).duty, "machine-a")
            self.assertIsNone(store.pending(now=NOW))
            # Repair: the same target is then accepted, and a
            # restart replaying the old duty is refused.
            state.rmdir()
            store.offer(payload("machine-b", at=NOW - 60,
                                ready=True), now=NOW)
            self.assertEqual(store.current(now=NOW).duty, "machine-b")
            restarted = ep.TargetStore(UPSTREAMS, max_age=3600,
                                       state_path=state,
                                       clock=lambda: NOW)
            with self.assertRaises(ep.TargetRejected) as cm:
                restarted.offer(payload("machine-a", at=NOW - 600,
                                        ready=True), now=NOW)
            self.assertEqual(cm.exception.reason, "stale_at")
            with self.assertRaises(ep.TargetRejected) as cm:
                restarted.offer(payload("machine-a", fence=6,
                                        at=NOW, ready=True), now=NOW)
            self.assertEqual(cm.exception.reason, "stale_fence")
            # Same fence/at as the persisted floor but the other
            # duty: ambiguous restart replay, refused.
            with self.assertRaises(ep.TargetRejected) as cm:
                restarted.offer(payload("machine-a", at=NOW - 60,
                                        ready=True), now=NOW)
            self.assertEqual(cm.exception.reason,
                             "ambiguous_same_fence_at")
            # The identical target at the floor re-accepts.
            restarted.offer(payload("machine-b", at=NOW - 60,
                                    ready=True), now=NOW)
            self.assertEqual(restarted.current(now=NOW).duty,
                             "machine-b")
        # Legacy duty-less floor file: read, then upgraded with
        # the duty on the next accepted offer.
        with tempfile.TemporaryDirectory() as td:
            state = Path(td, "floor.json")
            state.write_text(json.dumps(
                {"fence": 7, "at": int(NOW - 60)}))
            store = ep.TargetStore(UPSTREAMS, max_age=3600,
                                   state_path=state,
                                   clock=lambda: NOW)
            store.offer(payload("machine-b", at=NOW - 60,
                                ready=True), now=NOW)
            self.assertEqual(
                json.loads(state.read_text())["duty"], "machine-b")
            restarted = ep.TargetStore(UPSTREAMS, max_age=3600,
                                       state_path=state,
                                       clock=lambda: NOW)
            with self.assertRaises(ep.TargetRejected):
                restarted.offer(payload("machine-a", at=NOW - 60,
                                        ready=True), now=NOW)
        # First target with an unwritable state path: refused,
        # not accepted in memory only.
        with tempfile.TemporaryDirectory() as td:
            store = ep.TargetStore(
                UPSTREAMS, max_age=3600,
                state_path=Path(td, "missing-dir", "floor.json"),
                clock=lambda: NOW)
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(ep.TargetRejected) as cm:
                    store.offer(payload(ready=True), now=NOW)
            self.assertEqual(cm.exception.reason,
                             "floor_persist_failed")
            self.assertIsNone(store.current(now=NOW))

    def test_corrupt_floor_never_silently_reset_on_restart(self):
        for raw in ("{corrupt", json.dumps({"fence": 7, "at": "x"}),
                    json.dumps({"fence": 7, "at": float("inf")}),
                    # Huge-int floor at: finite check overflows --
                    # fail closed, never crash or reset the floor.
                    json.dumps({"fence": 7, "at": 10 ** 400}),
                    json.dumps({"fence": -1, "at": NOW}),
                    json.dumps([7, NOW])):
            with self.subTest(raw=raw), \
                    tempfile.TemporaryDirectory() as td:
                state = Path(td, "floor.json")
                state.write_text(raw)
                err = io.StringIO()
                with contextlib.redirect_stderr(err):
                    store = ep.TargetStore(
                        UPSTREAMS, max_age=3600, state_path=state,
                        clock=lambda: NOW)
                self.assertIn("WARNING", err.getvalue())
                # Neither a legitimate newer target nor the
                # rolled-back replay a reset floor would accept.
                for data in (payload("machine-b", fence=9,
                                     ready=True),
                             payload("machine-a", fence=1,
                                     at=NOW - 600, ready=True)):
                    with self.assertRaises(ep.TargetRejected) as cm:
                        store.offer(data, now=NOW)
                    self.assertEqual(cm.exception.reason,
                                     "floor_state_unreadable")
                self.assertIsNone(store.current(now=NOW))

    def test_floor_persist_failure_target_file_retries(self):
        with tempfile.TemporaryDirectory() as td:
            state = Path(td, "floor.json")
            target_path = Path(td, "entry.json")
            store = ep.TargetStore(UPSTREAMS, max_age=3600,
                                   state_path=state,
                                   clock=lambda: NOW)
            target_file = ep.TargetFile(target_path, store)
            target_path.write_text(json.dumps(
                payload("machine-a", at=NOW - 600, ready=True)))
            self.assertEqual(target_file.refresh(wait=True).duty, "machine-a")
            state.unlink()
            state.mkdir()
            target_path.write_text(json.dumps(
                payload("machine-b", at=NOW - 60, ready=True)))
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(target_file.refresh(wait=True).duty,
                                 "machine-a")
            self.assertEqual(target_file.last_error,
                             "floor_persist_failed")
            state.rmdir()
            # Same target file, no new push: acceptance retries
            # once persistence works again.
            self.assertEqual(target_file.refresh(wait=True).duty, "machine-b")
            self.assertIsNone(target_file.last_error)

    # Final visitor-layer round --------------------------------
    def test_connection_close_and_http10_get_all_chunks_and_cache(self):
        # Real sockets: a Connection: close / HTTP/1.0 visitor
        # used to receive only the FIRST body chunk (the CL
        # branch broke on close_connection, which is already
        # True for such visitors), and a no-Content-Length
        # response was chunked at HTTP/1.0 clients that cannot
        # read chunked coding.  Both must deliver every chunk,
        # and both must complete the cache tee.
        chunks = [b"one-", b"two-", b"three"]
        body = b"".join(chunks)

        def handler(conn, index):
            head = self.read_request(conn)
            path = head.split(b" ")[1]
            if path == b"/cl.css":
                conn.sendall(
                    b"HTTP/1.1 200 OK\r\n"
                    b"Cache-Control: public, max-age=300\r\n"
                    b"Content-Length: " + str(len(body)).encode()
                    + b"\r\n\r\n")
            else:  # close-delimited upstream, no length
                conn.sendall(
                    b"HTTP/1.1 200 OK\r\n"
                    b"Cache-Control: public, max-age=300\r\n"
                    b"Connection: close\r\n\r\n")
            for chunk in chunks:
                conn.sendall(chunk)
                time.sleep(0.05)   # keep chunks separate

        port, hits = self.raw_upstream(handler)
        entry = self.entry_for_port(port)
        entry_port = entry.server_address[1]

        def raw_get(request):
            with socket.create_connection(
                    ("127.0.0.1", entry_port), timeout=5) as sock:
                sock.sendall(request)
                data = b""
                while True:
                    chunk = sock.recv(4096)
                    if not chunk:
                        break
                    data += chunk
            head, _, resp_body = data.partition(b"\r\n\r\n")
            return head, resp_body

        # Content-Length + Connection: close (HTTP/1.1).
        head, resp_body = raw_get(
            b"GET /cl.css HTTP/1.1\r\nHost: x\r\n"
            b"Connection: close\r\n\r\n")
        self.assertIn(b" 200 ", head.split(b"\r\n")[0] + b" ")
        self.assertEqual(resp_body, body)
        self.assertEqual(len(hits), 1)
        # ... and the response entered the cache (tee completed):
        # the next visitor is a fresh hit, upstream untouched.
        head, resp_body = raw_get(
            b"GET /cl.css HTTP/1.1\r\nHost: x\r\n"
            b"Connection: close\r\n\r\n")
        self.assertEqual(resp_body, body)
        self.assertEqual(len(hits), 1, "CL/close response not cached")

        # No Content-Length + HTTP/1.0: close-delimited raw
        # body, NO chunked framing, connection closes.
        head, resp_body = raw_get(
            b"GET /close.css HTTP/1.0\r\nHost: x\r\n\r\n")
        self.assertNotIn(b"transfer-encoding", head.lower())
        self.assertIn(b"connection: close", head.lower())
        self.assertEqual(resp_body, body)
        self.assertEqual(len(hits), 2)
        head, resp_body = raw_get(
            b"GET /close.css HTTP/1.1\r\nHost: x\r\n"
            b"Connection: close\r\n\r\n")
        self.assertEqual(resp_body, body)
        self.assertEqual(len(hits), 2,
                         "close-delimited response not cached")

        # HTTP/1.0 keep-alive still gets close-delimited (there
        # is no other framing for a length-less body), with an
        # explicit Connection: close and a clean EOF.
        head, resp_body = raw_get(
            b"GET /close2.css HTTP/1.0\r\nHost: x\r\n"
            b"Connection: keep-alive\r\n\r\n")
        self.assertNotIn(b"transfer-encoding", head.lower())
        self.assertIn(b"connection: close", head.lower())
        self.assertEqual(resp_body, body)

    def test_multi_vary_fields_merged_not_cross_language(self):
        clock = [1000.0]
        # Second Vary field nominates Accept-Language: reading
        # only the first Vary (Accept-Encoding, keyable) used to
        # admit this into a language-blind cache.
        transport = FakeTransport([
            (200, ep.HeaderList([
                ("Vary", "Accept-Encoding"),
                ("Vary", "Accept-Language"),
                ("Cache-Control", "public, max-age=300")]),
             [b"english"]),
            (200, ep.HeaderList([
                ("Vary", "Accept-Encoding"),
                ("Vary", "Accept-Language"),
                ("Cache-Control", "public, max-age=300")]),
             [b"francais"]),
        ])
        proxy = self.fake_proxy(transport, clock)
        self.assertEqual(proxy.handle(
            "GET", "/app.css",
            {"Accept-Language": "en"}).read_all(), b"english")
        self.assertEqual(proxy.handle(
            "GET", "/app.css",
            {"Accept-Language": "fr"}).read_all(), b"francais")
        self.assertEqual(len(transport.contacted), 2)
        # Vary: Accept-Encoding alone IS keyable and caches per
        # encoding variant.
        transport2 = FakeTransport([
            (200, {"Vary": "Accept-Encoding",
                   "Cache-Control": "public, max-age=300"},
             [b"gzip-body"]),
            (200, {"Vary": "Accept-Encoding",
                   "Cache-Control": "public, max-age=300"},
             [b"identity-body"]),
        ])
        proxy2 = self.fake_proxy(transport2, clock)
        proxy2.handle("GET", "/app.css",
                      {"Accept-Encoding": "gzip"}).read_all()
        self.assertEqual(proxy2.handle(
            "GET", "/app.css",
            {"Accept-Encoding": "gzip"}).read_all(), b"gzip-body")
        self.assertEqual(proxy2.handle(
            "GET", "/app.css",
            {"Accept-Encoding": "identity"}).read_all(),
            b"identity-body")
        self.assertEqual(len(transport2.contacted), 2)

    def test_request_no_store_not_stored_no_cache_revalidates(self):
        clock = [1000.0]
        transport = FakeTransport([
            (200, {}, [b"one"]),
            (200, {}, [b"two"]),
            (200, {}, [b"three"]),
        ])
        proxy = self.fake_proxy(transport, clock)
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"one")
        # Request no-cache (in a SECOND Cache-Control field):
        # revalidate upstream instead of a fresh hit.
        resp = proxy.handle("GET", "/app.css", ep.HeaderList([
            ("Cache-Control", "max-stale=5"),
            ("Cache-Control", "no-cache")]))
        self.assertEqual(resp.read_all(), b"two")
        self.assertEqual(len(transport.contacted), 2)
        # The revalidated copy is what fresh hits serve now.
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"two")
        self.assertEqual(len(transport.contacted), 2)
        # Request no-store: bypasses the fresh hit, is answered
        # no-store, and is NOT stored over the cached copy.
        resp = proxy.handle("GET", "/app.css",
                            {"Cache-Control": "no-store"})
        self.assertEqual(resp.read_all(), b"three")
        self.assertEqual(resp.headers["Cache-Control"], "no-store")
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"two")
        self.assertEqual(len(transport.contacted), 3)
        # A no-store prime leaves nothing to serve stale either.
        transport2 = FakeTransport([
            (200, {}, [b"secret-css"]),
            ep.UpstreamError("refused", sent=False),
        ])
        proxy2 = self.fake_proxy(transport2, clock)
        proxy2.handle("GET", "/app.css",
                      {"Cache-Control": "no-store"}).read_all()
        clock[0] += 301
        self.assertEqual(proxy2.handle("GET", "/app.css", {}).status,
                         503)

    def test_delta_seconds_and_age_capped_no_overflow(self):
        huge = "9" * 500
        self.assertEqual(ep._parse_delta_seconds(huge),
                         ep.MAX_DELTA_SECONDS)
        self.assertEqual(ep.MAX_DELTA_SECONDS, 2 ** 31)
        self.assertEqual(
            ep.cache_control_for(
                "GET", "/app.css", 200, {},
                {"Cache-Control": f"public, max-age={huge}"}),
            f"public, max-age={ep.MAX_DELTA_SECONDS}")
        clock = [1000.0]
        # Huge max-age: finite freshness (capped), not permanent
        # and no OverflowError from float(lifetime).
        transport = FakeTransport([
            (200, {"Cache-Control":
                   f"public, max-age={huge}, "
                   f"stale-if-error={huge}"}, [b"css"]),
            ep.UpstreamError("refused", sent=False),
        ])
        proxy = self.fake_proxy(transport, clock)
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"css")
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"css")   # fresh hit
        clock[0] += ep.MAX_DELTA_SECONDS + 1
        resp = proxy.handle("GET", "/app.css", {})
        # Past the capped lifetime: stale (inside the capped
        # stale window), never still fresh.
        self.assertEqual(resp.read_all(), b"css")
        self.assertIn("Warning", resp.headers)
        # Huge Age ages the response out entirely (it used to
        # overflow, or read as age 0 past the int-string limit).
        clock[0] = 1000.0
        transport2 = FakeTransport([
            (200, {"Cache-Control":
                   "public, max-age=100, stale-if-error=60",
                   "Age": huge}, [b"old-css"]),
            ep.UpstreamError("refused", sent=False),
        ])
        proxy2 = self.fake_proxy(transport2, clock)
        proxy2.handle("GET", "/app.css", {}).read_all()
        self.assertEqual(proxy2.handle("GET", "/app.css", {}).status,
                         503)

    def test_fresh_static_hit_yields_to_legacy_trial_and_promotes(self):
        # Purely static traffic must still promote a legacy
        # pending successor: a fresh cache hit used to skip the
        # trial forever, so the old duty could never retire.
        store = ep.TargetStore(UPSTREAMS, max_age=3600,
                               clock=lambda: NOW)
        store.offer(payload("machine-a", at=NOW - 600), now=NOW)
        clock = [1000.0]
        transport = FakeTransport([
            (200, {}, [b"old-css"]),          # prime from old duty
            (503, {}, [b"starting"]),         # trial: not ready
            (200, {}, [b"old-css-2"]),        # fallback to old
            (200, {}, [b"new-css"]),          # trial: ready
        ])
        proxy = make_proxy(store, transport, retries=0,
                           clock=lambda: clock[0],
                           wall_clock=lambda: NOW, trial_interval=1.0)
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"old-css")
        store.offer(payload("machine-b", at=NOW - 60), now=NOW)
        # Fresh hit yields to the due trial; trial fails, the
        # same visitor falls back to the old duty.
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"old-css-2")
        self.assertEqual(store.current(now=NOW).duty, "machine-a")
        self.assertEqual(transport.contacted,
                         ["machine-a", "machine-b", "machine-a"])
        # Throttled: the fresh hit serves, pending untouched.
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"old-css-2")
        self.assertEqual(len(transport.contacted), 3)
        # Throttle elapsed, still fresh: static traffic trials
        # again and promotes.
        clock[0] += 2
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"new-css")
        self.assertEqual(store.current(now=NOW).duty, "machine-b")
        self.assertEqual(transport.contacted,
                         ["machine-a", "machine-b", "machine-a",
                          "machine-b"])
        # ready:false (prewarming) is never trialled, fresh hit
        # or not: the cache serves and pending stays untouched.
        store2 = ep.TargetStore(UPSTREAMS, max_age=3600,
                                clock=lambda: NOW)
        store2.offer(payload("machine-a", at=NOW - 600), now=NOW)
        transport2 = FakeTransport([(200, {}, [b"old-css"])])
        proxy2 = make_proxy(store2, transport2, retries=0,
                            clock=lambda: clock[0],
                            wall_clock=lambda: NOW)
        proxy2.handle("GET", "/app.css", {}).read_all()
        store2.offer(payload("machine-b", at=NOW - 60, ready=False),
                     now=NOW)
        clock[0] += 10
        self.assertEqual(proxy2.handle("GET", "/app.css", {})
                         .read_all(), b"old-css")
        self.assertEqual(transport2.contacted, ["machine-a"])
        self.assertEqual(store2.current(now=NOW).duty, "machine-a")

    def test_nginx_cache_key_static_wiring_and_path_prefix(self):
        # No nginx binary in this environment: string assertions
        # on the generated template (noted in the report).
        nginx = ep.render_nginx(UPSTREAMS, "www.example.com")
        key_line = ('proxy_cache_key "$scheme|$host|$request_uri|'
                    '$http_accept_encoding";')
        # Both locations: Host + Accept-Encoding in the key,
        # aligned with the core (host, path, accept-encoding).
        self.assertEqual(nginx.count(key_line), 2)
        static = nginx.split("location ~*", 1)[1]
        for directive in (
                "proxy_http_version 1.1;",
                'proxy_set_header Connection "";',
                "proxy_set_header X-Forwarded-For "
                "$proxy_add_x_forwarded_for;",
                "proxy_set_header X-Forwarded-Proto $scheme;",
                "proxy_connect_timeout 5s;",
                "proxy_read_timeout 120s;",
                "proxy_next_upstream_timeout 5s;"):
            self.assertIn(directive, static)
        # base_url path prefix: refused at generation, never
        # silently dropped from proxy_pass.
        prefixed = {"machine-a": "https://a.example.org/prefix"}
        with self.assertRaises(ValueError):
            ep.render_nginx(prefixed, "www.example.com")
        with tempfile.TemporaryDirectory() as td:
            out = Path(td, "entry")
            with self.assertRaises(SystemExit):
                ep.generate_entry_configs(out, prefixed,
                                          "www.example.com")
            self.assertFalse(out.exists(),
                             "refused generation wrote files")
        # A root base_url (with trailing slash) still renders.
        self.assertIn("proxy_pass https://duty;",
                      ep.render_nginx(
                          {"machine-a": "https://a.example.org/"},
                          "www.example.com"))

    def test_connection_nominated_headers_stripped_both_ways(self):
        captured = []

        def transport(target, method, path, headers, body):
            captured.append(ep.HeaderList(headers))
            return 200, ep.HeaderList([
                ("Connection", "X-Resp-Secret"),
                ("X-Resp-Secret", "upstream-only"),
                ("X-Public", "yes"),
                ("Cache-Control", "public, max-age=300"),
            ]), iter([b"css"])

        clock = [1000.0]
        proxy = self.fake_proxy(transport, clock)
        resp = proxy.handle("GET", "/app.css", ep.HeaderList([
            ("Host", "www.example.com"),
            ("Connection", "X-Req-Secret, close"),
            ("Connection", "X-Also-Secret"),
            ("X-Req-Secret", "visitor-only"),
            ("X-Also-Secret", "visitor-only-2"),
            ("X-Public", "yes"),
        ]))
        self.assertEqual(resp.read_all(), b"css")
        # Request direction: nominated fields never reach duty.
        sent = captured[0]
        self.assertNotIn("X-Req-Secret", sent)
        self.assertNotIn("X-Also-Secret", sent)
        self.assertNotIn("Connection", sent)
        self.assertEqual(sent["X-Public"], "yes")
        # Response direction: nominated fields never reach the
        # visitor...
        self.assertNotIn("X-Resp-Secret", resp.headers)
        self.assertNotIn("Connection", resp.headers)
        self.assertEqual(resp.headers["X-Public"], "yes")
        # ... nor the cached copy served to the next visitor.
        fresh = proxy.handle("GET", "/app.css",
                             {"Host": "www.example.com"})
        self.assertEqual(fresh.read_all(), b"css")
        self.assertNotIn("X-Resp-Secret", fresh.headers)
        self.assertEqual(len(captured), 1)

    def test_duplicate_lifetime_directives_take_strictest(self):
        # Repeated lifetime directives: smallest wins, never the
        # last -- in parsing, in the emitted header, and in the
        # stale decision (stale-if-error=0 is not overturned by
        # a later =3600, either order; nginx口径).
        for cc in ("public, max-age=300, max-age=10, "
                   "stale-if-error=3600, stale-if-error=0",
                   "public, max-age=10, max-age=300, "
                   "stale-if-error=0, stale-if-error=3600"):
            d = ep.parse_cache_control({"Cache-Control": cc})
            self.assertEqual(d["max-age"], "10", cc)
            self.assertEqual(d["stale-if-error"], "0", cc)
            emitted = ep.cache_control_for(
                "GET", "/app.css", 200, {}, {"Cache-Control": cc})
            self.assertEqual(emitted.count("max-age="), 1, emitted)
            self.assertIn("max-age=10", emitted)
            self.assertEqual(
                emitted.count("stale-if-error="), 1, emitted)
            self.assertIn("stale-if-error=0", emitted)
        # Across separate fields too, s-maxage included.
        d = ep.parse_cache_control(ep.HeaderList([
            ("Cache-Control", "s-maxage=900, max-age=900"),
            ("Cache-Control", "s-maxage=5, max-age=7")]))
        self.assertEqual((d["s-maxage"], d["max-age"]), ("5", "7"))
        # Behaviour: stale-if-error=0 duplicated with =3600
        # never serves stale, whichever order upstream sent.
        for cc in ("public, max-age=0, stale-if-error=0, "
                   "stale-if-error=3600",
                   "public, max-age=0, stale-if-error=3600, "
                   "stale-if-error=0"):
            clock = [1000.0]
            transport = FakeTransport([
                (200, {"Cache-Control": cc}, [b"css"]),
                ep.UpstreamError("refused", sent=False),
            ])
            proxy = self.fake_proxy(transport, clock)
            self.assertEqual(proxy.handle("GET", "/app.css", {})
                             .read_all(), b"css")
            self.assertEqual(
                proxy.handle("GET", "/app.css", {}).status, 503, cc)
        # Behaviour: max-age duplicate takes min -- the copy is
        # NOT fresh for the larger value.
        clock = [1000.0]
        transport = FakeTransport([
            (200, {"Cache-Control":
                   "public, max-age=300, max-age=0, "
                   "stale-if-error=60"}, [b"one"]),
            (200, {"Cache-Control": "public, max-age=300"},
             [b"two"]),
        ])
        proxy = self.fake_proxy(transport, clock)
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"one")
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"two")
        self.assertEqual(len(transport.contacted), 2)

    def test_duplicate_age_takes_maximum(self):
        # Repeated Age: largest wins (fields and comma-combined),
        # in the freshness maths and in the emitted header.
        self.assertEqual(ep._age_seconds(ep.HeaderList(
            [("Age", "0"), ("Age", "1000")])), 1000)
        self.assertEqual(ep._age_seconds({"Age": "1000, 0"}), 1000)
        self.assertEqual(ep._age_seconds({"Age": "bogus"}), None)
        for age_headers in ([("Age", "0"), ("Age", "1000")],
                            [("Age", "0, 1000")]):
            clock = [1000.0]
            transport = FakeTransport([
                (200, ep.HeaderList(
                    [("Cache-Control",
                      "public, max-age=100, stale-if-error=60")]
                    + age_headers), [b"old-css"]),
                ep.UpstreamError("refused", sent=False),
            ])
            proxy = self.fake_proxy(transport, clock)
            resp = proxy.handle("GET", "/app.css", {})
            self.assertEqual(resp.read_all(), b"old-css")
            # Emitted Age is the single strictest value.
            self.assertEqual(resp.headers.get_all("Age"), ["1000"])
            # Aged out by the max Age: nothing stale to serve.
            self.assertEqual(
                proxy.handle("GET", "/app.css", {}).status, 503)

    def test_illegal_connection_token_and_proxy_connection(self):
        # An illegal Connection nomination ("bad token", "x:y")
        # must not crash stripping (the Worker form's
        # Headers.delete throws on such names -- filtered there
        # too), valid nominations still strip, and
        # Proxy-Connection is stripped both ways like Connection.
        captured = []

        def transport(target, method, path, headers, body):
            captured.append(ep.HeaderList(headers))
            return 200, ep.HeaderList([
                ("Connection", "bad token, X-Resp-Secret, x:y"),
                ("Proxy-Connection", "keep-alive"),
                ("X-Resp-Secret", "upstream-only"),
                ("X-Public", "yes"),
            ]), iter([b"css"])

        clock = [1000.0]
        proxy = self.fake_proxy(transport, clock)
        resp = proxy.handle("GET", "/app.css", ep.HeaderList([
            ("Host", "www.example.com"),
            ("Connection", "bad token, X-Req-Secret"),
            ("Proxy-Connection", "X-Proxy-Secret"),
            ("X-Req-Secret", "visitor-only"),
            ("X-Proxy-Secret", "visitor-only-2"),
            ("X-Public", "yes"),
        ]))
        self.assertEqual(resp.read_all(), b"css")
        sent = captured[0]
        self.assertNotIn("X-Req-Secret", sent)
        self.assertNotIn("X-Proxy-Secret", sent)
        self.assertNotIn("Connection", sent)
        self.assertNotIn("Proxy-Connection", sent)
        self.assertEqual(sent["X-Public"], "yes")
        self.assertNotIn("X-Resp-Secret", resp.headers)
        self.assertNotIn("Connection", resp.headers)
        self.assertNotIn("Proxy-Connection", resp.headers)
        self.assertEqual(resp.headers["X-Public"], "yes")

    def test_pragma_no_cache_revalidates_like_request_no_cache(self):
        # Pragma: no-cache (HTTP/1.0 spelling, mapped the same
        # in the nginx template) bypasses the fresh hit.
        clock = [1000.0]
        transport = FakeTransport([
            (200, {}, [b"one"]),
            (200, {}, [b"two"]),
        ])
        proxy = self.fake_proxy(transport, clock)
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"one")
        self.assertEqual(proxy.handle(
            "GET", "/app.css", {"Pragma": "no-cache"})
            .read_all(), b"two")
        self.assertEqual(len(transport.contacted), 2)


    def test_connection_nominated_cache_headers_not_a_grant(self):
        # M2: Connection-nominated Cache-Control/Age/Date/Expires
        # are hop-by-hop for this hop only -- read from the
        # stripped headers, never resurrected as a grant.
        # Set-Cookie/Vary stay judged on the original (stricter).
        clock = [1000.0]
        # Dynamic: nominated CC grant -> no-store, nominated Age
        # not re-emitted, and nothing enters the stale cache.
        transport = FakeTransport([
            (200, ep.HeaderList([
                ("Connection", "Cache-Control, Age"),
                ("Cache-Control",
                 "public, max-age=300, stale-if-error=3600"),
                ("Age", "5")]), [b"dyn"]),
            ep.UpstreamError("refused", sent=False),
        ])
        proxy = self.fake_proxy(transport, clock)
        resp = proxy.handle("GET", "/api", {})
        self.assertEqual(resp.read_all(), b"dyn")
        self.assertEqual(resp.headers["Cache-Control"], "no-store")
        self.assertNotIn("Age", resp.headers)
        clock[0] += 10
        self.assertEqual(proxy.handle("GET", "/api", {}).status, 503)
        # Static: nominated CC treated as absent -> synthesised
        # public grant, and the copy caches like a clean static.
        clock = [1000.0]
        transport = FakeTransport([
            (200, ep.HeaderList([
                ("Connection", "Cache-Control"),
                ("Cache-Control", "private, max-age=0")]),
             [b"css"]),
        ])
        proxy = self.fake_proxy(transport, clock)
        resp = proxy.handle("GET", "/app.css", {})
        self.assertEqual(resp.read_all(), b"css")
        self.assertEqual(resp.headers["Cache-Control"],
                         "public, max-age=300, stale-if-error=3600")
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"css")
        self.assertEqual(len(transport.contacted), 1)
        # Nominated Set-Cookie (original, stricter): no static
        # grant and never cached, though the cookie itself is
        # stripped from the visitor response.
        clock = [1000.0]
        transport = FakeTransport([
            (200, ep.HeaderList([
                ("Connection", "Set-Cookie"),
                ("Set-Cookie", "session=secret")]), [b"one"]),
            (200, ep.HeaderList([
                ("Connection", "Set-Cookie"),
                ("Set-Cookie", "session=secret")]), [b"two"]),
        ])
        proxy = self.fake_proxy(transport, clock)
        resp = proxy.handle("GET", "/app.css", {})
        self.assertEqual(resp.read_all(), b"one")
        self.assertEqual(resp.headers["Cache-Control"], "no-store")
        self.assertNotIn("Set-Cookie", resp.headers)
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"two")
        self.assertEqual(len(transport.contacted), 2)
        # Nominated Vary (original, stricter): unkeyable, never
        # cached, even though Vary is stripped downstream.
        clock = [1000.0]
        transport = FakeTransport([
            (200, ep.HeaderList([
                ("Connection", "Vary"),
                ("Vary", "Accept-Language"),
                ("Cache-Control", "public, max-age=300")]),
             [b"en"]),
            (200, ep.HeaderList([
                ("Connection", "Vary"),
                ("Vary", "Accept-Language"),
                ("Cache-Control", "public, max-age=300")]),
             [b"fr"]),
        ])
        proxy = self.fake_proxy(transport, clock)
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"en")
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"fr")
        self.assertEqual(len(transport.contacted), 2)
        # Nominated Age/Date/Expires must not set the stored
        # lifetime: huge Age + ancient Date + far Expires would
        # age/extend this explicit-stale copy out of existence;
        # stripped, it stores and serves stale inside its window.
        clock = [1000.0]
        transport = FakeTransport([
            (200, ep.HeaderList([
                ("Connection", "Age, Date, Expires"),
                ("Cache-Control", "public, stale-if-error=60"),
                ("Age", "999999"),
                ("Date", email.utils.formatdate(NOW - 100000, usegmt=True)),
                ("Expires", email.utils.formatdate(NOW + 100000, usegmt=True))]),
             [b"api2"]),
            ep.UpstreamError("refused", sent=False),
        ])
        proxy = self.fake_proxy(transport, clock)
        resp = proxy.handle("GET", "/api2", {})
        self.assertEqual(resp.read_all(), b"api2")
        self.assertNotIn("Age", resp.headers)
        clock[0] += 10
        resp = proxy.handle("GET", "/api2", {})
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.read_all(), b"api2")
        self.assertIn("Warning", resp.headers)

    def test_request_no_store_refused_stale_max_age_zero_fresh(self):
        # M3: request no-store must not eat a stale copy;
        # no-cache / max-age=0 keep the stale-if-error exception
        # but bypass the fresh hit.
        clock = [1000.0]
        transport = FakeTransport([
            (200, {}, [b"one"]),
            (200, {}, [b"two"]),
            ep.UpstreamError("refused", sent=False),
            ep.UpstreamError("refused", sent=False),
            ep.UpstreamError("refused", sent=False),
        ])
        proxy = self.fake_proxy(transport, clock)
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"one")
        # max-age=0 bypasses the fresh hit and revalidates.
        resp = proxy.handle("GET", "/app.css",
                            {"Cache-Control": "max-age=0"})
        self.assertEqual(resp.read_all(), b"two")
        self.assertEqual(len(transport.contacted), 2)
        clock[0] += 301        # fresh expired, stale window open
        # no-store: refused stale even though a copy exists.
        resp = proxy.handle("GET", "/app.css",
                            {"Cache-Control": "no-store"})
        self.assertEqual(resp.status, 503)
        self.assertEqual(resp.headers["Cache-Control"], "no-store")
        # no-cache exception: revalidation failed, stale serves.
        resp = proxy.handle("GET", "/app.css",
                            {"Cache-Control": "no-cache"})
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.read_all(), b"two")
        self.assertIn("Warning", resp.headers)
        # max-age=0 likewise keeps the stale exception.
        resp = proxy.handle("GET", "/app.css",
                            {"Cache-Control": "max-age=00"})
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.read_all(), b"two")



    def test_expires_anti_cache_cap_and_pragma_core(self):
        # Expired/invalid Expires and response Pragma: no-cache
        # are anti-cache: no-store whatever Cache-Control says,
        # and never stored (not even for stale-if-error).  A
        # still-valid Expires caps the grant at Expires-Date.
        # HTTP-date is IMF-fixdate ending in GMT; the default
        # formatdate "-0000" zone is an email date, not an
        # HTTP-date, and the strict parser refuses it.
        fmt = lambda ts: email.utils.formatdate(ts, usegmt=True)
        for resp in (
                {"Cache-Control": "public, max-age=300",
                 "Date": fmt(NOW), "Expires": fmt(NOW - 10)},
                {"Cache-Control": "public, max-age=300",
                 "Expires": "0"},
                {"Cache-Control": "public, max-age=300",
                 "Expires": "garbage"},
                {"Cache-Control": "public, max-age=300",
                 "Pragma": "no-cache"},
                {"Expires": fmt(NOW - 10)},
                {"Pragma": "no-cache"}):
            self.assertEqual(
                ep.cache_control_for("GET", "/app.css", 200, {},
                                     resp, wall_now=NOW),
                "no-store", resp)
        # Unexpired: max-age/s-maxage capped at Expires-Date,
        # stale-if-error (explicit exception) untouched.
        self.assertEqual(
            ep.cache_control_for(
                "GET", "/api", 200, {},
                {"Cache-Control": "public, max-age=300, "
                                  "s-maxage=900, stale-if-error=60",
                 "Date": fmt(NOW), "Expires": fmt(NOW + 10)},
                wall_now=NOW),
            "public, max-age=10, s-maxage=10, stale-if-error=60")
        # Old Date: cap is also bounded by time actually left.
        self.assertEqual(
            ep.cache_control_for(
                "GET", "/api", 200, {},
                {"Cache-Control": "public, max-age=300",
                 "Date": fmt(NOW - 100), "Expires": fmt(NOW + 10)},
                wall_now=NOW),
            "public, max-age=10")
        # Synthesised static grant capped the same way.
        self.assertEqual(
            ep.cache_control_for(
                "GET", "/app.css", 200, {},
                {"Date": fmt(NOW), "Expires": fmt(NOW + 10)},
                wall_now=NOW),
            "public, max-age=10, stale-if-error=3600")
        self.assertEqual(
            ep.cache_control_for(
                "GET", "/app.css", 200, {},
                {"Date": fmt(NOW), "Expires": fmt(NOW + 10000)},
                wall_now=NOW),
            "public, max-age=300, stale-if-error=3600")
        # Nominated Expires/Pragma are this-hop-only: absent.
        for nominated, value in (("Expires", fmt(NOW - 10)),
                                 ("Pragma", "no-cache")):
            headers = ep.HeaderList([
                ("Connection", nominated),
                ("Cache-Control", "public, max-age=300"),
                (nominated, value)])
            self.assertEqual(
                ep.cache_control_for("GET", "/api", 200, {},
                                     headers, wall_now=NOW),
                "public, max-age=300", nominated)
        # Behaviour: expired Expires / Pragma copies never store.
        for resp_headers in (
                {"Cache-Control": "public, max-age=300, "
                                  "stale-if-error=3600",
                 "Date": fmt(NOW), "Expires": fmt(NOW - 10)},
                {"Cache-Control": "public, max-age=300, "
                                  "stale-if-error=3600",
                 "Pragma": "no-cache"}):
            clock = [1000.0]
            transport = FakeTransport([
                (200, resp_headers, [b"one"]),
                (200, resp_headers, [b"two"]),
                ep.UpstreamError("refused", sent=False),
            ])
            proxy = self.fake_proxy(transport, clock)
            resp = proxy.handle("GET", "/app.css", {})
            self.assertEqual(resp.headers["Cache-Control"],
                             "no-store")
            self.assertEqual(resp.read_all(), b"one")
            self.assertEqual(proxy.handle("GET", "/app.css", {})
                             .read_all(), b"two")
            self.assertEqual(
                proxy.handle("GET", "/app.css", {}).status, 503)
        # Behaviour: capped freshness expires at Expires, then
        # the explicit stale window (not fresh) serves.
        clock = [1000.0]
        transport = FakeTransport([
            (200, {"Cache-Control": "public, max-age=300, "
                                    "stale-if-error=60",
                   "Date": fmt(NOW), "Expires": fmt(NOW + 10)},
             [b"css"]),
            ep.UpstreamError("refused", sent=False),
        ])
        proxy = self.fake_proxy(transport, clock)
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"css")
        clock[0] += 11
        resp = proxy.handle("GET", "/app.css", {})
        self.assertEqual(len(transport.contacted), 2)
        self.assertIn("Warning", resp.headers)
        self.assertEqual(resp.read_all(), b"css")

    def test_nominated_or_unkeyable_vary_no_grant_core(self):
        # Nominated Set-Cookie/Vary (stripped downstream) or an
        # unkeyable Vary beside a grant: forced no-store, never
        # stored.  Keyable Vary: Accept-Encoding and a visible
        # Set-Cookie keep the existing passthrough (guard
        # header travels with the grant).
        grant = {"Cache-Control": "public, max-age=300"}
        for resp in (
                ep.HeaderList([("Connection", "Set-Cookie"),
                               ("Set-Cookie", "s=secret"),
                               ("Cache-Control",
                                "public, max-age=300")]),
                ep.HeaderList([("Proxy-Connection", "Vary"),
                               ("Vary", "Accept-Encoding"),
                               ("Cache-Control",
                                "public, max-age=300")]),
                {"Vary": "Accept-Language", **grant},
                {"Vary": "*", **grant},
                {"Vary": "Accept-Language"},
                ep.HeaderList([("Connection", "Vary"),
                               ("Vary", "Accept-Encoding")])):
            self.assertEqual(
                ep.cache_control_for("GET", "/app.css", 200, {},
                                     resp, wall_now=NOW),
                "no-store", list(resp) if isinstance(
                    resp, ep.HeaderList) else resp)
        self.assertEqual(
            ep.cache_control_for(
                "GET", "/app.css", 200, {},
                {"Vary": "Accept-Encoding", **grant},
                wall_now=NOW),
            "public, max-age=300")
        self.assertEqual(
            ep.cache_control_for(
                "GET", "/api", 200, {},
                {"Set-Cookie": "s=1", **grant}, wall_now=NOW),
            "public, max-age=300")
        # No grant issued (must-revalidate alone): passthrough.
        self.assertEqual(
            ep.cache_control_for(
                "GET", "/api", 200, {},
                ep.HeaderList([("Connection", "Set-Cookie"),
                               ("Set-Cookie", "s=secret"),
                               ("Cache-Control",
                                "must-revalidate")]),
                wall_now=NOW),
            "must-revalidate")
        # Behaviour: nominated Vary copy is no-store + unstored.
        clock = [1000.0]
        nominated = ep.HeaderList([
            ("Connection", "Vary"), ("Vary", "Accept-Encoding"),
            ("Cache-Control", "public, max-age=300, "
                              "stale-if-error=60")])
        transport = FakeTransport([
            (200, nominated, [b"one"]),
            (200, nominated, [b"two"]),
            ep.UpstreamError("refused", sent=False),
        ])
        proxy = self.fake_proxy(transport, clock)
        resp = proxy.handle("GET", "/app.css", {})
        self.assertEqual(resp.headers["Cache-Control"], "no-store")
        self.assertNotIn("Vary", resp.headers)
        self.assertEqual(resp.read_all(), b"one")
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"two")
        self.assertEqual(proxy.handle("GET", "/app.css", {}).status,
                         503)

    def test_upstream_101_attempt_failure_never_grant_core(self):
        # Any upstream 101 is an attempt failure (visitor
        # upgrades are refused 501 before upstream): GET/HEAD
        # retry, trial falls back without promoting, writes are
        # never replayed, and no cache grant is issued from it.
        clock = [1000.0]
        transport = FakeTransport([
            (101, {"Cache-Control": "public, max-age=300",
                   "Upgrade": "websocket"}, [b""]),
            (200, {}, [b"ok"]),
        ])
        proxy = self.fake_proxy(transport, clock, retries=2)
        resp = proxy.handle("GET", "/", {})
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.read_all(), b"ok")
        self.assertEqual(len(transport.contacted), 2)
        # Retries exhausted: degraded no-store, never the 101.
        transport = FakeTransport([(101, {}, [b""])] * 3)
        proxy = self.fake_proxy(transport, clock, retries=2)
        resp = proxy.handle("GET", "/", {})
        self.assertEqual(resp.status, 503)
        self.assertEqual(resp.headers["Cache-Control"], "no-store")
        self.assertEqual(len(transport.contacted), 3)
        # Write: counts as sent, never replayed.
        transport = FakeTransport([(101, {}, [b""]),
                                   (200, {}, [b"must-not-reach"])])
        proxy = self.fake_proxy(transport, clock, retries=2)
        resp = proxy.handle("POST", "/submit", {}, b"data")
        self.assertEqual(resp.status, 503)
        self.assertEqual(len(transport.contacted), 1)
        # Trial: a 101 from the pending successor falls back to
        # the old duty and does not promote it.
        store = ep.TargetStore(UPSTREAMS, max_age=3600,
                               clock=lambda: NOW)
        store.offer(payload("machine-a", at=NOW - 600), now=NOW)
        store.offer(payload("machine-b", at=NOW - 60), now=NOW)
        transport = FakeTransport([(101, {}, [b""]),
                                   (200, {}, [b"old-duty"])])
        proxy = make_proxy(store, transport,
                           clock=lambda: clock[0],
                           wall_clock=lambda: NOW)
        resp = proxy.handle("GET", "/", {})
        self.assertEqual(resp.read_all(), b"old-duty")
        self.assertEqual(transport.contacted,
                         ["machine-b", "machine-a"])
        self.assertEqual(store.current(now=NOW).duty, "machine-a")
        # Stale copy beats a 101-ing duty after retries.
        clock = [1000.0]
        transport = FakeTransport(
            [(200, {}, [b"css"])] + [(101, {}, [b""])] * 3)
        proxy = self.fake_proxy(transport, clock, retries=2)
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"css")
        clock[0] += 301
        resp = proxy.handle("GET", "/app.css", {})
        self.assertEqual(resp.status, 200)
        self.assertIn("Warning", resp.headers)
        self.assertEqual(resp.read_all(), b"css")

    def test_target_file_future_target_stamp_not_consumed(self):
        # future_target does not consume the stamp: the next
        # refresh retries, and once the clock advances into the
        # skew window the SAME unrewritten file is accepted.
        clock = [NOW]
        store = ep.TargetStore(UPSTREAMS, max_age=3600,
                               clock=lambda: clock[0])
        with tempfile.TemporaryDirectory() as td:
            path = Path(td, "entry.json")
            path.write_text(json.dumps(
                payload("machine-a", at=NOW + 3600, ready=True)))
            tf = ep.TargetFile(path, store)
            self.assertIsNone(tf.refresh(wait=True))
            self.assertEqual(tf.last_error, "future_target")
            self.assertIsNone(tf.refresh(wait=True))   # retried, still future
            self.assertEqual(tf.last_error, "future_target")
            clock[0] = NOW + 3400             # at - now = 200 <= skew
            accepted = tf.refresh(wait=True)           # same file, no rewrite
            self.assertIsNotNone(accepted)
            self.assertEqual(accepted.duty, "machine-a")
            self.assertIsNone(tf.last_error)

    def test_templates_anti_cache_and_proxy_connection(self):
        # nginx/Caddy have no binaries in this environment:
        # string assertions + regex simulation of the generated
        # map/matcher patterns (noted in the report).
        import re
        nginx = ep.render_nginx(UPSTREAMS, "www.example.com")
        caddy = ep.render_caddy(UPSTREAMS, "www.example.com")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")

        def nginx_map_pattern(name):
            lines = nginx.splitlines()
            i = [j for j, l in enumerate(lines)
                 if name + " {" in l][0]
            return lines[i + 1].strip()[2:-3]

        # Proxy-Connection nominations join every conn判定.
        self.assertEqual(
            nginx.count('"$upstream_http_connection,'
                        '$upstream_http_proxy_connection"'), 3)
        conn = re.compile(
            nginx_map_pattern("$entry_conn_set_cookie_vary"), re.I)
        for value, hit in [("keep-alive", False),
                           ("Set-Cookie", True),
                           ("close, Vary", True),
                           ("x-vary", False)]:
            self.assertEqual(bool(conn.search(value)), hit, value)
        vary = re.compile(
            nginx_map_pattern("$entry_vary_unkeyable"), re.I)
        for value, hit in [("Accept-Encoding", False),
                           ("Accept-Encoding, Accept-Language",
                            True),
                           ("*", True),
                           ("accept-encoding2", True),
                           ("", False)]:
            self.assertEqual(bool(vary.search(value)), hit, value)
        # Anti-cache guard: defined, in both CC map keys, and
        # in proxy_no_cache in both locations (never stored).
        self.assertIn("$entry_anti_cache", nginx)
        self.assertIn(':$entry_anti_cache"', nginx)
        self.assertEqual(nginx.count(
            "$entry_anti_cache $entry_conn_cache_headers;"), 1)
        self.assertEqual(nginx.count(
            "$entry_dup_header $entry_anti_cache"), 1)
        self.assertIn("map $upstream_http_expires "
                      "$entry_has_expires", nginx)
        self.assertIn("map $upstream_http_pragma "
                      "$entry_resp_pragma_no_cache", nginx)
        # Caddy: anti-cache intercepts in both branches, each
        # before that branch's @upstream_cc passthrough.
        for matcher in ("@expires header Expires *",
                        "@pragma_no_cache header_regexp Pragma",
                        "@conn_anti header_regexp Connection",
                        "@proxy_conn_anti header_regexp "
                        "Proxy-Connection",
                        "@vary_any header Vary *"):
            self.assertEqual(caddy.count(matcher), 2, matcher)
        first_upstream = caddy.index(
            "@upstream_cc header_regexp Cache-Control [^\\s,]")
        second_upstream = caddy.index(
            "@upstream_cc header_regexp Cache-Control [^\\s,]",
            first_upstream + 1)
        self.assertLess(
            caddy.index("@expires header Expires *"),
            first_upstream)
        self.assertLess(
            caddy.index("@expires header Expires *",
                        first_upstream),
            second_upstream)
        self.assertIn("strict", caddy)
        # Worker template: forwarded headers, Expires/anti
        # helpers, 101 only for a requested upgrade.
        self.assertIn('fwdHeaders.set("x-forwarded-host", '
                      'url.host)', worker)
        self.assertIn('fwdHeaders.set("x-forwarded-proto"', worker)
        self.assertIn("function expiresCapSeconds", worker)
        self.assertIn("function antiGrantHeaders", worker)
        self.assertIn('if (request.headers.get("upgrade"))',
                      worker)

    def test_strict_http_date_expires_and_date_core(self):
        # M1: only the three RFC 9110 HTTP-date formats parse.
        # A loose parser honouring ISO/US-numeric/email dates
        # would turn an invalid Expires (already expired) into
        # a future grant; an invalid Date is anti-cache too.
        fmt = lambda ts: email.utils.formatdate(ts, usegmt=True)
        # All three formats, Expires 600s after Date, cap a
        # max-age=900 grant at 600.
        for expires in (fmt(NOW + 600),
                        "Friday, 15-Jan-27 08:10:00 GMT",
                        "Fri Jan 15 08:10:00 2027"):
            self.assertEqual(
                ep.cache_control_for(
                    "GET", "/api", 200, {},
                    {"Cache-Control": "public, max-age=900",
                     "Date": fmt(NOW), "Expires": expires},
                    wall_now=NOW),
                "public, max-age=600", expires)
        invalid = (
            "2027-01-01", "01/01/2027", "Jan 15 2027",
            fmt(NOW + 600).replace("GMT", "-0000"),
            fmt(NOW + 600).replace("GMT", "+0000"),
            "Fri, 5 Jan 2027 08:10:00 GMT",      # 1-digit day
            "Fri, 15 Jan 27 08:10:00 GMT",       # 2-digit year
            "Fri, 32 Jan 2027 08:10:00 GMT",     # no such day
            "Fri, 29 Feb 2027 08:10:00 GMT",     # non-leap year
            "Fri, 15 Jan 2027 25:10:00 GMT",     # no such hour
            "Fri,  15 Jan 2027 08:10:00 GMT",    # double space
            "15 Jan 2027 08:10:00 GMT")          # no weekday
        for bad in invalid:
            self.assertEqual(
                ep.cache_control_for(
                    "GET", "/app.css", 200, {},
                    {"Cache-Control": "public, max-age=300",
                     "Date": fmt(NOW), "Expires": bad},
                    wall_now=NOW),
                "no-store", bad)
            self.assertEqual(
                ep.cache_control_for(
                    "GET", "/app.css", 200, {},
                    {"Cache-Control": "public, max-age=300",
                     "Date": bad, "Expires": fmt(NOW + 600)},
                    wall_now=NOW),
                "no-store", bad)
            self.assertEqual(
                ep.cache_control_for(
                    "GET", "/app.css", 200, {},
                    {"Cache-Control": "public, max-age=300",
                     "Date": bad},
                    wall_now=NOW),
                "no-store", bad)
        # RFC 850 two-digit year: 94 is 1994 (past, anti),
        # never 2094.
        self.assertEqual(
            ep.cache_control_for(
                "GET", "/api", 200, {},
                {"Cache-Control": "public, max-age=300",
                 "Expires": "Sunday, 06-Nov-94 08:49:37 GMT"},
                wall_now=NOW),
            "no-store")
        # Behaviour: an ISO-Date copy is no-store, never
        # stored, never served stale.
        clock = [1000.0]
        resp_headers = {"Cache-Control":
                        "public, max-age=300, stale-if-error=60",
                        "Date": "2027-01-01"}
        transport = FakeTransport([
            (200, resp_headers, [b"one"]),
            (200, resp_headers, [b"two"]),
            ep.UpstreamError("refused", sent=False)])
        proxy = self.fake_proxy(transport, clock)
        resp = proxy.handle("GET", "/app.css", {})
        self.assertEqual(resp.headers["Cache-Control"], "no-store")
        self.assertEqual(resp.read_all(), b"one")
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"two")
        self.assertEqual(proxy.handle("GET", "/app.css", {}).status,
                         503)

    def test_anti_grant_expires_and_swr_core(self):
        # M2: a still-valid Expires or stale-while-revalidate
        # is a grant too.  Beside a nominated Set-Cookie/Vary
        # (or unkeyable Vary) it must not travel without its
        # guard header: no-store, core and Worker alike.
        fmt = lambda ts: email.utils.formatdate(ts, usegmt=True)
        nominated_cookie = ep.HeaderList([
            ("Connection", "Set-Cookie"),
            ("Set-Cookie", "s=secret"),
            ("Cache-Control", "must-revalidate"),
            ("Date", fmt(NOW)), ("Expires", fmt(NOW + 600))])
        nominated_vary_swr = ep.HeaderList([
            ("Proxy-Connection", "Vary"),
            ("Vary", "Accept-Encoding"),
            ("Cache-Control", "stale-while-revalidate=600")])
        for resp in (nominated_cookie, nominated_vary_swr,
                     {"Vary": "Accept-Language",
                      "Cache-Control":
                      "stale-while-revalidate=600"},
                     {"Vary": "Accept-Language",
                      "Date": fmt(NOW),
                      "Expires": fmt(NOW + 600)},
                     ep.HeaderList([
                         ("Connection", "Set-Cookie"),
                         ("Set-Cookie", "s=secret"),
                         ("Date", fmt(NOW)),
                         ("Expires", fmt(NOW + 600))])):
            self.assertEqual(
                ep.cache_control_for("GET", "/api", 200, {}, resp,
                                     wall_now=NOW),
                "no-store", list(resp))
        # No grant spelled: SWR=0 + must-revalidate passes
        # through unchanged, as do a valid Expires / SWR with
        # no nomination (the guard travels with the grant).
        self.assertEqual(
            ep.cache_control_for(
                "GET", "/api", 200, {},
                ep.HeaderList([
                    ("Connection", "Set-Cookie"),
                    ("Set-Cookie", "s=secret"),
                    ("Cache-Control",
                     "must-revalidate, "
                     "stale-while-revalidate=0")]),
                wall_now=NOW),
            "must-revalidate, stale-while-revalidate=0")
        self.assertEqual(
            ep.cache_control_for(
                "GET", "/api", 200, {},
                {"Cache-Control": "must-revalidate",
                 "Date": fmt(NOW), "Expires": fmt(NOW + 600)},
                wall_now=NOW),
            "must-revalidate")
        self.assertEqual(
            ep.cache_control_for(
                "GET", "/api", 200, {},
                {"Cache-Control": "stale-while-revalidate=600"},
                wall_now=NOW),
            "stale-while-revalidate=600")
        # Behaviour: nominated-SWR copy is never stored.
        clock = [1000.0]
        transport = FakeTransport([
            (200, nominated_vary_swr, [b"one"]),
            (200, nominated_vary_swr, [b"two"]),
            ep.UpstreamError("refused", sent=False)])
        proxy = self.fake_proxy(transport, clock)
        resp = proxy.handle("GET", "/app.css", {})
        self.assertEqual(resp.headers["Cache-Control"], "no-store")
        self.assertEqual(resp.read_all(), b"one")
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"two")
        self.assertEqual(proxy.handle("GET", "/app.css", {}).status,
                         503)

    def test_static_synth_grant_status_200_only_core(self):
        # M3 (core): the synthesised static grant is status
        # 200 only; other static statuses without an upstream
        # Cache-Control get no-store, and an explicit upstream
        # Cache-Control still passes through unchanged.
        for status in (201, 204, 206, 301, 302, 304):
            self.assertEqual(
                ep.cache_control_for("GET", "/app.css", status,
                                     {}, {}, wall_now=NOW),
                "no-store", status)
            self.assertEqual(
                ep.cache_control_for(
                    "GET", "/app.css", status, {},
                    {"Cache-Control": "public, max-age=60"},
                    wall_now=NOW),
                "public, max-age=60", status)
        self.assertEqual(
            ep.cache_control_for("GET", "/app.css", 200, {}, {},
                                 wall_now=NOW),
            "public, max-age=300, stale-if-error=3600")
        # Behaviour: a static 301 is no-store and uncached.
        clock = [1000.0]
        transport = FakeTransport([
            (301, {"Location": "/elsewhere.css"}, [b""]),
            (301, {"Location": "/elsewhere.css"}, [b""])])
        proxy = self.fake_proxy(transport, clock)
        for _ in range(2):
            resp = proxy.handle("GET", "/app.css", {})
            self.assertEqual(resp.status, 301)
            self.assertEqual(resp.headers["Cache-Control"],
                             "no-store")
            resp.read_all()
        self.assertEqual(len(transport.contacted), 2)

    def test_forwarded_spoof_core(self):
        # M4 (core): visitor Forwarded is deleted, XFP is
        # overwritten, XFH/XFF are only what the entry saw.
        clock = [1000.0]
        sent_headers = []
        def transport(target, method, path, headers, body):
            sent_headers.append(headers)
            return 200, {}, iter([b"ok"])
        # Explicit https (TLS terminator in front): the
        # visitor's http copy is overwritten with https.
        # The default is http -- see the identity test and
        # TestVisitorBoundedEntry.
        proxy = self.fake_proxy(transport, clock,
                                forwarded_proto="https")
        resp = proxy.handle(
            "GET", "/", {"Host": "www.example.com",
                         "Forwarded":
                         "for=1.2.3.4;host=evil;proto=http",
                         "X-Forwarded-Proto": "http",
                         "X-Forwarded-Host": "evil.example",
                         "X-Forwarded-For": "1.2.3.4"},
            client_ip="5.6.7.8")
        self.assertEqual(resp.read_all(), b"ok")
        sent = sent_headers[-1]
        self.assertNotIn("Forwarded", sent)
        self.assertEqual(sent["X-Forwarded-Proto"], "https")
        self.assertEqual(sent["X-Forwarded-Host"],
                         "www.example.com")
        self.assertEqual(sent["X-Forwarded-For"],
                         "1.2.3.4, 5.6.7.8")
        # No Host / no client IP known: the visitor's copies
        # are dropped, not forwarded as if verified.
        resp = proxy.handle(
            "GET", "/", {"Forwarded": "for=1.2.3.4",
                         "X-Forwarded-Proto": "http",
                         "X-Forwarded-Host": "evil.example",
                         "X-Forwarded-For": "1.2.3.4"})
        self.assertEqual(resp.read_all(), b"ok")
        sent = sent_headers[-1]
        self.assertNotIn("Forwarded", sent)
        self.assertNotIn("X-Forwarded-Host", sent)
        self.assertNotIn("X-Forwarded-For", sent)
        self.assertEqual(sent["X-Forwarded-Proto"], "https")

    def test_pending_clock_backwards_retained(self):
        # M5: a pending that merely looks future-dated (local
        # clock stepped back) is retained and returned again
        # once the clock recovers; only true expiry drops it.
        store = ep.TargetStore(UPSTREAMS, max_age=7200,
                               clock=lambda: NOW)
        store.offer(payload("machine-a", at=NOW - 3600,
                            ready=True), now=NOW)
        store.offer(payload("machine-b", at=NOW - 60), now=NOW)
        self.assertEqual(store.pending(now=NOW).duty, "machine-b")
        # Clock back 30m: pending looks 1740s in the future --
        # not returned (never trialled on a suspect clock)...
        self.assertIsNone(store.pending(now=NOW - 1800))
        # ...but retained: recovered clock sees it again.
        self.assertEqual(store.pending(now=NOW).duty, "machine-b")
        # Trial after recovery promotes it; during the
        # back-step visitors kept landing on the old duty and
        # the pending machine was never contacted.
        wall = [NOW - 1800]
        transport = FakeTransport([(200, {}, [b"old"]),
                                   (200, {}, [b"new"])])
        proxy = ep.EntryProxy(
            lambda force: store.current(now=wall[0]), transport,
            pending_source=lambda force: store.pending(now=wall[0]),
            promote=lambda t: store.promote(t, now=wall[0]),
            clock=lambda: 1000.0, wall_clock=lambda: wall[0],
            sleep=lambda _s: None, retries=0)
        self.assertEqual(proxy.handle("GET", "/", {}).read_all(),
                         b"old")
        self.assertEqual(transport.contacted, ["machine-a"])
        wall[0] = NOW
        self.assertEqual(proxy.handle("GET", "/", {}).read_all(),
                         b"new")
        self.assertEqual(transport.contacted,
                         ["machine-a", "machine-b"])
        self.assertEqual(store.current(now=NOW).duty, "machine-b")
        # True expiry still drops: older than max-age is gone
        # for good, even if the clock later steps back.
        store2 = ep.TargetStore(UPSTREAMS, max_age=3600,
                                clock=lambda: NOW)
        store2.offer(payload("machine-a", at=NOW - 600), now=NOW)
        store2.offer(payload("machine-b", at=NOW - 60), now=NOW)
        self.assertIsNone(store2.pending(now=NOW + 3601))
        self.assertIsNone(store2.pending(now=NOW))

    def test_templates_static_200_forwarded_nginx_stale_cap(self):
        # M3/M4/M6 templates.  nginx/Caddy have no binaries in
        # this environment: string assertions on the generated
        # templates (the Worker form is executed under node in
        # TestWorkerTemplateExecution).
        nginx = ep.render_nginx(UPSTREAMS, "www.example.com")
        caddy = ep.render_caddy(UPSTREAMS, "www.example.com")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        # M3: synthesised static grant is status-200 only in
        # nginx (status map in the static_cc key) and Caddy
        # (@status_200 handle_response, else no-store).
        self.assertIn("map $status $entry_status_200", nginx)
        self.assertIn(":$entry_status_200\"", nginx)
        self.assertIn('"0:0:0:1:0:0:0:0:0:0:0:1" '
                      '"public, max-age=300, stale-if-error=3600"',
                      nginx)
        self.assertIn("@status_200 status 200", caddy)
        static_branch = caddy.split("handle @static_cacheable",
                                    1)[1]
        self.assertLess(static_branch.index("@status_200"),
                        static_branch.index(
                            'header Cache-Control '
                            '"public, max-age=300, '
                            'stale-if-error=3600"'))
        self.assertIn('header Cache-Control "no-store"',
                      static_branch.split("@status_200", 1)[1])
        # M4: Forwarded deleted in every form; nginx clears
        # and hides Proxy-Connection; Worker sets XFF from
        # cf-connecting-ip; nominated-header template
        # limitation stated in both templates.
        self.assertEqual(nginx.count(
            'proxy_set_header Forwarded "";'), 2)
        self.assertEqual(nginx.count(
            'proxy_set_header Proxy-Connection "";'), 2)
        self.assertEqual(nginx.count(
            "proxy_hide_header Proxy-Connection;"), 2)
        self.assertEqual(caddy.count("            header_up -Forwarded\n"), 6)
        self.assertEqual(caddy.count(
            "            header_up -Proxy-Connection\n"), 6)
        # Worker deletes Forwarded + the identity family by
        # normalised name over every field present (mixed
        # "-"/"_" spellings included), then sets XFF.
        self.assertIn('"forwarded",', worker)
        self.assertIn('name.toLowerCase().replaceAll("_", "-")',
                      worker)
        self.assertIn('request.headers.get("cf-connecting-ip")',
                      worker)
        self.assertIn('fwdHeaders.set("x-forwarded-for", cfIp)',
                      worker)
        for text in (nginx, caddy):
            self.assertIn("TEMPLATE LIMITATION", text)
            self.assertIn("ARBITRARY", text)
        # M1/M2 Worker: strict HTTP-date parser, no loose
        # Date.parse anywhere; anti-grant Expires/SWR guard.
        self.assertIn("function parseHttpDateMs", worker)
        self.assertNotIn("Date.parse(", worker)
        self.assertIn('antiGrant && expires.state === "ok"',
                      worker)
        self.assertIn('ccSeconds(d, "stale-while-revalidate")',
                      worker)
        # M6: nginx stale hard cap is the required store-time
        # purge; without it the template states plainly there
        # is NO hard cap (inactive is access-based), and a
        # stale copy is not re-issued a fresh stale window.
        self.assertIn("find /var/cache/entry-proxy -type f "
                      "-mmin +65 -delete", nginx)
        self.assertIn("NO hard stale-age cap", nginx)
        self.assertIn("time since last ACCESS", nginx)
        self.assertIn("WITHOUT that", nginx)
        self.assertIn('"max-age=0, must-revalidate"', nginx)
        self.assertNotIn('"public, max-age=0, '
                         'stale-if-error=3600"', nginx)

    def test_identity_header_family_deleted_all_forms(self):
        # Visitor identity-header family: deleted in all four
        # forms (core/nginx/Caddy/Worker), delete-only口径 --
        # no X-Real-IP synthesised from the observed IP.  The
        # Worker reads cf-connecting-ip for X-Forwarded-For,
        # then deletes the original field with the rest.
        # nginx/Caddy have no binaries in this environment:
        # string assertions on the generated templates (the
        # Worker form is executed under node below).
        identity = ("X-Real-IP", "X-Client-IP", "Client-IP",
                    "CF-Connecting-IP",
                    "True-Client-IP", "Fastly-Client-IP",
                    "X-Forwarded-Port", "X-Forwarded-Ssl",
                    "X-Forwarded-Server", "X-Forwarded-Scheme",
                    "X-Forwarded-Protocol",
                    "X-Original-Host", "X-Original-URL")
        self.assertEqual(ep.IDENTITY_HEADERS, identity)
        # Underscore AND mixed "-"/"_" spellings fold into the
        # same CGI variable as the hyphen form: every
        # separator combination deleted too, including the
        # non-canonical X-Forwarded-For/-Host/-Proto spellings
        # that would collide with the values the entry sets.
        def spellings(name):
            parts = name.split("-")
            out = []
            for mask in range(1 << (len(parts) - 1)):
                text = parts[0]
                for i, part in enumerate(parts[1:]):
                    text += ("_" if mask >> i & 1 else "-") + part
                out.append(text)
            return out
        underscore = tuple(h.replace("-", "_") for h in identity) \
            + ("X_Forwarded_For", "X_Forwarded_Host",
               "X_Forwarded_Proto")
        mixed = tuple(
            s for h in identity for s in spellings(h)
            if s not in identity and s not in underscore) \
            + tuple(
                s for h in ("X-Forwarded-For", "X-Forwarded-Host",
                            "X-Forwarded-Proto")
                for s in spellings(h)
                if s != h and s not in underscore)
        self.assertIn("X-Real_IP", mixed)
        self.assertIn("X_Real-IP", mixed)
        self.assertIn("X-Forwarded_For", mixed)
        clock = [1000.0]
        sent_headers = []
        def transport(target, method, path, headers, body):
            sent_headers.append(headers)
            return 200, {}, iter([b"ok"])
        proxy = self.fake_proxy(transport, clock)
        req = {"Host": "www.example.com",
               "Forwarded": "for=1.2.3.4;host=evil"}
        req.update({h: "203.0.113.9" for h in identity})
        req.update({h: "203.0.113.9" for h in underscore})
        req.update({h: "203.0.113.9" for h in mixed})
        resp = proxy.handle("GET", "/", req, client_ip="5.6.7.8")
        self.assertEqual(resp.read_all(), b"ok")
        sent = sent_headers[-1]
        for h in identity + underscore + mixed:
            self.assertNotIn(h, sent, h)
        self.assertEqual(sent["X-Forwarded-For"], "5.6.7.8")
        # Default scheme is http (plain-HTTP core server);
        # https is explicit opt-in only.
        self.assertEqual(sent["X-Forwarded-Proto"], "http")
        nginx = ep.render_nginx(UPSTREAMS, "www.example.com")
        caddy = ep.render_caddy(UPSTREAMS, "www.example.com")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        for h in identity:
            self.assertEqual(
                nginx.count(f'proxy_set_header {h} "";'), 2, h)
            self.assertEqual(
                caddy.count(f"            header_up -{h}\n"), 6, h)
            self.assertIn(f'"{h.lower()}"', worker, h)
        # nginx refuses any field containing "_" outright
        # (underscore and mixed spellings alike); Caddy
        # enumerates EVERY "-"/"_" combination by exact name
        # in every branch; the Worker deletes by normalised
        # name over every field present (executed under node
        # below with mixed spellings).
        self.assertIn("underscores_in_headers off;", nginx)
        for h in underscore + mixed:
            self.assertEqual(
                caddy.count(f"            header_up -{h}\n"), 6, h)
        self.assertIn("for (const name of [...fwdHeaders.keys()])",
                      worker)
        self.assertIn('name.toLowerCase().replaceAll("_", "-")',
                      worker)
        self.assertIn("fwdHeaders.delete(name)", worker)
        # cf-connecting-ip is read for XFF before the delete
        # loop removes the original field.
        self.assertLess(
            worker.index('request.headers.get("cf-connecting-ip")'),
            worker.index("fwdHeaders.delete(name)"))

    def test_anti_grant_last_modified_heuristic_core(self):
        # Nominated Set-Cookie/Vary (guard stripped downstream)
        # or unkeyable Vary + Last-Modified + no explicit
        # max-age: a downstream cache could invent heuristic
        # freshness from Last-Modified, even beside
        # must-revalidate.  no-store, core and Worker alike.
        fmt = lambda ts: email.utils.formatdate(ts, usegmt=True)
        lm = fmt(NOW - 86400)
        nominated = ep.HeaderList([
            ("Connection", "Set-Cookie"),
            ("Set-Cookie", "s=secret"),
            ("Cache-Control", "must-revalidate"),
            ("Last-Modified", lm)])
        for resp in (nominated,
                     {"Vary": "Accept-Language",
                      "Cache-Control":
                      "stale-while-revalidate=0",
                      "Last-Modified": lm},
                     {"Vary": "Accept-Language",
                      "Cache-Control": "s-maxage=0",
                      "Last-Modified": lm},
                     {"Vary": "Accept-Language",
                      "Last-Modified": lm}):
            self.assertEqual(
                ep.cache_control_for("GET", "/api", 200, {}, resp,
                                     wall_now=NOW),
                "no-store", list(resp))
        # Explicit max-age (even 0) disables heuristic
        # freshness: passthrough.  No Last-Modified, no
        # anti-grant guard, or a nominated (stripped)
        # Last-Modified likewise keep the passthrough.
        self.assertEqual(
            ep.cache_control_for(
                "GET", "/api", 200, {},
                ep.HeaderList([
                    ("Connection", "Set-Cookie"),
                    ("Set-Cookie", "s=secret"),
                    ("Cache-Control",
                     "must-revalidate, max-age=0"),
                    ("Last-Modified", lm)]),
                wall_now=NOW),
            "must-revalidate, max-age=0")
        self.assertEqual(
            ep.cache_control_for(
                "GET", "/api", 200, {},
                {"Cache-Control": "must-revalidate",
                 "Last-Modified": lm}, wall_now=NOW),
            "must-revalidate")
        self.assertEqual(
            ep.cache_control_for(
                "GET", "/api", 200, {},
                ep.HeaderList([
                    ("Connection", "Set-Cookie, Last-Modified"),
                    ("Set-Cookie", "s=secret"),
                    ("Cache-Control", "must-revalidate"),
                    ("Last-Modified", lm)]),
                wall_now=NOW),
            "must-revalidate")
        # Behaviour: heuristic-grant copy is no-store, unstored.
        clock = [1000.0]
        transport = FakeTransport([
            (200, nominated, [b"one"]),
            (200, nominated, [b"two"]),
            ep.UpstreamError("refused", sent=False)])
        proxy = self.fake_proxy(transport, clock)
        resp = proxy.handle("GET", "/app.css", {})
        self.assertEqual(resp.headers["Cache-Control"], "no-store")
        self.assertEqual(resp.read_all(), b"one")
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"two")
        self.assertEqual(proxy.handle("GET", "/app.css", {}).status,
                         503)
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        self.assertIn("const heuristicGrant = antiGrant", worker)
        self.assertIn('headers.has("last-modified")', worker)
        self.assertIn("|| heuristicGrant)", worker)

    def test_nginx_stale_token_boundaries(self):
        # Explicit-stale / must-revalidate / stale=0 maps align
        # with the core token parser: whole-token boundaries,
        # spaces around "=", quoted values, leading zeros.
        # No nginx binary here: regex simulation of the
        # generated map patterns (PCRE subset == Python re).
        import re
        nginx = ep.render_nginx(UPSTREAMS, "www.example.com")
        def nginx_map_pattern(name):
            lines = nginx.splitlines()
            i = [j for j, l in enumerate(lines)
                 if name + " {" in l][0]
            return lines[i + 1].strip()[2:-3]
        must = re.compile(
            nginx_map_pattern("$entry_cc_must_revalidate"), re.I)
        explicit = re.compile(
            nginx_map_pattern("$entry_cc_explicit_stale"), re.I)
        zero = re.compile(
            nginx_map_pattern("$entry_cc_stale_zero"), re.I)
        for value, hit in [
                ("must-revalidate", True),
                ("public, must-revalidate", True),
                ("public,must-revalidate , max-age=1", True),
                ("must-revalidate=1", True),
                ("proxy-revalidate", True),
                ("x-must-revalidate", False),
                ("must-revalidatefoo", False),
                ("public, max-age=1", False)]:
            self.assertEqual(bool(must.search(value)), hit, value)
        for value, hit in [
                ("stale-if-error=60", True),
                ("stale-if-error = 60", True),
                ('stale-if-error="60"', True),
                ('stale-if-error = "060"', True),
                ("stale-if-error=060", True),
                ("public, stale-if-error = 60 , max-age=1", True),
                ("stale-if-error=0", False),
                ("stale-if-error=00", False),
                ("x-stale-if-error=60", False),
                ("stale-if-errorfoo=60", False),
                ("stale-if-error=60abc", False),
                ("stale-if-error=60 junk", False),
                ('stale-if-error="60"junk', False),
                ("stale-if-error=60;", False),
                ('stale-if-error="60', False)]:
            self.assertEqual(bool(explicit.search(value)), hit,
                             value)
        for value, hit in [
                ("stale-if-error=0", True),
                ("stale-if-error = 0", True),
                ('stale-if-error="00"', True),
                ("stale-if-error=000", True),
                ("public, stale-if-error=0, max-age=1", True),
                ("stale-if-error=60", False),
                ("stale-if-error=060", False),
                ("x-stale-if-error=0", False),
                ("stale-if-error=0abc", False),
                ("stale-if-error=0 junk", False),
                ('stale-if-error="0" junk', False),
                ("stale-if-error=0;", False)]:
            self.assertEqual(bool(zero.search(value)), hit, value)

    def test_nginx_invalid_date_guard_caddy_limitation(self):
        # nginx: invalid Date (not one of the three strict
        # HTTP-date formats / impossible calendar value) folds
        # into $entry_anti_cache: emitted no-store and never
        # stored (proxy_no_cache in both locations).  Caddy:
        # response matchers cannot判定 full validity (RE2, no
        # negation), so only certainly-invalid shapes are
        # intercepted and the limitation is stated in the
        # template.  No nginx/caddy binaries in this
        # environment: map/matcher regex simulation.
        import re
        nginx = ep.render_nginx(UPSTREAMS, "www.example.com")
        caddy = ep.render_caddy(UPSTREAMS, "www.example.com")
        fmt = lambda ts: email.utils.formatdate(ts, usegmt=True)
        lines = nginx.splitlines()
        i = [j for j, l in enumerate(lines)
             if "$entry_date_invalid {" in l][0]
        block = []
        for line in lines[i + 1:]:
            if line.strip() == "}":
                break
            block.append(line.strip())
        # Each map regex is ONE config token (no literal
        # spaces inside the pattern; \x20 spells the space).
        for line in block:
            if line.startswith("~*"):
                self.assertEqual(len(line.split(" ")), 2, line)
        def date_invalid(value):
            for line in block:
                if line.startswith('""'):
                    if value == "":
                        return 0
                elif line.startswith("~*"):
                    pattern = line[2:].rsplit(" 0;", 1)[0]
                    if re.search(pattern, value, re.I):
                        return 0
                elif line.startswith("default"):
                    return 1
            raise AssertionError(block)
        for value in ("", fmt(NOW),
                      "Friday, 15-Jan-27 08:10:00 GMT",
                      "Fri Jan 15 08:10:00 2027",
                      "Fri Jan  5 08:10:00 2027",
                      "Thu, 29 Feb 2024 08:10:00 GMT",
                      "Tue, 29 Feb 2000 08:10:00 GMT",
                      "Fri Feb 29 08:10:00 2024",
                      "Fri, 30 Apr 2027 08:10:00 GMT"):
            self.assertEqual(date_invalid(value), 0, value)
        for value in ("2027-01-01", "01/01/2027", "0",
                      "Fri, 32 Jan 2027 08:10:00 GMT",
                      "Fri, 31 Feb 2027 08:10:00 GMT",
                      "Mon, 29 Feb 2027 08:10:00 GMT",
                      "Thu, 29 Feb 1900 08:10:00 GMT",
                      "Fri Feb 29 08:10:00 2027",
                      "Fri, 31 Apr 2027 08:10:00 GMT",
                      "Fri, 15 Jan 2027 25:10:00 GMT",
                      "Fri, 15 Jan 27 08:10:00 GMT",
                      "15 Jan 2027 08:10:00 GMT",
                      fmt(NOW).replace(", ", ",\t"),
                      fmt(NOW) + ", " + fmt(NOW)):
            self.assertEqual(date_invalid(value), 1, value)
        # Strict口径 beyond core: RFC 850 29 Feb refused.
        self.assertEqual(
            date_invalid("Friday, 29-Feb-24 08:10:00 GMT"), 1)
        self.assertIn(
            ':$entry_date_invalid:$entry_has_trailer'
            ':$entry_is_sse"', nginx)
        self.assertIn("$entry_anti_cache $entry_conn_cache_headers;",
                      nginx)
        self.assertIn("$entry_dup_header $entry_anti_cache", nginx)
        # Caddy partial guard + stated limitation.
        self.assertEqual(
            caddy.count("@bad_date_shape header_regexp Date"), 2)
        self.assertEqual(
            caddy.count("handle_response @bad_date_shape"), 2)
        self.assertIn("TEMPLATE LIMITATION (invalid Date)", caddy)
        shape = re.compile(r"^([^A-Za-z]|$)")
        for value, hit in [("2027-01-01", True), ("0", True),
                           ("", True), (fmt(NOW), False),
                           ("Fri Jan 15 08:10:00 2027", False)]:
            self.assertEqual(bool(shape.search(value)), hit, value)
        first_upstream = caddy.index(
            "@upstream_cc header_regexp Cache-Control [^\\s,]")
        second_upstream = caddy.index(
            "@upstream_cc header_regexp Cache-Control [^\\s,]",
            first_upstream + 1)
        self.assertLess(caddy.index("@bad_date_shape"),
                        first_upstream)
        self.assertLess(
            caddy.index("@bad_date_shape", first_upstream),
            second_upstream)

    def test_cache_key_duplicate_ae_host_variant_poisoning(self):
        # Duplicate Accept-Encoding fields merge + normalise
        # into one key; duplicate Host refuses the cache
        # (key None).  A variant fetched under "gzip"+"br" two
        # fields must never serve a gzip-only visitor, and a
        # duplicated-Host variant must never poison the
        # single-Host entry.
        clock = [1000.0]
        transport = FakeTransport([(200, {}, [b"gzip-br"]),
                                   (200, {}, [b"gzip-only"]),
                                   (200, {}, [b"br-gzip"])])
        proxy = self.fake_proxy(transport, clock)
        dup_ae = ep.HeaderList([
            ("Host", "EXAMPLE.com"),
            ("Accept-Encoding", "GZIP"),
            ("Accept-Encoding", "br, gzip")])
        self.assertEqual(
            proxy._cache_key("/app.css", dup_ae),
            proxy._cache_key("/app.css", {
                "Host": "example.com",
                "Accept-Encoding": "gzip , br"}))
        self.assertEqual(
            proxy._cache_key("/app.css", {
                "Accept-Encoding": "gzip ; q = 1.0, BR"}),
            ("", "/app.css", "gzip;q=1.0,br"))
        self.assertIsNone(proxy._cache_key("/app.css", ep.HeaderList(
            [("Host", "a.example"), ("Host", "b.example")])))
        self.assertIsNone(proxy._cache_key("/app.css", ep.HeaderList(
            [("Host", "a.example"), ("Host", "a.example")])))
        self.assertEqual(proxy.handle("GET", "/app.css", dup_ae)
                         .read_all(), b"gzip-br")
        # gzip-only is a different variant: fetched, not served
        # the gzip+br copy.
        self.assertEqual(proxy.handle(
            "GET", "/app.css",
            {"Host": "example.com", "Accept-Encoding": "gzip"})
            .read_all(), b"gzip-only")
        # Same merged variant, one field, other case/spacing:
        # fresh hit, no backend contact.
        self.assertEqual(proxy.handle(
            "GET", "/app.css",
            {"Host": "example.com",
             "Accept-Encoding": "GZIP , br"}).read_all(),
            b"gzip-br")
        self.assertEqual(len(transport.contacted), 2)
        # Preference order kept: br,gzip is its own key.
        self.assertEqual(proxy.handle(
            "GET", "/app.css",
            {"Host": "example.com",
             "Accept-Encoding": "br,gzip"}).read_all(),
            b"br-gzip")
        # Duplicate Host: never hits, never stores.
        clock = [1000.0]
        transport = FakeTransport([(200, {}, [b"normal"]),
                                   (200, {}, [b"dup-host"])])
        proxy = self.fake_proxy(transport, clock)
        self.assertEqual(proxy.handle(
            "GET", "/app.css", {"Host": "example.com"})
            .read_all(), b"normal")
        self.assertEqual(proxy.handle(
            "GET", "/app.css", ep.HeaderList([
                ("Host", "example.com"),
                ("Host", "evil.example")])).read_all(),
            b"dup-host")
        self.assertEqual(proxy.handle(
            "GET", "/app.css", {"Host": "example.com"})
            .read_all(), b"normal")
        self.assertEqual(len(transport.contacted), 2)

    def test_malformed_junk_after_value_core_no_store_unstored(self):
        # Junk after a lifetime value is malformed in the core
        # too: emitted no-store and never stored, so
        # stale-if-error=0-with-junk cannot be served stale
        # and max-age-with-junk is not a freshness grant.
        # Legal spaces/quotes/leading zeros still parse.
        for cc in ("public, max-age=0, stale-if-error=0 junk",
                   'public, max-age=0, stale-if-error="0" junk',
                   "public, max-age=0, stale-if-error=0;",
                   "public, max-age=300 junk",
                   'public, max-age="300"junk',
                   "public, max-age=300;"):
            self.assertEqual(
                ep.cache_control_for(
                    "GET", "/app.css", 200, {},
                    {"Cache-Control": cc}, wall_now=NOW),
                "no-store", cc)
            clock = [1000.0]
            transport = FakeTransport([
                (200, {"Cache-Control": cc}, [b"one"]),
                ep.UpstreamError("refused", sent=False)])
            proxy = self.fake_proxy(transport, clock)
            resp = proxy.handle("GET", "/app.css", {})
            self.assertEqual(resp.headers["Cache-Control"],
                             "no-store", cc)
            self.assertEqual(resp.read_all(), b"one")
            clock[0] += 10
            self.assertEqual(
                proxy.handle("GET", "/app.css", {}).status,
                503, cc)
        for cc in ('public, max-age = "0300"',
                   "public, max-age=0300, stale-if-error = 060"):
            self.assertEqual(
                ep.cache_control_for(
                    "GET", "/app.css", 200, {},
                    {"Cache-Control": cc}, wall_now=NOW),
                cc, cc)

    def test_empty_cache_control_absent_all_forms(self):
        # Trim-empty Cache-Control (spaces/commas only) counts
        # as absent: static grant, dynamic no-store, never an
        # empty header emitted; the fresh-hit re-issue matches
        # the synthesised grant.  nginx/Caddy have no binaries
        # here: map/matcher regex simulation + string checks
        # (Worker behaviour is executed under node below).
        import re
        for cc in ("", "   ", ", ,"):
            self.assertEqual(
                ep.cache_control_for(
                    "GET", "/app.css", 200, {},
                    {"Cache-Control": cc}, wall_now=NOW),
                "public, max-age=300, stale-if-error=3600", cc)
            self.assertEqual(
                ep.cache_control_for(
                    "GET", "/api", 200, {},
                    {"Cache-Control": cc}, wall_now=NOW),
                "no-store", cc)
        clock = [1000.0]
        transport = FakeTransport([
            (200, {"Cache-Control": "  "}, [b"css"])])
        proxy = self.fake_proxy(transport, clock)
        resp = proxy.handle("GET", "/app.css", {})
        self.assertEqual(resp.read_all(), b"css")
        hit = proxy.handle("GET", "/app.css", {})
        self.assertEqual(hit.read_all(), b"css")
        self.assertIn("max-age=300", hit.headers["Cache-Control"])
        self.assertEqual(len(transport.contacted), 1)
        nginx = ep.render_nginx(UPSTREAMS, "www.example.com")
        caddy = ep.render_caddy(UPSTREAMS, "www.example.com")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        # nginx has-upstream-cc map: trim-empty is absent.
        lines = nginx.splitlines()
        i = [j for j, l in enumerate(lines)
             if "$entry_has_upstream_cc {" in l][0]
        pattern = lines[i + 1].strip()[1:-3]  # strip ~ and " 0;"
        has_cc = re.compile(pattern)
        for value, absent in [("", True), ("   ", True),
                              (", ,", True),
                              ("public", False),
                              ("max-age=0", False)]:
            self.assertEqual(bool(has_cc.search(value)), absent,
                             value)
        # nginx empty-field mitigations + stated limitation:
        # Expires hidden, Date hidden+re-added from the map,
        # blank Cookie/Authorization cleared upstream.
        self.assertEqual(nginx.count("proxy_hide_header Expires;"), 2)
        self.assertEqual(nginx.count("proxy_hide_header Date;"), 2)
        self.assertEqual(
            nginx.count("add_header Date $entry_date_out always;"), 2)
        self.assertEqual(
            nginx.count(
                "proxy_set_header Cookie $entry_cookie_fwd;"), 2)
        self.assertEqual(
            nginx.count("proxy_set_header Authorization "
                        "$entry_authorization_fwd;"), 2)
        self.assertIn("TEMPLATE LIMITATION (empty-valued fields)",
                      nginx)
        self.assertIn("exactly-empty Set-Cookie", nginx)
        self.assertIn("$date_gmt", nginx)
        # Guard maps trip on any non-empty (post-trim) value
        # (has-* maps are ""->0, anything else->1); an
        # exactly-empty/whitespace-only field is trimmed to
        # "" by nginx and cannot trip them -- the stated
        # template limitation asserted above.
        for name in ("$entry_has_cookie",
                     "$entry_has_authorization",
                     "$entry_has_set_cookie"):
            j = [k for k, l in enumerate(lines)
                 if name + " {" in l][0]
            self.assertIn('""', lines[j + 1], name)
            self.assertIn("default 1;", lines[j + 2], name)
        # Caddy @upstream_cc requires a directive character;
        # empty CC falls through and is excluded from copies.
        self.assertEqual(
            caddy.count("@upstream_cc header_regexp "
                        "Cache-Control [^\\s,]"), 2)
        upstream_cc = re.compile(r"[^\s,]")
        for value, present in [("", False), ("   ", False),
                               (", ,", False), ("public", True)]:
            self.assertEqual(bool(upstream_cc.search(value)),
                             present, value)
        # Worker trim-empty check present (behaviour below).
        self.assertIn("const hasUpstreamCc", worker)
        self.assertIn("else if (hasUpstreamCc)", worker)

    def test_write_success_invalidates_variants_and_location(self):
        # Successful write invalidates the target URI (all
        # Accept-Encoding variants) plus same-origin
        # Location/Content-Location; cross-origin Location,
        # error writes and safe methods invalidate nothing.
        clock = [1000.0]
        host = {"Host": "www.example.com"}
        transport = FakeTransport([
            (200, {}, [b"css-gzip-v1"]),      # GET gzip
            (200, {}, [b"css-br-v1"]),        # GET br
            (200, {}, [b"loc-v1"]),           # GET /loc.css
            (200, {}, [b"other-v1"]),         # GET /other.css
            (200, {}, [b"x-v1"]),             # GET /x.css
            (200, {}, [b"written"]),          # POST /app.css
            (200, {}, [b"css-gzip-v2"]),      # GET gzip refetch
            (200, {}, [b"css-br-v2"]),        # GET br refetch
            (201, {"Location": "/loc.css",
                   "Content-Location":
                   "https://www.example.com/other.css"},
             [b"created"]),                   # POST /submit
            (200, {}, [b"loc-v2"]),           # GET /loc.css
            (200, {}, [b"other-v2"]),         # GET /other.css
            (201, {"Location": "https://evil.example/x.css"},
             [b"created"]),                   # POST /submit2
            (500, {}, [b"boom"]),             # POST /app.css err
            (200, {}, [b"opt"]),              # OPTIONS /app.css
        ])
        proxy = self.fake_proxy(transport, clock)
        gzip = dict(host, **{"Accept-Encoding": "gzip"})
        br = dict(host, **{"Accept-Encoding": "br"})
        self.assertEqual(proxy.handle("GET", "/app.css", gzip)
                         .read_all(), b"css-gzip-v1")
        self.assertEqual(proxy.handle("GET", "/app.css", br)
                         .read_all(), b"css-br-v1")
        self.assertEqual(proxy.handle("GET", "/loc.css", host)
                         .read_all(), b"loc-v1")
        self.assertEqual(proxy.handle("GET", "/other.css", host)
                         .read_all(), b"other-v1")
        self.assertEqual(proxy.handle("GET", "/x.css", host)
                         .read_all(), b"x-v1")
        # Fresh hits: no backend contact.
        self.assertEqual(proxy.handle("GET", "/app.css", gzip)
                         .read_all(), b"css-gzip-v1")
        self.assertEqual(len(transport.contacted), 5)
        # Write to the same URI: both variants invalidated.
        self.assertEqual(proxy.handle("POST", "/app.css", host,
                                      b"new").read_all(),
                         b"written")
        self.assertEqual(proxy.handle("GET", "/app.css", gzip)
                         .read_all(), b"css-gzip-v2")
        self.assertEqual(proxy.handle("GET", "/app.css", br)
                         .read_all(), b"css-br-v2")
        # Same-origin Location + Content-Location invalidated.
        self.assertEqual(proxy.handle("POST", "/submit", host,
                                      b"d").status, 201)
        self.assertEqual(proxy.handle("GET", "/loc.css", host)
                         .read_all(), b"loc-v2")
        self.assertEqual(proxy.handle("GET", "/other.css", host)
                         .read_all(), b"other-v2")
        # Cross-origin Location: /x.css copy untouched.
        self.assertEqual(proxy.handle("POST", "/submit2", host,
                                      b"d").status, 201)
        self.assertEqual(proxy.handle("GET", "/x.css", host)
                         .read_all(), b"x-v1")
        # Error write + safe method: no invalidation.
        self.assertEqual(proxy.handle("POST", "/app.css", host,
                                      b"d").status, 500)
        self.assertEqual(proxy.handle("OPTIONS", "/app.css", host)
                         .status, 200)
        before = len(transport.contacted)
        self.assertEqual(proxy.handle("GET", "/app.css", gzip)
                         .read_all(), b"css-gzip-v2")
        self.assertEqual(len(transport.contacted), before)
        # nginx/Caddy templates state their invalidation
        # limits (no purge / no response cache) instead of
        # claiming the core/Worker behaviour.
        nginx = ep.render_nginx(UPSTREAMS, "www.example.com")
        caddy = ep.render_caddy(UPSTREAMS, "www.example.com")
        self.assertIn("TEMPLATE LIMITATION (write invalidation)",
                      nginx)
        self.assertIn("ngx_cache_purge", nginx)
        self.assertIn("Write invalidation: Caddy core has no "
                      "response cache", caddy)

    def test_location_backslash_relative_authority_invalidation(self):
        # Core aligns with the generated Worker's WHATWG
        # ``new URL(candidate, url)``: backslashes fold to
        # "/" in relative/authority/path positions (before
        # any ?/#), so those Location spellings invalidate
        # the stored copy; a query backslash is data and
        # does NOT fold, and an authority spelling naming
        # another host invalidates nothing here.
        host = {"Host": "www.example.com"}
        cases = [
            # (primed URI, Location, invalidates?)
            ("/app.css", r"\app.css", True),
            ("/dir/app.css", r".\app.css", True),
            ("/app.css", r"..\app.css", True),
            ("/dir/a/b.css", r"a\b.css", True),
            ("/app.css", r"\\www.example.com\app.css", True),
            ("/app.css", r"/\www.example.com/app.css", True),
            ("/app.css", r"https:\\www.example.com\app.css",
             True),
            ("/app.css", r"https:/\www.example.com/app.css",
             True),
            ("/app.css", r"//www.example.com\app.css", True),
            ("/app.css", r"\\evil.example\app.css", False),
            # Worker reads /\app.css as authority "app.css"
            # (cross-host): no invalidation of /app.css.
            ("/app.css", r"/\app.css", False),
            # Query backslash is data: /app.css?x=\y is a
            # different URI from the primed ?x=/y copy.
            ("/app.css?x=/y", r"/app.css?x=\y", False),
            ("/app.css?x=/y", "/app.css?x=/y", True),
        ]
        for primed, location, invalidates in cases:
            with self.subTest(location=location):
                clock = [1000.0]
                transport = FakeTransport([
                    (200, {}, [b"v1"]),
                    (201, {"Location": location}, [b"created"]),
                    (200, {}, [b"v2"]),
                ])
                proxy = self.fake_proxy(transport, clock)
                self.assertEqual(
                    proxy.handle("GET", primed, host).read_all(),
                    b"v1")
                self.assertEqual(
                    proxy.handle("POST", "/dir/submit", host,
                                 b"d").status, 201)
                self.assertEqual(
                    proxy.handle("GET", primed, host).read_all(),
                    b"v2" if invalidates else b"v1")
                self.assertEqual(
                    len(transport.contacted),
                    3 if invalidates else 2)
        # The fold itself: query/fragment untouched.
        self.assertEqual(
            ep._fold_location_backslashes(r"/a\b?x=\y#\z"),
            r"/a/b?x=\y#\z")

    def test_inflight_get_blocked_by_invalidation_generation(self):
        # GET in flight (headers + first chunk in, body not
        # yet consumed) while a write to the same URI
        # succeeds: completing the old body afterwards must
        # not re-store the pre-write copy.
        clock = [1000.0]
        host = {"Host": "www.example.com"}
        transport = FakeTransport([
            (200, {}, [b"old", b"-tail"]),   # GET in flight
            (200, {}, [b"written"]),         # POST same URI
            (200, {}, [b"new"]),             # GET refetch
        ])
        proxy = self.fake_proxy(transport, clock)
        slow = proxy.handle("GET", "/app.css", host)
        self.assertEqual(
            proxy.handle("POST", "/app.css", host, b"new")
            .read_all(), b"written")
        # Old body still delivered to its visitor...
        self.assertEqual(slow.read_all(), b"old-tail")
        # ...but never re-entered the cache: next GET refetches
        # and only the new copy is then served fresh.
        self.assertEqual(proxy.handle("GET", "/app.css", host)
                         .read_all(), b"new")
        self.assertEqual(proxy.handle("GET", "/app.css", host)
                         .read_all(), b"new")
        self.assertEqual(len(transport.contacted), 3)

    def test_cache_store_newer_copy_never_overwritten(self):
        # Concurrent completion: an older response (earlier
        # stored_at, or earlier effective origin time after
        # Age deduction) must not overwrite a newer stored
        # copy; a genuinely newer response still replaces it.
        clock = [1000.0]
        proxy = self.fake_proxy(FakeTransport([]), clock)
        key = ("www.example.com", "/app.css", "gzip")

        def entry(body, stored_at, initial_age=0.0):
            return ep._CacheEntry(
                200, ep.HeaderList(
                    [("Cache-Control", "public, max-age=300")]),
                body, stored_at, stored_at + 300,
                stale_until=stored_at + 3900,
                initial_age=initial_age, stale_window=3600,
                browser_fresh_until=stored_at + 300)

        self.assertTrue(proxy._cache_store(
            key, entry(b"new", 100.0)))
        # Slow old response completes afterwards.
        self.assertFalse(proxy._cache_store(
            key, entry(b"old", 90.0)))
        self.assertEqual(proxy._cache_lookup(key).body, b"new")
        # Aged upstream-cache copy arrives later but its
        # effective origin time (110 - 50 = 60) is older.
        self.assertFalse(proxy._cache_store(
            key, entry(b"aged", 110.0, initial_age=50.0)))
        self.assertEqual(proxy._cache_lookup(key).body, b"new")
        # Genuinely newer origin response replaces it.
        self.assertTrue(proxy._cache_store(
            key, entry(b"newer", 120.0)))
        self.assertEqual(proxy._cache_lookup(key).body, b"newer")
        # Generation mismatch (write invalidated in flight)
        # refuses the store outright.
        gen = proxy._cache_generation(key)
        proxy._invalidate_cache_uris(
            {proxy._cache_uri(key)})
        self.assertFalse(proxy._cache_store(
            key, entry(b"pre-write", 130.0), generation=gen))
        self.assertIsNone(proxy._cache_lookup(key))

    def test_strict_lifetime_quotes_malformed_age_garbage_cc(self):
        # Lifetime only ^([0-9]+|"[0-9]+")$: unterminated /
        # trailing / doubled quotes are malformed (no-store,
        # never stored), one closed quoted value is legal.
        # A Cache-Control with no legal directive is malformed
        # too (not passthrough, not absent/static grant); a
        # legal extension directive still passes through.
        for cc in ('public, max-age="300', 'public, max-age=300"',
                   'public, max-age=""300""',
                   "public, stale-if-error=\"0",
                   ";;;", "???", "public junk", "=300",
                   "no-store junk, max-age=300",
                   'foo="unterminated, max-age=300'):
            self.assertEqual(
                ep.cache_control_for(
                    "GET", "/app.css", 200, {},
                    {"Cache-Control": cc}, wall_now=NOW),
                "no-store", cc)
            self.assertTrue(ep._malformed_cache_control(
                {"Cache-Control": cc}), cc)
        for cc in ('public, max-age="300"',
                   'public, max-age=0, stale-if-error="60"',
                   "foo=bar, max-age=300",
                   'private="Set-Cookie", max-age=0'):
            self.assertEqual(
                ep.cache_control_for(
                    "GET", "/app.css", 200, {},
                    {"Cache-Control": cc}, wall_now=NOW),
                cc, cc)
        self.assertEqual(ep._parse_delta_seconds('"300"'), 300)
        self.assertIsNone(ep._parse_delta_seconds('"300'))
        self.assertIsNone(ep._parse_delta_seconds('300"'))
        self.assertIsNone(ep._parse_delta_seconds('""300""'))
        # Malformed Age: no-store, Age stripped, never stored.
        for age in ("abc", "-1", "1.5", '"5"', "0, abc", ""):
            self.assertTrue(
                ep._malformed_age({"Age": age}), age)
            self.assertEqual(
                ep.cache_control_for(
                    "GET", "/app.css", 200, {},
                    {"Cache-Control": "public, max-age=300",
                     "Age": age}, wall_now=NOW),
                "no-store", age)
        clock = [1000.0]
        transport = FakeTransport([
            (200, {"Cache-Control":
                   'public, max-age=0, stale-if-error="60',
                   "Age": "abc"}, [b"bad-v1"]),
            (200, {}, [b"good-v2"]),
            ep.UpstreamError("down", sent=False),
        ])
        proxy = self.fake_proxy(transport, clock)
        resp = proxy.handle("GET", "/app.css", {})
        self.assertEqual(resp.read_all(), b"bad-v1")
        self.assertEqual(resp.headers["Cache-Control"], "no-store")
        self.assertNotIn("Age", resp.headers)
        # Not stored: next GET refetches, and after that copy
        # ages out a failure is degraded, never the bad copy.
        self.assertEqual(proxy.handle("GET", "/app.css", {})
                         .read_all(), b"good-v2")
        clock[0] += 100000
        self.assertEqual(proxy.handle("GET", "/app.css", {}).status,
                         503)

    def test_cache_key_invalidation_shared_normalisation(self):
        # Cache key and invalidation URI share normalisation:
        # unreserved percent-decoding, host trailing dot /
        # userinfo / default port, same host across scheme,
        # multiple Location values split.
        self.assertEqual(ep._normalize_uri("/%61pp.css?x=%7e"),
                         "/app.css?x=~")
        self.assertEqual(ep._normalize_uri("/a%2fb.css"),
                         "/a%2Fb.css")   # reserved stays encoded
        self.assertEqual(
            ep._normalize_hostport("user:pass@WWW.Example.COM.:443"),
            "www.example.com")
        self.assertEqual(ep._normalize_hostport("example.com:80"),
                         "example.com")
        self.assertEqual(ep._normalize_hostport("example.com:8443"),
                         "example.com:8443")
        clock = [1000.0]
        host = {"Host": "www.example.com"}
        transport = FakeTransport([
            (200, {}, [b"app-v1"]),
            (200, {}, [b"loc-v1"]),
            (200, {}, [b"other-v1"]),
            (200, {}, [b"third-v1"]),
            (200, {}, [b"fourth-v1"]),
            (200, {}, [b"written"]),
            (200, {}, [b"app-v2"]),
            (201, ep.HeaderList([
                ("Location",
                 "http://user:pass@www.example.com./%6coc.css, "
                 "https://www.example.com/other.css"),
                ("Content-Location",
                 "/third.css, /fourth.css")]), [b"created"]),
            (200, {}, [b"loc-v2"]),
            (200, {}, [b"other-v2"]),
            (200, {}, [b"third-v2"]),
            (200, {}, [b"fourth-v2"]),
        ])
        proxy = self.fake_proxy(transport, clock)
        # Stored under percent/host-dot spelling...
        self.assertEqual(
            proxy.handle("GET", "/%61pp.css?x=%7e",
                         {"Host": "www.example.com."})
            .read_all(), b"app-v1")
        # ...fresh-hit under the plain spelling.
        self.assertEqual(
            proxy.handle("GET", "/app.css?x=~", host).read_all(),
            b"app-v1")
        self.assertEqual(len(transport.contacted), 1)
        for path in ("/loc.css", "/other.css", "/third.css",
                     "/fourth.css"):
            self.assertTrue(
                proxy.handle("GET", path, host).read_all()
                .endswith(b"-v1"), path)
        # Write under userinfo/trailing-dot host invalidates.
        self.assertEqual(
            proxy.handle("POST", "/app.css?x=~",
                         {"Host": "user@www.example.com."}, b"n")
            .read_all(), b"written")
        self.assertEqual(
            proxy.handle("GET", "/app.css?x=~", host).read_all(),
            b"app-v2")
        # Multiple Location/Content-Location values (comma-
        # combined, cross-scheme, userinfo, trailing dot,
        # percent-encoded) all invalidate.
        self.assertEqual(
            proxy.handle("POST", "/submit", host, b"d").status, 201)
        for path in ("/loc.css", "/other.css", "/third.css",
                     "/fourth.css"):
            self.assertTrue(
                proxy.handle("GET", path, host).read_all()
                .endswith(b"-v2"), path)
        self.assertEqual(len(transport.contacted), 12)

    def test_generation_eviction_epoch_blocks_old_capture(self):
        # Capture generation 0, write bumps it, then thousands
        # of unrelated invalidations evict the entry back to
        # absent==0: the epoch bump on eviction must still
        # refuse the pre-write store.  A fresh capture after
        # the eviction stores normally.
        clock = [1000.0]
        proxy = self.fake_proxy(FakeTransport([]), clock)
        key = ("www.example.com", "/app.css", "")

        def entry(body, stored_at):
            return ep._CacheEntry(
                200, ep.HeaderList(
                    [("Cache-Control", "public, max-age=300")]),
                body, stored_at, stored_at + 300,
                stale_until=stored_at + 3900, stale_window=3600,
                browser_fresh_until=stored_at + 300)

        captured = proxy._cache_generation(key)
        proxy._invalidate_cache_uris({proxy._cache_uri(key)})
        for i in range(5000):
            proxy._invalidate_cache_uris(
                {("www.example.com", f"/flood{i}.css")})
        self.assertNotIn(proxy._cache_uri(key), proxy._cache_gen)
        self.assertFalse(proxy._cache_store(
            key, entry(b"pre-write", 100.0), generation=captured))
        self.assertIsNone(proxy._cache_lookup(key))
        fresh = proxy._cache_generation(key)
        self.assertTrue(proxy._cache_store(
            key, entry(b"post-eviction", 110.0), generation=fresh))
        self.assertEqual(proxy._cache_lookup(key).body,
                         b"post-eviction")

    def test_write_invalidates_on_headers_before_framing_body(self):
        # A trusted 2xx/3xx status+headers invalidate at once:
        # conflicting framing or a failing body afterwards
        # must not resurrect the pre-write copy (the origin
        # already processed the write).
        clock = [1000.0]
        host = {"Host": "www.example.com"}
        transport = FakeTransport([
            (200, {}, [b"app-v1"]),
            (200, {}, [b"loc-v1"]),
            (201, ep.HeaderList([
                ("Location", "/loc.css"),
                ("Content-Length", "2"),
                ("Content-Length", "3")]), [b"ok"]),
            (200, {}, [b"app-v2"]),
            (200, {}, [b"loc-v2"]),
            (200, {}, _raising_body(
                ep.UpstreamError("reset", sent=True))),
            (200, {}, [b"app-v3"]),
        ])
        proxy = self.fake_proxy(transport, clock)
        self.assertEqual(proxy.handle("GET", "/app.css", host)
                         .read_all(), b"app-v1")
        self.assertEqual(proxy.handle("GET", "/loc.css", host)
                         .read_all(), b"loc-v1")
        # Bad framing: visitor gets degraded, cache still
        # invalidated (target + Location).
        self.assertEqual(
            proxy.handle("POST", "/app.css", host, b"n").status, 503)
        self.assertEqual(proxy.handle("GET", "/app.css", host)
                         .read_all(), b"app-v2")
        self.assertEqual(proxy.handle("GET", "/loc.css", host)
                         .read_all(), b"loc-v2")
        # Body failure before first chunk: same.
        self.assertEqual(
            proxy.handle("POST", "/app.css", host, b"n").status, 503)
        self.assertEqual(proxy.handle("GET", "/app.css", host)
                         .read_all(), b"app-v3")

    def test_write_invalidates_before_first_chunk_socket(self):
        # Socket level: upstream sends the write's 200 headers
        # then stalls with no body chunk.  Invalidation must
        # already have happened while the POST is still
        # blocked -- a concurrent GET refetches instead of
        # serving the fresh pre-write copy.
        headers_sent = threading.Event()
        release = threading.Event()
        self.addCleanup(release.set)
        get_hits = []

        class Upstream(BaseHTTPRequestHandler):
            def do_GET(self):
                get_hits.append(1)
                body = b"css-v%d" % len(get_hits)
                self.send_response(200)
                self.send_header(
                    "Cache-Control",
                    "public, max-age=300, stale-if-error=3600")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self):
                length = int(self.headers.get("Content-Length") or 0)
                self.rfile.read(length)
                self.send_response(200)
                self.send_header("Content-Length", "10")
                self.end_headers()
                self.wfile.flush()
                headers_sent.set()
                release.wait(5)
                self.close_connection = True

            def log_message(self, *a):
                pass

        upstream = self.start(Upstream)
        entry = self.entry_for_port(upstream.server_address[1])
        port = entry.server_address[1]

        def get_css():
            conn = http.client.HTTPConnection(
                "127.0.0.1", port, timeout=5)
            conn.request("GET", "/app.css")
            resp = conn.getresponse()
            body = resp.read()
            conn.close()
            return body

        self.assertEqual(get_css(), b"css-v1")
        self.assertEqual(get_css(), b"css-v1")   # fresh hit
        self.assertEqual(len(get_hits), 1)
        post_result = []

        def post_css():
            conn = http.client.HTTPConnection(
                "127.0.0.1", port, timeout=5)
            conn.request("POST", "/app.css", body=b"new")
            resp = conn.getresponse()
            post_result.append((resp.status, resp.read()))
            conn.close()

        thread = threading.Thread(target=post_css, daemon=True)
        thread.start()
        self.assertTrue(headers_sent.wait(5),
                        "write headers reached the entry")
        # While the write body is still stalled, poll: the
        # pre-write copy must stop being served fresh.
        deadline = time.monotonic() + 3
        body = b"css-v1"
        while time.monotonic() < deadline and body == b"css-v1":
            body = get_css()
            if body == b"css-v1":
                time.sleep(0.02)
        self.assertEqual(body, b"css-v2")
        self.assertFalse(release.is_set())
        release.set()
        thread.join(5)
        self.assertEqual(post_result[0][0], 503)


class TestVisitorAuditEightGroups(unittest.TestCase):
    """Visitor audit 8必修: underscore guard variants,
    origin-form targets, malformed upstream heads,
    GET/HEAD bodies, malformed request Cache-Control,
    Worker bump tombstone / stale directives / store
    admission (Worker executed under node below).
    Real sockets where the bug lives on the wire."""

    def fake_proxy(self, transport, clock=None, **kw):
        store = ep.TargetStore(UPSTREAMS, max_age=3600,
                               clock=lambda: NOW)
        store.offer(payload("machine-a"), now=NOW)
        kw.setdefault("retries", 0)
        clock = clock or [1000.0]
        return make_proxy(store, transport,
                          clock=lambda: clock[0],
                          wall_clock=lambda: NOW, **kw)

    def start(self, handler_cls):
        server = _QuietServer(("127.0.0.1", 0), handler_cls)
        threading.Thread(target=server.serve_forever,
                         daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server

    def raw_upstream(self, handler):
        listener = socket.socket()
        listener.setsockopt(socket.SOL_SOCKET,
                            socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", 0))
        listener.listen(16)
        listener.settimeout(0.2)
        self.addCleanup(listener.close)
        hits = []

        def serve():
            while True:
                try:
                    conn, _ = listener.accept()
                except socket.timeout:
                    continue
                except OSError:
                    return
                index = len(hits)
                hits.append(index)
                try:
                    conn.settimeout(5)
                    handler(conn, index)
                except (OSError, AssertionError):
                    pass
                finally:
                    try:
                        conn.close()
                    except OSError:
                        pass

        threading.Thread(target=serve, daemon=True).start()
        return listener.getsockname()[1], hits

    @staticmethod
    def read_request(conn):
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = conn.recv(4096)
            if not chunk:
                break
            data += chunk
        head, _, rest = data.partition(b"\r\n\r\n")
        length = 0
        for line in head.split(b"\r\n")[1:]:
            if line.lower().startswith(b"content-length:"):
                length = int(line.split(b":", 1)[1])
        while len(rest) < length:
            chunk = conn.recv(4096)
            if not chunk:
                break
            rest += chunk
        return head

    def entry_for_port(self, port, **proxy_kw):
        store = ep.TargetStore(
            {"machine-a": f"http://127.0.0.1:{port}"},
            clock=lambda: NOW)
        store.offer(payload(), now=NOW)
        proxy_kw.setdefault("retries", 0)
        proxy_kw.setdefault("sleep", lambda _s: None)
        proxy = ep.EntryProxy(
            lambda force: store.current(now=NOW),
            ep.http_transport(),
            pending_source=lambda force: store.pending(now=NOW),
            promote=lambda t: store.promote(t, now=NOW),
            **proxy_kw)
        return self.start(ep.make_handler(proxy))

    def raw_get(self, entry, request: bytes) -> bytes:
        sock = socket.create_connection(
            ("127.0.0.1", entry.server_address[1]), timeout=5)
        self.addCleanup(sock.close)
        sock.sendall(request)
        data = b""
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                break
            data += chunk
            if b"\r\n\r\n" in data:
                head, _, body = data.partition(b"\r\n\r\n")
                for line in head.split(b"\r\n")[1:]:
                    if line.lower().startswith(
                            b"content-length:"):
                        if len(body) >= int(
                                line.split(b":", 1)[1]):
                            return data
        return data

    # 1. Underscore guard / variant / framing / nomination --
    def test_underscore_guard_response_no_store_not_stored(self):
        calls = []

        def transport(target, method, path, headers, body):
            calls.append((method, path))
            if len(calls) > 2:
                raise ep.UpstreamError("down", sent=False)
            return 200, [("Cache-Control",
                          "public, max-age=0, "
                          "stale-if-error=60"),
                         ("Set_Cookie", "session=secret"),
                         ("Content-Length", "2")], iter([b"ok"])

        proxy = self.fake_proxy(transport)
        for _ in range(2):
            resp = proxy.handle(
                "GET", "/app.css", {"Host": "www.example.com"})
            self.assertEqual(resp.read_all(), b"ok")
            self.assertEqual(resp.header("Cache-Control"),
                             "no-store")
            self.assertNotIn(
                "set_cookie",
                [k.lower() for k, _ in resp.headers])
        # Never stored: third request goes upstream, fails,
        # and no stale copy is served.
        resp = proxy.handle(
            "GET", "/app.css", {"Host": "www.example.com"})
        self.assertEqual(resp.status, 503)
        self.assertEqual(len(calls), 3)

    def test_underscore_cache_control_and_nomination(self):
        sent = []

        def transport(target, method, path, headers, body):
            sent.append(headers)
            return 200, [("Cache_Control", "no-store"),
                         ("Connection", "X_Secret"),
                         ("X-Secret", "a"), ("X_Secret", "b"),
                         ("Content-Length", "2")], iter([b"ok"])

        proxy = self.fake_proxy(transport)
        resp = proxy.handle(
            "GET", "/app.css",
            {"Host": "www.example.com",
             "Cache_Control": "no-cache",
             "Accept_Encoding": "gzip"})
        self.assertEqual(resp.read_all(), b"ok")
        # Variant judged (no-store), never the synth grant;
        # nominated X-Secret/X_Secret both stripped.
        self.assertEqual(resp.header("Cache-Control"),
                         "no-store")
        names = [k.lower() for k, _ in resp.headers]
        self.assertNotIn("cache_control", names)
        self.assertNotIn("x-secret", names)
        self.assertNotIn("x_secret", names)
        # Request variants deleted before forwarding.
        sent_names = [k.lower() for k, _ in sent[-1]]
        self.assertNotIn("cache_control", sent_names)
        self.assertNotIn("accept_encoding", sent_names)

    def test_underscore_framing_variant_fails_whole(self):
        for resp_headers in (
                [("Content-Length", "2"),
                 ("Content_Length", "999")],
                [("Transfer_Encoding", "gzip"),
                 ("Content-Length", "2")]):
            def transport(target, method, path, headers,
                          body, h=resp_headers):
                return 200, h, iter([b"ok"])

            proxy = self.fake_proxy(transport)
            resp = proxy.handle(
                "GET", "/app.css",
                {"Host": "www.example.com"})
            self.assertEqual(resp.status, 503, resp_headers)
            self.assertEqual(resp.header("Cache-Control"),
                             "no-store")

    def test_templates_hide_delete_underscore_variants(self):
        nginx = ep.render_nginx(UPSTREAMS, "www.example.com")
        caddy = ep.render_caddy(UPSTREAMS, "www.example.com")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        for spelling in ("Cache_Control", "Set_Cookie",
                         "Content_Length", "Transfer_Encoding",
                         "X_Real_IP", "X-Real_IP"):
            self.assertEqual(
                nginx.count(
                    f"proxy_hide_header {spelling};"), 2,
                spelling)
            self.assertEqual(
                caddy.count(f"header_down -{spelling}"), 6,
                spelling)
        self.assertIn("TEMPLATE LIMITATION (underscore guard",
                      nginx)
        self.assertIn("@underscore_guard_", caddy)
        self.assertIn("hasUnderscoreGuardVariant", worker)
        self.assertIn("isUnderscoreGuardVariant", worker)

    def test_templates_reject_dot_piece_visitor_path(self):
        # nginx judges the RAW $request_uri (location
        # matching/$uri are decoded+normalised and
        # proxy_pass without a URI part forwards raw);
        # Caddy path_regexp would see the path decoded
        # AND cleaned (dot piece already resolved away),
        # so the template uses an expression matcher on
        # the decoded-but-uncleaned original path.  Both
        # regexps are simulated here against the same
        # bad/near-miss table as the core; no nginx/caddy
        # binary parses the templates in this suite.
        import re
        from urllib.parse import unquote
        nginx = ep.render_nginx(UPSTREAMS, "www.example.com")
        caddy = ep.render_caddy(UPSTREAMS, "www.example.com")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        self.assertIn("hasDotPiece(collapsedPath)", worker)
        bad = ("/a/../b", "/a/./b", "/a/..;x/b",
               "/a/..%3bx/b", "/a/.%3bx/b", "/a%2f../b",
               "/a;b%2f..", "/;a%2f..", "/a%3bb%5c..",
               "/%2e%2e;x", "/a/.%2e/b", "/a/b/..;x",
               "/..", "/.", "/a%5c.%5cb")
        good = ("/app.css", "/a;..%2fb", "/a;b%2f;..",
                "/a/;..", "/a/...;x", "/a/..a;x",
                "/a/.hidden", "/a%2fb", "/%2f",
                "/a/%252e%252e/b", "/a%252f../b",
                "/a;b/c", "/;x", "/a//b.css")
        # nginx: extract the dot-piece regexp from the
        # generated server block and run it on raw
        # request targets (query dots are data: the
        # [^?] prefix confines it to the path part).
        match = re.search(
            r'if \(\$request_uri ~\* "(\^\[\^.\].*)"\)',
            nginx)
        self.assertIsNotNone(match)
        nginx_re = re.compile(match.group(1), re.I)
        for path in bad:
            self.assertTrue(nginx_re.search(path), path)
        for path in good + ("/app.css?x=/../",):
            self.assertFalse(nginx_re.search(path), path)
        self.assertTrue(nginx_re.search("/a/..?x=1"))
        # Backslash targets refused too (core口径).
        self.assertIn(r'"^[a-z][a-z0-9+.-]*://|^//|#|\\"',
                      nginx)
        # Caddy: @dot_piece expression on orig_uri.path,
        # before health routing; simulate its decoded-
        # form regexp on the URL-decoded original path.
        self.assertIn(
            "@dot_piece expression "
            "`{http.request.orig_uri.path}.matches(",
            caddy)
        self.assertLess(caddy.index("@dot_piece"),
                        caddy.index("@health"))
        self.assertIn('respond "bad request" 400', caddy)
        caddy_re = re.compile(r"(^|/|\\)\.{1,2}(;|/|\\|$)")
        for path in bad:
            self.assertTrue(
                caddy_re.search(unquote(path)), path)
        for path in good:
            self.assertFalse(
                caddy_re.search(unquote(path)), path)

    # 2. Request target: origin-form only -------------------
    def test_request_target_origin_form_only(self):
        calls = []

        def transport(target, method, path, headers, body):
            calls.append((method, path))
            return 200, {"Content-Length": "2"}, iter([b"ok"])

        proxy = self.fake_proxy(transport)
        for method, path in (
                ("GET", "http://www.example.com/app.css"),
                ("GET", "https://evil.example/app.css"),
                ("GET", "//www.example.com/app.css"),
                ("GET", "/app.css#fragment"),
                ("GET", "www.example.com:443"),
                ("GET", "?x=1"), ("GET", ""), ("GET", "*"),
                ("POST", "*"), ("GET", "/a\\b.css"),
                ("GET", "/a b.css"),
                # Dot piece in the path, judged in the
                # base-url order (encoded separator split
                # first, then each piece's own ;params):
                # plain, %2e-spelled, params-hidden and
                # separator-spliced forms, params before
                # the separator not shielding the dot
                # piece, first/middle/last position and a
                # query after it.
                ("GET", "/a/../app.css"),
                ("GET", "/a/./app.css"),
                ("GET", "/%2e%2e/app.css"),
                ("GET", "/a/..;x/app.css"),
                ("GET", "/a/..%3bx/app.css"),
                ("GET", "/a/.%3bx/app.css"),
                ("GET", "/a%2f../app.css"),
                ("GET", "/a;b%2f.."),
                ("GET", "/;a%2f.."),
                ("GET", "/a%3bb%5c.."),
                ("GET", "/a/b/..;x"),
                ("GET", "/.."), ("GET", "/."),
                ("GET", "/a/..?x=1"),
                ("POST", "/a/..;x/app.css")):
            resp = proxy.handle(
                method, path, {"Host": "www.example.com"})
            self.assertEqual(resp.status, 400, (method, path))
            self.assertEqual(resp.header("Cache-Control"),
                             "no-store")
        self.assertEqual(calls, [])   # never contacted
        resp = proxy.handle("OPTIONS", "*",
                            {"Host": "www.example.com"})
        self.assertEqual(resp.status, 200)
        self.assertEqual(calls, [("OPTIONS", "*")])
        # Near misses stay legal and are forwarded as
        # spelled: dot inside its own piece's params,
        # head not exactly ./.., encoded separator with
        # ordinary/empty pieces, dots in the query.
        for path in ("/app.css?x=1", "/a;..%2fb.css",
                     "/a;b%2f;..", "/a/;..", "/a/...;x",
                     "/a/..a;x", "/a/.hidden", "/a%2fb.css",
                     "/%2f", "/app.css?x=/../", "/a//b.css"):
            resp = proxy.handle(
                "GET", path, {"Host": "www.example.com"})
            self.assertEqual(resp.status, 200, path)
            self.assertEqual(calls[-1], ("GET", path))

    def test_request_target_socket_absolute_fragment(self):
        def handler(conn, index):
            self.read_request(conn)
            conn.sendall(b"HTTP/1.1 200 OK\r\n"
                         b"Content-Length: 2\r\n\r\nok")

        port, hits = self.raw_upstream(handler)
        entry = self.entry_for_port(port)
        for target in (b"http://www.example.com/app.css",
                       b"/app.css#frag",
                       b"//www.example.com/app.css",
                       b"/a/..;x/app.css",
                       b"/a;b%2f../app.css"):
            data = self.raw_get(
                entry, b"GET " + target +
                b" HTTP/1.1\r\nHost: www.example.com\r\n"
                b"Connection: close\r\n\r\n")
            self.assertIn(b" 400 ", data.split(b"\r\n")[0],
                          target)
        self.assertEqual(hits, [])
        data = self.raw_get(
            entry, b"OPTIONS * HTTP/1.1\r\n"
            b"Host: www.example.com\r\n"
            b"Connection: close\r\n\r\n")
        self.assertIn(b" 200 ", data.split(b"\r\n")[0])

    def test_key_invalidation_dot_segment_ipv6(self):
        self.assertEqual(ep._normalize_uri("/a/../app.css"),
                         "/app.css")
        self.assertEqual(ep._normalize_uri("/%2e%2e/app.css"),
                         "/app.css")
        self.assertEqual(ep._normalize_uri("//app.css"),
                         "/app.css")
        self.assertEqual(ep._normalize_uri("/a//b.css?x=//y"),
                         "/a/b.css?x=//y")
        self.assertEqual(ep._normalize_hostport("[0:0::1]"),
                         "[::1]")
        self.assertEqual(ep._normalize_hostport("[::1]:443"),
                         "[::1]")
        self.assertEqual(ep._normalize_hostport("::1"), "[::1]")
        # Prime, then a write whose Location spells the
        # resource with a dot piece, then the duty dies:
        # the pre-write copy must not serve stale.  (A
        # visitor write TO a dot-piece spelling is 400
        # before upstream contact and invalidates
        # nothing -- the equivalence lives on the
        # Location side now.)
        state = {"down": False}
        contacted = []

        def transport(target, method, path, headers, body):
            contacted.append((method, path))
            if state["down"]:
                raise ep.UpstreamError("down", sent=False)
            if method == "POST":
                return 201, [("Location", "/a/..;x/app.css"),
                             ("Content-Length", "2")], \
                    iter([b"ok"])
            return 200, [("Cache-Control",
                          "public, max-age=0, "
                          "stale-if-error=60"),
                         ("Content-Length", "3")], iter([b"old"])

        proxy = self.fake_proxy(transport)
        resp = proxy.handle("GET", "/app.css",
                            {"Host": "[0:0::1]"})
        self.assertEqual(resp.read_all(), b"old")
        resp = proxy.handle("POST", "/a/../app.css",
                            {"Host": "[::1]"}, b"x")
        self.assertEqual(resp.status, 400)
        self.assertEqual(len(contacted), 1)
        resp = proxy.handle("POST", "/submit",
                            {"Host": "[::1]"}, b"x")
        self.assertEqual(resp.read_all(), b"ok")
        state["down"] = True
        resp = proxy.handle("GET", "/app.css",
                            {"Host": "[::1]"})
        self.assertEqual(resp.status, 503)

    def test_normalize_uri_piece_aware_location_equivalence(self):
        # Piece-aware resolution: a dot piece hidden by
        # ;params or spliced by an encoded separator
        # resolves to the written resource; surviving
        # pieces keep their separator spelling, so near
        # misses and encoded-separator spellings stay
        # distinct keys.
        for spelling, normalised in (
                ("/a/..;x/app.css", "/app.css"),
                ("/a/..%3bx/app.css", "/app.css"),
                ("/a;b%2f../app.css", "/app.css"),
                ("/a%3bb%5c../app.css", "/app.css"),
                ("/;a%2f../app.css", "/app.css"),
                ("/a%2f../app.css", "/app.css"),
                ("/a%5c..%5capp.css", "/app.css"),
                ("/a\\..\\app.css", "/app.css"),
                ("/a%2fb/..;x/app.css", "/a/app.css"),
                ("/a%2f%2fb/..;x/app.css", "/a/app.css"),
                ("/a%2f%2f../app.css", "/app.css"),
                ("/a%2f..%2fapp.css", "/app.css"),
                ("/x/a;b%2f../app.css", "/x/app.css"),
                ("/a/.%3bx/b.css", "/a/b.css"),
                ("/a%2f.%2fb.css", "/a%2Fb.css"),
                ("/a/b/..;x", "/a/"),
                ("/a/b/.;x", "/a/b/"),
                # Near misses / encoded spellings preserved.
                ("/a;..%2fb.css", "/a;..%2Fb.css"),
                ("/a;b%2f;..", "/a;b%2F;.."),
                ("/a/;..", "/a/;.."),
                ("/%2f", "/%2F"),
                ("/a%2f%2fb", "/a%2F%2Fb"),
                ("/a/%2f/b", "/a/%2F/b"),
                ("/a/...;x", "/a/...;x"),
                ("/app.css?x=/../", "/app.css?x=/../")):
            self.assertEqual(ep._normalize_uri(spelling),
                             normalised, spelling)
            self.assertEqual(ep._normalize_uri(normalised),
                             normalised, spelling)
        # Residual empty piece: a resolved dot piece can
        # strand an empty piece whose literal "/" would
        # re-join into "//" -- non-idempotent ("//app.css"
        # re-normalises to "/app.css") and split from the
        # stored copy's key, so a Location spelled that
        # way missed invalidation.  Four classes: literal
        # "//" folds, encoded separator spelling is kept.
        for spelling, normalised in (
                # 1. Leading residual empty piece.
                ("/.%2f/app.css", "/app.css"),
                ("/%2f./app.css", "/app.css"),
                ("/.%5c/app.css", "/app.css"),
                ("/\\./app.css", "/app.css"),
                ("/%2f./%2f./app.css", "/app.css"),
                ("/.%2f/app.css?x=//y", "/app.css?x=//y"),
                # 2. Middle residual empty piece.
                ("/a/%2f./b.css", "/a/b.css"),
                ("/a/%5c./b.css", "/a/b.css"),
                ("/a/\\./b.css", "/a/b.css"),
                # 3. ".." pop strands the empty piece.
                ("/..%2f/app.css", "/app.css"),
                ("/a/..%2f/b.css", "/b.css"),
                ("/a/%2f..%2f/b.css", "/b.css"),
                # 4. Encoded separator spelling preserved:
                # no dot piece resolved, or the surviving
                # empty piece is preceded by the encoded
                # separator itself -- never folded.
                ("/%2f/app.css", "/%2F/app.css"),
                ("/a/%2f/b.css", "/a/%2F/b.css"),
                ("/a%2f/b.css", "/a%2F/b.css"),
                ("/a/.%2f/b.css", "/a%2F/b.css"),
                ("/x/a/%2f..%2f/b.css", "/x%2F/b.css")):
            self.assertEqual(ep._normalize_uri(spelling),
                             normalised, spelling)
            # Idempotent, and no literal "//" survives in
            # the path (query slashes are data).
            self.assertEqual(ep._normalize_uri(normalised),
                             normalised, spelling)
            self.assertNotIn(
                "//", normalised.split("?", 1)[0], spelling)
        # Integration: same-host Location/Content-Location
        # dot-piece spellings invalidate the stored copy,
        # including residual-empty-piece spellings that
        # used to normalise to a "//" key; a near-miss
        # Location does not.
        state = {"down": False}
        locations = {
            "/submit1": ("Location", "/x/..;y/app.css"),
            "/submit2": ("Location", "/x;b%2f../loc.css"),
            "/submit3": ("Content-Location",
                         "/x%2f../enc.css"),
            "/submit4": ("Location", "/a;..%2fnear.css"),
            "/submit5": ("Location", "/.%2f/resid.css"),
            "/submit6": ("Content-Location",
                         "/a/%2f./mid.css"),
            "/submit7": ("Location", "/a/..%2f/pop.css"),
        }

        def transport(target, method, path, headers, body):
            if state["down"]:
                raise ep.UpstreamError("down", sent=False)
            if method == "POST":
                name, value = locations[path]
                return 201, [(name, value),
                             ("Content-Length", "2")], \
                    iter([b"ok"])
            return 200, [("Cache-Control",
                          "public, max-age=0, "
                          "stale-if-error=60"),
                         ("Content-Length", "3")], iter([b"old"])

        proxy = self.fake_proxy(transport)
        host = {"Host": "www.example.com"}
        for path in ("/app.css", "/loc.css", "/enc.css",
                     "/a/near.css", "/resid.css",
                     "/a/mid.css", "/pop.css"):
            self.assertEqual(
                proxy.handle("GET", path, host).read_all(),
                b"old", path)
        for submit in locations:
            self.assertEqual(
                proxy.handle("POST", submit, host, b"x")
                .status, 201, submit)
        state["down"] = True
        for path in ("/app.css", "/loc.css", "/enc.css",
                     "/resid.css", "/a/mid.css", "/pop.css"):
            self.assertEqual(
                proxy.handle("GET", path, host).status, 503,
                path)
        resp = proxy.handle("GET", "/a/near.css", host)
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.read_all(), b"old")

    def test_normalize_uri_literal_backslash_folds_path_only(self):
        # Literal backslash in the PATH folds to "/" (URL
        # parsers / some upstream stacks read it as a path
        # separator; the Worker already folds it via URL
        # parsing), repeated/mixed runs collapse like "//",
        # and the result is idempotent.  %5C keeps its
        # spelling (a distinct key), and a backslash in the
        # QUERY is data, preserved verbatim.
        for spelling, normalised in (
                ("/a\\b.css", "/a/b.css"),
                ("/a\\\\b.css", "/a/b.css"),
                ("/a\\/b.css", "/a/b.css"),
                ("/a/\\b.css", "/a/b.css"),
                ("/\\app.css", "/app.css"),
                ("\\app.css", "/app.css"),
                ("a\\b.css", "/a/b.css"),
                ("/a\\b\\c.css", "/a/b/c.css"),
                ("/a\\", "/a/"),
                ("/a\\b\\", "/a/b/"),
                ("/a\\.\\b.css", "/a/b.css"),
                ("/a\\..\\b.css", "/b.css"),
                # %5C preserved: encoded separator, distinct.
                ("/a%5cb.css", "/a%5Cb.css"),
                ("/a%5C/b.css", "/a%5C/b.css"),
                ("/%5c/app.css", "/%5C/app.css"),
                # Query backslash/%5C are data.
                ("/a\\b.css?x=\\y", "/a/b.css?x=\\y"),
                ("/a.css?x=%5cy", "/a.css?x=%5Cy"),
                ("/a.css?x=\\..\\y", "/a.css?x=\\..\\y")):
            self.assertEqual(ep._normalize_uri(spelling),
                             normalised, spelling)
            self.assertEqual(ep._normalize_uri(normalised),
                             normalised, spelling)
            self.assertNotIn(
                "\\", normalised.split("?", 1)[0], spelling)
            self.assertNotIn(
                "//", normalised.split("?", 1)[0], spelling)
        # Integration: a same-host Location/Content-Location
        # spelled with literal backslashes invalidates the
        # stored slash copy; a %5C Location invalidates only
        # the %5C copy, never the slash copy.
        state = {"down": False}
        locations = {
            "/submit1": ("Location", "/a\\b.css"),
            "/submit2": ("Content-Location", "/c\\d.css"),
            "/submit3": ("Location", "/e%5cf.css"),
        }

        def transport(target, method, path, headers, body):
            if state["down"]:
                raise ep.UpstreamError("down", sent=False)
            if method == "POST":
                name, value = locations[path]
                return 201, [(name, value),
                             ("Content-Length", "2")], \
                    iter([b"ok"])
            return 200, [("Cache-Control",
                          "public, max-age=0, "
                          "stale-if-error=60"),
                         ("Content-Length", "3")], iter([b"old"])

        proxy = self.fake_proxy(transport)
        host = {"Host": "www.example.com"}
        for path in ("/a/b.css", "/c/d.css", "/e/f.css",
                     "/e%5cf.css"):
            self.assertEqual(
                proxy.handle("GET", path, host).read_all(),
                b"old", path)
        for submit in locations:
            self.assertEqual(
                proxy.handle("POST", submit, host, b"x")
                .status, 201, submit)
        state["down"] = True
        for path in ("/a/b.css", "/c/d.css", "/e%5cf.css"):
            self.assertEqual(
                proxy.handle("GET", path, host).status, 503,
                path)
        resp = proxy.handle("GET", "/e/f.css", host)
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.read_all(), b"old")

    # 3. Malformed upstream head: fail closed ---------------
    def test_malformed_upstream_head_socket_fail_closed(self):
        def handler(conn, index):
            self.read_request(conn)
            conn.sendall(
                b"HTTP/1.1 200 OK\r\n"
                b"Cache-Control public, max-age=300\r\n"
                b"Content-Length: 2\r\n\r\nok")

        port, hits = self.raw_upstream(handler)
        entry = self.entry_for_port(port)
        data = self.raw_get(
            entry, b"GET /app.css HTTP/1.1\r\n"
            b"Host: www.example.com\r\n"
            b"Connection: close\r\n\r\n")
        self.assertIn(b" 503 ", data.split(b"\r\n")[0])
        self.assertIn(b"cache-control: no-store",
                      data.lower())
        self.assertEqual(len(hits), 1)

    def test_malformed_upstream_fields_custom_transport(self):
        for resp_headers in (
                [("Bad Name", "x"),
                 ("Content-Length", "2")],
                [("X-Test", "a\r\nInjected: y"),
                 ("Content-Length", "2")],
                [("X-Test", "a\x01b"),
                 ("Content-Length", "2")],
                [("", "x"), ("Content-Length", "2")]):
            def transport(target, method, path, headers,
                          body, h=resp_headers):
                return 200, h, iter([b"ok"])

            proxy = self.fake_proxy(transport)
            resp = proxy.handle(
                "GET", "/app.css",
                {"Host": "www.example.com"})
            self.assertEqual(resp.status, 503, resp_headers)
            self.assertEqual(resp.header("Cache-Control"),
                             "no-store")

    def test_malformed_write_head_still_invalidates_socket(self):
        def handler(conn, index):
            head = self.read_request(conn)
            if head.startswith(b"POST"):
                conn.sendall(
                    b"HTTP/1.1 200 OK\r\n"
                    b"GarbageHeaderLine\r\n"
                    b"Content-Length: 2\r\n\r\nok")
            elif index == 0:
                conn.sendall(
                    b"HTTP/1.1 200 OK\r\n"
                    b"Cache-Control: public, max-age=0, "
                    b"stale-if-error=60\r\n"
                    b"Content-Length: 3\r\n\r\nold")
            else:
                conn.sendall(
                    b"HTTP/1.1 502 Bad Gateway\r\n"
                    b"Content-Length: 2\r\n\r\nno")

        port, _ = self.raw_upstream(handler)
        entry = self.entry_for_port(port)
        data = self.raw_get(
            entry, b"GET /inv.css HTTP/1.1\r\n"
            b"Host: www.example.com\r\n"
            b"Connection: close\r\n\r\n")
        self.assertIn(b"old", data)
        data = self.raw_get(
            entry, b"POST /inv.css HTTP/1.1\r\n"
            b"Host: www.example.com\r\n"
            b"Content-Length: 1\r\n"
            b"Connection: close\r\n\r\nx")
        # Malformed write head fails closed to the visitor...
        self.assertIn(b" 503 ", data.split(b"\r\n")[0])
        # ...but the write WAS processed: no stale resurrection.
        data = self.raw_get(
            entry, b"GET /inv.css HTTP/1.1\r\n"
            b"Host: www.example.com\r\n"
            b"Connection: close\r\n\r\n")
        # Upstream 502 with no stale copy left: degraded
        # 502 page, never the pre-write body.
        self.assertIn(b" 502 ", data.split(b"\r\n")[0])
        self.assertNotIn(b"old", data)

    # 4. GET/HEAD with body ---------------------------------
    def test_get_head_body_no_lookup_store_stale_grant(self):
        calls = []
        state = {"down": False}

        def transport(target, method, path, headers, body):
            calls.append((method, body))
            if state["down"]:
                raise ep.UpstreamError("down", sent=False)
            return 200, [("Cache-Control",
                          "public, max-age=300, "
                          "stale-if-error=60"),
                         ("Content-Length", "3")], iter([b"old"])

        proxy = self.fake_proxy(transport)
        resp = proxy.handle("GET", "/app.css",
                            {"Host": "www.example.com"})
        self.assertEqual(resp.read_all(), b"old")
        # Fresh copy exists, but a GET with a body must not
        # take it, must not store, and gets no grant.
        resp = proxy.handle("GET", "/app.css",
                            {"Host": "www.example.com"}, b"query")
        self.assertEqual(resp.read_all(), b"old")
        self.assertEqual(resp.header("Cache-Control"),
                         "no-store")
        self.assertEqual(calls[-1], ("GET", b"query"))
        resp = proxy.handle(
            "HEAD", "/app.css",
            {"Host": "www.example.com",
             "Content-Length": "5"}, b"query")
        self.assertEqual(resp.header("Cache-Control"),
                         "no-store")
        self.assertEqual(len(calls), 3)
        # Duty dies: body GET gets no stale copy.
        state["down"] = True
        resp = proxy.handle("GET", "/app.css",
                            {"Host": "www.example.com"}, b"query")
        self.assertEqual(resp.status, 503)

    def test_nginx_caddy_get_head_body_and_req_malformed(self):
        import re
        nginx = ep.render_nginx(UPSTREAMS, "www.example.com")
        caddy = ep.render_caddy(UPSTREAMS, "www.example.com")
        self.assertIn("$entry_req_has_body", nginx)
        self.assertIn("$entry_req_no_store_cc", nginx)
        # Simulate the has-body map regexes.
        lines = nginx.splitlines()
        i = [j for j, l in enumerate(lines)
             if "$entry_req_has_body {" in l][0]
        patterns = [re.compile(lines[i + 1].strip()[1:-3]),
                    re.compile(lines[i + 2].strip()[1:-3])]
        for value, hit in (("GET:5:", True), ("HEAD:0:chunked",
                            True), ("GET:0:", False),
                           ("GET::", False),
                           ("POST:5:", False)):
            self.assertEqual(
                any(p.search(value) for p in patterns), hit,
                value)
        # Malformed request lifetime folds into req no-store.
        j = [k for k, l in enumerate(lines)
             if "$entry_req_no_store_cc {" in l][0]
        malformed = re.compile(lines[j + 2].strip()[2:-3],
                               re.I)
        self.assertTrue(malformed.search("max-age=-5"))
        self.assertFalse(malformed.search("max-age=5"))
        self.assertIn("@get_head_body_cl", caddy)
        self.assertIn("@get_head_body_te", caddy)

    # 5. Malformed request Cache-Control: strictest ---------
    def test_malformed_request_cc_strictest_no_store(self):
        calls = []
        state = {"down": False}

        def transport(target, method, path, headers, body):
            calls.append(path)
            if state["down"]:
                raise ep.UpstreamError("down", sent=False)
            return 200, [("Cache-Control",
                          "public, max-age=300, "
                          "stale-if-error=60"),
                         ("Content-Length", "3")], iter([b"old"])

        proxy = self.fake_proxy(transport)
        resp = proxy.handle("GET", "/app.css",
                            {"Host": "www.example.com"})
        self.assertEqual(resp.read_all(), b"old")
        for req_headers in (
                {"Cache-Control": "max-age=-5"},
                {"Cache-Control": "public junk"},
                {"Cache-Control": "no-store junk, max-age=300"},
                {"Cache_Control": "max-age=abc"}):
            headers = {"Host": "www.example.com", **req_headers}
            before = len(calls)
            resp = proxy.handle("GET", "/app.css", headers)
            # No fresh hit, emitted no-store.
            self.assertEqual(len(calls), before + 1,
                             req_headers)
            self.assertEqual(resp.read_all(), b"old")
            self.assertEqual(resp.header("Cache-Control"),
                             "no-store", req_headers)
        state["down"] = True
        resp = proxy.handle(
            "GET", "/app.css",
            {"Host": "www.example.com",
             "Cache-Control": "max-age=-5"})
        self.assertEqual(resp.status, 503)   # no stale either
        self.assertEqual(
            ep.cache_control_for(
                "GET", "/app.css", 200,
                {"Cache-Control": ";;;"},
                {"Cache-Control": "public, max-age=300"}),
            "no-store")


class TestVisitorSixGroups(unittest.TestCase):
    """Visitor 6组: socket send_error/method dispatch,
    Worker tombstone overflow, SWR re-issue filtering,
    core SSE admission, Content-Encoding/Type/Range
    guard set, trailer guard/validation; plus strict
    framing integers, Worker store timeout, Range口径.
    Worker behaviour executed under node below."""

    def fake_proxy(self, transport, clock=None, **kw):
        store = ep.TargetStore(UPSTREAMS, max_age=3600,
                               clock=lambda: NOW)
        store.offer(payload("machine-a"), now=NOW)
        kw.setdefault("retries", 0)
        clock = clock or [1000.0]
        return make_proxy(store, transport,
                          clock=lambda: clock[0],
                          wall_clock=lambda: NOW, **kw)

    def start_entry(self, proxy):
        server = _QuietServer(("127.0.0.1", 0),
                              ep.make_handler(proxy))
        threading.Thread(target=server.serve_forever,
                         daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server

    def raw(self, entry, request: bytes) -> bytes:
        sock = socket.create_connection(
            ("127.0.0.1", entry.server_address[1]), timeout=5)
        self.addCleanup(sock.close)
        sock.sendall(request)
        data = b""
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                return data
            data += chunk

    # 1. Socket send_error / method dispatch / CONNECT /
    #    TRACE unified ------------------------------------
    def test_socket_method_dispatch_and_rejections(self):
        calls = []

        def transport(target, method, path, headers, body):
            calls.append((method, path))
            return 200, [("Content-Length", "2")], iter([b"ok"])

        entry = self.start_entry(self.fake_proxy(transport))
        for method in (b"PURGE", b"PROPFIND", b"FOO_BAR",
                       b"get"):
            data = self.raw(
                entry, method + b" /x HTTP/1.1\r\n"
                b"Host: www.example.com\r\n"
                b"Connection: close\r\n\r\n")
            self.assertIn(b" 200 ", data.split(b"\r\n")[0],
                          method)
        self.assertEqual(
            calls, [("PURGE", "/x"), ("PROPFIND", "/x"),
                    ("FOO_BAR", "/x"), ("GET", "/x")])
        for request in (
                b"CONNECT www.example.com:443 HTTP/1.1\r\n"
                b"Host: www.example.com\r\n"
                b"Connection: close\r\n\r\n",
                b"CONNECT /x HTTP/1.1\r\n"
                b"Host: www.example.com\r\n"
                b"Connection: close\r\n\r\n",
                b"TRACE /x HTTP/1.1\r\n"
                b"Host: www.example.com\r\n"
                b"Connection: close\r\n\r\n",
                b"trace /x HTTP/1.1\r\n"
                b"Host: www.example.com\r\n"
                b"Connection: close\r\n\r\n"):
            data = self.raw(entry, request)
            self.assertIn(b" 501 ", data.split(b"\r\n")[0],
                          request)
            self.assertIn(b"cache-control: no-store",
                          data.lower(), request)
        self.assertEqual(len(calls), 4)   # never contacted
        # Illegal-token method and a malformed request line
        # go through send_error: still no-store.
        for request in (
                b"G@T /x HTTP/1.1\r\nHost: x\r\n"
                b"Connection: close\r\n\r\n",
                b"GARBAGE\r\n\r\n"):
            data = self.raw(entry, request)
            self.assertRegex(data.split(b"\r\n")[0],
                             rb" (400|501) ", request)
            self.assertIn(b"cache-control: no-store",
                          data.lower(), request)
        self.assertEqual(len(calls), 4)

    def test_core_method_token_connect_trace(self):
        calls = []

        def transport(target, method, path, headers, body):
            calls.append(method)
            return 200, [("Content-Length", "2")], iter([b"ok"])

        proxy = self.fake_proxy(transport)
        for method, status in (("CONNECT", 501),
                               ("TRACE", 501),
                               ("connect", 501),
                               ("GE T", 400), ("", 400),
                               ("GET\r\nX: y", 400)):
            resp = proxy.handle(method, "/x",
                                {"Host": "www.example.com"})
            self.assertEqual(resp.status, status, method)
            self.assertEqual(resp.header("Cache-Control"),
                             "no-store", method)
        self.assertEqual(calls, [])
        resp = proxy.handle("PURGE", "/x",
                            {"Host": "www.example.com"})
        self.assertEqual(resp.status, 200)
        self.assertEqual(calls, ["PURGE"])
        nginx = ep.render_nginx(UPSTREAMS, "www.example.com")
        caddy = ep.render_caddy(UPSTREAMS, "www.example.com")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        self.assertIn('if ($request_method ~ '
                      '"^(CONNECT|TRACE)$")', nginx)
        self.assertIn("@method_reject method CONNECT TRACE",
                      caddy)
        self.assertIn('requestMethod(request) === "CONNECT"',
                      worker)
        self.assertIn('requestMethod(request) === "TRACE"',
                      worker)

    # 3. SWR filtered on fresh/stale re-issue (core) -----
    def test_swr_filtered_on_fresh_and_stale_reissue(self):
        clock = [1000.0]
        state = {"down": False}

        def transport(target, method, path, headers, body):
            if state["down"]:
                raise ep.UpstreamError("down", sent=False)
            return 200, [("Cache-Control",
                          "public, max-age=300, "
                          "stale-if-error=60, "
                          "stale-while-revalidate=600"),
                         ("Content-Length", "3")], iter([b"old"])

        proxy = self.fake_proxy(transport, clock)
        resp = proxy.handle("GET", "/app.css",
                            {"Host": "www.example.com"})
        self.assertEqual(resp.read_all(), b"old")
        clock[0] += 10
        resp = proxy.handle("GET", "/app.css",
                            {"Host": "www.example.com"})
        fresh_cc = resp.header("Cache-Control")
        self.assertNotIn("stale-while-revalidate", fresh_cc)
        self.assertIn("max-age=290", fresh_cc)
        clock[0] += 300          # past fresh, inside stale
        state["down"] = True
        resp = proxy.handle("GET", "/app.css",
                            {"Host": "www.example.com"})
        self.assertEqual(resp.status, 200)
        stale_cc = resp.header("Cache-Control")
        self.assertNotIn("stale-while-revalidate", stale_cc)
        self.assertIn("max-age=0", stale_cc)
        remaining = int(stale_cc.split(
            "stale-if-error=")[1].split(",")[0])
        self.assertLessEqual(remaining, 60)

    # 4. Core SSE never cached, content-type normalised --
    def test_core_sse_never_cached_normalised(self):
        for ctype in ("text/event-stream",
                      "Text/Event-Stream ; charset=utf-8",
                      "text/html, text/event-stream"):
            state = {"down": False}

            def transport(target, method, path, headers,
                          body, c=ctype):
                if state["down"]:
                    raise ep.UpstreamError("down", sent=False)
                return 200, [("Cache-Control",
                              "public, max-age=300, "
                              "stale-if-error=60"),
                             ("Content-Type", c),
                             ("Content-Length", "3")], \
                    iter([b"old"])

            proxy = self.fake_proxy(transport)
            resp = proxy.handle("GET", "/app.css",
                                {"Host": "www.example.com"})
            self.assertEqual(resp.read_all(), b"old", ctype)
            self.assertEqual(resp.header("Cache-Control"),
                             "no-store", ctype)
            state["down"] = True
            resp = proxy.handle("GET", "/app.css",
                                {"Host": "www.example.com"})
            self.assertEqual(resp.status, 503, ctype)
        # Duplicate Content-Type fields, one naming SSE.
        state = {"down": False}

        def dup_transport(target, method, path, headers, body):
            if state["down"]:
                raise ep.UpstreamError("down", sent=False)
            return 200, [("Cache-Control",
                          "public, max-age=300, "
                          "stale-if-error=60"),
                         ("Content-Type", "text/html"),
                         ("Content-Type",
                          "text/event-stream;charset=utf-8"),
                         ("Content-Length", "3")], iter([b"old"])

        proxy = self.fake_proxy(dup_transport)
        resp = proxy.handle("GET", "/app.css",
                            {"Host": "www.example.com"})
        self.assertEqual(resp.header("Cache-Control"),
                         "no-store")
        state["down"] = True
        self.assertEqual(proxy.handle(
            "GET", "/app.css",
            {"Host": "www.example.com"}).status, 503)
        # Essence precision: event-streamx is not SSE.
        state = {"down": False}

        def plain_transport(target, method, path, headers,
                            body):
            if state["down"]:
                raise ep.UpstreamError("down", sent=False)
            return 200, [("Cache-Control",
                          "public, max-age=0, "
                          "stale-if-error=60"),
                         ("Content-Type",
                          "text/event-streamx"),
                         ("Content-Length", "3")], iter([b"old"])

        proxy = self.fake_proxy(plain_transport)
        resp = proxy.handle("GET", "/app.css",
                            {"Host": "www.example.com"})
        self.assertEqual(resp.read_all(), b"old")
        self.assertIn("max-age=0",
                      resp.header("Cache-Control"))
        state["down"] = True
        resp = proxy.handle("GET", "/app.css",
                            {"Host": "www.example.com"})
        self.assertEqual(resp.status, 200)

    # 5. Content-Encoding/Type/Range guard set -----------
    def test_content_guard_variants_and_templates(self):
        for variant in ("Content_Encoding", "Content_Type",
                        "Content_Range", "Content-Encoding_"):
            if variant.endswith("_"):
                continue    # not a separator variant
            state = {"down": False}

            def transport(target, method, path, headers,
                          body, v=variant):
                if state["down"]:
                    raise ep.UpstreamError("down", sent=False)
                return 200, [("Cache-Control",
                              "public, max-age=300, "
                              "stale-if-error=60"),
                             (v, "gzip"),
                             ("Content-Length", "3")], \
                    iter([b"old"])

            proxy = self.fake_proxy(transport)
            resp = proxy.handle("GET", "/app.css",
                                {"Host": "www.example.com"})
            self.assertEqual(resp.header("Cache-Control"),
                             "no-store", variant)
            self.assertNotIn(
                variant.lower(),
                [k.lower() for k, _ in resp.headers], variant)
            state["down"] = True
            self.assertEqual(proxy.handle(
                "GET", "/app.css",
                {"Host": "www.example.com"}).status, 503,
                variant)
        nginx = ep.render_nginx(UPSTREAMS, "www.example.com")
        caddy = ep.render_caddy(UPSTREAMS, "www.example.com")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        for spelling in ("Content_Encoding", "Content_Type",
                         "Content_Range"):
            self.assertEqual(nginx.count(
                f"proxy_hide_header {spelling};"), 2, spelling)
            self.assertEqual(caddy.count(
                f"header_down -{spelling}"), 6, spelling)
        for name in ('"content-encoding"', '"content-type"',
                     '"content-range"', '"range"'):
            self.assertIn(name, worker)
        self.assertIn("range", ep.GUARD_HEADERS)
        self.assertIn("Range", ep.TEMPLATE_GUARD_NAMES)

    def test_range_request_no_lookup_store_stale(self):
        calls = []
        state = {"down": False}

        def transport(target, method, path, headers, body):
            calls.append(path)
            if state["down"]:
                raise ep.UpstreamError("down", sent=False)
            return 200, [("Cache-Control",
                          "public, max-age=300, "
                          "stale-if-error=60"),
                         ("Content-Length", "3")], iter([b"old"])

        proxy = self.fake_proxy(transport)
        resp = proxy.handle("GET", "/app.css",
                            {"Host": "www.example.com"})
        self.assertEqual(resp.read_all(), b"old")
        # Fresh copy exists; a Range request must not take
        # it (full copy is not the range variant).
        resp = proxy.handle(
            "GET", "/app.css",
            {"Host": "www.example.com",
             "Range": "bytes=0-1"})
        self.assertEqual(resp.read_all(), b"old")
        self.assertEqual(len(calls), 2)
        state["down"] = True
        resp = proxy.handle(
            "GET", "/app.css",
            {"Host": "www.example.com",
             "Range": "bytes=0-1"})
        self.assertEqual(resp.status, 503)
        # A 200 carrying Content-Range is a partial body:
        # no grant, never stored.
        state = {"down": False}

        def partial(target, method, path, headers, body):
            if state["down"]:
                raise ep.UpstreamError("down", sent=False)
            return 200, [("Cache-Control",
                          "public, max-age=300, "
                          "stale-if-error=60"),
                         ("Content-Range", "bytes 0-2/99"),
                         ("Content-Length", "3")], iter([b"old"])

        proxy = self.fake_proxy(partial)
        resp = proxy.handle("GET", "/app.css",
                            {"Host": "www.example.com"})
        self.assertEqual(resp.header("Cache-Control"),
                         "no-store")
        state["down"] = True
        self.assertEqual(proxy.handle(
            "GET", "/app.css",
            {"Host": "www.example.com"}).status, 503)

    # 6. Trailer guard / malformed / request validation --
    def test_trailer_response_and_request_guard(self):
        for trailer in ("X-Checksum", "Content-Length",
                        "bad token", ""):
            state = {"down": False}

            def transport(target, method, path, headers,
                          body, t=trailer):
                if state["down"]:
                    raise ep.UpstreamError("down", sent=False)
                return 200, [("Cache-Control",
                              "public, max-age=300, "
                              "stale-if-error=60"),
                             ("Trailer", t),
                             ("Content-Length", "3")], \
                    iter([b"old"])

            proxy = self.fake_proxy(transport)
            resp = proxy.handle("GET", "/app.css",
                                {"Host": "www.example.com"})
            self.assertEqual(resp.header("Cache-Control"),
                             "no-store", trailer)
            self.assertNotIn(
                "trailer",
                [k.lower() for k, _ in resp.headers], trailer)
            state["down"] = True
            self.assertEqual(proxy.handle(
                "GET", "/app.css",
                {"Host": "www.example.com"}).status, 503,
                trailer)
        # Request Trailer: no fresh hit, no grant, stripped
        # before forwarding.
        calls = []
        sent = []

        def transport2(target, method, path, headers, body):
            calls.append(path)
            sent.append(headers)
            return 200, [("Cache-Control",
                          "public, max-age=300, "
                          "stale-if-error=60"),
                         ("Content-Length", "3")], iter([b"old"])

        proxy = self.fake_proxy(transport2)
        proxy.handle("GET", "/app.css",
                     {"Host": "www.example.com"}).read_all()
        resp = proxy.handle(
            "GET", "/app.css",
            {"Host": "www.example.com",
             "Trailer": "X-Checksum"})
        self.assertEqual(len(calls), 2)
        self.assertEqual(resp.header("Cache-Control"),
                         "no-store")
        self.assertNotIn(
            "trailer", [k.lower() for k, _ in sent[-1]])

    def test_socket_chunked_trailer_validation(self):
        calls = []

        def transport(target, method, path, headers, body):
            calls.append((method, body))
            return 200, [("Content-Length", "2")], iter([b"ok"])

        entry = self.start_entry(self.fake_proxy(transport))
        head = (b"POST /submit HTTP/1.1\r\n"
                b"Host: www.example.com\r\n"
                b"Transfer-Encoding: chunked\r\n"
                b"Connection: close\r\n")
        # Benign trailer: accepted, body decoded.
        data = self.raw(
            entry, head + b"Trailer: X-Checksum\r\n\r\n"
            b"2\r\nok\r\n0\r\nX-Checksum: abc\r\n\r\n")
        self.assertIn(b" 200 ", data.split(b"\r\n")[0])
        self.assertEqual(calls, [("POST", b"ok")])
        for trailer_block in (
                b"Content-Length: 999\r\n\r\n",
                b"Cache-Control: no-store\r\n\r\n",
                b"Host: evil.example\r\n\r\n",
                b"GarbageLine\r\n\r\n",
                b" X-Folded: y\r\n\r\n",
                b"X-Test: a\x01b\r\n\r\n"):
            data = self.raw(
                entry, head + b"\r\n2\r\nok\r\n0\r\n"
                + trailer_block)
            self.assertIn(b" 400 ", data.split(b"\r\n")[0],
                          trailer_block)
            self.assertIn(b"cache-control: no-store",
                          data.lower(), trailer_block)
        # Malformed / prohibited announcement refused too.
        data = self.raw(
            entry, head + b"Trailer: Content-Length\r\n\r\n"
            b"2\r\nok\r\n0\r\n\r\n")
        self.assertIn(b" 400 ", data.split(b"\r\n")[0])
        self.assertEqual(len(calls), 1)   # only the benign

    # 顺手: framing integers strict ----------------------
    def test_framing_integers_strict(self):
        for cl in ("+2", "2_0", "٥", "9" * 30, "2.0", ""):
            def transport(target, method, path, headers,
                          body, v=cl):
                return 200, [("Content-Length", v)], \
                    iter([b"ok"])

            proxy = self.fake_proxy(transport)
            resp = proxy.handle("GET", "/app.css",
                                {"Host": "www.example.com"})
            self.assertEqual(resp.status, 503, cl)
        # Leading zeros and identical duplicates are exact.
        def transport_ok(target, method, path, headers, body):
            return 200, [("Content-Length", "0002"),
                         ("Content-Length", "2, 02")], \
                iter([b"ok"])

        proxy = self.fake_proxy(transport_ok)
        resp = proxy.handle("GET", "/app.css",
                            {"Host": "www.example.com"})
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.header("Content-Length"), "2")
        # Socket request framing: +2 / 2_0 / chunk 0x2 / +2.
        calls = []

        def transport2(target, method, path, headers, body):
            calls.append(body)
            return 200, [("Content-Length", "2")], iter([b"ok"])

        entry = self.start_entry(self.fake_proxy(transport2))
        for request in (
                b"POST /s HTTP/1.1\r\nHost: x\r\n"
                b"Content-Length: +2\r\n"
                b"Connection: close\r\n\r\nok",
                b"POST /s HTTP/1.1\r\nHost: x\r\n"
                b"Content-Length: 2_0\r\n"
                b"Connection: close\r\n\r\nok",
                b"POST /s HTTP/1.1\r\nHost: x\r\n"
                b"Transfer-Encoding: chunked\r\n"
                b"Connection: close\r\n\r\n"
                b"0x2\r\nok\r\n0\r\n\r\n",
                b"POST /s HTTP/1.1\r\nHost: x\r\n"
                b"Transfer-Encoding: chunked\r\n"
                b"Connection: close\r\n\r\n"
                b"+2\r\nok\r\n0\r\n\r\n"):
            data = self.raw(entry, request)
            self.assertIn(b" 400 ", data.split(b"\r\n")[0],
                          request)
            self.assertIn(b"cache-control: no-store",
                          data.lower(), request)
        self.assertEqual(calls, [])

    # 2 + Worker halves of 3/4/5/6 + store timeout ------
    def test_worker_six_groups_node(self):
        node = shutil.which("node")
        if node is None:
            self.skipTest("node not available for Worker template")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        # Production constants, asserted before the harness
        # shrinks them so overflow/timeout run in ms.
        self.assertIn("generationTombstones.size > 1024",
                      worker)
        self.assertIn("STALE_STORE_TIMEOUT_MS = 10000", worker)
        self.assertIn("generationTombstoneOverflowEpoch",
                      worker)
        worker = worker.replace(
            "generationTombstones.size > 1024",
            "generationTombstones.size > 2")
        worker = worker.replace(
            "STALE_STORE_TIMEOUT_MS = 10000",
            "STALE_STORE_TIMEOUT_MS = 60")
        harness = r"""
import worker from "./entry-worker.mjs";
const kv = new Map();
const cache = new Map();
let fetchCalls = [];
let mode = "ok";
let genPutFailures = 0;
globalThis.caches = { default: {
  async match(req) {
    const hit = cache.get(req.url);
    return hit ? hit.clone() : undefined;
  },
  async put(req, resp) {
    if (req.url.includes("__tribox_cache_gen__")
        && genPutFailures > 0) {
      genPutFailures--;
      throw new Error("gen put down");
    }
    cache.set(req.url, resp.clone());
  },
}};
const now = Math.floor(Date.now() / 1000);
kv.set("duty", JSON.stringify(
  { duty: "machine-a", fence: 7, at: now, ready: true }));
const env = {
  ENTRY_KV: {
    async get(k) { return kv.has(k) ? kv.get(k) : null; },
    async put(k, v) { kv.set(k, v); },
  },
  ENTRY_UPSTREAMS_JSON: JSON.stringify({
    "machine-a": "https://a.example.org" }),
};
globalThis.fetch = async (url, init) => {
  fetchCalls.push(String(url));
  if (mode === "down") throw new Error("down");
  const u = new URL(url);
  const headers = [["cache-control",
    "public, max-age=0, stale-if-error=60, "
    + "stale-while-revalidate=600"]];
  if (u.pathname === "/sse.css")
    headers.push(["content-type",
                  "Text/Event-Stream ; charset=utf-8"]);
  if (u.pathname === "/trailer.css")
    headers.push(["trailer", "X-Checksum"]);
  if (u.pathname === "/ce.css")
    headers.push(["content_encoding", "gzip"]);
  if (u.pathname === "/hang.css") {
    const stream = new ReadableStream({
      start(controller) {
        controller.enqueue(
          new TextEncoder().encode("hang"));
        // never closes: unknown-length store must time
        // out and cancel its clone reader
      }});
    return new Response(stream, { headers });
  }
  return new Response("body:" + u.pathname,
                      { status: 200, headers });
};
async function call(path, init) {
  const waits = [];
  const resp = await worker.fetch(
    new Request("https://www.example.com" + path, init),
    env, { waitUntil(p) { waits.push(p); } });
  await Promise.all(waits);
  return resp;
}
function assert(cond, msg) { if (!cond) throw new Error(msg); }
// CONNECT/TRACE refused before any backend contact.
for (const method of ["CONNECT", "TRACE"]) {
  const r = await worker.fetch(
    { method, url: "https://www.example.com/x",
      headers: new Headers() },
    env, { waitUntil() {} });
  assert(r.status === 501, method + " refused 501");
  assert(r.headers.get("cache-control") === "no-store",
         method + " no-store");
}
assert(fetchCalls.length === 0, "CONNECT/TRACE no fetch");
// SWR filtered on stale re-issue.
let r = await call("/swr.css");
assert(r.status === 200, "prime swr.css");
mode = "down";
r = await call("/swr.css");
assert(r.status === 200 && r.headers.get("warning"),
       "swr stale served");
assert(!r.headers.get("cache-control")
         .includes("stale-while-revalidate"),
       "stale re-issue filters SWR: "
       + r.headers.get("cache-control"));
// SSE / Trailer / Content_Encoding variant: no-store,
// never stored.  Range: not stored, not stale-served.
mode = "ok";
for (const path of ["/sse.css", "/trailer.css", "/ce.css"]) {
  r = await call(path);
  assert(r.status === 200, "prime " + path);
  assert(r.headers.get("cache-control") === "no-store",
         "no-store " + path + ": "
         + r.headers.get("cache-control"));
  assert(!r.headers.has("content_encoding")
         && !r.headers.has("trailer"),
         "guard field deleted " + path);
}
r = await call("/range.css",
               { headers: { "range": "bytes=0-1" } });
assert(r.status === 200, "prime range.css with Range");
mode = "down";
for (const path of ["/sse.css", "/trailer.css", "/ce.css",
                    "/range.css"]) {
  r = await call(path);
  assert(r.status === 503, "never stored " + path);
}
mode = "ok";
r = await call("/range.css");
assert(r.status === 200, "prime range.css full");
mode = "down";
r = await call("/range.css",
               { headers: { "range": "bytes=0-1" } });
assert(r.status === 503, "Range request refused stale");
r = await call("/trailer.css",
               { headers: { "trailer": "X-Checksum" } });
assert(r.status === 503, "Trailer request refused stale");
// Unknown-length store timeout: endless stream refused.
mode = "ok";
r = await call("/hang.css");
assert(r.status === 200, "prime hang.css");
if (r.body) await r.body.cancel();
mode = "down";
r = await call("/hang.css");
assert(r.status === 503,
       "timed-out unknown-length copy never stored");
// Tombstone overflow: eviction orphans old copies.
mode = "ok";
r = await call("/a.css");
assert(r.status === 200, "prime a.css");
genPutFailures = 99;
r = await call("/a.css", { method: "POST", body: "x" });
assert(r.status === 200, "write a.css, bump fails");
mode = "down";
r = await call("/a.css");
assert(r.status === 503, "tombstone refuses pre-write");
mode = "ok";
r = await call("/a.css");
assert(r.status === 200, "post-write prime under tombstone");
mode = "down";
r = await call("/a.css");
assert(r.status === 200 && r.headers.get("warning"),
       "tombstone copy servable before overflow");
mode = "ok";
genPutFailures = 99;
for (const p of ["/f1.css", "/f2.css", "/f3.css"]) {
  r = await call(p, { method: "POST", body: "x" });
  assert(r.status === 200, "flood write " + p);
}
mode = "down";
r = await call("/a.css");
assert(r.status === 503,
       "overflow eviction orphans tombstone copy");
mode = "ok";
genPutFailures = 0;
r = await call("/a.css");
r = await call("/b.css");
mode = "down";
for (const p of ["/a.css", "/b.css"]) {
  r = await call(p);
  assert(r.status === 200 && r.headers.get("warning"),
         "post-overflow copy servable " + p);
}
mode = "ok";
r = await call("/c.css", { method: "POST", body: "x" });
assert(r.status === 200, "successful bump while overflowed");
mode = "down";
for (const p of ["/a.css", "/b.css"]) {
  r = await call(p);
  assert(r.status === 503,
         "successful bump orphans overflow copies " + p);
}
mode = "ok";
r = await call("/a.css");
mode = "down";
r = await call("/a.css");
assert(r.status === 200 && r.headers.get("warning"),
       "new epoch copy servable after bump");
console.log("WORKER_SIX_GROUPS_OK");
"""
        with tempfile.TemporaryDirectory() as td:
            Path(td, "entry-worker.mjs").write_text(worker)
            Path(td, "harness.mjs").write_text(harness)
            run = subprocess.run(
                [node, str(Path(td, "harness.mjs"))],
                capture_output=True, text=True, timeout=30)
            self.assertEqual(run.returncode, 0,
                             run.stdout + run.stderr)
            self.assertIn("WORKER_SIX_GROUPS_OK", run.stdout)


class TestWorkerTemplateExecution(unittest.TestCase):
    def test_worker_node_check_and_behaviour(self):
        node = shutil.which("node")
        if node is None:
            self.skipTest("node not available for Worker template")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        # Discarded-body cancel口径 (executed in the harness
        # below): guarded discardBody, never awaited, on
        # bad-status retry+final, 502/503/504 retry and
        # stale-replaces-error (4 upstream discards), stale
        # hit refusal/HEAD and matched existing copy; the
        # requested-101 passthrough and final 502 body are
        # the visitor's and never discarded.
        self.assertIn("function discardBody(response)", worker)
        self.assertNotIn("await discardBody", worker)
        self.assertEqual(worker.count("discardBody(resp);"), 4)
        self.assertEqual(worker.count("discardBody(hit)"), 2)
        self.assertEqual(worker.count("discardBody(existing);"), 1)
        harness = r"""
import worker from "./entry-worker.mjs";
const kv = new Map();
const cache = new Map();
let fetchCalls = [];
let mode = "ok";
let kvGetFails = false;
let kvFloorGetFails = false;
let kvPutFails = false;
let lastFetchHeaders = null;
let lastFetchMethod = null;
let delayedResolve = null;
let delayedReject = null;
let concCount = 0;
let serialCount = 0;
let serialPutCount = 0;
let cachePutGate = null;
let genPutFailures = 0;
let cancelLog = [];
let cancelControllers = [];
let cancelBehaviour = [];
globalThis.caches = { default: {
  async match(req) {
    const hit = cache.get(req.url);
    return hit ? hit.clone() : undefined;
  },
  async put(req, resp) {
    if (req.url.includes("__tribox_cache_gen__")
        && genPutFailures > 0) {
      genPutFailures--;
      throw new Error("gen put down");
    }
    // Serial-store regression: hold the FIRST serial.css
    // put open so a second store races it.
    if (req.url.includes("serial.css")) {
      serialPutCount++;
      if (serialPutCount === 1 && cachePutGate)
        await cachePutGate;
    }
    cache.set(req.url, resp.clone());
  },
}};
const now = Math.floor(Date.now() / 1000);
function setDuty(duty, at, ready = true) {
  kv.set("duty", JSON.stringify(
    { duty, fence: 7, at, ready }));
}
const env = {
  ENTRY_KV: {
    async get(k) {
      if (kvGetFails
          || (kvFloorGetFails && k.startsWith("fence_floor")))
        throw new Error("kv get down");
      return kv.has(k) ? kv.get(k) : null;
    },
    async put(k, v) {
      if (kvPutFails) throw new Error("kv put down");
      kv.set(k, v);
    },
  },
  ENTRY_UPSTREAMS_JSON: JSON.stringify({
    "machine-a": "https://a.example.org",
    "machine-b": "https://b.example.org",
  }),
};
const HUGE = "9".repeat(500);
globalThis.fetch = async (url, init) => {
  fetchCalls.push(String(url));
  lastFetchHeaders = init && init.headers ? init.headers : null;
  lastFetchMethod = init && init.method ? init.method : null;
  if (mode === "down") throw new Error("down");
  if (mode === "delay-inv") {
    return new Promise((res) => {
      delayedResolve = () => res(new Response("old-inv",
        { headers: { "cache-control":
          "public, max-age=0, stale-if-error=60" } }));
    });
  }
  if (mode === "delay-down") {
    return new Promise((res, rej) => {
      delayedReject = () => rej(new Error("down-late"));
    });
  }
  if (mode === "cancel-bad999") {
    // Plain stand-in (999 is not constructible) whose body
    // cancel is tracked and scripted throw/reject/hang.
    return { status: 999,
             body: { cancel() {
               cancelLog.push("bad999");
               const b = cancelBehaviour.shift();
               if (b === "throw") throw new Error("cancel throw");
               if (b === "reject")
                 return Promise.reject(new Error("cancel reject"));
               if (b === "hang") return new Promise(() => {});
               return Promise.resolve();
             } },
             headers: new Headers({
               "cache-control": "public, max-age=300" }) };
  }
  if (mode === "cancel-101") {
    return { status: 101, webSocket: { id: "ws-cancel" },
             body: { cancel() { cancelLog.push("101");
                                return Promise.resolve(); } },
             headers: new Headers({
               "cache-control": "public, max-age=300",
               "upgrade": "websocket" }) };
  }
  if (mode === "cancel-502") {
    // Real stream, enqueued but NOT closed: a cancel by
    // the Worker fires the underlying cancel callback; a
    // final body handed to the visitor does not, and the
    // harness closes the controller to read it.
    const stream = new ReadableStream({
      start(controller) {
        cancelControllers.push(controller);
        controller.enqueue(
          new TextEncoder().encode("bad-gateway"));
      },
      cancel() { cancelLog.push("502"); } });
    return { status: 502, body: stream,
             headers: new Headers({
               "cache-control": "public, max-age=300" }) };
  }
  if (mode === "switch101") {
    return { status: 101, body: null, webSocket: { id: "ws-x" },
             headers: new Headers({
               "cache-control": "public, max-age=300",
               "upgrade": "websocket" }) };
  }
  if (mode === "status999" || mode === "status199") {
    // A duty answering outside 200-599 (999, or a 1xx other
    // than a requested 101): not constructible via
    // new Response in node either, so a plain stand-in --
    // the Worker must take the core failure path, never
    // rebuild it (that throws) and never treat the
    // Location beside it as a successful write.
    return { status: mode === "status999" ? 999 : 199,
             body: null,
             headers: new Headers({
               "cache-control": "public, max-age=300",
               "location": "/api2" }) };
  }
  const u = new URL(url);
  if (u.pathname === "/ws") {
    // A real Workers 101 carries a webSocket handle and is
    // not constructible via new Response in node either:
    // return a plain stand-in the Worker must pass AS-IS.
    return { status: 101, body: null, webSocket: { id: "ws-1" },
             headers: new Headers({
               "cache-control": "public, max-age=300",
               "upgrade": "websocket" }) };
  }
  const cc = {
    "/app.css": "public, max-age=0, must-revalidate",
    "/zero.css": "public, max-age=0, stale-if-error=0",
    "/api": "public, max-age=300",
    "/api2": "public, max-age=0, stale-if-error=60",
    "/bad.css": "public, max-age=-5",
    "/lang.css": "public, max-age=0, stale-if-error=60",
    "/nostore.css": "public, max-age=0, stale-if-error=60",
    "/nocache.css": "public, max-age=0, stale-if-error=60",
    "/ae.css": "public, max-age=0, stale-if-error=60",
    "/huge.css": "public, max-age=" + HUGE
      + ", stale-if-error=" + HUGE,
    "/huge-age.css": "public, max-age=100, stale-if-error=60",
    "/conn.css": "public, max-age=0, stale-if-error=60",
    "/dupzero.css": "public, max-age=0, stale-if-error=0, "
      + "stale-if-error=3600",
    "/dupmax.css": "public, max-age=3600, max-age=0, "
      + "stale-if-error=60",
    "/dupage.css": "public, max-age=100, stale-if-error=60",
    "/conncc": "public, max-age=300, stale-if-error=3600",
    "/expires-past.css": "public, max-age=300, stale-if-error=3600",
    "/expires-invalid.css": "public, max-age=300",
    "/expires-cap.css": "public, max-age=300, s-maxage=900, "
      + "stale-if-error=60",
    "/pragma.css": "public, max-age=300, stale-if-error=3600",
    "/nomcookie": "public, max-age=300",
    "/nomvary.css": "public, max-age=300, stale-if-error=60",
    "/langvary.css": "public, max-age=300",
    "/expires-iso.css": "public, max-age=300, stale-if-error=60",
    "/date-iso.css": "public, max-age=300, stale-if-error=60",
    "/expires-rfc850.css": "public, max-age=900",
    "/expires-asctime.css": "public, max-age=900",
    "/nomexpires": "must-revalidate",
    "/nomswr.css": "stale-while-revalidate=600",
    "/nomlm.css": "must-revalidate",
    "/nomlm-maxage.css": "must-revalidate, max-age=0",
    "/static301cc.css": "public, max-age=60",
    "/emptycc.css": "   ",
    "/emptycc": ", ,",
    "/inv.css": "public, max-age=0, stale-if-error=60",
    "/inv2.css": "public, max-age=0, stale-if-error=60",
    "/loc2.css": "public, max-age=0, stale-if-error=60",
    "/loc3.css": "public, max-age=0, stale-if-error=60",
    "/xloc.css": "public, max-age=0, stale-if-error=60",
    "/conc.css": "public, max-age=0, stale-if-error=60",
    "/badquote.css": 'public, max-age="300, stale-if-error=60',
    "/badquote2.css": 'public, max-age=""300"", stale-if-error=60',
    "/goodquote.css": 'public, max-age="0", stale-if-error="60"',
    "/garbage.css": ";;;",
    "/garbage2.css": "public junk, max-age=300, stale-if-error=60",
    "/badage.css": "public, max-age=0, stale-if-error=60",
    "/badage2.css": "public, max-age=0, stale-if-error=60",
    "/racegen.css": "public, max-age=0, stale-if-error=60",
    "/serial.css": "public, max-age=0, stale-if-error=60",
    "/norm.css": "public, max-age=0, stale-if-error=60",
    "/norm2.css": "public, max-age=0, stale-if-error=60",
    "/dotloc.css": "public, max-age=0, stale-if-error=60",
    "/dotloc2.css": "public, max-age=0, stale-if-error=60",
    "/dotloc3.css": "public, max-age=0, stale-if-error=60",
    "/a/dotloc4.css": "public, max-age=0, stale-if-error=60",
    "/dotloc5.css": "public, max-age=0, stale-if-error=60",
    "/a/dotnear.css": "public, max-age=0, stale-if-error=60",
    "/a/dotnear2.css": "public, max-age=0, stale-if-error=60",
    "/cross.css": "public, max-age=0, stale-if-error=60",
    "/dot.css": "public, max-age=0, stale-if-error=60",
    "/underscore.css": "public, max-age=0, stale-if-error=60",
    "/bump.css": "public, max-age=0, stale-if-error=60",
    "/bump2.css": "public, max-age=0, stale-if-error=60",
    "/big.css": "public, max-age=0, stale-if-error=60",
    "/sse.css": "public, max-age=0, stale-if-error=60",
    "/stream.css": "public, max-age=0, stale-if-error=60",
    "/streambig.css": "public, max-age=0, stale-if-error=60",
    "/slash.css": "public, max-age=0, stale-if-error=60",
    "/api3": "max-age=0, stale-if-error=60, must-revalidate",
    "/cancel-stale.css": "public, max-age=0, stale-if-error=60",
  }[u.pathname];
  const headers = cc ? [["cache-control", cc]] : [];
  if (u.pathname === "/submit-loc") {
    headers.push(["location", "/loc2.css"]);
    headers.push(["content-location",
                  "https://www.example.com/loc3.css"]);
  }
  if (u.pathname === "/submit-norm") {
    // Two Location fields (Headers.get comma-combines them):
    // cross-scheme + userinfo + trailing dot + percent, and
    // a plain same-host second value.
    headers.push(["location",
                  "http://user@www.example.com./%6eorm.css"]);
    headers.push(["location",
                  "https://www.example.com/norm2.css"]);
  }
  if (u.pathname === "/badage.css")
    headers.push(["age", "abc"]);
  if (u.pathname === "/badage2.css")
    headers.push(["age", '"5"']);
  if (u.pathname === "/submit-xloc")
    headers.push(["location", "https://evil.example/xloc.css"]);
  // Dot-piece Location spellings: params-hidden and
  // separator-spliced forms name the primed copies;
  // the near miss (dot inside its own piece's params)
  // names a different URI and must not invalidate.
  if (u.pathname === "/submit-dotloc")
    headers.push(["location", "/x/..;y/dotloc.css"]);
  if (u.pathname === "/submit-dotloc2")
    headers.push(["location", "/x;b%2f../dotloc2.css"]);
  // Residual empty piece: these used to normalise to a
  // "//" key and miss the stored copy (non-idempotent).
  if (u.pathname === "/submit-dotloc3")
    headers.push(["location", "/.%2f/dotloc3.css"]);
  if (u.pathname === "/submit-dotloc4")
    headers.push(["location", "/a/%2f./dotloc4.css"]);
  if (u.pathname === "/submit-dotloc5")
    headers.push(["location", "/a/..%2f/dotloc5.css"]);
  if (u.pathname === "/submit-dotnear")
    headers.push(["location", "/a;..%2fdotnear.css"]);
  // Encoded separator spelling is a distinct URI: it
  // must not invalidate the literal-slash copy.
  if (u.pathname === "/submit-dotnear2")
    headers.push(["location", "/a%2fdotnear2.css"]);
  if (u.pathname === "/lang.css") {
    headers.push(["vary", "accept-encoding"]);
    headers.push(["vary", "accept-language"]);
  }
  if (u.pathname === "/ae.css")
    headers.push(["vary", "accept-encoding"]);
  if (u.pathname === "/huge-age.css")
    headers.push(["age", HUGE]);
  if (u.pathname === "/conn.css") {
    // Illegal nomination tokens ("bad token", "x:y") must not
    // make Headers.delete throw; Proxy-Connection strips too.
    headers.push(["connection", "bad token, x-resp-secret, x:y"]);
    headers.push(["proxy-connection", "keep-alive"]);
    headers.push(["x-resp-secret", "upstream-only"]);
    headers.push(["x-public", "yes"]);
  }
  if (u.pathname === "/dupage.css") {
    headers.push(["age", "0"]);
    headers.push(["age", "1000"]);
  }
  if (u.pathname === "/conncc") {
    headers.push(["connection", "cache-control"]);
  }
  if (u.pathname === "/conncookie.css") {
    headers.push(["connection", "set-cookie"]);
    headers.push(["set-cookie", "session=secret"]);
  }
  const dateNow = Date.now();
  if (u.pathname === "/expires-past.css") {
    headers.push(["date", new Date(dateNow).toUTCString()]);
    headers.push(["expires",
                  new Date(dateNow - 10000).toUTCString()]);
  }
  if (u.pathname === "/expires-invalid.css")
    headers.push(["expires", "0"]);
  if (u.pathname === "/expires-cap.css"
      || u.pathname === "/staticcap.css") {
    headers.push(["date", new Date(dateNow).toUTCString()]);
    headers.push(["expires",
                  new Date(dateNow + 10000).toUTCString()]);
  }
  if (u.pathname === "/pragma.css")
    headers.push(["pragma", "no-cache"]);
  if (u.pathname === "/nomcookie") {
    headers.push(["connection", "set-cookie"]);
    headers.push(["set-cookie", "session=secret"]);
  }
  if (u.pathname === "/nomvary.css") {
    headers.push(["proxy-connection", "vary"]);
    headers.push(["vary", "accept-encoding"]);
  }
  if (u.pathname === "/langvary.css"
      || u.pathname === "/staticvary.css")
    headers.push(["vary", "accept-language"]);
  // M1: non-HTTP-date Expires/Date (ISO syntax Date.parse
  // would honour) and the two legacy HTTP-date formats.
  if (u.pathname === "/expires-iso.css")
    headers.push(["expires", "2999-01-01"]);
  if (u.pathname === "/date-iso.css")
    headers.push(["date", "2999-01-01"]);
  if (u.pathname === "/expires-rfc850.css"
      || u.pathname === "/expires-asctime.css") {
    const d = new Date(Date.now() + 10000);
    const days = ["Sunday", "Monday", "Tuesday", "Wednesday",
                  "Thursday", "Friday", "Saturday"];
    const daysS = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri",
                   "Sat"];
    const mons = ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
                  "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    const pad = (n) => String(n).padStart(2, "0");
    const tod = pad(d.getUTCHours()) + ":" + pad(d.getUTCMinutes())
      + ":" + pad(d.getUTCSeconds());
    headers.push(["date", new Date().toUTCString()]);
    headers.push(["expires", u.pathname.endsWith("rfc850.css")
      ? days[d.getUTCDay()] + ", " + pad(d.getUTCDate()) + "-"
        + mons[d.getUTCMonth()] + "-"
        + String(d.getUTCFullYear()).slice(2) + " " + tod + " GMT"
      : daysS[d.getUTCDay()] + " " + mons[d.getUTCMonth()] + " "
        + String(d.getUTCDate()).padStart(2, " ") + " " + tod
        + " " + d.getUTCFullYear()]);
  }
  // M2: nominated guard + valid Expires / SWR grant.
  if (u.pathname === "/nomexpires") {
    headers.push(["connection", "set-cookie"]);
    headers.push(["set-cookie", "session=secret"]);
    headers.push(["date", new Date().toUTCString()]);
    headers.push(["expires",
                  new Date(Date.now() + 600000).toUTCString()]);
  }
  if (u.pathname === "/nomswr.css") {
    headers.push(["proxy-connection", "vary"]);
    headers.push(["vary", "accept-encoding"]);
  }
  // Anti-grant heuristic: nominated Set-Cookie + an old
  // Last-Modified + no explicit max-age.
  if (u.pathname === "/nomlm.css"
      || u.pathname === "/nomlm-maxage.css") {
    headers.push(["connection", "set-cookie"]);
    headers.push(["set-cookie", "session=secret"]);
    headers.push(["last-modified",
                  new Date(Date.now() - 86400000).toUTCString()]);
  }
  if (u.pathname === "/underscore.css")
    headers.push(["set_cookie", "session=secret"]);
  if (u.pathname === "/underscore-cc.css")
    headers.push(["cache_control", "no-store"]);
  if (u.pathname === "/big.css")
    headers.push(["content-length", "2000000"]);
  if (u.pathname === "/sse.css")
    headers.push(["content-type", "text/event-stream"]);
  if (u.pathname === "/stream.css"
      || u.pathname === "/streambig.css") {
    const big = u.pathname === "/streambig.css";
    const stream = new ReadableStream({
      start(controller) {
        controller.enqueue(new TextEncoder().encode(
          big ? "x".repeat(1100000) : "stream-body"));
        controller.close();
      }});
    return new Response(stream, { headers });
  }
  const ae = init && init.headers
    ? init.headers.get("accept-encoding") : null;
  return new Response(
    u.pathname === "/ae.css" ? "ae:" + ae
      : u.pathname === "/conc.css" ? "conc:" + (++concCount)
      : u.pathname === "/serial.css"
        ? "serial:" + (++serialCount)
      : "body:" + u.pathname,
    { status: u.pathname.startsWith("/static301") ? 301 : 200,
      headers });
};
async function call(path, headers) {
  const waits = [];
  const resp = await worker.fetch(
    new Request("https://www.example.com" + path,
                headers ? { headers } : undefined), env,
    { waitUntil(p) { waits.push(p); } });
  await Promise.all(waits);
  return resp;
}
function assert(cond, msg) { if (!cond) throw new Error(msg); }
// Health with NO target is 503 ok:false, like the core proxy.
let r = await call("/__tribox_entry_health");
assert(r.status === 503, "health without target is 503");
assert((await r.json()).ok === false, "health without target ok:false");
assert(fetchCalls.length === 0, "health contacts no backend");
// ready:true promotes; same-fence older-at rollback refused.
setDuty("machine-b", now);
r = await call("/__tribox_entry_health");
assert(r.status === 200, "health with valid target is 200");
r = await call("/");
assert(r.status === 200, "ready duty fetch");
assert(fetchCalls.at(-1).startsWith("https://b.example.org"),
       "fetched new duty");
const floor = JSON.parse(kv.get("fence_floor_v2"));
assert(floor.fence === 7 && floor.at === now
       && floor.duty === "machine-b", "floor stores fence+at+duty");
const before = fetchCalls.length;
setDuty("machine-a", now - 100);
r = await call("/");
assert(r.status === 503, "same-fence older-at rollback refused");
assert(fetchCalls.length === before, "rollback target not fetched");
// Stale policy: must-revalidate / stale-if-error=0 / dynamic
// public-max-age never served stale; explicit stale-if-error is.
setDuty("machine-b", now + 1);
for (const path of ["/app.css", "/zero.css", "/api", "/api2",
                    "/bad.css"]) {
  r = await call(path);
  assert(r.status === 200, "prime " + path);
  if (path === "/bad.css")
    assert(r.headers.get("cache-control") === "no-store",
           "malformed max-age=-5 served no-store");
}
mode = "down";
for (const path of ["/app.css", "/zero.css", "/api", "/bad.css"]) {
  r = await call(path);
  assert(r.status === 503, "no stale for " + path);
}
r = await call("/api2");
assert(r.status === 200, "explicit stale-if-error served");
assert((await r.text()) === "body:/api2", "stale body");
assert(r.headers.get("warning"), "stale warning header");
// Request no-store is refused the stale copy; no-cache and
// max-age=0 keep the stale-if-error exception.
r = await call("/api2", { "cache-control": "no-store" });
assert(r.status === 503, "request no-store refused stale copy");
r = await call("/api2", { "cache-control": "no-cache" });
assert(r.status === 200 && r.headers.get("warning"),
       "request no-cache keeps stale-if-error fallback");
r = await call("/api2", { "cache-control": "max-age=0" });
assert(r.status === 200 && r.headers.get("warning"),
       "request max-age=0 keeps stale-if-error fallback");
// Allowlist BEFORE floor: an unknown-duty / mismatched-base_url
// push with a HIGH fence/at must not advance the floor and lock
// out the next legitimate target below it.
mode = "ok";
const floorBefore = kv.get("fence_floor_v2");
kv.set("duty", JSON.stringify(
  { duty: "machine-z", fence: 8, at: now + 100, ready: true }));
r = await call("/");
assert(r.status === 503, "unknown duty refused");
assert(kv.get("fence_floor_v2") === floorBefore,
       "unknown duty did not advance floor");
kv.set("duty", JSON.stringify(
  { duty: "machine-a", fence: 8, at: now + 100, ready: true,
    base_url: "https://evil.example.org" }));
r = await call("/");
assert(r.status === 503, "mismatched base_url refused");
assert(kv.get("fence_floor_v2") === floorBefore,
       "mismatched base_url did not advance floor");
// Legitimate target below the poisoned fence/at still accepted.
kv.set("duty", JSON.stringify(
  { duty: "machine-a", fence: 8, at: now + 2, ready: true }));
r = await call("/");
assert(r.status === 200, "legit target after poisoned push");
assert(fetchCalls.at(-1).startsWith("https://a.example.org"),
       "fetched legit duty");
// Cache residuals, aligned with the core proxy: multi-Vary
// fields merged (language never crosses), request no-store
// never stored, request no-cache revalidates, delta-seconds /
// Age capped at 2^31, Accept-Encoding in the stale cache key.
mode = "ok";
r = await call("/lang.css", { "accept-language": "en" });
assert(r.status === 200, "prime lang.css");
r = await call("/nostore.css", { "cache-control": "no-store" });
assert(r.status === 200, "prime nostore.css");
assert(r.headers.get("cache-control") === "no-store",
       "request no-store answered no-store");
r = await call("/nocache.css");
assert(r.status === 200, "prime nocache.css");
r = await call("/ae.css", { "accept-encoding": "gzip" });
assert((await r.text()) === "ae:gzip", "prime ae gzip");
r = await call("/huge.css");
assert(r.status === 200, "prime huge.css");
assert(r.headers.get("cache-control")
         .includes("max-age=2147483648"),
       "huge max-age capped at 2^31 in emitted header");
assert(!r.headers.get("cache-control").includes(HUGE),
       "huge max-age not passed through");
for (const copy of cache.values()) {
  if ((copy.headers.get("x-tribox-stored-cc") || "")
        .includes(HUGE)) {
    const retain = Number(copy.headers.get("cache-control")
      .match(/max-age=([0-9]+)/)[1]);
    assert(Number.isFinite(retain)
             && retain <= 2147483648 + 3600,
           "huge lifetime retained finitely, not Infinity");
  }
}
r = await call("/huge-age.css");
assert(r.status === 200, "prime huge-age.css");
let callsBefore = fetchCalls.length;
r = await call("/nocache.css", { "cache-control": "no-cache" });
assert(r.status === 200 && fetchCalls.length === callsBefore + 1,
       "request no-cache revalidates upstream, no fresh hit");
mode = "down";
r = await call("/lang.css", { "accept-language": "fr" });
assert(r.status === 503,
       "multi-Vary language response never served stale");
r = await call("/nostore.css");
assert(r.status === 503, "request no-store copy never stored");
r = await call("/huge-age.css");
assert(r.status === 503, "huge Age ages response out, not stored");
r = await call("/ae.css", { "accept-encoding": "identity" });
assert(r.status === 503, "gzip variant not served to identity");
r = await call("/ae.css", { "accept-encoding": "gzip" });
assert(r.status === 200 && (await r.text()) === "ae:gzip",
       "matching Accept-Encoding variant served stale");
callsBefore = fetchCalls.length;
r = await call("/nocache.css", { "cache-control": "no-cache" });
assert(fetchCalls.length > callsBefore,
       "no-cache attempted revalidation before stale fallback");
assert(r.status === 200 && r.headers.get("warning"),
       "stale-if-error fallback after failed revalidation");
mode = "ok";
// Connection-nominated hop-by-hop headers stripped both ways,
// illegal nomination tokens do not throw, Proxy-Connection too.
r = await call("/conn.css", {
  "connection": "bad token, x-req-secret, close, x:y",
  "proxy-connection": "x-proxy-secret",
  "x-req-secret": "visitor-only", "x-proxy-secret": "v2",
  "x-public": "yes" });
assert(r.status === 200, "conn.css serves despite illegal token");
assert(!lastFetchHeaders.has("x-req-secret")
         && !lastFetchHeaders.has("x-proxy-secret")
         && !lastFetchHeaders.has("connection")
         && !lastFetchHeaders.has("proxy-connection")
         && lastFetchHeaders.get("x-public") === "yes",
       "request Connection-nominated header not forwarded");
assert(!r.headers.has("x-resp-secret")
         && !r.headers.has("connection")
         && !r.headers.has("proxy-connection")
         && r.headers.get("x-public") === "yes",
       "response Connection-nominated header not leaked");
// Duplicate lifetime directives take the strictest value, in
// the emitted header and in the stale decision; duplicate Age
// takes the maximum.
r = await call("/dupmax.css");
assert(r.status === 200, "prime dupmax.css");
const dupCc = r.headers.get("cache-control");
assert(dupCc.includes("max-age=0")
         && !dupCc.includes("max-age=3600")
         && dupCc.split("max-age=").length === 2,
       "duplicate max-age emitted once at the min: " + dupCc);
r = await call("/dupzero.css");
assert(r.status === 200, "prime dupzero.css");
assert(r.headers.get("cache-control").includes("stale-if-error=0")
         && !r.headers.get("cache-control")
              .includes("stale-if-error=3600"),
       "stale-if-error=0 not overturned in emitted header");
r = await call("/dupage.css");
assert(r.status === 200, "prime dupage.css");
assert(r.headers.get("age") === "1000",
       "duplicate Age emitted at the max");
mode = "down";
r = await call("/dupzero.css");
assert(r.status === 503,
       "stale-if-error=0 duplicate never served stale");
r = await call("/dupage.css");
assert(r.status === 503, "max duplicate Age ages response out");
mode = "ok";
// Connection-nominated Cache-Control is not a grant (dynamic
// -> no-store, never stored); nominated Set-Cookie still
// blocks the static grant (original headers, stricter).
r = await call("/conncc");
assert(r.status === 200, "prime conncc");
assert(r.headers.get("cache-control") === "no-store",
       "nominated Cache-Control not passed through as grant");
r = await call("/conncookie.css");
assert(r.status === 200, "prime conncookie.css");
assert(r.headers.get("cache-control") === "no-store",
       "nominated Set-Cookie blocks synthesised static grant");
assert(!r.headers.has("set-cookie"),
       "nominated Set-Cookie stripped downstream");
mode = "down";
r = await call("/conncc");
assert(r.status === 503, "nominated-CC copy never served stale");
r = await call("/conncookie.css");
assert(r.status === 503, "nominated-Set-Cookie copy not stored");
mode = "ok";
// Expires anti-cache + cap, response Pragma, nominated
// Set-Cookie/Vary and unkeyable Vary force no-store and are
// never stored; a still-valid Expires caps the grant at
// Expires-Date (static synthesis included).
for (const path of ["/expires-past.css", "/expires-invalid.css",
                    "/pragma.css", "/nomcookie", "/nomvary.css",
                    "/langvary.css", "/staticvary.css"]) {
  r = await call(path);
  assert(r.status === 200, "prime " + path);
  assert(r.headers.get("cache-control") === "no-store",
         "anti-cache no-store for " + path + ": "
           + r.headers.get("cache-control"));
}
r = await call("/expires-cap.css");
assert(r.status === 200, "prime expires-cap.css");
const capCc = r.headers.get("cache-control");
assert(Number(capCc.match(/max-age=([0-9]+)/)[1]) <= 10
         && Number(capCc.match(/s-maxage=([0-9]+)/)[1]) <= 10,
       "grant capped at Expires-Date: " + capCc);
r = await call("/staticcap.css");
assert(r.status === 200, "prime staticcap.css");
assert(Number(r.headers.get("cache-control")
         .match(/max-age=([0-9]+)/)[1]) <= 10,
       "static grant capped at Expires-Date: "
         + r.headers.get("cache-control"));
mode = "down";
for (const path of ["/expires-past.css", "/pragma.css",
                    "/nomvary.css", "/staticvary.css"]) {
  r = await call(path);
  assert(r.status === 503, "anti-cache copy never stored " + path);
}
mode = "ok";
// X-Forwarded-Host/Proto are set from the request URL at the
// edge, overwriting visitor-supplied values.
r = await call("/", { "x-forwarded-host": "evil.example",
                      "x-forwarded-proto": "http" });
assert(r.status === 200, "forwarded-headers fetch");
assert(lastFetchHeaders.get("x-forwarded-host")
         === "www.example.com",
       "x-forwarded-host set from request URL");
assert(lastFetchHeaders.get("x-forwarded-proto") === "https",
       "x-forwarded-proto set from request URL");
// M4: visitor Forwarded deleted; XFF set from
// cf-connecting-ip, or deleted when the edge did not supply
// one -- never the visitor's own chain.
r = await call("/", { "forwarded": "for=1.2.3.4;host=evil",
                      "x-forwarded-for": "1.2.3.4",
                      "cf-connecting-ip": "5.6.7.8" });
assert(r.status === 200, "forwarded-delete fetch");
assert(!lastFetchHeaders.has("forwarded"),
       "visitor Forwarded not forwarded");
assert(lastFetchHeaders.get("x-forwarded-for") === "5.6.7.8",
       "x-forwarded-for set from cf-connecting-ip");
r = await call("/", { "forwarded": "for=1.2.3.4",
                      "x-forwarded-for": "1.2.3.4" });
assert(!lastFetchHeaders.has("forwarded")
         && !lastFetchHeaders.has("x-forwarded-for"),
       "no cf-connecting-ip: visitor XFF deleted");
// Identity-header family deleted at the edge; cf-connecting-ip
// sets XFF and the original field is deleted with the rest.
const identityHeaders = ["x-real-ip", "x-client-ip",
  "client-ip", "cf-connecting-ip", "true-client-ip",
  "fastly-client-ip", "x-forwarded-port", "x-forwarded-ssl",
  "x-forwarded-server", "x-forwarded-scheme",
  "x-forwarded-protocol", "x-original-host",
  "x-original-url"];
{
  const spoof = { "cf-connecting-ip": "5.6.7.8" };
  for (const h of identityHeaders)
    if (!(h in spoof)) spoof[h] = "203.0.113.9";
  // Underscore AND mixed "-"/"_" spellings fold into the
  // same CGI variable: deleted by normalised name too,
  // incl. x-forwarded_for / x_forwarded-host variants.
  const underscoreHeaders = identityHeaders.map(
    h => h.replaceAll("-", "_")).concat(
    ["x_forwarded_for", "x_forwarded_host",
     "x_forwarded_proto"]);
  const mixedHeaders = [];
  for (const h of identityHeaders) {
    mixedHeaders.push(h.replace("-", "_"));
    const i = h.lastIndexOf("-");
    mixedHeaders.push(h.slice(0, i) + "_" + h.slice(i + 1));
  }
  mixedHeaders.push("x-forwarded_for", "x_forwarded-host",
                    "x-forwarded_proto", "cf-connecting_ip",
                    "cf_connecting-ip");
  for (const h of underscoreHeaders.concat(mixedHeaders))
    spoof[h] = "203.0.113.9";
  r = await call("/", spoof);
  assert(r.status === 200, "identity-delete fetch");
  for (const h of identityHeaders.concat(underscoreHeaders,
                                         mixedHeaders))
    assert(!lastFetchHeaders.has(h),
           "identity header deleted: " + h);
  assert(lastFetchHeaders.get("x-forwarded-for") === "5.6.7.8",
         "x-forwarded-for set from cf-connecting-ip, original deleted");
  assert(lastFetchHeaders.get("x-forwarded-proto") === "https",
         "x-forwarded-proto set by entry, underscore copy deleted");
}
// Trim-empty Cache-Control counts as absent: static grant /
// dynamic no-store, never an empty header emitted.
r = await call("/emptycc.css");
assert(r.headers.get("cache-control")
         === "public, max-age=300, stale-if-error=3600",
       "empty CC static grant: " + r.headers.get("cache-control"));
r = await call("/emptycc");
assert(r.headers.get("cache-control") === "no-store",
       "empty CC dynamic no-store: "
         + r.headers.get("cache-control"));
// Successful write invalidates the stale copy (all variants,
// via the per-URI generation in the stale key); same-origin
// Location/Content-Location too, cross-origin does not.
async function callMethod(path, method) {
  const waits = [];
  const resp = await worker.fetch(
    new Request("https://www.example.com" + path,
                { method, body: "data" }), env,
    { waitUntil(p) { waits.push(p); } });
  await Promise.all(waits);
  return resp;
}
r = await call("/inv.css", { "accept-encoding": "gzip" });
assert(r.status === 200, "prime inv.css gzip");
r = await call("/inv.css", { "accept-encoding": "br" });
assert(r.status === 200, "prime inv.css br");
mode = "down";
r = await call("/inv.css", { "accept-encoding": "gzip" });
assert(r.status === 200 && r.headers.get("warning"),
       "inv.css stale before write");
mode = "ok";
r = await callMethod("/inv.css", "POST");
assert(r.status === 200, "write inv.css succeeds");
mode = "down";
for (const ae of ["gzip", "br"]) {
  r = await call("/inv.css", { "accept-encoding": ae });
  assert(r.status === 503,
         "write invalidated inv.css variant " + ae);
}
mode = "ok";
r = await call("/loc2.css");
r = await call("/loc3.css");
r = await call("/xloc.css");
r = await callMethod("/submit-loc", "POST");
assert(r.status === 200, "write with Location succeeds");
r = await callMethod("/submit-xloc", "POST");
assert(r.status === 200, "write with cross-origin Location");
mode = "down";
r = await call("/loc2.css");
assert(r.status === 503, "same-origin Location invalidated");
r = await call("/loc3.css");
assert(r.status === 503,
       "same-origin Content-Location invalidated");
r = await call("/xloc.css");
assert(r.status === 200 && r.headers.get("warning"),
       "cross-origin Location does not invalidate");
mode = "ok";
// In-flight pre-write GET: captured the old generation, so
// its copy stores under the old-generation key and is never
// served stale after the write bumped the generation.
mode = "delay-inv";
delayedResolve = null;
{
  const waits = [];
  const pending = worker.fetch(
    new Request("https://www.example.com/inv2.css"), env,
    { waitUntil(p) { waits.push(p); } });
  for (let i = 0; i < 200 && !delayedResolve; i++)
    await new Promise(res => setTimeout(res, 5));
  assert(delayedResolve, "delayed GET reached upstream");
  mode = "ok";
  r = await callMethod("/inv2.css", "POST");
  assert(r.status === 200, "write during in-flight GET");
  delayedResolve();
  r = await pending;
  await Promise.all(waits);
  assert(r.status === 200
           && (await r.text()) === "old-inv",
         "in-flight GET body still delivered");
}
mode = "down";
r = await call("/inv2.css");
assert(r.status === 503,
       "pre-write in-flight copy never served stale");
mode = "ok";
// Concurrent older response must not overwrite a newer
// stored copy: tamper the stored copy's stored-at into the
// future, fetch again (visitor gets the new body), and the
// stale serve must still be the newer-stored first copy.
r = await call("/conc.css");
assert((await r.text()) === "conc:1", "prime conc.css");
for (const [k, copy] of cache.entries()) {
  if (k.includes("conc.css")) {
    const headers = new Headers(copy.headers);
    headers.set("x-tribox-stored-at",
                String(Date.now() / 1000 + 1000));
    cache.set(k, new Response(await copy.clone().text(),
                              { status: 200, headers }));
  }
}
r = await call("/conc.css");
assert((await r.text()) === "conc:2",
       "second conc.css fetch served to visitor");
mode = "down";
r = await call("/conc.css");
assert(r.status === 200 && (await r.text()) === "conc:1",
       "older concurrent copy did not overwrite newer stored");
mode = "ok";
// Strict lifetime quotes / garbage Cache-Control / malformed
// Age: no-store, never stored, malformed Age stripped.  One
// properly closed quoted lifetime is legal and stale-serves.
for (const path of ["/badquote.css", "/badquote2.css",
                    "/garbage.css", "/garbage2.css",
                    "/badage.css", "/badage2.css"]) {
  r = await call(path);
  assert(r.status === 200, "prime " + path);
  assert(r.headers.get("cache-control") === "no-store",
         "malformed CC/Age no-store for " + path + ": "
           + r.headers.get("cache-control"));
  assert(!r.headers.has("age"),
         "malformed Age stripped for " + path);
}
r = await call("/goodquote.css");
assert(r.status === 200, "prime goodquote.css");
mode = "down";
for (const path of ["/badquote.css", "/badquote2.css",
                    "/garbage.css", "/garbage2.css",
                    "/badage.css", "/badage2.css"]) {
  r = await call(path);
  assert(r.status === 503, "malformed copy never stored " + path);
}
r = await call("/goodquote.css");
assert(r.status === 200 && r.headers.get("warning"),
       "closed quoted lifetime stale-serves");
mode = "ok";
// staleFallback re-reads the generation before deciding: a
// write that lands while this GET is retrying upstream must
// refuse the pre-write stale copy captured at request start.
r = await call("/racegen.css");
assert(r.status === 200, "prime racegen.css");
mode = "delay-down";
delayedReject = null;
{
  const waits = [];
  const pending = worker.fetch(
    new Request("https://www.example.com/racegen.css"), env,
    { waitUntil(p) { waits.push(p); } });
  for (let i = 0; i < 200 && !delayedReject; i++)
    await new Promise(res => setTimeout(res, 5));
  assert(delayedReject, "delayed GET reached upstream");
  mode = "ok";
  r = await callMethod("/racegen.css", "POST");
  assert(r.status === 200, "write during retrying GET");
  mode = "down";
  delayedReject();
  r = await pending;
  await Promise.all(waits);
  assert(r.status === 503,
         "generation re-read refuses pre-write stale");
}
mode = "ok";
// Same-isolate store serialisation by stale key: the first
// store's put is held open while a second (newer) response
// stores; the older put must not land last and overwrite.
{
  let releasePut;
  cachePutGate = new Promise(res => { releasePut = res; });
  const waits1 = [];
  const first = await worker.fetch(
    new Request("https://www.example.com/serial.css"), env,
    { waitUntil(p) { waits1.push(p); } });
  assert((await first.text()) === "serial:1", "prime serial:1");
  for (let i = 0; i < 200 && serialPutCount < 1; i++)
    await new Promise(res => setTimeout(res, 5));
  assert(serialPutCount >= 1, "first serial put started");
  const waits2 = [];
  const second = await worker.fetch(
    new Request("https://www.example.com/serial.css"), env,
    { waitUntil(p) { waits2.push(p); } });
  assert((await second.text()) === "serial:2", "fetch serial:2");
  await new Promise(res => setTimeout(res, 30));
  releasePut();
  cachePutGate = null;
  await Promise.all(waits1.concat(waits2));
}
mode = "down";
r = await call("/serial.css");
assert(r.status === 200 && (await r.text()) === "serial:2",
       "serialised store keeps the newer copy");
mode = "ok";
// Shared normalisation: multiple Location values split,
// same host across scheme, userinfo / trailing dot /
// unreserved percent-decoding share one key+generation.
async function callUrl(url, method) {
  const waits = [];
  const resp = await worker.fetch(
    new Request(url, method
      ? { method, body: "data" } : undefined), env,
    { waitUntil(p) { waits.push(p); } });
  await Promise.all(waits);
  return resp;
}
r = await call("/norm.css");
r = await call("/norm2.css");
r = await callMethod("/submit-norm", "POST");
assert(r.status === 200, "write with multiple Location values");
mode = "down";
for (const path of ["/norm.css", "/norm2.css"]) {
  r = await call(path);
  assert(r.status === 503,
         "split Location invalidated " + path);
}
mode = "ok";
r = await callUrl("http://www.example.com/cross.css");
assert(r.status === 200, "prime cross.css over http");
r = await callUrl("https://www.example.com./dot.css");
assert(r.status === 200, "prime dot.css trailing-dot host");
mode = "down";
r = await call("/cross.css");
assert(r.status === 200 && r.headers.get("warning"),
       "same host across scheme shares the stale copy");
r = await call("/dot.css");
assert(r.status === 200 && r.headers.get("warning"),
       "trailing-dot host shares the stale copy");
mode = "ok";
r = await callMethod("/cross.css", "POST");
r = await callMethod("/dot.css", "POST");
mode = "down";
r = await callUrl("http://www.example.com/cross.css");
assert(r.status === 503, "https write invalidates http copy");
r = await callUrl("https://www.example.com./dot.css");
assert(r.status === 503, "plain-host write invalidates dot copy");
mode = "ok";
r = await call("/%63ross.css");
assert(r.status === 200, "prime percent-encoded cross.css");
mode = "down";
r = await call("/cross.css");
assert(r.status === 200 && r.headers.get("warning"),
       "unreserved percent spelling shares the stale copy");
mode = "ok";
// Dot piece in the visitor path: 400 no-store before any
// backend contact, judged on collapsedPath in the
// base-url order (encoded separator split first, then
// each piece's own ;params).  Plain/percent dot segments
// are already resolved by the URL parser and never reach
// the check; params-hidden and separator-spliced forms
// are what it refuses.  Near misses stay legal.
callsBefore = fetchCalls.length;
for (const path of ["/a/..;x/app.css", "/a%2f../app.css",
                    "/a;b%2f..", "/a/..%3bx/app.css",
                    "/%2e%2e;x/app.css", "/x/..;y/"
                      + "__tribox_entry_health"]) {
  r = await call(path);
  assert(r.status === 400
         && r.headers.get("cache-control") === "no-store",
         "dot-piece visitor path refused: " + path);
}
assert(fetchCalls.length === callsBefore,
       "dot-piece path contacts no backend");
for (const path of ["/a;..%2fb.css", "/a;b%2f;..",
                    "/a/;..", "/a/...;x", "/a/..a;x",
                    "/a%2fb.css", "/%2f"]) {
  r = await call(path);
  assert(r.status === 200,
         "near-miss visitor path legal: " + path);
}
// Piece-aware Location invalidation: params-hidden and
// separator-spliced Location spellings invalidate the
// stored copy, including residual-empty-piece spellings
// that used to normalise to a "//" key; a near-miss or
// encoded-separator Location does not.
r = await call("/dotloc.css");
r = await call("/dotloc2.css");
r = await call("/dotloc3.css");
r = await call("/a/dotloc4.css");
r = await call("/dotloc5.css");
r = await call("/a/dotnear.css");
r = await call("/a/dotnear2.css");
r = await callMethod("/submit-dotloc", "POST");
assert(r.status === 200, "write with dot-piece Location");
r = await callMethod("/submit-dotloc2", "POST");
assert(r.status === 200, "write with spliced Location");
r = await callMethod("/submit-dotloc3", "POST");
assert(r.status === 200,
       "write with leading-residual Location");
r = await callMethod("/submit-dotloc4", "POST");
assert(r.status === 200,
       "write with middle-residual Location");
r = await callMethod("/submit-dotloc5", "POST");
assert(r.status === 200, "write with pop-residual Location");
r = await callMethod("/submit-dotnear", "POST");
assert(r.status === 200, "write with near-miss Location");
r = await callMethod("/submit-dotnear2", "POST");
assert(r.status === 200,
       "write with encoded-separator Location");
mode = "down";
for (const path of ["/dotloc.css", "/dotloc2.css",
                    "/dotloc3.css", "/a/dotloc4.css",
                    "/dotloc5.css"]) {
  r = await call(path);
  assert(r.status === 503,
         "dot-piece Location invalidated " + path);
}
r = await call("/a/dotnear.css");
assert(r.status === 200 && r.headers.get("warning"),
       "near-miss Location does not invalidate");
r = await call("/a/dotnear2.css");
assert(r.status === 200 && r.headers.get("warning"),
       "encoded-separator Location does not invalidate");
mode = "ok";
// Anti-grant heuristic: nominated Set-Cookie + Last-Modified
// + must-revalidate (no explicit max-age) is no-store; an
// explicit max-age=0 disables heuristic freshness and passes.
r = await call("/nomlm.css");
assert(r.headers.get("cache-control") === "no-store",
       "nominated guard + Last-Modified heuristic no-store: "
         + r.headers.get("cache-control"));
r = await call("/nomlm-maxage.css");
assert(r.headers.get("cache-control")
         === "must-revalidate, max-age=0",
       "explicit max-age=0 heuristic passthrough: "
         + r.headers.get("cache-control"));
// M1: ISO Expires/Date are invalid HTTP-dates -> anti-cache
// no-store, never stored; RFC 850 / asctime Expires are
// valid and cap the grant at ~10s.
for (const path of ["/expires-iso.css", "/date-iso.css",
                    "/nomexpires", "/nomswr.css"]) {
  r = await call(path);
  assert(r.status === 200, "prime " + path);
  assert(r.headers.get("cache-control") === "no-store",
         "strict-date/anti-grant no-store for " + path + ": "
           + r.headers.get("cache-control"));
}
for (const path of ["/expires-rfc850.css",
                    "/expires-asctime.css"]) {
  r = await call(path);
  assert(r.status === 200, "prime " + path);
  const capped = Number(r.headers.get("cache-control")
    .match(/max-age=([0-9]+)/)[1]);
  assert(capped <= 10, "legacy HTTP-date Expires caps grant "
         + path + ": " + r.headers.get("cache-control"));
}
// M3: static 301 without upstream CC gets no invented
// grant; explicit upstream CC passes through unchanged.
r = await call("/static301.css");
assert(r.status === 301, "static 301 status");
assert(r.headers.get("cache-control") === "no-store",
       "static 301 synthesised grant refused");
r = await call("/static301cc.css");
assert(r.status === 301, "static 301cc status");
assert(r.headers.get("cache-control") === "public, max-age=60",
       "static 301 explicit CC passthrough");
mode = "down";
for (const path of ["/expires-iso.css", "/date-iso.css",
                    "/nomswr.css"]) {
  r = await call(path);
  assert(r.status === 503, "anti copy never stored " + path);
}
mode = "ok";
// Unsolicited 101 (no Upgrade in the request): attempt
// failure -- GET retries then degrades, a write is never
// replayed, and a stale copy beats a 101-ing duty.
callsBefore = fetchCalls.length;
r = await call("/ws");
assert(r.status === 503, "unsolicited 101 degrades, not served");
assert(fetchCalls.length === callsBefore + 3,
       "unsolicited 101 retried as attempt failure");
callsBefore = fetchCalls.length;
{
  const waits = [];
  r = await worker.fetch(
    new Request("https://www.example.com/ws",
                { method: "POST", body: "data" }), env,
    { waitUntil(p) { waits.push(p); } });
  await Promise.all(waits);
}
assert(r.status === 503, "unsolicited 101 write degrades");
assert(fetchCalls.length === callsBefore + 1,
       "unsolicited 101 write never replayed");
mode = "switch101";
r = await call("/api2");
assert(r.status === 200 && r.headers.get("warning"),
       "stale copy served when duty answers unsolicited 101");
// Status outside 200-599 (999 / non-101 1xx): the core
// failure path, never an uncaught new Response throw.
// GET retries then stale/degrades; a write is never
// replayed and does not invalidate (its Location names
// the primed /api2 copy, which must survive).
mode = "status999";
callsBefore = fetchCalls.length;
r = await call("/never999.css");
assert(r.status === 503
       && r.headers.get("cache-control") === "no-store",
       "999 GET degrades no-store, not served/thrown");
assert(fetchCalls.length === callsBefore + 3,
       "999 GET retried as attempt failure");
callsBefore = fetchCalls.length;
r = await call("/api2");
assert(r.status === 200 && r.headers.get("warning"),
       "stale copy served when duty answers 999");
assert(fetchCalls.length === callsBefore + 3,
       "999 GET retried before stale fallback");
callsBefore = fetchCalls.length;
r = await callMethod("/api2", "POST");
assert(r.status === 503
       && r.headers.get("cache-control") === "no-store",
       "999 POST degrades no-store, not served/thrown");
assert(fetchCalls.length === callsBefore + 1,
       "999 POST never replayed");
mode = "down";
r = await call("/api2");
assert(r.status === 200 && r.headers.get("warning"),
       "999 write did not invalidate the stale copy");
mode = "status199";
callsBefore = fetchCalls.length;
r = await call("/never199.css");
assert(r.status === 503
       && r.headers.get("cache-control") === "no-store",
       "199 GET degrades no-store, not served/thrown");
assert(fetchCalls.length === callsBefore + 3,
       "199 GET retried as attempt failure");
// Custom method upper-cased like the core (the runtime
// only upper-cases standard methods): "purge" reaches
// the duty as PURGE; lower-case connect/trace are still
// refused 501 before any backend contact.
mode = "ok";
{
  const waits = [];
  r = await worker.fetch(
    new Request("https://www.example.com/custom-method",
                { method: "purge", body: "x" }), env,
    { waitUntil(p) { waits.push(p); } });
  await Promise.all(waits);
}
assert(r.status === 200, "custom method dispatched");
assert(lastFetchMethod === "PURGE",
       "custom method upper-cased upstream: "
         + lastFetchMethod);
callsBefore = fetchCalls.length;
for (const method of ["connect", "trace"]) {
  const refused = await worker.fetch(
    { method, url: "https://www.example.com/x",
      headers: new Headers() },
    env, { waitUntil() {} });
  assert(refused.status === 501
         && refused.headers.get("cache-control")
            === "no-store",
         "lower-case " + method + " refused 501 no-store");
}
assert(fetchCalls.length === callsBefore,
       "lower-case connect/trace never fetched");
// Accept-Encoding key normalisation, core parity: case,
// spacing around commas/;/= and exact duplicates do not
// split the variant; token order still does.
r = await call("/ae.css",
  { "accept-encoding": "GZip , BR ; q = 0.8 , gzip" });
assert(r.status === 200, "prime ae normalised variant");
await r.text();
mode = "down";
r = await call("/ae.css",
               { "accept-encoding": "gzip,br;q=0.8" });
assert(r.status === 200 && r.headers.get("warning"),
       "normalised Accept-Encoding spelling shares stale");
r = await call("/ae.css",
               { "accept-encoding": "br;q=0.8,gzip" });
assert(r.status === 503,
       "reordered Accept-Encoding is a different variant");
mode = "ok";
// WebSocket 101 returned AS-IS: webSocket handle preserved,
// Cache-Control not rewritten, no new Response reconstruction.
r = await call("/ws", { "upgrade": "websocket" });
assert(r.status === 101, "101 status preserved");
assert(r.webSocket && r.webSocket.id === "ws-1",
       "101 webSocket handle preserved");
assert(r.headers.get("cache-control") === "public, max-age=300",
       "101 Cache-Control untouched");
// KV get failure: stale/degraded, never a thrown 500.
kvGetFails = true;
r = await call("/api2");
assert(r.status === 200 && r.headers.get("warning"),
       "KV get failure serves stale copy");
r = await call("/never.css");
assert(r.status === 503, "KV get failure degrades, not 500");
r = await call("/__tribox_entry_health");
assert(r.status === 503, "KV get failure health is 503");
kvGetFails = false;
// Floor-only KV get failure (duty readable, floor not): the
// rollback check cannot run, so refuse + stale/degraded.
kvFloorGetFails = true;
r = await call("/api2");
assert(r.status === 200 && r.headers.get("warning"),
       "floor KV failure serves stale");
callsBefore = fetchCalls.length;
r = await call("/");
assert(r.status === 503 && fetchCalls.length === callsBefore,
       "floor KV failure degrades without fetching duty");
kvFloorGetFails = false;
// Floor put failure is best-effort: the validated duty still
// serves, and the write is retried on the next request.
kvPutFails = true;
kv.set("duty", JSON.stringify(
  { duty: "machine-b", fence: 9, at: now + 10, ready: true }));
r = await call("/");
assert(r.status === 200, "floor put failure still serves duty");
assert(fetchCalls.at(-1).startsWith("https://b.example.org"),
       "fetched duty despite floor put failure");
assert(JSON.parse(kv.get("fence_floor_v2")).fence === 8,
       "floor unchanged while put fails");
kvPutFails = false;
r = await call("/");
assert(r.status === 200, "duty serves after put recovers");
assert(JSON.parse(kv.get("fence_floor_v2")).fence === 9,
       "floor write retried and landed");
// Legacy duty-less floor at the same fence+at is rewritten
// WITH the duty, so an ambiguous same-fence/at replay naming
// the other duty is refused (core TargetStore parity).
kv.set("fence_floor_v2",
       JSON.stringify({ fence: 10, at: now + 20 }));
kv.set("duty", JSON.stringify(
  { duty: "machine-a", fence: 10, at: now + 20, ready: true }));
r = await call("/");
assert(r.status === 200, "legacy floor target serves");
assert(JSON.parse(kv.get("fence_floor_v2")).duty === "machine-a",
       "legacy floor rewritten with duty at same fence/at");
kv.set("duty", JSON.stringify(
  { duty: "machine-b", fence: 10, at: now + 20, ready: true }));
callsBefore = fetchCalls.length;
r = await call("/");
assert(r.status === 503, "ambiguous same-fence/at replay refused");
assert(fetchCalls.length === callsBefore,
       "ambiguous replay target not fetched");
// Corrupt fence_floor_v2: present-but-invalid is fail-closed
// (stale/degraded, target NOT fetched, floor NOT silently
// reset to the legacy value or 0).  Five corruption shapes:
// unparseable JSON, negative fence, fence above MAX_FENCE,
// non-finite at, non-string duty.  A legacy fence_floor=0 sits
// beside them: falling through to it would accept the target.
kv.set("fence_floor", "0");
kv.set("duty", JSON.stringify(
  { duty: "machine-a", fence: 11, at: now + 30, ready: true }));
const corruptFloors = [
  "not-json{",
  JSON.stringify({ fence: -1, at: now, duty: "machine-a" }),
  JSON.stringify({ fence: 1000000001, at: now, duty: "machine-a" }),
  '{"fence":11,"at":1e999,"duty":"machine-a"}',
  JSON.stringify({ fence: 11, at: now, duty: 123 }),
];
for (const corrupt of corruptFloors) {
  kv.set("fence_floor_v2", corrupt);
  callsBefore = fetchCalls.length;
  r = await call("/");
  assert(r.status === 503,
         "corrupt floor degrades: " + corrupt);
  assert(fetchCalls.length === callsBefore,
         "corrupt floor target not fetched: " + corrupt);
  assert(kv.get("fence_floor_v2") === corrupt,
         "corrupt floor not silently reset: " + corrupt);
}
// Only a MISSING v2 reads the legacy floor.
kv.delete("fence_floor_v2");
kv.set("fence_floor", "10");
r = await call("/");
assert(r.status === 200, "missing v2 + valid legacy serves");
assert(JSON.parse(kv.get("fence_floor_v2")).fence === 11,
       "legacy floor upgraded to v2 on accepted push");
// Present-but-corrupt legacy is fail-closed too, not 0.
kv.delete("fence_floor_v2");
kv.set("fence_floor", "abc");
kv.set("duty", JSON.stringify(
  { duty: "machine-a", fence: 12, at: now + 40, ready: true }));
callsBefore = fetchCalls.length;
r = await call("/");
assert(r.status === 503 && fetchCalls.length === callsBefore,
       "corrupt legacy floor degrades without fetching");
// Both missing: genuine first run serves and writes the floor.
kv.delete("fence_floor");
r = await call("/");
assert(r.status === 200, "no floor at all is a first run");
assert(JSON.parse(kv.get("fence_floor_v2")).fence === 12,
       "first run writes v2 floor");

// Visitor audit 8必修 (Worker): underscore guard variants,
// // collapse, malformed request CC / GET-with-body strictest,
// bump retry + tombstone, stale directives preserved (no
// invented public), store admission size/SSE/streaming.
mode = "ok";
for (const path of ["/underscore.css", "/underscore-cc.css"]) {
  r = await call(path);
  assert(r.status === 200, "prime " + path);
  assert(r.headers.get("cache-control") === "no-store",
         "underscore guard variant no-store " + path + ": "
           + r.headers.get("cache-control"));
  assert(r.headers.get("set_cookie") === null
         && r.headers.get("cache_control") === null,
         "underscore variant deleted " + path);
}
r = await call("//slash.css");
assert(r.status === 200, "prime //slash.css collapsed");
assert(fetchCalls.at(-1).endsWith("/slash.css")
       && !fetchCalls.at(-1).includes("//slash"),
       "// collapsed before fetch: " + fetchCalls.at(-1));
for (const path of ["/bump.css", "/bump2.css", "/big.css",
                    "/sse.css", "/stream.css",
                    "/streambig.css", "/api3"]) {
  r = await call(path);
  assert(r.status === 200, "prime audit " + path);
  await r.text();
}
mode = "down";
for (const path of ["/underscore.css", "/underscore-cc.css",
                    "/big.css", "/sse.css",
                    "/streambig.css"]) {
  r = await call(path);
  assert(r.status === 503,
         "never stored (variant/size/SSE/stream) " + path);
}
r = await call("/stream.css");
assert(r.status === 200
       && (await r.text()) === "stream-body",
       "unknown-length in-cap stream stored via bounded buffer");
r = await call("/slash.css");
assert(r.status === 200 && r.headers.get("warning"),
       "// spelling shares the collapsed stale copy");
assert(r.headers.get("cache-control").includes("public"),
       "synthesised static public preserved on stale serve: "
         + r.headers.get("cache-control"));
r = await call("/api3");
assert(r.status === 200 && r.headers.get("warning"),
       "dynamic explicit-stale served");
{
  const staleCc = r.headers.get("cache-control");
  assert(!staleCc.includes("public"),
         "stale serve invents no public: " + staleCc);
  assert(staleCc.includes("must-revalidate")
         && staleCc.includes("max-age=0")
         && staleCc.includes("stale-if-error="),
         "stale serve preserves original directives: "
           + staleCc);
}
// Malformed request CC and GET-with-body: strictest, no stale.
for (const headers of [
    { "cache-control": "max-age=-5" },
    { "cache-control": "public junk" },
    { "cache_control": "no-store" },
    { "content-length": "5" }]) {
  r = await call("/api3", headers);
  assert(r.status === 503,
         "malformed/body request refused stale: "
           + JSON.stringify(headers));
}
// Bump retry: two put failures, third lands, write invalidates.
mode = "ok";
genPutFailures = 2;
r = await callMethod("/bump.css", "POST");
assert(r.status === 200, "write bump.css succeeds");
assert(genPutFailures === 0, "bump retried until it landed");
mode = "down";
r = await call("/bump.css");
assert(r.status === 503, "retried bump invalidated stale copy");
// Bump tombstone: every put fails, same isolate still refuses
// the pre-write copy; a post-write copy stores under the
// tombstone generation and serves stale normally.
mode = "ok";
genPutFailures = 99;
r = await callMethod("/bump2.css", "POST");
assert(r.status === 200, "write bump2.css succeeds");
mode = "down";
r = await call("/bump2.css");
assert(r.status === 503,
       "tombstone refuses pre-write stale in same isolate");
mode = "ok";
genPutFailures = 0;
r = await call("/bump2.css");
assert(r.status === 200, "post-write prime under tombstone");
mode = "down";
r = await call("/bump2.css");
assert(r.status === 200 && r.headers.get("warning"),
       "post-write copy servable under tombstone generation");
// Visitor audit 2 (Worker discarded bodies): bad-status /
// 502 retry / stale-replaces-error bodies are cancelled
// guarded and NEVER awaited; requested 101 and the final
// 502 body are the visitor's and are never cancelled.
mode = "ok";
r = await call("/cancel-stale.css");
assert(r.status === 200, "prime cancel-stale.css");
await r.text();
// Bad status 999, no stale: every attempt discarded, and
// cancel throw / reject / hang neither fails nor delays
// the degraded answer (an awaited hang would time out).
mode = "cancel-bad999";
cancelLog = []; cancelBehaviour = ["throw", "reject", "hang"];
callsBefore = fetchCalls.length;
r = await call("/never-cancel999.css");
assert(r.status === 503
       && r.headers.get("cache-control") === "no-store",
       "999 with hostile cancel still degrades no-store");
assert(fetchCalls.length === callsBefore + 3,
       "999 hostile-cancel retried as attempt failure");
assert(cancelLog.length === 3
       && cancelLog.every(x => x === "bad999"),
       "999 retry+final bodies all discard-cancelled: "
         + cancelLog);
// 502 retries + stale wins: all three upstream error
// bodies discarded, stale copy served.
mode = "cancel-502";
cancelLog = []; cancelControllers = [];
r = await call("/cancel-stale.css");
assert(r.status === 200 && r.headers.get("warning"),
       "stale served over 502s (cancel scenario)");
assert(cancelLog.length === 3
       && cancelLog.every(x => x === "502"),
       "502 retry+stale-discarded bodies cancelled: "
         + cancelLog);
assert((await r.text()) === "body:/cancel-stale.css",
       "stale body intact after upstream cancels");
// 502 final, no stale: first two attempts cancelled, the
// final body is the visitor's -- not cancelled, readable.
cancelLog = []; cancelControllers = [];
r = await call("/never-cancel502.css");
assert(r.status === 502
       && r.headers.get("cache-control") === "no-store",
       "final 502 served no-store");
assert(cancelLog.length === 2,
       "only retried 502 bodies cancelled, final kept: "
         + cancelLog);
cancelControllers.at(-1).close();
assert((await r.text()) === "bad-gateway",
       "final 502 body readable, never cancelled");
// Write 502: sent, never replayed, final body kept.
cancelLog = []; cancelControllers = [];
callsBefore = fetchCalls.length;
r = await callMethod("/submit-cancel502", "POST");
assert(r.status === 502
       && r.headers.get("cache-control") === "no-store",
       "write 502 final served no-store");
assert(fetchCalls.length === callsBefore + 1,
       "write 502 never replayed (cancel scenario)");
assert(cancelLog.length === 0,
       "write final 502 body never cancelled");
cancelControllers.at(-1).close();
assert((await r.text()) === "bad-gateway",
       "write final 502 body readable");
// Requested-upgrade 101: returned as-is, body/socket
// never cancelled.
mode = "cancel-101";
cancelLog = [];
r = await call("/ws-cancel", { "upgrade": "websocket" });
assert(r.status === 101 && r.webSocket
       && r.webSocket.id === "ws-cancel",
       "requested 101 passthrough (cancel scenario)");
assert(cancelLog.length === 0,
       "requested 101 body never cancelled");
mode = "ok";
kv.delete("duty");
r = await call("/__tribox_entry_health");
assert(r.status === 503, "health after target removed is 503");
console.log("WORKER_HARNESS_OK");
"""
        with tempfile.TemporaryDirectory() as td:
            worker_path = Path(td, "entry-worker.mjs")
            worker_path.write_text(worker)
            check = subprocess.run([node, "--check", str(worker_path)],
                                   capture_output=True, text=True,
                                   timeout=30)
            self.assertEqual(check.returncode, 0, check.stderr)
            Path(td, "harness.mjs").write_text(harness)
            run = subprocess.run(
                [node, str(Path(td, "harness.mjs"))],
                capture_output=True, text=True, timeout=30)
            self.assertEqual(run.returncode, 0,
                             run.stdout + run.stderr)
            self.assertIn("WORKER_HARNESS_OK", run.stdout)




class TestVisitorBoundedEntry(unittest.TestCase):
    """Bounded core entry: connection slots + health reserve,
    head total deadline/cap, body total/min-rate, Expect
    handling, upstream total deadline, Worker fetch/KV/Cache
    deadlines, bounded state-file reads, forwarded proto."""

    def _store(self):
        store = ep.TargetStore(UPSTREAMS, max_age=3600,
                               clock=lambda: NOW)
        store.offer(payload("machine-a", ready=True), now=NOW)
        return store

    def _proxy(self, transport, **kw):
        return make_proxy(self._store(), transport, **kw)

    def _serve(self, proxy, **kw):
        server = ep.create_entry_server(
            "127.0.0.1", 0, proxy, **kw)
        threading.Thread(target=server.serve_forever,
                         daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server

    @staticmethod
    def _recv_all(sock, timeout=5):
        sock.settimeout(timeout)
        data = b""
        try:
            while True:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                data += chunk
        except (ConnectionResetError, socket.timeout):
            pass
        return data

    def _raw(self, port, payload_bytes, timeout=5):
        with socket.create_connection(
                ("127.0.0.1", port), timeout=timeout) as sock:
            sock.sendall(payload_bytes)
            return self._recv_all(sock, timeout)

    # -- bounded server + health reserve -----------------------
    def test_max_concurrent_shed_503_health_reserve(self):
        entered = threading.Event()
        release = threading.Event()
        self.addCleanup(release.set)

        def transport(target, method, path, headers, body):
            if path == "/slow":
                entered.set()
                release.wait(10)
            return 200, {}, iter([b"ok"])

        server = self._serve(self._proxy(transport),
                             max_concurrent=1, health_reserve=1)
        port = server.server_address[1]
        slow = socket.create_connection(("127.0.0.1", port),
                                        timeout=5)
        self.addCleanup(slow.close)
        slow.sendall(b"GET /slow HTTP/1.1\r\nHost: x\r\n"
                     b"Connection: close\r\n\r\n")
        self.assertTrue(entered.wait(5))
        # General slots full: ordinary excess gets 503, and a
        # POST on the health path does not take the reserve.
        for req in (b"GET / HTTP/1.1\r\nHost: x\r\n\r\n",
                    b"POST /__tribox_entry_health HTTP/1.1\r\n"
                    b"Host: x\r\nContent-Length: 0\r\n\r\n"):
            data = self._raw(port, req)
            self.assertIn(b" 503 ", data.split(b"\r\n", 1)[0]
                          + b" ", req)
            self.assertIn(b"cache-control: no-store",
                          data.lower())
        # Health GET still answers through the reserve, and
        # the reserve connection closes after that one reply
        # (it must not become a general keepalive slot).
        data = self._raw(
            port, b"GET /__tribox_entry_health HTTP/1.1\r\n"
            b"Host: x\r\n\r\n")
        self.assertIn(b" 200 ", data.split(b"\r\n", 1)[0] + b" ")
        self.assertIn(b'{"ok":true}', data)
        self.assertIn(b"connection: close", data.lower())
        release.set()
        self.assertIn(b"ok", self._recv_all(slow))

    def test_bounded_server_validation(self):
        proxy = self._proxy(FakeTransport([]))
        for kw in ({"max_concurrent": 0},
                   {"health_reserve": -1},
                   {"header_deadline": 0},
                   {"max_header_bytes": 10},
                   {"body_deadline": float("inf")},
                   {"body_min_rate": -1},
                   {"body_grace": -1},
                   # Symmetric with response_grace below:
                   # grace 0 + a rate floor makes the first
                   # byte already late -- refused.
                   {"body_min_rate": 1024,
                    "body_grace": 0},
                   {"response_deadline": 0},
                   {"response_deadline": float("inf")},
                   {"response_min_rate": -1},
                   {"response_grace": -1},
                   # Grace 0 with a rate floor: first byte
                   # already late -- refused, not cut-all.
                   {"response_min_rate": 1024,
                    "response_grace": 0},
                   {"max_body": 0}):
            with self.assertRaises(ValueError, msg=str(kw)):
                ep.create_entry_server("127.0.0.1", 0, proxy, **kw)
        # Grace 0 stays legal with the rate floor disabled
        # (body and response alike).
        server = ep.create_entry_server(
            "127.0.0.1", 0, proxy,
            body_min_rate=0, body_grace=0,
            response_min_rate=0, response_grace=0)
        server.server_close()
        # CLI refuses the same combination (clean SystemExit
        # from ap.error, before any allowlist/target read),
        # and likewise for the response pair.
        for argv in (["--body-min-rate", "1024",
                      "--body-grace", "0"],
                     ["--response-min-rate", "1024",
                      "--response-grace", "0"]):
            with contextlib.redirect_stderr(io.StringIO()), \
                    self.assertRaises(SystemExit) as cm:
                ep.main(argv)
            self.assertEqual(cm.exception.code, 2, argv)

    # -- head total deadline + cap -----------------------------
    def test_head_drip_total_deadline_408_and_cap_431(self):
        server = self._serve(
            self._proxy(FakeTransport([])),
            header_deadline=0.4, max_header_bytes=1024)
        port = server.server_address[1]
        # Drip-feeding head bytes does not reset the total.
        with socket.create_connection(("127.0.0.1", port),
                                      timeout=5) as sock:
            started = time.monotonic()
            sock.sendall(b"GET / HTTP/1.1\r\nHost: x\r\nX-Drip: ")
            stop = threading.Event()

            def drip():
                while not stop.is_set():
                    try:
                        sock.sendall(b"a")
                    except OSError:
                        return
                    stop.wait(0.1)

            threading.Thread(target=drip, daemon=True).start()
            try:
                data = self._recv_all(sock)
            finally:
                stop.set()
            self.assertLess(time.monotonic() - started, 2.0)
            self.assertIn(b" 408 ", data.split(b"\r\n", 1)[0]
                          + b" ")
        # Total head cap (many bytes, one header).
        data = self._raw(
            port, b"GET / HTTP/1.1\r\nHost: x\r\nX-Pad: "
            + b"a" * 4096 + b"\r\n\r\n")
        self.assertIn(b" 431 ", data.split(b"\r\n", 1)[0] + b" ")
        # Normal request still works afterwards.
        data = self._raw(port, b"GET / HTTP/1.1\r\nHost: x\r\n"
                         b"Connection: close\r\n\r\n")
        self.assertIn(b" 200 ", data.split(b"\r\n", 1)[0] + b" ")

    # -- body total deadline / minimum rate --------------------
    def test_body_min_rate_and_total_deadline_408(self):
        contacted = []

        def transport(target, method, path, headers, body):
            contacted.append(body)
            return 200, {}, iter([b"ok"])

        server = self._serve(
            self._proxy(transport),
            body_deadline=5.0, body_grace=0.3,
            body_min_rate=1000)
        port = server.server_address[1]
        # 10 bytes then stall: rate deadline is
        # start + 0.3 + 10/1000, far inside the 5s total.
        with socket.create_connection(("127.0.0.1", port),
                                      timeout=5) as sock:
            started = time.monotonic()
            sock.sendall(b"POST /up HTTP/1.1\r\nHost: x\r\n"
                         b"Content-Length: 100\r\n\r\n"
                         + b"x" * 10)
            data = self._recv_all(sock)
            self.assertLess(time.monotonic() - started, 2.0)
            self.assertIn(b" 408 ", data.split(b"\r\n", 1)[0]
                          + b" ")
        self.assertEqual(contacted, [])
        # Total deadline binds even with the rate floor off.
        server2 = self._serve(
            self._proxy(transport),
            body_deadline=0.4, body_grace=10.0, body_min_rate=0)
        with socket.create_connection(
                ("127.0.0.1", server2.server_address[1]),
                timeout=5) as sock:
            started = time.monotonic()
            sock.sendall(b"POST /up HTTP/1.1\r\nHost: x\r\n"
                         b"Transfer-Encoding: chunked\r\n\r\n"
                         b"5\r\nhello\r\n")
            data = self._recv_all(sock)
            self.assertLess(time.monotonic() - started, 2.0)
            self.assertIn(b" 408 ", data.split(b"\r\n", 1)[0]
                          + b" ")
        self.assertEqual(contacted, [])

    def test_body_steady_progress_above_min_rate_ok(self):
        seen = []

        def transport(target, method, path, headers, body):
            seen.append(body)
            return 200, {}, iter([b"ok"])

        server = self._serve(
            self._proxy(transport),
            body_deadline=5.0, body_grace=0.2,
            body_min_rate=100)
        port = server.server_address[1]
        with socket.create_connection(("127.0.0.1", port),
                                      timeout=5) as sock:
            sock.sendall(b"POST /up HTTP/1.1\r\nHost: x\r\n"
                         b"Content-Length: 30\r\n"
                         b"Connection: close\r\n\r\n")
            for _ in range(3):
                sock.sendall(b"x" * 10)
                time.sleep(0.15)
            data = self._recv_all(sock)
        self.assertIn(b" 200 ", data.split(b"\r\n", 1)[0] + b" ")
        self.assertEqual(seen, [b"x" * 30])

    # -- Expect -------------------------------------------------
    def test_expect_100_manual_after_validation(self):
        seen = []

        def transport(target, method, path, headers, body):
            seen.append((headers, body))
            return 200, {}, iter([b"ok"])

        server = self._serve(self._proxy(transport), max_body=16)
        port = server.server_address[1]
        # Valid: interim 100 arrives only after the head is
        # validated; body then flows; Expect not forwarded.
        with socket.create_connection(("127.0.0.1", port),
                                      timeout=5) as sock:
            sock.sendall(b"POST /up HTTP/1.1\r\nHost: x\r\n"
                         b"Expect: 100-continue\r\n"
                         b"Content-Length: 5\r\n"
                         b"Connection: close\r\n\r\n")
            sock.settimeout(5)
            interim = sock.recv(4096)
            self.assertIn(b"100 Continue", interim)
            sock.sendall(b"hello")
            data = interim + self._recv_all(sock)
        self.assertIn(b" 200 ", data)
        self.assertEqual(seen[-1][1], b"hello")
        self.assertNotIn("Expect", seen[-1][0])
        # Oversize declared body: final 413, NO 100 inviting it.
        data = self._raw(
            port, b"POST /up HTTP/1.1\r\nHost: x\r\n"
            b"Expect: 100-continue\r\n"
            b"Content-Length: 100\r\n\r\n")
        self.assertNotIn(b"100 Continue", data)
        self.assertIn(b" 413 ", data.split(b"\r\n", 1)[0] + b" ")
        # Ambiguous framing: final 400, no 100.
        data = self._raw(
            port, b"POST /up HTTP/1.1\r\nHost: x\r\n"
            b"Expect: 100-continue\r\n"
            b"Content-Length: 5\r\n"
            b"Transfer-Encoding: chunked\r\n\r\n")
        self.assertNotIn(b"100 Continue", data)
        self.assertIn(b" 400 ", data.split(b"\r\n", 1)[0] + b" ")
        # Unknown expectation: 417, no upstream contact.
        before = len(seen)
        data = self._raw(
            port, b"POST /up HTTP/1.1\r\nHost: x\r\n"
            b"Expect: magic\r\nContent-Length: 0\r\n\r\n")
        self.assertIn(b" 417 ", data.split(b"\r\n", 1)[0] + b" ")
        self.assertEqual(len(seen), before)

    # -- upstream total deadline --------------------------------
    def _upstream_server(self, handler):
        listener = socket.socket()
        listener.setsockopt(socket.SOL_SOCKET,
                           socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", 0))
        listener.listen(5)
        self.addCleanup(listener.close)

        def serve():
            while True:
                try:
                    conn, _ = listener.accept()
                except OSError:
                    return
                threading.Thread(target=handler, args=(conn,),
                                 daemon=True).start()

        threading.Thread(target=serve, daemon=True).start()
        return listener.getsockname()[1]

    @staticmethod
    def _read_upstream_head(conn):
        data = b""
        conn.settimeout(5)
        while b"\r\n\r\n" not in data:
            chunk = conn.recv(4096)
            if not chunk:
                break
            data += chunk
        return data

    def test_upstream_total_deadline_head_plus_first_chunk(self):
        def slow_head_then_body(conn):
            try:
                self._read_upstream_head(conn)
                conn.sendall(b"HTTP/1.1 200 OK\r\n")
                time.sleep(0.3)
                conn.sendall(b"Content-Length: 2\r\n"
                             b"Connection: close\r\n\r\n")
                time.sleep(0.3)
                conn.sendall(b"ok")
            except OSError:
                pass
            finally:
                conn.close()

        port = self._upstream_server(slow_head_then_body)
        target = ep.DutyTarget(
            "machine-a", 1, NOW, f"http://127.0.0.1:{port}",
            ready=True)
        # Head (0.3s) + first chunk (0.3s) exceeds ONE 0.5s
        # total, though each phase alone is inside it.
        transport = ep.http_transport(connect_timeout=2.0,
                                      read_timeout=0.5)
        started = time.monotonic()
        with self.assertRaises(ep.UpstreamError) as cm:
            status, headers, body = transport(
                target, "GET", "/", {}, b"")
            b"".join(body)
        self.assertTrue(cm.exception.sent)
        self.assertLess(time.monotonic() - started, 1.5)
        # A total that covers both phases succeeds.
        transport = ep.http_transport(connect_timeout=2.0,
                                      read_timeout=2.0)
        status, headers, body = transport(
            target, "GET", "/", {}, b"")
        self.assertEqual((status, b"".join(body)), (200, b"ok"))

    def test_upstream_after_first_chunk_per_read(self):
        def drip_body(conn):
            try:
                self._read_upstream_head(conn)
                conn.sendall(b"HTTP/1.1 200 OK\r\n"
                             b"Content-Length: 2\r\n"
                             b"Connection: close\r\n\r\n")
                time.sleep(0.35)     # first chunk inside total
                conn.sendall(b"a")
                time.sleep(0.35)     # per-read budget resets
                conn.sendall(b"b")
            except OSError:
                pass
            finally:
                conn.close()

        port = self._upstream_server(drip_body)
        target = ep.DutyTarget(
            "machine-a", 1, NOW, f"http://127.0.0.1:{port}",
            ready=True)
        transport = ep.http_transport(connect_timeout=2.0,
                                      read_timeout=0.5)
        started = time.monotonic()
        status, headers, body = transport(
            target, "GET", "/", {}, b"")
        # Total elapsed exceeds 0.5s, but no single phase
        # (connect+head+first, then each read) does.
        self.assertEqual(b"".join(body), b"ab")
        self.assertGreater(time.monotonic() - started, 0.6)

    def test_upstream_head_drip_cannot_reset_total(self):
        def drip_head(conn):
            try:
                self._read_upstream_head(conn)
                for _ in range(50):
                    conn.sendall(b"x")
                    time.sleep(0.1)
            except OSError:
                pass
            finally:
                conn.close()

        port = self._upstream_server(drip_head)
        target = ep.DutyTarget(
            "machine-a", 1, NOW, f"http://127.0.0.1:{port}",
            ready=True)
        transport = ep.http_transport(connect_timeout=2.0,
                                      read_timeout=0.45)
        started = time.monotonic()
        with self.assertRaises(ep.UpstreamError):
            transport(target, "GET", "/", {}, b"")
        self.assertLess(time.monotonic() - started, 1.5)

    # -- forwarded proto ----------------------------------------
    def test_forwarded_proto_default_http_explicit_https(self):
        sent = []

        def transport(target, method, path, headers, body):
            sent.append(headers)
            return 200, {}, iter([b"ok"])

        proxy = self._proxy(transport)
        resp = proxy.handle(
            "GET", "/", {"Host": "www.example.com",
                         "X-Forwarded-Proto": "https",
                         "Expect": "100-continue"})
        self.assertEqual(resp.read_all(), b"ok")
        self.assertEqual(sent[-1]["X-Forwarded-Proto"], "http")
        self.assertNotIn("Expect", sent[-1])
        proxy = self._proxy(transport, forwarded_proto="https")
        resp = proxy.handle(
            "GET", "/", {"Host": "www.example.com",
                         "X-Forwarded-Proto": "http"})
        self.assertEqual(resp.read_all(), b"ok")
        self.assertEqual(sent[-1]["X-Forwarded-Proto"], "https")
        with self.assertRaises(ValueError):
            self._proxy(transport, forwarded_proto="gopher")

    # -- bounded state-file reads -------------------------------
    def test_bounded_target_floor_config_reads(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            store = self._store()
            target_path = td / "entry.json"
            target_path.write_text(json.dumps(
                payload("machine-a", ready=True)))
            tf = ep.TargetFile(target_path, store)
            self.assertEqual(tf.refresh(force=True, wait=True).duty,
                             "machine-a")
            # Oversize target: refused whole, old target kept.
            target_path.write_text(json.dumps(
                payload("machine-b", at=NOW - 30, ready=True))
                + " " * (ep.MAX_STATE_FILE_BYTES + 1))
            self.assertEqual(tf.refresh(force=True, wait=True).duty,
                             "machine-a")
            self.assertEqual(tf.last_error,
                             "target_file_unreadable")
            # FIFO target: refresh returns promptly, old kept.
            fifo = td / "entry.fifo"
            os.mkfifo(fifo)
            tf_fifo = ep.TargetFile(fifo, store)
            started = time.monotonic()
            self.assertEqual(tf_fifo.refresh(force=True, wait=True).duty,
                             "machine-a")
            self.assertLess(time.monotonic() - started, 2.0)
            self.assertEqual(tf_fifo.last_error,
                             "target_file_unreadable")
            # A visitor refresh never blocks behind another
            # refresh (or even the bookkeeping lock): it serves
            # the accepted snapshot at once.
            self.assertTrue(tf._lock.acquire(blocking=False))
            try:
                started = time.monotonic()
                self.assertEqual(tf.refresh(force=True).duty,
                                 "machine-a")
                self.assertLess(time.monotonic() - started, 1.0)
            finally:
                tf._lock.release()
            # Oversize / FIFO floor: fail-closed broken floor,
            # constructor does not hang or crash.
            for name, make in (
                    ("big-floor.json",
                     lambda p: p.write_text(
                         " " * (ep.MAX_STATE_FILE_BYTES + 1))),
                    ("floor.fifo", lambda p: os.mkfifo(p))):
                floor_path = td / name
                make(floor_path)
                started = time.monotonic()
                broken = ep.TargetStore(
                    UPSTREAMS, max_age=3600,
                    state_path=floor_path, clock=lambda: NOW)
                self.assertLess(time.monotonic() - started, 2.0)
                with self.assertRaises(ep.TargetRejected) as cm:
                    broken.offer(payload(ready=True), now=NOW)
                self.assertEqual(cm.exception.reason,
                                 "floor_state_unreadable")
            # Oversize / FIFO config: clean refusal to start.
            big_cfg = td / "big.json"
            big_cfg.write_text(
                " " * (ep.MAX_STATE_FILE_BYTES + 1))
            with self.assertRaises(SystemExit):
                ep.load_upstreams(str(big_cfg), [])
            cfg_fifo = td / "config.fifo"
            os.mkfifo(cfg_fifo)
            started = time.monotonic()
            with self.assertRaises(SystemExit):
                ep.load_upstreams(str(cfg_fifo), [])
            self.assertLess(time.monotonic() - started, 2.0)
            # A symlink to a small regular config still works.
            real_cfg = td / "config.json"
            real_cfg.write_text(json.dumps({"machines": [{
                "id": "machine-a", "role": "service",
                "base_url": "https://a.example.org"}]}))
            link_cfg = td / "link.json"
            link_cfg.symlink_to(real_cfg)
            self.assertEqual(
                ep.load_upstreams(str(link_cfg), []),
                {"machine-a": "https://a.example.org"})

    # -- health short-circuit + lingering close -----------------
    def test_health_body_expect_short_circuit_no_100(self):
        contacted = []

        def transport(target, method, path, headers, body):
            contacted.append(path)
            return 200, {}, iter([b"ok"])

        server = self._serve(self._proxy(transport), max_body=16)
        port = server.server_address[1]
        # Expect + declared body, body never sent: final health
        # status at once, NO 100 inviting the body, close.
        started = time.monotonic()
        data = self._raw(
            port, b"GET /__tribox_entry_health HTTP/1.1\r\n"
            b"Host: x\r\nExpect: 100-continue\r\n"
            b"Content-Length: 5\r\n\r\n")
        self.assertLess(time.monotonic() - started, 2.0)
        self.assertNotIn(b"100 Continue", data)
        self.assertIn(b" 200 ", data.split(b"\r\n", 1)[0] + b" ")
        self.assertIn(b'{"ok":true}', data)
        self.assertIn(b"connection: close", data.lower())
        # Body already sent + pipelined second request: one
        # health reply only, unread bytes never reparsed.
        data = self._raw(
            port, b"GET /__tribox_entry_health HTTP/1.1\r\n"
            b"Host: x\r\nContent-Length: 5\r\n\r\nhello"
            b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        self.assertEqual(data.count(b" 200 "), 1)
        self.assertIn(b"connection: close", data.lower())
        # HEAD health with a body: headers only.
        data = self._raw(
            port, b"HEAD /__tribox_entry_health HTTP/1.1\r\n"
            b"Host: x\r\nContent-Length: 5\r\n\r\nhello")
        head, _, body = data.partition(b"\r\n\r\n")
        self.assertIn(b" 200 ", head.split(b"\r\n", 1)[0] + b" ")
        self.assertEqual(body, b"")
        # Framing/Expect judged before the short-circuit:
        # ambiguous framing 400, unknown Expect 417, oversize
        # declared body 413 -- all final, none with a 100.
        for req, status in (
                (b"GET /__tribox_entry_health HTTP/1.1\r\n"
                 b"Host: x\r\nExpect: 100-continue\r\n"
                 b"Content-Length: 5\r\n"
                 b"Transfer-Encoding: chunked\r\n\r\n", b" 400 "),
                (b"GET /__tribox_entry_health HTTP/1.1\r\n"
                 b"Host: x\r\nExpect: magic\r\n"
                 b"Content-Length: 0\r\n\r\n", b" 417 "),
                (b"GET /__tribox_entry_health HTTP/1.1\r\n"
                 b"Host: x\r\nExpect: 100-continue\r\n"
                 b"Content-Length: 100\r\n\r\n", b" 413 "),
                (b"GET /__tribox_entry_health HTTP/1.1\r\n"
                 b"Host: x\r\nTransfer-Encoding: chunked\r\n"
                 b"\r\n5\r\nhello\r\n0\r\n\r\n", b" 200 ")):
            data = self._raw(port, req)
            self.assertNotIn(b"100 Continue", data, req)
            self.assertIn(status, data.split(b"\r\n", 1)[0] + b" ",
                          req)
        self.assertEqual(contacted, [])   # health never upstream

    def test_health_reserve_body_does_not_pin_slot(self):
        entered = threading.Event()
        release = threading.Event()
        self.addCleanup(release.set)

        def transport(target, method, path, headers, body):
            if path == "/slow":
                entered.set()
                release.wait(10)
            return 200, {}, iter([b"ok"])

        server = self._serve(self._proxy(transport),
                             max_concurrent=1, health_reserve=1)
        port = server.server_address[1]
        slow = socket.create_connection(("127.0.0.1", port),
                                        timeout=5)
        self.addCleanup(slow.close)
        slow.sendall(b"GET /slow HTTP/1.1\r\nHost: x\r\n"
                     b"Connection: close\r\n\r\n")
        self.assertTrue(entered.wait(5))
        # Reserve health carrying Expect + a body that never
        # arrives: answered final at once (no 100, no body
        # wait), and the reserve slot is free for the next
        # probe immediately after (peek-judged drain: no
        # drain-window wait racing the client's close -- this
        # loop shed the next probe ~15% of runs before).
        for _ in range(5):
            started = time.monotonic()
            data = self._raw(
                port, b"GET /__tribox_entry_health HTTP/1.1\r\n"
                b"Host: x\r\nExpect: 100-continue\r\n"
                b"Content-Length: 100000\r\n\r\n")
            self.assertLess(time.monotonic() - started, 2.0)
            self.assertNotIn(b"100 Continue", data)
            self.assertIn(b'{"ok":true}', data)
        release.set()
        self.assertIn(b"ok", self._recv_all(slow))

    def test_reject_and_send_error_drain_response_intact(self):
        server = self._serve(
            self._proxy(FakeTransport([])), max_body=16)
        port = server.server_address[1]
        # Oversize body already in flight behind the head: the
        # 413 must arrive intact and the server must FIN after
        # it (lingering drain), not RST it away.
        data = self._raw(
            port, b"POST /up HTTP/1.1\r\nHost: x\r\n"
            b"Content-Length: 100000\r\n\r\n" + b"x" * 50000)
        self.assertIn(b" 413 ", data.split(b"\r\n", 1)[0] + b" ")
        self.assertIn(b"too large", data)
        # Malformed request line with bytes behind it:
        # send_error is no-store, final, drained the same way.
        data = self._raw(
            port, b"GARBAGE\r\n\r\n" + b"y" * 50000)
        self.assertRegex(data.split(b"\r\n", 1)[0],
                         rb"HTTP/1\.1 (400|501) ")
        self.assertIn(b"cache-control: no-store", data.lower())
        self.assertIn(b"connection: close", data.lower())

    # -- drain cap / peek-judged always-close -------------------
    def test_bounded_drain_buffered_never_offsets_kernel_cap(self):
        # Userspace-buffered bytes carry no RST risk and must
        # NOT offset the kernel drain cap: with buffered far
        # past the cap, the drain still empties a full cap
        # from the kernel.
        class FakeSock:
            def __init__(self):
                self.kernel = 200000
                self.drained = 0
                self.shutdowns = []

            def shutdown(self, how):
                self.shutdowns.append(how)

            def settimeout(self, _value):
                pass

            def recv(self, n, flags=0):
                take = min(n, self.kernel)
                self.kernel -= take
                self.drained += take
                return b"x" * take

        sock = FakeSock()
        ep._bounded_drain(sock, buffered=10 ** 6)
        self.assertEqual(sock.drained, ep._DRAIN_MAX_BYTES)
        self.assertEqual(sock.shutdowns, [socket.SHUT_WR])
        # MSG_PEEK judgement: no unread kernel bytes -> the
        # close returns at once (no drain-window wait) even
        # though the peer holds its side open.
        left, right = socket.socketpair()
        self.addCleanup(left.close)
        self.addCleanup(right.close)
        started = time.monotonic()
        ep._bounded_drain(left, buffered=10 ** 6,
                          only_if_unread=True)
        self.assertLess(time.monotonic() - started, 0.2)
        self.assertEqual(right.recv(4096), b"")   # FIN arrived
        # Unread kernel bytes present: bounded drain empties
        # them (buffered still does not offset the cap).
        left, right = socket.socketpair()
        self.addCleanup(left.close)
        self.addCleanup(right.close)
        right.sendall(b"j" * 50000)
        right.shutdown(socket.SHUT_WR)
        ep._bounded_drain(left, buffered=10 ** 6,
                          only_if_unread=True)
        left.settimeout(2)
        self.assertEqual(left.recv(4096), b"")    # drained to EOF
        self.assertEqual(right.recv(4096), b"")   # FIN, no RST

    def test_always_close_replies_peek_drain_pipelined(self):
        server = self._serve(self._proxy(FakeTransport([])),
                             max_concurrent=1, health_reserve=1)
        port = server.server_address[1]
        # HTTP/1.0 always-close with pipelined junk already in
        # the kernel: response intact, FIN after it.
        data = self._raw(
            port, b"GET / HTTP/1.0\r\nHost: x\r\n\r\n"
            + b"z" * 50000)
        self.assertIn(b" 200 ", data.split(b"\r\n", 1)[0] + b" ")
        # Bodyless reserve health (serve-once) with a pipelined
        # second request: exactly one reply, close, and fast
        # (peek-judged drain, no drain-window pin when clean
        # is covered by the slot-reuse test above).
        entered = threading.Event()
        release = threading.Event()
        self.addCleanup(release.set)

        def transport(target, method, path, headers, body):
            if path == "/slow":
                entered.set()
                release.wait(10)
            return 200, {}, iter([b"ok"])

        server2 = self._serve(self._proxy(transport),
                              max_concurrent=1, health_reserve=1)
        port2 = server2.server_address[1]
        slow = socket.create_connection(("127.0.0.1", port2),
                                        timeout=5)
        self.addCleanup(slow.close)
        slow.sendall(b"GET /slow HTTP/1.1\r\nHost: x\r\n"
                     b"Connection: close\r\n\r\n")
        self.assertTrue(entered.wait(5))
        started = time.monotonic()
        data = self._raw(
            port2, b"GET /__tribox_entry_health HTTP/1.1\r\n"
            b"Host: x\r\n\r\n"
            b"GET / HTTP/1.1\r\nHost: x\r\n\r\n" + b"z" * 50000)
        self.assertLess(time.monotonic() - started, 2.0)
        self.assertEqual(data.count(b" 200 "), 1)
        self.assertIn(b'{"ok":true}', data)
        release.set()
        self.assertIn(b"ok", self._recv_all(slow))

    # -- response slow-read total / minimum rate ----------------
    def _fake_send_handler(self, **kw):
        handler_cls = ep.make_handler(
            self._proxy(FakeTransport([])), **kw)
        handler = handler_cls.__new__(handler_cls)
        handler.command = "GET"
        handler.path = "/"
        handler.requestline = "GET / HTTP/1.1"
        handler.request_version = "HTTP/1.1"
        handler.client_address = ("127.0.0.1", 0)
        handler.close_connection = False
        handler._headers_buffer = []
        handler.wfile = io.BytesIO()

        class Conn:
            def settimeout(self, _value):
                pass

        handler.connection = Conn()
        return handler

    @staticmethod
    def _drip_body(chunks, gap):
        for chunk in chunks:
            yield chunk
            time.sleep(gap)

    def test_response_min_rate_and_total_deadline_cut(self):
        chunks = [b"x" * 100] * 10
        # Minimum rate: drip at ~666 B/s against a 10000 B/s
        # floor after 0.2s grace -- cut mid-body, no chunked
        # terminator, connection closed.
        handler = self._fake_send_handler(
            response_deadline=5.0, response_grace=0.2,
            response_min_rate=10000)
        handler._send(ep.ProxyResponse(
            200, [("Content-Type", "text/plain")],
            self._drip_body(chunks, 0.15)))
        data = handler.wfile.getvalue()
        self.assertIn(b" 200 ", data.split(b"\r\n", 1)[0] + b" ")
        self.assertTrue(handler.close_connection)
        self.assertNotIn(b"0\r\n\r\n", data)
        self.assertLess(data.count(b"x"), 1000)
        # Total deadline binds even with the rate floor off.
        handler = self._fake_send_handler(
            response_deadline=0.35, response_grace=0,
            response_min_rate=0)
        handler._send(ep.ProxyResponse(
            200, [("Content-Type", "text/plain")],
            self._drip_body(chunks, 0.15)))
        data = handler.wfile.getvalue()
        self.assertTrue(handler.close_connection)
        self.assertNotIn(b"0\r\n\r\n", data)
        self.assertLess(data.count(b"x"), 1000)
        # Steady delivery above the floor completes whole.
        handler = self._fake_send_handler(
            response_deadline=5.0, response_grace=0.2,
            response_min_rate=100)
        handler._send(ep.ProxyResponse(
            200, [("Content-Type", "text/plain"),
                  ("Content-Length", "300")],
            iter([b"x" * 100] * 3)))
        self.assertEqual(
            handler.wfile.getvalue()
            .partition(b"\r\n\r\n")[2], b"x" * 300)

    def test_response_sse_exempt_from_slow_read_bounds(self):
        # SSE (normalised essence, parameters included) is
        # exempt from total + min-rate: a long low-rate event
        # stream delivers whole past both bounds.
        handler = self._fake_send_handler(
            response_deadline=0.35, response_grace=0.2,
            response_min_rate=10000)
        handler._send(ep.ProxyResponse(
            200, [("Content-Type",
                   "Text/Event-Stream ; charset=utf-8")],
            self._drip_body([b"data: x\n\n"] * 5, 0.15)))
        data = handler.wfile.getvalue()
        self.assertEqual(data.count(b"data: x"), 5)
        self.assertIn(b"0\r\n\r\n", data)
        # text/event-streamx is NOT SSE: bounds apply.
        handler = self._fake_send_handler(
            response_deadline=0.35, response_grace=0,
            response_min_rate=0)
        handler._send(ep.ProxyResponse(
            200, [("Content-Type", "text/event-streamx")],
            self._drip_body([b"x" * 100] * 10, 0.15)))
        self.assertTrue(handler.close_connection)
        self.assertLess(handler.wfile.getvalue().count(b"x"),
                        1000)

    def test_response_slow_reader_socket_cut_at_total(self):
        total = 32 * 1024 * 1024

        def transport(target, method, path, headers, body):
            return 200, {
                "Content-Type": "application/octet-stream",
                "Content-Length": str(total)}, iter(
                    [b"x" * 65536] * (total // 65536))

        server = self._serve(
            self._proxy(transport),
            response_deadline=0.6, response_grace=0,
            response_min_rate=0)
        port = server.server_address[1]
        sock = socket.socket()
        self.addCleanup(sock.close)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF,
                        4096)
        sock.settimeout(5)
        sock.connect(("127.0.0.1", port))
        started = time.monotonic()
        sock.sendall(b"GET /big HTTP/1.1\r\nHost: x\r\n"
                     b"Connection: close\r\n\r\n")
        time.sleep(1.2)          # read nothing: slow reader
        data = self._recv_all(sock)
        self.assertLess(time.monotonic() - started, 4.0)
        self.assertIn(b" 200 ", data.split(b"\r\n", 1)[0] + b" ")
        self.assertLess(len(data), total)

    # -- floor fsync never blocks visitors/health ---------------
    def test_floor_fsync_outside_lock_snapshot_reads(self):
        with tempfile.TemporaryDirectory() as td:
            state = Path(td, "floor.json")
            store = ep.TargetStore(
                UPSTREAMS, max_age=3600, state_path=state,
                clock=lambda: NOW)
            store.offer(payload("machine-a", ready=True), now=NOW)
            real_fsync = os.fsync
            entered = threading.Event()
            release = threading.Event()
            self.addCleanup(release.set)

            def blocking_fsync(fd):
                entered.set()
                release.wait(10)
                return real_fsync(fd)

            errors = []

            def offer_b():
                try:
                    store.offer(payload(
                        "machine-b", at=NOW - 30, ready=True),
                        now=NOW)
                except Exception as exc:      # noqa: BLE001
                    errors.append(exc)

            os.fsync = blocking_fsync
            try:
                writer = threading.Thread(
                    target=offer_b, daemon=True)
                writer.start()
                self.assertTrue(entered.wait(5))
                # While the fsync is stuck: current/pending are
                # lock-free snapshots, answered at once with
                # the old duty still serving.
                started = time.monotonic()
                self.assertEqual(
                    store.current(now=NOW).duty, "machine-a")
                self.assertIsNone(store.pending(now=NOW))
                self.assertLess(time.monotonic() - started, 1.0)
                # A second, older offer queues behind the
                # single writer and is refused stale after the
                # first lands -- floors never land out of order.
                def offer_old():
                    try:
                        store.offer(payload(
                            "machine-a", at=NOW - 45, ready=True),
                            now=NOW)
                    except ep.TargetRejected as exc:
                        errors.append(exc.reason)

                older = threading.Thread(
                    target=offer_old, daemon=True)
                older.start()
                time.sleep(0.2)
                self.assertTrue(older.is_alive())
            finally:
                release.set()
                os.fsync = real_fsync
            writer.join(5)
            older.join(5)
            self.assertEqual(errors, ["stale_at"])
            self.assertEqual(store.current(now=NOW).duty,
                             "machine-b")
            saved = json.loads(state.read_text())
            self.assertEqual(
                (saved["fence"], saved["duty"]), (7, "machine-b"))

    def test_promote_during_floor_fsync_rechecked(self):
        with tempfile.TemporaryDirectory() as td:
            state = Path(td, "floor.json")
            store = ep.TargetStore(
                UPSTREAMS, max_age=3600, state_path=state,
                clock=lambda: NOW)
            store.offer(payload("machine-a", at=NOW - 600,
                                ready=True), now=NOW)
            store.offer(payload("machine-b", at=NOW - 300,
                                ready=False), now=NOW)
            pending_b = store.pending(now=NOW)
            real_fsync = os.fsync
            entered = threading.Event()
            release = threading.Event()
            self.addCleanup(release.set)

            def blocking_fsync(fd):
                entered.set()
                release.wait(10)
                return real_fsync(fd)

            def offer_a_pending():
                store.offer(payload("machine-a", at=NOW - 60,
                                    ready=False), now=NOW)

            os.fsync = blocking_fsync
            try:
                writer = threading.Thread(
                    target=offer_a_pending, daemon=True)
                writer.start()
                self.assertTrue(entered.wait(5))
                # Promote lands while the fsync runs (store
                # lock is free); the offer re-checks against
                # the new current before applying.
                self.assertTrue(
                    store.promote(pending_b, now=NOW))
                self.assertEqual(
                    store.current(now=NOW).duty, "machine-b")
            finally:
                release.set()
                os.fsync = real_fsync
            writer.join(5)
            self.assertEqual(store.current(now=NOW).duty,
                             "machine-b")
            self.assertEqual(store.pending(now=NOW).duty,
                             "machine-a")

    def test_target_refresh_async_visitor_health_not_blocked(self):
        with tempfile.TemporaryDirectory() as td:
            state = Path(td, "floor.json")
            target_path = Path(td, "entry.json")
            store = ep.TargetStore(
                UPSTREAMS, max_age=3600, state_path=state,
                clock=lambda: NOW)
            target_file = ep.TargetFile(target_path, store)
            target_path.write_text(json.dumps(
                payload("machine-a", at=NOW - 600, ready=True)))
            self.assertEqual(
                target_file.refresh(wait=True).duty, "machine-a")
            real_fsync = os.fsync
            entered = threading.Event()
            release = threading.Event()
            self.addCleanup(release.set)

            def blocking_fsync(fd):
                entered.set()
                release.wait(10)
                return real_fsync(fd)

            target_path.write_text(json.dumps(
                payload("machine-b", at=NOW - 60, ready=True)))
            os.fsync = blocking_fsync
            try:
                # The visitor/health refresh that notices the
                # change returns the old duty at once; the
                # fsync runs on the background refresh thread.
                started = time.monotonic()
                self.assertEqual(
                    target_file.refresh().duty, "machine-a")
                self.assertLess(time.monotonic() - started, 1.0)
                self.assertTrue(entered.wait(5))
                started = time.monotonic()
                self.assertEqual(
                    target_file.refresh(force=True).duty,
                    "machine-a")
                self.assertIsNone(target_file.pending())
                self.assertLess(time.monotonic() - started, 1.0)
            finally:
                release.set()
                os.fsync = real_fsync
            deadline = time.monotonic() + 5
            while store.current(now=NOW).duty != "machine-b":
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.02)

    # -- Worker fetch / KV / Cache deadlines (Node) -------------
    def test_worker_deadlines_node(self):
        node = shutil.which("node")
        if node is None:
            self.skipTest("node not available for Worker template")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        self.assertIn("UPSTREAM_HEAD_TIMEOUT_MS = 15000", worker)
        self.assertIn("KV_CACHE_READ_TIMEOUT_MS = 3000", worker)
        self.assertIn("KV_CACHE_WRITE_TIMEOUT_MS = 3000", worker)
        worker = worker.replace(
            "UPSTREAM_HEAD_TIMEOUT_MS = 15000",
            "UPSTREAM_HEAD_TIMEOUT_MS = 80").replace(
            "KV_CACHE_READ_TIMEOUT_MS = 3000",
            "KV_CACHE_READ_TIMEOUT_MS = 80").replace(
            "KV_CACHE_WRITE_TIMEOUT_MS = 3000",
            "KV_CACHE_WRITE_TIMEOUT_MS = 80")
        harness = r"""
import worker from "./entry-worker.mjs";
const now = Math.floor(Date.now() / 1000);
const dutyRaw = JSON.stringify(
  { duty: "machine-a", fence: 7, at: now, ready: true });
function assert(cond, msg) { if (!cond) throw new Error(msg); }
const hang = () => new Promise(() => {});
let fetchCalls = 0;
let lastSignal = null;
let mode = "ok";
globalThis.fetch = async (url, init) => {
  fetchCalls++;
  lastSignal = init && init.signal;
  if (mode === "hang-head") {
    // Never sends headers; rejects when aborted.
    return new Promise((_, reject) => {
      init.signal.addEventListener("abort", () =>
        reject(new Error("aborted")));
    });
  }
  if (mode === "sse") {
    const stream = new ReadableStream({
      async start(controller) {
        const enc = new TextEncoder();
        controller.enqueue(enc.encode("data: one\n\n"));
        await new Promise(r => setTimeout(r, 220));
        controller.enqueue(enc.encode("data: two\n\n"));
        controller.close();
      }});
    return new Response(stream, { status: 200, headers: {
      "content-type": "text/event-stream",
      "cache-control": "no-store" } });
  }
  if (mode === "fail") throw new Error("down");
  return new Response("ok", { status: 200,
    headers: { "cache-control": "no-store" } });
};
function makeEnv(kvGet) {
  return { ENTRY_KV: {
    get: kvGet || (async k => k === "duty" ? dutyRaw : null),
    async put() {},
  }};
}
function setCache(match) {
  globalThis.caches = { default: {
    match: match || (async () => undefined),
    async put() {},
  }};
}
async function call(env, path, init) {
  const waits = [];
  const resp = await worker.fetch(
    new Request("https://www.example.com" + path, init),
    env, { waitUntil(p) { waits.push(p); } });
  await Promise.all(waits);
  return resp;
}
// KV duty read hangs: deadline -> fail-closed degraded,
// no fetch, no hang.
setCache();
mode = "ok"; fetchCalls = 0;
let started = Date.now();
let resp = await call(makeEnv(hang), "/api");
assert(resp.status === 503, "kv hang degraded " + resp.status);
assert(fetchCalls === 0, "kv hang fetched");
assert(Date.now() - started < 2000, "kv hang bounded");
await resp.text();
// Cache generation read hangs: generation unknown, the
// live fetch still serves (no stale/store on a guess).
setCache(hang);
fetchCalls = 0;
resp = await call(makeEnv(), "/api");
assert(resp.status === 200, "gen hang live ok " + resp.status);
assert((await resp.text()) === "ok", "gen hang body");
// Stale match hangs (generation read fine): degraded.
setCache(async req => req.url.includes("__tribox_stale_cache__")
  ? hang() : undefined);
mode = "fail"; fetchCalls = 0;
started = Date.now();
resp = await call(makeEnv(), "/api");
assert(resp.status === 503, "stale hang degraded");
assert(Date.now() - started < 2000, "stale hang bounded");
await resp.text();
// Fetch head hangs: GET aborts and retries (3 attempts),
// then degraded.
setCache();
mode = "hang-head"; fetchCalls = 0;
started = Date.now();
resp = await call(makeEnv(), "/api");
assert(resp.status === 503, "head hang degraded");
assert(fetchCalls === 3, "GET retried, calls=" + fetchCalls);
assert(Date.now() - started < 2000, "head hang bounded");
await resp.text();
// Write head abort: NEVER replayed.
fetchCalls = 0;
resp = await call(makeEnv(), "/submit",
  { method: "POST", body: "payload" });
assert(resp.status === 503, "write abort degraded");
assert(fetchCalls === 1, "write not replayed, calls=" + fetchCalls);
await resp.text();
// SSE body outlives the head deadline: timer cleared at
// headers, signal never aborts, full stream delivered.
mode = "sse"; fetchCalls = 0;
resp = await call(makeEnv(), "/events");
assert(resp.status === 200, "sse status");
const text = await resp.text();
assert(text.includes("one") && text.includes("two"),
  "sse complete: " + text);
assert(lastSignal && !lastSignal.aborted,
  "sse signal must not abort after headers");
console.log("WORKER_DEADLINE_OK");
"""
        with tempfile.TemporaryDirectory() as td:
            Path(td, "entry-worker.mjs").write_text(worker)
            Path(td, "harness.mjs").write_text(harness)
            run = subprocess.run(
                [node, str(Path(td, "harness.mjs"))],
                capture_output=True, text=True, timeout=30)
            self.assertEqual(run.returncode, 0,
                             run.stdout + run.stderr)
            self.assertIn("WORKER_DEADLINE_OK", run.stdout)

    def test_worker_write_deadlines_and_upload_node(self):
        node = shutil.which("node")
        if node is None:
            self.skipTest("node not available for Worker template")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        worker = worker.replace(
            "UPSTREAM_HEAD_TIMEOUT_MS = 15000",
            "UPSTREAM_HEAD_TIMEOUT_MS = 80").replace(
            "KV_CACHE_READ_TIMEOUT_MS = 3000",
            "KV_CACHE_READ_TIMEOUT_MS = 80").replace(
            "KV_CACHE_WRITE_TIMEOUT_MS = 3000",
            "KV_CACHE_WRITE_TIMEOUT_MS = 80")
        harness = r"""
import worker from "./entry-worker.mjs";
const now = Math.floor(Date.now() / 1000);
function assert(cond, msg) { if (!cond) throw new Error(msg); }
const sleep = ms => new Promise(r => setTimeout(r, ms));
async function poll(fn, msg) {
  const deadline = Date.now() + 3000;
  while (!fn()) {
    assert(Date.now() < deadline, "poll timeout: " + msg);
    await sleep(10);
  }
}
function deferred() {
  let resolve;
  const promise = new Promise(r => { resolve = r; });
  return { promise, resolve };
}
// KV with a controllable floor put.
let dutyFence = 7;
let floorRaw = JSON.stringify(
  { fence: 6, at: now - 100, duty: "machine-a" });
const kvPutFences = [];
let kvPutHook = null;
const env = { ENTRY_KV: {
  async get(k) {
    if (k === "duty") return JSON.stringify(
      { duty: "machine-a", fence: dutyFence, at: now,
        ready: true });
    if (k === "fence_floor_v2") return floorRaw;
    return null;
  },
  async put(k, v) {
    kvPutFences.push(JSON.parse(v).fence);
    if (kvPutHook) await kvPutHook(k, v);
    if (k === "fence_floor_v2") floorRaw = v;
  },
}};
// Cache API with controllable puts.
const cacheMap = new Map();
const cachePutUrls = [];
let cachePutHook = null;
globalThis.caches = { default: {
  async match(req) {
    const hit = cacheMap.get(req.url);
    return hit ? hit.clone() : undefined;
  },
  async put(req, resp) {
    cachePutUrls.push(req.url);
    if (cachePutHook) await cachePutHook(req, resp);
    cacheMap.set(req.url, resp.clone());
  },
}};
let fetchCalls = 0;
let mode = "ok";
let assetVersion = 0;
globalThis.fetch = async (url, init) => {
  fetchCalls++;
  const path = new URL(url).pathname;
  if (mode === "upload-slow" || mode === "head-hang") {
    const reader = init.body.getReader();
    const chunks = [];
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      chunks.push(new TextDecoder().decode(value));
    }
    if (mode === "head-hang")
      await new Promise((_, reject) =>
        init.signal.addEventListener("abort", () =>
          reject(new Error("aborted"))));
    await sleep(30);
    return new Response("uploaded:" + chunks.join(""),
      { status: 200, headers: { "cache-control": "no-store" } });
  }
  if (mode === "upload-stall") {
    const reader = init.body.getReader();
    await reader.read();           // first chunk only
    await new Promise((_, reject) =>
      init.signal.addEventListener("abort", () =>
        reject(new Error("aborted"))));
  }
  if (mode === "fail") throw new Error("down");
  if (path === "/item" && init.method === "GET")
    return new Response("old", { status: 200, headers: {
      "cache-control": "public, max-age=0, stale-if-error=3600" } });
  if (path === "/asset.css")
    return new Response("v" + (++assetVersion),
      { status: 200, headers: {
        "cache-control": "public, max-age=300, stale-if-error=3600" } });
  return new Response("ok", { status: 200,
    headers: { "cache-control": "no-store" } });
};
async function call(path, init) {
  const waits = [];
  const started = Date.now();
  const resp = await worker.fetch(
    new Request("https://www.example.com" + path, init),
    env, { waitUntil(p) { waits.push(p); } });
  // Bounded wait: registered chain tails stay open while a
  // gated put is held (that is the point), so awaiting
  // every waitUntil here would deadlock the gate release
  // below; ungated background work settles well inside
  // this window.
  await Promise.race([Promise.all(waits), sleep(300)]);
  return { resp, elapsed: Date.now() - started };
}
// -- KV floor put hangs: visitor bounded; queued floors
// coalesce to the highest, superseded never lands, and the
// late first put cannot roll the floor back.
const floorGate = deferred();
let floorPuts = 0;
kvPutHook = async () => {
  if (++floorPuts === 1) await floorGate.promise;
};
let r = await call("/api");
assert(r.resp.status === 200 && r.elapsed < 1500,
  "floor put hang bounded " + r.elapsed);
await r.resp.text();
dutyFence = 8;
r = await call("/api");
assert(r.elapsed < 1500, "queued floor bounded");
await r.resp.text();
dutyFence = 9;
r = await call("/api");
await r.resp.text();
assert(JSON.stringify(kvPutFences) === "[7]",
  "only first floor put started: " + kvPutFences);
floorGate.resolve();
await poll(() => JSON.parse(floorRaw).fence === 9,
  "floor lands at 9");
assert(JSON.stringify(kvPutFences) === "[7,9]",
  "superseded floor 8 discarded: " + kvPutFences);
kvPutHook = null;
// -- Generation put hangs: write response bounded, tombstone
// refuses the pre-write stale copy, late marker landing does
// not resurrect it.
cacheMap.clear(); cachePutUrls.length = 0;
mode = "ok";
r = await call("/item");
assert((await r.resp.text()) === "old", "seed stale copy");
const genGate = deferred();
let genPuts = 0;
cachePutHook = async req => {
  if (req.url.includes("__tribox_cache_gen__")
      && ++genPuts === 1) await genGate.promise;
};
r = await call("/item", { method: "POST", body: "x" });
assert(r.resp.status === 200 && r.elapsed < 1500,
  "gen put hang bounded " + r.elapsed);
await r.resp.text();
mode = "fail";
r = await call("/item");
assert(r.resp.status === 503,
  "tombstone refuses pre-write stale " + r.resp.status);
await r.resp.text();
genGate.resolve();
await poll(() => [...cacheMap.keys()].some(
  u => u.includes("__tribox_cache_gen__")), "marker lands");
await sleep(50);
r = await call("/item");
assert(r.resp.status === 503,
  "late marker does not resurrect stale");
await r.resp.text();
cachePutHook = null; mode = "ok";
// -- Stale store put hangs: waitUntil bounded, chain capped,
// superseded queued copies discarded, latest admitted lands
// after the hung first put (never overwritten by it).
cacheMap.clear(); cachePutUrls.length = 0;
assetVersion = 0;
const staleGate = deferred();
let stalePuts = 0;
cachePutHook = async req => {
  if (req.url.includes("__tribox_stale_cache__")
      && ++stalePuts === 1) await staleGate.promise;
};
for (let i = 1; i <= 6; i++) {
  r = await call("/asset.css");
  assert(r.elapsed < 1500, "stale put hang bounded " + i);
  assert((await r.resp.text()) === "v" + i, "asset v" + i);
}
staleGate.resolve();
await poll(() => {
  const hit = [...cacheMap.entries()].find(
    ([u]) => u.includes("__tribox_stale_cache__"));
  return hit && hit[1].headers.get("x-tribox-stored-at");
}, "stale copy lands");
await sleep(100);
const staleHit = [...cacheMap.entries()].find(
  ([u]) => u.includes("__tribox_stale_cache__"))[1];
assert((await staleHit.clone().text()) === "v4",
  "chain cap + superseded discard lands v4");
assert(stalePuts === 2, "only first+latest stale puts: "
  + stalePuts);
cachePutHook = null;
// -- Upload progress renews the head timer; a stalled upload
// and a post-upload head hang still abort, never replayed.
function uploadRequest(chunks, gapMs, close) {
  const stream = new ReadableStream({
    async start(controller) {
      const enc = new TextEncoder();
      for (const chunk of chunks) {
        controller.enqueue(enc.encode(chunk));
        await sleep(gapMs);
      }
      if (close) controller.close();
    }});
  return new Request("https://www.example.com/submit", {
    method: "POST", body: stream, duplex: "half",
    headers: { "content-type": "text/plain" } });
}
async function callRequest(req) {
  const waits = [];
  const started = Date.now();
  const resp = await worker.fetch(req, env,
    { waitUntil(p) { waits.push(p); } });
  await Promise.all(waits);
  return { resp, elapsed: Date.now() - started };
}
mode = "upload-slow"; fetchCalls = 0;
r = await callRequest(uploadRequest(["aa", "bb", "cc"], 60, true));
assert(r.resp.status === 200, "slow upload ok " + r.resp.status);
assert((await r.resp.text()) === "uploaded:aabbcc",
  "slow upload body intact");
assert(fetchCalls === 1, "slow upload one fetch");
mode = "upload-stall"; fetchCalls = 0;
r = await callRequest(uploadRequest(["aa"], 10, false));
assert(r.resp.status === 503 && r.elapsed < 1500,
  "stalled upload aborts bounded");
assert(fetchCalls === 1, "stalled write not replayed");
await r.resp.text();
mode = "head-hang"; fetchCalls = 0;
r = await callRequest(uploadRequest(["aa"], 0, true));
assert(r.resp.status === 503 && r.elapsed < 1500,
  "post-upload head hang aborts");
assert(fetchCalls === 1, "head-hang write not replayed");
await r.resp.text();
console.log("WORKER_WRITE_UPLOAD_OK");
"""
        with tempfile.TemporaryDirectory() as td:
            Path(td, "entry-worker.mjs").write_text(worker)
            Path(td, "harness.mjs").write_text(harness)
            run = subprocess.run(
                [node, str(Path(td, "harness.mjs"))],
                capture_output=True, text=True, timeout=30)
            self.assertEqual(run.returncode, 0,
                             run.stdout + run.stderr)
            self.assertIn("WORKER_WRITE_UPLOAD_OK", run.stdout)

    def test_worker_waituntil_tails_and_upload_budget_node(self):
        node = shutil.which("node")
        if node is None:
            self.skipTest("node not available for Worker template")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        # Core-aligned upload defaults + duplex only with a
        # streamed upload body.
        self.assertIn("UPLOAD_TOTAL_TIMEOUT_MS = 300000", worker)
        self.assertIn(
            "UPLOAD_MIN_RATE_BYTES_PER_SEC = 1024", worker)
        self.assertIn("UPLOAD_GRACE_MS = 15000", worker)
        self.assertIn(
            "UPLOAD_MAX_BYTES = 16 * 1024 * 1024", worker)
        self.assertIn('init.duplex = "half"', worker)
        worker = worker.replace(
            "UPSTREAM_HEAD_TIMEOUT_MS = 15000",
            "UPSTREAM_HEAD_TIMEOUT_MS = 1000").replace(
            "KV_CACHE_READ_TIMEOUT_MS = 3000",
            "KV_CACHE_READ_TIMEOUT_MS = 80").replace(
            "KV_CACHE_WRITE_TIMEOUT_MS = 3000",
            "KV_CACHE_WRITE_TIMEOUT_MS = 80").replace(
            "UPLOAD_TOTAL_TIMEOUT_MS = 300000",
            "UPLOAD_TOTAL_TIMEOUT_MS = 400").replace(
            "UPLOAD_GRACE_MS = 15000",
            "UPLOAD_GRACE_MS = 100").replace(
            "UPLOAD_MAX_BYTES = 16 * 1024 * 1024",
            "UPLOAD_MAX_BYTES = 8")
        harness = r"""
import worker from "./entry-worker.mjs";
const now = Math.floor(Date.now() / 1000);
function assert(cond, msg) { if (!cond) throw new Error(msg); }
const sleep = ms => new Promise(r => setTimeout(r, ms));
function deferred() {
  let resolve;
  const promise = new Promise(r => { resolve = r; });
  return { promise, resolve };
}
let floorRaw = JSON.stringify(
  { fence: 6, at: now - 100, duty: "machine-a" });
let kvPutHook = null;
const env = { ENTRY_KV: {
  async get(k) {
    if (k === "duty") return JSON.stringify(
      { duty: "machine-a", fence: 7, at: now, ready: true });
    if (k === "fence_floor_v2") return floorRaw;
    return null;
  },
  async put(k, v) {
    if (kvPutHook) await kvPutHook(k, v);
    if (k === "fence_floor_v2") floorRaw = v;
  },
}};
const cacheMap = new Map();
let cachePutHook = null;
globalThis.caches = { default: {
  async match(req) {
    const hit = cacheMap.get(req.url);
    return hit ? hit.clone() : undefined;
  },
  async put(req, resp) {
    if (cachePutHook) await cachePutHook(req, resp);
    cacheMap.set(req.url, resp.clone());
  },
}};
let fetchCalls = 0;
let mode = "ok";
let lastDuplex = "unset";
globalThis.fetch = async (url, init) => {
  fetchCalls++;
  lastDuplex = init ? init.duplex : undefined;
  const path = new URL(url).pathname;
  if (mode === "upload-read" || mode === "upload-stall") {
    const reader = init.body.getReader();
    const chunks = [];
    const aborted = new Promise((_, reject) =>
      init.signal.addEventListener("abort", () =>
        reject(new Error("aborted"))));
    for (;;) {
      const { done, value } = await Promise.race(
        [reader.read(), aborted]);
      if (done) break;
      chunks.push(new TextDecoder().decode(value));
      if (mode === "upload-stall") await aborted;
    }
    return new Response("uploaded:" + chunks.join(""),
      { status: 200, headers: { "cache-control": "no-store" } });
  }
  if (path === "/item" && init.method === "GET")
    return new Response("old", { status: 200, headers: {
      "cache-control": "public, max-age=0, stale-if-error=3600" } });
  if (path === "/asset.css")
    return new Response("v1", { status: 200, headers: {
      "cache-control": "public, max-age=300, stale-if-error=3600" } });
  return new Response("ok", { status: 200,
    headers: { "cache-control": "no-store" } });
};
async function callRaw(req) {
  const waits = [];
  const started = Date.now();
  const resp = await worker.fetch(req, env,
    { waitUntil(p) { waits.push(p); } });
  return { resp, waits, elapsed: Date.now() - started };
}
const req = (path, init) =>
  new Request("https://www.example.com" + path, init);
async function call(path, init) {
  const r = await callRaw(req(path, init));
  await Promise.all(r.waits);
  return r;
}
// -- Floor chain tail registered with waitUntil: response
// returns after the write deadline with the put still
// gated, and the registered tail does NOT settle until
// the put lands.
const floorGate = deferred();
kvPutHook = async () => { await floorGate.promise; };
let r = await callRaw(req("/api"));
assert(r.resp.status === 200 && r.elapsed < 1500,
  "floor gate bounded " + r.elapsed);
assert(r.waits.length >= 1, "floor tail registered");
let settled = false;
Promise.all(r.waits).then(() => { settled = true; });
await sleep(250);
assert(!settled, "floor tail still registered/open");
assert(JSON.parse(floorRaw).fence === 6, "floor not landed yet");
await r.resp.text();
floorGate.resolve();
await Promise.all(r.waits);
assert(JSON.parse(floorRaw).fence === 7, "floor landed via tail");
kvPutHook = null;
// -- Generation chain tail registered likewise.
cacheMap.clear();
r = await call("/item");
assert((await r.resp.text()) === "old", "seed stale copy");
const genGate = deferred();
cachePutHook = async request => {
  if (request.url.includes("__tribox_cache_gen__"))
    await genGate.promise;
};
r = await callRaw(req("/item", { method: "POST", body: "x" }));
assert(r.resp.status === 200 && r.elapsed < 1500,
  "gen gate bounded " + r.elapsed);
assert(r.waits.length >= 1, "generation tail registered");
settled = false;
Promise.all(r.waits).then(() => { settled = true; });
await sleep(250);
assert(!settled, "generation tail still open");
await r.resp.text();
genGate.resolve();
await Promise.all(r.waits);
assert([...cacheMap.keys()].some(
  u => u.includes("__tribox_cache_gen__")), "marker landed");
cachePutHook = null;
// -- Stale-store chain tail registered: the buffering
// waitUntil races the write deadline and settles, the tail
// registration keeps the gated put alive past it.
cacheMap.clear();
const staleGate = deferred();
cachePutHook = async request => {
  if (request.url.includes("__tribox_stale_cache__"))
    await staleGate.promise;
};
r = await callRaw(req("/asset.css"));
assert(r.resp.status === 200, "asset ok");
assert((await r.resp.text()) === "v1", "asset body");
// The chain tail registers once the clone has buffered
// (inside the first waitUntil); give it a beat, past the
// write-deadline race that settles the buffering task.
await sleep(250);
assert(r.waits.length >= 2,
  "stale buffer + chain tail registered: " + r.waits.length);
settled = false;
Promise.all(r.waits).then(() => { settled = true; });
await sleep(100);
assert(!settled, "stale tail still open");
staleGate.resolve();
await Promise.all(r.waits);
assert([...cacheMap.keys()].some(
  u => u.includes("__tribox_stale_cache__")), "stale copy landed");
cachePutHook = null;
// -- Upload budget: declared over-cap is 413 pre-fetch.
mode = "upload-read"; fetchCalls = 0;
r = await call("/submit", { method: "POST", body: "123456789",
  headers: { "content-length": "9" } });
assert(r.resp.status === 413, "declared over-cap 413");
assert(fetchCalls === 0, "413 before fetch");
await r.resp.text();
function uploadRequest(chunks, gapMs, close) {
  const stream = new ReadableStream({
    async start(controller) {
      const enc = new TextEncoder();
      for (const chunk of chunks) {
        controller.enqueue(enc.encode(chunk));
        await sleep(gapMs);
      }
      if (close) controller.close();
    }});
  return new Request("https://www.example.com/submit", {
    method: "POST", body: stream, duplex: "half",
    headers: { "content-type": "text/plain" } });
}
// Streamed over-cap aborts mid-upload, never replayed.
// (Cap is 8 in this harness.)
fetchCalls = 0;
r = await callRaw(uploadRequest(["aaaaa", "bbbbb"], 0, true));
await Promise.all(r.waits);
assert(r.resp.status === 503, "streamed over-cap degraded");
assert(fetchCalls === 1, "over-cap write not replayed");
assert(lastDuplex === "half", "duplex half on upload body");
await r.resp.text();
// No upload body / GET: no duplex member at all.
mode = "ok";
r = await call("/api");
assert(lastDuplex === undefined, "GET has no duplex");
await r.resp.text();
r = await call("/submit", { method: "POST" });
assert(lastDuplex === undefined, "bodyless POST has no duplex");
await r.resp.text();
console.log("WORKER_WAITUNTIL_UPLOAD_OK");
"""
        with tempfile.TemporaryDirectory() as td:
            Path(td, "entry-worker.mjs").write_text(worker)
            Path(td, "harness.mjs").write_text(harness)
            run = subprocess.run(
                [node, str(Path(td, "harness.mjs"))],
                capture_output=True, text=True, timeout=30)
            self.assertEqual(run.returncode, 0,
                             run.stdout + run.stderr)
            self.assertIn("WORKER_WAITUNTIL_UPLOAD_OK",
                          run.stdout)

    def test_worker_upload_total_and_min_rate_node(self):
        node = shutil.which("node")
        if node is None:
            self.skipTest("node not available for Worker template")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        worker = worker.replace(
            "UPSTREAM_HEAD_TIMEOUT_MS = 15000",
            "UPSTREAM_HEAD_TIMEOUT_MS = 1000").replace(
            "UPLOAD_TOTAL_TIMEOUT_MS = 300000",
            "UPLOAD_TOTAL_TIMEOUT_MS = 400").replace(
            "UPLOAD_GRACE_MS = 15000",
            "UPLOAD_GRACE_MS = 100")
        harness = r"""
import worker from "./entry-worker.mjs";
const now = Math.floor(Date.now() / 1000);
function assert(cond, msg) { if (!cond) throw new Error(msg); }
const sleep = ms => new Promise(r => setTimeout(r, ms));
const env = { ENTRY_KV: {
  async get(k) {
    if (k === "duty") return JSON.stringify(
      { duty: "machine-a", fence: 7, at: now, ready: true });
    if (k === "fence_floor_v2") return JSON.stringify(
      { fence: 7, at: now, duty: "machine-a" });
    return null;
  },
  async put() {},
}};
globalThis.caches = { default: {
  async match() { return undefined; },
  async put() {},
}};
let fetchCalls = 0;
let mode = "upload-read";
globalThis.fetch = async (url, init) => {
  fetchCalls++;
  const reader = init.body.getReader();
  const chunks = [];
  const aborted = new Promise((_, reject) =>
    init.signal.addEventListener("abort", () =>
      reject(new Error("aborted"))));
  for (;;) {
    const { done, value } = await Promise.race(
      [reader.read(), aborted]);
    if (done) break;
    chunks.push(new TextDecoder().decode(value));
    if (mode === "upload-stall") await aborted;
  }
  return new Response("uploaded:" + chunks.join(""),
    { status: 200, headers: { "cache-control": "no-store" } });
};
function uploadRequest(chunks, gapMs, close) {
  const stream = new ReadableStream({
    async start(controller) {
      const enc = new TextEncoder();
      for (const chunk of chunks) {
        controller.enqueue(enc.encode(chunk));
        await sleep(gapMs);
      }
      if (close) controller.close();
    }});
  return new Request("https://www.example.com/submit", {
    method: "POST", body: stream, duplex: "half",
    headers: { "content-type": "text/plain" } });
}
async function callRequest(request) {
  const waits = [];
  const started = Date.now();
  const resp = await worker.fetch(request, env,
    { waitUntil(p) { waits.push(p); } });
  await Promise.all(waits);
  return { resp, elapsed: Date.now() - started };
}
// Progressing upload inside total + rate floor: 300 bytes
// over ~180ms (grace 100ms + 300/1024s of rate allowance).
mode = "upload-read"; fetchCalls = 0;
let r = await callRequest(uploadRequest(
  ["a".repeat(100), "b".repeat(100), "c".repeat(100)], 60, true));
assert(r.resp.status === 200, "progressing upload ok");
assert((await r.resp.text()).length
  === "uploaded:".length + 300, "upload body intact");
assert(fetchCalls === 1, "one fetch");
// Minimum rate: 2 bytes then stall -- budget deadline is
// grace 100ms + 2/1024s, far inside the 1000ms head timer.
mode = "upload-stall"; fetchCalls = 0;
r = await callRequest(uploadRequest(["aa"], 10, false));
assert(r.resp.status === 503 && r.elapsed < 700,
  "min-rate abort bounded " + r.elapsed);
assert(fetchCalls === 1, "min-rate write not replayed");
await r.resp.text();
// Total budget: steady progress above the rate floor but
// past the 400ms total -- aborted, never replayed.
mode = "upload-read"; fetchCalls = 0;
r = await callRequest(uploadRequest(
  Array(10).fill("x".repeat(100)), 60, true));
assert(r.resp.status === 503 && r.elapsed < 1500,
  "total-budget abort bounded " + r.elapsed);
assert(fetchCalls === 1, "total-budget write not replayed");
await r.resp.text();
console.log("WORKER_UPLOAD_BUDGET_OK");
"""
        with tempfile.TemporaryDirectory() as td:
            Path(td, "entry-worker.mjs").write_text(worker)
            Path(td, "harness.mjs").write_text(harness)
            run = subprocess.run(
                [node, str(Path(td, "harness.mjs"))],
                capture_output=True, text=True, timeout=30)
            self.assertEqual(run.returncode, 0,
                             run.stdout + run.stderr)
            self.assertIn("WORKER_UPLOAD_BUDGET_OK", run.stdout)

    def test_worker_early_response_sse_upload_stall_node(self):
        # Early response: the duty answers (SSE head) while
        # the visitor is still uploading, then the upload
        # stalls past both the head budget and the upload
        # budget for the whole SSE stream, finishing only
        # after it.  Once fetch has settled, the stalled
        # upload must not abort the live SSE body, and the
        # eventual flush must NOT re-arm either timer --
        # the shared AbortController would otherwise abort
        # the response after the fact.
        node = shutil.which("node")
        if node is None:
            self.skipTest("node not available for Worker template")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        worker = worker.replace(
            "UPSTREAM_HEAD_TIMEOUT_MS = 15000",
            "UPSTREAM_HEAD_TIMEOUT_MS = 80").replace(
            "UPLOAD_TOTAL_TIMEOUT_MS = 300000",
            "UPLOAD_TOTAL_TIMEOUT_MS = 400").replace(
            "UPLOAD_GRACE_MS = 15000",
            "UPLOAD_GRACE_MS = 100")
        harness = r"""
import worker from "./entry-worker.mjs";
const now = Math.floor(Date.now() / 1000);
function assert(cond, msg) { if (!cond) throw new Error(msg); }
const sleep = ms => new Promise(r => setTimeout(r, ms));
const env = { ENTRY_KV: {
  async get(k) {
    if (k === "duty") return JSON.stringify(
      { duty: "machine-a", fence: 7, at: now, ready: true });
    if (k === "fence_floor_v2") return JSON.stringify(
      { fence: 7, at: now, duty: "machine-a" });
    return null;
  },
  async put() {},
}};
globalThis.caches = { default: {
  async match() { return undefined; },
  async put() {},
}};
let fetchCalls = 0;
let lastSignal = null;
globalThis.fetch = async (url, init) => {
  fetchCalls++;
  lastSignal = init.signal;
  // Consume the upload in the background (so transform /
  // flush really run after the head), but answer NOW:
  // an early SSE response while the upload continues.
  const reader = init.body.getReader();
  (async () => {
    try {
      for (;;) {
        const { done } = await reader.read();
        if (done) break;
      }
    } catch {}
  })();
  const stream = new ReadableStream({
    async start(controller) {
      const enc = new TextEncoder();
      controller.enqueue(enc.encode("data: one\n\n"));
      await sleep(450);
      controller.enqueue(enc.encode("data: two\n\n"));
      controller.close();
    }});
  return new Response(stream, { status: 200, headers: {
    "content-type": "text/event-stream",
    "cache-control": "no-store" } });
};
// Upload: one chunk, then stall for the whole SSE
// stream (450ms, past the 80ms head budget and the
// 100ms upload grace); it finishes only after the SSE
// body has completed, below.
let uploadController;
const upload = new ReadableStream({
  start(controller) {
    uploadController = controller;
    controller.enqueue(new TextEncoder().encode("aa"));
  }});
const waits = [];
const resp = await worker.fetch(
  new Request("https://www.example.com/submit", {
    method: "POST", body: upload, duplex: "half",
    headers: { "content-type": "text/plain" } }),
  env, { waitUntil(p) { waits.push(p); } });
assert(resp.status === 200, "early sse status " + resp.status);
const text = await resp.text();
await Promise.all(waits);
assert(text.includes("one") && text.includes("two"),
  "early sse complete despite stalled upload: " + text);
assert(lastSignal && !lastSignal.aborted,
  "stalled upload after fetch settled must not abort "
  + "the SSE body");
// Finishing the upload now runs flush() after settle:
// it must not re-arm the head timer (80ms) either.
uploadController.close();
await sleep(200);
assert(fetchCalls === 1, "one fetch, calls=" + fetchCalls);
assert(lastSignal && !lastSignal.aborted,
  "flush after fetch settled must not re-arm a timer "
  + "that aborts the completed response");
console.log("WORKER_EARLY_SSE_OK");
"""
        with tempfile.TemporaryDirectory() as td:
            Path(td, "entry-worker.mjs").write_text(worker)
            Path(td, "harness.mjs").write_text(harness)
            run = subprocess.run(
                [node, str(Path(td, "harness.mjs"))],
                capture_output=True, text=True, timeout=30)
            self.assertEqual(run.returncode, 0,
                             run.stdout + run.stderr)
            self.assertIn("WORKER_EARLY_SSE_OK", run.stdout)

    def test_worker_early_response_late_chunk_sse_survives_node(self):
        # Early response, LATE chunk: the duty answers (SSE
        # head) while the visitor is still uploading, and a
        # chunk arriving only AFTER fetch has settled crosses
        # an upload bound -- the minimum-rate floor in one
        # run, the size cap in the other.  The bound must
        # still bite (the late chunk and the rest of the
        # upload side are discarded: the fetch-side reader
        # sees a clean EOF after the bytes already sent, the
        # visitor source is cancelled), but it must NOT abort
        # the shared signal or error the readable side --
        # either would kill the already-live SSE body.  The
        # late chunk is enqueued only after worker.fetch has
        # returned the early response, so fetchSettled is
        # certainly set when transform judges it; crossing
        # the same bounds BEFORE settle still aborts+throws
        # (covered by the upload-budget test above).
        node = shutil.which("node")
        if node is None:
            self.skipTest("node not available for Worker template")
        harness = r"""
import worker from "./entry-worker.mjs";
const now = Math.floor(Date.now() / 1000);
function assert(cond, msg) { if (!cond) throw new Error(msg); }
const sleep = ms => new Promise(r => setTimeout(r, ms));
const env = { ENTRY_KV: {
  async get(k) {
    if (k === "duty") return JSON.stringify(
      { duty: "machine-a", fence: 7, at: now, ready: true });
    if (k === "fence_floor_v2") return JSON.stringify(
      { fence: 7, at: now, duty: "machine-a" });
    return null;
  },
  async put() {},
}};
globalThis.caches = { default: {
  async match() { return undefined; },
  async put() {},
}};
let fetchCalls = 0;
let lastSignal = null;
let uploadReceived = "";
let uploadDoneCleanly = false;
let uploadError = null;
let uploadConsumed = null;
globalThis.fetch = async (url, init) => {
  fetchCalls++;
  lastSignal = init.signal;
  // Consume the upload in the background (so transform
  // really runs for the late chunk), but answer NOW:
  // an early SSE response while the upload continues.
  const reader = init.body.getReader();
  uploadConsumed = (async () => {
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) { uploadDoneCleanly = true; break; }
        uploadReceived += new TextDecoder().decode(value);
      }
    } catch (e) { uploadError = e; }
  })();
  const stream = new ReadableStream({
    async start(controller) {
      const enc = new TextEncoder();
      controller.enqueue(enc.encode("data: one\n\n"));
      await sleep(__SSE_DELAY_MS__);
      controller.enqueue(enc.encode("data: two\n\n"));
      controller.close();
    }});
  return new Response(stream, { status: 200, headers: {
    "content-type": "text/event-stream",
    "cache-control": "no-store" } });
};
let uploadController;
let uploadCancelled = false;
const upload = new ReadableStream({
  start(controller) {
    uploadController = controller;
    controller.enqueue(new TextEncoder().encode("aa"));
  },
  cancel() { uploadCancelled = true; }});
const waits = [];
const resp = await worker.fetch(
  new Request("https://www.example.com/submit", {
    method: "POST", body: upload, duplex: "half",
    headers: { "content-type": "text/plain" } }),
  env, { waitUntil(p) { waits.push(p); } });
assert(resp.status === 200, "early sse status " + resp.status);
const sseReader = resp.body.getReader();
const first = await sseReader.read();
assert(!first.done
  && new TextDecoder().decode(first.value).includes("one"),
  "first sse event before the late chunk");
// Fetch has settled (the early response is in hand) and
// the SSE body is live: NOW send the over-budget chunk.
await sleep(__LATE_DELAY_MS__);
uploadController.enqueue(
  new TextEncoder().encode("__LATE_CHUNK__"));
let rest = "";
for (;;) {
  const { done, value } = await sseReader.read();
  if (done) break;
  rest += new TextDecoder().decode(value);
}
await Promise.all(waits);
await Promise.race([uploadConsumed, sleep(1000)]);
assert(rest.includes("two"),
  "sse completes despite the late over-budget chunk: "
  + rest);
assert(lastSignal && !lastSignal.aborted,
  "late over-budget chunk after fetch settled must not "
  + "abort the shared signal / live SSE body");
assert(uploadError === null && uploadDoneCleanly,
  "upload readable side must close cleanly (terminate), "
  + "never error: " + uploadError);
assert(uploadReceived === "aa",
  "late chunk discarded, only pre-bound bytes sent: "
  + JSON.stringify(uploadReceived));
assert(uploadCancelled,
  "visitor upload source discarded/cancelled");
assert(fetchCalls === 1, "one fetch, calls=" + fetchCalls);
console.log("WORKER_EARLY_LATE_CHUNK_OK");
"""
        # (replacements, late delay ms, late chunk, sse delay ms)
        scenarios = [
            # Rate floor: grace 100ms, then 4 bytes at the
            # 1024 B/s floor allows ~104ms total; the late
            # chunk at ~300ms crosses the rate bound (the
            # 5s total and the size cap are nowhere near).
            ([("UPLOAD_TOTAL_TIMEOUT_MS = 300000",
               "UPLOAD_TOTAL_TIMEOUT_MS = 5000"),
              ("UPLOAD_GRACE_MS = 15000",
               "UPLOAD_GRACE_MS = 100")],
             300, "bb", 700),
            # Size cap: 2 bytes sent, cap 4, the late
            # 3-byte chunk crosses it at once (grace/total/
            # rate bounds are the untouched defaults).
            ([("UPLOAD_MAX_BYTES = 16 * 1024 * 1024",
               "UPLOAD_MAX_BYTES = 4")],
             50, "bbb", 500),
        ]
        for replacements, late_ms, late_chunk, sse_ms in scenarios:
            worker = ep.render_worker(UPSTREAMS, "www.example.com")
            worker = worker.replace(
                "UPSTREAM_HEAD_TIMEOUT_MS = 15000",
                "UPSTREAM_HEAD_TIMEOUT_MS = 80")
            for old, new in replacements:
                self.assertIn(old, worker)
                worker = worker.replace(old, new)
            scenario_harness = harness.replace(
                "__LATE_DELAY_MS__", str(late_ms)).replace(
                "__LATE_CHUNK__", late_chunk).replace(
                "__SSE_DELAY_MS__", str(sse_ms))
            with tempfile.TemporaryDirectory() as td:
                Path(td, "entry-worker.mjs").write_text(worker)
                Path(td, "harness.mjs").write_text(scenario_harness)
                run = subprocess.run(
                    [node, str(Path(td, "harness.mjs"))],
                    capture_output=True, text=True, timeout=30)
                self.assertEqual(run.returncode, 0,
                                 run.stdout + run.stderr)
                self.assertIn("WORKER_EARLY_LATE_CHUNK_OK",
                              run.stdout)

    def test_worker_streaming_upload_real_node_fetch(self):
        # Real undici fetch (not a stub): a ReadableStream
        # body without duplex:"half" throws in Node, so this
        # fails if the Worker omits it -- and the init is
        # passed through untouched to the real fetch against
        # a local echo server (only the URL is rewritten,
        # the duty base is https-only by design).
        node = shutil.which("node")
        if node is None:
            self.skipTest("node not available for Worker template")
        worker = ep.render_worker(UPSTREAMS, "www.example.com")
        harness = r"""
import http from "node:http";
import worker from "./entry-worker.mjs";
const now = Math.floor(Date.now() / 1000);
function assert(cond, msg) { if (!cond) throw new Error(msg); }
const server = http.createServer((req, res) => {
  let body = "";
  req.on("data", chunk => { body += chunk; });
  req.on("end", () => {
    res.writeHead(200, { "content-type": "text/plain",
                         "cache-control": "no-store" });
    res.end("echo:" + body);
  });
});
await new Promise(r => server.listen(0, "127.0.0.1", r));
const port = server.address().port;
const realFetch = globalThis.fetch;
const duplexSeen = [];
globalThis.fetch = (url, init) => {
  duplexSeen.push(init ? init.duplex : undefined);
  const u = new URL(url);
  return realFetch(
    `http://127.0.0.1:${port}${u.pathname}${u.search}`, init);
};
const env = { ENTRY_KV: {
  async get(k) {
    if (k === "duty") return JSON.stringify(
      { duty: "machine-a", fence: 7, at: now, ready: true });
    if (k === "fence_floor_v2") return JSON.stringify(
      { fence: 7, at: now, duty: "machine-a" });
    return null;
  },
  async put() {},
}};
globalThis.caches = { default: {
  async match() { return undefined; },
  async put() {},
}};
async function call(request) {
  const waits = [];
  const resp = await worker.fetch(request, env,
    { waitUntil(p) { waits.push(p); } });
  await Promise.all(waits);
  return resp;
}
const stream = new ReadableStream({
  start(controller) {
    const enc = new TextEncoder();
    controller.enqueue(enc.encode("aa"));
    controller.enqueue(enc.encode("bb"));
    controller.close();
  }});
let resp = await call(new Request(
  "https://www.example.com/submit", {
    method: "POST", body: stream, duplex: "half",
    headers: { "content-type": "text/plain" } }));
assert(resp.status === 200, "real fetch upload " + resp.status);
assert((await resp.text()) === "echo:aabb",
  "real fetch upload body intact");
assert(duplexSeen.at(-1) === "half", "duplex half sent");
resp = await call(new Request("https://www.example.com/api"));
assert(resp.status === 200, "real fetch GET");
await resp.text();
assert(duplexSeen.at(-1) === undefined, "GET no duplex");
resp = await call(new Request(
  "https://www.example.com/submit", { method: "POST" }));
assert(resp.status === 200, "real fetch bodyless POST");
await resp.text();
assert(duplexSeen.at(-1) === undefined,
  "bodyless POST no duplex");
server.closeAllConnections();
server.close();
console.log("WORKER_REAL_FETCH_OK");
"""
        with tempfile.TemporaryDirectory() as td:
            Path(td, "entry-worker.mjs").write_text(worker)
            Path(td, "harness.mjs").write_text(harness)
            run = subprocess.run(
                [node, str(Path(td, "harness.mjs"))],
                capture_output=True, text=True, timeout=30)
            self.assertEqual(run.returncode, 0,
                             run.stdout + run.stderr)
            self.assertIn("WORKER_REAL_FETCH_OK", run.stdout)


class TestEntryStartupHardening(unittest.TestCase):
    """Empty-allowlist gate, state-file parent, generated-file
    preflight/atomic/no-symlink, TargetFile unexpected-error
    cleanup, floor directory-fsync best-effort, IPv6 bind."""

    def test_empty_allowlist_refused_all_modes_dev_switch_only(self):
        now = int(time.time())
        with tempfile.TemporaryDirectory() as td:
            target = Path(td, "entry.json")
            target.write_text(json.dumps(
                {"duty": "machine-a", "fence": 1, "at": now,
                 "ready": True,
                 "base_url": "https://a.example.org"}))
            # --check-target with no allowlist: refused (exit 2),
            # payload base_url is not trusted by default.
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as cm:
                    ep.main(["--check-target",
                             "--target-file", str(target)])
            self.assertEqual(cm.exception.code, 2)
            # --init with no allowlist: refused, nothing written.
            out = Path(td, "gen")
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as cm:
                    ep.main(["--init", str(out)])
            self.assertEqual(cm.exception.code, 2)
            self.assertFalse(out.exists())
            with self.assertRaises(SystemExit):
                ep.generate_entry_configs(out, {},
                                          "www.example.com")
            self.assertFalse(out.exists())
            # Serving with no allowlist: refused before binding.
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as cm:
                    ep.main(["--target-file", str(target),
                             "--port", "0"])
            self.assertEqual(cm.exception.code, 2)
            # Explicit dev switch: check passes, warning is loud.
            err = io.StringIO()
            with contextlib.redirect_stdout(io.StringIO()), \
                    contextlib.redirect_stderr(err):
                rc = ep.main(["--check-target",
                              "--target-file", str(target),
                              "--dev-allow-empty-allowlist"])
            self.assertEqual(rc, 0)
            self.assertIn("TRUSTED", err.getvalue())

    def test_state_file_parent_created_serving_refused_check(self):
        now = int(time.time())
        with tempfile.TemporaryDirectory() as td:
            target = Path(td, "entry.json")
            target.write_text(json.dumps(
                {"duty": "machine-a", "fence": 1, "at": now,
                 "ready": True}))
            state = Path(td, "deep", "deeper", "floor.json")
            base = ["--target-file", str(target),
                    "--state-file", str(state),
                    "--upstream",
                    "machine-a=https://a.example.org"]
            # --check-target: read-only, missing parent is a
            # prominent startup error, creates nothing.
            with self.assertRaises(SystemExit) as cm:
                ep.main(["--check-target"] + base)
            self.assertIn("does not exist", str(cm.exception))
            self.assertFalse(Path(td, "deep").exists())
            # Serving preparation creates + probes the parent.
            prepared = ep._prepare_state_file(str(state),
                                              persist=True)
            self.assertEqual(prepared, state)
            self.assertTrue(state.parent.is_dir())
            self.assertEqual(list(state.parent.iterdir()), [])
            # Now check-target works and still writes no floor.
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(
                    ep.main(["--check-target"] + base), 0)
            self.assertFalse(state.exists())
            # A directory as the state FILE is refused loudly.
            with self.assertRaises(SystemExit) as cm:
                ep._prepare_state_file(str(state.parent),
                                       persist=True)
            self.assertIn("is a directory", str(cm.exception))

    def test_generate_preflight_all_before_any_write(self):
        with tempfile.TemporaryDirectory() as td:
            out = Path(td, "gen")
            out.mkdir()
            # The LAST file already exists: earlier files must
            # not be written before the refusal.
            (out / "entry-target.example.json").write_text("keep")
            with self.assertRaises(SystemExit) as cm:
                ep.generate_entry_configs(out, UPSTREAMS,
                                          "www.example.com")
            self.assertIn("exists", str(cm.exception))
            self.assertEqual({p.name for p in out.iterdir()},
                             {"entry-target.example.json"})
            self.assertEqual(
                (out / "entry-target.example.json").read_text(),
                "keep")

    def test_generate_symlink_destination_refused_even_force(self):
        with tempfile.TemporaryDirectory() as td:
            out = Path(td, "gen")
            out.mkdir()
            victim = Path(td, "victim.conf")
            victim.write_text("victim")
            (out / "entry-nginx.conf").symlink_to(victim)
            for force in (False, True):
                with self.subTest(force=force):
                    with self.assertRaises(SystemExit) as cm:
                        ep.generate_entry_configs(
                            out, UPSTREAMS, "www.example.com",
                            force=force)
                    self.assertIn("symlink", str(cm.exception))
                    self.assertEqual(victim.read_text(), "victim")
                    self.assertTrue(
                        (out / "entry-nginx.conf").is_symlink())
                    # Nothing else was written either.
                    self.assertEqual(
                        {p.name for p in out.iterdir()},
                        {"entry-nginx.conf"})

    def test_generate_force_replaces_atomically_no_temp_left(self):
        with tempfile.TemporaryDirectory() as td:
            out = Path(td, "gen")
            written = ep.generate_entry_configs(
                out, UPSTREAMS, "www.example.com")
            self.assertEqual(len(written), 4)
            (out / "entry-Caddyfile").write_text("stale")
            ep.generate_entry_configs(out, UPSTREAMS,
                                      "www.example.com",
                                      force=True)
            self.assertNotEqual(
                (out / "entry-Caddyfile").read_text(), "stale")
            self.assertEqual(
                {p.name for p in out.iterdir()},
                {"entry-nginx.conf", "entry-Caddyfile",
                 "entry-worker.js", "entry-target.example.json"})

    def test_target_file_unexpected_exception_cleanup(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td, "entry.json")
            store = ep.TargetStore(UPSTREAMS, max_age=3600,
                                   clock=lambda: NOW)
            target_file = ep.TargetFile(path, store)
            path.write_text(json.dumps(payload(ready=True)))
            real_offer = store.offer
            store.offer = lambda data: (_ for _ in ()).throw(
                RuntimeError("boom"))
            # wait=True must return, not hang or raise.
            self.assertIsNone(target_file.refresh(wait=True))
            self.assertEqual(target_file.last_error,
                             "target_refresh_failed:RuntimeError")
            self.assertFalse(target_file._inflight)
            self.assertTrue(target_file._done.is_set())
            # A rewritten file is judged afresh and recovers.
            store.offer = real_offer
            path.write_text(json.dumps(
                payload("machine-b", fence=8, ready=True)))
            self.assertEqual(
                target_file.refresh(wait=True).duty, "machine-b")
            self.assertIsNone(target_file.last_error)

    def test_floor_dir_fsync_failure_is_best_effort(self):
        from unittest import mock
        with tempfile.TemporaryDirectory() as td:
            state = Path(td, "floor.json")
            store = ep.TargetStore(UPSTREAMS, max_age=3600,
                                   state_path=state,
                                   clock=lambda: NOW)
            real_fsync = os.fsync
            calls = {"n": 0}

            def flaky_fsync(fd):
                calls["n"] += 1
                if calls["n"] > 1:
                    raise OSError("dir fsync unsupported")
                return real_fsync(fd)

            with mock.patch.object(ep.os, "fsync", flaky_fsync):
                accepted = store.offer(payload(ready=True),
                                       now=NOW)
            self.assertEqual(accepted.duty, "machine-a")
            self.assertTrue(state.exists())

    def test_cli_numeric_knobs_unified_validation(self):
        # port/max-age/retries/stale/trial: finite + in range,
        # judged by one table with ap.error (exit 2) in every
        # mode -- no traceback, no silently-dead inf/nan/huge.
        bad = [
            ("--port", "0"), ("--port", "65536"),
            ("--port", "-1"),
            ("--max-age", "0"), ("--max-age", "-5"),
            ("--max-age", "nan"), ("--max-age", "inf"),
            ("--max-age", "2592001"),
            ("--retries", "-1"), ("--retries", "11"),
            ("--stale-if-error", "-1"),
            ("--stale-if-error", "2592001"),
            ("--trial-interval", "0"),
            ("--trial-interval", "-1"),
            ("--trial-interval", "nan"),
            ("--trial-interval", "inf"),
            ("--trial-interval", "3601"),
            # Deadline/timeout giant values: capped like the
            # rest (connect/header 1h, read/body/response and
            # graces 1 day), never pin-a-slot-forever.
            ("--upstream-connect-timeout", "0"),
            ("--upstream-connect-timeout", "-1"),
            ("--upstream-connect-timeout", "nan"),
            ("--upstream-connect-timeout", "inf"),
            ("--upstream-connect-timeout", "3601"),
            ("--upstream-connect-timeout", "1e308"),
            ("--upstream-read-timeout", "0"),
            ("--upstream-read-timeout", "inf"),
            ("--upstream-read-timeout", "86401"),
            ("--upstream-read-timeout", "1e308"),
            ("--header-deadline", "0"),
            ("--header-deadline", "inf"),
            ("--header-deadline", "3601"),
            ("--body-deadline", "0"),
            ("--body-deadline", "nan"),
            ("--body-deadline", "86401"),
            ("--body-grace", "-1"),
            ("--body-grace", "inf"),
            ("--body-grace", "86401"),
            ("--response-deadline", "0"),
            ("--response-deadline", "inf"),
            ("--response-deadline", "86401"),
            ("--response-deadline", "1e308"),
            ("--response-grace", "-1"),
            ("--response-grace", "nan"),
            ("--response-grace", "86401"),
        ]
        for flag, value in bad:
            with self.subTest(flag=flag, value=value):
                err = io.StringIO()
                with contextlib.redirect_stderr(err):
                    with self.assertRaises(SystemExit) as cm:
                        ep.main([flag, value, "--check-target",
                                 "--dev-allow-empty-allowlist"])
                self.assertEqual(cm.exception.code, 2)
                self.assertIn(flag, err.getvalue())
        # Boundary values are accepted (validation passes; the
        # check-target verdict itself is the usual 0/1).
        with tempfile.TemporaryDirectory() as td:
            target = Path(td, "entry.json")
            target.write_text(json.dumps(
                {"duty": "machine-a", "fence": 1,
                 "at": int(time.time()), "ready": True,
                 "base_url": "https://a.example.org"}))
            with contextlib.redirect_stdout(io.StringIO()), \
                    contextlib.redirect_stderr(io.StringIO()):
                rc = ep.main([
                    "--check-target", "--target-file", str(target),
                    "--dev-allow-empty-allowlist",
                    "--port", "65535", "--max-age", "2592000",
                    "--retries", "10", "--stale-if-error", "0",
                    "--trial-interval", "3600",
                    "--upstream-connect-timeout", "3600",
                    "--upstream-read-timeout", "86400",
                    "--header-deadline", "3600",
                    "--body-deadline", "86400",
                    "--body-grace", "86400",
                    "--response-deadline", "86400",
                    "--response-grace", "86400"])
            self.assertEqual(rc, 0)

    def test_deadline_timeout_caps_library_entry_points(self):
        # Same MAX_* caps at the library entries (http_transport
        # / make_handler, hence create_entry_server): giant,
        # nan/inf, bool and huge-int values are ValueError,
        # never OverflowError or a silently-pinned slot; the
        # cap itself is accepted.
        for kw in ({"connect_timeout": 3601},
                   {"connect_timeout": 1e308},
                   {"read_timeout": 86401},
                   {"read_timeout": 10 ** 400},
                   {"read_timeout": True},
                   {"connect_timeout": float("nan")},
                   {"read_timeout": float("inf")},
                   {"connect_timeout": 0}):
            with self.subTest(kw=list(kw)):
                with self.assertRaises(ValueError):
                    ep.http_transport(**kw)
        ep.http_transport(connect_timeout=3600,
                          read_timeout=86400)
        for kw in ({"header_deadline": 3601},
                   {"header_deadline": 10 ** 400},
                   {"body_deadline": 86401},
                   {"body_deadline": float("inf")},
                   {"response_deadline": 86401},
                   {"response_deadline": True},
                   {"body_grace": 86401},
                   {"body_grace": 10 ** 400},
                   {"response_grace": 86401},
                   {"response_grace": float("nan")}):
            with self.subTest(kw=list(kw)):
                with self.assertRaises(ValueError):
                    ep.make_handler(object(), **kw)
        ep.make_handler(object(), header_deadline=3600,
                        body_deadline=86400,
                        response_deadline=86400,
                        body_grace=86400, response_grace=86400)

    def test_library_numeric_giant_caps(self):
        # TargetStore / EntryProxy / make_handler /
        # EntryHTTPServer numeric knobs: giant finite (1e308),
        # huge-int (10**400), nan/inf/bool values are clean
        # ValueError at construction (never OverflowError or
        # a silently unbounded cache/slot/target), and the
        # caps themselves are accepted.
        huge = 10 ** 400
        for bad in (0, -1, float("nan"), float("inf"), 1e308,
                    huge, True, "3600",
                    ep.MAX_TARGET_MAX_AGE_SECONDS + 1):
            with self.subTest(max_age=repr(bad)):
                with self.assertRaises(ValueError):
                    ep.TargetStore(UPSTREAMS, max_age=bad)
        ep.TargetStore(
            UPSTREAMS, max_age=ep.MAX_TARGET_MAX_AGE_SECONDS)
        base = dict(retries=0, sleep=lambda _s: None)
        for kw in ({"retries": 11}, {"retries": huge},
                   {"retries": True}, {"retries": 1.5},
                   {"retry_delay": -1},
                   {"retry_delay": 1e308},
                   {"retry_delay": huge},
                   {"static_max_age": -1},
                   {"static_max_age": huge},
                   {"stale_if_error": -1},
                   {"stale_if_error": 1e308},
                   {"cache_max_entries": -1},
                   {"cache_max_entries": huge},
                   {"cache_entry_max_bytes": -1},
                   {"cache_entry_max_bytes": huge},
                   {"cache_total_max_bytes": -1},
                   {"cache_total_max_bytes": 1e308},
                   {"trial_interval": 0},
                   {"trial_interval": 3601},
                   {"trial_interval": huge},
                   {"trial_interval": float("nan")}):
            with self.subTest(kw=list(kw)):
                with self.assertRaises(ValueError):
                    ep.EntryProxy(lambda force: None, object(),
                                  **{**base, **kw})
        ep.EntryProxy(
            lambda force: None, object(), retries=ep.MAX_RETRIES,
            retry_delay=ep.MAX_RETRY_DELAY_SECONDS,
            static_max_age=ep.MAX_STATIC_MAX_AGE_SECONDS,
            stale_if_error=ep.MAX_STALE_IF_ERROR_SECONDS,
            cache_max_entries=ep.MAX_CACHE_ENTRIES,
            cache_entry_max_bytes=ep.MAX_CACHE_ENTRY_BYTES,
            cache_total_max_bytes=ep.MAX_CACHE_TOTAL_BYTES,
            trial_interval=ep.MAX_TRIAL_INTERVAL_SECONDS,
            sleep=lambda _s: None)
        for kw in ({"max_body": 0}, {"max_body": huge},
                   {"max_body": ep.MAX_BODY_BYTES + 1},
                   {"body_min_rate": -1},
                   {"body_min_rate": 1e308},
                   {"body_min_rate": huge},
                   {"response_min_rate": float("inf")},
                   {"response_min_rate": huge}):
            with self.subTest(kw=list(kw)):
                with self.assertRaises(ValueError):
                    ep.make_handler(object(), **kw)
        ep.make_handler(object(), max_body=ep.MAX_BODY_BYTES,
                        body_min_rate=ep.MAX_MIN_RATE_BYTES,
                        response_min_rate=ep.MAX_MIN_RATE_BYTES)
        for kw in ({"max_concurrent": 0},
                   {"max_concurrent": huge},
                   {"max_concurrent":
                    ep.MAX_CONCURRENT_CONNECTIONS + 1},
                   {"health_reserve": -1},
                   {"health_reserve": huge}):
            with self.subTest(kw=list(kw)):
                with self.assertRaises(ValueError):
                    ep.create_entry_server(
                        "127.0.0.1", 0, object(), **kw)
        server = ep.create_entry_server(
            "127.0.0.1", 0, object(),
            max_concurrent=ep.MAX_CONCURRENT_CONNECTIONS,
            health_reserve=ep.MAX_HEALTH_RESERVE_CONNECTIONS)
        server.server_close()

    def test_generate_commit_failure_rolls_back_force(self):
        from unittest import mock
        with tempfile.TemporaryDirectory() as td:
            out = Path(td, "gen")
            out.mkdir()
            names = ("entry-nginx.conf", "entry-Caddyfile",
                     "entry-worker.js",
                     "entry-target.example.json")
            for name in names:
                (out / name).write_text("old-" + name)
            real_replace = os.replace
            failed = []

            def flaky_replace(src, dst):
                if str(dst).endswith("entry-worker.js") \
                        and not failed:
                    failed.append(dst)
                    raise OSError("commit boom")
                return real_replace(src, dst)

            with mock.patch.object(ep.os, "replace",
                                   flaky_replace):
                with self.assertRaises(SystemExit) as cm:
                    ep.generate_entry_configs(
                        out, UPSTREAMS, "www.example.com",
                        force=True)
            self.assertIn("rolled back", str(cm.exception))
            # Already-written files restored, rest untouched,
            # no temp/backup litter.
            self.assertEqual({p.name for p in out.iterdir()},
                             set(names))
            for name in names:
                self.assertEqual((out / name).read_text(),
                                 "old-" + name)

    def test_generate_rollback_incomplete_reports_list(self):
        from unittest import mock
        with tempfile.TemporaryDirectory() as td:
            out = Path(td, "gen")
            out.mkdir()
            names = ("entry-nginx.conf", "entry-Caddyfile",
                     "entry-worker.js",
                     "entry-target.example.json")
            for name in names:
                (out / name).write_text("old-" + name)
            real_replace = os.replace

            def flaky_replace(src, dst):
                # Commit of the worker fails; restoring the
                # nginx backup (src is a .bak- file) fails too.
                if str(dst).endswith("entry-worker.js"):
                    raise OSError("commit boom")
                if ".bak-" in str(src) and str(dst).endswith(
                        "entry-nginx.conf"):
                    raise OSError("restore boom")
                return real_replace(src, dst)

            with mock.patch.object(ep.os, "replace",
                                   flaky_replace):
                with self.assertRaises(SystemExit) as cm:
                    ep.generate_entry_configs(
                        out, UPSTREAMS, "www.example.com",
                        force=True)
            msg = str(cm.exception)
            self.assertIn("rollback incomplete", msg)
            self.assertIn("NOT rolled back", msg)
            self.assertIn("entry-nginx.conf", msg)
            self.assertIn("manual recovery", msg)
            # Caddyfile was restored; the nginx backup is
            # retained for manual recovery and still holds the
            # original content.
            self.assertEqual(
                (out / "entry-Caddyfile").read_text(),
                "old-entry-Caddyfile")
            backups = [p for p in out.iterdir()
                       if ".bak-" in p.name]
            self.assertEqual(len(backups), 1)
            self.assertEqual(backups[0].read_text(),
                             "old-entry-nginx.conf")

    def test_generate_backup_cleanup_partial_no_fake_rollback(self):
        # Backup cleanup partly succeeds, then fails: files
        # whose backup was already deleted cannot be rolled
        # back -- their NEW content stays and is listed NOT
        # rolled back, never deleted to fake a rollback.  An
        # originally-absent file still rolls back by removal;
        # still-backed-up files restore their original.
        from unittest import mock
        with tempfile.TemporaryDirectory() as td:
            out = Path(td, "gen")
            out.mkdir()
            # entry-nginx.conf originally absent; the rest exist.
            for name in ("entry-Caddyfile", "entry-worker.js",
                         "entry-target.example.json"):
                (out / name).write_text("old-" + name)
            real_unlink = os.unlink

            def flaky_unlink(path, *a, **kw):
                if ".entry-worker.js.bak-" in str(path):
                    raise OSError("cleanup boom")
                return real_unlink(path, *a, **kw)

            with mock.patch.object(ep.os, "unlink", flaky_unlink):
                with self.assertRaises(SystemExit) as cm:
                    ep.generate_entry_configs(
                        out, UPSTREAMS, "www.example.com",
                        force=True)
            msg = str(cm.exception)
            self.assertIn("rollback incomplete", msg)
            self.assertIn("already removed", msg)
            self.assertIn("NOT rolled back", msg)
            self.assertIn("entry-Caddyfile", msg)
            # Originally absent: removed (real rollback).
            self.assertFalse((out / "entry-nginx.conf").exists())
            # Backup already cleaned: NEW content left in
            # place, not deleted to impersonate a rollback.
            self.assertNotEqual(
                (out / "entry-Caddyfile").read_text(),
                "old-entry-Caddyfile")
            # Backups still present: originals restored.
            self.assertEqual(
                (out / "entry-worker.js").read_text(),
                "old-entry-worker.js")
            self.assertEqual(
                (out / "entry-target.example.json").read_text(),
                "old-entry-target.example.json")
            self.assertEqual(
                {p.name for p in out.iterdir()},
                {"entry-Caddyfile", "entry-worker.js",
                 "entry-target.example.json"})

    def test_generate_alias_destinations_refused(self):
        with tempfile.TemporaryDirectory() as td:
            out = Path(td, "gen")
            out.mkdir()
            # Two generated names hardlinked to one inode.
            (out / "entry-nginx.conf").write_text("keep")
            os.link(out / "entry-nginx.conf",
                    out / "entry-Caddyfile")
            with self.assertRaises(SystemExit) as cm:
                ep.generate_entry_configs(
                    out, UPSTREAMS, "www.example.com", force=True)
            self.assertIn("alias", str(cm.exception))
            self.assertEqual(
                (out / "entry-nginx.conf").read_text(), "keep")
            self.assertEqual(
                {p.name for p in out.iterdir()},
                {"entry-nginx.conf", "entry-Caddyfile"})

    def test_ipv6_bind_dual_stack_and_nginx_listen(self):
        if not socket.has_ipv6:
            self.skipTest("no IPv6 in this environment")
        store = ep.TargetStore(UPSTREAMS, clock=lambda: NOW)
        store.offer(payload(ready=True), now=NOW)
        proxy = make_proxy(store, FakeTransport([]))
        server = ep.create_entry_server("::", 0, proxy)
        thread = threading.Thread(target=server.serve_forever,
                                  daemon=True)
        thread.start()
        try:
            self.assertEqual(server.address_family,
                             socket.AF_INET6)
            port = server.server_address[1]
            # IPv6 loopback answers...
            conn = http.client.HTTPConnection("::1", port,
                                              timeout=5)
            conn.request("GET", ep.HEALTH_PATH)
            resp = conn.getresponse()
            self.assertEqual(resp.status, 200)
            resp.read()
            conn.close()
            # ...and IPv4 on the same socket (dual-stack),
            # where the platform permits V6ONLY=0.
            if server.socket.getsockopt(
                    socket.IPPROTO_IPV6,
                    socket.IPV6_V6ONLY) == 0:
                conn = http.client.HTTPConnection(
                    "127.0.0.1", port, timeout=5)
                conn.request("GET", ep.HEALTH_PATH)
                resp = conn.getresponse()
                self.assertEqual(resp.status, 200)
                resp.read()
                conn.close()
        finally:
            server.shutdown()
            server.server_close()
        nginx = ep.render_nginx(UPSTREAMS, "www.example.com")
        self.assertIn("listen 443 ssl;", nginx)
        self.assertIn("listen [::]:443 ssl;", nginx)


class TestArgparseAbbreviationsRejected(unittest.TestCase):
    def test_prefix_flags_rejected(self):
        # allow_abbrev=False: --dev must not silently become
        # --dev-allow-empty-allowlist (trusting an unallowlisted
        # target), nor --forc -> --force.
        for argv in (["--dev"], ["--dev-allow"],
                     ["--forc"], ["--check-t"]):
            with self.subTest(argv=argv):
                with contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit) as cm:
                        ep.main(argv)
                self.assertEqual(cm.exception.code, 2)



class TestInflightBodyBudget(unittest.TestCase):
    """Global in-flight body-byte budget: buffered-body memory
    is bounded by the budget, not max_concurrent x max_body."""

    def _serve(self, transport, **kw):
        store = ep.TargetStore(UPSTREAMS, max_age=3600,
                               clock=lambda: NOW)
        store.offer(payload("machine-a", ready=True), now=NOW)
        server = ep.create_entry_server(
            "127.0.0.1", 0, make_proxy(store, transport), **kw)
        threading.Thread(target=server.serve_forever,
                         daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server.server_address[1]

    @staticmethod
    def _recv_all(sock, timeout=5):
        sock.settimeout(timeout)
        data = b""
        try:
            while True:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                data += chunk
        except (ConnectionResetError, socket.timeout):
            pass
        return data

    def _raw(self, port, payload_bytes):
        with socket.create_connection(
                ("127.0.0.1", port), timeout=5) as sock:
            sock.sendall(payload_bytes)
            return self._recv_all(sock)

    def test_declared_body_over_budget_503_no_100_no_upstream(self):
        contacted = []

        def transport(target, method, path, headers, body):
            contacted.append(body)
            return 200, {}, iter([b"ok"])

        port = self._serve(transport, max_body=1000,
                           max_inflight_body_bytes=100)
        # Legal per-request size, over the global budget:
        # 503 + Retry-After, no 100 inviting it, no upstream.
        data = self._raw(
            port, b"POST /up HTTP/1.1\r\nHost: x\r\n"
            b"Expect: 100-continue\r\n"
            b"Content-Length: 500\r\n\r\n")
        self.assertNotIn(b"100 Continue", data)
        self.assertIn(b" 503 ", data.split(b"\r\n", 1)[0] + b" ")
        self.assertIn(b"retry-after: 5", data.lower())
        self.assertIn(b"cache-control: no-store", data.lower())
        self.assertEqual(contacted, [])
        # Within budget: admitted normally.
        data = self._raw(
            port, b"POST /up HTTP/1.1\r\nHost: x\r\n"
            b"Content-Length: 5\r\nConnection: close\r\n\r\nhello")
        self.assertIn(b" 200 ", data.split(b"\r\n", 1)[0] + b" ")
        self.assertEqual(contacted, [b"hello"])

    def test_concurrent_uploads_share_budget_and_release(self):
        contacted = []

        def transport(target, method, path, headers, body):
            contacted.append(body)
            return 200, {}, iter([b"ok"])

        port = self._serve(transport, max_body=1000,
                           max_inflight_body_bytes=100)
        # First upload reserves the whole budget while its
        # body is still arriving.  Expect: 100-continue makes
        # the reservation observable deterministically: the
        # server reserves BEFORE sending 100, so once the
        # interim response arrives the budget is held.
        first = socket.create_connection(("127.0.0.1", port),
                                         timeout=5)
        self.addCleanup(first.close)
        first.sendall(b"POST /up HTTP/1.1\r\nHost: x\r\n"
                      b"Expect: 100-continue\r\n"
                      b"Content-Length: 100\r\n"
                      b"Connection: close\r\n\r\n")
        first.settimeout(5)
        interim = b""
        while b"\r\n\r\n" not in interim:
            chunk = first.recv(4096)
            self.assertTrue(chunk, "no 100 Continue")
            interim += chunk
        self.assertIn(b"100 Continue", interim)
        # Second upload cannot fit: 503 at once.
        data = self._raw(
            port, b"POST /up HTTP/1.1\r\nHost: x\r\n"
            b"Content-Length: 1\r\n\r\nz")
        self.assertIn(b" 503 ", data.split(b"\r\n", 1)[0] + b" ")
        # Completing the first upload releases the budget.
        first.sendall(b"x" * 100)
        self.assertIn(b" 200 ",
                      self._recv_all(first).split(b"\r\n", 1)[0]
                      + b" ")
        data = self._raw(
            port, b"POST /up HTTP/1.1\r\nHost: x\r\n"
            b"Content-Length: 100\r\nConnection: close\r\n\r\n"
            + b"y" * 100)
        self.assertIn(b" 200 ", data.split(b"\r\n", 1)[0] + b" ")
        self.assertEqual(contacted, [b"x" * 100, b"y" * 100])

    def test_chunked_over_budget_mid_body_503(self):
        contacted = []

        def transport(target, method, path, headers, body):
            contacted.append(body)
            return 200, {}, iter([b"ok"])

        port = self._serve(transport, max_body=1000,
                           max_inflight_body_bytes=10)
        data = self._raw(
            port, b"POST /up HTTP/1.1\r\nHost: x\r\n"
            b"Transfer-Encoding: chunked\r\n\r\n"
            b"8\r\n12345678\r\n8\r\n12345678\r\n0\r\n\r\n")
        self.assertIn(b" 503 ", data.split(b"\r\n", 1)[0] + b" ")
        self.assertIn(b"retry-after: 5", data.lower())
        self.assertEqual(contacted, [])
        # Budget was released on the refusal path: a fitting
        # chunked upload succeeds right after.
        data = self._raw(
            port, b"POST /up HTTP/1.1\r\nHost: x\r\n"
            b"Transfer-Encoding: chunked\r\n"
            b"Connection: close\r\n\r\n5\r\nhello\r\n0\r\n\r\n")
        self.assertIn(b" 200 ", data.split(b"\r\n", 1)[0] + b" ")
        self.assertEqual(contacted, [b"hello"])

    def test_budget_validation_and_cli(self):
        store = ep.TargetStore(UPSTREAMS, max_age=3600,
                               clock=lambda: NOW)
        proxy = make_proxy(store, FakeTransport([]))
        for kw in ({"max_inflight_body_bytes": 0},
                   {"max_inflight_body_bytes": -1},
                   {"max_inflight_body_bytes":
                    ep.MAX_INFLIGHT_BODY_BYTES + 1},
                   {"max_inflight_body_bytes": 1.5},
                   {"max_inflight_body_bytes": True}):
            with self.assertRaises(ValueError, msg=str(kw)):
                ep.make_handler(proxy, **kw)
        ep.make_handler(
            proxy,
            max_inflight_body_bytes=ep.MAX_INFLIGHT_BODY_BYTES)
        for argv in (["--max-inflight-body-bytes", "0"],
                     ["--max-inflight-body-bytes",
                      str(ep.MAX_INFLIGHT_BODY_BYTES + 1)]):
            with contextlib.redirect_stderr(io.StringIO()), \
                    self.assertRaises(SystemExit) as cm:
                ep.main(argv)
            self.assertEqual(cm.exception.code, 2, argv)

    def test_generated_entry_configs_mode_0640(self):
        import stat
        with tempfile.TemporaryDirectory() as td:
            out = Path(td, "entry-config")
            written = ep.generate_entry_configs(
                out, UPSTREAMS, "www.example.com")
            self.assertTrue(written)
            for path in written:
                self.assertEqual(
                    stat.S_IMODE(path.stat().st_mode), 0o640,
                    str(path))


if __name__ == "__main__":
    unittest.main()
