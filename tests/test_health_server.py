"""Health/readiness endpoint tests: /healthz vs /readyz vs /health."""
import json
import socket
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "examples"))

import health_server  # noqa: E402


class HealthServerCase(unittest.TestCase):
    def start(self, **kwargs):
        kwargs.setdefault("cache_ttl", 0)
        server = health_server.create_server("127.0.0.1", 0, **kwargs)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.server = server
        return server.server_address[1]

    def get(self, port, path, method="GET", timeout=5):
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}{path}", method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                body = resp.read()
                return resp.status, json.loads(body) if body else None
        except urllib.error.HTTPError as exc:
            body = exc.read()
            return exc.code, json.loads(body) if body else None


class TestLivenessVsReadiness(HealthServerCase):
    def test_health_legacy_and_healthz_are_liveness_only(self):
        calls = []
        port = self.start(checks={"db": lambda: calls.append(1) or False})
        self.assertEqual(self.get(port, "/health"), (200, {"ok": True}))
        self.assertEqual(self.get(port, "/healthz"),
                         (200, {"ok": True, "status": "alive"}))
        # Liveness must not run dependency checks: a shared DB outage
        # must not make the process look dead.
        self.assertEqual(calls, [])

    def test_readyz_all_checks_pass(self):
        port = self.start(
            version="1.4.2", expected_version="1.4.2",
            checks={"db": lambda: True, "cache": lambda: None,
                    "queue": lambda: {"ok": True, "detail": "hidden"}})
        status, body = self.get(port, "/readyz")
        self.assertEqual(status, 200)
        self.assertEqual(body, {
            "ok": True, "status": "ready", "version": "1.4.2",
            "checks": {"cache": True, "db": True, "process": True,
                       "queue": True, "version": True}})

    def test_normalize_result_enumerated_success_only(self):
        # Ok ONLY for True / None / {"ok": True} / (True, ...).
        # Truthy-but-unenumerated returns (a count, a status
        # string, a row) and near-misses must fail closed.
        for ok in (True, None, {"ok": True},
                   {"ok": True, "detail": "hidden"},
                   (True,), (True, "detail")):
            with self.subTest(result=repr(ok)):
                self.assertTrue(health_server._normalize_result(ok))
        for bad in (False, 0, 1, 1.0, "ok", "true", "", [],
                    [True], {"ok": 1}, {"ok": "true"},
                    {"ok": None}, {"ok": False}, {}, (1,),
                    (1, "detail"), (None,), (False,), (),
                    object()):
            with self.subTest(result=repr(bad)):
                self.assertFalse(
                    health_server._normalize_result(bad))
        # End to end: a check returning 1 / "ok" is NOT ready.
        for value in (1, "ok", [True]):
            checker = health_server.ReadinessChecker(
                {"db": lambda v=value: v}, cache_ttl=0)
            try:
                status, body = checker.evaluate()
            finally:
                checker.close()
            self.assertEqual(status, 503)
            self.assertFalse(json.loads(body)["checks"]["db"])
        port = self.start(checks={"db": lambda: 1})
        self.assertEqual(self.get(port, "/readyz")[0], 503)

    def test_readyz_failure_is_503_without_detail_leak(self):
        def boom():
            raise RuntimeError("db at secret-host.internal refused")

        port = self.start(version="1.4.2",
                          checks={"db": boom, "cache": lambda: False})
        status, body = self.get(port, "/readyz")
        self.assertEqual(status, 503)
        self.assertFalse(body["ok"])
        self.assertEqual(body["status"], "not_ready")
        self.assertEqual(body["checks"],
                         {"cache": False, "db": False, "process": True})
        self.assertNotIn("secret-host", json.dumps(body))
        # Process is still alive even though it is not ready.
        self.assertEqual(self.get(port, "/healthz")[0], 200)

    def test_readyz_unconfigured_checks_are_omitted_not_faked(self):
        port = self.start()
        status, body = self.get(port, "/readyz")
        self.assertEqual(status, 200)
        self.assertEqual(body["version"], "unknown")
        self.assertEqual(body["checks"], {"process": True})

    def test_readyz_version_mismatch_fails_candidate_gate(self):
        port = self.start(version="1.4.1", expected_version="1.4.2",
                          checks={"db": lambda: True})
        status, body = self.get(port, "/readyz")
        self.assertEqual(status, 503)
        self.assertEqual(body["checks"]["version"], False)
        self.assertEqual(body["checks"]["db"], True)

    def test_readyz_process_check_can_report_draining(self):
        draining = {"value": False}
        port = self.start(
            checks={"process": lambda: not draining["value"]})
        self.assertEqual(self.get(port, "/readyz")[0], 200)
        draining["value"] = True
        status, body = self.get(port, "/readyz")
        self.assertEqual(status, 503)
        self.assertEqual(body["checks"], {"process": False})
        self.assertEqual(self.get(port, "/healthz")[0], 200)

    def test_readyz_slow_check_times_out_as_not_ready(self):
        def slow():
            time.sleep(1.0)
            return True

        port = self.start(checks={"db": slow}, check_timeout=0.1)
        started = time.monotonic()
        status, body = self.get(port, "/readyz")
        self.assertLess(time.monotonic() - started, 0.9)
        self.assertEqual(status, 503)
        self.assertEqual(body["checks"]["db"], False)

    def test_readyz_result_is_cached_briefly(self):
        calls = []
        port = self.start(cache_ttl=60,
                          checks={"db": lambda: calls.append(1) or True})
        self.get(port, "/readyz")
        self.get(port, "/readyz")
        self.assertEqual(len(calls), 1)

    def test_head_and_query_and_unknown_paths(self):
        port = self.start()
        status, body = self.get(port, "/readyz?probe=1", method="HEAD")
        self.assertEqual((status, body), (200, None))
        self.assertEqual(self.get(port, "/status")[0], 404)
        self.assertEqual(self.get(port, "/readyz", method="POST")[0], 404)


class TestEnvFileChecks(unittest.TestCase):
    def test_sqlite_db_file_check(self):
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "app.sqlite3"
            conn = sqlite3.connect(db)
            conn.execute("CREATE TABLE t (id INTEGER)")
            conn.commit()
            conn.close()
            checks = health_server.checks_from_env(
                {"HEALTH_DB_FILE": str(db)})
            self.assertTrue(checks["db"]())

            corrupt = Path(td) / "corrupt.sqlite3"
            corrupt.write_bytes(b"not a database at all" * 16)
            checks = health_server.checks_from_env(
                {"HEALTH_DB_FILE": str(corrupt)})
            with self.assertRaises(Exception):
                checks["db"]()

            missing = Path(td) / "missing.sqlite3"
            checks = health_server.checks_from_env(
                {"HEALTH_DB_FILE": str(missing)})
            self.assertFalse(checks["db"]())
            self.assertFalse(missing.exists())  # probing creates nothing

    def test_ready_and_dependency_files(self):
        with tempfile.TemporaryDirectory() as td:
            ready = Path(td) / "app.ready"
            dep = Path(td) / "uploads.keep"
            dep.touch()
            checks = health_server.checks_from_env({
                "HEALTH_READY_FILE": str(ready),
                "HEALTH_DEPENDENCY_FILES": f"uploads={dep}",
            })
            self.assertFalse(checks["ready_file"]())
            ready.touch()
            self.assertTrue(checks["ready_file"]())
            self.assertTrue(checks["uploads"]())

    def test_malformed_env_fails_loudly(self):
        for env in ({"HEALTH_DB_TYPE": "sqlite"},
                    {"HEALTH_DB_FILE": "/x", "HEALTH_DB_TYPE": "bogus"},
                    {"HEALTH_DEPENDENCY_FILES": "no-equals-sign"},
                    {"HEALTH_DEPENDENCY_FILES": "Bad Name=/x"},
                    {"HEALTH_DEPENDENCY_FILES": "version=/x"},
                    {"HEALTH_DEPENDENCY_FILES": "db=/x,db=/y",
                     "HEALTH_DB_FILE": "/z"}):
            with self.assertRaises(ValueError, msg=str(env)):
                health_server.checks_from_env(env)


class TestValidation(unittest.TestCase):
    def test_bad_check_definitions_rejected(self):
        for kwargs in ({"checks": {"Bad": lambda: True}},
                       {"checks": {"version": lambda: True}},
                       {"checks": {"db": "not-callable"}},
                       {"version": "1.0 with spaces"},
                       {"expected_version": ""},
                       {"check_timeout": 0},
                       {"check_timeout": float("nan")},
                       {"check_timeout": 1e308},
                       {"check_timeout": 10 ** 400},
                       {"cache_ttl": -1},
                       {"cache_ttl": 10 ** 400},
                       {"header_deadline": 10 ** 400},
                       {"max_concurrent": 10 ** 400},
                       {"max_concurrent": 10001},
                       {"liveness_reserve": 10 ** 400},
                       {"liveness_reserve": 10001}):
            with self.assertRaises(ValueError, msg=str(kwargs)):
                health_server.create_server("127.0.0.1", 0, **kwargs)


class TestHungCheckAndLivenessReserve(HealthServerCase):
    def test_hung_check_single_flight_never_requeued(self):
        # A hung dependency check must be submitted exactly once:
        # repeated /readyz probes (concurrent and sequential)
        # reuse the same future and time out as not-ready instead
        # of queueing a new copy behind it per probe.
        release = threading.Event()
        calls = []
        lock = threading.Lock()

        def hung():
            with lock:
                calls.append(1)
            release.wait(10)
            return True

        port = self.start(checks={"db": hung}, check_timeout=0.1)
        results = []
        threads = [threading.Thread(
            target=lambda: results.append(self.get(port, "/readyz")[0]))
            for _ in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)
        for _ in range(3):
            self.assertEqual(self.get(port, "/readyz")[0], 503)
        self.assertEqual(results, [503] * 6)
        with lock:
            self.assertEqual(len(calls), 1,
                             "hung check was re-submitted / queued")
        # Liveness is unaffected while readiness hangs.
        self.assertEqual(self.get(port, "/healthz")[0], 200)
        release.set()
        # Once the hung check completes, the next evaluation
        # submits it afresh and readiness recovers.
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if self.get(port, "/readyz")[0] == 200:
                break
            time.sleep(0.05)
        else:
            self.fail("readyz never recovered after check released")
        with lock:
            # Recovery may come from the SAME hung future
            # completing inside a later evaluation's deadline
            # (calls stays 1) or from a fresh submission (2);
            # either is correct single-flight behaviour.
            self.assertIn(len(calls), (1, 2))

    def test_concurrent_readyz_share_one_evaluation(self):
        # Deterministic overlap, not a sleep race: the check
        # blocks until all 8 probes have JOINED the one flight,
        # however long accept/handler scheduling staggers them
        # under load.  (The old version slept 0.3s in the check
        # and assumed all 8 handlers would reach evaluate()
        # inside that window; under concurrent load they arrive
        # ~100ms apart, the first evaluation finishes before
        # the rest arrive, and with cache_ttl=0 the latecomers
        # correctly start a second evaluation -- calls == 2.)
        calls = []
        lock = threading.Lock()
        entered = threading.Event()
        release = threading.Event()

        def slow():
            with lock:
                calls.append(1)
            entered.set()
            release.wait(30)
            return True

        port = self.start(checks={"db": slow}, check_timeout=30.0)
        results = []
        barrier = threading.Barrier(8)

        def probe():
            barrier.wait(timeout=30)
            results.append(
                self.get(port, "/readyz", timeout=30)[0])

        threads = [threading.Thread(target=probe) for _ in range(8)]
        for t in threads:
            t.start()
        try:
            self.assertTrue(entered.wait(timeout=20),
                            "readiness check never started")
            # White-box synchronisation only (the assertions
            # below are on public behaviour): wait until the
            # leader + 7 followers are all participants in the
            # flight, then let the check complete.
            checker = self.server.readiness
            deadline = time.monotonic() + 20
            participants = 0
            while time.monotonic() < deadline:
                with checker._lock:
                    participants = checker._eval_participants
                if participants == 8:
                    break
                time.sleep(0.005)
            self.assertEqual(
                participants, 8,
                "probes did not all join one evaluation flight")
        finally:
            release.set()
        for t in threads:
            t.join(timeout=30)
        self.assertFalse(any(t.is_alive() for t in threads))
        self.assertEqual(results, [200] * 8)
        with lock:
            self.assertEqual(len(calls), 1)
        # Sharing is for overlapping calls, not a hidden cache:
        # cache_ttl=0 and the flight has drained, so the next
        # sequential probe re-evaluates.
        self.assertEqual(self.get(port, "/readyz")[0], 200)
        with lock:
            self.assertEqual(len(calls), 2)

    def _completed_undrained_checker(self, cache_ttl):
        """Checker whose first evaluation has COMPLETED but whose
        leader is blocked before leaving the flight (deterministic
        drain window, no sleep race).  The result cache is
        cleared white-box so sharing assertions isolate the
        drain rule from the cache.  Returns (checker, calls,
        state, leader_results, leader_thread, release_leave);
        flipping state["ok"] makes a fresh evaluation answer
        503 where sharing the completed one answers 200."""
        calls = []
        state = {"ok": True}

        def check():
            calls.append(1)
            return state["ok"]

        checker = health_server.ReadinessChecker(
            {"db": check}, cache_ttl=cache_ttl, check_timeout=2.0)
        self.addCleanup(checker.close)
        orig_leave = checker._leave_flight
        leave_entered = threading.Event()
        release_leave = threading.Event()
        leaves = []

        def blocked_first_leave(flight):
            leaves.append(flight)
            if len(leaves) == 1:
                leave_entered.set()
                release_leave.wait(10)
            return orig_leave(flight)

        checker._leave_flight = blocked_first_leave
        leader_results = []
        leader = threading.Thread(
            target=lambda: leader_results.append(checker.evaluate()))
        leader.start()
        self.assertTrue(leave_entered.wait(timeout=5),
                        "leader never reached flight drain")
        with checker._lock:
            checker._cached = None  # isolate drain sharing
            self.assertIsNotNone(checker._eval_completed_at)
            self.assertEqual(checker._eval_participants, 1)
        return (checker, calls, state, leader_results, leader,
                release_leave)

    def test_completed_flight_ttl0_never_shared_with_later_probe(self):
        (checker, calls, state, leader_results, leader,
         release_leave) = self._completed_undrained_checker(0)
        try:
            state["ok"] = False
            # cache_ttl=0: the completed (still draining) result
            # must NOT be shared; this probe re-evaluates.
            self.assertEqual(checker.evaluate()[0], 503)
            self.assertEqual(len(calls), 2)
        finally:
            release_leave.set()
            leader.join(timeout=5)
        self.assertFalse(leader.is_alive())
        self.assertEqual([r[0] for r in leader_results], [200])
        with checker._lock:
            self.assertEqual(checker._eval_participants, 0)
            self.assertIsNone(checker._flight)

    def test_completed_flight_shared_only_until_completion_plus_ttl(self):
        # Within completion + cache_ttl: drain sharing applies
        # (cache cleared above, so this is the flight, not the
        # cache, answering).
        (checker, calls, state, leader_results, leader,
         release_leave) = self._completed_undrained_checker(60)
        try:
            state["ok"] = False
            self.assertEqual(checker.evaluate()[0], 200)
            self.assertEqual(len(calls), 1)
        finally:
            release_leave.set()
            leader.join(timeout=5)
        self.assertEqual([r[0] for r in leader_results], [200])
        # Drained + cache cleared: next probe re-evaluates.
        self.assertEqual(checker.evaluate()[0], 503)
        self.assertEqual(len(calls), 2)

        # At/past completion + cache_ttl: no sharing, even
        # though the flight still has not drained.
        (checker, calls, state, leader_results, leader,
         release_leave) = self._completed_undrained_checker(0.25)
        try:
            time.sleep(0.4)  # past completion + 0.25
            state["ok"] = False
            self.assertEqual(checker.evaluate()[0], 503)
            self.assertEqual(len(calls), 2)
        finally:
            release_leave.set()
            leader.join(timeout=5)
        self.assertEqual([r[0] for r in leader_results], [200])

        # Exactly at the bound (white-box backdate): not shared.
        (checker, calls, state, leader_results, leader,
         release_leave) = self._completed_undrained_checker(60)
        try:
            with checker._lock:
                checker._flight.completed_at = \
                    time.monotonic() - 60
            state["ok"] = False
            self.assertEqual(checker.evaluate()[0], 503)
            self.assertEqual(len(calls), 2)
        finally:
            release_leave.set()
            leader.join(timeout=5)
        self.assertEqual([r[0] for r in leader_results], [200])

    def test_superseded_flight_participants_keep_their_result(self):
        # Leader + follower join flight 1; it completes (200)
        # but neither participant has left when a ttl=0 probe
        # supersedes it and evaluates afresh (503).  The old
        # participants must still collect flight 1's 200, not
        # flight 2's result or the new cache entry.
        calls = []
        state = {"ok": True}
        check_entered = threading.Event()
        release_check = threading.Event()

        def check():
            calls.append(1)
            check_entered.set()
            release_check.wait(10)
            return state["ok"]

        checker = health_server.ReadinessChecker(
            {"db": check}, cache_ttl=0, check_timeout=5.0)
        self.addCleanup(checker.close)
        orig_leave = checker._leave_flight
        leave_entered = threading.Event()
        release_leave = threading.Event()
        first_flight = []

        def blocked_first_flight_leave(flight):
            if not first_flight:
                first_flight.append(flight)
            if flight is first_flight[0]:
                leave_entered.set()
                release_leave.wait(10)
            return orig_leave(flight)

        checker._leave_flight = blocked_first_flight_leave
        results = []
        threads = [threading.Thread(
            target=lambda: results.append(checker.evaluate()))
            for _ in range(2)]
        try:
            threads[0].start()
            self.assertTrue(check_entered.wait(timeout=5))
            threads[1].start()
            deadline = time.monotonic() + 5
            participants = 0
            while time.monotonic() < deadline:
                with checker._lock:
                    participants = checker._eval_participants
                if participants == 2:
                    break
                time.sleep(0.005)
            self.assertEqual(participants, 2)
            release_check.set()
            self.assertTrue(leave_entered.wait(timeout=5),
                            "flight 1 never completed/drained")
            with checker._lock:
                checker._cached = None
            state["ok"] = False
            self.assertEqual(checker.evaluate()[0], 503)
            self.assertEqual(len(calls), 2)
        finally:
            release_check.set()
            release_leave.set()
            for t in threads:
                t.join(timeout=5)
        self.assertFalse(any(t.is_alive() for t in threads))
        self.assertEqual(sorted(r[0] for r in results), [200, 200])
        with checker._lock:
            self.assertEqual(checker._eval_participants, 0)
            self.assertIsNone(checker._flight)

    def test_readyz_flood_does_not_reset_liveness(self):
        release = threading.Event()
        calls = []

        def hung():
            calls.append(1)
            release.wait(10)
            return True

        port = self.start(checks={"db": hung}, check_timeout=2.0,
                          max_concurrent=4, liveness_reserve=2)
        results = []
        threads = [threading.Thread(
            target=lambda: results.append(self.get(port, "/readyz")[0]))
            for _ in range(12)]
        for t in threads:
            t.start()
        try:
            time.sleep(0.3)   # flood is in flight, check hung
            # Liveness still answers promptly (reserved capacity),
            # it is not reset by the readyz flood.
            started = time.monotonic()
            self.assertEqual(self.get(port, "/healthz"),
                             (200, {"ok": True, "status": "alive"}))
            self.assertEqual(self.get(port, "/health"),
                             (200, {"ok": True}))
            self.assertLess(time.monotonic() - started, 1.5)
        finally:
            release.set()
            for t in threads:
                t.join(timeout=10)
        # Every readyz probe got an answer (evaluated, shared, or
        # shed with 503) -- none hung or was reset without reply.
        self.assertEqual(len(results), 12)
        self.assertTrue(all(code in (200, 503) for code in results))
        self.assertEqual(len(calls), 1)

    def test_liveness_reserve_when_general_slots_full(self):
        # Occupy every general slot with connections that have
        # not finished sending their request; /healthz must
        # still be admitted through the liveness reserve.
        port = self.start(max_concurrent=3, liveness_reserve=2)
        blockers = []
        try:
            for _ in range(3):
                sock = socket.create_connection(
                    ("127.0.0.1", port), timeout=5)
                sock.sendall(b"GET /readyz HTTP/1.1\r\nHost: x\r\n")
                blockers.append(sock)
            time.sleep(0.3)
            self.assertEqual(self.get(port, "/healthz")[0], 200)
            self.assertEqual(self.get(port, "/health")[0], 200)
        finally:
            for sock in blockers:
                sock.close()

    def test_shed_readyz_drip_does_not_pin_accept_or_liveness(self):
        # Excess /readyz shedding must not run on the accept
        # loop: a drip-feeding shed client (a byte well inside
        # every per-recv timeout, headers never completed) used
        # to pin accept() indefinitely, so the liveness reserve
        # could never actually be admitted.
        port = self.start(max_concurrent=2, liveness_reserve=1)
        blockers = []
        drip = None
        stop_drip = threading.Event()
        try:
            for _ in range(2):   # occupy every general slot
                sock = socket.create_connection(
                    ("127.0.0.1", port), timeout=5)
                sock.sendall(b"GET /readyz HTTP/1.1\r\nHost: x\r\n")
                blockers.append(sock)
            time.sleep(0.3)
            drip = socket.create_connection(
                ("127.0.0.1", port), timeout=5)
            drip_started = time.monotonic()
            drip.sendall(b"GET /readyz HTTP/1.1\r\nHost: x\r\n")

            def drip_feed():
                while not stop_drip.is_set():
                    try:
                        drip.sendall(b"a")   # never completes
                    except OSError:
                        return
                    stop_drip.wait(0.05)

            threading.Thread(target=drip_feed, daemon=True).start()
            time.sleep(0.2)      # shed drain is now drip-pinned
            # Liveness is admitted promptly via the reserve while
            # the drip is still feeding the shed connection.
            started = time.monotonic()
            self.assertEqual(self.get(port, "/healthz"),
                             (200, {"ok": True, "status": "alive"}))
            self.assertLess(time.monotonic() - started, 1.0)
            # The shed itself is bounded by a TOTAL drain
            # deadline: the 503 arrives despite the drip.
            drip.settimeout(3)
            data = b""
            try:
                while b"\r\n\r\n" not in data:
                    chunk = drip.recv(4096)
                    if not chunk:
                        break
                    data += chunk
            except (ConnectionResetError, socket.timeout):
                pass
            self.assertIn(b" 503 ", data.split(b"\r\n", 1)[0] + b" ")
            self.assertLess(time.monotonic() - drip_started, 2.5)
        finally:
            stop_drip.set()
            for sock in blockers:
                sock.close()
            if drip is not None:
                drip.close()

    def test_saturated_silent_connections_do_not_delay_healthz(self):
        # Excess connections used to wait 0.1s EACH on the accept
        # loop while peeking for a request line: 20 silent
        # connections queued ahead of /healthz delayed liveness
        # by ~2s.  The peek is non-blocking now (silent excess
        # waits on bounded admission threads), so healthz is
        # admitted through the reserve immediately.
        port = self.start(max_concurrent=2, liveness_reserve=1)
        blockers, silent = [], []
        try:
            for _ in range(2):   # occupy every general slot
                sock = socket.create_connection(
                    ("127.0.0.1", port), timeout=5)
                sock.sendall(b"GET /readyz HTTP/1.1\r\nHost: x\r\n")
                blockers.append(sock)
            time.sleep(0.3)
            for _ in range(20):  # silent excess connections
                silent.append(socket.create_connection(
                    ("127.0.0.1", port), timeout=5))
            started = time.monotonic()
            self.assertEqual(self.get(port, "/healthz"),
                             (200, {"ok": True, "status": "alive"}))
            self.assertLess(time.monotonic() - started, 0.5,
                            "silent excess delayed liveness")
            # A prober whose request bytes arrive slightly after
            # connect is not refused for losing the accept race:
            # it waits briefly on an admission thread, then is
            # admitted through the reserve.
            with socket.create_connection(
                    ("127.0.0.1", port), timeout=5) as sock:
                time.sleep(0.05)
                sock.sendall(b"GET /healthz HTTP/1.1\r\n"
                             b"Host: x\r\nConnection: close\r\n\r\n")
                data = b""
                while b"\r\n\r\n" not in data:
                    chunk = sock.recv(4096)
                    if not chunk:
                        break
                    data += chunk
            self.assertIn(b" 200 ", data.split(b"\r\n", 1)[0] + b" ")
        finally:
            for sock in blockers + silent:
                sock.close()

    def test_shed_head_readyz_503_has_no_body(self):
        # Excess /readyz shed: HEAD gets headers only (with the
        # would-be Content-Length), GET gets the JSON body.
        port = self.start(max_concurrent=2, liveness_reserve=1)
        blockers = []
        try:
            for _ in range(2):   # occupy every general slot
                sock = socket.create_connection(
                    ("127.0.0.1", port), timeout=5)
                sock.sendall(b"GET /readyz HTTP/1.1\r\nHost: x\r\n")
                blockers.append(sock)
            time.sleep(0.3)

            def shed_request(method):
                with socket.create_connection(
                        ("127.0.0.1", port), timeout=5) as sock:
                    sock.sendall(method + b" /readyz HTTP/1.1\r\n"
                                 b"Host: x\r\n"
                                 b"Connection: close\r\n\r\n")
                    data = b""
                    while True:
                        chunk = sock.recv(4096)
                        if not chunk:
                            break
                        data += chunk
                head, _, body = data.partition(b"\r\n\r\n")
                return head, body

            head, body = shed_request(b"HEAD")
            self.assertIn(b" 503 ", head.split(b"\r\n", 1)[0] + b" ")
            lengths = [line for line in head.split(b"\r\n")
                       if line.lower().startswith(b"content-length:")]
            self.assertEqual(len(lengths), 1)
            self.assertGreater(int(lengths[0].split(b":", 1)[1]), 0)
            self.assertEqual(body, b"", "HEAD shed carried a body")

            head, body = shed_request(b"GET")
            self.assertIn(b" 503 ", head.split(b"\r\n", 1)[0] + b" ")
            self.assertFalse(json.loads(body)["ok"])
        finally:
            for sock in blockers:
                sock.close()

    def test_liveness_reserve_validation(self):
        with self.assertRaises(ValueError):
            health_server.create_server(
                "127.0.0.1", 0, liveness_reserve=-1)
        with self.assertRaises(ValueError):
            health_server.create_server(
                "127.0.0.1", 0, max_concurrent=0)


class TestHeaderBoundsAndReserveMethod(HealthServerCase):
    """Admitted-connection request-head total deadline + size
    cap, and the liveness reserve admitting GET/HEAD only."""

    def _raw(self, port, payload, timeout=5):
        with socket.create_connection(
                ("127.0.0.1", port), timeout=timeout) as sock:
            sock.sendall(payload)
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

    def _fill_general(self, port, count=2):
        blockers = []
        for _ in range(count):
            sock = socket.create_connection(
                ("127.0.0.1", port), timeout=5)
            sock.sendall(b"GET /readyz HTTP/1.1\r\nHost: x\r\n")
            blockers.append(sock)
        time.sleep(0.3)
        return blockers

    def test_reserve_admits_only_get_head(self):
        port = self.start(max_concurrent=2, liveness_reserve=1)
        blockers = self._fill_general(port)
        try:
            # POST on a liveness path must not occupy (or be
            # answered from) the reserve: closed, no response.
            for method in (b"POST", b"PUT", b"DELETE"):
                data = self._raw(
                    port, method + b" /healthz HTTP/1.1\r\n"
                    b"Host: x\r\nContent-Length: 0\r\n"
                    b"Connection: close\r\n\r\n")
                self.assertNotIn(b" 200 ", data, method)
                self.assertEqual(data, b"", method)
            # The reserve is still free for real probes.
            self.assertEqual(self.get(port, "/healthz")[0], 200)
            status, body = self.get(
                port, "/health", method="HEAD")
            self.assertEqual((status, body), (200, None))
        finally:
            for sock in blockers:
                sock.close()

    def test_admitted_drip_head_total_deadline_frees_slot(self):
        # One general slot, no reserve: a drip client sending a
        # byte well inside every per-recv timeout used to pin
        # the slot indefinitely.  The TOTAL head deadline cuts
        # it (408) and the slot serves the next probe.
        port = self.start(max_concurrent=1, liveness_reserve=0,
                          header_deadline=0.4)
        drip = socket.create_connection(
            ("127.0.0.1", port), timeout=5)
        stop = threading.Event()
        try:
            started = time.monotonic()
            drip.sendall(b"GET /healthz HTTP/1.1\r\nHost: x\r\n")

            def drip_feed():
                while not stop.is_set():
                    try:
                        drip.sendall(b"a")
                    except OSError:
                        return
                    stop.wait(0.05)

            threading.Thread(target=drip_feed, daemon=True).start()
            drip.settimeout(3)
            data = b""
            try:
                while b"\r\n\r\n" not in data:
                    chunk = drip.recv(4096)
                    if not chunk:
                        break
                    data += chunk
            except (ConnectionResetError, socket.timeout):
                pass
            self.assertIn(b" 408 ", data.split(b"\r\n", 1)[0] + b" ")
            self.assertLess(time.monotonic() - started, 2.0)
        finally:
            stop.set()
            drip.close()
        # Slot freed: a normal probe is answered.
        deadline = time.monotonic() + 3
        while True:
            try:
                self.assertEqual(self.get(port, "/healthz")[0], 200)
                break
            except Exception:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.05)

    def test_reserve_drip_head_also_bounded(self):
        # The reserve slot itself is not drip-proof without the
        # head deadline: fill general slots, drip into the
        # reserve, and a later real probe still gets through
        # after the deadline cuts the drip.
        port = self.start(max_concurrent=2, liveness_reserve=1,
                          header_deadline=0.4)
        blockers = self._fill_general(port)
        drip = socket.create_connection(
            ("127.0.0.1", port), timeout=5)
        stop = threading.Event()
        try:
            drip.sendall(b"GET /healthz HTTP/1.1\r\nHost: x\r\n")

            def drip_feed():
                while not stop.is_set():
                    try:
                        drip.sendall(b"a")
                    except OSError:
                        return
                    stop.wait(0.05)

            threading.Thread(target=drip_feed, daemon=True).start()
            time.sleep(1.0)  # past deadline + bounded drain
            self.assertEqual(self.get(port, "/healthz"),
                             (200, {"ok": True, "status": "alive"}))
        finally:
            stop.set()
            drip.close()
            for sock in blockers:
                sock.close()

    def test_header_size_cap_431_and_normal_probe_ok(self):
        port = self.start(max_header_bytes=1024)
        # Head over the cap (never terminated within it): 431.
        data = self._raw(
            port, b"GET /healthz HTTP/1.1\r\nHost: x\r\n"
            b"X-Pad: " + b"a" * 4096 + b"\r\n\r\n")
        self.assertIn(b" 431 ", data.split(b"\r\n", 1)[0] + b" ")
        # Many small headers summing over the cap: also 431
        # (the cap is on the total head, not per line).
        data = self._raw(
            port, b"GET /healthz HTTP/1.1\r\nHost: x\r\n"
            + b"".join(b"X-H%d: v\r\n" % i for i in range(200))
            + b"\r\n")
        self.assertIn(b" 431 ", data.split(b"\r\n", 1)[0] + b" ")
        # A normal probe under the cap still works, and HEAD
        # over the cap gets no body.
        self.assertEqual(self.get(port, "/healthz")[0], 200)
        data = self._raw(
            port, b"HEAD /healthz HTTP/1.1\r\nHost: x\r\n"
            b"X-Pad: " + b"a" * 4096 + b"\r\n\r\n")
        head, _, body = data.partition(b"\r\n\r\n")
        self.assertIn(b" 431 ", head.split(b"\r\n", 1)[0] + b" ")
        self.assertEqual(body, b"")

    def test_header_bound_validation(self):
        for kwargs in ({"header_deadline": 0},
                       {"header_deadline": float("nan")},
                       {"max_header_bytes": 10},
                       {"max_header_bytes": "big"}):
            with self.assertRaises(ValueError, msg=str(kwargs)):
                health_server.create_server(
                    "127.0.0.1", 0, **kwargs)


class TestExpectHandling(HealthServerCase):
    """Expect: 100-continue is never auto-answered (the
    stdlib parser would invite a body this server never
    reads); no manual 100 either -- final status + close,
    417 for other expectations."""

    def _raw(self, port, payload, timeout=5):
        with socket.create_connection(
                ("127.0.0.1", port), timeout=timeout) as sock:
            sock.sendall(payload)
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

    def test_expect_100_gets_final_not_100_and_closes(self):
        port = self.start()
        # Head only, body never sent: the answer must be the
        # final 404 (POST) with no interim 100 first, and the
        # connection closes instead of waiting for a body.
        data = self._raw(
            port, b"POST /healthz HTTP/1.1\r\nHost: x\r\n"
            b"Expect: 100-continue\r\n"
            b"Content-Length: 5\r\n\r\n")
        self.assertNotIn(b"100 Continue", data)
        self.assertIn(b" 404 ", data.split(b"\r\n", 1)[0] + b" ")
        self.assertIn(b"connection: close", data.lower())
        # GET liveness with Expect: final 200, still no 100.
        data = self._raw(
            port, b"GET /healthz HTTP/1.1\r\nHost: x\r\n"
            b"Expect: 100-continue\r\n"
            b"Content-Length: 5\r\n\r\n")
        self.assertNotIn(b"100 Continue", data)
        self.assertIn(b" 200 ", data.split(b"\r\n", 1)[0] + b" ")

    def test_other_expectation_is_417(self):
        port = self.start()
        data = self._raw(
            port, b"GET /healthz HTTP/1.1\r\nHost: x\r\n"
            b"Expect: magic\r\n\r\n")
        self.assertNotIn(b"100 Continue", data)
        self.assertIn(b" 417 ", data.split(b"\r\n", 1)[0] + b" ")

    def test_bad_framing_is_400_never_healthy(self):
        port = self.start()
        # Ambiguous framing judged before any body read:
        # never a healthy 200 over a body nobody consumes,
        # never a 100, always final + close.
        for req in (
                b"GET /healthz HTTP/1.1\r\nHost: x\r\n"
                b"Expect: 100-continue\r\nContent-Length: 5\r\n"
                b"Transfer-Encoding: chunked\r\n\r\n",
                b"GET /healthz HTTP/1.1\r\nHost: x\r\n"
                b"Content-Length: 5\r\nContent-Length: 6\r\n\r\n",
                b"GET /healthz HTTP/1.1\r\nHost: x\r\n"
                b"Content-Length: abc\r\n\r\n",
                b"GET /healthz HTTP/1.1\r\nHost: x\r\n"
                b"Transfer-Encoding: gzip\r\n\r\n",
                b"GET /healthz HTTP/1.1\r\nHost: x\r\n"
                b"Content_Length: 5\r\n\r\nhello"):
            data = self._raw(port, req)
            self.assertNotIn(b"100 Continue", data, req)
            self.assertIn(b" 400 ", data.split(b"\r\n", 1)[0]
                          + b" ", req)
            self.assertIn(b"connection: close", data.lower(), req)
        # A clean probe still answers afterwards.
        self.assertEqual(self.get(port, "/healthz")[0], 200)

    def test_health_body_and_send_error_drain_intact(self):
        port = self.start()
        # Body bytes already in flight: final 200 arrives
        # intact with FIN after it (lingering drain), and the
        # pipelined request behind the body is never reparsed.
        data = self._raw(
            port, b"GET /healthz HTTP/1.1\r\nHost: x\r\n"
            b"Content-Length: 50000\r\n\r\n" + b"x" * 50000
            + b"GET /readyz HTTP/1.1\r\nHost: x\r\n\r\n")
        self.assertEqual(data.count(b" 200 OK"), 1)
        self.assertIn(b"connection: close", data.lower())
        # Malformed request line: send_error is generic
        # no-store JSON + close, drained the same way.
        data = self._raw(port, b"GARBAGE\r\n\r\n" + b"y" * 50000)
        self.assertRegex(data.split(b"\r\n", 1)[0],
                         rb"HTTP/1\.[01] (400|501) ")
        self.assertIn(b"cache-control: no-store", data.lower())
        self.assertIn(b"connection: close", data.lower())

    def test_drain_buffered_never_offsets_kernel_cap(self):
        # Userspace-buffered bytes must not offset the kernel
        # drain cap (same口径 as entry_proxy).
        class FakeSock:
            def __init__(self):
                self.kernel = 200000
                self.drained = 0

            def shutdown(self, how):
                pass

            def settimeout(self, _value):
                pass

            def recv(self, n, flags=0):
                take = min(n, self.kernel)
                self.kernel -= take
                self.drained += take
                return b"x" * take

        sock = FakeSock()
        health_server._bounded_drain(sock, buffered=10 ** 6)
        self.assertEqual(sock.drained,
                         health_server._DRAIN_MAX_BYTES)
        # MSG_PEEK judgement: clean kernel -> return at once.
        left, right = socket.socketpair()
        self.addCleanup(left.close)
        self.addCleanup(right.close)
        started = time.monotonic()
        health_server._bounded_drain(
            left, buffered=10 ** 6, only_if_unread=True)
        self.assertLess(time.monotonic() - started, 0.2)
        self.assertEqual(right.recv(4096), b"")

    def test_always_close_peek_drain_pipelined(self):
        port = self.start()
        # HTTP/1.0 always-close reply with pipelined junk in
        # the kernel: intact response, FIN, one reply only.
        data = self._raw(
            port, b"GET /healthz HTTP/1.0\r\nHost: x\r\n\r\n"
            + b"z" * 50000)
        self.assertEqual(data.count(b" 200 OK"), 1)
        self.assertIn(b"connection: close", data.lower())

    def test_body_without_expect_closes_not_poisons(self):
        port = self.start()
        # A body this server never reads must not be parsed
        # as the next keepalive request: close after reply.
        data = self._raw(
            port, b"GET /healthz HTTP/1.1\r\nHost: x\r\n"
            b"Content-Length: 5\r\n\r\nhello"
            b"GET /readyz HTTP/1.1\r\nHost: x\r\n\r\n")
        self.assertEqual(data.count(b" 200 OK"), 1)
        self.assertIn(b"connection: close", data.lower())


class TestIPv6Bind(unittest.TestCase):
    """--host :: binds AF_INET6 dual-stack, same口径 as entry."""

    def test_ipv6_dual_stack(self):
        if not socket.has_ipv6:
            self.skipTest("no IPv6 in this environment")
        server = health_server.create_server("::", 0, cache_ttl=0)
        thread = threading.Thread(target=server.serve_forever,
                                  daemon=True)
        thread.start()
        try:
            self.assertEqual(server.address_family,
                             socket.AF_INET6)
            port = server.server_address[1]
            for host in ("::1", "127.0.0.1"):
                if host == "127.0.0.1" and server.socket.getsockopt(
                        socket.IPPROTO_IPV6,
                        socket.IPV6_V6ONLY) != 0:
                    continue  # platform forces V6ONLY
                url_host = f"[{host}]" if ":" in host else host
                with urllib.request.urlopen(
                        f"http://{url_host}:{port}/healthz",
                        timeout=5) as resp:
                    self.assertEqual(resp.status, 200)
                    self.assertTrue(json.loads(resp.read())["ok"])
        finally:
            server.shutdown()
            server.server_close()

    def test_invalid_ipv6_host_refused(self):
        with self.assertRaises(ValueError):
            health_server.create_server("::zzz", 0)


class TestArgparseAbbreviationsRejected(unittest.TestCase):
    def test_prefix_flags_rejected(self):
        # allow_abbrev=False: --por must not silently become
        # --port (nor --hos -> --host).
        import contextlib
        import io
        for argv in (["--por", "8080"], ["--hos", "127.0.0.1"],
                     ["--ready-f", "/tmp/x"]):
            with self.subTest(argv=argv):
                with contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit) as cm:
                        health_server.main(argv)
                self.assertEqual(cm.exception.code, 2)




class TestLivenessReserveReleaseTiming(HealthServerCase):
    def test_reserve_body_does_not_pin_slot(self):
        # General slot occupied by a drip-fed head; reserve
        # probes carrying Expect + a body that never arrives
        # must each answer at once and free the reserve slot
        # before the FIN, so the next probe is never closed
        # for racing the previous probe's release.
        port = self.start(max_concurrent=1, liveness_reserve=1)
        slow = socket.create_connection(("127.0.0.1", port),
                                        timeout=5)
        self.addCleanup(slow.close)
        slow.sendall(b"GET /readyz HTTP/1.1\r\nHost: x\r\n"
                     b"X-Drip: ")
        time.sleep(0.2)  # let the general slot be taken
        for _ in range(5):
            started = time.monotonic()
            with socket.create_connection(
                    ("127.0.0.1", port), timeout=5) as sock:
                sock.sendall(
                    b"GET /healthz HTTP/1.1\r\nHost: x\r\n"
                    b"Expect: 100-continue\r\n"
                    b"Content-Length: 100000\r\n\r\n")
                sock.settimeout(5)
                data = b""
                while True:
                    chunk = sock.recv(4096)
                    if not chunk:
                        break
                    data += chunk
            self.assertLess(time.monotonic() - started, 2.0)
            self.assertNotIn(b"100 Continue", data)
            self.assertIn(b" 200 ", data.split(b"\r\n", 1)[0]
                          + b" ", data)
            self.assertIn(b'"ok": true', data)

if __name__ == "__main__":
    unittest.main()
