"""Business health endpoints for a duty machine (stdlib only).

Three paths, three different questions -- do not conflate them:

``GET /healthz``  Liveness: "is this process up?"
    Always ``200 {"ok": true, "status": "alive"}`` while the process
    can answer.  It runs **no** DB/dependency checks, so a shared
    dependency outage does not make every machine look dead and
    trigger pointless restarts / wake-ups.

``GET /readyz``   Readiness: "may this machine take visitor traffic
    right now?"  Runs the configured checks (process, DB,
    dependencies, version) and answers ``200`` only if all pass,
    otherwise ``503``::

        {"ok": true, "status": "ready", "version": "1.4.2",
         "checks": {"process": true, "db": true, "cache": true}}

    Only check *names* and booleans are exposed -- never error text,
    paths, hostnames or machine identity.  Unconfigured checks are
    omitted, not faked as ``true``: a bare ``/readyz`` with no DB
    check configured only proves the process answers.

``GET /health``   Legacy alias of ``/healthz`` returning exactly
    ``{"ok": true}`` (the sentinel example probes this path).
    Liveness only -- it says nothing about DB/dependency readiness.

Who may probe what (the anti-cooldown rule, see README.md):

* Only ever point a prober at the **current duty machine**, plus --
  during the short prewarm window only -- the **one candidate**
  keeper has explicitly named as next duty (to confirm ``/readyz``
  before cutover; stop as soon as it is promoted or discarded).
* Never probe resting machines, never scan the whole pool, never
  put every machine's direct URL in a load balancer / uptime
  monitor.  Probing a resting machine wakes it (fake sleep), aligns
  run clocks, and causes the simultaneous cooldown this kit exists
  to prevent.
* A failing *shared* dependency (the one external DB every machine
  uses) means no machine is ready; waking a resting machine cannot
  fix it and only aligns clocks.  Readiness gates cutover, it is
  not a wake-up trigger for the resting pool.

Configuring checks, two ways:

1. Embedded (preferred -- checks run in your app's process)::

       from health_server import create_server
       server = create_server(
           "0.0.0.0", 8080,
           version="1.4.2",                 # your app version
           expected_version="1.4.2",        # optional cutover gate
           checks={
               "db": lambda: db.ping(),     # True/None ok,
               "cache": cache.ping,         # False/raise = not ready
               "process": lambda: not draining,
           })
       server.serve_forever()

   A check is ok ONLY for an enumerated success return:
   ``True``, ``None``, ``{"ok": True, ...}`` or ``(True, ...)``
   (detail is discarded, never exposed).  Everything else --
   ``False``, raising, and any truthy-but-unenumerated value
   such as ``1``, ``"ok"`` or ``[True]`` -- is not ready
   (Fail-Closed: a check returning a count / status string /
   row must not read as healthy by truthiness).  Checks run
   concurrently under one deadline (``check_timeout``, default
   2 s); a check that overruns counts as failed.  Results are
   cached briefly (``cache_ttl``, default 1 s, ``0`` disables) so
   frequent probing does not hammer the DB.  A probe arriving
   after an evaluation completed may share that result only
   until completion + ``cache_ttl`` (with ``cache_ttl=0`` a
   completed result is never shared with a later probe, even
   while earlier participants are still collecting it).

2. Standalone CLI, checks described by env/flags (file-based)::

       HEALTH_DB_FILE=/data/app.sqlite3 \
       HEALTH_READY_FILE=/run/app.ready \
       HEALTH_DEPENDENCY_FILES=uploads=/data/uploads/.keep \
       APP_VERSION=1.4.2 \
       python3 examples/health_server.py [--host 127.0.0.1] [--port 8080]

   ``HEALTH_DB_FILE`` ending in ``.db``/``.sqlite``/``.sqlite3`` is
   opened read-only as SQLite and its schema read (override with
   ``HEALTH_DB_TYPE=file|sqlite``); any other path must exist and
   be a readable file.  ``HEALTH_READY_FILE`` is a file your app
   creates when it can serve and removes when draining.
   ``HEALTH_DEPENDENCY_FILES`` is comma-separated ``name=/path``
   entries (paths must not contain commas), each must exist and be
   readable.  ``HEALTH_VERSION``/``APP_VERSION`` sets the reported
   version; ``HEALTH_EXPECTED_VERSION`` additionally fails
   readiness when the version does not match (candidate gate).
   ``HOST``/``PORT`` set the bind address (flags override env).

Connection hardening: every ADMITTED connection (general slot or
liveness reserve) must deliver its complete request head
(request line + headers) within one TOTAL deadline
(``header_deadline``, default 5 s -- a per-recv timeout alone is
reset by every drip-fed byte) and within a total size cap
(``max_header_bytes``, default 32768); overrunning either closes
the connection (408/431) and frees the slot.  The liveness
reserve admits only ``GET``/``HEAD`` on ``/healthz``/``/health``
-- a ``POST /healthz`` flood cannot occupy the slots kept for
real liveness probes.  ``Expect: 100-continue`` is never
answered (automatic stdlib 100 suppressed; this server reads
no body, so no manual 100 either): Expect/framing are judged
before any body could be read (there is no body read at all),
a request carrying Expect or a body gets a final status and a
closed connection, any other expectation is 417, and
ambiguous framing (CL+TE, conflicting/invalid CL, non-chunked
TE, underscore framing variants) is 400 -- never a healthy
200 over framing nobody could consume.  Every close over
possibly-unread bytes (body/Expect replies, 400/417,
send_error, head-bound 408/431, shed 503) is
shutdown(SHUT_WR) + a bounded drain, so the close cannot RST
the final response away; bytes already buffered in
userspace never offset the kernel drain cap, and every
other always-close reply (Connection: close / HTTP/1.0)
gets the same close judged by MSG_PEEK -- bounded drain
only when the kernel actually holds unread bytes.

Run it next to your service (same machine/container) so "ready"
means this machine can actually serve, not just that it is powered
on.  Note the data-layer caveat in docs/使用指引.md: a local
SQLite file per machine is *not* shared state -- ``/readyz`` going
green on two machines with two divergent local DBs is worse than
one honest ``503``.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import io
import ipaddress
import json
import os
import re
import select
import socket
import sqlite3
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Callable, Dict, Mapping, Optional, Tuple
from urllib.parse import quote, urlsplit

_OK_BODY = json.dumps({"ok": True}).encode("utf-8")
_ALIVE_BODY = json.dumps({"ok": True, "status": "alive"}).encode("utf-8")
_NOT_FOUND_BODY = json.dumps({"ok": False}).encode("utf-8")

_CHECK_NAME_RE = re.compile(r"^[a-z][a-z0-9_-]{0,31}$")
_VERSION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._+\-:]{0,63}$")
_SQLITE_SUFFIXES = (".db", ".sqlite", ".sqlite3")
_RESERVED_CHECKS = frozenset({"version"})


def _validate_version(version: Optional[str], field: str) -> Optional[str]:
    if version is None:
        return None
    if not isinstance(version, str) or not _VERSION_RE.match(version):
        raise ValueError(
            f"{field} must be 1-64 chars of [A-Za-z0-9._+-:], "
            f"got {version!r}")
    return version


# Connection-slot caps (library + CLI share them): a giant
# max_concurrent/liveness_reserve must be refused at
# construction, never silently unbound the thread-per-
# connection server the slots exist to bound.
MAX_CONCURRENT_CONNECTIONS = 10_000
MAX_LIVENESS_RESERVE_CONNECTIONS = 10_000


def _validate_seconds(value: float, field: str, *, allow_zero: bool,
                      maximum: float) -> float:
    # Range comparison only, overflow-safe: math.isfinite
    # (10**400) raises OverflowError, while the range check
    # rejects nan/inf/1e308/huge-int alike with ValueError.
    if isinstance(value, bool) or not isinstance(value, (int, float)) \
            or not 0 <= value <= maximum \
            or (value == 0 and not allow_zero):
        bound = "0" if allow_zero else "above 0"
        raise ValueError(
            f"{field} must be {bound} and at most {maximum:g} seconds, "
            f"got {value!r}")
    return float(value)


def file_check(path: "str | os.PathLike[str]") -> Callable[[], bool]:
    """Check callable: path exists, is a file, and is readable."""
    target = Path(path)

    def check() -> bool:
        return target.is_file() and os.access(target, os.R_OK)

    return check


def sqlite_file_check(path: "str | os.PathLike[str]") -> Callable[[], bool]:
    """Check callable: SQLite file opens read-only, schema readable.

    Read-only URI mode: probing must never create the file, take a
    write lock, or checkpoint a WAL on the duty machine.  Reading
    ``sqlite_master`` forces the header/schema to parse, so a
    missing or corrupt file fails instead of passing on existence.
    """
    target = Path(path)

    def check() -> bool:
        if not target.is_file():
            return False
        uri = "file:" + quote(str(target.resolve())) + "?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=1.0)
        try:
            conn.execute(
                "SELECT count(*) FROM sqlite_master").fetchone()
        finally:
            conn.close()
        return True

    return check


def _db_file_check(path: str, db_type: str) -> Callable[[], bool]:
    if db_type == "auto":
        db_type = "sqlite" if path.lower().endswith(_SQLITE_SUFFIXES) \
            else "file"
    if db_type == "sqlite":
        return sqlite_file_check(path)
    if db_type == "file":
        return file_check(path)
    raise ValueError(f"db type must be auto, sqlite or file, got {db_type!r}")


def checks_from_env(
        environ: Optional[Mapping[str, str]] = None
) -> Dict[str, Callable[[], bool]]:
    """Build file-based readiness checks from environment variables.

    See the module docstring for the variable names.  Raises
    ``ValueError`` on malformed configuration -- a typo must fail
    loudly at startup, not silently drop a check and report ready.
    """
    env = os.environ if environ is None else environ
    checks: Dict[str, Callable[[], bool]] = {}

    def add(name: str, check: Callable[[], bool]) -> None:
        if not _CHECK_NAME_RE.match(name) or name in _RESERVED_CHECKS:
            raise ValueError(f"invalid readiness check name {name!r}")
        if name in checks:
            raise ValueError(f"duplicate readiness check name {name!r}")
        checks[name] = check

    db_file = env.get("HEALTH_DB_FILE", "").strip()
    if db_file:
        add("db", _db_file_check(
            db_file, env.get("HEALTH_DB_TYPE", "auto").strip().lower()
            or "auto"))
    elif env.get("HEALTH_DB_TYPE", "").strip():
        raise ValueError("HEALTH_DB_TYPE set without HEALTH_DB_FILE")

    ready_file = env.get("HEALTH_READY_FILE", "").strip()
    if ready_file:
        add("ready_file", file_check(ready_file))

    deps = env.get("HEALTH_DEPENDENCY_FILES", "").strip()
    if deps:
        for entry in deps.split(","):
            entry = entry.strip()
            name, sep, path = entry.partition("=")
            if not sep or not path.strip():
                raise ValueError(
                    "HEALTH_DEPENDENCY_FILES entries must be name=/path, "
                    f"got {entry!r}")
            add(name.strip(), file_check(path.strip()))
    return checks


def _normalize_result(result: object) -> bool:
    """Enumerated success only; everything else is not ready.

    Ok: ``True``, ``None``, a dict whose ``ok`` is exactly
    ``True``, a non-empty tuple whose first item is exactly
    ``True``.  Fail-Closed for the rest -- in particular truthy
    values a check might return by accident (``1``, ``"ok"``,
    ``[True]``, an arbitrary object) and near-misses
    (``{"ok": 1}``, ``(1, ...)``, ``(None, ...)``) must not
    read as healthy."""
    if result is None or result is True:
        return True
    if isinstance(result, dict):
        return result.get("ok") is True
    if isinstance(result, tuple) and result:
        return result[0] is True
    return False


class _EvalFlight:
    """One shared readiness evaluation (see ReadinessChecker).

    The result/completion live on the flight object itself, not
    in checker-wide slots: when a completed flight stops being
    shareable (completion + cache_ttl passed, or cache_ttl=0) a
    new probe supersedes it with a fresh flight while the old
    participants are still collecting, and those participants
    must still get THEIR flight's result -- never the new
    flight's, and never a stale cache entry."""

    __slots__ = ("event", "result", "completed_at", "participants")

    def __init__(self) -> None:
        self.event = threading.Event()
        self.result: Optional[Tuple[int, bytes]] = None
        self.completed_at: Optional[float] = None
        self.participants = 0


class ReadinessChecker:
    """Runs configured checks under one deadline, with a short cache.

    Check callables run on a bounded worker pool sized to the check
    count.  Two single-flight rules keep a hung check from
    queueing work without bound or starving liveness:

    * per-check single-flight: while a check's future is still
      running it is NEVER submitted again -- later evaluations
      reuse that same future, wait out their own deadline, and
      report it failed.  The executor queue therefore cannot grow
      by one entry per probe behind a hung dependency.
    * evaluation single-flight: concurrent /readyz probes share
      one evaluation (and its result) instead of serialising
      behind a lock each re-running / re-waiting the checks.
      Callers that joined while the evaluation was running
      always collect its result.  A probe arriving AFTER
      completion, while earlier participants are still
      collecting (the flight "drains"), may share the result
      only until completion + ``cache_ttl`` -- the same bound
      as the result cache, so a participant stuck collecting
      cannot make the result shareable indefinitely, and with
      ``cache_ttl=0`` a completed result is never shared with
      a later probe at all.  Past that bound the next probe
      starts a fresh evaluation (superseding the undrained
      flight; per-check single-flight above still prevents
      re-queueing a hung check).  Sharing is for overlapping
      calls, it is not an extra cache.
    """

    def __init__(self, checks: Optional[Mapping[str, Callable]] = None,
                 *, version: Optional[str] = None,
                 expected_version: Optional[str] = None,
                 check_timeout: float = 2.0,
                 cache_ttl: float = 1.0):
        self.version = _validate_version(version, "version") or "unknown"
        self.expected_version = _validate_version(
            expected_version, "expected_version")
        self.check_timeout = _validate_seconds(
            check_timeout, "check_timeout", allow_zero=False, maximum=30)
        self.cache_ttl = _validate_seconds(
            cache_ttl, "cache_ttl", allow_zero=True, maximum=60)
        self._checks: Dict[str, Callable] = {}
        for name, check in (checks or {}).items():
            if not isinstance(name, str) or not _CHECK_NAME_RE.match(name) \
                    or name in _RESERVED_CHECKS:
                raise ValueError(f"invalid readiness check name {name!r}")
            if not callable(check):
                raise ValueError(f"readiness check {name!r} is not callable")
            self._checks[name] = check
        self._executor = concurrent.futures.ThreadPoolExecutor(
            max_workers=max(1, len(self._checks)),
            thread_name_prefix="readyz-check") if self._checks else None
        self._lock = threading.Lock()
        self._cached_at = 0.0
        self._cached: Optional[Tuple[int, bytes]] = None
        # name -> still-running future (per-check single-flight)
        self._inflight: Dict[str, concurrent.futures.Future] = {}
        # Shared evaluation flight (evaluation single-flight).
        # The _eval_* fields mirror the CURRENT flight for
        # diagnostics/tests (_eval_participants counts its leader
        # + followers that have not collected yet); a superseded
        # flight keeps its own state on its _EvalFlight object.
        self._flight: Optional[_EvalFlight] = None
        self._eval_event: Optional[threading.Event] = None
        self._eval_result: Optional[Tuple[int, bytes]] = None
        self._eval_completed_at: Optional[float] = None
        self._eval_participants = 0

    @property
    def check_names(self) -> Tuple[str, ...]:
        names = set(self._checks) | {"process"}
        if self.expected_version is not None:
            names.add("version")
        return tuple(sorted(names))

    def _sync_flight_mirror_locked(self) -> None:
        """Mirror the current flight into the _eval_* fields.
        Caller must hold ``self._lock``."""
        flight = self._flight
        if flight is None:
            self._eval_event = None
            self._eval_result = None
            self._eval_completed_at = None
            self._eval_participants = 0
        else:
            self._eval_event = flight.event
            self._eval_result = flight.result
            self._eval_completed_at = flight.completed_at
            self._eval_participants = flight.participants

    def _leave_flight(self, flight: _EvalFlight) -> None:
        """Drop one participant; the last one clears the flight.

        A superseded flight (completed past its sharing bound
        while participants were still collecting) is no longer
        current: its participants leaving must not clear or
        decrement the flight that replaced it."""
        with self._lock:
            flight.participants -= 1
            if self._flight is flight:
                if flight.participants <= 0:
                    self._flight = None
                self._sync_flight_mirror_locked()

    def evaluate(self) -> Tuple[int, bytes]:
        """Return ``(status, body)`` for ``GET /readyz``.

        Concurrent callers share one evaluation: the first runs
        it, the rest wait (bounded) for that same result rather
        than queueing their own check submissions behind a hung
        dependency."""
        with self._lock:
            now = time.monotonic()
            if self._cached is not None and self.cache_ttl > 0 \
                    and now - self._cached_at < self.cache_ttl:
                return self._cached
            flight = self._flight
            if flight is not None \
                    and flight.completed_at is not None:
                # Completed flight still draining.  Sharing with
                # a NEW probe is bounded by completion +
                # cache_ttl (same bound as the cache above):
                # cache_ttl=0 shares a completed result with
                # nobody, and a participant stuck collecting
                # cannot extend sharing past the bound.  Past
                # it (or if the leader died without a result)
                # this probe supersedes the flight and leads a
                # fresh evaluation; the old participants still
                # collect their own flight's result.
                if flight.result is not None \
                        and self.cache_ttl > 0 \
                        and now - flight.completed_at \
                        < self.cache_ttl:
                    return flight.result
                flight = None
            if flight is None:
                flight = _EvalFlight()
                flight.participants = 1
                self._flight = flight
                leader = True
            else:
                flight.participants += 1
                leader = False
            self._sync_flight_mirror_locked()
        if not leader:
            try:
                # Leader is bounded by check_timeout; give it
                # slack, then report not-ready rather than
                # queueing more work.
                if flight.event.wait(self.check_timeout + 2.0):
                    with self._lock:
                        result = flight.result
                    if result is not None:
                        return result
                    # Leader died without publishing: fail
                    # closed, never fall back to a stale cache.
                return self._not_ready_body(
                    {name: False for name in self._checks})
            finally:
                self._leave_flight(flight)
        result: Optional[Tuple[int, bytes]] = None
        try:
            try:
                result = self._evaluate_uncached()
            except Exception:
                result = self._not_ready_body(
                    {name: False for name in self._checks})
            return result
        finally:
            # Publish before waking followers, and wake them
            # even if publishing itself fails: a flight whose
            # event is never set would wedge every later probe
            # into the follower timeout.  completed_at is the
            # sharing bound's origin (completion + cache_ttl);
            # the cache stamp is the same instant.  The flight
            # is NOT cleared here -- _leave_flight clears it
            # once the last participant has collected, unless a
            # later probe supersedes it past the bound first.
            with self._lock:
                completed_at = time.monotonic()
                flight.result = result
                flight.completed_at = completed_at
                if result is not None:
                    self._cached = result
                    self._cached_at = completed_at
                if self._flight is flight:
                    self._sync_flight_mirror_locked()
                flight.event.set()
            self._leave_flight(flight)

    def _not_ready_body(self, results: Dict[str, bool]) \
            -> Tuple[int, bytes]:
        results = dict(results)
        results.setdefault("process", True)
        if self.expected_version is not None:
            results["version"] = self.version == self.expected_version
        body = json.dumps({
            "ok": False, "status": "not_ready",
            "version": self.version,
            "checks": {name: results[name] for name in sorted(results)},
        }).encode("utf-8")
        return 503, body

    def _submit_checks(self) -> Dict[str, concurrent.futures.Future]:
        """Futures for every check, reusing still-running ones.

        This is the per-check single-flight: a hung check keeps
        its one future (and its one pool worker); no probe ever
        enqueues a second copy behind it."""
        assert self._executor is not None
        futures: Dict[str, concurrent.futures.Future] = {}
        with self._lock:
            for name, check in self._checks.items():
                existing = self._inflight.get(name)
                if existing is not None and not existing.done():
                    futures[name] = existing
                else:
                    future = self._executor.submit(check)
                    self._inflight[name] = future
                    futures[name] = future
        return futures

    def _evaluate_uncached(self) -> Tuple[int, bytes]:
        results: Dict[str, bool] = {}
        if self._checks:
            futures = self._submit_checks()
            done, _ = concurrent.futures.wait(
                futures.values(), timeout=self.check_timeout)
            for name, future in futures.items():
                if future not in done:
                    results[name] = False  # overran the deadline
                    continue
                try:
                    results[name] = _normalize_result(future.result())
                except Exception:
                    # Detail stays server-side (and unlogged here):
                    # the body carries names + booleans only.
                    results[name] = False
        # The handler answering at all proves the process is up;
        # an explicit "process" check (e.g. draining flag) wins.
        results.setdefault("process", True)
        if self.expected_version is not None:
            results["version"] = self.version == self.expected_version
        ok = all(results.values())
        body = json.dumps({
            "ok": ok,
            "status": "ready" if ok else "not_ready",
            "version": self.version,
            "checks": {name: results[name] for name in sorted(results)},
        }).encode("utf-8")
        return (200 if ok else 503), body

    def close(self) -> None:
        if self._executor is not None:
            # Never block shutdown on a hung dependency check.
            self._executor.shutdown(wait=False, cancel_futures=True)
            self._executor = None


# Lingering-close bounds (same口径 as entry_proxy): after a
# final response on a connection being closed with
# possibly-unread client bytes, shutdown(SHUT_WR) sends FIN
# right behind the response and a short bounded drain empties
# what the client already sent -- closing over unread receive
# data makes the kernel RST, which can destroy the response.
_DRAIN_SECONDS = 0.5
_DRAIN_MAX_BYTES = 65536


def _bounded_drain(sock, buffered: int = 0, *,
                   only_if_unread: bool = False) -> None:
    """shutdown(SHUT_WR) + bounded drain; never raises.

    ``buffered`` (bytes already read into userspace) does NOT
    count toward the cap: those bytes carry no RST risk, and
    letting them offset the cap could leave a full kernel
    receive buffer unread -- exactly the close-over-unread
    RST this drain exists to prevent.  The cap bounds bytes
    drained FROM THE KERNEL, always.  With
    ``only_if_unread``, a non-blocking MSG_PEEK first judges
    whether the kernel holds unread bytes at all: none (or
    peer EOF) means the close cannot RST, so return at once
    instead of pinning the slot for the drain window waiting
    for bytes that may never come (the uniform close for
    serve-once / always-close replies whose request was
    fully consumed -- only pipelined bytes are at risk)."""
    try:
        sock.shutdown(socket.SHUT_WR)
    except OSError:
        return
    if only_if_unread:
        try:
            readable, _, _ = select.select([sock], [], [], 0)
            if not readable or not sock.recv(
                    1, socket.MSG_PEEK):
                return
        except (OSError, ValueError):
            return
    deadline = time.monotonic() + _DRAIN_SECONDS
    drained = 0
    try:
        while drained < _DRAIN_MAX_BYTES:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            sock.settimeout(remaining)
            chunk = sock.recv(
                min(4096, _DRAIN_MAX_BYTES - drained))
            if not chunk:
                break
            drained += len(chunk)
    except OSError:
        pass


class _HealthHandler(BaseHTTPRequestHandler):
    server_version = "health"
    sys_version = ""
    # Per-connection socket timeout for the reply path.  The
    # request-head read has its own TOTAL deadline + size cap
    # (see _read_request_head): this per-recv timeout alone
    # would be reset by every drip-fed byte.
    timeout = 5

    def setup(self) -> None:
        super().setup()
        # Bytes read past one request head (pipelined next
        # request) are kept for the next handle_one_request.
        self._recv_buffer = b""
        self._drained = False
        self._drain_on_close = False
        # The 408/431 head-bound reply is sent before stdlib
        # parsing sets these; send_response's log path needs them.
        self.requestline = ""
        self.command = ""
        self.path = ""
        self.request_version = "HTTP/1.1"

    def _read_request_head(self) -> Tuple[Optional[bytes],
                                          Optional[int]]:
        """Read one complete request head under a TOTAL deadline
        and a TOTAL byte cap; ``(head, None)`` or ``(None,
        error_status)`` (error_status None = peer went away).

        Admitted connections -- general slots AND the liveness
        reserve -- used to go straight to BaseHTTPRequestHandler
        parsing, whose only bound was the per-recv socket
        timeout: a drip client sending one byte just inside
        every timeout could pin a slot (including a reserve
        slot) indefinitely, and 100 headers of 64 KiB lines
        were accepted.  Pre-reading the head here bounds both:
        the whole head must arrive within ``header_deadline``
        seconds of the handler starting and fit in
        ``max_header_bytes``.  The head is then handed to the
        stdlib parser via a BytesIO, so request semantics are
        unchanged.  EOF before the blank line passes the partial
        head to the parser exactly as a half-close did before."""
        deadline_seconds = getattr(
            self.server, "header_deadline", 5.0)
        max_bytes = getattr(self.server, "max_header_bytes", 32768)
        deadline = time.monotonic() + deadline_seconds
        buf = self._recv_buffer
        self._recv_buffer = b""
        terminators = (b"\r\n\r\n", b"\r\n\n", b"\n\r\n", b"\n\n")
        while True:
            head_end = None
            for term in terminators:
                idx = buf.find(term)
                if idx != -1:
                    end = idx + len(term)
                    if head_end is None or end < head_end:
                        head_end = end
            if head_end is not None:
                if head_end > max_bytes:
                    self._recv_buffer = buf
                    return None, 431
                self._recv_buffer = buf[head_end:]
                return buf[:head_end], None
            if len(buf) > max_bytes:
                self._recv_buffer = buf
                return None, 431
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                self._recv_buffer = buf
                return None, 408
            try:
                self.connection.settimeout(remaining)
                # Never buffer more than cap+1: one byte past the
                # cap proves oversize; pipelined bytes beyond a
                # complete head stay in the socket for later.
                chunk = self.connection.recv(
                    min(4096, max_bytes + 1 - len(buf)))
            except (socket.timeout, TimeoutError):
                self._recv_buffer = buf
                return None, 408
            except OSError:
                return None, None
            if not chunk:
                # Peer closed/half-closed: a partial head still
                # goes to the parser (it answers or closes as
                # before); an empty one is a silent close.
                return (buf, None) if buf else (None, None)
            buf += chunk

    def handle_one_request(self) -> None:
        head, error_status = self._read_request_head()
        if head is None:
            self.close_connection = True
            if error_status is not None:
                # Answer 408/431, then drain briefly (bounded)
                # so closing with unread client bytes does not
                # RST the response away.  HEAD gets no body.
                self.command = ""
                try:
                    first = self._recv_buffer.split(b" ", 1)[0]
                    self.command = first.decode(
                        "latin-1", "replace").upper()
                except Exception:
                    pass
                try:
                    self.connection.settimeout(self.timeout)
                except OSError:
                    pass
                self._drain_on_close = True
                self._reply(error_status, _NOT_FOUND_BODY)
            return
        try:
            self.connection.settimeout(self.timeout)
        except OSError:
            pass
        real_rfile = self.rfile
        self.rfile = io.BytesIO(head)
        try:
            super().handle_one_request()
        finally:
            self.rfile = real_rfile
        if self.close_connection:
            # Uniform lingering close for EVERY always-close
            # reply (Connection: close / HTTP/1.0 included,
            # not only the body/framing refusals that set
            # _drain_on_close): MSG_PEEK judges unread kernel
            # bytes (pipelined junk behind a fully consumed
            # request), draining bounded only when some are
            # actually there -- a clean close pays no wait.
            # Reserve slot released before the FIN.
            self._release_reserve_slot()
            self._shutdown_drain(only_if_unread=True)

    def handle_expect_100(self) -> bool:
        # Suppress the stdlib's automatic 100 Continue: it
        # fires during parse_request, before this handler can
        # judge the request, and invites a body this server
        # never reads (unread bytes would poison keepalive).
        # Health endpoints consume no body, so no 100 is ever
        # sent manually either -- _handle answers with a
        # final status and closes (417 for an expectation
        # other than 100-continue).
        return True

    def _is_liveness_reserve(self) -> bool:
        checker = getattr(self.server, "_is_liveness_reserve",
                          None)
        return bool(checker(self.connection)) \
            if checker is not None else False

    def _release_reserve_slot(self) -> None:
        """Free the liveness-reserve slot before the FIN
        (see _HealthServer._release_admission)."""
        if not self._is_liveness_reserve():
            return
        release = getattr(self.server, "_release_admission",
                          None)
        if release is not None:
            release(self.connection)

    def _shutdown_drain(self, *,
                        only_if_unread: bool = False) -> None:
        """Flush, FIN, bounded drain (once per connection):
        the uniform close for every reply sent over
        possibly-unread client bytes (see _bounded_drain)."""
        if getattr(self, "_drained", False):
            return
        self._drained = True
        self.close_connection = True
        try:
            self.wfile.flush()
        except Exception:
            pass
        buffered = len(getattr(self, "_recv_buffer", b""))
        self._recv_buffer = b""
        _bounded_drain(self.connection, buffered,
                       only_if_unread=only_if_unread)

    def _reply(self, status: int, body: bytes) -> None:
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            if self.close_connection:
                self.send_header("Connection", "close")
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            # Prober hung up early; that is not a server error and
            # must not spew a traceback per probe.
            self.close_connection = True
        if getattr(self, "_drain_on_close", False):
            # Reserve replies: release the slot before the
            # FIN and peek-judge the drain, so a declared-
            # but-unsent body does not pin the reserve for
            # the drain window or race the next probe.
            reserve = self._is_liveness_reserve()
            self._release_reserve_slot()
            self._shutdown_drain(only_if_unread=reserve)

    def send_error(self, code, message=None, explain=None):
        """Socket-level errors: generic JSON, no-store, close.

        The stdlib default emits an HTML page with no
        Cache-Control (a shared cache could pin it) and closes
        over whatever body bytes followed the malformed head.
        Same口径 as _reply + the lingering drain; never the
        reflected message."""
        self.close_connection = True
        self._drain_on_close = True
        # Force a status line even for a malformed/HTTP-0.9
        # request line (send_response would emit bare body).
        self.request_version = "HTTP/1.1"
        self._reply(code if 400 <= code <= 599 else 400,
                    _NOT_FOUND_BODY)

    def _handle(self) -> None:
        # Expect / framing / a request body: this server reads
        # no body, so judge Expect and framing BEFORE anything
        # else, never invite a body in (no 100 Continue,
        # automatic or manual), and never leave unread body
        # bytes to be parsed as the next keepalive request --
        # answer final and close (lingering drain).  An
        # expectation other than 100-continue is 417; ambiguous
        # framing is 400, never a healthy 200 over a body
        # nobody could consume: CL beside TE, conflicting or
        # non-digit duplicate CL, a TE that is not exactly
        # chunked, or an underscore framing variant
        # (Content_Length / Transfer_Encoding / Expect_ beside
        # the canonical fields judged here).
        expect = ",".join(
            self.headers.get_all("Expect") or []).strip().lower()
        if expect and expect != "100-continue":
            self.close_connection = True
            self._drain_on_close = True
            self._reply(417, _NOT_FOUND_BODY)
            return
        pairs = list(self.headers.items())
        te_values = self.headers.get_all(
            "Transfer-Encoding") or []
        cl_values = self.headers.get_all("Content-Length") or []
        bad_framing = bool(
            getattr(self.headers, "defects", None)) or any(
            "_" in k and k.lower().replace("_", "-") in (
                "content-length", "transfer-encoding", "expect")
            for k, _ in pairs)
        lengths = []
        for value in cl_values:
            for part in value.split(","):
                text = part.strip()
                if not re.fullmatch(r"[0-9]+", text) \
                        or len(text.lstrip("0") or "0") > 19:
                    bad_framing = True
                else:
                    lengths.append(int(text))
        if len(set(lengths)) > 1:
            bad_framing = True
        codings = [c.strip() for c in
                   ",".join(te_values).lower().split(",")
                   if c.strip()]
        if te_values and (cl_values or codings != ["chunked"]):
            bad_framing = True
        if bad_framing:
            self.close_connection = True
            self._drain_on_close = True
            self._reply(400, _NOT_FOUND_BODY)
            return
        has_body = bool(expect) or bool(te_values) \
            or (bool(lengths) and lengths[0] > 0)
        if has_body:
            self.close_connection = True
            self._drain_on_close = True
        # Exact paths only.  A query string (cache-busters from
        # probers) is tolerated; anything else is a 404.
        path = urlsplit(self.path).path
        if self.command not in ("GET", "HEAD"):
            self._reply(404, _NOT_FOUND_BODY)
        elif path == "/health":
            self._reply(200, _OK_BODY)
        elif path == "/healthz":
            self._reply(200, _ALIVE_BODY)
        elif path == "/readyz":
            # Readiness has its OWN capacity: excess /readyz
            # probes are shed immediately with 503 instead of
            # queueing handler threads behind a hung check.
            # Liveness (/healthz, /health) never touches this
            # semaphore, so a readyz flood cannot starve it.
            slots = self.server.readyz_slots  # type: ignore[attr-defined]
            if not slots.acquire(blocking=False):
                status, body = self.server.readiness._not_ready_body(  # type: ignore[attr-defined]
                    {name: False
                     for name in self.server.readiness._checks})  # type: ignore[attr-defined]
                self._reply(status, body)
                return
            try:
                status, body = self.server.readiness.evaluate()  # type: ignore[attr-defined]
            finally:
                slots.release()
            self._reply(status, body)
        else:
            self._reply(404, _NOT_FOUND_BODY)

    do_GET = _handle
    do_HEAD = _handle
    do_POST = _handle
    do_PUT = _handle
    do_PATCH = _handle
    do_DELETE = _handle
    do_OPTIONS = _handle

    def log_message(self, format: str, *args: object) -> None:
        # Probes every few seconds would flood the log; stay quiet.
        pass


def _bind_address(host, port):
    """(family, sockaddr) for a --host spelling: an IPv6 literal
    (``::`` / ``::1`` / ``[::1]`` / zoned ``fe80::1%eth0``) binds
    AF_INET6 (dual-stack via IPV6_V6ONLY=0 where allowed, see
    server_bind); anything else keeps AF_INET.  Same口径 as the
    entry proxy."""
    if not isinstance(host, str):
        raise ValueError(f"host must be a string, got {host!r}")
    text = host.strip()
    if text.startswith("["):
        if not text.endswith("]") or text.count("[") != 1:
            raise ValueError(
                f"invalid bracketed host {host!r}; pass the bare "
                "address and --port separately")
        text = text[1:-1]
    if ":" not in text:
        return socket.AF_INET, (text, port)
    addr, sep, zone = text.partition("%")
    try:
        ip = ipaddress.IPv6Address(addr)
    except ValueError:
        raise ValueError(f"invalid IPv6 host {host!r}") from None
    scope = 0
    if sep:
        if zone.isdigit():
            scope = int(zone)
        else:
            try:
                scope = socket.if_nametoindex(zone)
            except (OSError, ValueError):
                raise ValueError(
                    f"unknown IPv6 zone {zone!r} in host "
                    f"{host!r}") from None
    return socket.AF_INET6, (str(ip), port, 0, scope)


class _HealthServer(ThreadingHTTPServer):
    """Threading server with independent liveness/readiness caps.

    Health probing needs a handful of concurrent connections, not
    unbounded threads.  Capacity is split so a /readyz flood
    (e.g. many probers while a dependency check hangs) can never
    reset liveness:

    * ``max_concurrent`` general connection slots;
    * ``liveness_reserve`` extra slots usable ONLY by
      GET/HEAD /healthz and /health connections (any other
      method -- POST /healthz included -- never touches the
      reserve), admitted when the general slots are full (the
      request line is peeked with MSG_PEEK -- nothing is
      consumed -- only in that saturated case, NON-BLOCKING on
      the accept loop; a connection whose bytes have not
      arrived yet waits briefly on a bounded admission thread
      instead, so silent excess connections cannot delay
      liveness queued behind them).  Every admitted connection
      then owes its complete request head within the total
      ``header_deadline`` / ``max_header_bytes`` bounds (see
      _HealthHandler._read_request_head), reserve included;
    * a separate /readyz handler semaphore (see _HealthHandler)
      sheds excess readiness probes with an immediate 503
      instead of queueing them.

    Beyond all of that, the connection is closed immediately
    instead of spawning another thread.
    """

    daemon_threads = True
    request_queue_size = 64

    def __init__(self, address, handler, *, max_concurrent: int = 32,
                 liveness_reserve: Optional[int] = None,
                 header_deadline: float = 5.0,
                 max_header_bytes: int = 32768,
                 readiness: Optional[ReadinessChecker] = None):
        if not isinstance(max_concurrent, int) \
                or isinstance(max_concurrent, bool) \
                or not 1 <= max_concurrent \
                <= MAX_CONCURRENT_CONNECTIONS:
            raise ValueError(
                "max_concurrent must be an integer in "
                f"1..{MAX_CONCURRENT_CONNECTIONS}")
        if liveness_reserve is None:
            liveness_reserve = max(1, min(4, max_concurrent))
        if not isinstance(liveness_reserve, int) \
                or isinstance(liveness_reserve, bool) \
                or not 0 <= liveness_reserve \
                <= MAX_LIVENESS_RESERVE_CONNECTIONS:
            raise ValueError(
                "liveness_reserve must be an integer in "
                f"0..{MAX_LIVENESS_RESERVE_CONNECTIONS}")
        # Total request-head bounds for admitted connections
        # (general + reserve): drip-feeding cannot reset these.
        self.header_deadline = _validate_seconds(
            header_deadline, "header_deadline",
            allow_zero=False, maximum=60)
        if not isinstance(max_header_bytes, int) \
                or isinstance(max_header_bytes, bool) \
                or not 256 <= max_header_bytes <= 1048576:
            raise ValueError(
                "max_header_bytes must be an integer in "
                "256..1048576")
        self.max_header_bytes = max_header_bytes
        self.max_concurrent = max_concurrent
        self.liveness_reserve = liveness_reserve
        self._slots = threading.BoundedSemaphore(max_concurrent)
        self._liveness_slots = threading.BoundedSemaphore(
            max(1, liveness_reserve))
        # Readiness handler capacity: general capacity minus the
        # liveness reserve, at least one evaluation at a time.
        self.readyz_slots = threading.BoundedSemaphore(
            max(1, max_concurrent - liveness_reserve))
        self._admitted: Dict[int, tuple] = {}  # id -> (semaphore, is_reserve)
        self._admitted_lock = threading.Lock()
        # Bounded shed workers: excess /readyz probes are answered
        # OFF the accept loop (see _shed_readyz), but a flood must
        # not spawn unbounded threads either -- beyond this many
        # concurrent sheds the connection is simply closed.
        self._shed_slots = threading.BoundedSemaphore(32)
        # Bounded admission workers for excess connections whose
        # request bytes have not arrived yet (see process_request):
        # they wait OFF the accept loop, so silent connections
        # cannot delay a /healthz queued behind them.
        self._admission_slots = threading.BoundedSemaphore(32)
        family, sockaddr = _bind_address(address[0], address[1])
        self.address_family = family
        self.readiness = readiness or ReadinessChecker()
        try:
            super().__init__(sockaddr, handler)
        except BaseException:
            self.readiness.close()
            raise

    def server_bind(self) -> None:
        if self.address_family == socket.AF_INET6:
            # Dual-stack where the platform permits (best-effort;
            # a V6ONLY-forced platform still serves IPv6).
            try:
                self.socket.setsockopt(
                    socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
            except (OSError, AttributeError):
                pass
        super().server_bind()

    def _peek_request(self, request,
                      timeout: float = 0.0
                      ) -> Tuple[Optional[str], Optional[str], bool]:
        """``(method, path, pending)`` for the pending request line.

        The method matters: the liveness reserve is for GET/HEAD
        probes only, so admission must not decide on path alone.

        MSG_PEEK consumes nothing; the handler still parses the
        full request.  Only called when general slots are full.
        ``timeout=0`` is a NON-BLOCKING peek for the accept loop:
        it must never wait there, or each silent excess
        connection queued ahead of a /healthz would delay
        liveness by the wait (0.1s apiece added up to seconds
        under a silent-connection flood).  ``pending=True``
        means "no complete request line yet" -- the caller hands
        the connection to a bounded admission thread that peeks
        again with a short bounded wait off the accept loop, so
        a legitimate prober whose bytes are still in flight is
        not refused for losing the accept race."""
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            try:
                readable, _, _ = select.select(
                    [request], [], [], max(0.0, remaining))
                if not readable:
                    return None, None, True
                data = request.recv(2048, socket.MSG_PEEK)
            except (OSError, ValueError):
                return None, None, False
            if not data:
                return None, None, False  # peer already closed
            if b"\n" not in data:
                # Partial request line: deciding now could
                # misread "/hea" for a /healthz still arriving.
                if remaining <= 0:
                    return None, None, True
                time.sleep(min(0.002, remaining))
                continue
            try:
                line = data.split(b"\n", 1)[0].decode("latin-1")
                parts = line.split()
                if len(parts) < 2:
                    return None, None, False
                return parts[0], parts[1].split("?", 1)[0], False
            except Exception:
                return None, None, False

    def _shed_readyz(self, request) -> None:
        """Answer an excess /readyz probe with an immediate 503,
        without touching the liveness reserve.

        This runs on a bounded shed thread, NEVER on the accept
        loop: a drip-feeding client (one byte just inside every
        per-recv timeout, never completing its headers) must not
        pin accept() and starve /healthz -- the liveness reserve
        is only real if the accept loop stays free to admit it.
        The drain also has a TOTAL deadline (not just a per-recv
        timeout a drip can reset forever): after it, the 503 is
        sent and the connection closed regardless.  Request bytes
        are drained first so the close does not RST the response
        away."""
        deadline = time.monotonic() + 0.5
        try:
            drained = b""
            while b"\r\n\r\n" not in drained and len(drained) < 65536:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                request.settimeout(remaining)
                chunk = request.recv(4096)
                if not chunk:
                    break
                drained += chunk
        except OSError:
            pass
        # HEAD shed: headers only, Content-Length still naming
        # the would-be body -- a body on a HEAD response would
        # corrupt any client that (despite Connection: close)
        # pipelines or reuses the connection.
        method = drained.split(b" ", 1)[0].upper() if drained else b""
        try:
            _, body = self.readiness._not_ready_body(
                {name: False for name in self.readiness._checks})
            request.settimeout(0.5)
            request.sendall(
                b"HTTP/1.1 503 Service Unavailable\r\n"
                b"Content-Type: application/json\r\n"
                b"Cache-Control: no-store\r\n"
                b"Content-Length: " + str(len(body)).encode()
                + b"\r\nConnection: close\r\n\r\n"
                + (b"" if method == b"HEAD" else body))
        except OSError:
            pass
        # FIN + bounded drain for body bytes behind the head.
        _bounded_drain(request, len(drained))
        try:
            request.close()
        except OSError:
            pass

    def _shed_readyz_async(self, request) -> None:
        """Hand an excess /readyz probe to a bounded shed thread
        and return immediately, keeping the accept loop free for
        liveness.  If every shed slot is busy the connection is
        closed at once rather than queueing on the accept loop."""
        if not self._shed_slots.acquire(blocking=False):
            try:
                request.close()
            except OSError:
                pass
            return

        def run() -> None:
            try:
                self._shed_readyz(request)
            finally:
                self._shed_slots.release()

        try:
            threading.Thread(target=run, daemon=True,
                             name="readyz-shed").start()
        except RuntimeError:
            self._shed_slots.release()
            try:
                request.close()
            except OSError:
                pass

    def _is_liveness_reserve(self, request) -> bool:
        with self._admitted_lock:
            entry = self._admitted.get(id(request))
        return bool(entry and entry[1])

    def _release_admission(self, request) -> None:
        """Release a connection's slot early (idempotent):
        reserve handlers call this after the reply is sent,
        before the FIN, so the next probe never races the
        handler thread's close (same口径 as entry_proxy)."""
        with self._admitted_lock:
            entry = self._admitted.pop(id(request), None)
        if entry is not None:
            entry[0].release()

    def _admit(self, request, client_address, semaphore,
               is_reserve: bool = False) -> None:
        with self._admitted_lock:
            self._admitted[id(request)] = (semaphore, is_reserve)
        try:
            super().process_request(request, client_address)
        except BaseException:
            with self._admitted_lock:
                self._admitted.pop(id(request), None)
            semaphore.release()
            raise

    @staticmethod
    def _close_quietly(request) -> None:
        try:
            request.close()
        except OSError:
            pass

    def _decide_excess(self, request, client_address,
                       method: Optional[str],
                       path: Optional[str]) -> None:
        """Admit/shed/close one excess connection by method+path.

        The liveness reserve is GET/HEAD-only: POST /healthz (or
        any other method on a liveness path) is closed here
        instead of occupying a slot kept for real probes, and
        the /readyz shed likewise answers only GET/HEAD."""
        if path is not None and self._slots.acquire(blocking=False):
            self._admit(request, client_address, self._slots)
        elif method in ("GET", "HEAD") \
                and path in ("/healthz", "/health") \
                and self.liveness_reserve > 0:
            if self._liveness_slots.acquire(blocking=False):
                self._admit(request, client_address,
                            self._liveness_slots, True)
            else:
                # Reserve momentarily busy finishing the
                # previous probe: wait briefly off the
                # accept loop instead of closing a probe
                # for a release already in flight.
                self._admit_liveness_wait_async(
                    request, client_address)
        elif method in ("GET", "HEAD") and path == "/readyz":
            self._shed_readyz_async(request)
        else:
            self._close_quietly(request)

    def _admit_liveness_wait_async(self, request,
                                   client_address) -> None:
        if not self._admission_slots.acquire(blocking=False):
            self._close_quietly(request)
            return

        def run() -> None:
            try:
                if self._liveness_slots.acquire(timeout=1.0):
                    self._admit(request, client_address,
                                self._liveness_slots, True)
                else:
                    self._close_quietly(request)
            except Exception:
                self._close_quietly(request)
            finally:
                self._admission_slots.release()

        try:
            threading.Thread(target=run, daemon=True,
                             name="health-liveness-wait").start()
        except RuntimeError:
            self._admission_slots.release()
            self._close_quietly(request)

    def _admit_pending_async(self, request, client_address) -> None:
        """Wait (bounded, off the accept loop) for an excess
        connection's request line, then decide by path.

        Silent connections occupy only these bounded admission
        slots for at most the peek deadline; the accept loop
        stays free, so a /healthz behind any number of them is
        admitted through the liveness reserve immediately."""
        if not self._admission_slots.acquire(blocking=False):
            self._close_quietly(request)
            return

        def run() -> None:
            try:
                method, path, _pending = self._peek_request(
                    request, timeout=0.5)
                self._decide_excess(
                    request, client_address, method, path)
            except Exception:
                self._close_quietly(request)
            finally:
                self._admission_slots.release()

        try:
            threading.Thread(target=run, daemon=True,
                             name="health-admission").start()
        except RuntimeError:
            self._admission_slots.release()
            self._close_quietly(request)

    def process_request(self, request, client_address) -> None:
        if self._slots.acquire(blocking=False):
            self._admit(request, client_address, self._slots)
            return
        # General slots full.  NON-BLOCKING peek only: waiting
        # here would serialise the accept loop behind every
        # silent excess connection (0.1s each) and delay the
        # /healthz queued behind them.  Bytes already present
        # decide immediately; no bytes yet goes to a bounded
        # admission thread that waits off the accept loop.
        method, path, pending = self._peek_request(
            request, timeout=0.0)
        if path is not None:
            self._decide_excess(request, client_address, method, path)
        elif pending:
            self._admit_pending_async(request, client_address)
        else:
            self._close_quietly(request)

    def process_request_thread(self, request, client_address) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._release_admission(request)

    def handle_error(self, request, client_address) -> None:
        # Broken pipes / resets from probers are routine; anything
        # else keeps the default traceback.
        exc = sys.exc_info()[1]
        if isinstance(exc, (BrokenPipeError, ConnectionResetError,
                            TimeoutError)):
            return
        super().handle_error(request, client_address)

    def server_close(self) -> None:
        try:
            super().server_close()
        finally:
            self.readiness.close()


def create_server(host: str, port: int, *,
                  max_concurrent: int = 32,
                  liveness_reserve: Optional[int] = None,
                  header_deadline: float = 5.0,
                  max_header_bytes: int = 32768,
                  checks: Optional[Mapping[str, Callable]] = None,
                  version: Optional[str] = None,
                  expected_version: Optional[str] = None,
                  check_timeout: float = 2.0,
                  cache_ttl: float = 1.0) -> ThreadingHTTPServer:
    """Build (but do not start) the health server; useful in tests.

    ``checks`` maps names (``db``, ``cache``, ``process``, ...) to
    callables; see the module docstring for the return contract.
    """
    if not isinstance(port, int) or isinstance(port, bool) \
            or not 0 <= port <= 65535:
        raise ValueError(f"invalid port {port!r}")
    readiness = ReadinessChecker(
        checks, version=version, expected_version=expected_version,
        check_timeout=check_timeout, cache_ttl=cache_ttl)
    try:
        return _HealthServer((host, port), _HealthHandler,
                             max_concurrent=max_concurrent,
                             liveness_reserve=liveness_reserve,
                             header_deadline=header_deadline,
                             max_header_bytes=max_header_bytes,
                             readiness=readiness)
    except BaseException:
        readiness.close()
        raise


def _env_port() -> int:
    raw = os.environ.get("PORT", "8080").strip()
    try:
        port = int(raw)
    except ValueError:
        raise SystemExit(f"PORT must be an integer, got {raw!r}")
    if not 0 <= port <= 65535:
        raise SystemExit(f"PORT must be in 0..65535, got {port}")
    return port


def _env_seconds(name: str, default: float) -> float:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        raise SystemExit(f"{name} must be a number, got {raw!r}")


def main(argv: Optional[list] = None) -> int:
    # allow_abbrev=False: no silent prefix matching (--por must
    # not become --port); every flag is spelled in full.
    ap = argparse.ArgumentParser(
        description="GET /healthz (liveness) /readyz (readiness) "
                    "/health (legacy liveness)",
        allow_abbrev=False)
    ap.add_argument("--host", default=os.environ.get("HOST", "0.0.0.0"),
                    help="bind address (env HOST, default 0.0.0.0; "
                         "an IPv6 literal such as :: binds "
                         "dual-stack)")
    ap.add_argument("--port", type=int, default=None,
                    help="bind port (env PORT, default 8080)")
    ap.add_argument("--max-concurrent", type=int, default=32,
                    help="max simultaneous probe connections (default 32)")
    ap.add_argument("--liveness-reserve", type=int, default=None,
                    help="extra connection slots reserved for "
                         "/healthz and /health so a /readyz flood "
                         "cannot reset liveness (default: up to 4); "
                         "GET/HEAD only")
    ap.add_argument("--header-deadline", type=float, default=None,
                    help="total seconds an admitted connection has "
                         "to deliver its full request head "
                         "(env HEALTH_HEADER_DEADLINE_SECONDS, "
                         "default 5)")
    ap.add_argument("--max-header-bytes", type=int, default=None,
                    help="max total request-head bytes "
                         "(env HEALTH_MAX_HEADER_BYTES, "
                         "default 32768)")
    ap.add_argument("--db-file", default=None,
                    help="DB file to check in /readyz "
                         "(env HEALTH_DB_FILE)")
    ap.add_argument("--db-type", choices=("auto", "sqlite", "file"),
                    default=None,
                    help="how to check --db-file (env HEALTH_DB_TYPE, "
                         "default auto by suffix)")
    ap.add_argument("--ready-file", default=None,
                    help="file that must exist for readiness "
                         "(env HEALTH_READY_FILE)")
    ap.add_argument("--dependency-file", action="append", default=[],
                    metavar="NAME=PATH",
                    help="dependency file that must exist/readable; "
                         "repeatable (env HEALTH_DEPENDENCY_FILES)")
    ap.add_argument("--app-version", default=None,
                    help="version reported by /readyz "
                         "(env HEALTH_VERSION or APP_VERSION)")
    ap.add_argument("--expected-version", default=None,
                    help="fail /readyz unless version matches "
                         "(env HEALTH_EXPECTED_VERSION)")
    ap.add_argument("--check-timeout", type=float, default=None,
                    help="readiness check deadline seconds "
                         "(env HEALTH_CHECK_TIMEOUT_SECONDS, default 2)")
    ap.add_argument("--ready-cache-seconds", type=float, default=None,
                    help="cache /readyz result this long; 0 disables "
                         "(env HEALTH_READY_CACHE_SECONDS, default 1)")
    args = ap.parse_args(argv)
    port = _env_port() if args.port is None else args.port

    env = dict(os.environ)
    if args.db_file is not None:
        env["HEALTH_DB_FILE"] = args.db_file
    if args.db_type is not None:
        env["HEALTH_DB_TYPE"] = args.db_type
    if args.ready_file is not None:
        env["HEALTH_READY_FILE"] = args.ready_file
    if args.dependency_file:
        extra = ",".join(args.dependency_file)
        existing = env.get("HEALTH_DEPENDENCY_FILES", "").strip()
        env["HEALTH_DEPENDENCY_FILES"] = \
            f"{existing},{extra}" if existing else extra
    version = args.app_version \
        or env.get("HEALTH_VERSION", "").strip() \
        or env.get("APP_VERSION", "").strip() or None
    expected = args.expected_version \
        or env.get("HEALTH_EXPECTED_VERSION", "").strip() or None
    check_timeout = args.check_timeout if args.check_timeout is not None \
        else _env_seconds("HEALTH_CHECK_TIMEOUT_SECONDS", 2.0)
    cache_ttl = args.ready_cache_seconds \
        if args.ready_cache_seconds is not None \
        else _env_seconds("HEALTH_READY_CACHE_SECONDS", 1.0)
    header_deadline = args.header_deadline \
        if args.header_deadline is not None \
        else _env_seconds("HEALTH_HEADER_DEADLINE_SECONDS", 5.0)
    if args.max_header_bytes is not None:
        max_header_bytes = args.max_header_bytes
    else:
        raw_max = env.get("HEALTH_MAX_HEADER_BYTES", "").strip()
        try:
            max_header_bytes = int(raw_max) if raw_max else 32768
        except ValueError:
            raise SystemExit(
                "HEALTH_MAX_HEADER_BYTES must be an integer, "
                f"got {raw_max!r}")
    try:
        checks = checks_from_env(env)
        server = create_server(
            args.host, port, max_concurrent=args.max_concurrent,
            liveness_reserve=args.liveness_reserve,
            header_deadline=header_deadline,
            max_header_bytes=max_header_bytes,
            checks=checks, version=version, expected_version=expected,
            check_timeout=check_timeout, cache_ttl=cache_ttl)
    except (ValueError, OSError) as exc:
        raise SystemExit(f"cannot start health server: {exc}")
    bound_host, bound_port = server.server_address[:2]  # type: Tuple[str, int]
    display_host = (f"[{bound_host}]" if ":" in str(bound_host)
                    else bound_host)
    print(f"health server on http://{display_host}:{bound_port}"
          f"/healthz (liveness) /readyz (readiness checks: "
          f"{', '.join(server.readiness.check_names)}; "  # type: ignore[attr-defined]
          f"version {server.readiness.version})",  # type: ignore[attr-defined]
          flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
