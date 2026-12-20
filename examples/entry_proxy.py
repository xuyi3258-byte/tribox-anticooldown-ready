#!/usr/bin/env python3
"""Visitor entry proxy: the ONE public door to the duty machine.

    python3 examples/entry_proxy.py --init entry-config/   # generate examples
    python3 examples/entry_proxy.py --target-file entry.json \
        --config config.json --port 8080                   # serve

How it fits: the keeper pushes ``{"duty", "next", "fence", "at"}``
to ``entry.target_file`` (or a webhook) only after the duty machine
is confirmed running.  This proxy is the read-only consumer of that
file: it reverse-proxies visitor traffic to the CURRENT duty machine
and nothing else.  ``duty`` is resolved to a base URL through an
allowlist (``--config`` machines[].base_url, or ``--upstream
id=https://...``); a payload ``base_url``, if present, must match the
allowlist when one is configured.

Seamless handover (visitor sees no failure while duty changes):

* Ready gating.  A push may carry ``"ready": true`` (cut over now)
  or ``"ready": false`` (prewarming: hold as *pending*, keep serving
  the old duty, never contact the pending machine).  A push with no
  ``ready`` field (the legacy keeper payload) becomes pending too
  when an old duty is serving: the first real GET/HEAD visitor
  request is *trialled* on the new duty -- success (<400 with a
  real first body chunk buffered) promotes it, any failure before
  that first chunk falls back to the old duty for that same
  visitor, so no visitor headers are ever sent for a trial that
  then cannot deliver a body.  A ``ready: true`` push promotes
  immediately at the entry (fence/at/allowlist still validated on
  acceptance), before the old duty is suspended.  Every trial --
  including an unsent write's -- passes the same global
  trial-interval throttle.  Trials use real visitor requests
  only; there is
  no timer, no synthetic probe, and a resting machine is never a
  trial candidate (only the keeper-named pending duty is).
* Draining.  After cutover the old duty is draining: in-flight
  requests pinned to it run to completion, no new request is routed
  there, upstream connections are per-request ``Connection: close``
  (no keepalive pool can pin new traffic to the old duty), and the
  client-facing connection stays up -- the visitor's next request
  on the same keepalive connection lands on the new duty.
* Retry to the new duty.  GET/HEAD failures (connect error, reset,
  502/503/504) retry with a target re-read per attempt, so a retry
  lands on the newly promoted duty.  Write requests are retried
  ONLY when the connection was never established (nothing was
  sent); a sent write body is never replayed.
* Static cache + stale-if-error.  Cacheable static GET responses
  are kept in a small in-memory cache; fresh hits contact no
  backend at all, and when the duty is unreachable a stale copy
  inside its stale window is served instead of an error.  Stale
  is opt-in: only static assets or an explicit upstream
  ``stale-if-error=N>0`` may be served stale (dynamic
  ``public, max-age`` alone never enters the stale cache);
  ``must-revalidate`` and ``stale-if-error=0`` forbid it, ``N``
  caps the window, and Age/Date age is deducted.  Personalised
  responses are never cached or served stale.  A successful
  write (unsafe method, 2xx/3xx) invalidates the target URI
  and same-host Location/Content-Location URIs, all
  Accept-Encoding variants, the moment its trusted status
  headers arrive -- not after framing/body validation -- and
  bumps a per-URI generation (plus a global epoch on
  generation eviction) so an in-flight pre-write GET cannot
  re-store its old copy; a concurrent older response
  likewise never overwrites a newer stored copy (stored-at /
  effective origin time).  Cache key and invalidation URI
  share one normalisation (unreserved percent-decoding,
  piece-aware dot-piece resolution + slash collapsing --
  a Location spelling the written resource with a dot
  piece hidden by ``;params`` or an encoded separator
  still invalidates its stored copy, near misses keep
  their spelling -- host trailing-dot/userinfo/default-
  port, IPv6 compression, same host across scheme).
  Request targets are origin-form only (OPTIONS *
  excepted; absolute-form / //host / fragment targets
  and any dot piece in the path -- plain, ``..;x``,
  ``a%2f..``, ``a;b%2f..`` judged in the base-url order
  -- are 400 before any cache or upstream contact),
  underscore guard variants
  (Cache_Control, Set_Cookie, Content_Length,
  Content_Encoding, Content_Type, Content_Range, ...)
  are judged by normalised name and deleted, SSE
  (normalised content-type essence) and any Trailer
  announcement never enter the cache or travel with a
  grant, stale/fresh re-issue filters
  stale-while-revalidate instead of stacking it past
  the entry deadline, CONNECT/TRACE are refused 501
  no-store in every entry form while other legal-token
  methods dispatch, malformed
  upstream header heads fail the whole response closed
  (a processed write still invalidates), GET/HEAD with
  a body and malformed request Cache-Control (strictest
  = no-store) never look up, store, stale-serve or
  receive a grant.
* Local health endpoint ``/__tribox_entry_health`` answers from
  proxy state only and contacts no backend, so monitoring the
  entry never touches a resting machine.
* Bounded visitor surface: connection slots with a health
  reserve (excess 503), one total request-head deadline +
  byte cap, a request-body total deadline + minimum rate, a
  global in-flight body-byte budget across all connections
  (excess uploads 503, so buffered-body memory is bounded by
  the budget, not max_concurrent x max_body),
  a response-delivery total deadline + minimum rate (a
  slow-reading visitor cannot pin a slot; SSE exempt -- a
  live stream is long and low-rate by design), Worker
  uploads under the same total/minimum-rate/size budget as
  the core body, ``Expect: 100-continue`` answered manually
  only after framing/size validation (health short-circuits
  before any body read, never a 100), one upstream
  connect+head+first-chunk total budget (per-read after
  that), Worker fetch-head (upload-progress aware) / KV /
  Cache read+write deadlines with late-write ordering and
  every background write chain tail registered with
  ``ctx.waitUntil`` (30-second post-response residual),
  asynchronous target refresh + lock-free snapshots so
  visitors/health never wait on the floor fsync,
  lingering-close drains, and 64 KiB bounded
  target/floor/config reads (FIFO/oversize never hang).
  ``X-Forwarded-Proto`` defaults to ``http``; ``https`` is
  explicit opt-in (``--forwarded-proto https``) for a TLS
  terminator in front.

Hard rules (the whole point of this file):

* NO active health checks, ever.  This process never probes,
  pings or fetches any backend on a timer, and never scans the
  fleet.  The only upstream connections it makes are real visitor
  requests to the current duty machine.  Probing a resting machine
  resets its idle timer (fake sleep), aligns run clocks, and causes
  the simultaneous cooldown this kit exists to prevent.
* Passive failure only: if the duty machine refuses/times out or
  answers 502/503/504, a GET/HEAD request is retried briefly
  (re-reading the target file each attempt, so a handover that just
  landed is picked up); a write is retried only if nothing was
  sent.  It NEVER fails over to ``next`` or any other machine on
  its own -- the next machine may be resting, and touching it is
  exactly the accident.  The one exception is the keeper-named
  *pending* duty during a handover trial (above): the keeper has
  already woken it for prewarm and named it as the successor.
  After the retries the visitor gets a stale static copy if one
  exists, else a no-store 503 degradation page.
* Fence + freshness: a target with a lower fence than the accepted
  one is rejected (delayed old push must not roll traffic back to
  the machine that just went off duty); within one fence, an older
  ``at`` is rejected for the same reason (the fence is the keeper
  term, duty changes within it).  A target older than ``--max-age``
  is expired and refused -- serving a stale duty pointer could send
  visitors to a machine that has since gone to rest.  Set max-age
  ABOVE one effective shift plus margin: the keeper pushes once per
  shift, so a shorter max-age would expire mid-shift.
* Atomic switch: the accepted target is swapped as one reference
  under a lock.  A request already in flight keeps the snapshot it
  started with (long connections / SSE are pinned to the old duty
  until they end or the client reconnects; new requests land on
  the new duty).  WebSocket upgrades are not tunnelled by this
  stdlib example (501) -- use the generated nginx/Caddy config for
  those; see docs/访客访问层.md.
* Cache: upstream Cache-Control passes through on success (all
  fields combined into one; a malformed lifetime such as
  ``max-age=-5`` or ``max-age="300``, a Cache-Control with no
  legal directive, or a malformed Age becomes ``no-store``,
  never a default grant, and a malformed Age is stripped,
  never passed through).
  When upstream sends none, static assets (GET/HEAD, no
  cookies/auth) get a short public cache, everything else
  ``no-store``.  Error responses (>=400, including our own 503
  page) are always ``no-store``: never cache an error page, or
  visitors keep seeing it after the duty machine recovers.
  Freshness runs from when the response headers arrived, and
  ``s-maxage`` governs only this shared cache -- it is never
  re-issued to a browser as ``max-age``.
* The duty machine's identity/URL is never exposed to visitors
  (no X-Duty header, generic error page).  Resting machines'
  direct links must stay unpublished; this entry is the only
  public address.  See docs/访客访问层.md for direct-link risk.

Stdlib only.  The proxy core (``EntryProxy.handle``) takes an
injectable transport so tests can prove it only ever contacts the
duty machine without any network.
"""
from __future__ import annotations

import argparse
import calendar
import io
import ipaddress
import http.client
import json
import math
import os
import re
import select
import socket
import ssl
import stat
import sys
import tempfile
import threading
import time
import uuid
from collections import OrderedDict
from dataclasses import dataclass, field, replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Callable, Iterable, Optional
from urllib.parse import urljoin, urlsplit

MAX_FENCE = 1_000_000_000          # above this: corrupt/forged, reject
CLOCK_SKEW_SECONDS = 300           # tolerated future ``at``
DEFAULT_MAX_AGE = 6 * 3600         # > one effective shift + margin
STATIC_EXTS = (".css", ".js", ".mjs", ".png", ".jpg", ".jpeg", ".gif",
               ".svg", ".webp", ".ico", ".woff", ".woff2", ".ttf",
               ".map", ".txt", ".xml", ".avif")
# Only GET/HEAD are auto-retried once a request may have been sent.
# PUT/DELETE are idempotent in theory, but this layer does not assume
# the app honours that; writes retry only when nothing was sent.
RETRYABLE_METHODS = {"GET", "HEAD"}
RETRY_STATUSES = {502, 503, 504}
HEALTH_PATH = "/__tribox_entry_health"   # reserved; answered locally
DEFAULT_STALE_IF_ERROR = 3600            # stale static window, seconds
# Bounded visitor-facing server (see EntryHTTPServer /
# make_handler): general connection slots, extra slots usable
# ONLY by GET/HEAD on HEALTH_PATH, one TOTAL deadline + byte
# cap for the request head, and a total deadline + minimum
# rate for the request body.  Drip-feeding a byte just inside
# a per-recv timeout must not pin a slot (or a thread) forever.
DEFAULT_MAX_CONCURRENT = 64
DEFAULT_HEALTH_RESERVE = 4
# Upper bounds for every deadline/timeout knob (CLI and library
# entry points share these): generous around the defaults, but a
# giant value (1e308, a 400-digit int) must be refused at startup
# instead of pinning a connection slot effectively forever or
# overflowing socket/deadline arithmetic.  Connect/header get
# 1 hour; read/body/response (SSE heartbeat, huge up/downloads)
# and the min-rate graces get 1 day.
MAX_UPSTREAM_CONNECT_TIMEOUT = 3600
MAX_UPSTREAM_READ_TIMEOUT = 86400
MAX_HEADER_DEADLINE = 3600
MAX_BODY_DEADLINE = 86400
MAX_RESPONSE_DEADLINE = 86400
MAX_GRACE_SECONDS = 86400
DEFAULT_HEADER_DEADLINE = 10.0
DEFAULT_MAX_HEADER_BYTES = 32768
DEFAULT_BODY_DEADLINE = 300.0
DEFAULT_BODY_MIN_RATE = 1024             # bytes/second, after grace
DEFAULT_BODY_GRACE = 15.0
# Response delivery (slow-read) bounds, same口径/defaults as
# the request body: one TOTAL deadline + a minimum average
# rate after grace, so a visitor reading a byte at a time
# cannot pin a connection slot (or the upstream stream
# behind it) forever.  SSE responses are EXEMPT from both
# (normalised text/event-stream essence): a live event
# stream is long-lived and low-rate by design, and only the
# per-send socket timeout still applies to it.  Raise
# --response-deadline for legitimately huge downloads.
DEFAULT_RESPONSE_DEADLINE = 300.0
DEFAULT_RESPONSE_MIN_RATE = 1024         # bytes/second, after grace
DEFAULT_RESPONSE_GRACE = 15.0
# Upper bounds for the remaining library-entry numeric knobs
# (TargetStore / EntryProxy / make_handler / EntryHTTPServer,
# CLI sharing the same values where it exposes them): a
# finite-but-giant 1e308 or a 400-digit int must be refused
# at construction exactly like nan/inf/bool, never pin a
# slot/cache/target effectively forever or overflow
# sleep/deadline/rate arithmetic.  Ranges are generous
# around the defaults (target/stale/static ages 30 days,
# retries 10, retry delay 1 min, trial 1 h, cache 100k
# entries / 64 MiB per entry / 256 MiB total, body 1 GiB,
# min-rate 1e12 B/s, connection slots 10k).
MAX_TARGET_MAX_AGE_SECONDS = 30 * 86400
MAX_RETRIES = 10
MAX_RETRY_DELAY_SECONDS = 60
MAX_STATIC_MAX_AGE_SECONDS = 30 * 86400
MAX_STALE_IF_ERROR_SECONDS = 30 * 86400
MAX_CACHE_ENTRIES = 100_000
MAX_CACHE_ENTRY_BYTES = 64 * 1024 * 1024
MAX_CACHE_TOTAL_BYTES = 256 * 1024 * 1024
MAX_TRIAL_INTERVAL_SECONDS = 3600
MAX_BODY_BYTES = 1024 * 1024 * 1024
# Global in-flight request-body budget (make_handler
# max_inflight_body_bytes / --max-inflight-body-bytes): the
# per-request cap alone bounds memory only at
# max_concurrent x max_body (defaults 64 x 16 MiB = 1 GiB of
# buffered bodies, before join/transport copies).  The budget
# caps the SUM of body bytes reserved by all admitted
# connections at once; excess uploads are refused 503 before
# (declared length) or during (chunked) the body read, never
# buffered first.  Default 64 MiB = four full-size default
# uploads at once.  Set it >= max_body or a single max-size
# upload can never be admitted.
DEFAULT_MAX_INFLIGHT_BODY_BYTES = 64 * 1024 * 1024
MAX_INFLIGHT_BODY_BYTES = 64 * 1024 * 1024 * 1024
MAX_MIN_RATE_BYTES = 10 ** 12
MAX_CONCURRENT_CONNECTIONS = 10_000
MAX_HEALTH_RESERVE_CONNECTIONS = 10_000


def _validate_int_range(value, field: str, lo: int,
                        hi: int) -> int:
    """Integer in [lo, hi], overflow-safe: the range
    comparison alone rejects bool/float/str and a huge int
    without any float conversion."""
    if isinstance(value, bool) or not isinstance(value, int) \
            or not lo <= value <= hi:
        raise ValueError(
            f"{field} must be an integer in {lo}..{hi}, "
            f"got {value!r}")
    return value


def _validate_seconds_range(value, field: str, maximum: float,
                            *, allow_zero: bool = False) -> float:
    """Finite seconds in (0, maximum] (or [0, maximum]),
    overflow-safe: range comparison rejects nan/inf/1e308/
    10**400 without math.isfinite() raising OverflowError."""
    if isinstance(value, bool) \
            or not isinstance(value, (int, float)) \
            or not (0 <= value <= maximum if allow_zero
                    else 0 < value <= maximum):
        raise ValueError(
            f"{field} must be a finite number of seconds in "
            f"{'[0' if allow_zero else '(0'}, {maximum:g}], "
            f"got {value!r}")
    return float(value)


# Target file / fence floor / --config are tiny JSON documents.
# They are read bounded: fstat size cap BEFORE reading, regular
# files only (a FIFO/device must never hang refresh/startup,
# least of all while TargetFile's lock is held), and at most
# cap+1 bytes actually read (a file growing past the cap
# between stat and read is refused whole, old target kept).
MAX_STATE_FILE_BYTES = 64 * 1024
HOP_BY_HOP = {"connection", "proxy-connection", "keep-alive",
              "proxy-authenticate", "proxy-authorization", "te",
              "trailer", "transfer-encoding", "upgrade", "host",
              "content-length"}
# Visitor-supplied identity headers, deleted in EVERY entry
# form (core / nginx / Caddy / Worker) -- one口径: delete,
# never synthesise a replacement (no X-Real-IP is set from the
# observed IP either).  The entry sets only X-Forwarded-For /
# -Host / -Proto itself (the Worker reads cf-connecting-ip to
# set X-Forwarded-For, then deletes the original field); an
# app trusting any of these beside them would otherwise read
# the visitor's spoofed copy.  UNDERSCORE and MIXED "-"/"_"
# spellings (X_Real_IP, X-Real_IP, X_Real-IP, Client_IP,
# X_Forwarded-Scheme, ...) are deleted too, in every form:
# CGI/PHP-style environments fold "-" and "_" into the same
# variable (HTTP_X_REAL_IP), so any separator variant beside
# the deleted hyphen form would resurrect the spoofed
# identity there.  The nginx template sets
# underscores_in_headers off (any field containing "_" never
# reaches the upstream) and clears the hyphen forms
# explicitly; the core and Worker delete by normalised name
# ("_" -> "-") over every field present; Caddy, which can
# only delete by exact name, enumerates every "-"/"_"
# combination of every identity name in every branch.
IDENTITY_HEADERS = ("X-Real-IP", "X-Client-IP", "Client-IP",
                    "CF-Connecting-IP",
                    "True-Client-IP", "Fastly-Client-IP",
                    "X-Forwarded-Port", "X-Forwarded-Ssl",
                    "X-Forwarded-Server", "X-Forwarded-Scheme",
                    "X-Forwarded-Protocol",
                    "X-Original-Host", "X-Original-URL")
# Guard / framing fields whose UNDERSCORE spellings
# (Cache_Control, Set_Cookie, Content_Length,
# Transfer_Encoding, Proxy_Connection, Accept_Encoding,
# Content_Location, Last_Modified, Content_Encoding,
# Content_Type, Content_Range, ...) must never be
# treated as unrelated custom headers.  A downstream
# CGI/PHP-style stack -- or another proxy that folds "_"
# and "-" -- could read the variant as the canonical
# guard/framing field beside the canonical field this
# entry judged and rewrote, resurrecting a grant, a
# personalised marker or a second framing length the
# entry never validated.  Core/Worker口径: judgement
# reads guard fields by NORMALISED name ("_" -> "-",
# including Connection/Proxy-Connection nominations,
# so ``Connection: Cache_Control`` nominates
# Cache-Control and ``Connection: X_Secret`` strips
# both X-Secret and X_Secret); a response carrying any
# underscore guard variant is emitted no-store and
# never stored, a request carrying one is never
# cache-looked-up/stored/stale-served, framing variants
# fail the whole exchange, and the variant fields
# themselves are DELETED before forwarding in both
# directions.  Templates hide/delete the variants on
# the response side (nginx proxy_hide_header, Caddy
# header_down/exclude + no-store intercepts; nginx
# cannot判定 an underscore upstream field in a map --
# see its template limitation).
GUARD_HEADERS = frozenset({
    "cache-control", "age", "date", "expires", "pragma",
    "set-cookie", "vary", "last-modified", "cookie",
    "authorization", "host", "accept-encoding", "range",
    "content-encoding", "content-type", "content-range",
    "location", "content-location", "content-length",
    "transfer-encoding", "connection", "proxy-connection",
    "keep-alive", "te", "trailer", "upgrade",
    "proxy-authenticate", "proxy-authorization",
    "forwarded", "x-forwarded-for", "x-forwarded-host",
    "x-forwarded-proto",
} | {h.lower() for h in IDENTITY_HEADERS})
FRAMING_HEADERS = frozenset({"content-length",
                             "transfer-encoding"})
# Canonical spellings whose underscore/mixed variants the
# generated templates hide/delete on the response side
# (and Caddy intercepts to no-store): every guard/framing/
# identity name with a separator to vary.  Range is listed
# for completeness of the guard set; as a single word it
# has no separator variant to hide (its cache口径 is the
# request-Range refusal in core/Worker, not a variant).
TEMPLATE_GUARD_NAMES = (
    "Cache-Control", "Set-Cookie", "Last-Modified",
    "Content-Length", "Transfer-Encoding",
    "Proxy-Connection", "Content-Location",
    "Accept-Encoding", "Content-Encoding",
    "Content-Type", "Content-Range", "Range",
    "X-Forwarded-For",
    "X-Forwarded-Host", "X-Forwarded-Proto",
) + IDENTITY_HEADERS


def _norm_header_name(name) -> str:
    return str(name).lower().replace("_", "-")


def _is_underscore_guard_variant(name) -> bool:
    text = str(name)
    return "_" in text and _norm_header_name(text) in GUARD_HEADERS


def _has_underscore_guard_variant(headers) -> bool:
    return any(_is_underscore_guard_variant(k)
               for k, _ in _header_items(headers))


def _drop_underscore_guard_variants(headers) -> "HeaderList":
    return HeaderList(
        [(k, v) for k, v in _header_items(headers)
         if not _is_underscore_guard_variant(k)])
# delta-seconds / Age values are capped here when parsed: a value
# with hundreds of digits must neither overflow float conversion
# (or Python's int-string limit) nor make a response fresh (or
# stale-servable) forever.  2**31 is the RFC 9111 delta-seconds
# arithmetic bound.
MAX_DELTA_SECONDS = 2 ** 31

DEGRADED_BODY = (
    "<!doctype html><html lang=\"zh\"><head><meta charset=\"utf-8\">"
    "<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">"
    "<title>稍等一下</title></head><body>"
    "<h1>稍等一下，马上回来</h1>"
    "<p>服务正在交班或短暂不可用，请过几秒刷新重试。</p>"
    "</body></html>").encode("utf-8")


def _reject_json_constant(name: str):
    raise ValueError(f"non-standard JSON constant {name}")


def _object_no_duplicate_keys(pairs):
    """``object_pairs_hook`` refusing duplicate JSON keys.

    Plain ``json.loads`` (and the Worker's ``JSON.parse``) is
    last-wins on a repeated key, so ``{"duty": "machine-a",
    "duty": "machine-b", ...}`` would be read as machine-b by
    one form while a human (or another parser) reading the
    same file sees the first value -- an ambiguous target /
    config / floor must be refused whole, never resolved by
    parser accident.  Keys are compared AFTER JSON string
    decoding, so an escaped spelling (``"\\u0064uty"``) still
    collides with ``"duty"``.  Applies at every nesting level:
    a duplicate inside an ignored extra field is still a
    malformed file, like the NaN/Infinity refusal below."""
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"duplicate JSON key {key!r}")
        obj[key] = value
    return obj


def _strict_json_loads(raw: str):
    """Strict JSON for every file this entry reads.

    Python's ``json.loads`` accepts the non-standard constants
    ``NaN`` / ``Infinity`` / ``-Infinity`` that strict parsers
    (the keeper, the Worker's ``JSON.parse``) reject, so a file
    could be accepted here in a shape no other form would read
    -- e.g. a floor/target carrying ``NaN`` in a field the shape
    checks do not look at.  ``parse_constant`` refuses them
    wherever they appear, and ``object_pairs_hook`` refuses
    duplicate keys at any nesting level (last-wins would let
    one file name two duties / two allowlist URLs).  This is
    the ONLY JSON reader for the entry config, the target
    file and the fence floor.  Callers must still catch
    ``RecursionError`` (deeply nested input exhausts the
    decoder's recursion) and ``UnicodeDecodeError`` (invalid
    UTF-8) beside ``ValueError``/``OSError``
    and fail closed; a bare ``json.loads`` at a file boundary
    is a crash, not a rejection."""
    return json.loads(raw, parse_constant=_reject_json_constant,
                      object_pairs_hook=_object_no_duplicate_keys)


class _BoundedReadError(OSError):
    """State file is not a small regular file (FIFO/device/
    oversize): refused whole, never read unboundedly."""


def _read_bounded_text(path, *,
                       max_bytes: int = MAX_STATE_FILE_BYTES) -> str:
    """Read a small state/config file, bounded and non-hanging.

    ``O_NONBLOCK`` so opening a FIFO with no writer cannot
    block (TargetFile.refresh runs on the visitor path, under
    its lock -- a planted FIFO must not wedge every request);
    ``fstat`` then refuses anything that is not a regular file
    and anything already over ``max_bytes``, BEFORE a byte is
    read; the read itself stops at ``max_bytes + 1`` so a file
    growing past the cap between stat and read is refused
    whole rather than buffered.  A symlink to a small regular
    file is fine (the target is what fstat judges).  Raises
    ``FileNotFoundError`` for a missing file (callers treat
    that as first-run where appropriate), ``_BoundedReadError``
    / other ``OSError`` / ``UnicodeDecodeError`` otherwise --
    every caller fails closed on those."""
    flags = os.O_RDONLY | getattr(os, "O_NONBLOCK", 0) \
        | getattr(os, "O_CLOEXEC", 0)
    fd = os.open(str(path), flags)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise _BoundedReadError(
                f"{path}: not a regular file; refusing to read it")
        if st.st_size > max_bytes:
            raise _BoundedReadError(
                f"{path}: {st.st_size} bytes exceeds the "
                f"{max_bytes}-byte state-file cap")
        chunks = []
        total = 0
        while total <= max_bytes:
            chunk = os.read(fd, min(65536, max_bytes + 1 - total))
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
        if total > max_bytes:
            raise _BoundedReadError(
                f"{path}: grew past the {max_bytes}-byte "
                f"state-file cap while reading")
        return b"".join(chunks).decode("utf-8")
    finally:
        os.close(fd)


def _fsync_dir_best_effort(directory) -> None:
    """fsync a directory so a rename/creation inside it is durable.

    Best-effort AFTER a successful os.replace/link: reporting
    failure at that point would tear caller state (the file has
    landed, the caller believes it has not) and invite a
    duplicate retry, which is worse than the small durability
    window on filesystems that reject directory fsync.  Same口径
    as scheduler/runtime."""
    try:
        dir_fd = os.open(str(directory),
                         os.O_RDONLY
                         | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(dir_fd)
    except OSError:
        pass
    finally:
        try:
            os.close(dir_fd)
        except OSError:
            pass  # best-effort whole: close must not tear state


class TargetRejected(ValueError):
    """Target payload refused; ``reason`` is for local logs only."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class DutyTarget:
    duty: str
    fence: int
    at: float
    base_url: str
    # True: keeper says ready, cut over now.  False: prewarming,
    # hold as pending and do not contact it.  None: field absent
    # (legacy payload) -- pending + first-request trial when an old
    # duty is serving, immediate when there is nothing to protect.
    ready: Optional[bool] = None


# Machine ids and hostnames are interpolated into generated
# nginx/Caddy/Worker configs and used as allowlist keys, so
# their charset is a hard allowlist, never "anything a string
# can hold": an id/host/public-host carrying whitespace, a
# quote, a backtick, ``${...}``, ``;``, ``{``/``}`` or a
# newline must be refused at validation time, not escaped
# around in one template and left as an injection in the
# next.  (The Worker mapping is ALSO emitted as a safely
# escaped JS string literal -- defence in depth, see
# _js_string_literal -- but charset refusal is the rule in
# every form.)  Ids: 1-128 chars, alnum first, then
# alnum/``.``/``_``/``-`` (``__proto__`` and friends cannot
# even be spelled).  Hostnames: ASCII DNS labels (use
# punycode ``xn--...`` for IDN) or a strict IPv4 literal;
# one trailing root dot is normalised away.
_MACHINE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
_HOST_LABEL_RE = re.compile(
    r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?")
# Hexadecimal spelling of the LAST label only: some IPv4
# parsers (WHATWG URL, inet_aton-style) read a final
# ``0x...`` part as a hex number, so ``127.0.0.0x1`` /
# ``example.0x7f`` / a bare ``0x7f000001`` / even ``0x``
# (no hex digits) can be reinterpreted as an IPv4 address
# instead of the DNS name it looks like.  Anchored to the
# whole last label, so a hex-looking label elsewhere
# (``0x7f.example.com``) and a non-hex tail (``0xg``,
# ``example.0xg`` -- ``g`` is not a hex digit) stay legal.
_HEX_LAST_LABEL_RE = re.compile(r"0[xX][0-9A-Fa-f]*")
# Base-url path prefix: RFC 3986 pchar + "/" only.  No
# backslash, no ``?``/``#``, no ``<>"{}|^\``` -- a prefix
# that needs those characters is not a base URL this entry
# will forward to.
_BASE_PATH_RE = re.compile(r"(?:/[A-Za-z0-9._~!$&'()*+,;=:@%-]*)+")
_BAD_PERCENT_RE = re.compile(r"%(?![0-9A-Fa-f]{2})")
# Dot-piece judgement, ONE order everywhere a path is
# judged (base-url prefix, visitor request target, the
# generated Worker's collapsedPath): each literal segment
# is split on an encoded separator ("%2f"/"%5c") FIRST,
# then EACH piece's own ";params" (";" or "%3b", whichever
# first) is stripped and "%2e" normalised to "." before
# judging "." / "..".  Order matters: a consumer decoding
# the separator before stripping params/resolving reads
# "/a;b%2f.." as "/a;b/.." -> "/a/..", so params in an
# earlier piece must not shield a later dot piece.
# Near misses stay legal only where the dot is inside its
# OWN piece's params ("/a;..%2fb", "/a%2f;..", "/a/;.."),
# a head that is not exactly "."/".." ("...;x", "..a;x"),
# "a%2fb" and a bare "/%2f" (empty pieces).
_ENCODED_SEP_RE = re.compile(r"%2[fF]|%5[cC]")
_PARAMS_SEP_RE = re.compile(r";|%3[bB]")


def _piece_dot_kind(piece: str) -> Optional[str]:
    """"." / ".." if this piece is a dot piece, else None.

    The piece's own ``;params`` (``;`` or ``%3b``, first
    one wins) is stripped and ``%2e`` normalised before
    judging, so ``..;x`` / ``..%3bx`` / ``%2e%2e;x`` are
    dot pieces while ``;..`` (dot inside the params) and
    ``...`` / ``..a`` are not."""
    head = _PARAMS_SEP_RE.split(piece, maxsplit=1)[0]
    head = head.lower().replace("%2e", ".")
    return head if head in (".", "..") else None


def _path_has_dot_piece(path: str) -> bool:
    """Any dot piece in a path, judged segment by segment
    in the shared order above (encoded separators split
    first, then each piece's own params).  The query is
    the caller's to exclude: dots there are data."""
    for segment in path.split("/"):
        for piece in _ENCODED_SEP_RE.split(segment):
            if _piece_dot_kind(piece) is not None:
                return True
    return False


def _valid_machine_id(value: object) -> Optional[str]:
    """Normalised machine id, or None.

    A string id must already be trimmed and match the id
    charset (a padded ``" machine-a "`` is refused, never
    silently trimmed into a different key than the keeper
    pushes).  A numeric id (config files sometimes spell
    ``"id": 1``) is accepted only as a non-negative integer
    -- bool is not a number here, and a non-integral float
    (``1.5``) or a list/dict is refused rather than
    ``str()``-coerced into a key no duty payload can name.
    The returned form is always the string the keeper must
    push as ``duty``."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        if value < 0 or value >= 10 ** 128:
            return None
        value = str(value)
    elif isinstance(value, float):
        if not math.isfinite(value) or not value.is_integer() \
                or not 0 <= value < 10 ** 128:
            return None
        value = str(int(value))
    if not isinstance(value, str) \
            or not _MACHINE_ID_RE.fullmatch(value):
        return None
    return value


def _valid_hostname(host: object) -> Optional[str]:
    """Normalised hostname (lowercase, no trailing dot) or None.

    Strict ASCII DNS: labels of 1-63 alnum/hyphen chars, no
    leading/trailing hyphen, no empty label, no underscore,
    no percent-encoding, no unicode (punycode it first).
    An all-numeric name must be a strict dotted-quad IPv4
    (four octets, no leading zeros -- ``0177.0.0.1`` is an
    octal spelling some parsers read as loopback, and
    ``999.1.1.1`` / ``0x7f.1`` / ``example.123`` are
    refused rather than left for each resolver/parser to
    reinterpret).  A numeric TLD with four labels is NOT
    enough on its own: every label must be numeric before
    any ``int()`` conversion, so ``a.b.c.123`` /
    ``1.2.x.4`` are refused (returning None), never a
    ``ValueError`` crash out of validation.  A hex last
    label (``(?i)^0x[0-9a-f]*$``: ``127.0.0.0x1``,
    ``example.0x7f``, bare ``0x7f000001``/``0x``) is
    refused for the same reason -- it is not all-numeric,
    so the numeric-TLD check below would wave it through
    as a DNS name while another parser reads it as IPv4.
    Only the last label counts: ``0x7f.example.com`` and
    ``0xg`` / ``example.0xg`` are ordinary names.  A single
    label (``localhost``) is fine."""
    if not isinstance(host, str) or not host \
            or not host.isascii() or len(host) > 254:
        return None
    if host.endswith("."):
        host = host[:-1]           # one root dot, normalised
    if not host or len(host) > 253:
        return None
    labels = host.split(".")
    if any(not _HOST_LABEL_RE.fullmatch(label) for label in labels):
        return None
    if _HEX_LAST_LABEL_RE.fullmatch(labels[-1]):
        # Hex IPv4 last part (see _HEX_LAST_LABEL_RE): not
        # isdigit(), so without this it passes as a DNS name
        # here and is reinterpreted as an address elsewhere.
        return None
    if labels[-1].isdigit():
        # Numeric TLD: only a strict IPv4 literal may look
        # like this; anything else is a reinterpretation risk.
        # Four labels AND every label numeric, checked BEFORE
        # int(): a.b.c.123 / 1.2.x.4 must return None here,
        # not raise ValueError from int("a") / int("x") --
        # validation refuses, it never crashes the caller.
        # (Labels are ASCII by the check above, so isdigit()
        # cannot see non-ASCII digits int() would parse.)
        if len(labels) != 4 \
                or not all(label.isdigit() for label in labels):
            return None
        for label in labels:
            if (len(label) > 1 and label.startswith("0")) \
                    or int(label) > 255:
                return None
    return host.lower()


_METADATA_IPS = frozenset({
    "169.254.169.254", "169.254.170.2", "100.100.100.200",
    "fd00:ec2::254", "fe80::a9fe:a9fe"})


def _unusable_ip_literal(host: object) -> bool:
    """True for an IP-literal host that must never be a duty
    upstream: cloud-metadata addresses (incl. the
    CGNAT-spelled Alibaba one and IPv4-mapped spellings),
    link-local, unspecified, multicast and reserved space.
    RFC1918 / ULA / CGNAT (Tailscale-style) and loopback
    stay legal -- a duty machine on a private network is a
    legitimate deployment; a metadata endpoint is not a
    duty machine, and visitor traffic (with its cookies /
    Authorization) must never be proxied to one because a
    target payload or allowlist entry was poisoned.
    Hostnames are not judged here.  Same口径 as
    runtime._unusable_ip_literal."""
    if not isinstance(host, str):
        return False
    text = host.strip().strip("[]").lower()
    try:
        addr = ipaddress.ip_address(text)
    except ValueError:
        return False
    mapped = getattr(addr, "ipv4_mapped", None)
    if mapped is not None:
        addr = mapped
    if str(addr) in _METADATA_IPS or text in _METADATA_IPS:
        return True
    # is_reserved covers ::1 in ipaddress; loopback stays legal.
    return bool(addr.is_link_local or addr.is_unspecified
                or addr.is_multicast
                or (addr.is_reserved and not addr.is_loopback))


def _valid_base_url(url: object) -> Optional[str]:
    """Normalised https base URL (http only for loopback dev).

    Returns the canonical form -- lowercase scheme/host,
    trailing root dot and default port dropped, IPv6
    compressed, trailing slashes stripped -- so an allowlist
    entry and a payload ``base_url`` compare equal exactly
    when they name the same upstream, in every entry form
    (the Worker ``validBaseUrl`` mirrors this).  Refused:
    non-strings, ANY whitespace/control character anywhere
    (never trimmed into validity -- URL parsers disagree on
    tab/newline stripping), ``?``/``#``/``\\`` anywhere
    (an empty query/fragment ``https://host?`` and a
    backslash path separator included: some parsers read
    ``\\`` as ``/`` and would route differently), userinfo
    (even empty ``https://@host``), an illegal hostname
    (see ``_valid_hostname``; IPv6 literals must parse and
    carry no zone id), an empty/out-of-range/non-numeric
    port (validated here, at acceptance time, not left to
    explode inside the transport on the first visitor
    request), and a path prefix with illegal characters,
    bad percent-encoding, an empty (``//``) segment or a
    dot segment (each segment split on ``%2f``/``%5c``
    FIRST, then each piece's own ``;params`` -- ``;`` or
    ``%3b`` -- stripped and ``%2e`` normalised before
    judging ``.``/``..``: ``/a/..;x``, ``/a/..%3bx``,
    ``/a%2f..``, ``/..%5cb`` and ``/a;b%2f..`` -- params
    in an earlier piece do not shield a later piece --
    refused in any position, since a parser decoding the
    separator before stripping params/resolving would
    forward to a different prefix than the one
    allowlisted, while ``a%2fb``, a bare ``/%2f`` and a
    dot inside its own piece's params (``/a;..%2fb``)
    stay legal)."""
    if not isinstance(url, str) or not url:
        return None
    if any(c.isspace() or ord(c) < 0x20 or ord(c) == 0x7f
           for c in url):
        return None
    if any(c in url for c in "?#\\"):
        return None
    match = re.match(r"([A-Za-z][A-Za-z0-9+.-]*)://", url)
    if match is None:
        return None
    scheme = match.group(1).lower()
    authority, sep, rest = url[match.end():].partition("/")
    path = "/" + rest if sep else ""
    if not authority or "@" in authority:
        return None
    port = None
    if authority.startswith("["):
        end = authority.find("]")
        if end == -1:
            return None
        host_raw, tail = authority[1:end], authority[end + 1:]
        if tail:
            if not tail.startswith(":"):
                return None
            port = tail[1:]
        if "%" in host_raw:        # no IPv6 zone ids
            return None
        try:
            host = ipaddress.IPv6Address(host_raw).compressed
        except ValueError:
            return None
    else:
        if "[" in authority or "]" in authority \
                or authority.count(":") > 1:
            return None
        host_raw, colon, port_text = authority.partition(":")
        if colon:
            port = port_text
        host = _valid_hostname(host_raw)
        if host is None:
            return None
    if port is not None:
        if not port or not port.isascii() or not port.isdigit():
            return None
        digits = port.lstrip("0") or "0"
        if len(digits) > 5:
            return None
        port = int(digits)
        if not 1 <= port <= 65535:
            return None
    if _unusable_ip_literal(host):
        return None        # metadata/link-local/etc: never duty
    loopback = host in ("127.0.0.1", "localhost", "::1")
    if scheme != "https" and not (scheme == "http" and loopback):
        return None
    if path:
        if not _BASE_PATH_RE.fullmatch(path) \
                or _BAD_PERCENT_RE.search(path):
            return None
        path = path.rstrip("/")
        if "//" in path:
            return None
        # Dot pieces judged in the shared order
        # (_path_has_dot_piece): segment split on
        # "%2f"/"%5c" FIRST, then each piece's own
        # ";params" stripped and "%2e" -> "." -- params
        # before the separator do not shield a later dot
        # piece ("/a;b%2f.."), near misses with the dot
        # inside its own piece's params stay legal.
        # Same rule in load_config, the sentinel Worker,
        # the visitor request target and the generated
        # Worker below.
        if _path_has_dot_piece(path):
            return None
    if (scheme == "https" and port == 443) \
            or (scheme == "http" and port == 80):
        port = None                # default port: canonical
    host_for_url = f"[{host}]" if ":" in host else host
    port_part = f":{port}" if port is not None else ""
    return f"{scheme}://{host_for_url}{port_part}{path}"


def parse_target(data: object, upstreams: dict, *, now: float,
                 max_age: float) -> DutyTarget:
    """Validate one keeper entry payload.  Raises TargetRejected."""
    if not isinstance(data, dict):
        raise TargetRejected("payload_not_object")
    duty, fence, at = data.get("duty"), data.get("fence"), data.get("at")
    # Duty is an id string in the id charset, exactly as
    # allowlisted (a numeric config id was normalised to its
    # string form by load_upstreams; the keeper pushes that
    # string).  Anything else can never match the allowlist
    # and must not reach the floor/logs as a machine name.
    if not isinstance(duty, str) \
            or _valid_machine_id(duty) is None:
        raise TargetRejected("bad_duty")
    if isinstance(fence, bool) or not isinstance(fence, int) \
            or not 0 <= fence <= MAX_FENCE:
        raise TargetRejected("bad_fence")
    if isinstance(at, bool) or not isinstance(at, (int, float)):
        raise TargetRejected("bad_at")
    try:
        at = float(at)
    except OverflowError:
        # Huge JSON integer (e.g. 10**400): not a usable epoch,
        # and float() conversion must not crash the offer path.
        raise TargetRejected("bad_at") from None
    if not math.isfinite(at):
        raise TargetRejected("bad_at")
    if at - now > CLOCK_SKEW_SECONDS:
        raise TargetRejected("future_target")
    if now - at > max_age:
        raise TargetRejected("expired_target")
    ready = data.get("ready")
    if ready is not None and not isinstance(ready, bool):
        raise TargetRejected("bad_ready")
    # A payload base_url, when present, must be a STRING in
    # canonicalisable form: _valid_base_url refuses every
    # non-string (a list/dict/number is never str()-coerced
    # into a URL that happens to match), and the comparison
    # below is canonical-vs-canonical.
    payload_url = _valid_base_url(data.get("base_url")) \
        if data.get("base_url") is not None else None
    if data.get("base_url") is not None and payload_url is None:
        raise TargetRejected("bad_base_url")
    if upstreams:
        # Allowlist wins: an unknown duty, or a payload URL that does
        # not match the allowlisted one, is refused -- a poisoned
        # target file must not redirect visitors (or wake a resting
        # machine) by naming an arbitrary URL.
        allowed = _valid_base_url(upstreams.get(duty))
        if allowed is None:
            raise TargetRejected("duty_not_in_allowlist")
        if payload_url is not None and payload_url != allowed:
            raise TargetRejected("base_url_mismatch")
        base_url = allowed
    elif payload_url is not None:
        base_url = payload_url
    else:
        raise TargetRejected("no_upstream_mapping")
    return DutyTarget(duty=duty, fence=fence, at=at, base_url=base_url,
                      ready=ready)


class TargetStore:
    """Accepted-target holder: fence/at ordering + atomic swap.

    Two slots: ``current`` (serving duty) and ``pending`` (named
    successor not yet cut over to -- prewarming ``ready: false``,
    or legacy no-``ready`` awaiting a successful first-request
    trial).  Visitors are routed to ``current``; ``pending`` is
    contacted only by a throttled trial of a real GET/HEAD request
    (and never when ``ready`` is explicitly false).

    ``state_path`` (optional) persists the highest accepted
    (fence, at) so a proxy restart cannot re-accept a rolled-back
    target.  It stores no URLs and no secrets.  With
    ``persist_state=False`` the saved floor is still read and
    enforced, but never written -- ``--check-target`` is a pure
    read-only validation and must not advance the floor (checking
    a target must not change what a later serving proxy accepts).

    Persistence is FAIL-CLOSED, never best-effort: if a state
    path is configured and advancing the floor cannot be durably
    written, the new target is refused (the old duty keeps
    serving) instead of being accepted in memory only -- an
    in-memory-only acceptance would let a restart re-accept the
    rolled-back target the floor exists to refuse.  Likewise a
    floor file that exists but is corrupt/unreadable is NOT
    silently reset to (-1, 0): every offer is refused with
    ``floor_state_unreadable`` (and a loud log line) until an
    operator repairs/removes the file and restarts, because a
    reset floor would accept exactly the stale replay a restart
    must refuse.  A *missing* file is the normal first run and
    starts fresh.

    Concurrency: ``current()`` / ``pending()`` read a published
    immutable snapshot and never take a lock, so a visitor or
    health probe never queues behind a floor fsync.  Offers are
    single-writer (``_offer_lock`` serialises them, preserving
    fence/at ordering on disk), but the store lock itself is
    held only for the short validate/apply phases: the fsync
    runs WITHOUT it, and the target is re-validated against
    the then-current state before it is applied (a promote may
    have landed meanwhile).  Only the offering thread waits
    for durability -- acceptance is still never in-memory-only.
    """

    def __init__(self, upstreams: dict, *, max_age: float = DEFAULT_MAX_AGE,
                 state_path: Optional[Path] = None,
                 persist_state: bool = True,
                 clock: Callable[[], float] = time.time):
        self.max_age = _validate_seconds_range(
            max_age, "max_age", MAX_TARGET_MAX_AGE_SECONDS)
        self.upstreams = dict(upstreams)
        self.state_path = state_path
        self.persist_state = persist_state
        self.clock = clock
        self._lock = threading.Lock()
        # Single writer for offers (incl. their fsync): two
        # offers can never persist floors out of order.  Visitor
        # / health reads never take this lock (snapshot below).
        self._offer_lock = threading.Lock()
        self._current: Optional[DutyTarget] = None
        self._pending: Optional[DutyTarget] = None
        # Published (current, pending) snapshot: replaced as one
        # reference under _lock on every mutation, read lock-free
        # by current()/pending().  DutyTarget is immutable, so a
        # reader always sees a consistent pair.
        self._snapshot: tuple = (None, None)
        self._floor: tuple = (-1, 0.0)   # (fence, at) high-water mark
        self._floor_duty: Optional[str] = None
        self._floor_broken = False
        if state_path is not None:
            try:
                # Bounded read: a FIFO/device/oversize floor
                # must fail closed here, never hang startup.
                raw = _read_bounded_text(state_path)
            except FileNotFoundError:
                raw = None       # first run: no floor yet, not an error
            except (OSError, UnicodeDecodeError) as exc:
                # UnicodeDecodeError is a ValueError, not an
                # OSError: invalid UTF-8 in the floor file must
                # land here (floor_broken, fail closed), never
                # crash the constructor / entry startup.
                raw = None
                self._floor_broken = True
                print(f"entry_proxy: WARNING fence floor state "
                      f"{state_path} unreadable "
                      f"({type(exc).__name__}); refusing all targets "
                      f"until it is repaired and the entry restarted",
                      file=sys.stderr, flush=True)
            if raw is not None:
                try:
                    saved = _strict_json_loads(raw)
                    fence, at = saved["fence"], saved["at"]
                    # duty is stored too (an id, no URL/secret) so
                    # a same-fence/same-at replay naming a
                    # DIFFERENT duty is refused after a restart,
                    # not just in-process.  Legacy floor files
                    # without it are read as duty=None and upgraded
                    # on the next accepted offer.
                    duty = saved.get("duty") \
                        if isinstance(saved, dict) else None
                    if not isinstance(saved, dict) \
                            or isinstance(fence, bool) \
                            or not isinstance(fence, int) \
                            or not 0 <= fence <= MAX_FENCE \
                            or isinstance(at, bool) \
                            or not isinstance(at, (int, float)) \
                            or not math.isfinite(at) or at < 0 \
                            or (duty is not None and (
                                not isinstance(duty, str)
                                or _valid_machine_id(duty)
                                is None)):
                        raise ValueError("floor shape")
                    self._floor = (fence, float(at))
                    self._floor_duty = duty
                except (ValueError, KeyError, TypeError,
                        OverflowError, RecursionError):
                    # OverflowError: huge-int floor ``at`` --
                    # math.isfinite/float() conversion overflow.
                    # RecursionError: deeply nested floor JSON
                    # exhausts the decoder.  ValueError covers
                    # malformed JSON and the strict parser's
                    # NaN/Infinity refusal.  Same fail-closed
                    # corrupt-floor handling for all of them:
                    # never silently reset the floor, never crash.
                    self._floor_broken = True
                    print(f"entry_proxy: WARNING fence floor state "
                          f"{state_path} is corrupt; refusing all "
                          f"targets (never silently resetting the "
                          f"floor) until it is repaired and the "
                          f"entry restarted",
                          file=sys.stderr, flush=True)

    def offer(self, data: object, *, now: Optional[float] = None) -> DutyTarget:
        """Validate + accept a payload, or raise TargetRejected.

        Ordering: lower fence -> reject; same fence, older ``at`` ->
        reject; same fence+at but a different duty -> reject
        (ambiguous replay).  Re-offering the identical target is a
        no-op success (keeper retries its push).

        Cutover: ``ready: true`` swaps ``current`` at once.  A
        different duty with ``ready: false``/absent becomes
        ``pending`` and the old duty keeps serving (prewarm overlap:
        both machines are up, only the old one takes visitors).
        Re-pushing the serving duty refreshes it and cancels any
        pending handover.  With no serving duty, a legacy
        (ready-absent) push serves immediately -- the keeper only
        pushes it once running, and there is no old duty to fall
        back to; an explicit ``ready: false`` still waits.
        Returns the accepted candidate (check ``current()`` /
        ``pending()`` for where it landed).
        """
        now = self.clock() if now is None else now
        target = parse_target(data, self.upstreams, now=now,
                              max_age=self.max_age)
        # Single writer: offers (and their floor fsyncs) are
        # serialised, so floors reach disk in fence/at order and
        # a slow fsync can never let a later offer overtake an
        # earlier one.  The store lock is NOT held across the
        # fsync, and current()/pending() never take either lock,
        # so visitors/health never wait on durability.
        with self._offer_lock:
            with self._lock:
                verdict = self._check_locked(target)
                if verdict == "identical":
                    return target
                if verdict == "apply":
                    self._apply_locked(target)
                    return target
            # verdict == "persist": durably write the new floor
            # WITHOUT the store lock, before mutating any
            # in-memory state, fail closed -- if it cannot be
            # written, refuse the target and keep the old duty
            # serving exactly as before (never accept in memory
            # what a restart would then roll back).
            self._persist_floor((target.fence, target.at),
                                target.duty)
            with self._lock:
                # Re-validate against the state as it is NOW:
                # a promote() (or pending expiry) may have landed
                # while the fsync ran.  The persisted floor has
                # already advanced -- that is fail-closed safe
                # (it only ever refuses older replays) even if
                # this re-check now refuses the target itself.
                verdict = self._check_locked(target,
                                             persisted=True)
                self._floor = (target.fence, target.at)
                self._floor_duty = target.duty
                if verdict == "identical":
                    # E.g. the pending copy was promoted while
                    # we fsynced: already serving this duty at
                    # this fence/at -- never downgrade its
                    # ready flag by re-applying the offer.
                    return target
                self._apply_locked(target)
                return target

    def _check_locked(self, target: DutyTarget, *,
                      persisted: bool = False) -> str:
        """Judge ``target`` under the store lock.

        Returns ``"identical"`` (already held, no-op),
        ``"apply"`` (floor already covers it, apply now) or
        ``"persist"`` (floor must advance durably first); raises
        TargetRejected for every refusal.  With
        ``persisted=True`` the caller has just written this
        target's floor, so the floor-advance verdict collapses
        to ``"apply"`` -- but every staleness/ambiguity refusal
        is re-judged against current state."""
        if self._floor_broken:
            # Corrupt/unreadable floor: accepting anything
            # could re-accept a rolled-back target after a
            # restart.  Fail closed (old duty, if any is
            # already serving in this process, keeps serving;
            # it is simply never replaced).
            raise TargetRejected("floor_state_unreadable")
        cur, pend = self._current, self._pending
        floor_fence, floor_at = self._floor
        if target.fence < floor_fence:
            raise TargetRejected("stale_fence")
        if target.fence == floor_fence and target.at < floor_at:
            raise TargetRejected("stale_at")
        for held in (cur, pend):
            if held is not None and target.fence == held.fence \
                    and target.at == held.at \
                    and target.duty != held.duty:
                raise TargetRejected("ambiguous_same_fence_at")
        if target.fence == floor_fence and target.at == floor_at \
                and self._floor_duty is not None \
                and target.duty != self._floor_duty:
            # Restart replay at exactly the persisted floor,
            # naming the other duty: ambiguous, refuse.
            raise TargetRejected("ambiguous_same_fence_at")
        if target == cur or target == pend:
            return "identical"
        if persisted and cur is not None \
                and target.fence == cur.fence \
                and target.at == cur.at \
                and target.duty == cur.duty:
            # Same duty/fence/at already serving (promoted
            # during our fsync, ready flag upgraded there):
            # identical in every way that matters.
            return "identical"
        # The floor advances for pending too: a delayed older
        # push must not resurrect a superseded successor.
        # Re-offering a target AT the persisted floor needs no
        # write -- the floor already covers it -- except to
        # upgrade a legacy duty-less floor file at the same
        # fence/at with the duty.
        new_floor = (target.fence, target.at)
        if not persisted and (new_floor > self._floor or (
                new_floor == self._floor
                and self._floor_duty is None)):
            return "persist"
        return "apply"

    def _apply_locked(self, target: DutyTarget) -> None:
        """Land an accepted target + publish the snapshot.
        Caller holds the store lock and has already judged the
        floor (persisted first when it advanced)."""
        cur = self._current
        if target.ready is True \
                or (cur is None and target.ready is None) \
                or (cur is not None and target.duty == cur.duty):
            # One reference swap: in-flight requests keep their
            # snapshot, new requests see the new duty.  No
            # partial state is ever visible.
            self._current = target
            self._pending = None
        else:
            self._pending = target
        self._publish_locked()

    def _publish_locked(self) -> None:
        self._snapshot = (self._current, self._pending)

    def _persist_floor(self, floor: tuple, duty: str) -> None:
        """Durably write ``floor`` or raise TargetRejected.

        Called WITHOUT the store lock (the offer single-writer
        lock is held, so writes stay ordered), BEFORE the
        in-memory floor / current / pending change.  No state
        path (or read-only --check-target) is the only no-op; a
        configured path that cannot be written refuses the
        target (fail closed, old duty keeps serving) with a log
        line -- never a silent in-memory-only acceptance."""
        if self.state_path is None or not self.persist_state:
            return
        tmp_path: Optional[Path] = None
        try:
            fd, tmp_name = tempfile.mkstemp(
                dir=str(self.state_path.parent),
                prefix=self.state_path.name + ".tmp")
            tmp_path = Path(tmp_name)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(json.dumps(
                    {"fence": floor[0], "at": floor[1],
                     "duty": duty}))
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, self.state_path)
            tmp_path = None
            # Fsync the directory so the rename itself survives a
            # crash, not just a process restart.  Best-effort:
            # the floor file has already landed, so a directory
            # fsync failure must not refuse the target as if the
            # persist had failed (disk/memory would tear).
            _fsync_dir_best_effort(self.state_path.parent)
        except OSError as exc:
            print(f"entry_proxy: WARNING cannot persist fence "
                  f"floor to {self.state_path} "
                  f"({type(exc).__name__}); refusing the new "
                  f"target, old duty keeps serving",
                  file=sys.stderr, flush=True)
            raise TargetRejected("floor_persist_failed") from exc
        finally:
            if tmp_path is not None:
                try:
                    tmp_path.unlink()
                except OSError:
                    pass

    def current(self, *, now: Optional[float] = None) -> Optional[DutyTarget]:
        """Current target, or None if none/expired at request time.

        Lock-free snapshot read: never queues behind a floor
        fsync.  Expiry is re-checked per request: if the keeper
        dies, the pointer eventually expires and visitors get
        the degradation page instead of being sent to a machine
        that may since have gone to rest (touching it would
        wake it)."""
        now = self.clock() if now is None else now
        cur = self._snapshot[0]
        return cur if self._fresh(cur, now) else None

    def _fresh(self, target: Optional[DutyTarget], now: float) -> bool:
        return target is not None and now - target.at <= self.max_age \
            and target.at - now <= CLOCK_SKEW_SECONDS

    def pending(self, *, now: Optional[float] = None) -> Optional[DutyTarget]:
        """Named successor awaiting cutover, or None if none/expired.

        Lock-free snapshot read (never waits on a floor fsync).
        A truly expired pending (older than max-age) is dropped,
        never trialled: it may have gone back to rest, and
        touching it would wake it.  The physical drop is
        try-lock only -- if a writer holds the store lock this
        call still returns None at once and a later call drops
        it; the expired copy is never returned either way.  A
        pending that merely looks FUTURE-dated is retained, not
        dropped: that is what a local clock stepping BACKWARDS
        (NTP correction) does to a legitimately accepted
        pending, and discarding it would lose the handover for
        good.  While it looks future beyond the skew tolerance
        it is not returned -- so it is never trialled/contacted
        on a suspect clock -- but once the clock recovers into
        the skew window the same pending is returned again and
        the trial proceeds."""
        now = self.clock() if now is None else now
        pend = self._snapshot[1]
        if pend is None:
            return None
        if now - pend.at > self.max_age:
            # Truly expired: drop if the lock is free, never
            # wait for it (and never return the expired copy).
            if self._lock.acquire(blocking=False):
                try:
                    if self._pending is pend:
                        self._pending = None
                        self._publish_locked()
                finally:
                    self._lock.release()
            return None
        if pend.at - now > CLOCK_SKEW_SECONDS:
            return None               # clock back: retain
        return pend

    def promote(self, target: DutyTarget, *,
                now: Optional[float] = None) -> bool:
        """Cut over to ``target`` iff it is still the pending duty.

        Called by the proxy after a successful first-request trial.
        The identity check stops a slow trial from promoting a
        successor the keeper has since superseded.  Short
        store-lock hold only -- no fsync (the floor already
        covers the pending target from its offer)."""
        now = self.clock() if now is None else now
        with self._lock:
            pend = self._pending
            if pend is None or pend.duty != target.duty \
                    or pend.fence != target.fence or pend.at != target.at \
                    or not self._fresh(pend, now):
                return False
            self._current = replace(pend, ready=True)
            self._pending = None
            self._publish_locked()
            return True

class TargetFile:
    """Stat-per-request reader for the keeper's target file.

    Checking the file's mtime is a local stat, not a backend probe.
    A torn/malformed/oversize/non-regular read keeps the
    previously accepted target (keeper writes atomically, so
    this is belt-and-braces); expiry still applies to that kept
    target.  The read itself is bounded (``_read_bounded_text``:
    regular file only, 64 KiB stat cap, cap+1 read cap, FIFO
    cannot hang it).

    Refresh is single-flight and, by default, ASYNCHRONOUS: a
    visitor/health thread that notices a changed stamp starts
    (or coalesces into) one background refresh and serves the
    currently accepted target at once -- it never queues behind
    a slow filesystem read or the floor fsync that accepting
    the new target requires.  The background refresh publishes
    through the store snapshot when it lands; fence/at ordering
    makes serving the old duty meanwhile safe.  A change that
    lands while a refresh is in flight queues exactly one
    follow-up pass (coalesced, never an unbounded backlog).
    ``wait=True`` is the synchronous form for startup /
    ``--check-target`` only, where the caller must know the
    verdict before proceeding.
    """

    def __init__(self, path: Path, store: TargetStore):
        self.path = path
        self.store = store
        self._stamp: Optional[tuple] = None
        # Guards stamp/in-flight bookkeeping only; held for
        # microseconds (stat + flag flips), never across the
        # file read or the store offer/fsync.
        self._lock = threading.Lock()
        self._inflight = False
        self._inflight_stamp: Optional[tuple] = None
        self._queued = False
        self._queued_force = False
        self._done = threading.Event()
        self._done.set()
        self.last_error: Optional[str] = None

    def _stat_stamp(self) -> Optional[tuple]:
        try:
            st = self.path.stat()
        except OSError:
            return None
        # (dev, ino) is the file identity -- ino alone repeats
        # across filesystems, so a symlink retargeted to another
        # mount with a coincidentally equal ino/mtime/size was
        # invisible.  ctime_ns catches metadata-only replacement
        # (retarget/relink) that preserves mtime+size.
        return (st.st_dev, st.st_ino, st.st_mtime_ns,
                st.st_ctime_ns, st.st_size)

    def refresh(self, *, force: bool = False,
                wait: bool = False) -> Optional[DutyTarget]:
        """Kick a refresh if the file changed; return current.

        Non-waiting (the visitor/health path): never blocks on
        the read/offer/fsync, and never even on the bookkeeping
        lock -- if that is momentarily held, serve the accepted
        target.  ``force`` re-reads even at an unchanged stamp
        (retry pickup / transient-failure retry); a forced call
        during an in-flight refresh queues one follow-up pass.
        """
        while True:
            if wait:
                self._lock.acquire()
            elif not self._lock.acquire(blocking=False):
                return self.store.current()
            try:
                stamp = self._stat_stamp()
                if stamp is None:
                    if not self._inflight:
                        self.last_error = "target_file_missing"
                    return self.store.current()
                if self._inflight:
                    if force or stamp != self._inflight_stamp:
                        # Changed (or forced) mid-refresh: one
                        # coalesced follow-up pass picks it up.
                        self._queued = True
                        self._queued_force = \
                            self._queued_force or force
                    if not wait:
                        return self.store.current()
                    done = self._done
                elif not force and stamp == self._stamp:
                    return self.store.current()
                else:
                    self._inflight = True
                    self._inflight_stamp = stamp
                    self._queued = False
                    self._queued_force = False
                    self._done.clear()
                    if wait:
                        break      # run inline below
                    try:
                        threading.Thread(
                            target=self._refresh_worker,
                            args=(stamp,), daemon=True,
                            name="entry-target-refresh").start()
                    except RuntimeError:
                        # Cannot spawn: do not consume the stamp,
                        # the next request retries the kick.
                        self._inflight = False
                        self._inflight_stamp = None
                        self._done.set()
                        self.last_error = "target_refresh_unavailable"
                    return self.store.current()
            finally:
                self._lock.release()
            # wait=True with a refresh in flight: wait for it,
            # then re-judge the stamp (the queued follow-up may
            # already have consumed this change).
            done.wait()
            force = False
        # wait=True, we are the refresh: run it inline (startup
        # / --check-target must know the verdict synchronously).
        self._refresh_worker(stamp)
        return self.store.current()

    def _refresh_worker(self, stamp: tuple) -> None:
        """One single-flight refresh pass (+ coalesced repeats).

        Runs on the background thread, or inline for wait=True.
        The file read and store offer (with its floor fsync)
        happen WITHOUT the bookkeeping lock.

        Cleanup is unconditional (``finally``): whatever escapes a
        pass -- an unexpected Exception from the store, even a
        BaseException -- the in-flight flag clears and ``_done``
        is set, so a wait=True caller can never hang on a dead
        refresh and later requests can kick a fresh one.  An
        unexpected Exception is recorded in ``last_error`` and
        swallowed (old duty keeps serving; the stamp stays
        consumed, so a deterministically crashing target does not
        hot-loop on every visitor request -- a rewritten file has
        a new stamp and is judged afresh)."""
        completed = False
        try:
            while True:
                with self._lock:
                    self._stamp = stamp
                try:
                    # Bounded: oversize / FIFO / device keeps the
                    # previously accepted target serving (the
                    # except below), never buffers or hangs.
                    data = _strict_json_loads(
                        _read_bounded_text(self.path))
                    self.store.offer(data)
                    error = None
                except TargetRejected as exc:
                    error = exc.reason
                    if exc.reason in ("floor_persist_failed",
                                      "future_target"):
                        # Transient failure, not a bad target: do
                        # not consume the stamp, so the next refresh
                        # retries acceptance -- once the state path
                        # is writable again, or once the local clock
                        # advances into the target's skew window
                        # (the SAME file, unrewritten, is then
                        # accepted).  Old duty serves meanwhile.
                        # Other rejections stay consumed.
                        with self._lock:
                            if self._stamp == stamp:
                                self._stamp = None
                except (OSError, UnicodeDecodeError, ValueError,
                        RecursionError):
                    # Invalid UTF-8, malformed / non-standard
                    # (NaN/Infinity) JSON, or nesting deep enough
                    # to exhaust the decoder: unreadable, keep the
                    # previously accepted target serving -- never
                    # let a poisoned target file crash refresh()
                    # (and with it the visitor request path).
                    error = "target_file_unreadable"
                except Exception as exc:
                    # Anything else (a store bug, a transport of
                    # errors nobody enumerated): never wedge the
                    # single-flight state or crash the visitor
                    # path.  Record and keep serving the old duty.
                    error = ("target_refresh_failed:"
                             f"{type(exc).__name__}")
                with self._lock:
                    self.last_error = error
                    if self._queued:
                        # One coalesced follow-up for whatever landed
                        # (or was forced) during this pass.
                        queued_force = self._queued_force
                        self._queued = False
                        self._queued_force = False
                        next_stamp = self._stat_stamp()
                        if next_stamp is not None and (
                                queued_force
                                or next_stamp != self._stamp):
                            stamp = next_stamp
                            self._inflight_stamp = stamp
                            continue
                    self._inflight = False
                    self._inflight_stamp = None
                    self._done.set()
                    completed = True
                    return
        finally:
            if not completed:
                # BaseException (or a failure in the bookkeeping
                # itself): still release the single-flight state
                # before propagating, and say so in last_error.
                exc = sys.exc_info()[1]
                with self._lock:
                    if exc is not None:
                        self.last_error = (
                            "target_refresh_failed:"
                            f"{type(exc).__name__}")
                    self._queued = False
                    self._queued_force = False
                    self._inflight = False
                    self._inflight_stamp = None
                    self._done.set()

    def pending(self, *, force: bool = False,
                wait: bool = False) -> Optional[DutyTarget]:
        self.refresh(force=force, wait=wait)
        return self.store.pending()

    def promote(self, target: DutyTarget) -> bool:
        return self.store.promote(target)

class HeaderList(list):
    """Multi-value headers: an ordered list of ``(name, value)``.

    Response headers are NOT a dict: repeated fields (above all
    several ``Set-Cookie``) must survive the proxy intact, in
    order.  This list subclass keeps a small dict-like read API
    (``headers["Cache-Control"]``, ``"Warning" in headers``,
    ``.get()``, ``.items()``) for convenience, but iteration
    yields every ``(name, value)`` pair including duplicates.
    The transport contract returns this type (a plain dict or
    list of pairs from a custom transport is normalised to it).
    """

    def __init__(self, items=()):
        super().__init__((str(k), str(v)) for k, v in _header_items(items))

    # get/get_all/set/discard match by NORMALISED name
    # ("_" -> "-"): get("cache-control") sees a
    # Cache_Control variant for judgement, and
    # set("Cache-Control", ...) / discard(...) remove the
    # underscore variant beside the canonical field, so a
    # rewritten guard can never travel with its unjudged
    # twin (see GUARD_HEADERS).  __getitem__/__contains__
    # stay exact-name (case-insensitive): "X_Real_IP" in
    # headers must mean that spelling is present, not its
    # canonical twin.
    def __getitem__(self, key):
        if isinstance(key, str):
            for k, v in self:
                if k.lower() == key.lower():
                    return v
            raise KeyError(key)
        return super().__getitem__(key)

    def __contains__(self, key):
        if isinstance(key, str):
            return any(k.lower() == key.lower() for k, _ in self)
        return super().__contains__(key)

    def get(self, name, default=None):
        for k, v in self:
            if _norm_header_name(k) == _norm_header_name(name):
                return v
        return default

    def get_all(self, name):
        return [v for k, v in self
                if _norm_header_name(k) == _norm_header_name(name)]

    def items(self):
        return list(self)

    def set(self, name, value):
        """Replace every existing field of this name (and its
        underscore variant) with one canonical field."""
        self[:] = [(k, v) for k, v in self
                   if _norm_header_name(k)
                   != _norm_header_name(name)]
        self.append((name, str(value)))

    def discard(self, name):
        self[:] = [(k, v) for k, v in self
                   if _norm_header_name(k)
                   != _norm_header_name(name)]


def _header_items(headers) -> list:
    """Normalise dict / HeaderList / iterable of pairs to pairs."""
    if headers is None:
        return []
    if isinstance(headers, dict):
        return list(headers.items())
    return [(k, v) for k, v in headers]


def _header(headers, name: str) -> Optional[str]:
    # Normalised-name read: a Cache_Control / Set_Cookie /
    # Proxy_Connection variant is judged as the canonical
    # guard field it folds into downstream, never ignored
    # as an unrelated custom header.
    for k, v in _header_items(headers):
        if _norm_header_name(k) == name:
            return v
    return None


def _headers_all(headers, name: str) -> list:
    return [v for k, v in _header_items(headers)
            if _norm_header_name(k) == name]


def _connection_tokens(headers) -> set:
    """Header names nominated by ``Connection`` (all fields).

    RFC 9110: a sender lists hop-by-hop header fields it applies
    to this connection only in ``Connection``; a proxy MUST strip
    every nominated field -- in BOTH directions -- not just the
    fixed hop-by-hop set.  ``Connection: X-Secret`` with an
    ``X-Secret`` field beside it must never reach the other side.
    """
    tokens = set()
    # Proxy-Connection is the non-standard twin some clients use
    # the same way; its nominations are honoured (and the field
    # itself stripped) exactly like Connection's.
    for field in (_headers_all(headers, "connection")
                  + _headers_all(headers, "proxy-connection")):
        for token in field.split(","):
            token = token.strip().lower()
            # Only a valid field-name token can nominate a field.
            # An illegal token ("bad token", "x:y") names nothing
            # that could legally be present; dropping it here
            # also keeps the Worker form's Headers.delete() from
            # throwing on it (same filter there).
            if re.fullmatch(r"[!#$%&'*+\-.^_`|~0-9a-z]+", token):
                # Nomination tokens are normalised too:
                # ``Connection: Cache_Control`` nominates
                # Cache-Control, ``Connection: X_Secret``
                # nominates X-Secret (and its X_Secret twin,
                # stripped by normalised name below).
                tokens.add(token.replace("_", "-"))
    return tokens


def _strip_hop_by_hop(headers) -> "HeaderList":
    """Headers minus the fixed hop-by-hop set and every field
    nominated by ``Connection`` on this hop."""
    drop = HOP_BY_HOP | _connection_tokens(headers)
    return HeaderList([(k, v) for k, v in _header_items(headers)
                       if _norm_header_name(k) not in drop])


# A Cache-Control lifetime value is well-formed ONLY as bare
# digits or ONE properly closed quoted digit string:
# ``^([0-9]+|"[0-9]+")$``.  An unterminated quote
# (``max-age="300``), a trailing quote (``max-age=300"``) or
# doubled quotes (``max-age=""300""``) are malformed, never
# repaired by stripping quote characters off both ends.
_LIFETIME_VALUE_RE = re.compile(r'(?:[0-9]+|"[0-9]+")')
_TOKEN_RE = re.compile(r"[!#$%&'*+\-.^_`|~0-9a-z]+")
# A properly closed quoted-string (no unescaped inner quote).
_QUOTED_STRING_RE = re.compile(r'"(?:\\.|[^"\\])*"')


def _parse_delta_seconds(value) -> Optional[int]:
    """Parse a delta-seconds value, capped at MAX_DELTA_SECONDS.

    Returns None for anything that is not ``^([0-9]+|"[0-9]+")$``
    (after trimming surrounding whitespace) -- in particular an
    unterminated or doubled quote is malformed, not stripped
    into validity.  The digit string is length-checked BEFORE
    int() so a value with thousands of digits cannot trip
    Python's int-string limit or overflow a later float() --
    it simply caps."""
    if value is None:
        return None
    text = str(value).strip()
    if not _LIFETIME_VALUE_RE.fullmatch(text):
        return None
    text = text.strip('"').lstrip("0") or "0"
    if len(text) > 10:            # > 9,999,999,999 > cap
        return MAX_DELTA_SECONDS
    return min(int(text), MAX_DELTA_SECONDS)


# Lifetime directives whose value must be a delta-seconds
# (1*DIGIT).  A malformed one (``max-age=-5``, ``max-age=abc``,
# bare ``max-age``) must never fall through to a default grant:
# the response is treated as no-store / not cacheable.  Scanning
# the raw fields (not the parsed dict) catches a malformed
# occurrence even when a later duplicate would overwrite it.
_CC_LIFETIME_DIRECTIVES = ("max-age", "s-maxage", "stale-if-error",
                           "stale-while-revalidate")

# Malformed-lifetime regex for the nginx/Caddy templates
# (PCRE and RE2 both accept this subset; no lookahead, no
# literal spaces, so it is one nginx map token).  A lifetime
# directive is well-formed ONLY as
#   name \s* = \s* ([0-9]+ | "[0-9]+") \s* (,|$)
# -- spaces around "=", a quoted value and leading zeros are
# legal and recognised.  Everything else is malformed and
# must be emitted no-store / never stored, in particular
# JUNK AFTER THE VALUE, which a prefix-only pattern misses:
# ``stale-if-error=0 junk``, ``="0" junk``, ``="0 junk"``,
# ``=0;``, ``="0";``, ``max-age=300 junk`` / ``="300"junk``
# (a downstream cache, or nginx's own cache ageing, may read
# the numeric prefix and honour a grant/forbiddance this
# layer never validated -- stale-if-error=0 with junk after
# it must not slip past the stale-forbidden guard into the
# stale cache, and max-age with junk must not pass through
# as a freshness grant).  Bare/empty/non-numeric values and
# unterminated quotes are malformed too.  The core/Worker
# parsers judge the same shapes malformed token by token.
_CC_MALFORMED_RE = (
    r"(^|[,;])\s*"
    r"(max-age|s-maxage|stale-if-error|stale-while-revalidate)"
    r"(\s*(,|;|$)|\s+[^,;=][^,]*|\s*=\s*("
    r"(,|;|$)"
    r"|[^0-9\x22\s,;][^,]*"
    r"|[0-9]+([^0-9\x22\s,;][^,]*|\s+[^,;\s][^,]*"
    r"|\s*;[^,]*|\x22[^,]*)"
    r"|\x22(\x22[^,]*|[^0-9\x22][^,]*"
    r"|[0-9]+([^0-9\x22\s,;][^,]*|\s+[^,]*|;[^,]*|(,|;|$)"
    r"|\x22([^\s\x22,;][^,]*|\s+[^,;\s][^,]*"
    r"|\s*;[^,]*|\x22[^,]*))"
    r"|\s*(,|;|$))))")


def parse_cache_control(headers) -> dict:
    """Parse Cache-Control into {directive: value-or-None}.

    All Cache-Control fields are combined; directive names are
    lower-cased.  Lifetime values keep their raw spelling so
    ``_parse_delta_seconds`` can judge the strict
    ``^([0-9]+|"[0-9]+")$`` shape (an unterminated/doubled
    quote must stay malformed, never unquoted into validity);
    other values are unquoted only when they are one properly
    closed quoted-string.  A repeated LIFETIME directive
    keeps the STRICTEST (smallest) value, never the last:
    ``stale-if-error=0`` beside ``stale-if-error=3600`` forbids
    stale serving (the nginx template's stale-forbidden口径),
    and ``max-age=300, max-age=10`` is fresh for 10s, not 300.
    A malformed lifetime occurrence is sticky the same way (the
    raw-field scan in ``_malformed_cache_control`` refuses the
    response anyway).  Other repeated directives keep the last
    value, except that a bare flag (must-revalidate etc.) stays
    present.  Malformed tokens are ignored, never guessed.
    """
    directives: dict = {}
    for field in _headers_all(headers, "cache-control"):
        for token in field.split(","):
            token = token.strip()
            if not token:
                continue
            name, sep, value = token.partition("=")
            name = name.strip().lower()
            if not _TOKEN_RE.fullmatch(name):
                continue
            if not sep:
                directives.setdefault(name, None)
                continue
            value = value.strip()
            if name not in _CC_LIFETIME_DIRECTIVES \
                    and _QUOTED_STRING_RE.fullmatch(value):
                value = value[1:-1]
            if name in _CC_LIFETIME_DIRECTIVES and name in directives:
                old = _parse_delta_seconds(directives[name])
                new = _parse_delta_seconds(value)
                if old is not None and new is not None:
                    directives[name] = str(min(old, new))
                elif old is None:
                    pass        # malformed stays sticky
                else:
                    directives[name] = value   # new malformed wins
            else:
                directives[name] = value
    return directives


def _malformed_age(headers) -> bool:
    """Any Age field/part that is not bare delta-seconds.

    Age is ``delta-seconds`` only -- unlike a Cache-Control
    lifetime it has no quoted form, so ``Age: "5"`` is
    malformed, as are ``Age: abc`` / ``-1`` / ``1.5`` / an
    empty field or empty comma part (``Age: 0,``).  A malformed
    Age is never stored and never passed through (the emitted
    response is no-store with the Age field removed): guessing
    age 0 for it would hand downstream caches a freshness
    grant aged by an amount nobody validated."""
    for field in _headers_all(headers, "age"):
        for part in field.split(","):
            if not re.fullmatch(r"[0-9]+", part.strip()):
                return True
    return False


def _age_seconds(headers) -> Optional[int]:
    """Strictest Age: the MAXIMUM of every Age field/part.

    Repeated Age fields (or one comma-combined field) must not
    let the smallest value win -- a response that one upstream
    cache already aged 1000s is 1000s old, however fresh a
    second Age field claims it is.  Values parse capped, like
    delta-seconds.  Any malformed part poisons the whole Age
    (None here; ``_malformed_age`` drives the no-store /
    strip decision) -- a valid part beside a malformed one
    must not be read as the age."""
    if _malformed_age(headers):
        return None
    best = None
    for field in _headers_all(headers, "age"):
        for part in field.split(","):
            parsed = _parse_delta_seconds(part)
            if parsed is not None:
                best = parsed if best is None else max(best, parsed)
    return best


def _cc_seconds(directives: dict, name: str) -> Optional[int]:
    # Capped delta-seconds: max-age=999... (hundreds of digits)
    # parses to MAX_DELTA_SECONDS, never an OverflowError from a
    # later float(lifetime) and never an infinite freshness.
    return _parse_delta_seconds(directives.get(name))


def _malformed_cache_control(headers) -> bool:
    """Malformed Cache-Control: no-store, never stored.

    Every non-empty comma token must be a legal directive
    (``token`` or ``token "=" (token / quoted-string)``, spaces
    around ``=`` allowed); a lifetime directive additionally
    needs the strict ``^([0-9]+|"[0-9]+")$`` value.  So a
    Cache-Control with NO legal directive at all (``;;;``,
    ``???``, ``public junk``, ``=300``) is malformed -- it is
    not a present-but-empty header to pass through, and not
    absent either (no synthesised static grant replaces it).
    Only a field that is empty after trimming (spaces/commas
    only, no token at all) counts as absent, judged by the
    caller; here it is simply not malformed.  An invalid
    token beside a valid one (``no-store junk, max-age=300``)
    is malformed too: a loose downstream parser might honour
    the broken token this layer refused to read."""
    for field in _headers_all(headers, "cache-control"):
        for token in field.split(","):
            token = token.strip()
            if not token:
                continue
            name, sep, value = token.partition("=")
            name = name.strip().lower()
            if not _TOKEN_RE.fullmatch(name):
                return True
            if name in _CC_LIFETIME_DIRECTIVES:
                if not sep or not _LIFETIME_VALUE_RE.fullmatch(
                        value.strip()):
                    return True
            elif sep:
                value = value.strip()
                if not value:
                    return True
                if _QUOTED_STRING_RE.fullmatch(value):
                    continue
                # Unquoted value: one token-ish word, no
                # whitespace and no stray quote (an
                # unterminated quoted-string lands here).
                if '"' in value or any(
                        c.isspace() for c in value):
                    return True
    return False


def _request_no_store_effective(headers) -> bool:
    """Request Cache-Control judged at its STRICTEST.

    A malformed request Cache-Control (``max-age=-5``,
    ``public junk``, ``no-store junk``, a Cache_Control
    variant carrying any of those -- read by normalised
    name) is treated exactly like ``no-store``: no fresh
    hit, no store, no stale serve, and the emitted
    response is no-store, never a grant.  Guessing which
    directive a broken field "meant" (or ignoring it and
    serving/storing under a synthesised grant) is how a
    visitor who asked for no caching -- in a spelling a
    downstream cache might still honour -- gets a cached
    copy anyway."""
    return _malformed_cache_control(headers) or \
        "no-store" in parse_cache_control(headers)


_HEADER_NAME_RE = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")


def _malformed_header_fields(headers) -> bool:
    """Any field that is not a legal header field at all.

    Illegal field name (space/colon/control in the name,
    empty name) or a value carrying CR/LF/control bytes
    (obs-fold continuations arrive from http.client as a
    value containing CRLF) makes the WHOLE upstream
    response fail closed in handle(): retry / stale /
    degrade, never a grant, never stored, and the broken
    fields never reach the visitor.  The socket transport
    additionally refuses a head whose email-parser
    ``defects`` are non-empty (a header line with no colon
    is swallowed into the parser payload there, so the
    parsed field list alone cannot see it)."""
    for k, v in _header_items(headers):
        if not _HEADER_NAME_RE.fullmatch(str(k)):
            return True
        for ch in str(v):
            code = ord(ch)
            if code < 0x20 and ch != "\t" or code == 0x7f:
                return True
    return False


# Framing integers (Content-Length, chunk size) are ASCII
# digits / hex digits ONLY, bounded: Python int() also
# accepts "+5", "5_0", "0x10" (base 16) and non-ASCII
# decimal digits ("٥".isdigit() is True, int() parses it),
# and an unbounded digit string trips the int-string
# limit.  A length this layer cannot read exactly is
# malformed framing, never a guessed number.
_MAX_FRAMING_INT = 2 ** 63 - 1


def _strict_nonneg_int(text) -> Optional[int]:
    text = str(text).strip()
    if not re.fullmatch(r"[0-9]+", text):
        return None
    digits = text.lstrip("0") or "0"
    if len(digits) > 19:
        return None
    value = int(digits)
    return value if value <= _MAX_FRAMING_INT else None


def _is_sse_response(headers) -> bool:
    """Server-Sent Events, by normalised media-type essence.

    ``Text/Event-Stream ; charset=utf-8``, a duplicate
    Content-Type field, or a comma-combined value naming
    it beside another type all count; ``text/event-streamx``
    and a parameter merely mentioning it do not.  An SSE
    body is a live stream, not a complete representation:
    it must never enter any cache (core/Worker admission
    and the emitted grant alike), or a later visitor is
    replayed a dead event stream as a fresh/stale copy."""
    for field in _headers_all(headers, "content-type"):
        for part in field.split(","):
            essence = part.split(";", 1)[0].strip().lower()
            if essence == "text/event-stream":
                return True
    return False


# Fields that must never ride in a trailer section (RFC
# 9110 section 6.5.1: framing, routing, request modifiers,
# representation metadata, cache/auth guards).  A trailer
# carrying one was judged by NOBODY at header time -- the
# cache key, grant and invalidation all ran without it --
# so a request trailer naming one is refused outright at
# the socket, and a response merely ANNOUNCING trailers
# (Trailer field present, well-formed or not) is emitted
# no-store and never stored: its guard fields may be
# exactly the part that arrives after the body.
_TRAILER_PROHIBITED = GUARD_HEADERS | {
    "expect", "if-match", "if-none-match",
    "if-modified-since", "if-unmodified-since", "if-range",
    "content-md5", "digest", "want-digest",
}


def _has_trailer_field(headers) -> bool:
    return _header(headers, "trailer") is not None


def _malformed_trailer_announcement(headers) -> bool:
    """Trailer field that is not a clean list of benign
    field-name tokens (empty, illegal token, or a
    prohibited guard/framing name announced)."""
    for field in _headers_all(headers, "trailer"):
        tokens = [t.strip().lower() for t in field.split(",")]
        if not tokens or any(not t for t in tokens):
            return True
        for token in tokens:
            if not _HEADER_NAME_RE.fullmatch(token) \
                    or token.replace("_", "-") \
                    in _TRAILER_PROHIBITED:
                return True
    return False


# A request method is a token (RFC 9110 section 9.1).
# Legal-token methods are dispatched to the proxy (custom
# methods included); CONNECT and TRACE are refused in
# every entry form (no tunnelling, no echo -- the Worker
# fetch runtime forbids both outright, so forwarding them
# in core/templates only would split the口径).
_METHOD_TOKEN_RE = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")
_REJECTED_METHODS = frozenset({"CONNECT", "TRACE"})


def _has_request_body(method: str, headers, body) -> bool:
    """GET/HEAD carrying a body (bytes, or framing that
    declares one).  Such a request is a different variant
    of the URI than the bodyless GET the cache is keyed
    by: it must not be answered from the cache, must not
    store its response there, and must not be served a
    stale bodyless copy on error -- in every entry form
    (Worker strips the body before fetching AND bypasses
    its stale cache; the nginx template bypasses
    proxy_cache and forces no-store).  The core forwards
    the body upstream unchanged; only caching is refused."""
    if method not in ("GET", "HEAD"):
        return False
    if body:
        return True
    for value in _headers_all(headers, "content-length"):
        for part in value.split(","):
            part = part.strip()
            parsed = _strict_nonneg_int(part)
            if parsed is not None and parsed > 0:
                return True
            if part and parsed is None:
                return True     # unjudgeable framing: strict
    return _header(headers, "transfer-encoding") is not None


def _valid_request_target(method: str, path) -> bool:
    """Origin-form only (RFC 9112 section 3.2.1).

    ``absolute-path [ "?" query ]`` -- plus asterisk-form
    ``*`` for OPTIONS alone.  Absolute-form
    (``http://host/path``), authority-form
    (``host:port``), network-path (``//host/path``),
    query-only (``?x``), empty, and any target carrying a
    fragment (``/app.css#x`` -- a fragment is never part
    of a request target or a cache key), a space/control
    or a backslash (some stacks fold it to ``/``) are
    refused with 400 before any cache lookup or upstream
    contact: forwarding one spelling while keying /
    invalidating another is variant splitting, and an
    absolute-form naming another host must never be
    reinterpreted against the duty machine.  A dot piece
    in the PATH part is refused the same way, judged in
    the base-url order (``_path_has_dot_piece``: segment
    split on ``%2f``/``%5c`` first, then each piece's own
    ``;params`` -- ``;`` or ``%3b`` -- stripped and
    ``%2e`` normalised): ``/a/../b``, ``/a/..;x/b``,
    ``/a%2f../b`` and ``/a;b%2f..`` (params before the
    separator do not shield the dot piece) never reach
    the duty machine, whose own params/separator/dot
    resolution could serve a different resource than the
    spelling this entry keyed.  Near misses stay legal:
    a dot inside its own piece's params (``/a;..%2fb``,
    ``/a;b%2f;..``, ``/a/;..``), ``...;x`` / ``..a;x``,
    ``a%2fb``, a bare ``/%2f``, and any dots in the query
    (data, never judged)."""
    if not isinstance(path, str) or not path:
        return False
    if path == "*":
        return method == "OPTIONS"
    if not path.startswith("/") or path.startswith("//"):
        return False
    if any(ch in path for ch in "#\\ \t\r\n") \
            or not all(ord(ch) > 0x20 and ord(ch) != 0x7f
                       for ch in path):
        return False
    return not _path_has_dot_piece(path.split("?", 1)[0])


# Strict HTTP-date (RFC 9110 section 5.6.7): exactly the three
# recipient formats, exact spacing/punctuation/digit counts.
# A loose parser (email.utils.parsedate_to_datetime here,
# Date.parse in the Worker template) accepts shapes that are
# NOT HTTP-dates -- a missing weekday, a 2-digit year in
# IMF-fixdate, a numeric zone offset, no GMT -- and, in the
# Worker, whole other date syntaxes (ISO 8601, US numeric):
# ``Expires: 2027-01-01`` must be an INVALID Expires (already
# expired, anti-cache), never a future grant one form honours
# and the other refuses.  Day/month names and GMT are matched
# case-insensitively (recipients have always accepted that);
# everything else is exact, and the calendar value must exist
# (32 Nov, 25:00, 29 Feb in a non-leap year are invalid).
_HTTP_MONTHS = {name: i + 1 for i, name in enumerate(
    ("jan", "feb", "mar", "apr", "may", "jun",
     "jul", "aug", "sep", "oct", "nov", "dec"))}
_HTTP_DATE_RES = (
    # IMF-fixdate: Sun, 06 Nov 1994 08:49:37 GMT
    re.compile(r"(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun), "
               r"(\d{2}) ([A-Za-z]{3}) (\d{4}) "
               r"(\d{2}):(\d{2}):(\d{2}) GMT", re.I),
    # RFC 850: Sunday, 06-Nov-94 08:49:37 GMT
    re.compile(r"(?:Monday|Tuesday|Wednesday|Thursday|Friday|"
               r"Saturday|Sunday), "
               r"(\d{2})-([A-Za-z]{3})-(\d{2}) "
               r"(\d{2}):(\d{2}):(\d{2}) GMT", re.I),
    # asctime: Sun Nov  6 08:49:37 1994
    re.compile(r"(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun) "
               r"([A-Za-z]{3}) ( \d|\d{2}) "
               r"(\d{2}):(\d{2}):(\d{2}) (\d{4})", re.I),
)


def _parse_http_date(value,
                     now: Optional[float] = None) -> Optional[float]:
    """Strict HTTP-date to epoch seconds (UTC), or None.

    Only the three RFC 9110 recipient formats parse; anything
    else is invalid (for Expires: already expired, anti-cache).
    The RFC 850 two-digit year follows RFC 9110: read it in
    the current century, and if that lands more than 50 years
    in the future, read it as the most recent past year with
    the same final two digits (94 -> 1994, not 2094)."""
    text = str(value).strip()
    match = _HTTP_DATE_RES[0].fullmatch(text)
    if match:
        day, month, year, hh, mm, ss = match.groups()
    else:
        match = _HTTP_DATE_RES[1].fullmatch(text)
        if match:
            day, month, year, hh, mm, ss = match.groups()
            ref = time.gmtime(time.time() if now is None else now)
            year = (ref.tm_year // 100) * 100 + int(year)
            if year - ref.tm_year > 50:
                year -= 100
        else:
            match = _HTTP_DATE_RES[2].fullmatch(text)
            if not match:
                return None
            month, day, hh, mm, ss, year = match.groups()
    month = _HTTP_MONTHS.get(month.lower())
    if month is None:
        return None
    year, day = int(year), int(day)
    hh, mm, ss = int(hh), int(mm), int(ss)
    if year < 1 or hh > 23 or mm > 59 or ss > 60:
        return None
    if not 1 <= day <= calendar.monthrange(year, month)[1]:
        return None
    try:
        ts = calendar.timegm((year, month, day, hh, mm, ss,
                              0, 0, 0))
    except (ValueError, OverflowError):
        return None
    return float(ts) if math.isfinite(ts) else None


def _expires_cap(headers, wall_now: float) -> tuple:
    """Expires/Date anti-cache verdict (stripped headers).

    Returns ``("none", None)`` with no Expires field,
    ``("anti", None)`` when Expires is expired or invalid
    (RFC 9111: an invalid Expires date is already expired --
    ``Expires: 0`` / garbage / a non-HTTP-date syntax is an
    anti-cache signal, never a grant, and it wins over a
    Cache-Control max-age beside it: the response is emitted
    no-store and never stored), or ``("ok", cap)`` where
    ``cap`` bounds any freshness grant: at most Expires-Date,
    and at most the time actually left until Expires.
    Repeated Expires fields take the earliest; any invalid
    one is anti-cache.  A present Date field is held to the
    same strict HTTP-date rule: an invalid Date is anti-cache
    too, whether or not Expires rides beside it -- ageing
    arithmetic on a date this layer cannot strictly parse
    must not be guessed at (a loose parse could read an
    ancient/future Date and stretch or shrink the grant).
    Nominated Expires/Date were stripped before this runs
    and count as absent."""
    date_stamps = []
    for field in _headers_all(headers, "date"):
        ts = _parse_http_date(field, wall_now)
        if ts is None:
            return ("anti", None)
        date_stamps.append(ts)
    fields = _headers_all(headers, "expires")
    if not fields:
        return ("none", None)
    stamps = []
    for field in fields:
        ts = _parse_http_date(field, wall_now)
        if ts is None:
            return ("anti", None)
        stamps.append(ts)
    expires_ts = min(stamps)
    base = max(date_stamps) if date_stamps else wall_now
    cap = int(min(expires_ts - base, expires_ts - wall_now))
    if cap <= 0:
        return ("anti", None)
    return ("ok", min(cap, MAX_DELTA_SECONDS))


def _pragma_no_cache(headers) -> bool:
    """Response ``Pragma: no-cache`` (stripped headers): the
    HTTP/1.0 anti-cache spelling, honoured like an expired
    Expires -- emitted no-store, never stored."""
    return any(token.strip().lower() == "no-cache"
               for field in _headers_all(headers, "pragma")
               for token in field.split(","))


def _anti_grant_headers(resp_headers) -> bool:
    """Original headers that forbid issuing a cache grant.

    Judged on the ORIGINAL (unstripped) headers, stricter:
    a Connection/Proxy-Connection-nominated Set-Cookie or Vary
    is stripped before the visitor/downstream cache sees the
    response, so a public/max-age grant beside it would let a
    downstream cache store a personalised / variant response
    with the guard header removed.  An unkeyable Vary (any
    field but Accept-Encoding, which is in the cache key) is
    the same: this layer cannot key it, so it must not hand
    out a shared-cache grant for it either."""
    if _connection_tokens(resp_headers) & {"set-cookie", "vary"}:
        return True
    # Vary tokens are NOT normalised: ``Vary: Accept_Encoding``
    # names a different field downstream than the
    # Accept-Encoding in the cache key, so it is unkeyable.
    vary_tokens = {token.strip().lower()
                   for field in _headers_all(resp_headers, "vary")
                   for token in field.split(",") if token.strip()}
    return bool(vary_tokens - {"accept-encoding"})


def _cc_grants(directives: dict) -> bool:
    """Does this Cache-Control issue a cache grant (public, a
    positive freshness lifetime, or a stale window)?

    stale-while-revalidate counts: ``stale-while-revalidate=N``
    beside a nominated Set-Cookie/Vary would let a downstream
    cache keep serving the personalised/variant response stale
    with its guard header stripped, exactly like max-age."""
    if "public" in directives:
        return True
    return any((_cc_seconds(directives, name) or 0) > 0
               for name in ("max-age", "s-maxage",
                            "stale-if-error",
                            "stale-while-revalidate"))


def _cap_cache_control_fields(fields: list,
                              cap: Optional[int] = None) -> str:
    """Merged Cache-Control, lifetimes capped and de-duplicated.

    Normal values pass through byte-for-byte; only a lifetime
    above MAX_DELTA_SECONDS is rewritten to the cap, so the
    visitor/downstream cache is not handed a practically
    infinite max-age / stale-if-error either.  ``cap`` (the
    Expires-Date bound, when Expires is still in the future)
    additionally caps max-age/s-maxage: a grant may never
    outlive the Expires the origin sent beside it.  A REPEATED
    lifetime directive collapses to its strictest (smallest)
    value in the emitted header too: passing
    ``stale-if-error=0, stale-if-error=3600`` through verbatim
    would let a downstream cache that takes the last/largest
    value serve stale past an explicit forbiddance."""
    merged = ", ".join(fields)
    # Strictest value per lifetime directive, first-seen order.
    strictest: dict = {}
    for token in merged.split(","):
        name, sep, value = token.strip().partition("=")
        name = name.strip().lower()
        if sep and name in _CC_LIFETIME_DIRECTIVES:
            parsed = _parse_delta_seconds(value)
            if parsed is not None:
                strictest[name] = min(parsed, strictest.get(
                    name, MAX_DELTA_SECONDS))
    if cap is not None:
        for name in ("max-age", "s-maxage"):
            if name in strictest:
                strictest[name] = min(strictest[name], cap)
    out_tokens = []
    changed = False
    seen_lifetime = set()
    for token in merged.split(","):
        stripped = token.strip()
        if not stripped:
            continue
        name, sep, value = stripped.partition("=")
        lname = name.strip().lower()
        if sep and lname in _CC_LIFETIME_DIRECTIVES:
            parsed = _parse_delta_seconds(value)
            if parsed is not None:
                if lname in seen_lifetime:
                    changed = True    # duplicate: dropped
                    continue
                seen_lifetime.add(lname)
                if strictest[lname] != parsed or (
                        value.strip().strip('"').lstrip("0")
                        != str(parsed)):
                    # (value parsed strict above, so it is
                    # digits or one closed quoted digit string;
                    # the strip only unwraps that one pair.)
                    # Rewritten to the strictest/capped value
                    # (also normalises huge digit strings).
                    out_tokens.append(f"{lname}={strictest[lname]}")
                    changed = True
                    continue
        out_tokens.append(stripped)
    return ", ".join(out_tokens) if changed else merged


def cache_control_for(method: str, path: str, status: int,
                      req_headers, resp_headers,
                      *, static_max_age: int = 300,
                      stale_if_error: int = DEFAULT_STALE_IF_ERROR,
                      wall_now: Optional[float] = None) -> str:
    """Cache-Control for a proxied response.

    Errors are never cached.  An explicit upstream value on success
    passes through (must-revalidate / stale-if-error=0 included --
    downstream caches must obey them), with lifetimes capped at
    2^31 and, when a still-valid Expires rides beside it, at
    Expires-Date.  An expired/invalid Expires or a response
    ``Pragma: no-cache`` is anti-cache: no-store, whatever
    Cache-Control says.  A nominated Set-Cookie/Vary or an
    unkeyable Vary likewise forces no-store whenever a grant
    would otherwise be issued (the guard header is stripped
    downstream, so the grant must not travel without it) --
    including a grant spelled as a still-valid Expires or a
    stale-while-revalidate window beside a non-grant
    Cache-Control (``must-revalidate`` + future Expires would
    otherwise let a downstream cache store the response until
    Expires with the guard header removed), and a heuristic
    grant invented from ``Last-Modified`` when no explicit
    ``max-age`` / still-valid Expires speaks.  The synthesised
    static grant is for status 200 only: a 201/204/206/3xx
    static response with no upstream Cache-Control gets
    no-store, never an invented public grant (an explicit
    upstream Cache-Control on those statuses still passes
    through unchanged).
    Otherwise: static 200 + GET/HEAD + no Set-Cookie + no
    Authorization -> short public cache with stale-if-error
    (browsers/CDNs may serve the stale copy across a handover
    blip instead of an error page); anything
    dynamic/personalised -> no-store.
    ``static_max_age`` must stay well below the platform
    idle-pause threshold, or a fully cached site could starve the
    duty machine of traffic and let it pause mid-shift; dynamic
    traffic passing through also prevents that.
    """
    if status >= 400:
        return "no-store"
    if _request_no_store_effective(req_headers):
        # Request no-store -- or a MALFORMED request
        # Cache-Control, judged strictest as no-store: no
        # cache on the path may store this exchange
        # (RFC 9111), so do not hand downstream caches a
        # public/max-age grant for it either.
        return "no-store"
    if _has_request_body(method, req_headers, b""):
        # GET/HEAD declaring a body (Content-Length /
        # Transfer-Encoding in the request headers): the
        # body-variant response gets no grant.
        return "no-store"
    if _has_underscore_guard_variant(resp_headers):
        # An underscore guard variant (Cache_Control,
        # Set_Cookie, Last_Modified, Content_Encoding,
        # Content_Type, Content_Range, ...) beside the
        # canonical fields judged below: the variant is
        # deleted before the visitor, so no grant may
        # travel that was computed without it -- and a
        # folding downstream stack must never read the
        # variant as the guard this entry rewrote.
        return "no-store"
    if _is_sse_response(resp_headers) \
            or _has_trailer_field(resp_headers) \
            or _has_trailer_field(req_headers) \
            or (status == 200 and _header(
                resp_headers, "content-range") is not None):
        # SSE is a live stream, never a cacheable
        # representation (normalised media-type essence,
        # parameters/case/duplicates included).  A Trailer
        # announcement (either direction, well-formed or
        # malformed) means guard fields may arrive after
        # the body, judged by nobody at header time.  A
        # 200 carrying Content-Range is a partial body
        # wearing a full-body status.  None of these may
        # travel with a grant or enter the cache.
        return "no-store"
    # Cache-Control is read from the hop-by-hop-STRIPPED headers:
    # a response that nominates Cache-Control in Connection
    # (``Connection: Cache-Control``) made that field hop-by-hop
    # for this connection only, so it must not resurrect as a
    # grant to the visitor/downstream caches.  Set-Cookie below
    # is deliberately read from the ORIGINAL headers (stricter):
    # a nominated Set-Cookie still marks the response
    # personalised and blocks the synthesised static grant.
    # Expires/Pragma are read stripped too: a nominated one is
    # this-hop-only and counts as absent.
    stripped = _strip_hop_by_hop(resp_headers)
    if _malformed_cache_control(stripped):
        # e.g. max-age=-5, max-age="300 (unterminated), or a
        # Cache-Control with no legal directive at all: never
        # pass it through (a browser may ignore the broken
        # directive and heuristically cache) and never
        # substitute the static default grant.
        return "no-store"
    if _malformed_age(stripped):
        # Malformed Age: ageing cannot be validated, so no
        # grant travels with it (and the caller strips the
        # Age field itself -- never passed through).
        return "no-store"
    expires_state, expires_cap = _expires_cap(
        stripped, time.time() if wall_now is None else wall_now)
    if expires_state == "anti" or _pragma_no_cache(stripped):
        # Expired/invalid Expires or Pragma: no-cache: the
        # origin said do-not-cache in the older spelling; a
        # max-age beside it must not resurrect the grant.
        return "no-store"
    # ALL Cache-Control fields, combined in order (RFC 9110 field
    # combination): returning only the first field would silently
    # drop directives carried in later fields (must-revalidate,
    # stale-if-error=0, ...).  The visitor gets one merged field.
    # A Cache-Control field that is empty after trimming
    # (spaces / commas only, no directive) counts as ABSENT,
    # never as a present-but-empty grant to pass through:
    # the visitor must not be handed an empty Cache-Control
    # header, and a clean static asset still gets the
    # synthesised grant below (Worker/nginx/Caddy forms
    # apply the same trim-empty rule).
    upstream_fields = [v.strip() for v in
                       _headers_all(stripped, "cache-control")
                       if v.strip(" \t,")]
    anti_grant = _anti_grant_headers(resp_headers)
    directives = parse_cache_control(stripped)
    if anti_grant and _header(stripped, "last-modified") is not None \
            and "max-age" not in directives \
            and expires_state != "ok":
        # Heuristic freshness: with no explicit max-age (and no
        # still-valid Expires), a downstream cache may invent a
        # freshness lifetime from Last-Modified (RFC 9111
        # heuristic, ~10% of the time since modification) --
        # even beside must-revalidate / stale-while-revalidate=0,
        # which do not stop it storing.  Beside a nominated
        # Set-Cookie/Vary (guard stripped downstream) or an
        # unkeyable Vary, that heuristic grant must not travel
        # either: no-store.  (s-maxage alone does not count as
        # explicit freshness here: a browser/private cache
        # ignores it and could still heuristic-cache.  A
        # nominated Last-Modified was stripped above and does
        # not trip this -- it never reaches downstream.)
        return "no-store"
    if anti_grant and expires_state == "ok":
        # A still-valid Expires IS a grant, whatever
        # Cache-Control says (or does not say): beside a
        # nominated Set-Cookie/Vary or unkeyable Vary it must
        # not travel without its guard header.  no-store
        # overrides the Expires downstream.
        return "no-store"
    if upstream_fields:
        if anti_grant and _cc_grants(directives):
            # Nominated Set-Cookie/Vary (stripped downstream)
            # or unkeyable Vary beside a public/max-age/SWR
            # grant: the grant must not travel without its
            # guard.
            return "no-store"
        return _cap_cache_control_fields(upstream_fields,
                                         expires_cap)
    req = {_norm_header_name(k)
           for k, _ in _header_items(req_headers)}
    clean_path = urlsplit(path).path.lower()
    if status == 200 and method in ("GET", "HEAD") \
            and clean_path.endswith(STATIC_EXTS) \
            and _header(resp_headers, "set-cookie") is None \
            and "authorization" not in req and "cookie" not in req:
        if anti_grant:
            # The synthesised static grant is a grant too:
            # nominated/unkeyable Vary forbids issuing it.
            return "no-store"
        grant = min(max(static_max_age, 0), MAX_DELTA_SECONDS)
        if expires_cap is not None:
            grant = min(grant, expires_cap)
        value = f"public, max-age={grant}"
        if stale_if_error > 0:
            value += ", stale-if-error=" \
                f"{min(stale_if_error, MAX_DELTA_SECONDS)}"
        return value
    return "no-store"


def _response_framing(method: str, status: int,
                      resp_headers) -> Optional[tuple]:
    """Validate upstream response framing.

    Returns ``(ok, content_length)``: ``ok`` False means the
    framing is ambiguous/conflicting and the WHOLE response must
    fail (retry / stale / degrade) -- never frame the visitor
    response with one of two conflicting lengths and truncate or
    overrun the body into the keepalive connection.
    ``content_length`` is the single validated length to frame
    the visitor response with, or None for chunked/close framing.

    Rules:
    * Content-Length must be unique in value: repeated fields
      (or a comma list) that disagree, or a malformed/negative
      value, are a conflict.  Identical repeats are unambiguous
      and dedupe to one.
    * Transfer-Encoding, when present, must be exactly
      ``chunked``; any other coding (gzip, ...) is hop-by-hop
      and dropping it while forwarding the coded body would
      corrupt the response, so it fails.  With chunked, an
      upstream Content-Length is IGNORED for visitor framing
      (RFC 9112: TE overrides CL) -- retaining it would frame
      the dechunked body with a length that may not match it.
    * HEAD / 304 keep their would-be Content-Length; 1xx / 204
      carry no body and no length.
    """
    if any("_" in str(k) and _norm_header_name(k)
           in FRAMING_HEADERS
           for k, _ in _header_items(resp_headers)):
        # Content_Length / Transfer_Encoding variant: the
        # transport framed the body by the canonical fields
        # (or close), a folding downstream stack could frame
        # it by the variant instead -- ambiguous framing,
        # whole response fails, never a truncated/overrun
        # body handed to the visitor keepalive connection.
        return (False, None)
    te_values = _headers_all(resp_headers, "transfer-encoding")
    codings = [c.strip().lower() for v in te_values
               for c in v.split(",") if c.strip()]
    cl_values = _headers_all(resp_headers, "content-length")
    lengths = []
    for value in cl_values:
        for part in value.split(","):
            parsed = _strict_nonneg_int(part)
            if parsed is None:
                return (False, None)
            lengths.append(parsed)
    if len(set(lengths)) > 1:
        return (False, None)
    content_length = lengths[0] if lengths else None
    if codings:
        if codings != ["chunked"]:
            return (False, None)
        return (True, None)          # chunked: drop upstream CL
    if 100 <= status < 200 or status == 204:
        return (True, None)
    return (True, content_length)


@dataclass
class ProxyResponse:
    status: int
    headers: HeaderList
    body: Iterable[bytes] = field(default_factory=list)

    def __post_init__(self):
        # Normalise dict / pairs from callers to the multi-value
        # representation so duplicates can never collapse here.
        if not isinstance(self.headers, HeaderList):
            self.headers = HeaderList(self.headers)

    def header(self, name: str) -> Optional[str]:
        return self.headers.get(name)

    def read_all(self) -> bytes:
        return b"".join(self.body)


class UpstreamError(Exception):
    """Transport failure.  ``sent`` = request may have reached the
    upstream (so non-idempotent requests must not be replayed).
    Body-stream failures are also raised as this type (sent=True)
    so the HTTP handler can close the visitor connection cleanly
    instead of leaking a traceback / half a chunked frame."""

    def __init__(self, message: str, *, sent: bool,
                 status: Optional[int] = None,
                 resp_headers=None):
        super().__init__(message)
        self.sent = sent
        # A malformed upstream response HEAD still proves a
        # write was processed when its status is 2xx/3xx:
        # the transport carries status/headers here so the
        # core can invalidate the written URI before failing
        # the response closed (never grant, never store).
        self.status = status
        self.resp_headers = resp_headers


# transport(target, method, path, headers, body)
#   -> (status, HeaderList of (name, value) pairs -- duplicates
#       such as multiple Set-Cookie preserved --, body iterable)
# Request headers may be a dict or pairs; response headers MUST
# be pairs (a dict is accepted for legacy transports but cannot
# carry duplicates, so new transports must return pairs).
Transport = Callable[[DutyTarget, str, str, object, bytes],
                     tuple]


def _read_final_response(conn, method: str):
    """Read response headers, skipping interim 1xx responses.

    http.client only skips 100 Continue; a 103 Early Hints (or
    102 Processing) would otherwise be returned as the FINAL
    response -- the visitor gets a bodyless 103 and the real
    response is discarded, misaligning any keepalive reuse.
    Interim responses (100-199 except 101 Switching Protocols,
    which IS final at this layer so the core can fail the
    attempt on it -- an unsolicited 101 is never served) have
    no body: skip their headers and read
    the next response head from the same buffered stream (the
    same HTTPResponse object, so bytes already buffered past the
    interim head are never lost).  Bounded: an upstream spewing
    endless 1xx heads fails instead of looping forever."""
    resp = http.client.HTTPResponse(conn.sock, method=method)
    for _ in range(16):
        resp.begin()
        # Malformed header lines fail the WHOLE response
        # closed.  http.client's email parser swallows a
        # no-colon line (and everything after it) into the
        # message payload and records a defect instead of
        # raising -- serving the surviving fields would hand
        # the visitor a response whose Cache-Control /
        # Set-Cookie / framing may be exactly the part that
        # was swallowed.  Any defect, illegal field name, or
        # control/obs-fold value is a malformed head: no
        # grant, no store, retry/stale/degrade (a write's
        # status/headers ride the exception so its URI is
        # still invalidated -- the write WAS processed).
        defects = getattr(resp.msg, "defects", None) or []
        pairs = resp.getheaders()
        if defects or _malformed_header_fields(pairs):
            exc = http.client.HTTPException(
                "malformed_response_headers")
            exc.status = resp.status
            exc.resp_headers = HeaderList(pairs)
            try:
                resp.close()    # release the buffered fp
            except Exception:
                pass
            raise exc
        if not (100 <= resp.status < 200) or resp.status == 101:
            return resp
        # Reset for the next head on the same fp.
        resp.headers = resp.msg = None
        resp.chunked = False
        resp.chunk_left = None
        resp.length = None
    raise http.client.HTTPException("too many interim responses")


class _UpstreamDeadline:
    """One TOTAL budget for connect + request send + response
    head + first body chunk, then per-read for the rest.

    A plain socket timeout is per-recv: an upstream drip-
    feeding one head byte just inside every timeout could pin
    a visitor slot (and a trial) indefinitely, and connect /
    head / first-chunk each getting a fresh full timeout
    triples the worst case.  So the transport arms the socket
    with the REMAINING total before every send/recv until the
    first body chunk (or clean EOF) is delivered; only then
    does the budget switch to ``read_timeout`` per body read,
    so a long SSE stream is not killed by the head budget --
    each later read merely has to make progress within
    ``read_timeout``.  (DNS resolution and the TLS handshake
    inside ``connect()`` still run under the connect timeout
    per operation -- stdlib offers no remaining-time hook
    there; the total is re-checked the moment connect
    returns, and nothing has been sent if it has expired.)
    """

    def __init__(self, total: float, per_read: float):
        self._deadline = time.monotonic() + total
        self._per_read = per_read
        self.first_chunk_done = False

    def remaining(self) -> float:
        return self._deadline - time.monotonic()

    def arm(self, sock, cap: Optional[float] = None) -> float:
        """Set ``sock``'s timeout to the remaining total (or
        the per-read budget once the first chunk landed),
        capped at ``cap`` when given; raise TimeoutError if
        the total is already spent."""
        if self.first_chunk_done:
            timeout = self._per_read
        else:
            timeout = self.remaining()
            if timeout <= 0:
                raise TimeoutError("upstream total deadline")
        if cap is not None:
            timeout = min(timeout, cap)
        sock.settimeout(timeout)
        return timeout

    def mark_first_chunk(self) -> None:
        self.first_chunk_done = True


class _DeadlineRaw(io.RawIOBase):
    """Raw reader re-arming the socket timeout to the
    remaining total before EVERY recv, so drip-fed response
    head / chunk-size lines cannot reset the total deadline
    the way a fixed per-recv socket timeout would."""

    def __init__(self, sock, deadline: _UpstreamDeadline):
        self._sock = sock
        self._deadline = deadline

    def readable(self) -> bool:
        return True

    def readinto(self, buffer) -> int:
        self._deadline.arm(self._sock)
        data = self._sock.recv(len(buffer))
        buffer[:len(data)] = data
        return len(data)

    def close(self) -> None:
        # The connection owns the socket (conn.close()); the
        # buffered reader closing must not close it early --
        # _Chunks.close() closes both, in order.
        super().close()


class _DeadlineSocket:
    """Socket wrapper: deadline-armed send/recv/makefile.

    ``http.client`` only needs ``makefile('rb')`` (response
    parsing), ``sendall`` (request send) and ``close``;
    everything else delegates to the real socket."""

    def __init__(self, sock, deadline: _UpstreamDeadline):
        self._sock = sock
        self._deadline = deadline

    def makefile(self, mode="rb", buffering=None, **kwargs):
        if "r" not in mode or "b" not in mode:
            raise ValueError("only binary read makefile supported")
        return io.BufferedReader(
            _DeadlineRaw(self._sock, self._deadline))

    def sendall(self, data, flags=0) -> None:
        # Own loop (not sock.sendall): re-arm the remaining
        # total before every send, so a peer trickle-reading
        # the request body cannot stretch the total either.
        view = memoryview(data)
        while view:
            self._deadline.arm(self._sock)
            sent = self._sock.send(view, flags)
            if sent <= 0:
                raise ConnectionError("upstream send failed")
            view = view[sent:]

    def recv(self, bufsize, flags=0):
        self._deadline.arm(self._sock)
        return self._sock.recv(bufsize, flags)

    def close(self) -> None:
        self._sock.close()

    def __getattr__(self, name):
        return getattr(self._sock, name)


def http_transport(*, connect_timeout: float = 5.0,
                   read_timeout: float = 60.0) -> Transport:
    """Default transport: one http.client connection per attempt,
    to the duty target only, ``Connection: close`` so no keepalive
    pool can pin later traffic to a duty that has since handed
    over (draining = in-flight requests finish, then the socket
    closes gracefully after the body is read).  Redirects are
    passed through, never followed (following one could land on a
    resting machine).

    ``read_timeout`` is ONE total budget for connect (also
    capped by ``connect_timeout``) + request send + response
    head + first body chunk: the socket timeout is re-armed
    to the remaining total before every send/recv, so a
    drip-feeding upstream cannot stretch it.  After the first
    chunk, ``read_timeout`` becomes the per-read body timeout
    (SSE / long-polling: raise it, CLI
    ``--upstream-read-timeout``, above the heartbeat interval;
    the proxy buffers the first body chunk before sending
    visitor headers, so an SSE stream with no early event
    must also produce that event inside the total budget).
    """
    connect_timeout = _validate_positive_seconds(
        connect_timeout, "connect_timeout",
        MAX_UPSTREAM_CONNECT_TIMEOUT)
    read_timeout = _validate_positive_seconds(
        read_timeout, "read_timeout",
        MAX_UPSTREAM_READ_TIMEOUT)

    def _send(target: DutyTarget, method: str, path: str,
              headers, body: bytes):
        # Every failure leaves as UpstreamError -- including a
        # malformed target URL (invalid port raises ValueError
        # from urlsplit().port, bad IDNA raises UnicodeError):
        # nothing was sent yet, so sent=False and the core may
        # retry / serve stale / degrade instead of the exception
        # penetrating the visitor handler.
        try:
            parts = urlsplit(target.base_url)
            hostname, port = parts.hostname, parts.port
            if not hostname or (port is not None
                                and not 1 <= port <= 65535):
                raise ValueError("invalid base_url")
            prefix = parts.path.rstrip("/")
            conn_cls = http.client.HTTPSConnection \
                if parts.scheme == "https" \
                else http.client.HTTPConnection
            # The total budget starts NOW and covers connect:
            # connect gets min(connect_timeout, remaining).
            deadline = _UpstreamDeadline(read_timeout, read_timeout)
            kwargs = {"timeout": min(connect_timeout,
                                     max(0.001, deadline.remaining()))}
            if parts.scheme == "https":
                kwargs["context"] = ssl.create_default_context()
            conn = conn_cls(hostname, port, **kwargs)
        except Exception as exc:
            raise UpstreamError(type(exc).__name__,
                                sent=False) from exc
        try:
            conn.connect()          # failure here: nothing was sent
            if deadline.remaining() <= 0:
                # Connect (DNS/TLS included) ate the whole
                # total: nothing was sent, so a write may
                # still be retried by the core.
                raise TimeoutError("upstream total deadline")
        except Exception as exc:
            conn.close()
            raise UpstreamError(type(exc).__name__, sent=False) from exc
        if conn.sock is not None:
            # From here every send/recv re-arms the socket to
            # the remaining total (head + first chunk), then
            # to the per-read budget (rest of the body).
            conn.sock = _DeadlineSocket(conn.sock, deadline)
        try:
            # Asterisk-form (OPTIONS * only, validated by
            # the core) is sent as-is, never glued onto the
            # base-url prefix.
            conn.putrequest(
                method, "*" if path == "*" else prefix + path,
                skip_accept_encoding=True)
            # Never forward hop-by-hop fields, including any the
            # incoming Connection header nominates (the core
            # already strips them; this keeps the transport safe
            # when used on its own).
            drop = {"connection", "proxy-connection",
                    "content-length", "transfer-encoding", "host",
                    # Expect was consumed by this entry; the
                    # buffered body is sent immediately.
                    "expect"} \
                | _connection_tokens(headers)
            for k, v in _header_items(headers):
                if _norm_header_name(k) in drop \
                        or _is_underscore_guard_variant(k):
                    continue
                conn.putheader(k, v)
            conn.putheader("Connection", "close")
            if body or method in ("POST", "PUT", "PATCH"):
                conn.putheader("Content-Length", str(len(body)))
            conn.endheaders(body or None)
            resp = _read_final_response(conn, method)
        except Exception as exc:
            conn.close()
            raise UpstreamError(
                type(exc).__name__, sent=True,
                status=getattr(exc, "status", None),
                resp_headers=getattr(
                    exc, "resp_headers", None)) from exc
        # getheaders() is already an ordered pair list; keep it
        # that way -- collapsing to a dict would drop all but one
        # Set-Cookie (and any other repeated field).
        resp_headers = HeaderList(resp.getheaders())

        class _Chunks:
            """Body stream whose close() ALWAYS closes the
            upstream connection -- including when discarded
            before the first read (framing conflict / retry
            status), where closing an unstarted generator would
            never run its finally block and would leak the
            socket until GC."""

            def __init__(self):
                self._closed = False

            def __iter__(self):
                return self

            def __next__(self):
                if self._closed:
                    raise StopIteration
                try:
                    # read1: at most one underlying read, so a
                    # small first chunk / SSE event is delivered
                    # as soon as it arrives instead of being held
                    # until 64 KiB accumulate or the stream ends
                    # (resp.read(65536) on a buffered socket waits
                    # to fill the request).
                    chunk = resp.read1(65536)
                except Exception as exc:
                    self.close()
                    raise UpstreamError(type(exc).__name__,
                                        sent=True) from exc
                if not chunk:
                    # http.client returns b"" (not an error) when
                    # a Content-Length body is truncated by an
                    # early close; resp.length still holds the
                    # undelivered remainder.  That is a body
                    # failure, not a clean EOF -- surface it so
                    # first-chunk retry/fallback and mid-body
                    # clean close can happen.
                    incomplete = bool(resp.length)
                    deadline.mark_first_chunk()
                    self.close()
                    if incomplete:
                        raise UpstreamError("IncompleteRead",
                                            sent=True)
                    raise StopIteration
                # First real chunk inside the total budget:
                # later body reads are per-read (SSE-safe).
                deadline.mark_first_chunk()
                return chunk

            def close(self):
                if not self._closed:
                    self._closed = True
                    try:
                        resp.close()   # closes the buffered fp
                    except Exception:
                        pass
                    conn.close()

        return resp.status, resp_headers, _Chunks()

    return _send


# -- shared cache-key / invalidation-URI normalisation ----------
# The cache key and the write-invalidation URI MUST be derived
# by the same normalisation, or equivalent spellings split:
# a copy stored under one spelling survives a write that
# invalidates another.  Equivalent here means:
# * percent-encoded UNRESERVED characters decode
#   (``/%61pp.css?x=%7e`` == ``/app.css?x=~``; RFC 3986
#   unreserved = ALPHA / DIGIT / "-" / "." / "_" / "~");
#   reserved encodings stay encoded, hex upper-cased
#   (``%2f`` == ``%2F``, never a literal ``/``);
# * dot PIECES resolved piece-aware and repeated literal
#   slashes collapsed in the path (``/a/../app.css`` ==
#   ``/app.css``, ``/a//b.css`` == ``/a/b.css``,
#   percent-encoded dots ``%2e%2e`` included -- unreserved
#   decoding runs first): a visitor target carrying a dot
#   piece is refused outright (``_valid_request_target``),
#   so on the key side this only ever sees legal spellings;
#   on the invalidation side a same-host Location /
#   Content-Location may still spell the written resource
#   with a dot piece hidden by ``;params`` or an encoded
#   separator (``/a/..;x/app.css``, ``/a;b%2f../app.css``,
#   ``/a%2f../app.css``, ``/a\\..\\app.css``), and it must
#   land on the stored copy's key or the pre-write copy
#   keeps serving fresh/stale.  Resolution is piece-aware
#   in the shared order (encoded separator split first,
#   then each piece's own params) but conservative about
#   everything else: surviving pieces keep their original
#   ENCODED separator spelling, so ``/a%2fb.css`` and
#   ``/a%5cb.css`` still key apart from ``/a/b.css`` --
#   while a LITERAL backslash in the path folds to ``/``
#   (``/a\b.css`` == ``/a/b.css``: URL parsers and some
#   upstream stacks read it as a path separator, the
#   generated Worker already folds it via URL parsing, and
#   a Location spelled that way must invalidate the stored
#   copy; a backslash in the QUERY is data and stays, as
#   does ``%5C``) -- and a near miss like
#   ``/a;..%2fb.css`` (dot inside its own piece's params)
#   is preserved verbatim, never resolved;
# * host lower-cased, ONE trailing root dot stripped,
#   IPv6 literals compressed (``[0:0::1]`` == ``[::1]``),
#   (``www.example.com.`` == ``www.example.com``), userinfo
#   stripped (``user:pass@www.example.com`` -- a Location
#   naming it is same-host, not cross-origin), and the
#   default ports 80/443 dropped whichever scheme spelled
#   them, so an ``http://`` Location on the same host
#   invalidates the ``https://`` copy and vice versa.
_UNRESERVED = frozenset(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
    "0123456789-._~")
_PERCENT_RE = re.compile(r"%([0-9a-fA-F]{2})")


def _normalize_percent(text: str) -> str:
    def _repl(match):
        char = chr(int(match.group(1), 16))
        if char in _UNRESERVED:
            return char
        return "%" + match.group(1).upper()
    return _PERCENT_RE.sub(_repl, text)


# Piece separators inside one literal segment, after
# percent normalisation (reserved hex upper-cased, so
# only "%2F"/"%5C" spellings remain) plus a literal
# backslash (a Location may carry one; a visitor target
# may not -- some stacks fold it to "/").
_PIECE_SEP_RE = re.compile(r"%2F|%5C|\\")


def _normalize_uri(path) -> str:
    """Path+query normalised for cache key / invalidation.

    Fragment dropped (never part of a cache key; a Location
    fragment names a place inside the resource -- a request
    TARGET carrying one is refused earlier, in handle()),
    a bare trailing ``?`` (empty query) dropped, empty path
    read as ``/``, literal spaces percent-encoded (a
    Location may carry one; a request target cannot),
    unreserved percent-encodings decoded, then dot pieces
    resolved piece-aware and repeated literal slashes
    collapsed in the PATH part only (query slashes/dots
    are data).  ``/a/../app.css``, ``/%2e%2e/app.css``,
    ``/a/..;x/app.css``, ``/a;b%2f../app.css``,
    ``/a%2f../app.css`` and ``//app.css`` all key as
    ``/app.css`` -- the resource a params/separator/dot
    resolving upstream serves for those spellings, which
    is what a Location naming one must invalidate.
    Surviving pieces keep their ENCODED separator spelling
    (``/a%2fb.css`` / ``/a%5cb.css`` != ``/a/b.css``,
    ``/a;..%2fb.css`` verbatim), but a literal backslash
    in the PATH folds to ``/`` (``/a\\b.css`` ==
    ``/a/b.css``, repeated/mixed backslash/slash runs
    collapse like ``//``; a query backslash is data and
    is preserved): only the dot piece itself is resolved
    away, a ``..`` piece pops the last non-empty piece
    (``/a%2fb/..;x/app.css`` -> ``/a/app.css``).  An
    empty piece a resolved dot piece strands folds
    with the literal slash after it instead of
    re-joining into ``//`` (``/.%2f/app.css`` ->
    ``/app.css``, ``/a/%2f./b.css`` -> ``/a/b.css``,
    ``/a/..%2f/b.css`` -> ``/b.css``), so the result
    is idempotent; encoded separators keep their
    spelling (``/%2f/app.css``, ``/a/%2f/b.css``)."""
    text = str(path or "/").split("#", 1)[0].replace(" ", "%20")
    if text.endswith("?"):
        text = text[:-1]
    if not text:
        text = "/"
    elif text.startswith("?"):
        text = "/" + text
    text = _normalize_percent(text)
    path_part, sep, query = text.partition("?")
    if not path_part.startswith("/"):
        path_part = "/" + path_part
    # (separator-before, piece) entries.  A literal segment
    # is split into pieces on encoded separators /
    # backslash; the first piece's separator is the
    # literal "/" that opened the segment, later pieces
    # keep the separator that preceded them.  An empty
    # literal segment (``//``, leading/trailing slash) is
    # dropped -- repeated literal slashes collapse -- but
    # an empty PIECE inside a non-empty segment is kept,
    # so ``/%2F`` and ``/a%2F%2Fb`` keep their spelling.
    pieces = []
    for segment in path_part.split("/"):
        pos = 0
        sep_before = "/"
        for match in _PIECE_SEP_RE.finditer(segment):
            pieces.append((sep_before,
                           segment[pos:match.start()],
                           segment == ""))
            sep_before = match.group(0)
            pos = match.end()
        pieces.append((sep_before, segment[pos:],
                       segment == ""))
    trailing_slash = path_part.endswith("/") or (
        bool(pieces)
        and _piece_dot_kind(pieces[-1][1]) is not None)
    stack = []
    for sep_before, piece, segment_empty in pieces:
        kind = _piece_dot_kind(piece)
        if kind == ".":
            continue            # dot piece: resolved away
        if kind == "..":
            # Pop the last non-empty piece (and any empty
            # pieces after it), then strip empty pieces
            # left trailing -- the separator run that led
            # to the popped piece collapses with it
            # ("/a%2F%2Fb/..;x/app.css" -> "/a/app.css").
            for i in range(len(stack) - 1, -1, -1):
                if stack[i][1]:
                    del stack[i:]
                    break
            else:
                stack.clear()
            while stack and not stack[-1][1]:
                stack.pop()
            continue
        if segment_empty:
            continue            # collapses literal //
        stack.append((sep_before, piece))
    # The first surviving piece always opens with "/"
    # ("/a%2F..%2Fapp.css" -> "/app.css", never
    # "%2Fapp.css"); later pieces keep their separator.
    # A residual empty piece left by a resolved dot piece
    # (the empty first piece of "/%2F." / ".%2F" segments,
    # or one a ".." pop stranded) must not re-join into a
    # literal "//": "/.%2F/app.css" and "/a/%2F./b.css"
    # key as "/app.css" / "/a/b.css", not "//app.css" /
    # "/a//b.css" -- the "//" spelling re-normalises to
    # the folded one, so keeping it split the key from
    # the stored copy (non-idempotent) and a Location
    # spelled that way missed invalidation.  Fold only a
    # literal "/" separator that would double the slash
    # already emitted; an encoded separator ("%2F"/"%5C")
    # never equals "/", so its spelling is preserved
    # verbatim ("/%2F/app.css", "/a/%2F/b.css",
    # "/a%2F/b.css", "/a%5Cb.css" stay distinct keys).  A
    # literal backslash separator folds to "/" FIRST
    # (path only -- the query is rejoined untouched below),
    # then the same "//" fold collapses repeated/mixed
    # backslash/slash runs to one "/" instead of a
    # non-idempotent "//".
    resolved = ""
    for i, (sep_before, piece) in enumerate(stack):
        sep_piece = "/" if i == 0 else sep_before
        if sep_piece == "\\":
            sep_piece = "/"     # literal backslash: path sep
        if sep_piece == "/" and resolved.endswith("/"):
            sep_piece = ""      # fold literal //
        resolved += sep_piece + piece
    resolved = resolved or "/"
    if trailing_slash and not resolved.endswith("/"):
        resolved += "/"
    return resolved + (sep + query if sep else "")


def _normalize_hostport(host) -> str:
    """Host[:port] normalised (see block comment above).

    IPv6 literals are compressed via ipaddress, so
    ``[0:0:0:0:0:0:0:1]``, ``[::1]`` and a bare ``::1``
    Host spelling share one key/invalidation host; a zone
    id (``%25eth0`` in a URI, ``%eth0`` in a Host) is kept
    as part of the identity."""
    host = str(host or "").strip().lower()
    if "@" in host:                    # userinfo: not the host
        host = host.rpartition("@")[2]
    port = None
    if host.startswith("["):           # IPv6 literal
        end = host.find("]")
        if end == -1:
            return host
        name, rest = host[:end + 1], host[end + 1:]
        if rest.startswith(":"):
            port = rest[1:]
            if _strict_nonneg_int(port) is None:
                return host
        elif rest:
            return host
        name = name[1:-1]
    else:
        name, sep, maybe_port = host.rpartition(":")
        if not sep or ":" in name:
            # No port, or a bare (unbracketed) IPv6 literal.
            name, port = host, None
        else:
            port = maybe_port
    # IPv6 (bracketed above, or bare): compress.  A zone id
    # rides after "%" ("%25" in URI form).
    zone = ""
    addr_text = name
    if "%" in name:
        addr_text, _, zone = name.partition("%")
        if zone.startswith("25"):
            zone = zone[2:]
    try:
        addr = ipaddress.IPv6Address(addr_text)
    except ValueError:
        addr = None
    if addr is not None:
        name = "[" + addr.compressed \
            + ("%" + zone if zone else "") + "]"
    elif name.endswith(".") and len(name) > 1:
        name = name[:-1]               # one root dot
    if port is None or port == "":
        return name
    parsed_port = _strict_nonneg_int(port)
    if parsed_port is not None:
        if parsed_port in (80, 443):
            return name
        return f"{name}:{parsed_port}"
    return f"{name}:{port}"


def _fold_location_backslashes(candidate: str) -> str:
    """WHATWG-URL backslash folding for a Location candidate,
    aligned with the generated Worker's ``new URL(candidate,
    url)``: for special schemes (http/https) a backslash is
    a path/authority separator, so ``\\host\\app.css``,
    ``/\\host/app.css``, ``https:\\\\host\\app.css``,
    ``..\\app.css`` and ``a\\b.css`` all resolve against the
    authority/path exactly as the Worker resolves them.
    Python's urljoin treats a backslash as ordinary path
    data, so without this fold a relative/authority
    backslash Location invalidated a different URI in the
    core than in the Worker (or missed the stored copy).
    Only the part BEFORE any ``?``/``#`` folds: a backslash
    in the query/fragment is data, preserved verbatim
    (``/app.css?x=\\y`` keys with its query backslash, same
    as the Worker)."""
    cut = len(candidate)
    for mark in ("?", "#"):
        at = candidate.find(mark)
        if at != -1:
            cut = min(cut, at)
    return candidate[:cut].replace("\\", "/") + candidate[cut:]


@dataclass
class _CacheEntry:
    status: int
    headers: HeaderList
    body: bytes
    stored_at: float          # monotonic, when HEADERS arrived
    fresh_until: float        # monotonic, shared-cache freshness
    stale_until: Optional[float] = None   # monotonic; None = never stale
    initial_age: float = 0.0  # Age/Date apparent age at store time
    stale_window: float = 0.0  # effective stale-if-error seconds
    must_revalidate: bool = False
    # Browser (private-cache) freshness, from max-age/Expires
    # only -- s-maxage is a SHARED-cache directive and must
    # never be re-issued to a browser as max-age.
    browser_fresh_until: float = 0.0


class EntryProxy:
    """Proxy core.  ``target_source(force)`` returns the serving
    DutyTarget or None; it is consulted per attempt so a handover
    landing mid-retry is picked up.  ``pending_source(force)`` /
    ``promote(target)`` wire the ready-gating trial (see module
    docstring); without them the proxy simply serves ``current``.
    No other backend is ever contacted -- there is deliberately no
    failover list, and no timer/probe thread exists in this class:
    every upstream connection is a real visitor request to the
    serving duty, or a throttled trial of the keeper-named pending
    duty using a real visitor GET/HEAD."""

    def __init__(self, target_source: Callable[[bool], Optional[DutyTarget]],
                 transport: Optional[Transport] = None, *,
                 pending_source: Optional[Callable[[bool],
                                                   Optional[DutyTarget]]] = None,
                 promote: Optional[Callable[[DutyTarget], bool]] = None,
                 retries: int = 2, retry_delay: float = 0.3,
                 static_max_age: int = 300,
                 stale_if_error: int = DEFAULT_STALE_IF_ERROR,
                 cache_max_entries: int = 128,
                 cache_entry_max_bytes: int = 1024 * 1024,
                 cache_total_max_bytes: int = 16 * 1024 * 1024,
                 trial_interval: float = 1.0,
                 forwarded_proto: str = "http",
                 sleep: Callable[[float], None] = time.sleep,
                 clock: Callable[[], float] = time.monotonic,
                 wall_clock: Callable[[], float] = time.time):
        retries = _validate_int_range(
            retries, "retries", 0, MAX_RETRIES)
        retry_delay = _validate_seconds_range(
            retry_delay, "retry_delay",
            MAX_RETRY_DELAY_SECONDS, allow_zero=True)
        static_max_age = _validate_int_range(
            static_max_age, "static_max_age", 0,
            MAX_STATIC_MAX_AGE_SECONDS)
        stale_if_error = _validate_int_range(
            stale_if_error, "stale_if_error", 0,
            MAX_STALE_IF_ERROR_SECONDS)
        cache_max_entries = _validate_int_range(
            cache_max_entries, "cache_max_entries", 0,
            MAX_CACHE_ENTRIES)
        cache_entry_max_bytes = _validate_int_range(
            cache_entry_max_bytes, "cache_entry_max_bytes", 0,
            MAX_CACHE_ENTRY_BYTES)
        cache_total_max_bytes = _validate_int_range(
            cache_total_max_bytes, "cache_total_max_bytes", 0,
            MAX_CACHE_TOTAL_BYTES)
        trial_interval = _validate_seconds_range(
            trial_interval, "trial_interval",
            MAX_TRIAL_INTERVAL_SECONDS)
        # Scheme THIS entry itself serves visitors on, stamped
        # into X-Forwarded-Proto.  Default "http": the core
        # server is plain HTTP, so claiming "https" by default
        # would lie to the app (secure-cookie / redirect
        # decisions) whenever no TLS terminator sits in front.
        # Behind a TLS terminator the operator opts in
        # explicitly (CLI --forwarded-proto https).  Never
        # taken from the visitor's own header.
        if forwarded_proto not in ("http", "https"):
            raise ValueError(
                "forwarded_proto must be 'http' or 'https', "
                f"got {forwarded_proto!r}")
        self.forwarded_proto = forwarded_proto
        self.target_source = target_source
        self.pending_source = pending_source
        self.promote = promote
        self.transport = transport or http_transport()
        self.retries = retries
        self.retry_delay = retry_delay
        self.static_max_age = static_max_age
        self.stale_if_error = stale_if_error
        self.cache_max_entries = cache_max_entries
        self.cache_entry_max_bytes = cache_entry_max_bytes
        self.cache_total_max_bytes = cache_total_max_bytes
        self.trial_interval = trial_interval
        self.sleep = sleep
        self.clock = clock
        self.wall_clock = wall_clock   # for Age/Date apparent age
        self._lock = threading.Lock()
        self._cache: "OrderedDict[tuple, _CacheEntry]" = OrderedDict()
        self._cache_bytes = 0
        # Per-URI invalidation generation (normalised
        # (host, path) -> int), bumped by every successful
        # unsafe-method response for that URI.  A GET captures
        # (epoch, generation) before it contacts upstream; if
        # a write invalidates the URI while that GET is in
        # flight, the generation has moved and the in-flight
        # (pre-write) response must not re-enter the cache
        # when its body finally completes.  Bounded: oldest
        # generations are dropped past the cap -- and every
        # such eviction bumps the GLOBAL epoch, which is part
        # of the capture.  Without the epoch, a GET that
        # captured generation 0, raced a write (generation 1)
        # and then thousands of unrelated invalidations that
        # evicted the entry back to absent==0 would match
        # again and re-store its pre-write copy.  With it,
        # any eviction conservatively refuses every capture
        # from before the eviction (a fresh capture after it
        # stores normally).
        self._cache_gen: "OrderedDict[tuple, int]" = OrderedDict()
        self._cache_gen_epoch = 0
        self._inflight: dict = {}       # duty -> in-flight count
        self._draining: set = set()     # duties handed over, draining
        self._serving_duty: Optional[str] = None
        self._last_trial_at = float("-inf")
        self._last_trial_key: Optional[tuple] = None

    # -- observability (local only; never exposed to visitors) ----
    def inflight(self) -> dict:
        with self._lock:
            return dict(self._inflight)

    def draining(self) -> list:
        with self._lock:
            return sorted(d for d in self._draining
                          if self._inflight.get(d, 0) > 0)

    def _note_serving(self, duty: Optional[str]) -> None:
        """Track cutovers so the old duty is marked draining."""
        if duty is None:
            return
        with self._lock:
            if self._serving_duty is not None \
                    and duty != self._serving_duty:
                self._draining.add(self._serving_duty)
            self._draining.discard(duty)
            self._serving_duty = duty

    def _inflight_delta(self, duty: str, delta: int) -> None:
        with self._lock:
            count = self._inflight.get(duty, 0) + delta
            if count <= 0:
                self._inflight.pop(duty, None)
                self._draining.discard(duty)   # drain complete
            else:
                self._inflight[duty] = count

    # -- static cache / stale-if-error -----------------------------
    def _cache_key(self, path: str, headers) -> Optional[tuple]:
        if _has_underscore_guard_variant(headers):
            # Cache_Control / Accept_Encoding / ... variant:
            # never looked up, never stored, never stale --
            # the variant is deleted before forwarding, so
            # the upstream variant served is not the one a
            # bodyless canonical key would describe.
            return None
        req = {_norm_header_name(k)
               for k, _ in _header_items(headers)}
        if "cookie" in req or "authorization" in req \
                or "range" in req or "trailer" in req:
            # Range: not the bodyless full copy the key
            # describes.  Trailer: guard fields may arrive
            # after the request body, judged by nobody.
            return None
        hosts = _headers_all(headers, "host")
        if len(hosts) > 1:
            # Duplicate Host is ambiguous (which vhost did the
            # upstream serve?): never key it, so a variant
            # fetched under a duplicated Host can neither enter
            # the cache nor be served from it (variant
            # poisoning across vhosts).
            return None
        # ALL Accept-Encoding fields merged (field combination),
        # then normalised: case, spacing around commas / ";"
        # parameters / "=", and exact duplicate codings do not
        # split one variant into several keys -- while reading
        # only the FIRST field would key a "gzip" + "br"
        # two-field request as plain "gzip" and serve its
        # variant to a gzip-only visitor.  Token order is kept
        # (preference order may matter upstream).
        codings: list = []
        for field in _headers_all(headers, "accept-encoding"):
            for token in field.split(","):
                token = re.sub(r"\s*;\s*", ";",
                               token.strip().lower())
                token = re.sub(r"\s*=\s*", "=", token)
                token = re.sub(r"\s+", " ", token)
                if token and token not in codings:
                    codings.append(token)
        # Host + URI normalised by the SAME helpers the
        # write-invalidation path uses (trailing root dot /
        # userinfo / default port on the host, unreserved
        # percent-decoding on the URI), so equivalent
        # spellings share one entry and one invalidation.
        return ((_normalize_hostport(hosts[0]) if hosts else ""),
                _normalize_uri(path), ",".join(codings))

    def _cache_lookup(self, key: Optional[tuple]) -> Optional[_CacheEntry]:
        if key is None or self.cache_max_entries <= 0:
            return None
        with self._lock:
            entry = self._cache.get(key)
            if entry is not None:
                self._cache.move_to_end(key)
            return entry

    @staticmethod
    def _norm_hostport(host: str) -> str:
        """Host[:port] normalised for same-origin comparison
        and the cache key alike (see ``_normalize_hostport``):
        lower-cased, userinfo and one trailing root dot
        stripped, default ports (80/443) dropped whichever
        scheme spelled them, so ``Example.com.:443``, a
        Location naming ``user@example.com`` and an
        ``http://example.com`` Location are all the same
        host here."""
        return _normalize_hostport(host)

    def _cache_uri(self, key: tuple) -> tuple:
        return (_normalize_hostport(key[0]),
                _normalize_uri(key[1]))

    def _cache_generation(self, key: Optional[tuple]
                          ) -> Optional[tuple]:
        """Current (epoch, generation) capture for a cache
        key's URI (all Accept-Encoding variants share one),
        or None for an unkeyable request.  The epoch moves
        whenever a generation entry is evicted past the cap,
        so a capture from before an eviction can never match
        again by the entry falling back to absent==0."""
        if key is None:
            return None
        with self._lock:
            return (self._cache_gen_epoch,
                    self._cache_gen.get(self._cache_uri(key), 0))

    def _invalidate_cache_uris(self, uris) -> None:
        """Drop every cached variant of each (host, path) URI
        and bump its invalidation generation, so an in-flight
        pre-write GET completing afterwards cannot store its
        now-stale copy back (generation captured at request
        start no longer matches at store time)."""
        with self._lock:
            for uri in uris:
                # Normalise defensively: callers pass the
                # shared-normalised form, but a raw spelling
                # must still land on the same entry.
                uri = (_normalize_hostport(uri[0]),
                       _normalize_uri(uri[1]))
                gen = self._cache_gen.get(uri, 0) + 1
                self._cache_gen[uri] = gen
                self._cache_gen.move_to_end(uri)
                while len(self._cache_gen) > 4096:
                    self._cache_gen.popitem(last=False)
                    # Eviction bumps the global epoch (part
                    # of every capture): a pre-eviction
                    # capture must not match again when the
                    # evicted generation reads absent==0.
                    self._cache_gen_epoch += 1
                for key in [k for k in self._cache
                            if self._cache_uri(k) == uri]:
                    self._cache_bytes -= len(
                        self._cache.pop(key).body)

    def _invalidate_for_write(self, method: str, path: str,
                              req_headers, status: int,
                              resp_headers) -> None:
        """RFC 9111 section 4.4 invalidation: a non-error
        (2xx/3xx) response to an unsafe method invalidates
        the target URI and any same-origin Location /
        Content-Location URIs -- all Accept-Encoding
        variants, fresh and stale copies alike.  Without
        this, a POST that updates /app.css (or creates the
        resource its Location names) would leave the entry
        serving the pre-write copy fresh, and stale-if-error
        would resurrect it across a later blip.  Safe methods
        (GET/HEAD/OPTIONS/TRACE) and error responses
        invalidate nothing.

        Host/URI go through the SAME normalisation as the
        cache key (``_normalize_hostport`` / ``_normalize_uri``):
        a Location naming ``http://user@www.example.com./%6coc.css``
        invalidates the copy stored for
        ``https://www.example.com/loc.css`` (same host across
        scheme, userinfo and trailing root dot stripped,
        unreserved percent-decoding).  Multiple Location /
        Content-Location values are split: repeated fields are
        read field by field, and a comma-combined field (an
        intermediary may combine them) is split on commas --
        the whole value is ALSO invalidated as one URI, so a
        single Location whose path legitimately contains a
        comma still lands, at the cost of possibly dropping
        an extra cached URI (invalidation only ever drops).
        Backslashes fold to ``/`` before resolution (the
        generated Worker's WHATWG URL parsing does the same
        for relative/authority spellings; query/fragment
        backslashes are data and stay)."""
        if method in ("GET", "HEAD", "OPTIONS", "TRACE"):
            return
        if not 200 <= status < 400:
            return
        hosts = _headers_all(req_headers, "host")
        host = _normalize_hostport(hosts[0]) if hosts else ""
        uris = {(host, _normalize_uri(path))}
        base = "https://%s%s" % (
            host or "entry.invalid",
            path if path.startswith("/") else "/" + path)
        for name in ("location", "content-location"):
            for value in _headers_all(resp_headers, name):
                candidates = [value.strip()]
                if "," in value:
                    candidates += [piece.strip() for piece
                                   in value.split(",")]
                for candidate in dict.fromkeys(candidates):
                    if not candidate:
                        continue
                    try:
                        parts = urlsplit(urljoin(
                            base,
                            _fold_location_backslashes(candidate)))
                    except ValueError:
                        continue
                    if parts.scheme not in ("http", "https"):
                        continue
                    if _normalize_hostport(parts.netloc) != host:
                        continue  # cross-host: not ours
                    uri_path = parts.path or "/"
                    if parts.query:
                        uri_path += "?" + parts.query
                    uris.add((host, _normalize_uri(uri_path)))
        self._invalidate_cache_uris(uris)

    def _cache_store(self, key: tuple, entry: _CacheEntry,
                     generation: Optional[tuple] = None) -> bool:
        """Store a completed response, unless it is already
        superseded.  Two guards, both under the lock:

        * Generation: a write invalidated this URI while the
          GET was in flight (captured (epoch, generation)
          moved -- including an epoch bump from a generation
          eviction) -- the pre-write copy must not re-enter.
        * Concurrency: an existing entry with a NEWER
          stored_at (headers arrived later) or a newer
          effective origin time (stored_at - initial_age,
          i.e. when the origin actually generated it after
          Age/Date deduction) wins.  A slow old response
          completing after a newer one was stored -- or an
          aged upstream-cache copy arriving after a fresh
          origin copy -- must not overwrite it and resurrect
          the older body/freshness."""
        if self.cache_max_entries <= 0 \
                or len(entry.body) > self.cache_entry_max_bytes:
            return False
        with self._lock:
            if generation is not None and generation != (
                    self._cache_gen_epoch,
                    self._cache_gen.get(self._cache_uri(key), 0)):
                return False
            old = self._cache.get(key)
            if old is not None and (
                    old.stored_at > entry.stored_at
                    or old.stored_at - old.initial_age
                    > entry.stored_at - entry.initial_age):
                self._cache.move_to_end(key)
                return False
            old = self._cache.pop(key, None)
            if old is not None:
                self._cache_bytes -= len(old.body)
            self._cache[key] = entry
            self._cache_bytes += len(entry.body)
            while len(self._cache) > self.cache_max_entries \
                    or self._cache_bytes > self.cache_total_max_bytes:
                _, evicted = self._cache.popitem(last=False)
                self._cache_bytes -= len(evicted.body)
            return True

    def _serve_cached(self, method: str, entry: _CacheEntry,
                      *, stale: bool) -> ProxyResponse:
        now = self.clock()
        headers = _drop_underscore_guard_variants(entry.headers)
        age = entry.initial_age + max(0.0, now - entry.stored_at)
        # Preserve the upstream directive set (in particular, do
        # not invent "public" for a dynamic explicit-stale
        # response that never granted it); only the lifetimes
        # are recomputed.  Synthesised static entries carry the
        # public header the core itself issued.
        original = ", ".join(
            entry.headers.get_all("cache-control"))
        # stale-while-revalidate is filtered, not re-issued:
        # its window ran from the ORIGINAL freshness expiry,
        # so re-issuing it whole beside a recomputed
        # max-age (fresh) or max-age=0 + remaining
        # stale-if-error (stale) would stack a second full
        # SWR window past this entry's own deadline for
        # every downstream cache.  Filtering is the
        # conservative口径 (Worker stale serve same).
        kept = [token.strip() for token in original.split(",")
                if token.strip() and token.strip().split("=")[0]
                .strip().lower() not in
                ("max-age", "s-maxage", "stale-if-error",
                 "stale-while-revalidate")]
        if stale:
            remaining_stale = max(
                0, int((entry.stale_until or now) - now))
            parts = kept + ["max-age=0"]
            if remaining_stale > 0:
                parts.append(f"stale-if-error={remaining_stale}")
            headers.set("Cache-Control", ", ".join(parts))
            headers.set("Warning", '110 - "Response is Stale"')
        else:
            # Browser max-age from the BROWSER lifetime
            # (max-age/Expires), never from the shared
            # s-maxage-derived fresh_until: s-maxage=1000 with
            # max-age=10 must not hand a browser max-age=980.
            remaining = max(0, int(entry.browser_fresh_until - now))
            parts = kept + [f"max-age={remaining}"]
            if entry.stale_window > 0:
                parts.append(
                    f"stale-if-error={int(entry.stale_window)}")
            headers.set("Cache-Control", ", ".join(parts))
        headers.set("Age", str(min(MAX_DELTA_SECONDS,
                                   max(0, int(age)))))
        # The cached body length is known exactly -- frame with
        # it even when the upstream response was close-delimited
        # / chunked and carried no Content-Length to store.
        headers.set("Content-Length", str(len(entry.body)))
        if method == "HEAD":
            return ProxyResponse(entry.status, headers, [])
        return ProxyResponse(entry.status, headers, [entry.body])

    def _stale_or_degraded(self, method: str, key: Optional[tuple],
                           status: int = 503,
                           reason: str = "duty_unreachable",
                           req_headers=None) -> ProxyResponse:
        """Stale copy inside its OWN stale window beats an error
        page.  Only responses admitted by ``_cacheable_response``
        (static assets, or an explicit upstream stale-if-error)
        can be here, and each entry carries its own stale_until:
        must-revalidate / stale-if-error=0 entries have none, so
        they can never be served stale.  Dynamic/personalised
        requests were never cached and fall through.

        Request ``no-store`` is refused a stale copy too: that
        visitor forbade every cache on the path from storing /
        serving this exchange, so an error page beats resurrecting
        a stored copy for them.  Request ``no-cache`` (and
        ``max-age=0``) keep the stale-if-error exception: they
        asked for revalidation, which was attempted and failed,
        so the explicit stale window still applies."""
        if req_headers is not None and \
                _request_no_store_effective(req_headers):
            # Malformed request Cache-Control counts as
            # no-store here too (strictest): no stale copy.
            return self._degraded(status, reason)
        if method in RETRYABLE_METHODS and self.stale_if_error > 0:
            entry = self._cache_lookup(key)
            if entry is not None and entry.stale_until is not None \
                    and self.clock() <= entry.stale_until:
                return self._serve_cached(method, entry, stale=True)
        return self._degraded(status, reason)

    def _initial_age(self, resp_headers,
                     wall_now: Optional[float] = None) -> float:
        """Corrected initial age: max(Age, apparent age from Date).

        RFC 9111: apparent_age = max(0, now - Date); the Age
        header is a lower bound from upstream caches.  This age
        is deducted from the freshness lifetime, so a response
        that already sat in an upstream cache does not get a
        second full max-age here (and its stale window is
        measured from true expiry, not from our store time)."""
        age = 0.0
        # Age/Date are read from the hop-by-hop-stripped headers:
        # a Connection nomination of Age or Date makes that field
        # this-hop-only, so it must not age (or freshen) the
        # stored copy either way.
        stripped = _strip_hop_by_hop(resp_headers)
        # Age is a delta-seconds: parse it capped, like
        # max-age.  Age=999... (hundreds of digits) used to
        # overflow float(int(...)) -- or, past Python's
        # int-string limit, be read as age 0 and served fresh.
        # Capped at MAX_DELTA_SECONDS it correctly ages the
        # response out of any freshness/stale window.
        parsed_age = _age_seconds(stripped)
        if parsed_age is not None:
            age = float(parsed_age)
        # Date is parsed with the same strict HTTP-date rule
        # as Expires (all fields; the oldest gives the largest
        # apparent age, the conservative reading).  An invalid
        # Date never reaches here for a stored copy --
        # _expires_cap already refused admission -- but it is
        # ignored rather than loosely parsed if it ever does.
        wall = self.wall_clock() if wall_now is None else wall_now
        for raw_date in _headers_all(stripped, "date"):
            date_ts = _parse_http_date(raw_date, wall)
            if date_ts is not None:
                age = max(age, wall - date_ts, 0.0)
        return min(age, float(MAX_DELTA_SECONDS))

    def _cacheable_response(self, method: str, path: str,
                            req_headers, status: int,
                            resp_headers,
                            wall_now: Optional[float] = None
                            ) -> Optional[tuple]:
        """Cache policy tuple or None if this response must not
        enter the cache at all.

        Returns ``(fresh_remaining, stale_window, initial_age,
        must_revalidate, browser_fresh_remaining)`` where the
        remainings already have the initial Age/Date age deducted
        and are measured from when the response HEADERS arrived
        (the caller anchors them there, so a slow body cannot
        extend freshness).  ``browser_fresh_remaining`` derives
        from max-age/Expires only: s-maxage governs this shared
        cache, never the max-age re-issued to a browser.

        Admission (stale is opt-in, never assumed for dynamic):
        * only 200 GET, no Set-Cookie, no unkeyable Vary, and no
          no-store/private/no-cache directive;
        * a STATIC asset may be cached (and, absent a forbidding
          directive, served stale within the local window);
        * a DYNAMIC response is cached ONLY when upstream
          explicitly sends ``stale-if-error=N`` with N > 0 --
          ``public, max-age=...`` alone never enters the stale
          cache (it passes through to the visitor untouched, but
          this proxy will not resurrect it on error);
        * ``must-revalidate`` / ``proxy-revalidate`` forbids
          stale serving unless an explicit stale-if-error > 0
          grants that exact exception; ``stale-if-error=0``
          always forbids it; ``stale-if-error=N`` caps the stale
          window at N (and at the local configured maximum);
        * freshness lifetime is s-maxage if present, else
          max-age, else Expires-Date, else the static default
          for static assets (0 for dynamic explicit-stale).
        """
        if method != "GET" or status != 200:
            return None
        if _request_no_store_effective(req_headers):
            # Request no-store (malformed request
            # Cache-Control judged strictest as no-store):
            # this exchange must not enter the cache at all,
            # however cacheable the response looks.
            return None
        if _is_sse_response(resp_headers) \
                or _has_trailer_field(resp_headers) \
                or _has_trailer_field(req_headers) \
                or _header(resp_headers,
                           "content-range") is not None \
                or _header(req_headers, "range") is not None:
            # SSE never enters the cache (normalised
            # content-type essence); a Trailer announcement
            # or a 200-with-Content-Range partial body is
            # likewise refused, and a Range request's
            # response is not the bodyless full copy the
            # key describes (Worker same口径).
            return None
        if _has_underscore_guard_variant(resp_headers) \
                or _has_underscore_guard_variant(req_headers) \
                or _malformed_header_fields(resp_headers):
            # Underscore guard variant or a malformed field:
            # emitted no-store (cache_control_for) and never
            # stored -- a fresh hit must not re-issue a grant
            # computed without the variant/broken guard.
            return None
        # Set-Cookie / Vary are judged on the ORIGINAL headers
        # (stricter): a Connection-nominated Set-Cookie or Vary
        # still marks the response personalised / unkeyable and
        # keeps it out of the cache.  Cache-Control / Age / Date
        # / Expires below are read from the hop-by-hop-STRIPPED
        # headers instead: a nominated Cache-Control is this-hop
        # only and must not act as a cache grant, and nominated
        # Age/Date/Expires must not set the stored lifetime.
        stripped = _strip_hop_by_hop(resp_headers)
        if _header(resp_headers, "set-cookie") is not None:
            return None
        # ALL Vary fields combined: reading only the first field
        # would admit ``Vary: Accept-Encoding`` + a second
        # ``Vary: Accept-Language`` into a cache keyed without
        # language, serving one language's body to another.
        # Only Accept-Encoding is keyable here (it is in the
        # cache key); any other nominated field -- in any Vary
        # field, including ``*`` -- keeps the response out.
        vary_tokens = {token.strip().lower()
                       for field in _headers_all(resp_headers, "vary")
                       for token in field.split(",") if token.strip()}
        if vary_tokens - {"accept-encoding"}:
            return None
        if _connection_tokens(resp_headers) & {"set-cookie", "vary"}:
            # Nominated Set-Cookie/Vary: never stored (the
            # emitted grant is forced no-store by
            # cache_control_for; storing the copy would let a
            # fresh hit re-issue max-age without the guard).
            return None
        if _pragma_no_cache(stripped):
            # Response Pragma: no-cache: anti-cache, not stored.
            return None
        expires_state, expires_cap = _expires_cap(
            stripped, self.wall_clock() if wall_now is None
            else wall_now)
        if expires_state == "anti":
            # Expired/invalid Expires: no-store, never stored --
            # not even for stale-if-error serving.
            return None
        if _malformed_cache_control(stripped):
            # max-age=-5 / s-maxage=abc / max-age="300 / no
            # legal directive at all: no-store, never the
            # static default grant (see cache_control_for).
            return None
        if _malformed_age(stripped):
            # Malformed Age: ageing unvalidated, never stored
            # (and never passed through -- see handle()).
            return None
        directives = parse_cache_control(stripped)
        if any(name in directives
               for name in ("no-store", "private", "no-cache")):
            return None
        is_static = urlsplit(path).path.lower().endswith(STATIC_EXTS)
        explicit_stale = _cc_seconds(directives, "stale-if-error")
        if not is_static and not (explicit_stale or 0) > 0:
            return None
        # Still-valid Expires: its Expires-Date cap is the
        # lifetime when no max-age/s-maxage speaks, and a hard
        # ceiling on them when they do (applied below).
        expires_lifetime = expires_cap
        # Shared-cache lifetime: s-maxage wins here (this proxy
        # IS a shared cache).  Browser lifetime: max-age/Expires
        # only -- s-maxage must not pollute the browser max-age
        # re-issued on a fresh hit.  With no upstream
        # Cache-Control at all, a static asset gets the same
        # synthesised grant cache_control_for issues the first
        # visitor; an upstream header without max-age grants the
        # browser nothing explicit (0).
        lifetime = _cc_seconds(directives, "s-maxage")
        if lifetime is None:
            lifetime = _cc_seconds(directives, "max-age")
        if lifetime is None:
            lifetime = expires_lifetime
        if lifetime is None:
            lifetime = self.static_max_age if is_static else 0
        browser_lifetime = _cc_seconds(directives, "max-age")
        if browser_lifetime is None:
            browser_lifetime = expires_lifetime
        if browser_lifetime is None:
            # Trim-empty Cache-Control counts as absent here
            # too (same rule as cache_control_for), so the
            # fresh-hit re-issue matches the synthesised grant
            # the first visitor was handed.
            browser_lifetime = self.static_max_age if (
                is_static and not any(
                    v.strip(" \t,") for v in _headers_all(
                        stripped, "cache-control"))) else 0
        # Every lifetime is finite and capped, whichever source
        # it came from (delta-seconds already cap in
        # _cc_seconds; Expires/static config cap here).
        lifetime = min(max(lifetime, 0), MAX_DELTA_SECONDS)
        browser_lifetime = min(max(browser_lifetime, 0),
                               MAX_DELTA_SECONDS)
        if expires_cap is not None:
            # The grant never outlives Expires-Date, whichever
            # directive supplied the lifetime.
            lifetime = min(lifetime, expires_cap)
            browser_lifetime = min(browser_lifetime, expires_cap)
        must_revalidate = "must-revalidate" in directives \
            or "proxy-revalidate" in directives
        if self.stale_if_error <= 0 or explicit_stale == 0:
            stale_window = 0.0
        elif explicit_stale is not None:
            stale_window = float(min(explicit_stale,
                                     self.stale_if_error,
                                     MAX_DELTA_SECONDS))
        elif must_revalidate:
            stale_window = 0.0
        elif is_static:
            stale_window = float(min(self.stale_if_error,
                                     MAX_DELTA_SECONDS))
        else:  # pragma: no cover - dynamic needs explicit stale
            stale_window = 0.0
        initial_age = self._initial_age(stripped, wall_now)
        fresh_remaining = max(0.0, float(lifetime) - initial_age)
        browser_fresh_remaining = max(
            0.0, float(browser_lifetime) - initial_age)
        # Already older than fresh + stale: storing it could only
        # ever produce a forbidden stale serve.  Drop it.
        if initial_age > float(lifetime) + stale_window:
            return None
        if fresh_remaining <= 0 and stale_window <= 0:
            return None
        return (fresh_remaining, stale_window, initial_age,
                must_revalidate, browser_fresh_remaining)

    # -- trial gating ----------------------------------------------
    def _trial_allowed(self, pending: DutyTarget) -> bool:
        """Throttle ALL trials by one global clock.

        Continuous visitor traffic must not hammer the prewarming
        machine.  The interval applies to every trial -- first
        request, unsent-write force_trial, no-current-duty, and
        a newly named successor alike: keying the throttle to one
        pending identity (or letting force_trial skip it) would
        let a stream of writes / re-pushes trial back-to-back
        with no breathing room.  The first trial ever is allowed
        immediately (last-trial starts at -inf)."""
        now = self.clock()
        with self._lock:
            if now - self._last_trial_at < self.trial_interval:
                return False
            self._last_trial_key = (pending.duty, pending.fence,
                                    pending.at)
            self._last_trial_at = now
            return True

    def _trial_throttle_ready(self) -> bool:
        """Peek the trial throttle WITHOUT consuming the slot.

        Used to decide whether a fresh cache hit must yield to a
        pending trial: consuming here would make the real trial
        in the routing loop throttle itself out."""
        with self._lock:
            return self.clock() - self._last_trial_at \
                >= self.trial_interval

    # -- main entry --------------------------------------------------
    def handle(self, method: str, path: str, headers,
               body: bytes = b"", *, client_ip: str = "") -> ProxyResponse:
        if not isinstance(method, str) \
                or not _METHOD_TOKEN_RE.fullmatch(method):
            return ProxyResponse(400, {
                "Content-Type": "text/plain; charset=utf-8",
                "Cache-Control": "no-store",
                "Content-Length": "11",
            }, [b"bad request"])
        method = method.upper()
        if method in _REJECTED_METHODS:
            # CONNECT (no tunnelling to the duty machine or
            # anywhere else) and TRACE (no echo) are refused
            # in every entry form -- socket, core, Worker
            # (whose fetch runtime forbids both) and the
            # nginx/Caddy templates -- before any cache or
            # upstream contact, always no-store.
            return ProxyResponse(501, {
                "Content-Type": "text/plain; charset=utf-8",
                "Cache-Control": "no-store",
                "Content-Length": "20",
            }, [b"method not supported"])
        if not _valid_request_target(method, path):
            # Origin-form only (OPTIONS * excepted): an
            # absolute-form / authority-form / //host /
            # fragment-bearing target is refused before any
            # cache lookup or upstream contact -- never
            # reinterpreted against the duty machine, never
            # keyed under a spelling invalidation would miss.
            return ProxyResponse(400, {
                "Content-Type": "text/plain; charset=utf-8",
                "Cache-Control": "no-store",
                "Content-Length": "11",
            }, [b"bad request"])
        if any("_" in str(k) and _norm_header_name(k)
               in FRAMING_HEADERS
               for k, _ in _header_items(headers)):
            # Content_Length / Transfer_Encoding request
            # variant beside (or instead of) the canonical
            # framing the handler decoded: ambiguous body
            # framing, refused before upstream contact.
            return ProxyResponse(400, {
                "Content-Type": "text/plain; charset=utf-8",
                "Cache-Control": "no-store",
                "Content-Length": "11",
            }, [b"bad request"])
        if urlsplit(path).path == HEALTH_PATH \
                and method in RETRYABLE_METHODS:
            return self._health()
        if _header(headers, "upgrade"):
            # Long-lived upgraded connections (WebSocket) are pinned
            # to one machine for their whole life and cannot migrate
            # at handover; this stdlib example does not tunnel them.
            # Use the generated nginx/Caddy entry for WebSocket apps,
            # and let clients reconnect to land on the new duty.
            return self._degraded(501, "upgrade_not_supported")
        # Forwarded headers as pairs (duplicates preserved),
        # minus the fixed hop-by-hop set AND every field the
        # visitor's Connection header nominates for this hop.
        # The RFC 7239 ``Forwarded`` field is deleted outright
        # in every entry form: it is visitor-supplied identity
        # (for=/host=/proto=) that this entry does not verify,
        # and an app trusting it beside the X-Forwarded-* this
        # entry sets would read the spoofed copy.  Likewise
        # X-Forwarded-Proto is OVERWRITTEN, never kept from the
        # visitor; X-Forwarded-Host is only the Host this
        # entry itself saw (none seen -> the visitor's copy is
        # dropped); X-Forwarded-For gets the observed client
        # IP appended (apps must trust the LAST entry, the one
        # this entry added -- or none is forwarded at all when
        # no client IP is known).
        fwd = _strip_hop_by_hop(headers)
        fwd.discard("Forwarded")
        # The whole visitor identity-header family goes too
        # (IDENTITY_HEADERS): X-Real-IP & friends are deleted,
        # never overwritten with the observed IP -- the same
        # delete-only口径 in the nginx/Caddy/Worker forms.
        # Underscore AND mixed "-"/"_" spellings go with them
        # (normalised "_" -> "-"): X_Real_IP / X-Real_IP /
        # X_Real-IP / Client_IP / X_Forwarded-Scheme fold into
        # the same CGI variable as the hyphen form in many app
        # stacks, and a non-canonical X-Forwarded_For /
        # X_Forwarded-Host / ... would likewise collide with
        # the values this entry sets below, so every such
        # spelling is dropped before the canonical fields are
        # written.
        _identity_norm = {h.lower() for h in IDENTITY_HEADERS} \
            | {"forwarded", "x-forwarded-host",
               "x-forwarded-proto"}
        # Canonical X-Forwarded-For survives this filter (the
        # observed IP is appended to it below); only its
        # underscore spelling is dropped.
        fwd[:] = [(k, v) for k, v in fwd
                  if k.lower().replace("_", "-")
                  not in _identity_norm
                  and not ("_" in k and k.lower().replace(
                      "_", "-") == "x-forwarded-for")]
        # Underscore guard variants (Cache_Control,
        # Accept_Encoding, Content_Location, ...) are
        # deleted before forwarding: judged by normalised
        # name here, never passed to an upstream stack
        # that might fold them into the canonical guard
        # beside the fields this entry rewrites.
        fwd = _drop_underscore_guard_variants(fwd)
        if client_ip:
            prior = fwd.get("x-forwarded-for")
            fwd.set("X-Forwarded-For",
                    f"{prior}, {client_ip}" if prior else client_ip)
        else:
            fwd.discard("X-Forwarded-For")
        host = _header(headers, "host")
        if host:
            fwd.set("X-Forwarded-Host", host)
        else:
            fwd.discard("X-Forwarded-Host")
        # The scheme this entry actually serves (default http;
        # https only when the operator declared a TLS
        # terminator in front via --forwarded-proto https).
        fwd.set("X-Forwarded-Proto", self.forwarded_proto)
        # Expect is consumed by THIS entry (the socket handler
        # answers 100-continue itself, after framing/size
        # validation, before reading the body): never forward
        # it upstream, where the transport sends the already-
        # buffered body immediately and an upstream 100/final
        # dance would only misalign the exchange.
        fwd.discard("Expect")

        # Observe the keeper target BEFORE any cache shortcut:
        # a ready:true push must promote the successor at the
        # entry even if this particular visitor is answered from
        # the fresh static cache, so the old duty can be suspended
        # knowing the entry has already cut over.  This is a local
        # file stat / state read, never a backend contact.
        observed_current, observed_pending = self._observe_ready()
        # GET/HEAD with a body, or a malformed request
        # Cache-Control (strictest = no-store): no cache
        # lookup, no store, no stale serve for this
        # exchange (key None carries all three).  The body
        # itself is forwarded upstream unchanged.
        key = self._cache_key(path, headers) \
            if method in RETRYABLE_METHODS \
            and not _has_request_body(method, headers, body) \
            and not _request_no_store_effective(headers) \
            else None
        # Invalidation generation captured BEFORE any upstream
        # contact: if a successful write invalidates this URI
        # while the GET is in flight, the generation moves and
        # this (pre-write) response is refused at store time.
        cache_gen = self._cache_generation(key)
        if key is not None:
            entry = self._cache_lookup(key)
            if entry is not None and self.clock() < entry.fresh_until:
                request_cc = parse_cache_control(headers)
                # A legacy pending successor that may be trialled
                # NOW (throttle peeked, not consumed) takes this
                # request instead of the fresh hit: otherwise a
                # site whose traffic is purely static would serve
                # the cache forever, never trial, and never
                # promote -- the old duty could never be suspended.
                # While throttled the fresh hit serves as usual,
                # so the prewarming machine is not hammered.
                trial_due = observed_pending is not None \
                    and observed_pending.ready is None \
                    and (observed_current is None
                         or observed_pending.duty
                         != observed_current.duty) \
                    and self._trial_throttle_ready()
                # Pragma: no-cache is the HTTP/1.0 spelling of
                # request no-cache (the nginx template maps it
                # the same way): revalidate, never a fresh hit.
                pragma_no_cache = any(
                    token.strip().lower() == "no-cache"
                    for field in _headers_all(headers, "pragma")
                    for token in field.split(","))
                # Request max-age=0 is the other spelling of
                # "revalidate before use": it bypasses the fresh
                # hit exactly like no-cache (the stale-if-error
                # fallback on upstream failure still applies).
                req_max_age_zero = _cc_seconds(
                    request_cc, "max-age") == 0
                if not trial_due \
                        and "no-cache" not in request_cc \
                        and "no-store" not in request_cc \
                        and not req_max_age_zero \
                        and not pragma_no_cache:
                    # Fresh hit: no backend contacted at all --
                    # visitor traffic cannot disturb duty or
                    # resting machines.  Request no-cache /
                    # max-age=0 instead revalidates upstream
                    # (full fetch below) and request no-store
                    # bypasses + never stores + never eats stale.
                    return self._serve_cached(method, entry,
                                              stale=False)

        retries_used = 0
        trial_failed = False        # pending trialled, fell back
        force_trial = False         # write unsent on old: may trial
        ready_attempted: set = set()
        first = True
        while True:
            current = self.target_source(not first)
            pending = self.pending_source(not first) \
                if self.pending_source is not None else None
            first = False
            self._note_serving(current.duty if current else None)

            route, is_trial = current, False
            if pending is not None and pending.ready is True \
                    and (current is None
                         or pending.duty != current.duty):
                # Keeper verified readiness (ready:true): promote
                # at once, no trial needed -- fence/at/allowlist
                # were already validated when the target was
                # accepted (TargetStore.offer).  Normally the store
                # itself cuts over and pending is empty; this path
                # covers a pending source that surfaces ready:true
                # directly.  If promotion is refused (superseded),
                # fall back to serving the current duty.
                ident = (pending.duty, pending.fence, pending.at)
                if ident not in ready_attempted:
                    ready_attempted.add(ident)
                    if self.promote is None or self.promote(pending):
                        self._note_serving(pending.duty)
                        route, is_trial = pending, False
            elif pending is not None and pending.ready is None \
                    and not trial_failed \
                    and (current is None or pending.duty != current.duty) \
                    and (method in RETRYABLE_METHODS or current is None
                         or force_trial) \
                    and self._trial_allowed(pending):
                # Legacy/absent ready: first-request trial.  EVERY
                # trial passes the same global trial_interval
                # throttle -- force_trial (unsent write) and
                # no-current-duty only make a write eligible to
                # trial, they never skip the interval.  When
                # throttled, the old duty serves this visitor.
                route, is_trial = pending, True
            force_trial = False

            if route is None:
                # No serving duty (none pushed / expired / pending
                # explicitly not ready / trial throttled with no
                # current).  Nothing was sent anywhere, so any
                # method may wait briefly for the push to land;
                # then stale copy or the degradation page.  Never
                # guess a machine to try.
                if retries_used < self.retries:
                    retries_used += 1
                    self.sleep(self.retry_delay * retries_used)
                    continue
                return self._stale_or_degraded(method, key, 503,
                                               "no_current_duty",
                                               req_headers=headers)

            self._inflight_delta(route.duty, +1)
            resp_body = None
            try:
                status, resp_headers, resp_body = self.transport(
                    route, method, path, HeaderList(fwd), body)
                # Freshness is anchored HERE, when the headers
                # arrived -- not when a slow body finishes.
                headers_at = self.clock()
                headers_wall_at = self.wall_clock()
                resp_headers = HeaderList(resp_headers)
                if isinstance(status, bool) \
                        or not isinstance(status, int) \
                        or not 100 <= status <= 599:
                    raise UpstreamError("bad_status", sent=True)
                if 100 <= status < 200:
                    # An interim response leaked through as final
                    # (the real transport skips these): fail the
                    # attempt, never serve a bodyless 103.  A 101
                    # is the same failure, never a pass-through:
                    # visitor upgrades were already refused above
                    # (501, this example does not tunnel them), so
                    # any upstream 101 is unsolicited -- it must
                    # not reach the visitor, must not promote a
                    # trial, and must not issue a cache grant.
                    # GET/HEAD retry / trial-fallback / stale;
                    # a write counts as sent and is not replayed.
                    raise UpstreamError(
                        "unexpected_101" if status == 101
                        else "interim_response", sent=True)
                # Successful write: invalidate NOW, as soon as
                # a trusted 2xx/3xx status + headers are in --
                # the origin has processed the write, so no
                # later visitor may be served the pre-write
                # copy fresh or stale, and the generation bump
                # blocks in-flight pre-write GETs.  Do NOT wait
                # for framing validation or the first body
                # chunk: a write response with conflicting
                # framing, a stalled/truncated body, or a body
                # that never arrives still changed the
                # resource.  (Safe methods and error statuses
                # invalidate nothing; _invalidate_for_write
                # judges both.  A sent write is never replayed,
                # so this cannot double-fire for one write.)
                self._invalidate_for_write(method, path, headers,
                                           status, resp_headers)
                if _malformed_header_fields(resp_headers):
                    # Illegal field name / control or obs-fold
                    # value from a custom transport (the socket
                    # transport refuses defect heads itself):
                    # whole response fails closed -- retry /
                    # stale / degrade, no grant, never stored.
                    # Write invalidation above already ran: the
                    # write was processed however broken its
                    # response head is.
                    raise UpstreamError(
                        "malformed_response_headers", sent=True)
                framing_ok, content_length = _response_framing(
                    method, status, resp_headers)
                if not framing_ok:
                    # Conflicting/malformed framing: the whole
                    # response fails (retry/stale/degrade below),
                    # never a truncated body framed as complete.
                    raise UpstreamError("bad_framing", sent=True)
                if isinstance(resp_body, (bytes, str)):
                    raise UpstreamError("bad_body", sent=True)
                body_it = iter(resp_body)
            except Exception as exc:
                # Transport failures are normalised to
                # UpstreamError semantics: a custom transport
                # raising ValueError/RuntimeError (invalid port,
                # IDNA, ...) must retry/stale/degrade exactly
                # like a connection failure, never penetrate the
                # visitor handler.  Unknown failures count as
                # sent (writes are never replayed on a guess).
                if not isinstance(exc, UpstreamError):
                    exc = UpstreamError(type(exc).__name__, sent=True)
                if exc.status is not None:
                    # Malformed response head (transport
                    # defects): the status still proves a
                    # 2xx/3xx write was processed, so its URI
                    # is invalidated before failing closed.
                    self._invalidate_for_write(
                        method, path, headers, exc.status,
                        exc.resp_headers or [])
                _discard(resp_body)
                self._inflight_delta(route.duty, -1)
                if is_trial and current is not None \
                        and (method in RETRYABLE_METHODS or not exc.sent):
                    trial_failed = True
                    continue
                replayable = method in RETRYABLE_METHODS or not exc.sent
                if replayable and retries_used < self.retries:
                    retries_used += 1
                    if not exc.sent and method not in RETRYABLE_METHODS:
                        force_trial = True
                    self.sleep(self.retry_delay * retries_used)
                    continue
                return self._stale_or_degraded(method, key,
                                               req_headers=headers)

            if is_trial and status >= 400 and current is not None \
                    and method in RETRYABLE_METHODS:
                _discard(resp_body)
                self._inflight_delta(route.duty, -1)
                trial_failed = True
                continue
            if status in RETRY_STATUSES \
                    and method in RETRYABLE_METHODS \
                    and retries_used < self.retries:
                _discard(resp_body)
                self._inflight_delta(route.duty, -1)
                retries_used += 1
                self.sleep(self.retry_delay * retries_used)
                continue
            if status in RETRY_STATUSES \
                    and method in RETRYABLE_METHODS:
                _discard(resp_body)
                self._inflight_delta(route.duty, -1)
                return self._stale_or_degraded(method, key, status,
                                               "duty_unreachable",
                                               req_headers=headers)

            # Buffer the FIRST body chunk (or clean EOF) before
            # committing: no visitor headers are sent and no trial
            # promotion happens until the upstream has proved it
            # can actually deliver a body.  A failure here is
            # still recoverable -- GET/HEAD retry / trial fallback
            # to the old duty / stale -- whereas a failure after
            # headers could only truncate the visitor's response.
            # (For SSE this delays headers until the first event;
            # --upstream-read-timeout bounds that wait.)
            # Expected body bytes (None = chunked/close framing,
            # or a no-body status whose Content-Length is only
            # the would-be length: HEAD / 304).
            expected_len = content_length if (
                method != "HEAD" and status != 304) else None
            try:
                first_chunk = next(body_it)
                body_done = False
                while True:
                    if not isinstance(first_chunk,
                                      (bytes, bytearray, memoryview)):
                        raise UpstreamError("bad_chunk", sent=True)
                    first_chunk = bytes(first_chunk)
                    if first_chunk:
                        break
                    # An empty chunk proves nothing; keep waiting
                    # for a real first chunk or clean EOF.
                    first_chunk = next(body_it)
                if expected_len is not None \
                        and len(first_chunk) > expected_len:
                    raise UpstreamError("body_overrun", sent=True)
            except StopIteration:
                first_chunk, body_done = None, True
                if expected_len:
                    # Clean EOF short of the declared length is
                    # a truncated response, not a complete empty
                    # one: fail before committing (retry/stale).
                    _discard(resp_body)
                    self._inflight_delta(route.duty, -1)
                    if is_trial and current is not None \
                            and method in RETRYABLE_METHODS:
                        trial_failed = True
                        continue
                    if method in RETRYABLE_METHODS \
                            and retries_used < self.retries:
                        retries_used += 1
                        self.sleep(self.retry_delay * retries_used)
                        continue
                    if method in RETRYABLE_METHODS:
                        return self._stale_or_degraded(method, key,
                                               req_headers=headers)
                    return self._degraded(503, "duty_unreachable")
            except Exception:
                # UpstreamError from the real transport, or any
                # transport body failure: treat as sent (the
                # request reached upstream), so writes never
                # replay; GET/HEAD may retry/fall back/stale.
                _discard(resp_body)
                self._inflight_delta(route.duty, -1)
                if is_trial and current is not None \
                        and method in RETRYABLE_METHODS:
                    trial_failed = True
                    continue
                if method in RETRYABLE_METHODS \
                        and retries_used < self.retries:
                    retries_used += 1
                    self.sleep(self.retry_delay * retries_used)
                    continue
                if method in RETRYABLE_METHODS:
                    return self._stale_or_degraded(method, key,
                                               req_headers=headers)
                return self._degraded(503, "duty_unreachable")

            if is_trial and status < 400 and self.promote is not None:
                # Trial proved itself with a real first chunk (or
                # a clean empty body): cut over now.  The old duty
                # starts draining; in-flight requests there finish,
                # new requests route here.
                if self.promote(route):
                    self._note_serving(route.duty)

            # (Write invalidation already happened above, the
            # moment the trusted 2xx/3xx headers arrived --
            # not here at first-chunk commit.)

            # Strip fixed hop-by-hop fields AND every field the
            # upstream Connection header nominates for this hop
            # (Connection: X-Secret must not leak X-Secret to the
            # visitor, nor into the cached copy built from out).
            out = _drop_underscore_guard_variants(
                _strip_hop_by_hop(resp_headers))
            # Frame the visitor response with the single
            # validated Content-Length (see _response_framing):
            # identical duplicates dedupe to one, a chunked
            # upstream's CL is dropped (handler re-chunks), and
            # HEAD / 304 carry the would-be length.  A mid-body
            # upstream failure is then detectable by the visitor
            # as a truncation.
            if content_length is not None:
                out.set("Content-Length", str(content_length))
            # Age from the stripped headers (out): a nominated
            # Age was removed with the hop-by-hop fields and
            # must not be re-emitted to the visitor.  A
            # MALFORMED Age is removed outright, never passed
            # through for a downstream cache to guess at (and
            # cache_control_for already forced no-store).
            if _malformed_age(out):
                out.discard("Age")
            age = _age_seconds(out)
            if age is not None:
                # One Age field, the strictest (largest) value:
                # duplicate Age fields passed through verbatim
                # would let a downstream cache read the smallest
                # and treat an old response as fresh.
                out.set("Age", str(age))
            emitted_cc = cache_control_for(
                method, path, status, headers, resp_headers,
                static_max_age=self.static_max_age,
                stale_if_error=self.stale_if_error,
                wall_now=headers_wall_at)
            if _has_request_body(method, headers, body):
                # GET/HEAD-with-body variant: no grant either
                # (a downstream cache keyed by the bodyless
                # URI must not store this response under it).
                emitted_cc = "no-store"
            out.set("Cache-Control", emitted_cc)
            policy = self._cacheable_response(
                method, path, headers, status, resp_headers,
                wall_now=headers_wall_at) \
                if key is not None else None
            return ProxyResponse(status, out, self._wrap_body(
                route.duty, body_it, first_chunk, body_done,
                key, policy, status, out,
                headers_at=headers_at, expected_len=expected_len,
                cache_gen=cache_gen))

    def _observe_ready(self) -> tuple:
        """Promote a ready:true pending target, if one is surfaced.

        TargetStore already cuts over on ready:true at offer()
        time; this covers pending sources that hand the ready
        target to the proxy, and guarantees the promotion is
        observed on the next visitor request of any kind.
        Returns the observed ``(current, pending)`` so the caller
        can also yield a fresh cache hit to a due legacy trial."""
        try:
            current = self.target_source(False)
            pending = self.pending_source(False) \
                if self.pending_source is not None else None
        except Exception:
            return (None, None)
        self._note_serving(current.duty if current else None)
        if pending is not None and pending.ready is True \
                and (current is None or pending.duty != current.duty) \
                and self.promote is not None:
            if self.promote(pending):
                self._note_serving(pending.duty)
        return (current, pending)

    def _wrap_body(self, duty: str, body_it, first_chunk,
                   body_done: bool, key: Optional[tuple],
                   policy: Optional[tuple], status: int,
                   headers: HeaderList, *,
                   headers_at: Optional[float] = None,
                   expected_len: Optional[int] = None,
                   cache_gen: Optional[tuple] = None
                   ) -> Iterable[bytes]:
        """Stream the body (first chunk already buffered by the
        caller), tee-ing cacheable responses into the cache on
        clean completion, and release the in-flight (drain) count
        when the body ends or the client goes away.  A mid-body
        upstream failure propagates as UpstreamError AFTER
        headers -- the HTTP handler turns that into a clean
        connection close with no chunked terminator, so the
        visitor sees a truncation, never a falsely-complete
        response.  A body whose byte count disagrees with the
        declared Content-Length (short clean EOF, or overrun)
        is likewise a failure and is never cached as complete.
        Cache freshness is anchored at ``headers_at``: a slow
        body does not extend it."""
        proxy = self
        if headers_at is None:
            headers_at = proxy.clock()

        class _BodyStream:
            def __init__(self):
                self._it = body_it
                self._pending = first_chunk
                self._done = False
                self._seen = 0
                self._buf = bytearray() if policy is not None else None

            def __iter__(self):
                return self

            def _account(self, chunk: bytes) -> bytes:
                self._seen += len(chunk)
                if expected_len is not None \
                        and self._seen > expected_len:
                    self._finish(completed=False)
                    raise UpstreamError("body_overrun", sent=True)
                self._tee(chunk)
                return chunk

            def _complete_or_fail(self) -> None:
                if expected_len is not None \
                        and self._seen != expected_len:
                    self._finish(completed=False)
                    raise UpstreamError("IncompleteRead", sent=True)
                self._finish(completed=True)

            def __next__(self):
                if self._done:
                    raise StopIteration
                if self._pending is not None:
                    chunk, self._pending = self._pending, None
                    return self._account(chunk)
                if body_done:
                    self._complete_or_fail()
                    raise StopIteration
                try:
                    chunk = next(self._it)
                except StopIteration:
                    self._complete_or_fail()
                    raise
                except UpstreamError:
                    self._finish(completed=False)
                    raise
                except Exception as exc:
                    self._finish(completed=False)
                    raise UpstreamError(type(exc).__name__,
                                        sent=True) from exc
                except BaseException:
                    self._finish(completed=False)
                    raise
                if not isinstance(chunk,
                                  (bytes, bytearray, memoryview)):
                    self._finish(completed=False)
                    raise UpstreamError("bad_chunk", sent=True)
                return self._account(bytes(chunk))

            def _tee(self, chunk):
                if self._buf is not None:
                    if len(self._buf) + len(chunk) \
                            <= proxy.cache_entry_max_bytes:
                        self._buf += chunk
                    else:
                        self._buf = None  # too big: stream, no cache

            def close(self):
                self._finish(completed=False)

            def _finish(self, *, completed: bool):
                if self._done:
                    return
                self._done = True
                close = getattr(body_it, "close", None)
                if close is not None:
                    try:
                        close()
                    except Exception:
                        pass
                proxy._inflight_delta(duty, -1)
                if completed and self._buf is not None \
                        and key is not None and policy is not None:
                    fresh_remaining, stale_window, initial_age, \
                        must_revalidate, browser_remaining = policy
                    # Anchored at headers arrival: however long
                    # the body took, freshness/staleness run from
                    # then, never from body completion.
                    fresh_until = headers_at + fresh_remaining
                    stale_until = fresh_until + stale_window \
                        if stale_window > 0 else None
                    now = proxy.clock()
                    if now <= fresh_until or (
                            stale_until is not None
                            and now <= stale_until):
                        proxy._cache_store(key, _CacheEntry(
                            status, HeaderList(headers),
                            bytes(self._buf),
                            headers_at, fresh_until,
                            stale_until=stale_until,
                            initial_age=initial_age,
                            stale_window=stale_window,
                            must_revalidate=must_revalidate,
                            browser_fresh_until=(
                                headers_at + browser_remaining)),
                            generation=cache_gen)

        return _BodyStream()

    def _health(self) -> ProxyResponse:
        """Entry-local health: state only, NO backend contact, no
        duty identity.  Point uptime monitoring here, never at the
        machines' direct links."""
        current = self.target_source(False)
        pending = self.pending_source(False) \
            if self.pending_source is not None else None
        ok = current is not None or (
            pending is not None and pending.ready is not False)
        body = b'{"ok":true}' if ok else b'{"ok":false}'
        return ProxyResponse(200 if ok else 503, {
            "Content-Type": "application/json",
            "Cache-Control": "no-store",
            "Content-Length": str(len(body)),
        }, [body])

    @staticmethod
    def _degraded(status: int, _reason: str) -> ProxyResponse:
        # Generic page: no duty identity, no upstream URL, no-store
        # so browsers/CDNs do not pin the error after recovery.
        return ProxyResponse(status, {
            "Content-Type": "text/html; charset=utf-8",
            "Cache-Control": "no-store",
            "Retry-After": "5",
            "Content-Length": str(len(DEGRADED_BODY)),
        }, [DEGRADED_BODY])


def _discard(body: Iterable[bytes]) -> None:
    close = getattr(body, "close", None)
    if close is not None:
        try:
            close()
        except Exception:
            pass


# ------------------------------------------------------------------
# Config generation (--init): nginx / Caddy / Cloudflare Worker.
# Every template encodes the same rules: read-only duty target, NO
# active health check across backends, passive failure only, error
# pages uncached, static cacheable / dynamic no-store.
# ------------------------------------------------------------------

def _validated_render_inputs(upstreams: dict,
                             public_host: str) -> tuple:
    """(normalised upstreams, normalised public_host) or ValueError.

    ONE charset口径 for all three templates: every upstream
    id must match the machine-id charset, every base_url
    must pass ``_valid_base_url`` (its hostname is then a
    strict DNS/IPv4/IPv6 literal), and ``public_host`` must
    be a plain hostname/IPv4 -- no scheme, port, path,
    wildcard, whitespace or config punctuation.  These
    values are interpolated into nginx ``server_name`` /
    upstream / Host / SNI lines, a Caddy site address and
    ``reverse_proxy`` lines, and Worker comments plus its
    fallback mapping; validating once here means no form
    can be injected through a value another form refused.
    Normalised values (lowercase host, no trailing root
    dot/default port/trailing slash) are what get rendered.
    ``generate_entry_configs`` turns the ValueError into a
    clean SystemExit; direct render_* callers see ValueError
    (the same type render_nginx already raised for a path
    prefix).

    Generated configs are additionally HTTPS-ONLY, for
    every upstream (not just the first/duty one): an
    ``http://`` loopback base_url is valid for the core
    proxy's own dev serving (``_valid_base_url`` allows
    it), but the templates cannot honour it -- nginx
    hardcodes ``proxy_pass https://duty`` with TLS SNI and
    the Worker's ``validBaseUrl`` refuses non-https
    outright -- so rendering one would silently upgrade
    the scheme in nginx and embed a fallback mapping the
    Worker itself rejects.  Refuse loudly here, exactly
    like the path-prefix refusal, instead of rendering by
    scheme in one form and misrendering in the next; the
    core serving口径 for http loopback is unchanged."""
    if not isinstance(upstreams, dict):
        raise ValueError(
            f"upstreams must be a dict of id -> base_url, "
            f"got {type(upstreams).__name__}")
    normalised = {}
    for mid, url in upstreams.items():
        if not isinstance(mid, str) \
                or _valid_machine_id(mid) is None:
            raise ValueError(
                f"invalid machine id {mid!r}: ids are 1-128 "
                f"chars, [A-Za-z0-9] then [A-Za-z0-9._-]")
        valid = _valid_base_url(url)
        if valid is None:
            raise ValueError(
                f"invalid base_url for upstream {mid!r}: {url!r}")
        if not valid.startswith("https://"):
            # Non-https (in practice the http loopback dev
            # form _valid_base_url allows for core serving):
            # the generated templates are https-only (see
            # docstring).  Loud refusal, never a silently
            # scheme-upgraded nginx config or a Worker
            # mapping its own validBaseUrl would refuse.
            raise ValueError(
                f"base_url for upstream {mid!r} is not https "
                f"({url!r}); generated entry configs are "
                f"https-only and will not silently upgrade "
                f"the scheme -- use an https base_url for "
                f"generation (http loopback remains valid "
                f"for the core proxy's own dev serving)")
        if valid in normalised.values():
            # Two machine ids naming ONE canonical upstream:
            # a handover between them switches entry to the
            # same endpoint it already serves, then suspends
            # the "old" machine -- identity ambiguity, refused
            # like a duplicate id (load_config口径).
            raise ValueError(
                f"duplicate base_url {valid!r} for upstream "
                f"{mid!r}; each machine needs its own upstream")
        normalised[mid] = valid
    host = _valid_hostname(public_host)
    if host is None:
        raise ValueError(
            f"invalid public host {public_host!r}: a plain "
            f"ASCII hostname (punycode for IDN) or IPv4 "
            f"literal, no scheme/port/path/wildcard")
    return normalised, host


def _js_string_literal(text: str) -> str:
    """A double-quoted JS string literal carrying ``text``.

    The Worker fallback mapping used to be interpolated
    into a template literal (``JSON.parse(... || `{...}`)``),
    where a backtick or ``${...}`` inside an id/URL would
    break out and execute as Worker code.  A JSON string
    with ``ensure_ascii`` is a valid JS string literal with
    every quote, backslash, control character and
    U+2028/U+2029 escaped, and nothing in it can terminate
    the literal early -- the mapping travels as DATA for
    JSON.parse, never as code.  (Charset validation above
    already refuses such ids/hosts; this is the second
    lock, so a future loosening cannot reopen injection.)"""
    return json.dumps(text, ensure_ascii=True) \
        .replace("\x7f", "\\u007f")


def render_nginx(upstreams: dict, public_host: str) -> str:
    # Id/hostname/public-host charset first (shared口径, see
    # _validated_render_inputs): duty_host/duty_hostport and
    # public_host are interpolated bare into server_name,
    # upstream, Host and SNI lines below.
    upstreams, public_host = _validated_render_inputs(
        upstreams, public_host)
    # A base_url path prefix cannot be honoured here: the
    # upstream block names only host:port, and proxy_pass with a
    # URI part is illegal inside the regex static location, so
    # the prefix would be silently dropped and visitors sent to
    # the wrong path.  Refuse loudly instead (generation-time
    # rejection; use a root base_url for the nginx entry).
    for mid, url in upstreams.items():
        if urlsplit(url).path not in ("", "/"):
            raise ValueError(
                f"base_url for upstream {mid!r} has a path prefix "
                f"({url!r}); the nginx entry cannot honour it "
                f"(proxy_pass URI part is illegal in the regex "
                f"static location) and will not silently drop it")
    duty = next(iter(upstreams.values()), "https://machine-a.example.com")
    duty_host = urlsplit(duty).hostname or urlsplit(duty).netloc or duty
    duty_hostport = urlsplit(duty).netloc or duty
    # Response-side underscore guard variants hidden in
    # BOTH locations (see header limitation: hide/delete
    # is what a template can do; judgement of an
    # underscore upstream field is beyond nginx maps).
    underscore_hide_lines = "\n".join(
        f"        proxy_hide_header {spelling};"
        for spelling in _underscore_variant_spellings())
    return f"""# Visitor entry (nginx) -- generated by entry_proxy.py --init.
# Public name: {public_host}  (the ONLY address you publish)
#
# Rules baked in -- do not "improve" them away:
# * ONE upstream server: the current duty machine.  The keeper
#   pushes the duty target; a tiny local script (or config
#   management) rewrites the duty-naming lines below from that
#   target (validating fence/expiry like entry_proxy.py) and
#   reloads nginx.  Floor-reset protocol: ordering is
#   (fence, at) lexicographic -- a HIGHER fence outranks any
#   at, including a far-future at accepted before a clock
#   correction; never compare at across fences, or the
#   keeper's fence-bump recovery push (new fence, at=now)
#   is refused as stale and traffic sticks on the old duty.
#   The rewrite must keep ALL THREE kinds of
#   duty-naming line in sync: the upstream `server` line, the
#   `proxy_set_header Host` line in BOTH locations (the duty
#   machine's own host:port -- platforms route by Host, so the
#   public name would land on the wrong vhost / a parked page;
#   the visitor's Host travels in X-Forwarded-Host instead),
#   and the `proxy_ssl_name` line in BOTH locations (TLS SNI
#   for the duty hostname, with proxy_ssl_server_name on).  Ready gating: rewrite ONLY when the push says
#   "ready": true, or after a first real GET/HEAD request to the
#   new duty succeeds (trial); while "ready": false / untrialled,
#   keep serving the old duty (prewarm overlap).  Reload is
#   graceful (draining): old workers finish in-flight/long
#   connections on the old duty and close their keepalive pool
#   to it; new connections land on the new duty.  Do not hard
#   restart -- that cuts in-flight visitors.
# * NO active health check.  Do NOT add `health_check` (nginx
#   Plus) or a third-party checker polling every backend: probing
#   a resting machine wakes it and aligns run clocks.  Passive
#   failure only (max_fails/fail_timeout on real visitor traffic).
# * Never list resting machines here, not even as `backup`:
#   nginx would send them real traffic on failure = waking them.
# * DNS for {public_host} points at THIS entry, TTL 60s is plenty
#   (the entry address does not change at handover; only the
#   upstream line does).  If you must switch by DNS instead, see
#   docs/访客访问层.md: TTL <= 60 and delay suspending the old
#   duty by >= 2xTTL + prewarm window.
# * Forwarded identity: the visitor's RFC 7239 Forwarded field
#   and Proxy-Connection field are cleared before the duty
#   machine (proxy_set_header ... "" in both locations) and an
#   upstream Proxy-Connection is hidden from the visitor;
#   X-Forwarded-For/Host/Proto are set by nginx itself.  The
#   whole visitor identity-header family is cleared the same
#   way in both locations (delete-only口径, every entry form):
#   X-Real-IP, X-Client-IP, Client-IP, CF-Connecting-IP,
#   True-Client-IP, Fastly-Client-IP, X-Forwarded-Port,
#   X-Forwarded-Ssl, X-Forwarded-Server, X-Forwarded-Scheme,
#   X-Forwarded-Protocol, X-Original-Host, X-Original-URL --
#   no X-Real-IP is synthesised from the observed IP either.
#   Every spelling containing "_" (all-underscore X_Real_IP
#   and mixed X-Real_IP / X_Real-IP alike) is refused by
#   underscores_in_headers off in the server block below:
#   nginx then ignores such request fields instead of passing
#   them upstream, where a CGI/PHP-style stack would fold
#   them into the same variable as the hyphen form.  Do not
#   turn it on; if your app needs a legitimate underscore
#   header, rename that header to the hyphen form instead.
# * TEMPLATE LIMITATION (nominated headers): nginx maps can
#   only recognise the KNOWN guard fields below (Cache-Control
#   / Age / Date / Expires / Set-Cookie / Vary nominations are
#   refused a grant and never stored).  nginx cannot delete an
#   ARBITRARY header named in a visitor/upstream Connection or
#   Proxy-Connection field -- a nominated custom header (say
#   Connection: X-Secret beside X-Secret) still passes through
#   this template in both directions.  The core proxy and the
#   Worker form strip nominated fields dynamically; if your
#   app puts anything sensitive in hop-by-hop-nominated
#   headers, use one of those forms, not this template.
# * TEMPLATE LIMITATION (underscore guard variants):
#   every underscore/mixed spelling of the guard/framing/
#   identity fields (Cache_Control, Set_Cookie,
#   Content_Length, Transfer_Encoding, X_Real_IP, ...) is
#   HIDDEN from the visitor in both locations
#   (proxy_hide_header), and request-side underscore
#   fields never reach the upstream
#   (underscores_in_headers off).  But an nginx map
#   cannot READ an underscore upstream field
#   ($upstream_http_cache_control names only the
#   canonical field), so this template cannot判定 one:
#   a response whose ONLY no-store/personalised signal
#   is Cache_Control/Set_Cookie may still be stored by
#   proxy_cache / issued the synthesised static grant
#   here, with the variant hidden downstream.  The core
#   proxy and Worker form judge variants by normalised
#   name (no-store, never stored, variant deleted) and
#   Caddy intercepts each variant to no-store; if your
#   origin emits underscore guard fields, use one of
#   those forms, not this template.
# * TEMPLATE LIMITATION (malformed Age / garbage
#   Cache-Control): a duplicated Age and a malformed
#   lifetime are refused a grant and never stored here, but
#   a single malformed Age (Age: abc) or a Cache-Control
#   with no legal directive (;;; / public junk) is not
#   judged by the maps below and may pass through / be stored
#   by proxy_cache ageing.  The core proxy and Worker form
#   no-store both and strip a malformed Age; use one of
#   those forms if that matters.
# * TEMPLATE LIMITATION (empty-valued fields): nginx
#   variables cannot distinguish an ABSENT field from one
#   sent with an exactly-empty value ($upstream_http_expires
#   is "" for both), so the guards below cannot trip on an
#   exactly-empty Expires / Date / Set-Cookie (response) or
#   Cookie / Authorization (request) the way the core/Worker
#   forms do (they see the field present and refuse the
#   grant / treat empty Expires+Date as anti-cache).  A
#   whitespace-only value is no better: nginx's header
#   parser trims it to "" before the maps ever see it, so
#   it is the same limitation (the maps still trip on any
#   value that is non-empty after that trim).  Mitigations
#   baked in: Expires is hidden from the visitor in both
#   locations (proxy_hide_header Expires -- any Expires
#   already forces no-store here, so hiding it loses
#   nothing and an empty one never leaks downstream); Date
#   is hidden and re-added from a map that yields the
#   entry's own $date_gmt for an empty/absent Date (exactly
#   one Date, never an empty one);
#   empty/blank Cookie and Authorization request fields are
#   cleared before the duty machine (mapped
#   proxy_set_header), so the app never sees them as
#   present.  Residual: an exactly-empty Set-Cookie cannot
#   be hidden without also hiding real cookies (multiple
#   Set-Cookie fields cannot be re-added through a map),
#   and an exactly-empty Cookie/Authorization/Set-Cookie
#   does not block the synthesised static grant or cache
#   storage here.  Those empty values carry no identity or
#   session, but if your origin emits empty guard fields
#   beside personalised bodies, use the core/Worker form.
# * TEMPLATE LIMITATION (write invalidation): stock nginx
#   has NO cache purge and does NOT invalidate a cached URI
#   when a write (POST/PUT/PATCH/DELETE) to it succeeds --
#   the core proxy and the Worker form invalidate the
#   target URI plus same-origin Location/Content-Location
#   (all Accept-Encoding variants) on a 2xx/3xx write
#   response; this template cannot.  A fresh/stale copy of
#   a just-written URI may therefore keep serving here
#   until it expires or the store-time purge below deletes
#   it.  If your app writes URIs it also serves cacheable
#   GETs for, either use the core/Worker entry, or add a
#   purge mechanism and wire successful writes to it: the
#   ngx_cache_purge module (proxy_cache_purge, commercial
#   or third-party) -- note the cache key includes
#   Accept-Encoding, so every variant must be purged, and
#   stock purge-by-key cannot enumerate variants -- or a
#   companion script that scans the cache directory, reads
#   each cache file's KEY line, and deletes files whose key
#   matches the written host+URI (any Accept-Encoding) plus
#   same-origin Location/Content-Location URIs.  Versioned
#   static URLs also sidestep this entirely.

# Place map/proxy_cache_path in the http {{}} context.
map $http_upgrade $connection_upgrade {{
    default upgrade;
    ''      '';
}}
# STALE HARD CAP -- read this before trusting stale-if-error:
# stock nginx has NO hard stale-age cap of its own.
# proxy_cache_use_stale takes no age limit, inactive=65m is
# time since last ACCESS (repeated stale hits keep an entry
# alive indefinitely), and a huge upstream max-age /
# stale-if-error is honoured as sent.  The hard cap in this
# template is therefore a REQUIRED companion purge that
# deletes cache files by STORE time (mtime is set when the
# entry is stored; stale serves do not rewrite it), run every
# minute, e.g. cron / a systemd timer:
#   find /var/cache/entry-proxy -type f -mmin +65 -delete
# 65m = 5m synthesised fresh + 60m stale window, so no entry
# is resurrectable more than ~66m after it was stored,
# however often it is accessed; longer upstream lifetimes
# are simply revalidated after the purge.  WITHOUT that
# purge there is NO hard cap -- stale may be served without
# bound while the entry keeps being accessed -- so either
# install the purge or delete the proxy_cache_use_stale
# lines below (no stale at all); do not claim a 3600s cap
# from this file alone.  (Deleting a cache file under a
# running nginx is safe: in-flight responses keep their open
# file, the next request is a miss/revalidation; the keys
# zone entry alone cannot resurrect a deleted body.)
proxy_cache_path /var/cache/entry-proxy levels=1:2
    keys_zone=entry_cache:10m max_size=256m inactive=65m;

# Cache-Control, aligned with entry_proxy.cache_control_for:
#   status >= 400            -> no-store (overrides upstream)
#   request no-cache/Pragma/max-age=0 -> revalidate (bypass)
#   request no-store         -> bypass, never stored, no grant
#   duplicated lifetime, duplicated Age, or a MALFORMED
#   lifetime (max-age=-5 / =abc / bare) -> never stored,
#   emitted no-store (never a default grant)
#   Connection-nominated Cache-Control -> treated as absent
#   (hop-by-hop grant must not resurrect); nominated
#   Age/Date/Expires -> never stored (ageing not trusted)
#   Expires present, response Pragma: no-cache, nominated
#   Set-Cookie/Vary, or unkeyable Vary -> never stored,
#   emitted no-store ($entry_anti_cache; a map cannot do
#   Expires-Date arithmetic or cap a grant at it, so the
#   strict口径 applies to any Expires -- core/Worker cap a
#   still-valid Expires instead, and force no-store only
#   when it is expired/invalid)
#   upstream Cache-Control   -> passed through on success
#   static status-200 GET/HEAD, no Cookie/Authorization
#   request headers, no Set-Cookie response
#                            -> public, max-age=300, stale-if-error
#   everything else (incl. static 201/204/206/3xx with no
#   upstream header)         -> no-store (dynamic default)
# The maps read $upstream_* at response time, like add_header.
map $request_method $entry_method_cacheable {{
    GET     1;
    HEAD    1;
    default 0;
}}
map $http_cookie $entry_has_cookie {{
    ""      0;
    default 1;
}}
map $http_authorization $entry_has_authorization {{
    ""      0;
    default 1;
}}
map $upstream_http_set_cookie $entry_has_set_cookie {{
    ""      0;
    default 1;
}}
# A Cache-Control that is empty after trimming (spaces /
# commas only, no directive) counts as ABSENT, like the
# core/Worker forms: dynamic -> no-store, clean static ->
# the synthesised grant, and never an empty Cache-Control
# header emitted to the visitor (hide + computed add_header
# below replaces it either way).  The has-cookie /
# has-authorization / has-set-cookie maps above trip on
# any value non-empty after nginx's header trim; an
# exactly-empty (or whitespace-only, trimmed to empty)
# value is indistinguishable from absent in nginx -- see
# the empty-field limitation in the header.
map $upstream_http_cache_control $entry_has_upstream_cc {{
    ~^[\\s,]*$ 0;
    default 1;
}}
# Empty/blank Cookie and Authorization request fields are
# cleared before the duty machine (proxy_set_header with an
# empty mapped value sends no field), so the app never sees
# them as present; real values pass through unchanged.
map $http_cookie $entry_cookie_fwd {{
    ~^\\s*$ "";
    default $http_cookie;
}}
map $http_authorization $entry_authorization_fwd {{
    ~^\\s*$ "";
    default $http_authorization;
}}
# Date is hidden and re-added from this map in both
# locations: an empty/absent upstream Date yields the
# entry's own $date_gmt (never an empty Date field), a
# real upstream Date passes through exactly once.
map $upstream_http_date $entry_date_out {{
    ~^\\s*$ $date_gmt;
    default $upstream_http_date;
}}
# Request-side Cache-Control, aligned with the core proxy:
# request no-cache (or the HTTP/1.0 Pragma spelling) must
# revalidate at the duty machine, never take a fresh hit;
# request no-store must bypass, never be stored, and never be
# answered with a public/max-age grant.  Directive-token
# boundaries only, so x-no-store / no-storefront do not match.
# A MALFORMED request lifetime (max-age=-5 / =abc / bare /
# junk after the value) is judged strictest, exactly like
# request no-store (core/Worker: any malformed request
# Cache-Control token at all; a map can only判定 the
# lifetime shapes -- garbage-token request CC is the
# malformed-Age/garbage limitation in the header).
# GET/HEAD carrying a body (non-zero Content-Length or any
# Transfer-Encoding) is folded into the same no-store
# verdict: it bypasses proxy_cache, is never stored, is
# never served stale, and is emitted no-store -- the
# body-variant response must not enter or leave the cache
# keyed by the bodyless URI (core/Worker same口径).
map $http_cache_control $entry_req_no_store_cc {{
    ~*(^|,)\\s*no-store(\\s|,|;|=|$) 1;
    ~*{_CC_MALFORMED_RE} 1;
    default 0;
}}
map "$request_method:$content_length:$http_transfer_encoding"
    $entry_req_has_body {{
    ~^(GET|HEAD):(0*[1-9][0-9]*|[^0-9:][^:]*): 1;
    ~^(GET|HEAD):[^:]*:.+ 1;
    default 0;
}}
map "$entry_req_no_store_cc:$entry_req_has_body"
    $entry_req_no_store {{
    ~1      1;
    default 0;
}}
map $http_cache_control $entry_req_no_cache {{
    ~*(^|,)\\s*no-cache(\\s|,|;|=|$) 1;
    default 0;
}}
map $http_pragma $entry_req_pragma_no_cache {{
    ~*(^|,)\\s*no-cache(\\s|,|;|=|$) 1;
    default 0;
}}
# Request max-age=0 is the other "revalidate before use"
# spelling: bypass the fresh hit exactly like no-cache.
map $http_cache_control $entry_req_max_age_zero {{
    ~*(^|,)\\s*max-age\\s*=\\s*\\x22?0+(\\x22\\s*|,|;|$) 1;
    default 0;
}}
map "$entry_req_no_store:$entry_req_no_cache:$entry_req_pragma_no_cache:$entry_req_max_age_zero"
    $entry_req_revalidate {{
    ~1      1;
    default 0;
}}
# A REPEATED lifetime directive (max-age twice, stale-if-error
# =0 beside =3600, ...) cannot be rewritten to its strictest
# value by a map, and passing it through verbatim would let a
# downstream cache take the last/largest value -- the core and
# Worker forms collapse duplicates to the minimum instead.
# Strict nginx口径: such a response is never stored here and is
# emitted no-store, so no cache downstream can resurrect the
# looser duplicate either.
map $upstream_http_cache_control $entry_cc_dup_lifetime {{
    ~*(^|,)\\s*(max-age|s-maxage|stale-if-error|stale-while-revalidate)\\s*=.*(,\\s*\\2\\s*=) 1;
    default 0;
}}
# Repeated Age fields arrive comma-combined here; a map cannot
# take their maximum (core/Worker emit the max), and nginx
# cache ageing would read only the first/smallest claim.  Same
# strict口径: duplicated Age is never stored, emitted no-store.
map $upstream_http_age $entry_dup_age {{
    ~,      1;
    default 0;
}}
# A MALFORMED lifetime directive must never pass through
# (a browser may ignore the broken directive and heuristically
# cache) and never fall through to the static default grant:
# same strict口径 as duplicates -- never stored, emitted
# no-store.  Well-formed is ONLY
#   name \\s* = \\s* ([0-9]+ | "[0-9]+") \\s* (,|$)
# so spaces around "=", quoted digits (max-age="300") and
# leading zeros are valid, while bare/empty/non-numeric
# values, unterminated quotes AND junk after the value
# (stale-if-error=0 junk, ="0" junk, ="0 junk", =0;, ="0";,
# max-age=300 junk, ="300"junk) are malformed: a prefix-only
# check would let stale-if-error=0-with-junk slip past the
# stale-forbidden guard into the stale cache, and a
# max-age-with-junk grant pass through for a downstream
# cache to read at its numeric prefix.
map $upstream_http_cache_control $entry_cc_malformed {{
    ~*{_CC_MALFORMED_RE} 1;
    default 0;
}}
# Connection-nominated cache headers: $upstream_http_* reads
# the ORIGINAL upstream fields, so a response nominating
# Cache-Control in Connection (hop-by-hop for this hop only)
# would otherwise resurrect as a grant via the maps below.
# $entry_conn_cc makes the passthrough maps treat that
# Cache-Control as absent (dynamic -> no-store, clean static
# -> the synthesised grant, exactly like the core proxy
# reading the stripped headers); $entry_conn_cache_headers
# additionally keeps nominated Age/Date/Expires responses out
# of the nginx cache, whose ageing would otherwise trust
# this-hop-only fields.  Set-Cookie / Vary stay judged on the
# original fields (stricter): $entry_has_set_cookie above and
# nginx's own Vary handling see them even when nominated.
# Proxy-Connection nominations count exactly like Connection
# ones (the core/Worker strip both), so every conn map below
# reads the two fields comma-joined.
map "$upstream_http_connection,$upstream_http_proxy_connection"
    $entry_conn_cc {{
    ~*(^|,)\\s*cache-control\\s*(,|$) 1;
    default 0;
}}
map "$upstream_http_connection,$upstream_http_proxy_connection"
    $entry_conn_cache_headers {{
    ~*(^|,)\\s*(cache-control|age|date|expires)\\s*(,|$) 1;
    default 0;
}}
# Anti-cache guard ($entry_anti_cache): a nominated
# Set-Cookie/Vary is stripped downstream, so a public/max-age
# grant beside it would travel without its guard header; an
# unkeyable Vary (any field but Accept-Encoding, which is in
# the cache key) must not receive a shared grant either; a
# response Pragma: no-cache is anti-cache; any Expires takes
# the strict口径 (see header comment); and an INVALID Date
# (not one of the three RFC 9110 HTTP-date formats, or a
# calendar value that does not exist -- 31 Feb, 29 Feb in a
# non-leap year, 25:00) is anti-cache exactly like the core
# proxy: ageing arithmetic on a date this layer cannot
# strictly parse must not be guessed at.  Such responses are
# never stored here and are emitted no-store.
map "$upstream_http_connection,$upstream_http_proxy_connection"
    $entry_conn_set_cookie_vary {{
    ~*(^|,)\\s*(set-cookie|vary)\\s*(,|$) 1;
    default 0;
}}
map $upstream_http_vary $entry_vary_unkeyable {{
    ~*(^|,)\\s*(?!accept-encoding\\s*(,|$))[^,\\s] 1;
    default 0;
}}
map $upstream_http_expires $entry_has_expires {{
    ""      0;
    default 1;
}}
map $upstream_http_pragma $entry_resp_pragma_no_cache {{
    ~*(^|,)\\s*no-cache(\\s|,|;|=|$) 1;
    default 0;
}}
# Invalid-Date guard: "" (absent) and the three strict
# HTTP-date formats (IMF-fixdate / RFC 850 / asctime, exact
# spacing, month-length and leap-year aware for the 4-digit
# year forms) are valid; anything else present -- ISO 8601,
# US numeric, a missing weekday, a 2-digit IMF year, no GMT,
# an impossible calendar value, or repeated Date fields
# comma-combined into one unparseable value (strict口径,
# like duplicated Age) -- is invalid.  One strictness beyond
# the core: 29 Feb in the RFC 850 two-digit-year form is
# refused (its leap status depends on the century reading);
# that one day in that legacy form is no-store, never a
# guessed grant.  Weekday-vs-date agreement is not checked,
# same as the core parser.
map $upstream_http_date $entry_date_invalid {{
    ""      0;
    ~*^\\s*(Mon|Tue|Wed|Thu|Fri|Sat|Sun),\\x20((0[1-9]|[12][0-9]|3[01])\\x20(Jan|Mar|May|Jul|Aug|Oct|Dec)\\x20(?!0000)[0-9][0-9][0-9][0-9]|(0[1-9]|[12][0-9]|30)\\x20(Apr|Jun|Sep|Nov)\\x20(?!0000)[0-9][0-9][0-9][0-9]|(0[1-9]|1[0-9]|2[0-8])\\x20Feb\\x20(?!0000)[0-9][0-9][0-9][0-9]|29\\x20Feb\\x20(?!0000)([0-9][0-9](0[48]|[2468][048]|[13579][26])|([02468][048]|[13579][26])00))\\x20([01][0-9]|2[0-3]):[0-5][0-9]:([0-5][0-9]|60)\\x20GMT\\s*$ 0;
    ~*^\\s*(Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday),\\x20((0[1-9]|[12][0-9]|3[01])-(Jan|Mar|May|Jul|Aug|Oct|Dec)|(0[1-9]|[12][0-9]|30)-(Apr|Jun|Sep|Nov)|(0[1-9]|1[0-9]|2[0-8])-Feb)-[0-9][0-9]\\x20([01][0-9]|2[0-3]):[0-5][0-9]:([0-5][0-9]|60)\\x20GMT\\s*$ 0;
    ~*^\\s*(Mon|Tue|Wed|Thu|Fri|Sat|Sun)\\x20((Jan|Mar|May|Jul|Aug|Oct|Dec)\\x20(\\x20[1-9]|0[1-9]|[12][0-9]|3[01])|(Apr|Jun|Sep|Nov)\\x20(\\x20[1-9]|0[1-9]|[12][0-9]|30)|Feb\\x20(\\x20[1-9]|0[1-9]|1[0-9]|2[0-8]))\\x20([01][0-9]|2[0-3]):[0-5][0-9]:([0-5][0-9]|60)\\x20(?!0000)[0-9][0-9][0-9][0-9]\\s*$ 0;
    ~*^\\s*(Mon|Tue|Wed|Thu|Fri|Sat|Sun)\\x20Feb\\x2029\\x20([01][0-9]|2[0-3]):[0-5][0-9]:([0-5][0-9]|60)\\x20(?!0000)([0-9][0-9](0[48]|[2468][048]|[13579][26])|([02468][048]|[13579][26])00)\\s*$ 0;
    default 1;
}}
# A Trailer announcement (guard fields may arrive after
# the body, judged by nobody at header time) and an SSE
# stream (normalised text/event-stream essence; a live
# stream is not a cacheable representation) are anti-cache
# too, like the core/Worker forms: never stored, emitted
# no-store.  The Trailer field itself is hidden below.
map $upstream_http_trailer $entry_has_trailer {{
    ""      0;
    default 1;
}}
map $upstream_http_content_type $entry_is_sse {{
    ~*^\\s*text/event-stream\\s*(;|$) 1;
    default 0;
}}
map "$entry_conn_set_cookie_vary:$entry_vary_unkeyable:$entry_has_expires:$entry_resp_pragma_no_cache:$entry_date_invalid:$entry_has_trailer:$entry_is_sse"
    $entry_anti_cache {{
    ~1      1;
    default 0;
}}
map "$entry_cc_dup_lifetime:$entry_dup_age:$entry_cc_malformed" $entry_dup_header {{
    ~1      1;
    default 0;
}}
# Stale permission, aligned with the core cache policy: stale
# serving is opt-in.  must-revalidate / proxy-revalidate and
# stale-if-error=0 FORBID it; only an explicit stale-if-error=N
# (N>0) grants it for dynamic responses.  nginx honours a
# smaller upstream stale-if-error window in its cache ageing,
# but a huge N (or none, for synthesised static) has no nginx
# hard cap: the store-time purge at the top of this file is
# the cap, and without it stale is unbounded.  Do NOT
# proxy_ignore_headers Cache-Control, or that protection (and
# no-store/private/no-cache) is silently switched off.
# Token boundaries align with the core parser: a directive
# counts only as a whole comma-separated token (x-must-
# revalidate / must-revalidatefoo / x-stale-if-error do not),
# and spaces around "=", a quoted value and leading zeros are
# tolerated exactly as parse_cache_control tolerates them
# (stale-if-error = "060" is explicit stale, = "00" is zero).
map $upstream_http_cache_control $entry_cc_must_revalidate {{
    ~*(^|,)\\s*(must-revalidate|proxy-revalidate)\\s*(=|,|$) 1;
    default 0;
}}
# Only the well-formed value shapes count here (bare digits
# or a properly closed quoted digit string, then comma/end):
# stale-if-error=60 junk / ="60"junk / =60; is malformed
# (guard above: never stored, emitted no-store), never an
# explicit stale grant or a stale=0 read at its prefix.
map $upstream_http_cache_control $entry_cc_explicit_stale {{
    ~*(^|,)\\s*stale-if-error\\s*=\\s*(0*[1-9][0-9]*|\\x220*[1-9][0-9]*\\x22)\\s*(,|$) 1;
    default 0;
}}
map $upstream_http_cache_control $entry_cc_stale_zero {{
    ~*(^|,)\\s*stale-if-error\\s*=\\s*(0+|\\x220+\\x22)\\s*(,|$) 1;
    default 0;
}}
# 1 = must not enter the stale cache at all (strict: such a
# response is not stored here, so it can never be served stale;
# the core proxy may still fresh-cache must-revalidate static).
map "$entry_cc_must_revalidate:$entry_cc_explicit_stale:$entry_cc_stale_zero"
    $entry_stale_forbidden {{
    ~^1:0:  1;
    ~:1$    1;
    default 0;
}}
map $entry_cc_explicit_stale $entry_no_explicit_stale {{
    1       0;
    default 1;
}}
# Header error test uses the FINAL status: a stale static copy
# served across a handover blip is a 200 to the visitor, not the
# upstream 502 that triggered it, and must not be forced no-store.
map $status $entry_is_error {{
    ~^[4-9] 1;
    default 0;
}}
# The synthesised static grant is status-200 only, like the
# core/Worker/Caddy forms: a static 201/204/206/3xx with no
# upstream Cache-Control gets no-store, never an invented
# public grant (explicit upstream Cache-Control below still
# passes through on those statuses).
map $status $entry_status_200 {{
    200     1;
    default 0;
}}
# Storage guard uses the LAST upstream status ($upstream_status
# lists every try, e.g. "502, 200" after a successful retry).
map $upstream_status $entry_upstream_is_error {{
    ~(^|, )[4-9][0-9][0-9]$ 1;
    default 0;
}}
map $upstream_cache_status $entry_cache_stale {{
    STALE    1;
    UPDATING 1;
    default  0;
}}
# Dynamic: passthrough only for a successful upstream header
# with no request no-store, no duplicated/malformed lifetime
# (see $entry_dup_header above), no Connection nomination
# of Cache-Control (a nominated grant is absent) and no
# anti-cache guard tripped (last field, $entry_anti_cache).
map "$entry_is_error:$entry_has_upstream_cc:$entry_req_no_store:$entry_dup_header:$entry_conn_cc:$entry_anti_cache"
    $entry_dynamic_cc {{
    "0:1:0:0:0:0" $upstream_http_cache_control;
    default     "no-store";
}}
# Static: public only for 0:0:0:1:0:0:0:0:0:0:0:1 (not stale,
# no error, no upstream header, GET/HEAD, no Cookie, no
# Authorization, no Set-Cookie, no request no-store, no
# duplicated/malformed lifetime, no nominated Cache-Control,
# no anti-cache guard, status exactly 200) -- or the same
# with a nominated Cache-Control treated as absent
# (0:0:1:1:0:0:0:0:0:1:0:1, synthesised grant like core);
# a stale copy gets max-age=0 + must-revalidate and NO new
# stale-if-error window (a map cannot compute the remaining
# window, and re-issuing a full 3600 would reset the
# downstream stale clock on every stale serve, defeating
# the purge hard cap above; never under request no-store);
# a successful, non-nominated upstream header passes through
# on any status; else no-store.
map "$entry_cache_stale:$entry_is_error:$entry_has_upstream_cc:$entry_method_cacheable:$entry_has_cookie:$entry_has_authorization:$entry_has_set_cookie:$entry_req_no_store:$entry_dup_header:$entry_conn_cc:$entry_anti_cache:$entry_status_200"
    $entry_static_cc {{
    "0:0:0:1:0:0:0:0:0:0:0:1" "public, max-age=300, stale-if-error=3600";
    "0:0:1:1:0:0:0:0:0:1:0:1" "public, max-age=300, stale-if-error=3600";
    ~^1:0:[^:]*:[^:]*:[^:]*:[^:]*:[^:]*:0:0:[^:]*:0:[^:]*$ "max-age=0, must-revalidate";
    ~^0:0:1:[^:]*:[^:]*:[^:]*:[^:]*:0:0:0:0:[^:]*$         $upstream_http_cache_control;
    default               "no-store";
}}

upstream duty {{
    server {urlsplit(duty).netloc or duty} max_fails=2 fail_timeout=10s;
    # Keepalive pool to the CURRENT duty only; graceful reload
    # drains the old pool instead of pinning traffic to old duty.
    keepalive 16;
    keepalive_timeout 30s;
}}

server {{
    listen 443 ssl;
    # IPv6 visitors too (dual-stack pair; on a host with no IPv6
    # at all, delete this line -- nginx refuses to start when it
    # cannot bind [::]).
    listen [::]:443 ssl;
    server_name {public_host};
    # Underscore identity spellings (X_Real_IP, Client_IP,
    # X_Forwarded_Scheme, ...) are ignored, never passed
    # upstream (see header).  This is also the nginx default;
    # it is spelled out so a global "on" cannot silently
    # resurrect the spoofed-identity hole in this entry.
    underscores_in_headers off;
    # CONNECT (no tunnelling) and TRACE (no echo) are
    # refused in every entry form (core/Worker/templates),
    # always no-store; other legal-token methods proxy.
    add_header Cache-Control "no-store" always;
    if ($request_method ~ "^(CONNECT|TRACE)$") {{
        return 501;
    }}
    # Request target origin-form only (OPTIONS * excepted):
    # absolute-form, network-path //host, fragment-
    # bearing and backslash targets are refused, never
    # reinterpreted against the duty machine or keyed
    # under a spelling invalidation would miss (core
    # proxy same口径; $request_uri is the RAW target --
    # location matching and $uri are decoded/normalised,
    # and proxy_pass without a URI part forwards the raw
    # spelling, so the judgement must run on the raw one).
    if ($request_uri ~* "^[a-z][a-z0-9+.-]*://|^//|#|\\\\") {{
        return 400;
    }}
    # Dot piece in the visitor PATH, core/Worker口径: a
    # piece that is exactly "." / ".." (plain or %2e
    # spelling) at a piece boundary -- literal "/" or an
    # encoded separator %2f/%5c (split FIRST, so params
    # before the separator do not shield it: /a;b%2f..
    # refused) -- followed by its own ;params (";" or
    # %3b), another boundary, the query or the end:
    # /a/../b, /a/..;x/b, /a/..%3bx/b, /a%2f../b all
    # 400 before any location/cache/backend contact.
    # The [^?] prefix confines the judgement to the path
    # part (dots in the query are data).  Near misses
    # stay legal: a dot inside its own piece's params
    # (/a;..%2fb, /a;b%2f;.., /a/;.. -- ";" is not a
    # piece boundary), ...;x / ..a;x / .hidden (head not
    # exactly ./..), a%2fb and a bare /%2f.
    if ($request_uri ~* "^[^?]*?(?:/|%2f|%5c)(?:\\.|%2e){{1,2}}(?:;|%3b|/|%2f|%5c|\\?|$)") {{
        return 400;
    }}
    # ssl_certificate / ssl_certificate_key: your existing certs.

    # Entry-local health: answered here, contacts NO backend.
    # Point uptime monitoring at this path on the public entry,
    # never at a machine's direct link.
    location = /__tribox_entry_health {{
        access_log off;
        default_type application/json;
        add_header Cache-Control "no-store" always;
        return 200 '{{"ok":true}}';
    }}

    # Degradation page, never cached (see location / below).
    error_page 502 503 504 = @degraded;
    location @degraded {{
        default_type text/html;
        add_header Cache-Control "no-store" always;
        add_header Retry-After 5 always;
        return 503 "<h1>稍等一下，马上回来</h1><p>服务正在交班，请过几秒刷新。</p>";
    }}

    location / {{
        proxy_pass https://duty;
        proxy_http_version 1.1;
        # Host + SNI name the DUTY machine (platforms route by
        # Host/SNI); the visitor's Host is X-Forwarded-Host.
        # Rewrite script: keep in sync with the server line.
        proxy_set_header Host {duty_hostport};
        proxy_set_header X-Forwarded-Host $host;
        proxy_ssl_server_name on;
        proxy_ssl_name {duty_host};
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        # Visitor-supplied identity fields are cleared, never
        # forwarded: RFC 7239 Forwarded (for=/host=/proto=)
        # and Proxy-Connection (its nominations of arbitrary
        # headers are the template limitation in the header).
        proxy_set_header Forwarded "";
        proxy_set_header Proxy-Connection "";
        proxy_set_header Trailer "";
        proxy_set_header Expect "";
        # Visitor identity-header family: deleted, never
        # forwarded (same list every entry form).
        proxy_set_header X-Real-IP "";
        proxy_set_header X-Client-IP "";
        proxy_set_header Client-IP "";
        proxy_set_header CF-Connecting-IP "";
        proxy_set_header True-Client-IP "";
        proxy_set_header Fastly-Client-IP "";
        proxy_set_header X-Forwarded-Port "";
        proxy_set_header X-Forwarded-Ssl "";
        proxy_set_header X-Forwarded-Server "";
        proxy_set_header X-Forwarded-Scheme "";
        proxy_set_header X-Forwarded-Protocol "";
        proxy_set_header X-Original-Host "";
        proxy_set_header X-Original-URL "";
        proxy_hide_header Proxy-Connection;
        proxy_hide_header Trailer;
        # Underscore guard/framing/identity variants
        # hidden from the visitor (Cache_Control,
        # Set_Cookie, Content_Length, X_Real_IP, ...):
        # a folding downstream stack must never read
        # one as the canonical guard this entry judged.
{underscore_hide_lines}
        # Empty/blank Cookie/Authorization are cleared, real
        # values forwarded unchanged (mapped values above).
        proxy_set_header Cookie $entry_cookie_fwd;
        proxy_set_header Authorization $entry_authorization_fwd;
        # Expires hidden (any Expires already forces no-store
        # here; an exactly-empty one must not leak downstream
        # -- see the empty-field limitation in the header).
        # Date hidden and re-added from $entry_date_out:
        # exactly one Date (upstream's, or $date_gmt when
        # the upstream Date was empty/absent).
        proxy_hide_header Expires;
        proxy_hide_header Date;
        add_header Date $entry_date_out always;
        # WebSocket / long connections: pinned to the duty they
        # started on; clients reconnect after handover.  Plain
        # requests keep upstream keepalive (empty Connection).
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection $connection_upgrade;
        proxy_connect_timeout 5s;
        proxy_read_timeout 120s;   # > your SSE heartbeat interval
        # Passive retry during the handover instant.  nginx does
        # not retry non-idempotent requests once sent (leave
        # proxy_next_upstream non_idempotent OFF): GET/HEAD retry
        # and land on the new duty after reload; a sent write
        # body is never replayed.
        proxy_next_upstream error timeout http_502 http_503 http_504;
        proxy_next_upstream_tries 3;
        proxy_next_upstream_timeout 5s;
        # Cache: a dynamic response enters the cache ONLY when
        # upstream explicitly sends stale-if-error=N (N>0);
        # public/max-age alone is never stored (and so never
        # served stale), and must-revalidate / stale-if-error=0
        # are never stored either ($entry_stale_forbidden).
        # Personalised/Set-Cookie/error responses never store.
        proxy_cache entry_cache;
        # Cache key aligned with the core proxy key
        # (host, path+query, Accept-Encoding): the nginx
        # default key omits Accept-Encoding, so a gzip variant
        # could be served to an identity-only visitor (and a
        # second Host sharing this cache would collide).
        proxy_cache_key "$scheme|$host|$request_uri|$http_accept_encoding";
        proxy_cache_methods GET HEAD;
        proxy_cache_valid 200 1s;  # only if upstream gave no max-age
        proxy_cache_use_stale error timeout
            http_502 http_503 http_504;
        proxy_cache_revalidate on;
        proxy_cache_background_update off;
        proxy_cache_lock on;
        # Request no-cache/Pragma/no-store revalidates at the
        # duty machine (bypass); request no-store and duplicated
        # lifetime directives are additionally never stored.
        proxy_cache_bypass $entry_has_cookie $entry_has_authorization
            $entry_req_revalidate;
        proxy_no_cache $entry_has_cookie $entry_has_authorization
            $entry_has_set_cookie $entry_upstream_is_error
            $entry_no_explicit_stale $entry_stale_forbidden
            $entry_req_no_store $entry_dup_header
            $entry_anti_cache $entry_conn_cache_headers;
        # The header follows $entry_dynamic_cc: >=400 no-store,
        # successful upstream Cache-Control passes through, and
        # no upstream header defaults to no-store (never let a
        # browser/CDN heuristically cache a dynamic page).
        # proxy_hide_header is REQUIRED: add_header alone would
        # leave the upstream field in place and emit TWO
        # Cache-Control fields (upstream + computed), so a
        # no-store override could be undone by the upstream
        # public/max-age field beside it.  Hide + add = exactly
        # one field, the computed replacement, like the core.
        proxy_hide_header Cache-Control;
        add_header Cache-Control $entry_dynamic_cc always;
    }}

    location ~* \\.(css|js|mjs|png|jpe?g|gif|svg|webp|ico|woff2?|ttf|map|txt|xml|avif)$ {{
        proxy_pass https://duty;
        # Same upstream wiring as location / (this block used to
        # miss it): HTTP/1.1 + cleared Connection so the duty
        # keepalive pool is actually used, forwarded headers so
        # the app sees the real visitor, and bounded timeouts so
        # a hung duty cannot pin static requests forever.
        proxy_http_version 1.1;
        # Host + SNI name the DUTY machine (see location /);
        # rewrite script keeps all three kinds in sync.
        proxy_set_header Host {duty_hostport};
        proxy_set_header X-Forwarded-Host $host;
        proxy_ssl_server_name on;
        proxy_ssl_name {duty_host};
        proxy_set_header Connection "";
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        # Same identity clearing as location / (see there).
        proxy_set_header Forwarded "";
        proxy_set_header Proxy-Connection "";
        proxy_set_header Trailer "";
        proxy_set_header Expect "";
        # Visitor identity-header family: deleted, never
        # forwarded (same list every entry form).
        proxy_set_header X-Real-IP "";
        proxy_set_header X-Client-IP "";
        proxy_set_header Client-IP "";
        proxy_set_header CF-Connecting-IP "";
        proxy_set_header True-Client-IP "";
        proxy_set_header Fastly-Client-IP "";
        proxy_set_header X-Forwarded-Port "";
        proxy_set_header X-Forwarded-Ssl "";
        proxy_set_header X-Forwarded-Server "";
        proxy_set_header X-Forwarded-Scheme "";
        proxy_set_header X-Forwarded-Protocol "";
        proxy_set_header X-Original-Host "";
        proxy_set_header X-Original-URL "";
        proxy_hide_header Proxy-Connection;
        proxy_hide_header Trailer;
        # Underscore guard/framing/identity variants
        # hidden from the visitor (Cache_Control,
        # Set_Cookie, Content_Length, X_Real_IP, ...):
        # a folding downstream stack must never read
        # one as the canonical guard this entry judged.
{underscore_hide_lines}
        # Empty/blank Cookie/Authorization are cleared, real
        # values forwarded unchanged (mapped values above).
        proxy_set_header Cookie $entry_cookie_fwd;
        proxy_set_header Authorization $entry_authorization_fwd;
        # Expires hidden (any Expires already forces no-store
        # here; an exactly-empty one must not leak downstream
        # -- see the empty-field limitation in the header).
        # Date hidden and re-added from $entry_date_out:
        # exactly one Date (upstream's, or $date_gmt when
        # the upstream Date was empty/absent).
        proxy_hide_header Expires;
        proxy_hide_header Date;
        add_header Date $entry_date_out always;
        proxy_connect_timeout 5s;
        proxy_read_timeout 120s;
        proxy_next_upstream error timeout http_502 http_503 http_504;
        proxy_next_upstream_tries 3;
        proxy_next_upstream_timeout 5s;
        # Static cache + stale-if-error: fresh hits contact no
        # backend; across a handover blip visitors get the stale
        # copy instead of an error.  The stale window is bounded
        # by the REQUIRED store-time purge at the top of this
        # file (~66m after storing, however often accessed);
        # nginx itself has no hard stale-age cap and inactive=
        # is access-based, so without that purge stale serving
        # here is unbounded -- see the header.  An explicit
        # upstream stale-if-error=N smaller than that is also
        # honoured by nginx cache ageing (Age/Date deducted),
        # and must-revalidate / stale-if-error=0 responses are
        # not stored at all ($entry_stale_forbidden).
        # No `updating` stale (that would serve stale while
        # revalidating) and no background update (that could
        # contact a machine after handover with no visitor).
        # proxy_cache_lock collapses a thundering herd of
        # revalidations into one duty request.
        proxy_cache entry_cache;
        # Same key as location / and the core proxy: Host and
        # Accept-Encoding included, so encoding variants and
        # virtual hosts never share a cached static body.
        proxy_cache_key "$scheme|$host|$request_uri|$http_accept_encoding";
        proxy_cache_methods GET HEAD;
        proxy_cache_valid 200 5m;
        proxy_cache_use_stale error timeout
            http_502 http_503 http_504;
        proxy_cache_revalidate on;
        proxy_cache_background_update off;
        proxy_cache_lock on;
        # Personalised requests bypass and are never stored; a
        # Set-Cookie or >=400 response is never stored either
        # (nginx also refuses Set-Cookie/private/no-store by
        # default -- do not proxy_ignore_headers those away).
        # Request no-cache/Pragma/no-store revalidates at the
        # duty machine (bypass); request no-store and duplicated
        # lifetime directives are additionally never stored.
        proxy_cache_bypass $entry_has_cookie $entry_has_authorization
            $entry_req_revalidate;
        proxy_no_cache $entry_has_cookie $entry_has_authorization
            $entry_has_set_cookie $entry_upstream_is_error
            $entry_stale_forbidden $entry_req_no_store
            $entry_dup_header $entry_anti_cache
            $entry_conn_cache_headers;
        # Header per $entry_static_cc: public only for static
        # GET/HEAD without Cookie/Authorization/Set-Cookie and
        # without an upstream header; >=400 always no-store.
        # Hide the upstream field so add_header REPLACES it
        # (exactly one Cache-Control reaches the visitor).
        proxy_hide_header Cache-Control;
        add_header Cache-Control $entry_static_cc always;
    }}
}}
"""


def _separator_spellings(name: str) -> list:
    """Every "-"/"_" spelling of a hyphenated header name.

    Caddy deletes request headers by exact name only, so the
    mixed spellings (``X-Real_IP``, ``X_Real-IP``) that a
    CGI/PHP-style stack folds into the same variable as
    ``X-Real-IP`` must each be enumerated -- deleting only
    the all-hyphen and all-underscore forms leaves the mixed
    ones to resurrect the spoofed identity.  Canonical
    (all-hyphen) first, all-underscore last."""
    parts = name.split("-")
    spellings = []
    for mask in range(1 << (len(parts) - 1)):
        spelling = parts[0]
        for i, part in enumerate(parts[1:]):
            spelling += ("_" if mask >> i & 1 else "-") + part
        spellings.append(spelling)
    spellings.sort(key=lambda s: (s.count("_") == len(parts) - 1,
                                  s.count("_"), s))
    return spellings


def _underscore_variant_spellings() -> list:
    """Every non-canonical "-"/"_" spelling of every
    TEMPLATE_GUARD_NAMES entry, de-duplicated, in name
    order -- the response-side hide/delete list for the
    nginx/Caddy templates (core/Worker delete by
    normalised name over whatever fields are present)."""
    spellings = []
    for name in TEMPLATE_GUARD_NAMES:
        for spelling in _separator_spellings(name):
            if spelling != name and spelling not in spellings:
                spellings.append(spelling)
    return spellings


def render_caddy(upstreams: dict, public_host: str) -> str:
    # Same id/hostname/public-host charset口径 as nginx:
    # public_host is the bare site address and duty the bare
    # reverse_proxy upstream below, so neither may carry
    # whitespace or Caddyfile punctuation.
    upstreams, public_host = _validated_render_inputs(
        upstreams, public_host)
    duty = next(iter(upstreams.values()), "https://machine-a.example.com")
    # Identity-header deletions for every branch: every
    # "-"/"_" spelling of every identity name, plus every
    # non-canonical spelling of X-Forwarded-For/-Host/-Proto
    # (the canonical Host/Proto are overwritten by header_up
    # below and canonical X-Forwarded-For is Caddy's own).
    delete_names = []
    for name in IDENTITY_HEADERS:
        delete_names += _separator_spellings(name)
    for extra in ("X-Forwarded-For", "X-Forwarded-Host",
                  "X-Forwarded-Proto"):
        delete_names += [s for s in _separator_spellings(extra)
                         if s != extra]
    identity_delete_lines = "\n".join(
        f"            header_up -{s}" for s in delete_names)
    # Response-side underscore guard variants: deleted by
    # header_down in every branch, excluded from every
    # copied response, and intercepted to no-store in the
    # static/dynamic branches (a Set_Cookie/Cache_Control
    # variant must not ride beside a synthesised or
    # passed-through grant with its guard deleted).
    variant_spellings = _underscore_variant_spellings()
    # Trailer (single word, no separator variant) rides
    # along: deleted both directions and excluded from
    # copied responses in every branch, and intercepted
    # to no-store below (guard fields may arrive after
    # the body, judged by nobody at header time).
    variant_delete_lines = "\n".join(
        [f"            header_down -{s}"
         for s in variant_spellings]
        + ["            header_down -Trailer"])
    # Request-side variant deletes, minus the identity /
    # X-Forwarded-* spellings identity_delete_lines
    # already enumerates (no duplicate header_up lines).
    _already_up = set(delete_names)
    variant_up_delete_lines = "\n".join(
        [f"            header_up -{s}"
         for s in variant_spellings if s not in _already_up]
        + ["            header_up -Trailer"])
    variant_exclude = " ".join(variant_spellings + ["Trailer"])
    variant_intercept_blocks = "\n".join(
        f"            @underscore_guard_{i} header {spelling} *\n"
        f"            handle_response @underscore_guard_{i} {{\n"
        f"                copy_response_headers {{\n"
        f"                    exclude Cache-Control {spelling}\n"
        f"                }}\n"
        f'                header Cache-Control "no-store"\n'
        f"                copy_response\n"
        f"            }}"
        for i, spelling in enumerate(variant_spellings))

    def forced_no_store_branch(matcher_defs: str,
                               matcher_name: str) -> str:
        """A whole reverse_proxy branch that can only ever
        answer no-store (request no-store / malformed
        request Cache-Control, GET/HEAD with a body)."""
        return f"""    {matcher_defs}
    handle @{matcher_name} {{
        reverse_proxy {duty} {{
            fail_duration 10s
            max_fails 2
            lb_try_duration 5s
            lb_try_interval 300ms
            header_up Host {{upstream_hostport}}
            header_up X-Forwarded-Host {{host}}
            header_up X-Forwarded-Proto {{scheme}}
            header_up -Forwarded
            header_up -Proxy-Connection
            header_up -Expect
{identity_delete_lines}
{variant_up_delete_lines}
{variant_delete_lines}
            transport http {{
                dial_timeout 5s
                response_header_timeout 30s
                read_timeout 120s
            }}
            handle_response {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
        }}
    }}
"""

    get_head_body_branches = (
        forced_no_store_branch(
            "@request_underscore_cc {\n"
            "        header Cache_Control *\n"
            "    }", "request_underscore_cc")
        + "\n"
        + forced_no_store_branch(
            "@get_head_body_cl {\n"
            "        method GET HEAD\n"
            "        header_regexp Content-Length "
            "^0*[1-9][0-9]*$\n"
            "    }", "get_head_body_cl")
        + "\n"
        + forced_no_store_branch(
            "@get_head_body_te {\n"
            "        method GET HEAD\n"
            "        header Transfer-Encoding *\n"
            "    }", "get_head_body_te"))
    return f"""# Visitor entry (Caddy) -- generated by entry_proxy.py --init.
# Public name: {public_host}  (the ONLY address you publish)
#
# Rules baked in -- do not "improve" them away:
# * ONE upstream: the current duty machine, rewritten from the
#   keeper-pushed target (fence/expiry validated, e.g. by
#   entry_proxy.py --check-target) followed by a graceful reload.
#   Floor-reset protocol: ordering is (fence, at)
#   lexicographic -- a HIGHER fence outranks any at,
#   including a far-future at accepted before a clock
#   correction; never compare at across fences, or the
#   keeper's fence-bump recovery push (new fence, at=now)
#   is refused as stale and traffic sticks on the old duty.
#   All SIX reverse_proxy blocks below (request-no-store,
#   request-Cache_Control, GET/HEAD-with-body x2, static,
#   dynamic) name the SAME duty; a rewrite must replace
#   all six occurrences and
#   keep their options in sync.
#   header_up Host {{upstream_hostport}} names the duty machine
#   (platforms route by Host/SNI -- Caddy derives SNI from the
#   upstream address); the visitor's Host is X-Forwarded-Host.
#   Ready gating: rewrite ONLY on "ready": true or after a first
#   real GET/HEAD trial to the new duty succeeds; while pending,
#   keep serving the old duty (prewarm overlap).  Graceful reload
#   drains in-flight/long connections on the old duty; new
#   connections land on the new one.
# * NO active health checks: do NOT set health_uri / health_port /
#   health_interval.  Caddy only actively probes when configured;
#   probing resting machines wakes them.  Passive failure only
#   (fail_duration/max_fails below react to real visitor traffic).
# * Never add resting machines as extra upstreams for failover:
#   Caddy would send them real traffic = waking them.
# * DNS for {public_host} points at THIS entry; TTL 60s is plenty
#   because the entry address is stable across handovers.
# * Cache-Control aligned with entry_proxy.cache_control_for,
#   enforced by the handle_response blocks (first match wins):
#   a request no-store -- or a MALFORMED request lifetime
#   (max-age=-5 / junk after the value), judged strictest
#   exactly like no-store -- is split FIRST by request
#   matcher into
#   its own branch, whose handle_response excludes the upstream
#   Cache-Control and forces no-store on EVERY response,
#   errors included (a dynamic no-store request must never be
#   answered with the upstream public/max-age grant); a final
#   status of 400-999 (@error 4xx-9xx, static and dynamic
#   branches) -> no-store (overrides upstream -- a duty
#   answering 600-999 is an error here, never a grant
#   passthrough); a successful
#   upstream Cache-Control passes through -- including
#   must-revalidate and stale-if-error=0/N, which downstream
#   caches must obey -- EXCEPT a duplicated lifetime directive
#   or a malformed one (max-age=-5 / =abc / bare, and junk
#   after the value: stale-if-error=0 junk, ="0" junk, =0;,
#   max-age=300 junk -- only bare digits or a properly closed
#   quoted digit string, spaces around "=" and leading zeros
#   allowed, is well-formed), which the
#   header_down regexp rewrites to no-store, and a duplicated
#   (comma-combined) Age, which the @dup_age response matcher
#   intercepts to no-store: none of those may pass through
#   for a downstream cache to read at its loosest.  (Caddy
#   response matchers/header_down see each field value; the
#   core/Worker forms also collapse across repeated fields.)
#   Anti-cache intercepts (@expires/@pragma_no_cache/
#   @conn_anti/@proxy_conn_anti/@vary_any, before
#   @upstream_cc in both branches) force no-store for any
#   Expires, a response Pragma: no-cache, a Connection/
#   Proxy-Connection nomination of Set-Cookie/Vary/
#   Cache-Control, or any Vary: matchers cannot do
#   Expires-Date arithmetic (core/Worker cap a still-valid
#   Expires and no-store only an expired/invalid one), and
#   RE2 has no lookahead to exempt a Vary: Accept-Encoding-
#   only response, so the strict口径 applies here.
#   Otherwise only static GET/HEAD with no Cookie/
#   Authorization request headers and no Set-Cookie response
#   header gets a short public cache, and dynamic/
#   personalised responses default to no-store.
# * Underscore guard variants + GET/HEAD body: every
#   underscore/mixed spelling of the guard/framing/identity
#   fields (Cache_Control, Set_Cookie, Content_Length,
#   X_Real_IP, ...) is deleted on the response side in
#   every branch (header_down -Name, excluded from copied
#   headers) and intercepted to no-store in the static/
#   dynamic branches, so a personalised/no-store signal
#   spelled with "_" cannot ride beside a grant with its
#   guard deleted (core/Worker judge by normalised name).
#   GET/HEAD carrying a body (non-zero Content-Length or
#   any Transfer-Encoding) is split into its own forced
#   no-store branches before static/dynamic: the
#   body-variant response is never granted, and Caddy
#   core stores nothing either way.
# * Stale serving: Caddy core has NO response cache, so this
#   template never serves stale itself and a dynamic
#   public/max-age response can never be resurrected here.  If
#   you add a cache plugin or put a CDN in front, it must follow
#   the core policy exactly: stale only for static assets or an
#   explicit upstream stale-if-error=N>0, never for
#   must-revalidate / stale-if-error=0, Age/Date deducted, and
#   dynamic public/max-age alone never enters the stale cache.
# * Forwarded identity: the visitor's RFC 7239 Forwarded field
#   and Proxy-Connection field are deleted in every branch
#   (header_up -Forwarded / -Proxy-Connection);
#   X-Forwarded-Host/Proto are set by this entry.  The whole
#   visitor identity-header family is deleted the same way in
#   every branch (delete-only口径, every entry form):
#   X-Real-IP, X-Client-IP, Client-IP, CF-Connecting-IP,
#   True-Client-IP, Fastly-Client-IP, X-Forwarded-Port,
#   X-Forwarded-Ssl, X-Forwarded-Server, X-Forwarded-Scheme,
#   X-Forwarded-Protocol, X-Original-Host, X-Original-URL --
#   no X-Real-IP is synthesised from the observed IP either.
#   Every "-"/"_" spelling of every identity name (all-
#   underscore X_Real_IP, mixed X-Real_IP / X_Real-IP, and
#   the non-canonical X-Forwarded_For / X_Forwarded-Host /
#   ... forms) is enumerated and deleted by name in every
#   branch too -- Caddy deletes by exact name only, and a
#   CGI/PHP-style stack folds every separator variant into
#   the same variable as the hyphen form, resurrecting the
#   spoofed identity beside the deleted original.
# * Empty-valued fields: a Cache-Control that is empty after
#   trimming (spaces/commas only) counts as ABSENT here
#   (@upstream_cc requires a non-space, non-comma character),
#   so it falls through to the static grant / dynamic
#   no-store and is excluded from the copied headers -- an
#   empty Cache-Control is never emitted.  Empty Expires /
#   Set-Cookie response fields still match their @expires /
#   @set_cookie presence matchers (no-store), an empty Date
#   matches @bad_date_shape, and empty Cookie/Authorization
#   request fields still exclude the static branch, like
#   the core/Worker forms.
# * Write invalidation: Caddy core has no response cache, so
#   nothing is stored here to invalidate; but a successful
#   write also cannot invalidate copies a downstream
#   browser/CDN already holds (the core proxy and Worker
#   form invalidate their own cache on a 2xx/3xx write --
#   target URI plus same-origin Location/Content-Location,
#   all Accept-Encoding variants).  If a CDN sits in front
#   of this entry, its purge/invalidation on writes is the
#   operator's to wire, or use the core/Worker entry.
# * TEMPLATE LIMITATION (invalid Date): a response matcher
#   here can only match header shapes positively (RE2 has no
#   lookahead and there is no negation in response matchers),
#   so this template cannot判定 the full three-HTTP-date-
#   format validity the core/Worker/nginx forms enforce.
#   @bad_date_shape below intercepts only the certainly-
#   invalid shapes (a Date not starting with a weekday
#   letter: ISO 8601, US numeric, "0", empty); a malformed
#   Date that starts with a weekday name may still pass
#   through with its grant.  Caddy core has no response
#   cache, so nothing is stored here either way -- the
#   residual risk is a downstream cache ageing on that
#   malformed Date.  If that matters, use the core proxy,
#   Worker or nginx form, which no-store an invalid Date.
# * TEMPLATE LIMITATION (nominated headers): matchers can only
#   recognise the KNOWN guard fields (Set-Cookie/Vary/
#   Cache-Control nominations force no-store below).  This
#   template cannot delete an ARBITRARY header named in a
#   visitor/upstream Connection or Proxy-Connection field --
#   a nominated custom header may still pass through.  The
#   core proxy and the Worker form strip nominated fields
#   dynamically; if your app puts anything sensitive in
#   hop-by-hop-nominated headers, use one of those forms.
# * The synthesised static grant is status-200 only (the
#   @status_200 handle_response); a static 201/204/206/3xx
#   with no upstream Cache-Control gets no-store, while an
#   explicit upstream Cache-Control still passes through.
# * Dot piece in the visitor path (@dot_piece below,
#   core/Worker/nginx口径): a piece that is exactly
#   "." / ".." -- plain, %2e-spelled, hidden by its own
#   ;params (/a/..;x/b, /a/..%3bx/b) or spliced by an
#   encoded separator (/a%2f../b, /a;b%2f.. -- params
#   before the separator do not shield it) -- is 400
#   no-store before health/static/dynamic routing.
#   path/path_regexp cannot判定 this: Caddy decodes AND
#   cleans the path before those matchers run, so a
#   plain or encoded-separator dot piece is already
#   resolved away there.  The expression matcher reads
#   {{http.request.orig_uri.path}} instead -- the
#   original path, URL-decoded (%2f -> /, %5c -> \\,
#   %2e -> ., %3b -> ;) but NOT cleaned -- so one
#   decoded-form regexp covers every spelling, and near
#   misses stay legal (a dot inside its own piece's
#   params /a;..%2fb decodes to /a;../b, where ";" is
#   not a piece boundary; ...;x / ..a;x / .hidden, a%2fb
#   and a bare /%2f likewise).  Verify the expression
#   matcher against your caddy binary before deploying
#   (this template is string-asserted in tests; no caddy
#   binary parses it there).
# * TEMPLATE LIMITATION (status outside 400-999): @error
#   covers every final status a response matcher can name
#   here (4xx 5xx 6xx 7xx 8xx 9xx) and forces no-store
#   before @upstream_cc / the static grant, in both the
#   static and dynamic branches (the forced-no-store
#   branches need no matcher: they answer no-store for
#   every status).  It cannot intercept 1xx: interim
#   responses are not final responses for handle_response,
#   and a 101 is the requested-upgrade handshake Caddy/Go
#   passes through -- intercepting it would break
#   WebSocket, so an UNSOLICITED 101 (core/Worker: attempt
#   failure, retry/stale/degraded) is not refused by this
#   template.  A status above 999 / malformed status line
#   is likewise not a final response a matcher can see;
#   it surfaces as a reverse_proxy error instead, which
#   handle_errors below answers no-store 503 -- never a
#   grant passthrough, but also not the core/Worker
#   retry-then-stale path.  Verify with your caddy binary
#   before deploying (this template is string-asserted in
#   tests; no caddy binary parses it there).
# * TEMPLATE LIMITATION (malformed Age / garbage
#   Cache-Control): a duplicated Age is intercepted to
#   no-store (@dup_age), but a single malformed Age
#   (Age: abc) or a Cache-Control with no legal directive
#   (;;; / public junk) cannot be判定 by positive matchers
#   here and may pass through with its grant.  The core
#   proxy and Worker form no-store both and strip a
#   malformed Age; Caddy core stores nothing either way, so
#   the residual risk is a downstream cache.  Use core/
#   Worker if that matters.

{public_host} {{
    # CONNECT (no tunnelling) and TRACE (no echo) are
    # refused in every entry form, always no-store; other
    # legal-token methods proxy.
    @method_reject method CONNECT TRACE
    handle @method_reject {{
        header Cache-Control "no-store"
        respond "method not supported" 501
    }}

    # Dot piece in the visitor path: 400 no-store, before
    # health/static/dynamic routing (core/Worker/nginx
    # same口径 -- see the template header for why this is
    # an expression on the decoded-but-uncleaned original
    # path, not path_regexp).  Decoded form: a piece
    # exactly "." / ".." at a "/" or "\\" boundary,
    # followed by its own ;params, another boundary or
    # the end.  Near misses (dot inside its own piece's
    # params, ...;x, ..a;x, .hidden, a%2fb, bare /%2f)
    # do not match.
    @dot_piece expression `{{http.request.orig_uri.path}}.matches(r'(^|/|\\\\)\\.{{1,2}}(;|/|\\\\|$)')`
    handle @dot_piece {{
        header Cache-Control "no-store"
        respond "bad request" 400
    }}

    # Entry-local health: answered here, contacts NO backend.
    @health {{
        method GET HEAD
        path /__tribox_entry_health
    }}
    handle @health {{
        header Cache-Control "no-store"
        respond `{{"ok":true}}` 200
    }}

    # Request no-store FIRST (before static/dynamic): no cache
    # on the path may store this exchange, so the upstream
    # Cache-Control is excluded and no-store forced on every
    # response from this branch, error responses included.
    @request_no_store {{
        header_regexp Cache-Control (?i)(^|,)\\s*no-store(\\s|,|;|=|$)|{_CC_MALFORMED_RE}
    }}
    handle @request_no_store {{
        reverse_proxy {duty} {{
            # Passive failure handling (real requests only);
            # keep in sync with the branches below.
            fail_duration 10s
            max_fails 2
            lb_try_duration 5s
            lb_try_interval 300ms
            header_up Host {{upstream_hostport}}
            header_up X-Forwarded-Host {{host}}
            header_up X-Forwarded-Proto {{scheme}}
            header_up -Forwarded
            header_up -Proxy-Connection
            header_up -Expect
{identity_delete_lines}
{variant_up_delete_lines}
{variant_delete_lines}
            transport http {{
                dial_timeout 5s
                response_header_timeout 30s
                read_timeout 120s
            }}
            handle_response {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
        }}
    }}

    # GET/HEAD with a body: forced no-store branches (the
    # body-variant response must never be granted/stored
    # under the bodyless URI -- core/Worker/nginx same).
{get_head_body_branches}
    # Static assets eligible for the default public cache: only
    # GET/HEAD, no Cookie/Authorization, and no request
    # no-store (personalised / no-store static requests fall
    # through to the dynamic branch below, whose default is
    # no-store -- a request no-store must never be answered
    # with this branch's synthesised public grant).  Caddy has
    # no response cache, so request no-cache/Pragma needs no
    # matcher here: every request already revalidates at duty.
    @static_cacheable {{
        method GET HEAD
        path *.css *.js *.mjs *.png *.jpg *.jpeg *.gif *.svg *.webp *.ico *.woff *.woff2 *.ttf *.map *.txt *.xml *.avif
        not header Cookie *
        not header Authorization *
        not header Cache_Control *
        not header Accept_Encoding *
        not header_regexp Content-Length ^0*[1-9][0-9]*$
        not header Transfer-Encoding *
        not header_regexp Cache-Control (?i)(^|,)\\s*no-store(\\s|,|;|=|$)|{_CC_MALFORMED_RE}
    }}
    handle @static_cacheable {{
        reverse_proxy {duty} {{
            # Passive failure handling (real requests only).
            fail_duration 10s
            max_fails 2
            # Brief retry across the handover instant (GET/HEAD
            # land on the new duty after reload; verify your
            # Caddy version never replays a sent write body --
            # entry_proxy.py's rule is writes retry only when
            # nothing was sent).
            lb_try_duration 5s
            lb_try_interval 300ms
            header_up Host {{upstream_hostport}}
            header_up X-Forwarded-Host {{host}}
            header_up X-Forwarded-Proto {{scheme}}
            header_up -Forwarded
            header_up -Proxy-Connection
            header_up -Expect
{identity_delete_lines}
{variant_up_delete_lines}
{variant_delete_lines}
            transport http {{
                dial_timeout 5s
                response_header_timeout 30s
                # Long connections/SSE are pinned to their
                # starting duty; keep read timeout above the
                # SSE heartbeat.
                read_timeout 120s
            }}
            # 400-999 (4xx-9xx): never cache an error page
            # past recovery -- 6xx-9xx included, before any
            # grant passthrough below (see the status
            # template limitation in the header).
            # Duplicated lifetime directive or malformed
            # lifetime (max-age=-5 / =abc / bare / junk after
            # the value, e.g. stale-if-error=0 junk or =0;):
            # rewrite the whole Cache-Control to no-store,
            # never pass it
            # through for a downstream cache to read loosely.
            header_down Cache-Control `(?i)^.*((^|,)\\s*max-age\\s*=.*,\\s*max-age\\s*=|(^|,)\\s*s-maxage\\s*=.*,\\s*s-maxage\\s*=|(^|,)\\s*stale-if-error\\s*=.*,\\s*stale-if-error\\s*=|(^|,)\\s*stale-while-revalidate\\s*=.*,\\s*stale-while-revalidate\\s*=|{_CC_MALFORMED_RE}).*$` "no-store"
            # Underscore guard variant present:
            # no-store, variant deleted (see header).
{variant_intercept_blocks}
            @error status 4xx 5xx 6xx 7xx 8xx 9xx
            handle_response @error {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            # Successful upstream Cache-Control passes through.
            # Duplicated (comma-combined) Age: intercept to
            # no-store; a downstream cache reading the
            # smallest Age claim would treat an old response
            # as fresh (core/Worker emit the maximum instead).
            @dup_age header Age *,*
            handle_response @dup_age {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            # Anti-cache intercepts, before @upstream_cc: any
            # Expires, response Pragma: no-cache, a Connection/
            # Proxy-Connection nomination of Set-Cookie/Vary/
            # Cache-Control, or any Vary forces no-store
            # (strict口径 -- see template header).
            # Trailer announcement / SSE stream: no-store,
            # never a grant (core/Worker/nginx same).
            @trailer_announced header Trailer *
            handle_response @trailer_announced {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            @sse_stream header_regexp Content-Type (?i)^\\s*text/event-stream\\s*(;|$)
            handle_response @sse_stream {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            @expires header Expires *
            handle_response @expires {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            @pragma_no_cache header_regexp Pragma (?i)(^|,)\\s*no-cache(\\s|,|;|=|$)
            handle_response @pragma_no_cache {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            @conn_anti header_regexp Connection (?i)(^|,)\\s*(set-cookie|vary|cache-control)\\s*(,|$)
            handle_response @conn_anti {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            @proxy_conn_anti header_regexp Proxy-Connection (?i)(^|,)\\s*(set-cookie|vary|cache-control)\\s*(,|$)
            handle_response @proxy_conn_anti {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            @vary_any header Vary *
            handle_response @vary_any {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            # Certainly-invalid Date shape (does not start
            # with a weekday letter, or empty): no-store,
            # before any grant passthrough.  Partial guard
            # only -- see the invalid-Date template limitation
            # in the header.
            @bad_date_shape header_regexp Date ^([^A-Za-z]|$)
            handle_response @bad_date_shape {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            @upstream_cc header_regexp Cache-Control [^\\s,]
            handle_response @upstream_cc {{
                copy_response
            }}
            # No upstream header but Set-Cookie: personalised,
            # so no shared/public cache.
            @set_cookie header Set-Cookie *
            handle_response @set_cookie {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            # Static status-200 GET/HEAD, clean request, no
            # Set-Cookie, no upstream header: short public cache.
            # stale-if-error lets browsers/CDNs serve the stale
            # copy across a handover blip; Caddy core has no
            # response cache, so server-side stale needs a cache
            # plugin or CDN that honours must-revalidate /
            # stale-if-error=0/N and Age/Date exactly like the
            # core proxy (see header).
            @status_200 status 200
            handle_response @status_200 {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "public, max-age=300, stale-if-error=3600"
                copy_response
            }}
            # Static but not 200 (201/204/206/3xx) and no
            # upstream header reached here: no invented grant.
            handle_response {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
        }}
    }}

    # Everything else: dynamic paths, write methods, and static
    # requests carrying Cookie/Authorization.  Default no-store;
    # only a successful upstream Cache-Control passes through,
    # and >=400 is always no-store.
    handle {{
        reverse_proxy {duty} {{
            # Passive failure handling (real requests only);
            # keep in sync with the branches above.
            fail_duration 10s
            max_fails 2
            lb_try_duration 5s
            lb_try_interval 300ms
            header_up Host {{upstream_hostport}}
            header_up X-Forwarded-Host {{host}}
            header_up X-Forwarded-Proto {{scheme}}
            header_up -Forwarded
            header_up -Proxy-Connection
            header_up -Expect
{identity_delete_lines}
{variant_up_delete_lines}
{variant_delete_lines}
            transport http {{
                dial_timeout 5s
                response_header_timeout 30s
                read_timeout 120s
            }}
            # Duplicated lifetime directive or malformed
            # lifetime (max-age=-5 / =abc / bare / junk after
            # the value, e.g. stale-if-error=0 junk or =0;):
            # rewrite the whole Cache-Control to no-store,
            # never pass it
            # through for a downstream cache to read loosely.
            header_down Cache-Control `(?i)^.*((^|,)\\s*max-age\\s*=.*,\\s*max-age\\s*=|(^|,)\\s*s-maxage\\s*=.*,\\s*s-maxage\\s*=|(^|,)\\s*stale-if-error\\s*=.*,\\s*stale-if-error\\s*=|(^|,)\\s*stale-while-revalidate\\s*=.*,\\s*stale-while-revalidate\\s*=|{_CC_MALFORMED_RE}).*$` "no-store"
            # Underscore guard variant present:
            # no-store, variant deleted (see header).
{variant_intercept_blocks}
            # 400-999 (4xx-9xx) -> no-store, before
            # @upstream_cc below (static branch same).
            @error status 4xx 5xx 6xx 7xx 8xx 9xx
            handle_response @error {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            # Duplicated (comma-combined) Age: intercept to
            # no-store; a downstream cache reading the
            # smallest Age claim would treat an old response
            # as fresh (core/Worker emit the maximum instead).
            @dup_age header Age *,*
            handle_response @dup_age {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            # Anti-cache intercepts, before @upstream_cc: any
            # Expires, response Pragma: no-cache, a Connection/
            # Proxy-Connection nomination of Set-Cookie/Vary/
            # Cache-Control, or any Vary forces no-store
            # (strict口径 -- see template header).
            # Trailer announcement / SSE stream: no-store,
            # never a grant (core/Worker/nginx same).
            @trailer_announced header Trailer *
            handle_response @trailer_announced {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            @sse_stream header_regexp Content-Type (?i)^\\s*text/event-stream\\s*(;|$)
            handle_response @sse_stream {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            @expires header Expires *
            handle_response @expires {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            @pragma_no_cache header_regexp Pragma (?i)(^|,)\\s*no-cache(\\s|,|;|=|$)
            handle_response @pragma_no_cache {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            @conn_anti header_regexp Connection (?i)(^|,)\\s*(set-cookie|vary|cache-control)\\s*(,|$)
            handle_response @conn_anti {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            @proxy_conn_anti header_regexp Proxy-Connection (?i)(^|,)\\s*(set-cookie|vary|cache-control)\\s*(,|$)
            handle_response @proxy_conn_anti {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            @vary_any header Vary *
            handle_response @vary_any {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            # Certainly-invalid Date shape (does not start
            # with a weekday letter, or empty): no-store,
            # before any grant passthrough.  Partial guard
            # only -- see the invalid-Date template limitation
            # in the header.
            @bad_date_shape header_regexp Date ^([^A-Za-z]|$)
            handle_response @bad_date_shape {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
            @upstream_cc header_regexp Cache-Control [^\\s,]
            handle_response @upstream_cc {{
                copy_response
            }}
            handle_response {{
                copy_response_headers {{
                    exclude Cache-Control {variant_exclude}
                }}
                header Cache-Control "no-store"
                copy_response
            }}
        }}
    }}

    # Caddy-level failure (duty unreachable after passive
    # retries, or a >999 / malformed status line that is
    # not a final response @error can match): degradation
    # page, never cached.  An upstream final error
    # RESPONSE (400-999) is handled by @error above instead.
    handle_errors {{
        header Cache-Control "no-store"
        header Retry-After "5"
        respond "<h1>稍等一下，马上回来</h1><p>服务正在交班，请过几秒刷新。</p>" 503
    }}
}}
"""


def render_worker(upstreams: dict, public_host: str) -> str:
    # Same id/hostname/public-host charset口径 as the
    # nginx/Caddy templates, AND the fallback mapping is
    # embedded as an escaped JS string literal (data for
    # JSON.parse), never a template literal an id/URL could
    # break out of -- see _js_string_literal.
    upstreams, public_host = _validated_render_inputs(
        upstreams, public_host)
    mapping = json.dumps(
        upstreams or {"machine-a": "https://machine-a.example.com"},
        indent=2, ensure_ascii=False)
    mapping_literal = _js_string_literal(mapping)
    return f"""// Visitor entry (Cloudflare Worker) -- generated by
// entry_proxy.py --init.  Public name: {public_host}
// (the ONLY address you publish; bind this Worker to that route.)
//
// Rules baked in -- do not "improve" them away:
// * Read-only duty target: the keeper pushes {{"duty","fence","at"}}
//   to KV (binding ENTRY_KV, key "duty") via its entry webhook or
//   a tiny bridge.  This Worker only READS it, validates fence
//   monotonicity + expiry, and fetches the CURRENT duty machine.
// * NO active health checks / cron probing of backends, and NO
//   failover to next/resting machines: touching a resting machine
//   wakes it and aligns run clocks.  Passive retry of the same
//   (or newly pushed) duty only, then stale static or a no-store
//   503 page.  Ready gating: the bridge must hold a prewarming
//   successor OUT of KV until "ready": true (or a first real
//   GET/HEAD trial succeeds) -- KV here holds only the serving
//   duty, so visitors keep landing on the old duty during prewarm
//   overlap, and in-flight requests drain on it.  A "ready": false
//   payload that reaches KV anyway is refused, never fetched.
//   (entry_proxy.py does this gating + trial itself; the Worker
//   form delegates it to the bridge -- see docs/访客访问层.md.)
// * The machine->URL map below names resting machines too: keep
//   it in a Worker SECRET (ENTRY_UPSTREAMS_JSON), never in a
//   public repo, and never publish the direct links themselves.
// * Deadlines: upstream fetch aborts if response HEADERS do
//   not arrive within UPSTREAM_HEAD_TIMEOUT_MS of the request
//   body finishing uploading (a TransformStream renews the
//   timer on upload progress and arms it at upload end, so a
//   slow-but-progressing upload is not aborted as a head
//   timeout; timer cleared at headers, so SSE bodies are
//   never killed by it; a write abort is never replayed).
//   The upload itself is bounded like the core body: one
//   total budget + a minimum average rate after a grace
//   period + a size cap (UPLOAD_* below; a declared length
//   over the cap is 413 before any fetch, a streamed body
//   crossing a bound before the response head aborts
//   mid-upload and is never replayed; a chunk crossing a
//   bound only AFTER an early response head has settled
//   fetch discards the upload side alone -- terminate(),
//   never abort/throw -- so the live response survives).
//   The streamed body is sent with duplex: "half" (only
//   when there IS a streamed upload body): Node/undici
//   REQUIRES it for a ReadableStream body, workerd does not
//   need it and accepts/ignores the member (its RequestInit
//   has no duplex field -- unknown dictionary members are
//   ignored), so the same generated file runs in both.
//   Every KV/Cache READ races KV_CACHE_READ_TIMEOUT_MS,
//   timing out fail-closed (stale/degraded, never a guessed
//   target/generation), and every awaited KV/Cache WRITE
//   (floor put, generation put, stale store put) races
//   KV_CACHE_WRITE_TIMEOUT_MS: the caller never hangs on a
//   put, and a put that lands late cannot roll state back --
//   floor puts serialise/coalesce behind a high-water mark,
//   generation puts serialise per URI with a tombstone on
//   timeout, stale stores serialise per key with superseded
//   queued copies discarded (chains are length-capped).
//   Every background write's CHAIN TAIL (floor pump,
//   generation chain, stale-store chain) is also registered
//   with ctx.waitUntil, so a put still in flight when its
//   caller timed out / the response returned is not
//   cancelled with the invocation.  RESIDUAL: waitUntil
//   extends execution at most 30 seconds after the response
//   is sent or the client disconnects, SHARED across every
//   waitUntil of the request; a chain still unsettled then
//   is cancelled and its write may never land -- the
//   ordering guards above (tombstone / high-water /
//   superseded discard) plus the next request's retry are
//   what keep that loss safe, not a persistence guarantee.
// * DNS: {public_host} is a proxied record/route to this Worker;
//   TTL is irrelevant to handover (the route never changes).
//   If you switch by DNS instead, TTL <= 60s and delay suspending
//   the old duty by >= 2xTTL + prewarm window (docs/访客访问层.md).
// * Cache: a Cache-Control empty after trimming counts as
//   absent (static grant / dynamic no-store, never an empty
//   header emitted); a malformed lifetime (only
//   ^([0-9]+|"[0-9]+")$ is legal), a Cache-Control with no
//   legal directive, or a malformed Age is no-store, never
//   stored, and a malformed Age is stripped.  A successful
//   write (unsafe method, 2xx/3xx) invalidates the stale
//   cache for the target URI plus same-host (across scheme,
//   userinfo/trailing-dot stripped, unreserved percent-
//   decoded, multiple Location values split)
//   Location/Content-Location URIs, all Accept-Encoding
//   variants, by bumping a per-URI cache generation that is
//   part of the stale key: pre-write copies become
//   unreachable, an in-flight pre-write GET stores under
//   the old generation so it cannot re-enter, and
//   staleFallback re-reads the generation before deciding.
//   Stores for one stale key serialise on a promise chain
//   within one isolate.  A generation bump that FAILS is
//   retried, then tombstoned in this isolate: the
//   tombstone generation replaces the marker for every
//   later read here, so a pre-write copy cannot be
//   served stale by this isolate even though the Cache
//   API put never landed; tombstone eviction past the
//   cap raises an overflow epoch that orphans marker /
//   older-epoch copies instead of resurrecting them.
//   RESIDUAL: the Cache API is
//   per-datacenter and the chain/tombstone are
//   per-isolate, so invalidation, the stale copy and
//   store serialisation are all per-datacenter /
//   per-isolate -- another datacenter's (or a fresh
//   isolate's) copy is not invalidated by a write here,
//   cross-isolate/cross-datacenter concurrent stores
//   can still overwrite newer with older, and a
//   generation marker EVICTED from the Cache API before
//   its max-age (cache pressure evicts regardless of
//   max-age) reads as generation "0" again in an isolate
//   with no tombstone, resurrecting a pre-write copy
//   that itself survived eviction.  Copies age out on
//   their stale window; there is no cross-datacenter
//   invalidation in this form.

const MAX_AGE_SECONDS = 6 * 3600; // > one effective shift + margin
const MAX_DELTA_SECONDS = 2147483648; // 2^31 delta-seconds cap
// Upstream fetch budget to the RESPONSE HEAD only: an
// AbortController aborts a duty that never answers, and the
// timer is cleared the moment fetch resolves (headers in),
// so a long SSE / streaming body is never killed by it.  The
// budget does NOT cover the request-body upload: the body is
// piped through a TransformStream that renews the timer on
// every chunk of upload progress and arms it afresh when the
// upload finishes, so only a stalled upload (no progress for
// the whole budget) or a head that never arrives after the
// upload aborts.  An aborted write is NEVER replayed (it may
// have been sent); only GET/HEAD retry, like every other
// fetch failure.
const UPSTREAM_HEAD_TIMEOUT_MS = 15000;
// Upload budget, aligned with the core body bounds
// (--body-deadline 300s / --body-min-rate 1024 B/s after
// --body-grace 15s / --max-body 16 MiB): the head timer
// above only catches a STALLED upload, so without these a
// drip upload (a byte just inside every stall window)
// could pin the fetch -- and the duty connection --
// indefinitely, and an unbounded body would stream
// upstream whole.  Deadline = start + grace +
// uploaded/min-rate, capped by the total, exactly the
// core formula; crossing the size cap, the total, or the
// rate floor before fetch settles aborts the fetch (never
// replayed); after an early response settles it, a late
// over-budget chunk only terminates the upload side.
const UPLOAD_TOTAL_TIMEOUT_MS = 300000;
const UPLOAD_MIN_RATE_BYTES_PER_SEC = 1024;
const UPLOAD_GRACE_MS = 15000;
const UPLOAD_MAX_BYTES = 16 * 1024 * 1024;
// KV / Cache API READ budget: a hung read must not hang the
// visitor.  Every read races this deadline; a timeout is a
// read FAILURE, fail-closed exactly like a thrown error --
// duty/floor unknown -> stale/degraded, generation unknown
// -> no stale serve / no store, stale match unknown ->
// degraded.  Never a guessed target/generation/copy.
const KV_CACHE_READ_TIMEOUT_MS = 3000;
const READ_TIMEOUT = Symbol("read-timeout");
async function readWithDeadline(makePromise, timeoutMs) {{
  let timer = null;
  const timeout = new Promise(resolve => {{
    timer = setTimeout(() => resolve(READ_TIMEOUT), timeoutMs);
  }});
  let pending;
  try {{ pending = Promise.resolve(makePromise()); }}
  catch (err) {{ clearTimeout(timer); throw err; }}
  // A read that loses the race may still reject later:
  // swallow that late rejection (the timeout already
  // decided this request, fail-closed).
  pending.catch(() => {{}});
  try {{ return await Promise.race([pending, timeout]); }}
  finally {{ clearTimeout(timer); }}
}}
async function kvGet(env, key) {{
  const raw = await readWithDeadline(
    () => env.ENTRY_KV.get(key), KV_CACHE_READ_TIMEOUT_MS);
  if (raw === READ_TIMEOUT) throw new Error("kv read timeout");
  return raw;
}}
async function cacheMatch(request) {{
  const hit = await readWithDeadline(
    () => caches.default.match(request),
    KV_CACHE_READ_TIMEOUT_MS);
  if (hit === READ_TIMEOUT)
    throw new Error("cache read timeout");
  return hit;
}}
// KV / Cache API WRITE budget: every awaited put (KV floor,
// Cache generation marker, Cache stale copy) races this
// deadline, so a hung put never hangs a visitor / write
// response / waitUntil.  A timeout does NOT cancel the put --
// it may still land late -- so each write site pairs the race
// with ordering that makes a late landing harmless (floor
// high-water + serial pump, generation chain + tombstone,
// stale-store chain + superseded discard; see each site).
const KV_CACHE_WRITE_TIMEOUT_MS = 3000;
const WRITE_TIMEOUT = Symbol("write-timeout");
function raceWriteDeadline(promise, timeoutMs) {{
  let timer = null;
  const timeout = new Promise(resolve => {{
    timer = setTimeout(() => resolve(WRITE_TIMEOUT), timeoutMs);
  }});
  const pending = Promise.resolve(promise);
  // A write that loses the race may still reject later:
  // swallow that late rejection (the timeout already decided
  // the caller; the ordering guards decide the state).
  pending.catch(() => {{}});
  return Promise.race([pending, timeout])
    .finally(() => clearTimeout(timer));
}}
// Register a background write's chain tail with
// ctx.waitUntil: the caller races KV_CACHE_WRITE_TIMEOUT_MS
// and may return its response while the put is still in
// flight, and work neither awaited nor waitUntil-registered
// can be cancelled when the invocation ends.  Registering
// the TAIL (not just this caller's job) keeps the whole
// serial chain -- queued newer writes included -- alive
// past the response.  RESIDUAL: waitUntil extends
// execution at most 30 seconds after the response is sent
// or the client disconnects, shared across every waitUntil
// of the request; a chain still unsettled then is
// cancelled and its write may never land (the ordering
// guards + next-request retry keep that safe; see the
// header).  Guarded: a missing/foreign ctx (unit harness,
// non-Workers runtime) or a throwing waitUntil must never
// fail the visitor response, and the registered promise
// never rejects into the runtime's log.
function registerBackground(ctx, promise) {{
  if (!promise) return;
  try {{
    if (ctx && typeof ctx.waitUntil === "function")
      ctx.waitUntil(Promise.resolve(promise).catch(() => {{}}));
  }} catch {{ /* best effort */ }}
}}
const STATIC_RE = /\\.(css|js|mjs|png|jpe?g|gif|svg|webp|ico|woff2?|ttf|map|txt|xml|avif)$/i;

// Guard/framing fields whose underscore spellings
// (cache_control, set_cookie, content_length,
// transfer_encoding, proxy_connection, accept_encoding,
// content_location, last_modified, x_real_ip, ...) must
// never be treated as unrelated custom headers: a folding
// downstream stack could read the variant as the
// canonical guard beside the field this Worker judged.
// Judgement reads guard fields by normalised name
// ("_" -> "-", Connection nominations included); a
// response carrying any underscore guard variant is
// emitted no-store and never stored, a request carrying
// one is never stale-served/stored, and the variant
// fields are deleted before forwarding both ways --
// same口径 as the core proxy.
const GUARD_HEADERS = new Set([
  "cache-control", "age", "date", "expires", "pragma",
  "set-cookie", "vary", "last-modified", "cookie",
  "authorization", "host", "accept-encoding", "range",
  "content-encoding", "content-type", "content-range",
  "location", "content-location", "content-length",
  "transfer-encoding", "connection", "proxy-connection",
  "keep-alive", "te", "trailer", "upgrade",
  "proxy-authenticate", "proxy-authorization", "forwarded",
  "x-forwarded-for", "x-forwarded-host", "x-forwarded-proto",
  "x-real-ip", "x-client-ip", "client-ip",
  "cf-connecting-ip", "true-client-ip", "fastly-client-ip",
  "x-forwarded-port", "x-forwarded-ssl",
  "x-forwarded-server", "x-forwarded-scheme",
  "x-forwarded-protocol", "x-original-host",
  "x-original-url"]);
function normalizedHeaderName(name) {{
  return String(name).toLowerCase().replaceAll("_", "-");
}}
function isUnderscoreGuardVariant(name) {{
  return String(name).includes("_")
    && GUARD_HEADERS.has(normalizedHeaderName(name));
}}
function hasUnderscoreGuardVariant(headers) {{
  for (const name of headers.keys())
    if (isUnderscoreGuardVariant(name)) return true;
  return false;
}}
function guardGet(headers, name) {{
  const values = [];
  for (const key of headers.keys())
    if (normalizedHeaderName(key) === name)
      values.push(headers.get(key));
  return values.length ? values.join(", ") : null;
}}
function guardHas(headers, name) {{
  return guardGet(headers, name) !== null;
}}
// SSE by normalised media-type essence (parameters, case
// and duplicate/combined Content-Type fields included;
// text/event-streamx does not count): a live stream is
// never stored and never granted, like the core proxy.
function isSseResponse(headers) {{
  const value = guardGet(headers, "content-type");
  if (value === null) return false;
  return value.split(",").some(part =>
    part.split(";")[0].trim().toLowerCase()
      === "text/event-stream");
}}
// A Trailer announcement (either direction, well-formed
// or malformed) means guard fields may arrive after the
// body, judged by nobody at header time: no-store,
// never stored, never stale-served.
function hasTrailerField(headers) {{
  return guardHas(headers, "trailer");
}}
// Request Cache-Control at its strictest: a malformed
// request Cache-Control (max-age=-5, public junk,
// no-store junk, or a cache_control variant carrying
// one) counts exactly like no-store -- no store, no
// stale serve, emitted no-store, never a grant.
function requestNoStoreEffective(headers) {{
  const cc = guardGet(headers, "cache-control");
  return malformedCacheControl(cc)
    || "no-store" in parseCacheControl(cc);
}}
// Method normalisation, core parity: the core upper-cases
// every legal-token method before judging or forwarding it.
// The fetch runtime only upper-cases the standard methods,
// so a custom method sent lower-case ("purge") would
// otherwise reach the duty (and every judgement below --
// retryable, safe-for-invalidation, CONNECT/TRACE refusal)
// in a different spelling than the core form forwards.
// ASCII-only upper-casing: a token method is ASCII, and a
// non-ASCII spelling must not be folded into a new method.
function requestMethod(request) {{
  return String(request.method || "")
    .replace(/[a-z]/g, c => c.toUpperCase());
}}
// GET/HEAD carrying a body is a different variant of the
// URI than the bodyless copy in the stale cache: never
// stored, never stale-served (the body itself is not
// forwarded -- fetch GET/HEAD carries none here).
function hasRequestBody(request) {{
  if (!["GET", "HEAD"].includes(requestMethod(request)))
    return false;
  const cl = guardGet(request.headers, "content-length");
  if (cl !== null) {{
    for (const part of cl.split(",")) {{
      const text = part.trim();
      if (/^[0-9]+$/.test(text) && Number(text) > 0)
        return true;
      if (text && !/^[0-9]+$/.test(text)) return true;
    }}
  }}
  return guardHas(request.headers, "transfer-encoding")
    || request.body !== null && request.body !== undefined;
}}

// Strip hop-by-hop fields, including every field the
// Connection header nominates for this hop, in both
// directions (Connection: X-Secret must not leak X-Secret).
// Upgrade is kept only for an actual upgrade handshake, which
// this Worker forwards to the current duty; Content-Length /
// Host are managed by the fetch runtime itself.  Nomination
// tokens and field names are normalised ("_" -> "-"), so
// Connection: Cache_Control nominates Cache-Control and
// Connection: X_Secret strips X-Secret and X_Secret alike;
// underscore guard variants are deleted outright.
function stripHopByHop(headers, keepUpgrade) {{
  const out = new Headers(headers);
  // Only a valid field-name token can nominate a field:
  // Headers.delete() THROWS on an illegal name ("bad token",
  // "x:y"), so an unfiltered Connection nomination would 500
  // the visitor request.  Filter to token characters (same
  // filter as the core proxy) and still guard each delete.
  // Proxy-Connection nominations count too, and the field
  // itself is stripped like Connection.
  const tokenRe = /^[!#$%&'*+\\-.^_`|~0-9a-z]+$/;
  const nominated = ((guardGet(out, "connection") || "") + ","
      + (guardGet(out, "proxy-connection") || ""))
    .split(",").map(v => v.trim().toLowerCase())
    .filter(v => tokenRe.test(v))
    .map(v => v.replaceAll("_", "-"));
  const drop = new Set([...nominated, "connection",
    "proxy-connection", "keep-alive", "proxy-authenticate",
    "proxy-authorization", "te", "trailer", "expect", "transfer-encoding"]);
  if (!keepUpgrade) drop.add("upgrade");
  for (const name of [...out.keys()]) {{
    const norm = normalizedHeaderName(name);
    if (keepUpgrade && norm === "upgrade"
        && !isUnderscoreGuardVariant(name)) continue;
    if (drop.has(norm) || isUnderscoreGuardVariant(name)) {{
      try {{ out.delete(name); }} catch {{ /* illegal: skip */ }}
    }}
  }}
  return out;
}}

// Discard a response body this Worker is NOT handing to
// the visitor (a bad-status / 502/503/504 attempt being
// retried, the upstream error body a stale copy replaces,
// a stale hit refused or not needed for HEAD, a matched
// existing copy): cancel it so the upstream/cache stream
// is released instead of dangling until GC/timeout.
// NEVER awaited: cancel() can hang (a tee branch waiting
// on the visitor branch, a stalled upstream), and the
// retry / stale / degraded answer must not wait on it.
// Guarded every way: a missing body, a synchronous throw
// (already disturbed/locked), a non-promise return and a
// rejected cancel promise are all swallowed -- discarding
// must never fail or delay the visitor answer.  Bodies
// handed to the visitor are never passed here: a
// requested-upgrade 101 returns as-is and a final
// 502/503/504 (or write error) body is the visitor's.
function discardBody(response) {{
  try {{
    const body = response && response.body;
    if (!body || typeof body.cancel !== "function") return;
    const cancelled = body.cancel();
    if (cancelled && typeof cancelled.catch === "function")
      cancelled.catch(() => {{}});
  }} catch {{ /* already disturbed/locked: discard anyway */ }}
}}
function degraded() {{
  return new Response(
    "<h1>稍等一下，马上回来</h1><p>服务正在交班，请过几秒刷新。</p>",
    {{ status: 503, headers: {{
      "content-type": "text/html; charset=utf-8",
      "cache-control": "no-store", "retry-after": "5" }} }});
}}

// Duplicate-key-safe JSON for every Worker input that
// names a duty or an allowlist (KV "duty", KV
// "fence_floor_v2", env ENTRY_UPSTREAMS_JSON and the
// embedded fallback mapping).  JSON.parse alone is
// last-wins on a repeated key, so one stored text could
// name two duties / two allowlist URLs and be resolved by
// parser accident; the core entry refuses such a file
// whole (object_pairs_hook), and this form does the same:
// parse for validity/value, then scan the (now known
// valid) text tracking each object's key set -- keys are
// compared after JSON string decoding, so an escaped
// spelling still collides.  Iterative, so deep nesting
// cannot exhaust a call stack here (JSON.parse itself
// refuses it first).  Throws on any duplicate or on a
// non-string input; callers fail closed (null target /
// null floor), never a guessed value.
function parseJsonNoDuplicates(text) {{
  if (typeof text !== "string")
    throw new Error("JSON input is not a string");
  const value = JSON.parse(text);
  const stack = [];
  let i = 0;
  while (i < text.length) {{
    const c = text[i];
    if (c === '"') {{
      let j = i + 1;
      while (j < text.length) {{
        if (text[j] === "\\\\") j += 2;
        else if (text[j] === '"') break;
        else j++;
      }}
      const frame = stack[stack.length - 1];
      if (frame && frame.keys && frame.expectingKey) {{
        const key = JSON.parse(text.slice(i, j + 1));
        if (frame.keys.has(key))
          throw new Error("duplicate JSON key");
        frame.keys.add(key);
        frame.expectingKey = false;
      }}
      i = j + 1;
      continue;
    }}
    if (c === "{{")
      stack.push({{ keys: new Set(), expectingKey: true }});
    else if (c === "[")
      stack.push({{ keys: null, expectingKey: false }});
    else if (c === "}}" || c === "]") stack.pop();
    else if (c === ",") {{
      const frame = stack[stack.length - 1];
      if (frame && frame.keys) frame.expectingKey = true;
    }}
    i++;
  }}
  return value;
}}

// Hostname口径 mirrored from the core _valid_hostname:
// strict ASCII DNS labels (punycode for IDN), no
// underscore/percent/empty label/leading-or-trailing
// hyphen, and a numeric TLD only as a strict dotted-quad
// IPv4 (no leading-zero octets): four labels AND every
// label numeric, checked before Number() -- a.b.c.123 /
// 1.2.x.4 are refused, never waved through because
// Number("a") is NaN and NaN > 255 is false.  A hex
// last label ((?i)^0x[0-9a-f]*$: 127.0.0.0x1,
// example.0x7f, bare 0x7f000001/0x) is refused too:
// it is not all-numeric, so the check below would wave
// it through as a DNS name while the URL parser reads
// it as IPv4.  Only the last label counts:
// 0x7f.example.com and 0xg / example.0xg stay legal.
// One trailing root dot is allowed here and normalised
// away by validBaseUrl.
function validHostname(host) {{
  if (typeof host !== "string" || !host || host.length > 254)
    return false;
  for (const c of host)
    if (c.codePointAt(0) > 0x7f) return false;
  let name = host;
  if (name.endsWith(".")) name = name.slice(0, -1);
  if (!name || name.length > 253) return false;
  const labels = name.split(".");
  for (const label of labels)
    if (!/^[A-Za-z0-9](?:[A-Za-z0-9-]{{0,61}}[A-Za-z0-9])?$/
        .test(label)) return false;
  if (/^0x[0-9a-f]*$/i.test(labels[labels.length - 1]))
    return false;
  if (/^[0-9]+$/.test(labels[labels.length - 1])) {{
    if (labels.length !== 4) return false;
    for (const label of labels)
      if (!/^[0-9]+$/.test(label)
          || (label.length > 1 && label.startsWith("0"))
          || Number(label) > 255) return false;
  }}
  return true;
}}

// Dot-piece judgement, ONE order everywhere a path is
// judged (base-url prefix below, the visitor
// collapsedPath in fetch, normalisedUri resolution):
// each literal segment is split on an encoded separator
// ("%2f"/"%5c") FIRST, then EACH piece's own ";params"
// (";" or "%3b", whichever first) is stripped and "%2e"
// normalised to "." before judging "." / ".." -- the
// core _path_has_dot_piece rule.  Order matters: a
// consumer decoding the separator before stripping
// params/resolving reads "/a;b%2f.." as "/a;b/.." ->
// "/a/..", so params in an earlier piece must not
// shield a later dot piece.  Near misses stay legal
// only where the dot is inside its OWN piece's params
// ("/a;..%2fb", "/a%2f;..", "/a/;.."), "...;x" /
// "..a;x", "a%2fb" and a bare "/%2f" (empty pieces).
function pieceDotKind(piece) {{
  const head = piece.split(/;|%3[bB]/)[0]
    .toLowerCase().replaceAll("%2e", ".");
  return head === "." || head === ".." ? head : null;
}}
function hasDotPiece(path) {{
  for (const segment of path.split("/"))
    for (const piece of segment.split(/%2[fF]|%5[cC]/))
      if (pieceDotKind(piece) !== null) return true;
  return false;
}}

// Base-url口径 mirrored from the core _valid_base_url,
// https only in this form: returns the canonical form
// (lowercase host, trailing root dot and default port
// dropped, IPv6 compressed by the URL parser, trailing
// slashes stripped) or null.  Refused: non-strings, ANY
// whitespace/control character (never trimmed into
// validity -- the URL parser silently strips tabs and
// newlines), "?" / "#" / backslash anywhere (empty query
// or fragment included; a backslash is a path separator
// to some parsers), a missing "https://" authority,
// userinfo (even empty), an illegal raw hostname (checked
// BEFORE the URL parser can punycode/percent-decode/
// reinterpret it into a legal-looking one), an
// empty/out-of-range port, and a path prefix with illegal
// characters, bad percent-encoding, an empty ("//")
// segment or a dot segment (each segment split on
// %2f/%5c FIRST, then each piece's own ";params" -- ";"
// or "%3b" -- stripped and %2e normalised before judging
// ./..: /a/..;x, /a/..%3bx, /a%2f.., /..%5cb and
// /a;b%2f.. -- params in an earlier piece do not shield
// a later piece -- refused in every position, while
// a%2fb, a bare /%2f and a dot inside its own piece's
// params (/a;..%2fb) stay legal).  Allowlist and
// payload URLs
// are compared canonical-vs-canonical through this.
function validBaseUrl(value) {{
  if (typeof value !== "string" || !value) return null;
  if (/\\s/.test(value)) return null;
  for (const c of value) {{
    const n = c.codePointAt(0);
    if (n < 0x20 || n === 0x7f || c === "?" || c === "#"
        || c === "\\\\") return null;
  }}
  const scheme = /^https:\\/\\//i.exec(value);
  if (!scheme) return null;
  const rest = value.slice(scheme[0].length);
  const slash = rest.indexOf("/");
  const authority = slash === -1 ? rest : rest.slice(0, slash);
  const rawPath = slash === -1 ? "" : rest.slice(slash);
  if (!authority || authority.includes("@")) return null;
  let rawPort = null;
  let ipv6 = false;
  if (authority.startsWith("[")) {{
    const end = authority.indexOf("]");
    if (end === -1) return null;
    const rawHost = authority.slice(1, end);
    const tail = authority.slice(end + 1);
    if (tail) {{
      if (!tail.startsWith(":")) return null;
      rawPort = tail.slice(1);
    }}
    if (rawHost.includes("%")) return null; // no zone ids
    ipv6 = true;
  }} else {{
    if (authority.includes("[") || authority.includes("]")
        || authority.split(":").length > 2) return null;
    const colon = authority.indexOf(":");
    const rawHost = colon === -1
      ? authority : authority.slice(0, colon);
    if (colon !== -1) rawPort = authority.slice(colon + 1);
    if (!validHostname(rawHost)) return null;
  }}
  let port = null;
  if (rawPort !== null) {{
    if (!/^[0-9]+$/.test(rawPort)) return null;
    const digits = rawPort.replace(/^0+/, "") || "0";
    if (digits.length > 5) return null;
    port = Number(digits);
    if (port < 1 || port > 65535) return null;
  }}
  if (rawPath) {{
    if (!/^(?:\\/[A-Za-z0-9._~!$&'()*+,;=:@%-]*)+$/
        .test(rawPath)) return null;
    if (/%(?![0-9A-Fa-f]{{2}})/.test(rawPath)) return null;
    const trimmed = rawPath.replace(/\\/+$/, "");
    if (trimmed.includes("//")) return null;
    // Dot pieces in the shared order (hasDotPiece):
    // segment split on "%2f"/"%5c" FIRST, then each
    // piece's own ";params" stripped and "%2e" -> "." --
    // params before the separator do not shield a later
    // dot piece (/a;b%2f..), near misses with the dot
    // inside its own piece's params stay legal.  Same
    // rule as the core _valid_base_url.
    if (hasDotPiece(trimmed)) return null;
  }}
  let url;
  try {{ url = new URL(value); }} catch {{ return null; }}
  if (url.protocol !== "https:" || url.username
      || url.password || url.search || url.hash) return null;
  let host = url.hostname.toLowerCase();
  if (host.endsWith(".")) host = host.slice(0, -1);
  if (!host) return null;
  if (ipv6) {{
    if (!host.startsWith("[") || !host.endsWith("]"))
      return null;
  }} else if (!validHostname(host)) return null;
  // Metadata / link-local / unspecified / multicast /
  // reserved IP literals are never a duty upstream
  // (core _unusable_ip_literal口径; RFC1918/ULA/CGNAT and
  // loopback stay legal).  The URL parser has already
  // compressed IPv6, so prefix checks are exact enough:
  // fe8/fe9/fea/feb = fe80::/10, ff = multicast, and the
  // mapped-metadata spelling ::ffff:a9fe:a9fe.
  const bare = host.replace(/^\\[|\\]$/g, "");
  if (["169.254.169.254", "169.254.170.2",
       "100.100.100.200", "fd00:ec2::254",
       "fe80::a9fe:a9fe", "::ffff:a9fe:a9fe",
       "::", "0.0.0.0"].includes(bare)
      || bare.startsWith("169.254.")
      || /^fe[89ab][0-9a-f]*:/.test(bare)
      || /^ff[0-9a-f]*:/.test(bare)
      || (/^[0-9]+(?:\\.[0-9]+){{3}}$/.test(bare)
         && Number(bare.split(".")[0]) >= 224))
    return null;
  const path = url.pathname.replace(/\\/+$/, "");
  return "https://" + host
    + (port !== null && port !== 443 ? ":" + port : "")
    + path;
}}

async function readFloor(env) {{
  // High-water mark is (fence, at, duty), like the core
  // TargetStore: within one keeper term the duty legitimately
  // changes, so a fence-only floor would let a delayed older
  // push roll visitors back to the machine that just went off
  // duty.  Legacy numeric fence_floor values are read as
  // (fence, at=0) and upgraded on the next accepted push.
  // A KV read FAILURE returns null (floor unknown): the caller
  // refuses the target and serves stale/degraded, exactly like
  // the core's unreadable floor file -- never a thrown 500, and
  // never serving a target whose rollback check could not run.
  // A PRESENT but corrupt fence_floor_v2 is the same fail-closed
  // null, NEVER a silent reset: falling through to the legacy
  // value (or 0) would re-accept exactly the rolled-back target
  // the floor exists to refuse.  Only a genuinely MISSING v2
  // (KV get -> null) may read the legacy key; a present but
  // corrupt legacy value is likewise null, not 0.
  let raw;
  try {{
    raw = await kvGet(env, "fence_floor_v2");
  }} catch {{ return null; }}
  if (raw !== null && raw !== undefined) {{
    let f;
    // Duplicate keys in the stored floor are corrupt,
    // never last-wins (core floor file: same refusal).
    try {{ f = parseJsonNoDuplicates(raw); }}
    catch {{ return null; }}
    if (!f || typeof f !== "object" || Array.isArray(f)
        || !Number.isSafeInteger(f.fence)
        || f.fence < 0 || f.fence > 1000000000
        || typeof f.at !== "number" || !Number.isFinite(f.at)
        || f.at < 0
        || (f.duty !== undefined
            && (typeof f.duty !== "string"
                || !/^[A-Za-z0-9][A-Za-z0-9._-]{{0,127}}$/
                     .test(f.duty))))
      return null; // corrupt floor: stale/degraded, no reset
    return {{ fence: f.fence, at: f.at,
              duty: f.duty === undefined ? null : f.duty }};
  }}
  let legacyRaw;
  try {{
    legacyRaw = await kvGet(env, "fence_floor");
  }} catch {{ return null; }}
  if (legacyRaw === null || legacyRaw === undefined)
    return {{ fence: 0, at: 0, duty: null }}; // first run
  const legacyText = String(legacyRaw).trim();
  if (!/^[0-9]+$/.test(legacyText)) return null;
  const legacy = Number(legacyText);
  if (!Number.isSafeInteger(legacy) || legacy > 1000000000)
    return null;
  return {{ fence: legacy, at: 0, duty: null }};
}}

// Floor-write pump (one per isolate): puts run SERIALLY and
// the pump waits for each put to actually settle, even after
// its caller timed out -- a hung put that lands late therefore
// lands BEFORE any newer floor queued behind it, never after
// (a late older floor overwriting a newer one would resurrect
// exactly the rolled-back target the floor refuses).  A
// high-water mark drops writes that do not advance the floor
// (same fence/at naming another duty never overwrites the
// first), and the queue coalesces to the single highest
// pending floor: superseded queued writes are discarded,
// never landed late, so the chain is bounded by construction
// (one running + one queued).  A put that REJECTS restores
// the previous high-water so the next request retries it.  If
// a put never settles, this isolate's floor stops advancing
// (best-effort floor; expiry + keeper single-writer remain
// the real guards, and other isolates have their own pump --
// cross-isolate late landings are the KV eventual-consistency
// residual already documented for the floor).
let floorWriteHighWater = null;
let floorWriteRunning = false;
let floorWriteQueued = null;
let floorWriteTail = null;   // pump promise until idle
function floorSupersedes(next, prev) {{
  if (!prev) return true;
  if (next.fence !== prev.fence) return next.fence > prev.fence;
  if (next.at !== prev.at) return next.at > prev.at;
  return !prev.duty && !!next.duty;
}}
function enqueueFloorWrite(env, floor) {{
  // Returns {{ done, tail }}: done settles with THIS job
  // (the caller races it against the write deadline), tail
  // is the whole pump chain until idle -- the caller
  // registers the tail with ctx.waitUntil so a put still
  // in flight (or queued behind one) survives the response
  // (30-second shared residual, see registerBackground).
  // An already-covered floor still returns the live tail:
  // re-registering it under this request's ctx renews the
  // post-response window for a pump an earlier request
  // started.
  if (!floorSupersedes(floor, floorWriteHighWater))
    return {{ done: Promise.resolve(false),
              tail: floorWriteTail }};
  const job = {{ env, floor, prev: floorWriteHighWater,
                 resolve: null }};
  floorWriteHighWater = floor;
  const done = new Promise(resolve => {{ job.resolve = resolve; }});
  if (floorWriteRunning) {{
    if (floorWriteQueued) floorWriteQueued.resolve(false);
    floorWriteQueued = job;      // coalesced: highest only
  }} else {{
    floorWriteRunning = true;
    const tail = pumpFloorWrites(job).catch(() => {{}});
    floorWriteTail = tail;
    tail.finally(() => {{
      if (floorWriteTail === tail) floorWriteTail = null;
    }});
  }}
  return {{ done, tail: floorWriteTail }};
}}
async function pumpFloorWrites(job) {{
  let current = job;
  while (current) {{
    let ok = true;
    try {{
      await current.env.ENTRY_KV.put("fence_floor_v2",
        JSON.stringify(current.floor));
    }} catch {{ ok = false; }}
    if (!ok && floorWriteHighWater === current.floor)
      floorWriteHighWater = current.prev;  // allow retry
    current.resolve(ok);
    current = floorWriteQueued;
    floorWriteQueued = null;
    if (!current) floorWriteRunning = false;
  }}
}}

async function readTarget(env, ctx) {{
  // KV get failure (or a missing binding) is "no target", not
  // an exception: the caller serves a stale copy or the
  // degradation page instead of a Worker 500.
  let raw;
  try {{
    raw = await kvGet(env, "duty");
  }} catch {{ return null; }}
  if (!raw) return null;
  // Duplicate keys refused whole (parseJsonNoDuplicates),
  // like the core target file: a KV text naming two duties
  // is ambiguous, never last-wins.
  let t;
  try {{ t = parseJsonNoDuplicates(raw); }}
  catch {{ return null; }}
  if (!t || typeof t !== "object" || Array.isArray(t)) return null;
  const now = Math.floor(Date.now() / 1000);
  if (typeof t.duty !== "string"
      || !/^[A-Za-z0-9][A-Za-z0-9._-]{{0,127}}$/.test(t.duty)
      || !Number.isInteger(t.fence)
      || t.fence < 0 || t.fence > 1000000000
      || typeof t.at !== "number" || !Number.isFinite(t.at)
      || t.at - now > 300
      || now - t.at > MAX_AGE_SECONDS) return null; // stale/expired
  if (t.ready === false) return null; // prewarming: never fetch it
  if (t.ready !== undefined && typeof t.ready !== "boolean") return null;
  // ready:true = keeper verified readiness: fetch it directly
  // (the bridge promotes it into KV only then, or after a
  // successful first-request trial for legacy payloads).
  // Validate the ALLOWLIST FIRST, before touching the floor --
  // like the core TargetStore, which parses/allowlist-checks a
  // target before it may advance the fence/at floor.  Advancing
  // the floor for an unknown duty / mismatched base_url would
  // lock out the next legitimate target below that poisoned
  // floor (a delayed bad push must not wedge the entry).
  let upstreams;
  try {{
    // The embedded fallback is an escaped JS string
    // literal (data, never code -- an id/URL cannot break
    // out of it), and duplicate keys in the env secret are
    // refused whole, like the core config file.
    upstreams = parseJsonNoDuplicates(
      env.ENTRY_UPSTREAMS_JSON || {mapping_literal});
  }} catch {{ return null; }}
  // The allowlist is an OBJECT map id -> base_url: an
  // Array is refused (duty "0" must not index into a list
  // the operator never wrote as a map), and the lookup is
  // own-property only ("constructor"/"__proto__" name
  // nothing unless the map itself carries that id).
  if (!upstreams || typeof upstreams !== "object"
      || Array.isArray(upstreams)
      || !Object.prototype.hasOwnProperty.call(
           upstreams, t.duty)) return null;
  const base = validBaseUrl(upstreams[t.duty]);
  if (base === null) return null;
  // A payload base_url must match the allowlist, never
  // override it.  It must be a STRING (a list/dict/number
  // is never String()-coerced into a matching URL), and
  // the comparison is canonical-vs-canonical through
  // validBaseUrl: whitespace/"?"/"#"/backslash/illegal-host
  // spellings are refused, while case, a trailing root
  // dot, a default port and trailing slashes normalise
  // to the allowlisted form.
  if (t.base_url !== undefined
      && (typeof t.base_url !== "string"
          || validBaseUrl(t.base_url) !== base))
    return null;
  // Fence+at high-water mark in the same KV (best effort: KV is
  // eventually consistent, so this only narrows the rollback
  // window; expiry + keeper single-writer are the real guards).
  // Only a fully validated target may advance it.
  const floor = await readFloor(env);
  if (floor === null) return null; // KV fault: stale/degraded
  if (t.fence < floor.fence) return null;
  if (t.fence === floor.fence && t.at < floor.at) return null;
  if (t.fence === floor.fence && t.at === floor.at
      && floor.duty && t.duty !== floor.duty) return null;
  if (t.fence > floor.fence
      || (t.fence === floor.fence && t.at > floor.at)
      // Legacy/duty-less floor at exactly this fence+at: rewrite
      // it WITH the duty (like the core TargetStore upgrade),
      // or a later same-fence/same-at replay naming the OTHER
      // duty would not be recognised as ambiguous.
      || (t.fence === floor.fence && t.at === floor.at
          && !floor.duty)) {{
    // Floor write is best-effort: KV is eventually consistent
    // anyway, and a put failure must not 500 a visitor whose
    // target validated fine -- serve the duty, retry the
    // write on the next request.  The await races the write
    // deadline (a hung put must not hang the visitor); the
    // put itself runs on the serial floor pump below, so a
    // put that lands after its caller timed out can never be
    // overtaken by -- or roll back -- a newer floor in this
    // isolate.  The pump's chain tail is registered with
    // ctx.waitUntil BEFORE the race, so the response
    // returning (or the caller timing out) cannot cancel
    // the put with the invocation.
    const floorWrite = enqueueFloorWrite(env,
      {{ fence: t.fence, at: t.at, duty: t.duty }});
    registerBackground(ctx, floorWrite.tail);
    await raceWriteDeadline(
      floorWrite.done,
      KV_CACHE_WRITE_TIMEOUT_MS).catch(() => {{}});
  }}
  return base; // canonical form from validBaseUrl
}}

const CC_LIFETIME = ["max-age", "s-maxage", "stale-if-error",
                     "stale-while-revalidate"];
// A lifetime value is well-formed ONLY as ^([0-9]+|"[0-9]+")$:
// an unterminated quote (max-age="300), a trailing quote
// (max-age=300") or doubled quotes (max-age=""300"") are
// malformed, never repaired by stripping quote characters.
const CC_TOKEN_RE = /^[!#$%&'*+\\-.^_`|~0-9a-z]+$/;
const CC_QUOTED_RE = /^"(?:\\\\.|[^"\\\\])*"$/;
function parseCacheControl(value) {{
  const directives = {{}};
  for (const token of String(value || "").split(",")) {{
    const part = token.trim();
    if (!part) continue;
    const eq = part.indexOf("=");
    if (eq === -1) {{
      const name = part.toLowerCase();
      if (!CC_TOKEN_RE.test(name)) continue;
      if (!(name in directives)) directives[name] = null;
      continue;
    }}
    const name = part.slice(0, eq).trim().toLowerCase();
    if (!CC_TOKEN_RE.test(name)) continue;
    // Lifetime values keep their raw spelling so
    // parseDeltaSeconds can judge the strict shape; other
    // values unquote only one properly closed quoted-string.
    let val = part.slice(eq + 1).trim();
    if (!CC_LIFETIME.includes(name) && CC_QUOTED_RE.test(val))
      val = val.slice(1, -1);
    if (CC_LIFETIME.includes(name) && name in directives) {{
      // Repeated lifetime: STRICTEST (smallest) wins, never the
      // last -- stale-if-error=0 beside stale-if-error=3600
      // forbids stale (nginx stale-forbidden口径), max-age
      // duplicates take the min.  A malformed occurrence is
      // sticky (malformedCacheControl refuses it anyway).
      const oldV = parseDeltaSeconds(directives[name]);
      const newV = parseDeltaSeconds(val);
      if (oldV !== null && newV !== null)
        directives[name] = String(Math.min(oldV, newV));
      else if (oldV !== null) directives[name] = val;
      continue;
    }}
    directives[name] = val;
  }}
  return directives;
}}

// delta-seconds parse, capped at 2^31 like the core proxy:
// Number("999...") with hundreds of digits is Infinity, which
// used to make a response fresh/stale-retained forever.
// Strict shape ^([0-9]+|"[0-9]+")$ only (see above).
function parseDeltaSeconds(value) {{
  const text = String(value ?? "").trim();
  if (!/^(?:[0-9]+|"[0-9]+")$/.test(text)) return null;
  const digits = text.replace(/"/g, "").replace(/^0+/, "") || "0";
  if (digits.length > 10) return MAX_DELTA_SECONDS;
  return Math.min(Number(digits), MAX_DELTA_SECONDS);
}}

// Malformed Age: any part that is not BARE delta-seconds.
// Age has no quoted form, so Age: "5" is malformed, as are
// abc / -1 / 1.5 / an empty part.  A malformed Age is never
// stored and never passed through (no-store, field removed),
// like the core proxy.
function malformedAge(value) {{
  if (value === null || value === undefined) return false;
  return String(value).split(",")
    .some(part => !/^[0-9]+$/.test(part.trim()));
}}

// Strictest Age: MAXIMUM of every Age part.  Headers.get()
// comma-combines repeated Age fields ("0, 1000"); parsing that
// as one delta-seconds used to yield null -> age 0, treating a
// long-aged response as fresh.  The largest claim wins.  Any
// malformed part poisons the whole Age (null here;
// malformedAge drives the no-store / strip decision).
function parseAgeSeconds(value) {{
  if (value === null || value === undefined
      || malformedAge(value)) return null;
  let best = null;
  for (const part of String(value).split(",")) {{
    const parsed = parseDeltaSeconds(part);
    if (parsed !== null)
      best = best === null ? parsed : Math.max(best, parsed);
  }}
  return best;
}}

function ccSeconds(directives, name) {{
  if (!(name in directives) || directives[name] === null) return null;
  return parseDeltaSeconds(directives[name]);
}}

// Cap lifetime values in an emitted Cache-Control at 2^31, so
// downstream caches are not handed a practically infinite
// max-age / stale-if-error either.  A REPEATED lifetime
// collapses to its strictest (smallest) value in the emitted
// header too: verbatim "stale-if-error=0, stale-if-error=3600"
// would let a downstream cache taking the last/largest value
// serve stale past an explicit forbiddance.
function capCacheControl(value, cap) {{
  const strictest = {{}};
  for (const token of String(value || "").split(",")) {{
    const part = token.trim();
    const eq = part.indexOf("=");
    if (eq === -1) continue;
    const name = part.slice(0, eq).trim().toLowerCase();
    if (!CC_LIFETIME.includes(name)) continue;
    const parsed = parseDeltaSeconds(part.slice(eq + 1));
    if (parsed !== null)
      strictest[name] = Math.min(parsed,
        strictest[name] ?? MAX_DELTA_SECONDS);
  }}
  // A still-valid Expires caps max-age/s-maxage at
  // Expires-Date: the grant never outlives it.
  if (cap !== null && cap !== undefined) {{
    for (const name of ["max-age", "s-maxage"]) {{
      if (name in strictest)
        strictest[name] = Math.min(strictest[name], cap);
    }}
  }}
  const seen = new Set();
  const out = [];
  for (const token of String(value || "").split(",")) {{
    const part = token.trim();
    if (!part) continue;
    const eq = part.indexOf("=");
    const name = eq === -1 ? part.toLowerCase()
      : part.slice(0, eq).trim().toLowerCase();
    if (eq !== -1 && CC_LIFETIME.includes(name)
        && parseDeltaSeconds(part.slice(eq + 1)) !== null) {{
      if (seen.has(name)) continue; // duplicate: dropped
      seen.add(name);
      out.push(name + "=" + String(strictest[name]));
      continue;
    }}
    out.push(part);
  }}
  return out.join(", ");
}}

// Malformed Cache-Control is no-store / not cacheable, never
// a fall-through to the static default grant -- same rule as
// the core proxy.  Every non-empty token must be a legal
// directive (token, or token "=" token/quoted-string); a
// lifetime additionally needs ^([0-9]+|"[0-9]+")$.  So a
// Cache-Control with NO legal directive (;;; / ??? /
// public junk / =300) is malformed, not present-but-empty
// passthrough and not absent (no synthesised grant); only
// spaces/commas-only counts as absent (judged by the
// caller).  An invalid token beside a valid one
// (no-store junk, max-age=300) is malformed too.
function malformedCacheControl(value) {{
  for (const token of String(value || "").split(",")) {{
    const part = token.trim();
    if (!part) continue;
    const eq = part.indexOf("=");
    const name = (eq === -1 ? part : part.slice(0, eq))
      .trim().toLowerCase();
    if (!CC_TOKEN_RE.test(name)) return true;
    if (CC_LIFETIME.includes(name)) {{
      if (eq === -1) return true;
      const v = part.slice(eq + 1).trim();
      if (!/^(?:[0-9]+|"[0-9]+")$/.test(v)) return true;
    }} else if (eq !== -1) {{
      const v = part.slice(eq + 1).trim();
      if (!v) return true;
      if (CC_QUOTED_RE.test(v)) continue;
      if (v.includes('"') || /\\s/.test(v)) return true;
    }}
  }}
  return false;
}}

// Strict HTTP-date (RFC 9110 section 5.6.7), same rule as the
// core proxy: exactly the three recipient formats (IMF-fixdate,
// RFC 850, asctime), exact spacing/punctuation/digit counts,
// and a calendar value that exists.  Date.parse must NOT be
// used here: it happily parses ISO 8601 / US-numeric / other
// syntaxes, so `Expires: 2027-01-01` would become a future
// grant in this form while the core (correctly) reads it as
// an invalid Expires, i.e. already expired.  Returns epoch
// ms, or null when invalid.  The RFC 850 two-digit year is
// read in the current century, minus 100 when that lands
// more than 50 years in the future (94 -> 1994, not 2094).
function parseHttpDateMs(value) {{
  const text = String(value ?? "").trim();
  const months = {{ jan: 0, feb: 1, mar: 2, apr: 3, may: 4,
    jun: 5, jul: 6, aug: 7, sep: 8, oct: 9, nov: 10, dec: 11 }};
  let m = /^(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun), (\\d{{2}}) ([A-Za-z]{{3}}) (\\d{{4}}) (\\d{{2}}):(\\d{{2}}):(\\d{{2}}) GMT$/i
    .exec(text);
  let day, mon, year, hh, mm, ss;
  if (m) {{
    [, day, mon, year, hh, mm, ss] = m;
  }} else if ((m = /^(?:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday), (\\d{{2}})-([A-Za-z]{{3}})-(\\d{{2}}) (\\d{{2}}):(\\d{{2}}):(\\d{{2}}) GMT$/i
      .exec(text))) {{
    [, day, mon, year, hh, mm, ss] = m;
    const refYear = new Date().getUTCFullYear();
    year = Math.floor(refYear / 100) * 100 + Number(year);
    if (year - refYear > 50) year -= 100;
  }} else if ((m = /^(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun) ([A-Za-z]{{3}}) ( \\d|\\d{{2}}) (\\d{{2}}):(\\d{{2}}):(\\d{{2}}) (\\d{{4}})$/i
      .exec(text))) {{
    [, mon, day, hh, mm, ss, year] = m;
  }} else return null;
  const month = months[mon.toLowerCase()];
  if (month === undefined) return null;
  day = Number(day); year = Number(year);
  hh = Number(hh); mm = Number(mm); ss = Number(ss);
  if (year < 1 || day < 1 || hh > 23 || mm > 59 || ss > 60)
    return null;
  const d = new Date(0);
  d.setUTCFullYear(year, month, day);
  d.setUTCHours(hh, mm, Math.min(ss, 59), 0);
  // Rollover check: 32 Nov / 29 Feb in a non-leap year roll
  // into the next month in Date arithmetic -- invalid here.
  if (d.getUTCFullYear() !== year || d.getUTCMonth() !== month
      || d.getUTCDate() !== day || d.getUTCHours() !== hh
      || d.getUTCMinutes() !== mm)
    return null;
  return d.getTime() + (ss === 60 ? 1000 : 0);
}}

// Expires anti-cache verdict, same rule as the core proxy:
// expired/invalid Expires (invalid = already expired, RFC 9111)
// is no-store and never stored, whatever Cache-Control says;
// a still-valid Expires caps any freshness grant at
// Expires-Date (and at the time actually left).  Read from the
// hop-by-hop-stripped headers: a nominated Expires is absent.
// A present Date field is held to the same strict rule: an
// invalid Date is anti-cache too, Expires beside it or not.
// `rederive` is the stale-fallback re-check of a stored copy:
// Expires in the past is expected inside the stale window, so
// only the Expires-Date cap is re-applied, never the expiry
// rejection (the stored x-tribox-lifetime bounds it too).
function expiresCapSeconds(headers, rederive) {{
  const dateRaw = headers.get("date");
  const dateMs = dateRaw === null ? null
    : parseHttpDateMs(dateRaw);
  if (dateRaw !== null && dateMs === null)
    return {{ state: "anti", cap: null }};
  const expires = headers.get("expires");
  if (expires === null) return {{ state: "none", cap: null }};
  const expiresMs = parseHttpDateMs(expires);
  if (expiresMs === null) return {{ state: "anti", cap: null }};
  if (rederive && dateMs === null)
    return {{ state: "ok", cap: null }};
  const now = Date.now();
  const base = dateMs === null ? now : dateMs;
  const capMs = rederive ? expiresMs - dateMs
    : Math.min(expiresMs - base, expiresMs - now);
  const cap = Math.floor(capMs / 1000);
  if (cap <= 0) return {{ state: "anti", cap: null }};
  return {{ state: "ok", cap: Math.min(cap, MAX_DELTA_SECONDS) }};
}}

// Response Pragma: no-cache (stripped headers): the HTTP/1.0
// anti-cache spelling, honoured like an expired Expires.
function pragmaNoCache(headers) {{
  return (headers.get("pragma") || "").split(",")
    .some(v => v.trim().toLowerCase() === "no-cache");
}}

// Original headers that forbid issuing a cache grant, judged
// on the ORIGINAL upstream headers (stricter), like the core:
// a Connection/Proxy-Connection-nominated Set-Cookie or Vary
// is stripped downstream, so a public/max-age grant beside it
// would let a downstream cache store a personalised/variant
// response with the guard header removed; an unkeyable Vary
// (anything but Accept-Encoding, which is in the cache key)
// must not receive a shared-cache grant either.
function antiGrantHeaders(original) {{
  const nominated = ((guardGet(original, "connection") || "")
      + "," + (guardGet(original, "proxy-connection") || ""))
    .split(",").map(v => v.trim().toLowerCase()
      .replaceAll("_", "-"));
  if (nominated.includes("set-cookie")
      || nominated.includes("vary")) return true;
  // Vary tokens are NOT normalised: Vary: Accept_Encoding
  // names a different field than the Accept-Encoding in
  // the stale key, so it is unkeyable.
  const vary = (guardGet(original, "vary") || "").toLowerCase();
  return vary.split(",").map(v => v.trim())
    .some(v => v && v !== "accept-encoding");
}}

function ccGrants(d) {{
  // stale-while-revalidate counts as a grant too: beside a
  // nominated Set-Cookie/Vary it would let a downstream cache
  // keep serving the personalised/variant response stale with
  // its guard header stripped, exactly like max-age.
  return "public" in d
    || (ccSeconds(d, "max-age") || 0) > 0
    || (ccSeconds(d, "s-maxage") || 0) > 0
    || (ccSeconds(d, "stale-if-error") || 0) > 0
    || (ccSeconds(d, "stale-while-revalidate") || 0) > 0;
}}

// Same stale policy as the core proxy: stale is opt-in.  Only a
// static asset, or a response with an explicit stale-if-error
// N>0, may enter the stale cache; dynamic public/max-age alone
// never does.  must-revalidate / proxy-revalidate forbids stale
// unless explicit stale-if-error>0 grants that exception;
// stale-if-error=0 always forbids it; stale-if-error=N caps the
// window at N (local max 3600).  Age/Date apparent age is
// deducted from the freshness lifetime.  Expired/invalid
// Expires, response Pragma: no-cache, and nominated
// Set-Cookie/Vary never enter the cache at all.
function cachePolicy(request, url, headers, status,
                     originalHeaders, rederive) {{
  const none = {{ store: false }};
  if (requestMethod(request) !== "GET" || status !== 200)
    return none;
  // Request no-store -- malformed request Cache-Control
  // judged strictest as no-store: this exchange must not
  // enter the cache.  (Request no-cache is honoured by
  // the fetch handler always revalidating upstream --
  // this Worker never serves a fresh hit -- and only
  // falls back to stale-if-error on failure, like core.)
  // GET/HEAD with a body and underscore guard variants
  // (either direction) never enter the stale cache.
  if (requestNoStoreEffective(request.headers)) return none;
  if (hasRequestBody(request)) return none;
  if (hasUnderscoreGuardVariant(request.headers)
      || hasUnderscoreGuardVariant(originalHeaders || headers))
    return none;
  // Range request (not the bodyless full copy the stale
  // key describes -- core _cache_key same口径), Trailer
  // announcement either direction, SSE stream, and a
  // 200-with-Content-Range partial body never enter.
  if (guardHas(request.headers, "range")
      || hasTrailerField(request.headers)
      || hasTrailerField(originalHeaders || headers)
      || isSseResponse(originalHeaders || headers)
      || guardHas(originalHeaders || headers,
                  "content-range"))
    return none;
  // Set-Cookie / Vary are judged on the ORIGINAL upstream
  // headers (stricter): a Connection-nominated Set-Cookie or
  // Vary still marks the response personalised / unkeyable.
  // Cache-Control / Age / Date / Expires / Pragma below come
  // from `headers`, the hop-by-hop-stripped copy, so a
  // nominated Cache-Control never acts as a grant and
  // nominated Age/Date/Expires/Pragma never set (or forbid)
  // the stored lifetime.
  const original = originalHeaders || headers;
  if (guardHas(original, "set-cookie")
      || guardHas(request.headers, "cookie")
      || guardHas(request.headers, "authorization"))
    return none;
  // Headers.get combines ALL Vary fields into one comma list,
  // so a second "Vary: Accept-Language" beside "Vary:
  // Accept-Encoding" is seen here and keeps the response out
  // of a cache keyed without language -- same rule as core.
  // antiGrantHeaders also refuses a nominated Set-Cookie/Vary:
  // storing the copy would let a stale serve re-issue a grant
  // without the guard header.
  if (antiGrantHeaders(original)) return none;
  if (pragmaNoCache(headers)) return none;
  const expires = expiresCapSeconds(headers, rederive);
  if (expires.state === "anti") return none;
  if (malformedCacheControl(headers.get("cache-control")))
    return none;
  // Malformed Age: ageing unvalidated, never stored.
  if (malformedAge(headers.get("age"))) return none;
  const d = parseCacheControl(headers.get("cache-control"));
  if ("no-store" in d || "private" in d || "no-cache" in d)
    return none;
  const statik = STATIC_RE.test(url.pathname);
  const explicit = ccSeconds(d, "stale-if-error");
  if (!statik && !(explicit > 0)) return none;
  let lifetime = ccSeconds(d, "s-maxage");
  if (lifetime === null) lifetime = ccSeconds(d, "max-age");
  if (lifetime === null) lifetime = expires.cap;
  if (lifetime === null) lifetime = statik ? 300 : 0;
  if (expires.cap !== null)
    lifetime = Math.min(lifetime, expires.cap);
  const mustRevalidate = "must-revalidate" in d
    || "proxy-revalidate" in d;
  let staleWindow;
  if (explicit === 0) staleWindow = 0;
  else if (explicit !== null) staleWindow = Math.min(explicit, 3600);
  else if (mustRevalidate) staleWindow = 0;
  else staleWindow = statik ? 3600 : 0;
  // Age is a delta-seconds: capped parse (Age=999... must age
  // the response out, not become Infinity/NaN and slip past).
  let initialAge = parseAgeSeconds(headers.get("age")) || 0;
  // Strict HTTP-date only (an invalid Date already refused
  // admission above via expiresCapSeconds).
  const dateMs = parseHttpDateMs(headers.get("date"));
  if (dateMs !== null)
    initialAge = Math.max(initialAge,
      (Date.now() - dateMs) / 1000, 0);
  initialAge = Math.min(initialAge, MAX_DELTA_SECONDS);
  if (initialAge > lifetime + staleWindow) return none;
  if (lifetime - initialAge <= 0 && staleWindow <= 0) return none;
  return {{ store: true, lifetime, staleWindow, initialAge,
            mustRevalidate }};
}}

// Shared cache-key / invalidation-URI normalisation, aligned
// with the core proxy: the stale key, the generation key and
// write invalidation MUST derive the URI the same way, or
// equivalent spellings split and a pre-write copy survives.
// * Unreserved percent-encodings decode (/%61pp.css?x=%7e ==
//   /app.css?x=~); reserved encodings stay, hex upper-cased.
// * Dot PIECES resolve piece-aware (see normalizedUri): a
//   visitor collapsedPath carrying one is refused 400, so
//   the key side only sees legal spellings, but a same-host
//   Location may spell the written resource with a dot
//   piece hidden by ;params or an encoded separator
//   (/a/..;x/app.css, /a;b%2f../app.css) and must land on
//   the stored copy's key.  Surviving pieces keep their
//   separator spelling (/a%2fb.css != /a/b.css, the near
//   miss /a;..%2fb.css verbatim).
// * Canonical origin: scheme folded to https, host
//   lower-cased (URL does), ONE trailing root dot stripped,
//   userinfo dropped (URL origin already excludes it), and
//   ports 80/443 dropped whichever scheme spelled them --
//   so the same host across http/https shares one stale
//   cache and one generation, and an http:// Location (or
//   userinfo / trailing-dot Location) on the same host
//   invalidates the https:// copy.
function normalizePercent(text) {{
  return String(text).replace(/%([0-9a-fA-F]{{2}})/g,
    (match, hex) => {{
      const char = String.fromCharCode(parseInt(hex, 16));
      return /[A-Za-z0-9\\-._~]/.test(char)
        ? char : "%" + hex.toUpperCase();
    }});
}}

function normalizedUri(url) {{
  // Repeated literal slashes collapse and dot PIECES
  // resolve piece-aware, aligned with the core proxy's
  // _normalize_uri.  URL parsing already resolves
  // literal/percent dot segments (and folds backslashes)
  // before this runs; what it does NOT resolve is a dot
  // piece hidden by ;params or an encoded separator --
  // /a/..;x/app.css, /a;b%2f../app.css, /a%2f../app.css
  // all key/invalidate as /app.css here, the resource a
  // params/separator/dot-resolving upstream serves and
  // a Location naming one must invalidate.  Surviving
  // pieces keep their separator spelling, so
  // /a%2fb.css keys apart from /a/b.css and the near
  // miss /a;..%2fb.css is preserved, never resolved;
  // a ".." piece pops the last non-empty piece
  // (/a%2fb/..;x/app.css -> /a/app.css); an empty piece
  // a resolved dot piece strands folds with the literal
  // slash after it (/.%2f/app.css -> /app.css), never
  // re-joining into a non-idempotent "//".
  const text = normalizePercent(url.pathname + url.search);
  const q = text.indexOf("?");
  const pathPart = q === -1 ? text : text.slice(0, q);
  const query = q === -1 ? "" : text.slice(q);
  // [separator-before, piece] entries, core-mirrored: a
  // literal segment splits into pieces on encoded
  // separators / backslash (after percent normalisation
  // only "%2F"/"%5C" spellings remain; a literal
  // backslash cannot survive URL parsing here but the
  // rule is kept identical), the first piece's
  // separator is the literal "/" opening the segment,
  // later pieces keep theirs.  An empty literal segment
  // (//) drops; an empty piece inside a non-empty
  // segment keeps its spelling (/%2F, /a%2F%2Fb).
  const pieces = [];
  for (const segment of pathPart.split("/")) {{
    let pos = 0;
    let sepBefore = "/";
    for (const match of segment.matchAll(/%2F|%5C|\\\\/g)) {{
      pieces.push([sepBefore,
                   segment.slice(pos, match.index),
                   segment === ""]);
      sepBefore = match[0];
      pos = match.index + match[0].length;
    }}
    pieces.push([sepBefore, segment.slice(pos),
                 segment === ""]);
  }}
  const trailingSlash = pathPart.endsWith("/")
    || (pieces.length > 0
        && pieceDotKind(pieces[pieces.length - 1][1])
           !== null);
  const stack = [];
  for (const [sepBefore, piece, segmentEmpty] of pieces) {{
    const kind = pieceDotKind(piece);
    if (kind === ".") continue;  // dot piece resolved away
    if (kind === "..") {{
      // Pop the last non-empty piece (and empty pieces
      // after it), then strip empty pieces left trailing
      // -- the separator run to the popped piece
      // collapses with it (core _normalize_uri same).
      let cut = 0;
      for (let i = stack.length - 1; i >= 0; i--) {{
        if (stack[i][1]) {{ cut = i; break; }}
      }}
      stack.length = cut;
      while (stack.length && !stack[stack.length - 1][1])
        stack.pop();
      continue;
    }}
    if (segmentEmpty) continue;  // collapses literal //
    stack.push([sepBefore, piece]);
  }}
  // First surviving piece always opens with "/"
  // (/a%2F..%2Fapp.css -> /app.css); later pieces keep
  // their separator spelling.  A residual empty piece
  // left by a resolved dot piece must not re-join into
  // a literal "//" (/.%2F/app.css -> /app.css,
  // /a/%2F./b.css -> /a/b.css, /a/..%2F/b.css ->
  // /b.css): the "//" spelling re-normalises to the
  // folded one, so keeping it was non-idempotent and a
  // Location spelled that way missed the stored copy.
  // Fold only a literal "/" separator doubling the
  // slash already emitted; "%2F"/"%5C"/backslash never
  // equals "/", so encoded spellings stay verbatim
  // (/%2F/app.css, /a/%2F/b.css distinct keys), core
  // _normalize_uri same.
  let resolved = "";
  for (let i = 0; i < stack.length; i++) {{
    let sep = i === 0 ? "/" : stack[i][0];
    if (sep === "/" && resolved.endsWith("/")) sep = "";
    resolved += sep + stack[i][1];
  }}
  resolved = resolved || "/";
  if (trailingSlash && !resolved.endsWith("/"))
    resolved += "/";
  return resolved + query;
}}

function canonicalOrigin(url) {{
  // URL hostname lower-cases and compresses IPv6 literals
  // ([0:0::1] -> [::1]), aligned with the core proxy.
  let host = url.hostname.toLowerCase();
  if (host.endsWith(".") && host.length > 1)
    host = host.slice(0, -1);
  const port = (url.port === "80" || url.port === "443")
    ? "" : url.port;
  return "https://" + host + (port ? ":" + port : "");
}}

// Per-URI invalidation generation, kept as a marker entry
// in the same Cache API (same datacenter as the stale copies
// it guards).  A successful write bumps the generation for
// its target URI and same-host Location/Content-Location
// URIs; the generation is part of the stale key, so every
// Accept-Encoding variant of the pre-write copy becomes
// unreachable at once (the Cache API cannot enumerate or
// purge variants), and an in-flight pre-write GET -- which
// captured the old generation before fetching -- stores its
// copy under the old-generation key, where no later fallback
// will ever look.  A generation read FAILURE returns null:
// no stale serve and no store for that request (fail closed,
// like the core proxy's generation check).
function cacheGenKey(origin, uri) {{
  const key = new URL("/__tribox_cache_gen__", origin);
  key.searchParams.set("u", uri);
  return new Request(key.toString(), {{ method: "GET" }});
}}

// Same-isolate tombstones for generation bumps whose
// Cache API put FAILED (after retries): keyed by
// origin+URI, holding the tombstone generation every
// later read in THIS isolate must see instead of the
// stale marker.  Without it, a failed bump left the old
// generation in place and this isolate kept serving the
// pre-write copy stale.  Bounded (oldest evicted past
// the cap) -- but eviction must not resurrect: the
// first eviction raises the OVERFLOW epoch below, and
// from then on a URI with no live tombstone reads as
// "tombstone-overflow-<epoch>" instead of its marker,
// orphaning every copy stored under a marker or an
// older epoch.  Every later eviction, and every
// successful bump while overflowed, advances the epoch
// (a successful bump would otherwise leave a copy
// stored under the overflow generation servable after
// the write it predates).  Post-overflow copies store
// and serve under the current epoch normally.  A
// tombstone is isolate memory only -- a fresh isolate /
// another datacenter has none, and a marker evicted
// from the Cache API reads as "0" again there
// (residual in the header comment).
const generationTombstones = new Map();
let generationTombstoneOverflowEpoch = 0;
function tombstoneKey(origin, uri) {{
  return origin + "|" + uri;
}}

async function readCacheGeneration(url) {{
  const origin = canonicalOrigin(url);
  const uri = normalizedUri(url);
  const tombstone = generationTombstones.get(
    tombstoneKey(origin, uri));
  if (tombstone !== undefined) return tombstone;
  if (generationTombstoneOverflowEpoch > 0)
    // Overflowed: the marker can no longer be trusted
    // (an evicted tombstone's URI would read its
    // pre-write marker generation again).  The epoch
    // generation orphans every older copy; only copies
    // stored under THIS epoch are servable.
    return "tombstone-overflow-"
      + generationTombstoneOverflowEpoch;
  try {{
    const hit = await cacheMatch(
      cacheGenKey(origin, uri));
    if (!hit) return "0";
    return hit.headers.get("x-tribox-gen") || "0";
  }} catch {{ return null; }}
}}

function installGenerationTombstone(origin, uri, gen) {{
  // Tombstone this isolate for the URI: the tombstone
  // generation is unique, so copies stored under the old
  // generation become unreachable here, staleFallback's
  // generation re-read refuses a pre-write copy captured
  // before the write, and a post-write copy stores under the
  // tombstone generation (servable until a real bump lands
  // and orphans it -- safe, never the reverse).
  const key = tombstoneKey(origin, uri);
  generationTombstones.delete(key);
  generationTombstones.set(key, "tombstone-" + gen);
  while (generationTombstones.size > 1024) {{
    generationTombstones.delete(
      generationTombstones.keys().next().value);
    // Evicting a tombstone raises/advances the overflow
    // epoch: the evicted URI (and every copy stored
    // under a marker or older epoch) is orphaned, never
    // resurrected through its stale marker.
    generationTombstoneOverflowEpoch++;
  }}
}}

// Generation puts serialise per origin+URI on a capped
// promise chain.  The caller (a write response) races the
// whole bump against the write deadline and tombstones on
// timeout, so it never hangs on a hung put; the chain task
// itself waits for every put attempt to actually settle
// before the next bump's put may start, so a timed-out put
// landing late lands BEFORE the newer generation, never
// after it (a late older marker would roll the generation
// back and resurrect copies stored under it).  Queued bumps
// superseded by a newer bump for the same URI are discarded
// without putting (the newer tombstone/marker governs), and
// the chain is length-capped: past the cap the put is
// dropped and the tombstone alone invalidates in this
// isolate, rather than queueing unboundedly behind a hung
// put.  Cross-isolate late landings remain the per-datacenter
// residual in the header comment.
const generationPutChains = new Map();
let generationPutSeq = 0;
const GENERATION_PUT_CHAIN_MAX = 4;
const GENERATION_PUT_KEYS_MAX = 1024;

async function putGenerationMarker(origin, uri, gen, seq,
                                   state) {{
  // Retry the put: a transient Cache API fault must not
  // leave the pre-write generation servable.  Each attempt
  // races the write deadline; a timed-out attempt may still
  // land late with THIS generation (harmless beside a retry
  // of the same gen), and all attempts are awaited to settle
  // before the chain releases (see above).
  const attempts = [];
  let landed = false;
  for (let attempt = 0; attempt < 3 && !landed; attempt++) {{
    let putPromise;
    try {{
      putPromise = Promise.resolve(caches.default.put(
        cacheGenKey(origin, uri),
        new Response(null, {{ status: 200, headers: {{
          // Outlive any stale copy it invalidates (stale
          // retention is fresh+staleWindow, staleWindow
          // capped at 3600 here); if the marker expired
          // first, the generation would read as "0" again
          // and a pre-write copy could resurrect -- cache
          // EVICTION can still do exactly that in an
          // isolate with no tombstone (header residual).
          "cache-control": "public, max-age=31536000",
          "x-tribox-gen": gen }} }})));
    }} catch (err) {{ putPromise = Promise.reject(err); }}
    attempts.push(putPromise);
    putPromise.catch(() => {{}});
    try {{
      const result = await raceWriteDeadline(
        putPromise, KV_CACHE_WRITE_TIMEOUT_MS);
      if (result !== WRITE_TIMEOUT) landed = true;
    }} catch {{ /* attempt failed: retry / tombstone below */ }}
    if (!landed && attempt < 2)
      await new Promise(r => setTimeout(r, 10 * (attempt + 1)));
  }}
  await Promise.allSettled(attempts);
  if (landed) {{
    if (seq === state.latestSeq) {{
      // Latest bump landed and no earlier put can land after
      // it (chain order): the marker is authoritative again,
      // so any tombstone for this URI (ours on timeout, or an
      // older bump's) clears.
      generationTombstones.delete(tombstoneKey(origin, uri));
      if (generationTombstoneOverflowEpoch > 0)
        // Overflowed reads ignore the marker just
        // written, so advance the epoch instead: copies
        // stored under the previous epoch (pre-write
        // included) are orphaned by this write.
        generationTombstoneOverflowEpoch++;
    }}
    return true;
  }}
  installGenerationTombstone(origin, uri, gen);
  return false;
}}

async function bumpCacheGeneration(origin, uri, ctx) {{
  const gen = Date.now().toString(36) + "-"
    + Math.random().toString(36).slice(2, 10);
  const key = tombstoneKey(origin, uri);
  let state = generationPutChains.get(key);
  if (!state) {{
    if (generationPutChains.size >= GENERATION_PUT_KEYS_MAX) {{
      installGenerationTombstone(origin, uri, gen);
      return false;
    }}
    state = {{ tail: Promise.resolve(), pending: 0,
               latestSeq: 0 }};
    generationPutChains.set(key, state);
  }}
  if (state.pending >= GENERATION_PUT_CHAIN_MAX) {{
    // Chain full behind a hung/slow put: drop this put, the
    // tombstone invalidates in this isolate at once.  The
    // existing chain tail is still registered under this
    // request's ctx, renewing its post-response window.
    registerBackground(ctx, state.tail);
    installGenerationTombstone(origin, uri, gen);
    return false;
  }}
  const seq = ++generationPutSeq;
  state.latestSeq = seq;
  state.pending++;
  const task = state.tail.catch(() => {{}}).then(async () => {{
    try {{
      if (seq < state.latestSeq) return false; // superseded
      return await putGenerationMarker(
        origin, uri, gen, seq, state);
    }} finally {{
      state.pending--;
      if (state.pending === 0
          && generationPutChains.get(key) === state)
        generationPutChains.delete(key);
    }}
  }});
  state.tail = task.catch(() => {{}});
  // Register the chain tail BEFORE racing the caller
  // deadline: on timeout the write response returns with
  // the put still in flight, and waitUntil is what keeps
  // it (and every bump queued behind it) from being
  // cancelled with the invocation.
  registerBackground(ctx, state.tail);
  const result = await raceWriteDeadline(
    task, KV_CACHE_WRITE_TIMEOUT_MS).catch(() => false);
  if (result === WRITE_TIMEOUT) {{
    // Caller budget spent: tombstone NOW, before the write
    // response returns, so this isolate never serves the
    // pre-write generation while the put is still in flight.
    // If the put later lands as the latest bump, the chain
    // task clears the tombstone; if it never lands, the
    // tombstone stands.
    installGenerationTombstone(origin, uri, gen);
    return false;
  }}
  return result;
}}

// RFC 9111 section 4.4 invalidation on a non-error (2xx/3xx)
// response to an unsafe method: target URI plus same-host
// Location / Content-Location URIs, all variants (via the
// generation bump).  Same host across scheme counts (an
// http:// Location invalidates the https:// copy; userinfo
// and a trailing root dot are stripped by canonicalOrigin).
// Headers.get() comma-combines repeated Location fields, so
// the combined value is split on commas -- the whole value
// is ALSO tried as one URI, so a single Location whose path
// legitimately contains a comma still lands, at the cost of
// possibly bumping an extra generation (invalidation only
// ever drops).  Awaited before the write response is
// returned, so the next visitor in this datacenter already
// sees the new generation.
async function invalidateForWrite(request, url, respHeaders, ctx) {{
  if (["GET", "HEAD", "OPTIONS", "TRACE"]
      .includes(requestMethod(request))) return;
  const origin = canonicalOrigin(url);
  const uris = new Set([normalizedUri(url)]);
  for (const name of ["location", "content-location"]) {{
    // Normalised read: a Content_Location variant still
    // invalidates (invalidation only ever drops).
    const value = guardGet(respHeaders, name);
    if (!value || !value.trim()) continue;
    const candidates = [value.trim()];
    if (value.includes(","))
      candidates.push(...value.split(",")
        .map(piece => piece.trim()));
    for (const candidate of new Set(candidates)) {{
      if (!candidate) continue;
      let target;
      try {{ target = new URL(candidate, url); }}
      catch {{ continue; }}
      if (!["http:", "https:"].includes(target.protocol))
        continue;
      if (canonicalOrigin(target) !== origin) continue;
      uris.add(normalizedUri(target));
    }}
  }}
  // Parallel: each bump races the write deadline, so a hung
  // marker put delays the write response by one budget, not
  // one per invalidated URI.
  await Promise.all([...uris].map(
    uri => bumpCacheGeneration(origin, uri, ctx)));
}}

// Accept-Encoding normalised for the stale key exactly as
// the core proxy keys it (_cache_key): all fields merged
// (Headers.get comma-combines them), then case, spacing
// around commas / ";" parameters / "=", and exact duplicate
// codings do not split one variant into several keys --
// "GZip , BR ; q = 0.8 , gzip" and "gzip,br;q=0.8" are the
// same variant.  Token ORDER is kept (preference order may
// matter upstream), so a reordered list is a different key.
function normalizedAcceptEncoding(headers) {{
  const codings = [];
  for (const token of (guardGet(headers, "accept-encoding")
      || "").split(",")) {{
    const coding = token.trim().toLowerCase()
      .replace(/\\s*;\\s*/g, ";")
      .replace(/\\s*=\\s*/g, "=")
      .replace(/\\s+/g, " ");
    if (coding && !codings.includes(coding))
      codings.push(coding);
  }}
  return codings.join(",");
}}

// Stale-copy cache key, aligned with the core proxy key
// (host, path+query, Accept-Encoding) plus the invalidation
// generation above: the Cache API keys by URL alone, so
// Accept-Encoding -- the one Vary field admitted -- is folded
// into a synthetic same-origin key URL, or a gzip variant
// could be served stale to an identity-only visitor.
function staleCacheKey(request, url, generation) {{
  const key = new URL("/__tribox_stale_cache__",
                      canonicalOrigin(url));
  key.searchParams.set("u", normalizedUri(url));
  key.searchParams.set("ae",
    normalizedAcceptEncoding(request.headers));
  key.searchParams.set("gen", generation || "0");
  return new Request(key.toString(), {{ method: "GET" }});
}}

// Same-isolate store serialisation, keyed by stale key:
// concurrent stores for one key run their match-check + put
// one at a time on a promise chain, so an older response
// whose put was slow cannot land after (and overwrite) a
// newer copy stored meanwhile -- the check-then-put race
// the Cache API's lack of compare-and-swap would otherwise
// leave open inside one isolate.  The chain task waits for
// its put to actually settle before the next store starts
// (the waitUntil caller races the write deadline instead),
// so a put that lands after its caller timed out still
// lands before any newer copy.  Queued stores superseded by
// a newer store for the same key are discarded without
// putting, and both the per-key chain length and the number
// of tracked keys are capped: past a cap the incoming copy
// is dropped (best-effort stale copy) rather than queueing
// unboundedly behind a hung put.  RESIDUAL: the chain is
// per-isolate memory only.  Another isolate in the same
// datacenter, or another datacenter (the Cache API itself
// is per-datacenter), has its own chain and its own cache,
// so cross-isolate / cross-datacenter concurrent stores can
// still overwrite newer with older, and a write's
// generation bump in one datacenter does not invalidate
// another datacenter's copy.  Copies still age out on
// their stale window; there is no cross-datacenter
// invalidation in this form.
const staleStoreChains = new Map();
let staleStoreSeq = 0;
const STALE_STORE_CHAIN_MAX = 4;
const STALE_STORE_KEYS_MAX = 1024;
function enqueueStaleStore(key, task, seq) {{
  // ``seq`` is assigned at store ADMISSION (stored-at order),
  // not here: buffering durations differ, and an older copy
  // that buffers slowly must not become "latest" by
  // enqueueing after a newer copy.
  const keyUrl = key.url;
  let state = staleStoreChains.get(keyUrl);
  if (!state) {{
    if (staleStoreChains.size >= STALE_STORE_KEYS_MAX)
      return null;               // drop copy, bounded memory
    state = {{ tail: Promise.resolve(), pending: 0,
              latestSeq: 0 }};
    staleStoreChains.set(keyUrl, state);
  }}
  if (seq < state.latestSeq)
    // Already superseded: drop this copy, but still return
    // the live chain tail so the caller can register it
    // with ctx.waitUntil under this request (renewing the
    // post-response window for the newer store).
    return state.tail;
  if (state.pending >= STALE_STORE_CHAIN_MAX)
    return state.tail;           // drop copy, bounded chain
  state.latestSeq = seq;
  state.pending++;
  const run = state.tail.catch(() => {{}}).then(async () => {{
    try {{
      if (seq < state.latestSeq) return;  // superseded queued
      await task();
    }} finally {{
      state.pending--;
      if (state.pending === 0
          && staleStoreChains.get(keyUrl) === state)
        staleStoreChains.delete(keyUrl);
    }}
  }});
  state.tail = run.catch(() => {{}});
  return state.tail;
}}

// Stale-store admission size cap, aligned with the core
// proxy's per-entry cache cap: a copy larger than this
// is never stored, however cacheable its headers look.
const STALE_STORE_MAX_BYTES = 1024 * 1024;
// Overall deadline for the bounded store buffer: an
// unknown-length (or trickling declared-length) body
// that has not completed within this window is refused
// and its clone reader cancelled, so waitUntil is never
// held open by an endless/slow stream accumulating a
// copy that may never complete.  The visitor response
// is unaffected (this reads a clone).
const STALE_STORE_TIMEOUT_MS = 10000;

// Bounded-buffer a cloned body for the stale store:
// returns the bytes only when the WHOLE body completes
// within the cap; an over-cap, errored or endless
// (streaming) body returns null and stores nothing.
// The clone reader is cancelled the moment the cap is
// exceeded, so an unknown-length stream can never make
// the store buffer unboundedly or hold waitUntil open
// accumulating a body that will be refused anyway.
async function readBoundedBody(resp, maxBytes) {{
  if (!resp.body) return new Uint8Array(0);
  const reader = resp.body.getReader();
  const chunks = [];
  let total = 0;
  const deadline = Date.now() + STALE_STORE_TIMEOUT_MS;
  try {{
    for (;;) {{
      const remaining = deadline - Date.now();
      if (remaining <= 0) {{
        // Not awaited: cancelling one tee branch can
        // itself hang until the visitor branch ends.
        try {{ reader.cancel().catch(() => {{}}); }}
        catch {{ /* gone */ }}
        return null;
      }}
      let timer = null;
      const timedOut = new Promise(resolve => {{
        timer = setTimeout(() => resolve(null), remaining);
      }});
      const result = await Promise.race(
        [reader.read(), timedOut]);
      clearTimeout(timer);
      if (result === null) {{
        // Store deadline: cancel the clone reader and
        // refuse the copy; never wait on the stream.
        // Not awaited: cancelling one tee branch can
        // itself hang until the visitor branch ends.
        try {{ reader.cancel().catch(() => {{}}); }}
        catch {{ /* gone */ }}
        return null;
      }}
      const {{ done, value }} = result;
      if (done) break;
      total += value.byteLength;
      if (total > maxBytes) {{
        // Not awaited: cancelling one tee branch can
        // itself hang until the visitor branch ends.
        try {{ reader.cancel().catch(() => {{}}); }}
        catch {{ /* gone */ }}
        return null;
      }}
      chunks.push(value);
    }}
  }} catch {{ return null; }}
  const out = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {{
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }}
  return out;
}}

function storeStaleCopy(request, url, resp, headers, ctx,
                        originalHeaders, generation) {{
  // Generation unknown (marker read failed): do not store --
  // the copy could not be generation-checked at fallback.
  if (generation === null || generation === undefined) return;
  const policy = cachePolicy(request, url, headers, resp.status,
                             originalHeaders);
  if (!policy.store) return;
  // Admission, before any clone: SSE / streaming bodies
  // are never stored (an event stream has no complete
  // body to serve stale), a declared length over the cap
  // (or unparseable) is refused outright, and an
  // unknown-length body is admitted only through the
  // bounded buffer below -- never put() as a live stream
  // the Cache API would accumulate without bound.
  if (isSseResponse(headers)
      || isSseResponse(originalHeaders || headers)) return;
  const declared = guardGet(headers, "content-length");
  if (declared !== null) {{
    const text = declared.trim();
    if (!/^[0-9]+$/.test(text)
        || Number(text) > STALE_STORE_MAX_BYTES) return;
  }}
  const stored = new Headers(headers);
  // Retention copy only: it is matched manually on error and
  // never served fresh, so its Cache API lifetime is extended
  // to fresh+stale while the ORIGINAL directives/age are kept
  // in x-tribox-* headers for the stale decision (stripped
  // before serving).
  stored.set("x-tribox-stored-cc",
             headers.get("cache-control") || "");
  const storedAt = Date.now() / 1000;
  stored.set("x-tribox-stored-at", String(storedAt));
  stored.set("x-tribox-initial-age", String(policy.initialAge));
  stored.set("x-tribox-gen", generation);
  // The admission-time lifetime, already capped by Expires:
  // the stale re-check must not re-derive a longer one from
  // the raw max-age after Expires has passed.
  stored.set("x-tribox-lifetime", String(policy.lifetime));
  const retain = Math.max(0, Math.ceil(
    policy.lifetime - policy.initialAge + policy.staleWindow));
  stored.set("cache-control", `public, max-age=${{retain}}`);
  stored.delete("age");
  // Clone NOW, before the visitor body is disturbed; the
  // bounded buffer runs in waitUntil, and only a complete
  // in-cap body enters the per-key store chain.
  let clone;
  try {{ clone = resp.clone(); }} catch {{ return; }}
  const key = staleCacheKey(request, url, generation);
  const storeSeq = ++staleStoreSeq;  // admission order, above
  // Best-effort: a Cache API fault must not fail the visitor
  // response that was already fetched successfully.  The
  // existing copy is checked first: a concurrent OLDER
  // response completing late must not overwrite a newer
  // stored copy -- newer stored-at, or newer effective
  // origin time (stored-at minus initial Age/Date age),
  // wins, like the core proxy's _cache_store guard.  The
  // check + put run on the per-key promise chain above, so
  // within this isolate they cannot interleave with another
  // store for the same key (cross-isolate / cross-
  // datacenter residual: see staleStoreChains).
  try {{
    registerBackground(ctx, (async () => {{
      const buffered = await readBoundedBody(
        clone, STALE_STORE_MAX_BYTES);
      if (buffered === null) return;
      stored.set("content-length", String(buffered.byteLength));
      const copy = new Response(buffered,
        {{ status: resp.status, headers: stored }});
      const enqueued = enqueueStaleStore(key, async () => {{
        try {{
          const existing = await cacheMatch(key);
          if (existing) {{
            // Headers only are judged; the matched body is
            // discarded either way (refuse or overwrite).
            discardBody(existing);
            const exStored = Number(
              existing.headers.get("x-tribox-stored-at"));
            const exAge = Number(
              existing.headers.get("x-tribox-initial-age")) || 0;
            if (Number.isFinite(exStored) && exStored > 0
                && (exStored > storedAt
                    || exStored - exAge
                       > storedAt - policy.initialAge))
              return;
          }}
          // The put itself is awaited to settle inside the
          // chain (ordering vs newer copies); the waitUntil
          // caller below races the write deadline, so a hung
          // put cannot hold waitUntil open, and its late
          // landing still precedes any newer store.
          await caches.default.put(key, copy);
        }} catch {{ /* best effort */ }}
      }}, storeSeq);
      // Register the store chain TAIL itself with
      // ctx.waitUntil: this buffering task races the write
      // deadline below and may settle while the put is
      // still in flight, and a settled waitUntil no longer
      // keeps the chain alive past the response.  The tail
      // registration does (30-second shared residual).
      registerBackground(ctx, enqueued);
      if (enqueued)
        await raceWriteDeadline(
          enqueued, KV_CACHE_WRITE_TIMEOUT_MS)
          .catch(() => {{}});
    }})());
  }} catch {{ /* best effort */ }}
}}

async function staleFallback(request, url, generation) {{
  // Stale-if-error fallback, decided from the ORIGINAL upstream
  // directives: must-revalidate / stale-if-error=0 copies are
  // refused, the stale window is capped by stale-if-error=N,
  // and Age/Date age counts against fresh+stale.  Dynamic or
  // personalised responses without explicit stale permission
  // were never stored, so are never served.
  if (!["GET", "HEAD"].includes(requestMethod(request)))
    return null;
  // Request no-store is refused a stale copy too (that visitor
  // forbade every cache on the path); request no-cache and
  // max-age=0 keep the stale-if-error exception -- they asked
  // for revalidation, it was attempted and failed.  This
  // Worker never serves a FRESH hit (every request fetches
  // upstream first), so max-age=0 / no-cache already bypass
  // any fresh copy by construction.
  if (requestNoStoreEffective(request.headers)) return null;
  if (hasRequestBody(request)) return null;
  if (hasUnderscoreGuardVariant(request.headers)) return null;
  if (guardHas(request.headers, "cookie")
      || guardHas(request.headers, "authorization")
      || guardHas(request.headers, "range")
      || hasTrailerField(request.headers))
    return null;
  // Generation unknown (marker read failed) or moved by a
  // successful write since this request started: no stale
  // copy may be served for it.  The generation is in the
  // key, and the stored copy's own generation stamp is
  // checked too, so a pre-write copy cannot be resurrected
  // even if it is somehow matched.
  if (generation === null || generation === undefined)
    return null;
  let hit;
  try {{
    hit = await cacheMatch(
      staleCacheKey(request, url, generation));
  }} catch {{ return null; }} // cache fault: degraded, not 500
  if (!hit) return null;
  // Every refusal below discards the matched hit's body
  // (guarded cancel, never awaited -- see discardBody);
  // only a served GET hands hit.body to the visitor.
  const refuseStale = () => {{ discardBody(hit); return null; }};
  const hitGen = hit.headers.get("x-tribox-gen");
  if (hitGen !== null && hitGen !== generation)
    return refuseStale();
  const originalCc = hit.headers.get("x-tribox-stored-cc")
    ?? hit.headers.get("cache-control") ?? "";
  const probe = new Headers(hit.headers);
  probe.set("cache-control", originalCc);
  probe.delete("set-cookie");
  const policy = cachePolicy(
    new Request(request.url, {{ method: "GET" }}),
    url, probe, hit.status, undefined, true);
  if (!policy.store || policy.staleWindow <= 0)
    return refuseStale();
  const storedLifetime = Number(
    hit.headers.get("x-tribox-lifetime"));
  if (Number.isFinite(storedLifetime) && storedLifetime >= 0)
    policy.lifetime = Math.min(policy.lifetime, storedLifetime);
  const storedDateMs = parseHttpDateMs(hit.headers.get("date"));
  const storedAt = Number(hit.headers.get("x-tribox-stored-at"))
    || (storedDateMs === null ? 0 : storedDateMs / 1000)
    || (Date.now() / 1000);
  const initialAge = Math.min(MAX_DELTA_SECONDS, Number(
    hit.headers.get("x-tribox-initial-age")) || policy.initialAge);
  const ageNow = initialAge + Math.max(0, Date.now() / 1000 - storedAt);
  const deadlineAge = policy.lifetime + policy.staleWindow;
  if (ageNow > deadlineAge) return refuseStale();
  // Re-read the generation immediately before the stale
  // decision: the captured generation is from request start,
  // and a successful write may have bumped it while this
  // request was retrying upstream -- the copy matched under
  // the old generation is then pre-write and must NOT be
  // served, however fresh its stale window looks.  A read
  // failure (null) refuses stale too (fail closed).
  const currentGeneration = await readCacheGeneration(url);
  if (currentGeneration === null
      || currentGeneration !== generation)
    return refuseStale();
  const headers = stripHopByHop(hit.headers, false);
  headers.delete("x-tribox-stored-cc");
  headers.delete("x-tribox-stored-at");
  headers.delete("x-tribox-initial-age");
  headers.delete("x-tribox-lifetime");
  headers.delete("x-tribox-gen");
  const remaining = Math.max(0, Math.floor(deadlineAge - ageNow));
  // Preserve the ORIGINAL directive set -- never invent
  // "public" for a dynamic explicit-stale response that
  // never granted it (core _serve_cached same口径); only
  // the lifetimes are recomputed.  Synthesised static
  // copies carry the public header this Worker itself
  // issued, preserved here like any original directive.
  // stale-while-revalidate is filtered, not re-issued
  // whole: its window ran from the original freshness
  // expiry, so stacking it beside max-age=0 + remaining
  // stale-if-error would extend downstream stale serving
  // past this entry's deadline (core _serve_cached same).
  const kept = originalCc.split(",")
    .map(token => token.trim())
    .filter(token => token && !["max-age", "s-maxage",
      "stale-if-error", "stale-while-revalidate"].includes(
        token.split("=")[0].trim().toLowerCase()));
  headers.set("cache-control",
    [...kept, "max-age=0",
     `stale-if-error=${{remaining}}`].join(", "));
  headers.set("warning", '110 - "Response is Stale"');
  headers.set("age", String(Math.min(MAX_DELTA_SECONDS,
                                     Math.floor(ageNow))));
  if (requestMethod(request) === "HEAD")
    discardBody(hit); // HEAD serves headers only
  return new Response(
    requestMethod(request) === "HEAD" ? null : hit.body,
                      {{ status: hit.status, headers }});
}}

export default {{
  async fetch(request, env, ctx) {{
    if (requestMethod(request) === "CONNECT"
        || requestMethod(request) === "TRACE")
      // No tunnelling, no echo: refused in every entry
      // form (the fetch runtime forbids both methods
      // outright), before any cache/backend contact.
      return new Response("method not supported",
        {{ status: 501, headers: {{
          "content-type": "text/plain; charset=utf-8",
          "cache-control": "no-store" }} }});
    const url0 = new URL(request.url);
    // Repeated slashes collapse before routing/fetch/key
    // alike (//app.css == /app.css, the resource actually
    // served; core refuses a // target outright, the
    // Worker runtime has already parsed it into a URL).
    const collapsedPath = url0.pathname.replace(/\\/{{2,}}/g, "/");
    if (hasDotPiece(collapsedPath))
      // Dot piece in the visitor path, judged on
      // collapsedPath in the base-url order (hasDotPiece:
      // segment split on %2f/%5c first, then each piece's
      // own ;params stripped, %2e normalised): /a/..;x/b,
      // /a%2f../b and /a;b%2f.. (params before the
      // separator do not shield the dot piece) are 400
      // no-store before any cache/backend contact, like
      // the core _valid_request_target -- forwarding one
      // spelling while keying/invalidating another is
      // variant splitting.  Plain/percent dot segments
      // and backslashes never reach this check: the URL
      // parser already resolved/folded them into
      // collapsedPath, and fetch/key both use that
      // resolved spelling consistently (the core, which
      // forwards the raw target, refuses them instead).
      // Near misses stay legal: /a;..%2fb, /a;b%2f;..,
      // /a/;.., ...;x, ..a;x, a%2fb, a bare /%2f, and
      // dots in the query (not part of collapsedPath).
      return new Response("bad request",
        {{ status: 400, headers: {{
          "content-type": "text/plain; charset=utf-8",
          "cache-control": "no-store" }} }});
    if (collapsedPath === "/__tribox_entry_health"
        && ["GET", "HEAD"].includes(requestMethod(request))) {{
      // Entry-local health: contacts NO backend.  Point uptime
      // monitoring here, never at a machine's direct link.
      // Like the core proxy, no valid current target (none
      // pushed / expired / refused) is 503 {{"ok":false}}, not a
      // blanket 200: an entry with nowhere to send visitors is
      // not healthy, and monitoring must see that.
      const base = await readTarget(env, ctx);
      return new Response(base ? '{{"ok":true}}' : '{{"ok":false}}',
        {{ status: base ? 200 : 503, headers: {{
          "content-type": "application/json",
          "cache-control": "no-store" }} }});
    }}
    if (request.headers.get("upgrade")) {{
      // WebSocket/long connections pin to their starting duty and
      // cannot migrate at handover; clients reconnect to land on
      // the new duty.  Forward only to the current duty.
    }}
    const url = new URL(request.url);
    // Only GET/HEAD retry once sent; a write body is never
    // replayed (fetch cannot tell us nothing was sent).
    const retryable = ["GET", "HEAD"]
      .includes(requestMethod(request));
    // Declared upload size over the cap: 413 BEFORE any
    // cache/backend contact, like the core framing/size
    // validation (which buffers the body and can refuse a
    // chunked over-cap body pre-upstream too; this Worker
    // streams, so an undeclared body crossing the cap
    // aborts mid-upload instead -- see the TransformStream
    // budget below).  GET/HEAD bodies are not forwarded, so
    // no upload budget applies to them.
    if (!retryable && request.body) {{
      const declared = guardGet(
        request.headers, "content-length");
      if (declared !== null
          && declared.split(",").some(part => {{
            const text = part.trim();
            return /^[0-9]+$/.test(text)
              && Number(text) > UPLOAD_MAX_BYTES;
          }}))
        return new Response("too large",
          {{ status: 413, headers: {{
            "content-type": "text/plain; charset=utf-8",
            "cache-control": "no-store" }} }});
    }}
    // Invalidation generation captured BEFORE any upstream
    // contact (GET/HEAD only): if a successful write bumps
    // it while this request is in flight, this pre-write
    // response stores under the old generation and can
    // never be served stale afterwards.
    const cacheGeneration = retryable
      && !request.headers.get("upgrade")
      ? await readCacheGeneration(url) : null;
    for (let attempt = 0; attempt < 3; attempt++) {{
      const base = await readTarget(env, ctx); // re-read: handover pickup
      if (!base) return (await staleFallback(request, url, cacheGeneration)) || degraded();
      // Forwarded headers, aligned with the core/nginx/Caddy
      // entries: the visitor's Host/scheme travel in
      // X-Forwarded-Host/Proto (the duty machine is fetched by
      // its own host, so Host itself names the duty).  Set
      // from the request URL at this edge, overwriting any
      // visitor-supplied values.  The RFC 7239 Forwarded field
      // is deleted outright (visitor-supplied for=/host=/
      // proto= identity this edge does not verify), and
      // X-Forwarded-For is SET from cf-connecting-ip -- the
      // client IP Cloudflare itself observed -- never the
      // visitor's own XFF chain; with no cf-connecting-ip
      // (non-Cloudflare runtime) the visitor XFF is deleted
      // rather than forwarded as if verified.
      const fwdHeaders = stripHopByHop(request.headers,
                                 !!request.headers.get("upgrade"));
      const cfIp = request.headers.get("cf-connecting-ip");
      // The whole visitor identity-header family is deleted
      // (delete-only口径, every entry form) -- cf-connecting-ip
      // above was read to set X-Forwarded-For, and the
      // original field is deleted here with the rest, never
      // forwarded beside it.  No X-Real-IP is synthesised.
      // Deletion is by NORMALISED name over every field
      // present ("_" -> "-"), so underscore AND mixed
      // spellings (x_real_ip, x-real_ip, x_real-ip,
      // x_forwarded-scheme, x-forwarded_for/-host/-proto
      // variants) all go: a CGI/PHP-style stack folds "_"
      // and "-" into the same variable, resurrecting the
      // spoofed identity beside the deleted hyphen form.
      // The canonical X-Forwarded-For/-Host/-Proto are set
      // by this entry only AFTER the sweep.
      const identityNames = new Set(["forwarded",
        "x-real-ip", "x-client-ip", "client-ip",
        "cf-connecting-ip", "true-client-ip",
        "fastly-client-ip", "x-forwarded-port",
        "x-forwarded-ssl", "x-forwarded-server",
        "x-forwarded-scheme", "x-forwarded-protocol",
        "x-original-host", "x-original-url",
        "x-forwarded-for", "x-forwarded-host",
        "x-forwarded-proto"]);
      for (const name of [...fwdHeaders.keys()]) {{
        if (identityNames.has(
              name.toLowerCase().replaceAll("_", "-")))
          fwdHeaders.delete(name);
      }}
      if (cfIp) fwdHeaders.set("x-forwarded-for", cfIp);
      fwdHeaders.set("x-forwarded-host", url.host);
      fwdHeaders.set("x-forwarded-proto",
                     url.protocol.replace(/:$/, ""));
      let resp;
      // Head-only deadline: abort a duty that never sends
      // response headers within UPSTREAM_HEAD_TIMEOUT_MS.
      // The budget does NOT cover uploading the request body:
      // the body is piped through a TransformStream that
      // renews the timer on every chunk of upload progress
      // and arms it afresh when the upload finishes (flush),
      // so a slow-but-progressing upload longer than the
      // budget is not aborted as a head timeout, while a
      // stalled upload (no progress for the whole budget) or
      // a head that never arrives after the upload still is.
      // The timer is cleared as soon as fetch settles --
      // fetch resolves at the response HEAD, so clearing
      // there means the response body (SSE included) streams
      // without this timer ever firing into it.  An EARLY
      // response head can settle fetch while the upload is
      // still running (or stalled): fetchSettled then makes
      // armHeadTimer / armUploadTimer / flush no-ops, so
      // later upload progress or the upload finishing can
      // never re-arm a timer whose abort would kill the
      // already-live response body, and a late chunk that
      // crosses an upload bound then only terminates the
      // upload side (see the upload budget below).  An abort
      // lands in the same catch as any fetch failure:
      // GET/HEAD may retry, a write is NEVER replayed (the
      // abort may have cut a request the duty already
      // received, upload included).
      const headController = new AbortController();
      let headTimer = null;
      let fetchSettled = false;
      const armHeadTimer = () => {{
        if (fetchSettled) return;
        if (headTimer !== null) clearTimeout(headTimer);
        headTimer = setTimeout(
          () => headController.abort(),
          UPSTREAM_HEAD_TIMEOUT_MS);
      }};
      // Upload budget (UPLOAD_* above, core-aligned): the
      // head timer alone only catches a stall, so the
      // TransformStream also enforces one total deadline, a
      // minimum average rate after grace (deadline = start
      // + grace + uploaded/min-rate, capped by the total --
      // the core formula), and the size cap.  A timer armed
      // to the current budget deadline aborts a drip that
      // sends nothing more; each chunk re-checks and
      // re-arms.  Crossing any bound BEFORE fetch settles
      // aborts the fetch and errors the stream: the write
      // is never replayed.  Crossing it AFTER fetch has
      // settled (an early response head while the upload
      // is still running) must do neither: the shared
      // AbortController's signal also governs the live
      // response body, and throwing here would error the
      // readable side fetch is still consuming -- either
      // can kill an already-live SSE/streaming response
      // over an upload the duty has already answered past.
      // The late chunk is instead discarded with the rest
      // of the upload side only: controller.terminate()
      // closes the readable side cleanly (fetch sees a
      // truncated-but-clean EOF, never a stream error)
      // and errors the writable side, which cancels the
      // visitor upload source through the pipe.  The
      // response, its status, and the abort signal are
      // left entirely untouched; there is no status left
      // to signal the truncation with, which is the
      // inherent early-response residual (docs).
      let uploadTimer = null;
      let uploadBody = undefined;
      if (!["GET", "HEAD"].includes(requestMethod(request))
          && request.body) {{
        const uploadStartedAt = Date.now();
        let uploaded = 0;
        const armUploadTimer = () => {{
          if (fetchSettled) return;
          if (uploadTimer !== null)
            clearTimeout(uploadTimer);
          const rateDeadline = uploadStartedAt
            + UPLOAD_GRACE_MS
            + uploaded / UPLOAD_MIN_RATE_BYTES_PER_SEC * 1000;
          const deadline = Math.min(
            uploadStartedAt + UPLOAD_TOTAL_TIMEOUT_MS,
            rateDeadline);
          uploadTimer = setTimeout(
            () => headController.abort(),
            Math.max(0, deadline - Date.now()));
        }};
        const progress = new TransformStream({{
          transform(chunk, controller) {{
            uploaded += chunk.byteLength ?? chunk.length ?? 0;
            const elapsed = Date.now() - uploadStartedAt;
            if (uploaded > UPLOAD_MAX_BYTES
                || elapsed > UPLOAD_TOTAL_TIMEOUT_MS
                || elapsed > UPLOAD_GRACE_MS
                   + uploaded
                     / UPLOAD_MIN_RATE_BYTES_PER_SEC * 1000) {{
              if (fetchSettled) {{
                // Early response already live: discard
                // this chunk and the rest of the upload
                // side only -- never abort the shared
                // signal, never throw/error the readable
                // side (see the budget comment above).
                controller.terminate();
                return;
              }}
              headController.abort();
              throw new Error("upload budget exceeded");
            }}
            armHeadTimer();       // upload progress: renew
            armUploadTimer();     // budget deadline moves out
            controller.enqueue(chunk);
          }},
          flush() {{
            if (fetchSettled) return;
            if (uploadTimer !== null)
              clearTimeout(uploadTimer);
            uploadTimer = null;
            armHeadTimer();       // upload done: head wait
          }},
        }});
        uploadBody = request.body.pipeThrough(progress);
        armUploadTimer();
      }}
      armHeadTimer();
      try {{
        const init = {{
          method: requestMethod(request),
          headers: fwdHeaders,
          body: uploadBody,
          redirect: "manual", // never follow into a resting machine
          signal: headController.signal,
        }};
        // duplex: "half" ONLY with a streamed upload body:
        // Node/undici requires it for a ReadableStream body
        // (without it fetch throws), workerd does not need
        // it and accepts/ignores the member (no duplex field
        // in its RequestInit; unknown dictionary members are
        // ignored).  No body / GET / HEAD: no duplex member.
        if (uploadBody !== undefined) init.duplex = "half";
        const fetchPromise = fetch(
          base + collapsedPath + url.search, init);
        // Mark settled in a reaction registered BEFORE the
        // await below, so the flag is already set when this
        // attempt resumes -- and before any later transform
        // / flush callback can re-arm a timer (see above).
        fetchPromise.then(
          () => {{ fetchSettled = true; }},
          () => {{ fetchSettled = true; }});
        resp = await fetchPromise;
      }} catch {{
        if (retryable && attempt < 2) continue;
        return (await staleFallback(request, url, cacheGeneration)) || degraded();
      }} finally {{
        fetchSettled = true;
        if (headTimer !== null) clearTimeout(headTimer);
        if (uploadTimer !== null) clearTimeout(uploadTimer);
      }}
      if (resp.status === 101
          && request.headers.get("upgrade")) {{
        // WebSocket upgrade the visitor actually asked for:
        // return the upstream response AS-IS.  Rebuilding it
        // with new Response(...) would drop the webSocket
        // handle (and 101 is not even a constructible
        // Response status), and rewriting Cache-Control on
        // an upgrade handshake is meaningless.  The body /
        // socket is the visitor's: never discard it here.
        return resp;
      }}
      if (!Number.isInteger(resp.status)
          || resp.status > 599
          || resp.status < 200) {{
        // Attempt failure, exactly the core proxy's
        // bad_status / interim_response / unexpected_101
        // path -- never a pass-through, never a cache
        // grant, never stored, and (this branch sits before
        // write invalidation) never an invalidation: a
        // status outside 200-599 is not a trusted 2xx/3xx
        // write outcome.  Only the requested-upgrade 101
        // above escapes; an unsolicited 101, any other 1xx
        // leaked through as final, and anything above 599
        // (a duty answering 999) land here.  Falling through
        // would rebuild the response with
        // new Response(body, {{ status: 999 }}), which THROWS
        // (constructible statuses are 200-599 only) -- an
        // uncaught Worker exception instead of the
        // degradation path.  GET/HEAD retry (re-reading the
        // target, so a handover is picked up), then
        // stale/degraded; a write counts as sent and is
        // never replayed (staleFallback serves GET/HEAD
        // only, so a write degrades).  The discarded
        // attempt's body is cancelled (guarded, never
        // awaited) on BOTH the retry and the final
        // stale/degraded path -- it is never the visitor's.
        if (retryable && attempt < 2) {{
          discardBody(resp);
          continue;
        }}
        discardBody(resp);
        return (await staleFallback(request, url, cacheGeneration)) || degraded();
      }}
      if ([502, 503, 504].includes(resp.status) && retryable) {{
        if (attempt < 2) {{
          // Retried attempt: discard its body (guarded
          // cancel, never awaited), then re-read target
          // across the handover instant.
          discardBody(resp);
          continue;
        }}
        const stale = await staleFallback(request, url, cacheGeneration);
        if (stale) {{
          // Stale replaces the upstream error: its body
          // is discarded, guarded and unawaited.
          discardBody(resp);
          return stale;
        }}
        // Final error response: resp.body below IS the
        // visitor's -- never cancel it here.
        // >=400 is always no-store, even on this final-retry path:
        // never let an upstream error page be cached past recovery.
        const errHeaders = stripHopByHop(resp.headers, false);
        errHeaders.set("cache-control", "no-store");
        // Malformed Age never passes through, errors included.
        if (malformedAge(errHeaders.get("age")))
          errHeaders.delete("age");
        return new Response(resp.body,
          {{ status: resp.status, headers: errHeaders }});
      }}
      // Successful write (unsafe method, 2xx/3xx):
      // invalidate the stale cache for the target URI and
      // same-host Location/Content-Location URIs, all
      // Accept-Encoding variants, before answering -- the
      // next visitor must not be served the pre-write copy.
      if (!["GET", "HEAD", "OPTIONS", "TRACE"]
            .includes(requestMethod(request))
          && resp.status >= 200 && resp.status < 400)
        await invalidateForWrite(request, url, resp.headers, ctx);
      const headers = stripHopByHop(resp.headers,
                                    resp.status === 101);
      // Malformed Age: removed outright, never passed
      // through (and forces no-store below).
      const badAge = malformedAge(headers.get("age"));
      if (badAge) headers.delete("age");
      const age = parseAgeSeconds(headers.get("age"));
      if (age !== null)
        // One Age field, strictest (largest) value, like core.
        headers.set("age", String(age));
      // Same rule as entry_proxy.cache_control_for: >=400 is
      // no-store (overriding upstream); expired/invalid
      // Expires, an invalid Date, or response Pragma: no-cache
      // is no-store whatever Cache-Control says; a nominated
      // Set-Cookie/Vary or unkeyable Vary forces no-store
      // whenever a grant would be issued -- including a grant
      // spelled as a still-valid Expires or a
      // stale-while-revalidate window beside a non-grant
      // Cache-Control; an explicit upstream Cache-Control on
      // success otherwise passes through (lifetimes capped at
      // 2^31 and at Expires-Date); otherwise only a static
      // status-200 GET/HEAD with no Cookie/Authorization
      // request headers and no Set-Cookie response header gets
      // a short public cache -- a 201/204/206/3xx static
      // response and anything dynamic/personalised defaults
      // to no-store.
      const requestNoStore = requestNoStoreEffective(
        request.headers)
        || hasRequestBody(request)
        || hasUnderscoreGuardVariant(request.headers)
        || hasUnderscoreGuardVariant(resp.headers)
        || hasTrailerField(request.headers)
        || hasTrailerField(resp.headers)
        || isSseResponse(resp.headers)
        || (resp.status === 200
            && guardHas(resp.headers, "content-range"));
      const expires = expiresCapSeconds(headers, false);
      const antiCache = expires.state === "anti"
        || pragmaNoCache(headers);
      const antiGrant = antiGrantHeaders(resp.headers);
      const upstreamDirectives = parseCacheControl(
        headers.get("cache-control"));
      // A Cache-Control empty after trimming (spaces/commas
      // only) counts as ABSENT, like the core proxy: it
      // falls through to the static grant / dynamic
      // no-store below and an empty header is never emitted.
      const upstreamCc = headers.get("cache-control");
      const hasUpstreamCc = upstreamCc !== null
        && /[^\\s,]/.test(upstreamCc);
      // Heuristic freshness, same rule as the core: beside a
      // nominated Set-Cookie/Vary (guard stripped downstream)
      // or an unkeyable Vary, a Last-Modified with no explicit
      // max-age (and no still-valid Expires) would let a
      // downstream cache invent a freshness lifetime from
      // Last-Modified -- even beside must-revalidate -- so
      // the grant is refused as no-store.  s-maxage alone is
      // not explicit freshness for a browser/private cache.
      // A nominated Last-Modified is absent from the stripped
      // headers and does not trip this.
      const heuristicGrant = antiGrant
        && headers.has("last-modified")
        && !("max-age" in upstreamDirectives)
        && expires.state !== "ok";
      if (resp.status >= 400
          || malformedCacheControl(headers.get("cache-control"))
          || badAge
          || requestNoStore || antiCache
          || (antiGrant && expires.state === "ok")
          || (antiGrant && hasUpstreamCc
              && ccGrants(upstreamDirectives))
          || heuristicGrant)
        headers.set("cache-control", "no-store");
      else if (hasUpstreamCc)
        // Upstream value passes through with lifetimes capped
        // at 2^31 (never a practically infinite max-age) and
        // at Expires-Date when Expires is still valid.
        headers.set("cache-control",
                    capCacheControl(upstreamCc, expires.cap));
      else {{
        const statik = resp.status === 200
          && ["GET", "HEAD"].includes(requestMethod(request))
          && STATIC_RE.test(collapsedPath)
          && !guardHas(resp.headers, "set-cookie")
          && !guardHas(request.headers, "authorization")
          && !guardHas(request.headers, "cookie")
          && !antiGrant;
        const grant = expires.cap === null ? 300
          : Math.min(300, expires.cap);
        headers.set("cache-control", statik
          ? "public, max-age=" + grant + ", stale-if-error=3600"
          : "no-store");
      }}
      const out = new Response(resp.body,
        {{ status: resp.status, headers }});
      // Keep a stale-if-error copy at the edge ONLY if the
      // core stale policy admits it (static, or explicit
      // stale-if-error>0; never must-revalidate/stale-if-error=0
      // beyond its window, never dynamic public/max-age alone).
      storeStaleCopy(request, url, out, headers, ctx,
                     resp.headers, cacheGeneration);
      return out;
    }}
    return degraded();
  }},
}};
"""


def _preflight_generated(paths: list, *, force: bool) -> None:
    """Judge every generated-file destination BEFORE any write.

    A symlink destination is refused even with ``force``: writing
    through it would land generated config wherever it points,
    and replacing it would silently destroy an operator-placed
    link -- either way, not what --init was asked to do.  A
    non-regular destination (directory/FIFO/device) is refused
    too, and an existing regular file needs ``force``.  ALIASED
    destinations are refused too: two spellings of one file
    (realpath: ``./``/``..``/symlinked parent) or two hardlinks
    to one inode would let one commit clobber another file of
    the same set.  Checking the WHOLE set up front means a
    refused generation writes nothing, never a partial set."""
    seen_real: dict = {}
    seen_inode: dict = {}
    for path in paths:
        real = os.path.realpath(path)
        if real in seen_real:
            raise SystemExit(
                f"{path} and {seen_real[real]} name the same "
                "file in one generated set (alias); refusing "
                "to generate")
        seen_real[real] = path
        try:
            st = os.lstat(path)
        except FileNotFoundError:
            continue
        except OSError as exc:
            raise SystemExit(
                f"cannot inspect {path}: {type(exc).__name__}; "
                "refusing to generate") from None
        if stat.S_ISLNK(st.st_mode):
            raise SystemExit(
                f"{path} is a symlink; refusing to write "
                "generated config through it or replace it -- "
                "remove the link or choose another directory")
        if not stat.S_ISREG(st.st_mode):
            raise SystemExit(
                f"{path} exists and is not a regular file; "
                "refusing to generate over it")
        inode = (st.st_dev, st.st_ino)
        if inode in seen_inode:
            raise SystemExit(
                f"{path} and {seen_inode[inode]} are hardlinks "
                "to the same file in one generated set (alias); "
                "refusing to generate")
        seen_inode[inode] = path
        if not force:
            raise SystemExit(
                f"{path} exists; pass --force to overwrite")


def _write_generated_files(files: list, *, force: bool) -> list:
    """Write ``[(path, content_bytes)]`` as one generated set,
    or leave it as found.

    Full preflight (alias/symlink/non-regular/exists) first,
    every file staged to a temp in its own directory (written,
    fsynced, mode set), every pre-existing destination that
    ``force`` will overwrite hardlink-backed-up, and only then
    committed atomically: ``os.replace`` over a backed-up
    destination (inode re-checked first, so a file swapped in
    after preflight is never clobbered), ``os.link`` where the
    destination was absent (fails rather than overwriting a
    file that appeared after preflight, force or not).

    If ANY commit step fails after earlier files have landed,
    the already-written files are ROLLED BACK in reverse order
    (overwritten files restored from their backup -- same
    inode, content/mode intact; newly created files removed).
    Backups are deleted only after the whole set commits; if
    that cleanup only partly succeeds, a file whose backup was
    already deleted can no longer be restored -- its NEW
    content is left in place and listed as not rolled back,
    never deleted to fake a rollback (only a destination that
    was originally absent is removed).  If rollback itself
    cannot restore something, the error lists
    what was rolled back and what was not, with retained backup
    paths for manual recovery -- never a silent partial set.
    Directory fsync after commit is best-effort."""
    paths = [path for path, _content in files]
    _preflight_generated(paths, force=force)
    # entry: [tmp, path, backup|None, existed_inode, committed,
    #         tmp_consumed, staged_inode]
    staged: list = []
    failing = None
    try:
        for path, content in files:
            fd, tmp_name = tempfile.mkstemp(
                dir=str(path.parent),
                prefix=f".{path.name}.", suffix=".tmp")
            entry = [Path(tmp_name), path, None, None, False,
                     False, None]
            staged.append(entry)
            try:
                fst = os.fstat(fd)
                entry[6] = (fst.st_dev, fst.st_ino)
                # 0640, not 0644: generated configs embed the
                # duty allowlist -- real machine ids and
                # resting-machine direct links.  The web
                # server user needs group read (chgrp the
                # files/dir to its group); never widen to
                # world-readable to paper over a group miss.
                os.fchmod(fd, 0o640)
                view = memoryview(content)
                while view:
                    view = view[os.write(fd, view):]
                os.fsync(fd)
            finally:
                os.close(fd)
        _preflight_generated(paths, force=force)
        for entry in staged:
            path = entry[1]
            failing = path
            try:
                st = os.lstat(path)
            except FileNotFoundError:
                continue
            if not stat.S_ISREG(st.st_mode):
                raise SystemExit(
                    f"{path} is no longer a regular file; "
                    "refusing to generate over it")
            if not force:
                raise FileExistsError(
                    f"{path} appeared during generation")
            entry[3] = (st.st_dev, st.st_ino)
            for _attempt in range(10):
                backup = path.parent / (
                    f".{path.name}.bak-{uuid.uuid4().hex}")
                try:
                    os.link(path, backup)
                    break
                except FileExistsError:
                    continue
            else:
                raise OSError(
                    f"cannot create a backup name beside {path}")
            entry[2] = backup
            _fsync_dir_best_effort(path.parent)
        failing = None
        written = []
        for entry in staged:
            tmp_path, path = entry[0], entry[1]
            failing = path
            if entry[3] is not None:
                st = os.lstat(path)
                if not stat.S_ISREG(st.st_mode) or \
                        (st.st_dev, st.st_ino) != entry[3]:
                    raise OSError(
                        f"{path} changed during generation; "
                        "refusing to overwrite the replacement")
                os.replace(tmp_path, path)
                entry[4] = entry[5] = True
            else:
                os.link(tmp_path, path)
                entry[4] = True
                os.unlink(tmp_path)
                entry[5] = True
            written.append(path)
            _fsync_dir_best_effort(path.parent)
        failing = None
        for entry in staged:
            if entry[2] is not None:
                failing = entry[1]
                os.unlink(entry[2])
                entry[2] = None
                _fsync_dir_best_effort(entry[1].parent)
        return written
    except BaseException as exc:
        rolled_back: list = []
        failures: list = []
        for entry in reversed(staged):
            path, backup = entry[1], entry[2]
            if entry[4]:
                try:
                    cur = os.lstat(path)
                    if entry[6] is not None and \
                            (cur.st_dev, cur.st_ino) != entry[6]:
                        raise OSError(
                            "destination was replaced after "
                            "commit; refusing to roll back over it")
                    if backup is not None:
                        os.replace(backup, path)
                        entry[2] = None
                    elif entry[3] is None:
                        # Originally absent: removing the file
                        # we created IS the rollback.
                        os.unlink(path)
                    else:
                        # Originally present, but its backup was
                        # already deleted by a partly-successful
                        # cleanup: the original is gone and the
                        # new content cannot be rolled back.
                        # Deleting it would only fake a rollback
                        # (and destroy the only copy left), so
                        # leave it and report it below.
                        raise OSError(
                            "original backup was already removed "
                            "during backup cleanup; cannot roll "
                            "back")
                    _fsync_dir_best_effort(path.parent)
                    rolled_back.append(str(path))
                except OSError as rb_exc:
                    failures.append(
                        f"{path}: rollback failed "
                        f"({type(rb_exc).__name__}: {rb_exc})"
                        + (f"; original kept at backup {backup} "
                           "for manual recovery"
                           if backup is not None else
                           "; newly written content left in place"))
            elif backup is not None:
                try:
                    os.unlink(backup)
                    entry[2] = None
                except OSError as rb_exc:
                    failures.append(
                        f"{path}: removing unused backup {backup} "
                        f"failed ({type(rb_exc).__name__}: "
                        f"{rb_exc}); remove it manually")
        for entry in staged:
            if not entry[5]:
                try:
                    os.unlink(entry[0])
                except OSError:
                    pass
        if failures:
            raise SystemExit(
                f"cannot write generated config: "
                f"{type(exc).__name__}: {exc}; rollback "
                "incomplete -- rolled back: "
                f"{rolled_back or 'none'}; NOT rolled back:\n  - "
                + "\n  - ".join(failures)) from None
        if isinstance(exc, SystemExit):
            raise
        if isinstance(exc, FileExistsError) \
                and failing is not None:
            raise SystemExit(
                f"{failing} exists; pass --force to "
                "overwrite") from None
        if isinstance(exc, OSError):
            raise SystemExit(
                f"cannot write generated config: "
                f"{type(exc).__name__}: {exc}"
                + (f"; rolled back already-written: "
                   f"{rolled_back}" if rolled_back else "")
            ) from None
        raise

def generate_entry_configs(out_dir: Path, upstreams: dict,
                           public_host: str, *, force: bool = False,
                           allow_empty_allowlist: bool = False) -> list:
    # Refuse to generate templates around an invalid
    # upstream id / base_url / public host (e.g. port
    # 99999, or a public host carrying config punctuation),
    # and around any non-https upstream (the templates are
    # https-only; an http loopback dev base_url must not be
    # silently scheme-upgraded -- see
    # _validated_render_inputs): a generated
    # nginx/Caddy/Worker config naming it would be broken,
    # silently inert, or injected.  Validation (scheme
    # included, every upstream), the path-prefix check, the
    # rendering/encoding of ALL files and the destination
    # preflight below all run BEFORE anything is written, so a
    # refused generation writes nothing -- no partial file set,
    # no overwrite (the output directory itself is created only
    # after every check that can refuse has passed).  An EMPTY
    # allowlist is refused too: generated templates would name
    # placeholder machines while the payload base_url is
    # trusted -- only an explicit dev opt-in may do that.
    if not upstreams and not allow_empty_allowlist:
        raise SystemExit(
            "refusing to generate entry configs with an empty "
            "allowlist: pass --config config.json or --upstream "
            "id=https://... for every duty machine (or "
            "--dev-allow-empty-allowlist for a local dev "
            "skeleton whose payload base_url will be trusted)")
    try:
        upstreams, public_host = _validated_render_inputs(
            upstreams, public_host)
    except ValueError as exc:
        raise SystemExit(str(exc)) from None
    for mid, url in upstreams.items():
        if urlsplit(url).path not in ("", "/"):
            # The nginx template cannot honour a path prefix
            # (see render_nginx); refuse generation outright
            # rather than writing a config that silently drops
            # the prefix and proxies to the wrong path.
            raise SystemExit(
                f"base_url for upstream {mid!r} has a path prefix "
                f"({url!r}); generated entry configs require a "
                f"root base_url -- the prefix must not be "
                f"silently dropped")
    files = {
        "entry-nginx.conf": render_nginx(upstreams, public_host),
        "entry-Caddyfile": render_caddy(upstreams, public_host),
        "entry-worker.js": render_worker(upstreams, public_host),
        "entry-target.example.json": json.dumps(
            {"duty": next(iter(upstreams), "machine-a"), "next": "machine-b",
             "fence": 1, "at": 0, "ready": True,
             "_comment": "Shape of the keeper entry push "
                         "(entry.target_file). 'at' is epoch seconds; "
                         "the real file is written by the keeper, "
                         "never by hand. 'ready': true = cut over now; "
                         "false = prewarming, hold as pending and keep "
                         "serving the old duty; absent (legacy keeper) "
                         "= pending until a first real GET/HEAD trial "
                         "to the new duty succeeds."},
            indent=2, ensure_ascii=False) + "\n",
    }
    # Encode everything and preflight every destination before
    # creating the directory or writing a byte.
    encoded = [(out_dir / name, content.encode("utf-8"))
               for name, content in files.items()]
    if os.path.lexists(out_dir) and not out_dir.is_dir():
        raise SystemExit(
            f"{out_dir} exists and is not a directory; "
            "refusing to generate into it")
    _preflight_generated([path for path, _c in encoded],
                         force=force)
    try:
        out_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise SystemExit(
            f"cannot create {out_dir}: {type(exc).__name__}: "
            f"{exc}") from None
    return _write_generated_files(encoded, force=force)


# ------------------------------------------------------------------
# HTTP server adapter + CLI
# ------------------------------------------------------------------

def _validate_positive_seconds(value, field: str,
                               maximum: float) -> float:
    """Finite seconds in (0, maximum], overflow-safe: the range
    comparison alone rejects nan/inf and a huge int (10**400)
    without math.isfinite() raising OverflowError on it."""
    if isinstance(value, bool) \
            or not isinstance(value, (int, float)) \
            or not 0 < value <= maximum:
        raise ValueError(
            f"{field} must be a finite number of seconds in "
            f"(0, {maximum:g}], got {value!r}")
    return float(value)


class _BodyTimeout(Exception):
    """Request body missed its total deadline / minimum rate."""


# Lingering-close bounds: after a final response on a
# connection being closed with possibly-unread client bytes
# (a refused body, a malformed head, health with a body),
# shutdown(SHUT_WR) sends FIN right behind the response and a
# short bounded drain empties what the client already sent --
# closing a socket with unread receive data makes the kernel
# RST, which can destroy the response before the client reads
# it.  The drain is capped in both time and bytes, so a client
# that keeps sending (or never closes) cannot pin the slot.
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


class _BodyBudget:
    """Global in-flight request-body byte budget, shared by
    every connection of one handler class.

    Reservations are taken BEFORE the bytes are buffered
    (declared Content-Length up front, chunked per chunk as
    its size line arrives) and released when the request
    finishes, so the sum of buffered body bytes across all
    admitted connections never exceeds ``limit`` -- memory is
    bounded by the budget, not by max_concurrent x max_body.
    ``try_acquire`` never blocks: an upload that does not fit
    is refused 503 at once (the visitor retries later), it
    does not queue holding a connection slot."""

    def __init__(self, limit: int):
        self.limit = limit
        self._in_use = 0
        self._lock = threading.Lock()

    def try_acquire(self, amount: int) -> bool:
        if amount <= 0:
            return True
        with self._lock:
            if self._in_use + amount > self.limit:
                return False
            self._in_use += amount
            return True

    def release(self, amount: int) -> None:
        if amount <= 0:
            return
        with self._lock:
            self._in_use = max(0, self._in_use - amount)

    @property
    def in_use(self) -> int:
        with self._lock:
            return self._in_use


def make_handler(proxy: EntryProxy, *,
                 max_body: int = 16 * 1024 * 1024,
                 max_inflight_body_bytes: int =
                 DEFAULT_MAX_INFLIGHT_BODY_BYTES,
                 header_deadline: float = DEFAULT_HEADER_DEADLINE,
                 max_header_bytes: int = DEFAULT_MAX_HEADER_BYTES,
                 body_deadline: float = DEFAULT_BODY_DEADLINE,
                 body_min_rate: float = DEFAULT_BODY_MIN_RATE,
                 body_grace: float = DEFAULT_BODY_GRACE,
                 response_deadline: float =
                 DEFAULT_RESPONSE_DEADLINE,
                 response_min_rate: float =
                 DEFAULT_RESPONSE_MIN_RATE,
                 response_grace: float =
                 DEFAULT_RESPONSE_GRACE):
    """Visitor-facing handler with bounded head/body reads
    and bounded response delivery.

    Every admitted connection (general slot or health reserve,
    see EntryHTTPServer) must deliver its complete request
    head within ONE total ``header_deadline`` and
    ``max_header_bytes`` total (408/431, slot freed -- a
    per-recv timeout alone is reset by every drip-fed byte).
    The request body then has one total ``body_deadline``
    AND a minimum rate: after ``body_grace`` seconds it must
    have delivered at least ``body_min_rate`` bytes/second on
    average (deadline = start + grace + received/min_rate,
    capped by the total), so a slow-drip upload cannot pin a
    slot while a legitimately slow large upload that keeps
    making progress is not cut by a fixed short deadline.
    ``max_inflight_body_bytes`` caps the SUM of body bytes
    reserved by all connections at once (declared length
    reserved before the read and before any 100 Continue,
    chunked reserved per chunk): an upload that would exceed
    it is refused 503 + close without contacting upstream,
    so buffered-body memory stays within the budget instead
    of max_concurrent x max_body.  The reservation is held
    until the upstream exchange returns (the buffered body
    lives that long), then released before the response is
    delivered.  ``body_min_rate=0`` disables the rate floor
    (total only);
    ``body_grace=0`` with a rate floor is refused, exactly
    like ``response_grace`` (the first byte would already
    be late).
    Response delivery is bounded the same way (slow-read):
    one total ``response_deadline`` AND a minimum average
    ``response_min_rate`` after ``response_grace`` (deadline
    = start + grace + sent/min_rate, capped by the total),
    measured over the whole delivery -- a visitor reading a
    byte at a time, or an upstream drip-feeding a non-SSE
    body, cannot pin the slot past it; the connection is
    then closed mid-body (truncation, never a falsely
    complete chunked terminator).  SSE responses (normalised
    text/event-stream essence) are EXEMPT from both bounds:
    a live stream is long-lived and low-rate by design, and
    only the per-send socket timeout still applies.
    ``response_min_rate=0`` disables the rate floor.

    ``Expect: 100-continue`` is NEVER answered automatically
    by the stdlib parser (``handle_expect_100`` is suppressed):
    the handler validates method/target/headers/framing/size
    first and only then sends ``100 Continue`` itself, right
    before reading the body -- an oversize or smuggled body
    is refused with a final status, never invited in.  Any
    other Expect value is 417.  Expect is not forwarded
    upstream (the core strips it; the buffered body is sent
    immediately).  GET/HEAD on the health path short-circuits
    after the same Expect/framing validation, BEFORE any body
    read: a probe carrying a body gets the final health status
    (never a 100) and a lingering close, so it cannot pin a
    reserve slot.  Every close over possibly-unread bytes
    (_reject / send_error / health-with-body / head-bound
    408/431 / shed 503) is shutdown(SHUT_WR) + a bounded
    drain, so the close cannot RST the final response away;
    userspace-buffered bytes never offset the kernel drain
    cap, and every other serve-once / always-close reply
    (health reserve, Connection: close, HTTP/1.0
    close-delimited, degraded 503) gets the same close
    judged by MSG_PEEK -- bounded drain only when the
    kernel actually holds unread bytes."""
    max_body = _validate_int_range(
        max_body, "max_body", 1, MAX_BODY_BYTES)
    max_inflight_body_bytes = _validate_int_range(
        max_inflight_body_bytes, "max_inflight_body_bytes", 1,
        MAX_INFLIGHT_BODY_BYTES)
    body_budget = _BodyBudget(max_inflight_body_bytes)
    header_deadline = _validate_positive_seconds(
        header_deadline, "header_deadline", MAX_HEADER_DEADLINE)
    body_deadline = _validate_positive_seconds(
        body_deadline, "body_deadline", MAX_BODY_DEADLINE)
    if isinstance(max_header_bytes, bool) \
            or not isinstance(max_header_bytes, int) \
            or not 256 <= max_header_bytes <= 1048576:
        raise ValueError("max_header_bytes must be an integer "
                         "in 256..1048576")
    # Range-judged (nan/inf/1e308/10**400 all fail without
    # a float conversion): a giant rate would overflow the
    # received/rate deadline arithmetic.
    body_min_rate = _validate_seconds_range(
        body_min_rate, "body_min_rate", MAX_MIN_RATE_BYTES,
        allow_zero=True)
    if isinstance(body_grace, bool) \
            or not isinstance(body_grace, (int, float)) \
            or not 0 <= body_grace <= MAX_GRACE_SECONDS \
            or (body_min_rate > 0 and body_grace <= 0):
        # Symmetric with response_grace below: grace 0 with
        # a rate floor would make the first byte already
        # late (deadline = start + 0 + 0/rate): refuse the
        # combination instead of cutting every upload;
        # body_min_rate=0 keeps grace 0 legal.
        raise ValueError(
            "body_grace must be a finite number in "
            f"[0, {MAX_GRACE_SECONDS}] (seconds), and > 0 "
            "when body_min_rate is enabled")
    response_deadline = _validate_positive_seconds(
        response_deadline, "response_deadline",
        MAX_RESPONSE_DEADLINE)
    # Range-judged (nan/inf/1e308/10**400 all fail without
    # a float conversion): a giant rate would overflow the
    # received/rate deadline arithmetic.
    response_min_rate = _validate_seconds_range(
        response_min_rate, "response_min_rate", MAX_MIN_RATE_BYTES,
        allow_zero=True)
    if isinstance(response_grace, bool) \
            or not isinstance(response_grace, (int, float)) \
            or not 0 <= response_grace <= MAX_GRACE_SECONDS \
            or (response_min_rate > 0 and response_grace <= 0):
        # Grace 0 with a rate floor would make the first
        # byte already late (deadline = start + 0 + 0/rate):
        # refuse the combination instead of cutting every
        # response; response_min_rate=0 keeps grace 0 legal.
        raise ValueError(
            "response_grace must be a finite number in "
            f"[0, {MAX_GRACE_SECONDS}] (seconds), and > 0 "
            "when response_min_rate is enabled")

    class Handler(BaseHTTPRequestHandler):
        server_version = "entry"
        sys_version = ""
        protocol_version = "HTTP/1.1"
        # Per-send timeout for the reply path; head/body reads
        # have their own total deadlines (below).
        timeout = 30

        def setup(self) -> None:
            super().setup()
            # Bytes read past one request head (body start /
            # pipelined next request) are kept for the body
            # reader / next handle_one_request.
            self._recv_buffer = b""
            self._body_started_at: Optional[float] = None
            self._body_received = 0
            self._body_reserved = 0
            self._drained = False
            # Head-bound 408/431 replies are sent before stdlib
            # parsing sets these.
            self.requestline = ""
            self.command = ""
            self.path = ""
            self.request_version = "HTTP/1.1"

        def handle_expect_100(self) -> bool:
            # Suppress the stdlib's automatic 100 Continue: it
            # fires during parse_request, BEFORE framing/size
            # validation, inviting an oversize/smuggled body
            # this entry is about to refuse.  _handle sends
            # 100 itself, after validation, before the body.
            return True

        # -- bounded request-head read -------------------------
        def _read_request_head(self):
            """``(head, None)`` or ``(None, error_status)``;
            error_status None = peer went away / idle
            keepalive (close silently, no 408 for a connection
            that simply sent nothing).  Total deadline + total
            byte cap, reserve connections included."""
            deadline = time.monotonic() + header_deadline
            buf = self._recv_buffer
            self._recv_buffer = b""
            terminators = (b"\r\n\r\n", b"\r\n\n", b"\n\r\n",
                           b"\n\n")
            while True:
                head_end = None
                for term in terminators:
                    idx = buf.find(term)
                    if idx != -1:
                        end = idx + len(term)
                        if head_end is None or end < head_end:
                            head_end = end
                if head_end is not None:
                    if head_end > max_header_bytes:
                        self._recv_buffer = buf
                        return None, 431
                    self._recv_buffer = buf[head_end:]
                    return buf[:head_end], None
                if len(buf) > max_header_bytes:
                    self._recv_buffer = buf
                    return None, 431
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self._recv_buffer = buf
                    return (None, 408) if buf else (None, None)
                try:
                    self.connection.settimeout(remaining)
                    chunk = self.connection.recv(
                        min(4096, max_header_bytes + 1 - len(buf)))
                except (socket.timeout, TimeoutError):
                    self._recv_buffer = buf
                    return (None, 408) if buf else (None, None)
                except OSError:
                    return None, None
                if not chunk:
                    # Peer closed/half-closed: a partial head
                    # still goes to the parser (it answers or
                    # closes as before); empty = silent close.
                    return (buf, None) if buf else (None, None)
                buf += chunk

        def handle_one_request(self) -> None:
            head, error_status = self._read_request_head()
            if head is None:
                self.close_connection = True
                if error_status is not None:
                    # Answer 408/431, then drain briefly
                    # (bounded) so closing with unread client
                    # bytes does not RST the response away.
                    try:
                        first = self._recv_buffer.split(b" ", 1)[0]
                        self.command = first.decode(
                            "latin-1", "replace").upper()
                    except Exception:
                        self.command = ""
                    body = b"request timeout" \
                        if error_status == 408 \
                        else b"headers too large"
                    try:
                        self.connection.settimeout(self.timeout)
                    except OSError:
                        pass
                    self._send(ProxyResponse(error_status, [
                        ("Content-Type",
                         "text/plain; charset=utf-8"),
                        ("Cache-Control", "no-store"),
                        ("Connection", "close"),
                        ("Content-Length", str(len(body))),
                    ], [body]))
                    reserve = self._is_health_reserve()
                    self._release_reserve_slot()
                    self._shutdown_drain(
                        only_if_unread=reserve)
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
                # Belt-and-braces: a reservation must never
                # leak into the next keepalive request or
                # outlive the connection.
                self._release_body_reservation()
            if self._is_health_reserve():
                # A reserve slot serves ONE health request;
                # it must not become a general slot on
                # keepalive reuse.
                self.close_connection = True
            if self.close_connection:
                # Uniform lingering close for EVERY
                # serve-once / always-close reply (health
                # reserve, Connection: close, HTTP/1.0
                # close-delimited, degraded 503, truncated
                # body -- not only the refusals that drain
                # explicitly): MSG_PEEK judges unread kernel
                # bytes (pipelined junk behind a fully
                # consumed request), draining bounded only
                # when some are actually there, so a clean
                # close -- and a bodyless reserve health
                # probe -- pays no drain wait and the slot
                # frees at once.
                self._shutdown_drain(only_if_unread=True)

        def _is_health_reserve(self) -> bool:
            checker = getattr(self.server, "_is_health_reserve",
                              None)
            return bool(checker(self.connection)) \
                if checker is not None else False

        def _release_reserve_slot(self) -> None:
            """Free the health-reserve slot BEFORE the FIN.

            The client sees EOF the moment _shutdown_drain
            shuts down the write side and may probe again
            immediately; if the slot were released only when
            this handler thread finishes closing (the
            process_request_thread finally), that next probe
            races the release and is shed 503 even though
            the previous probe is fully answered.  Releasing
            after the response is sent but before the drain/
            FIN makes the slot free before the client can
            observe completion.  Reserve connections only --
            general slots keep counting until close.  Safe to
            call repeatedly; the finally release no-ops."""
            if not self._is_health_reserve():
                return
            release = getattr(self.server, "_release_admission",
                              None)
            if release is not None:
                release(self.connection)

        def _shutdown_drain(self, *,
                            only_if_unread: bool = False) -> None:
            """Flush, FIN, bounded drain (once per connection).

            Every final response sent on a connection that is
            being closed with possibly-unread client bytes --
            _reject, send_error, health-with-body, head-bound
            408/431 -- goes through here, so the close cannot
            RST the response away (see _bounded_drain)."""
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

        # -- request body framing ------------------------------
        def _reject(self, status: int, body: bytes,
                    extra_headers=()) -> None:
            """Refuse BEFORE contacting any upstream, and close
            the visitor connection: a request whose framing we
            could not fully consume must never leave unread bytes
            to be parsed as the next keepalive request.  The
            close is a lingering one (FIN + bounded drain): the
            client may already have sent the refused body, and
            closing over unread bytes would RST this response."""
            self.close_connection = True
            self._send(ProxyResponse(status, [
                ("Content-Type", "text/plain; charset=utf-8"),
                ("Cache-Control", "no-store"),
                ("Connection", "close"),
                ("Content-Length", str(len(body))),
            ] + list(extra_headers), [body]))
            # Reserve-slot refusals must free the reserve
            # promptly: release the slot before the FIN and
            # drain only bytes already unread in the kernel
            # (peek-judged), never wait out the drain window
            # for a body that may never come.
            reserve = self._is_health_reserve()
            self._release_reserve_slot()
            self._shutdown_drain(only_if_unread=reserve)

        def send_error(self, code, message=None, explain=None):
            """Every socket-level error is no-store.

            BaseHTTPRequestHandler.send_error (unimplemented
            method, malformed request line, oversized head,
            ...) emits no Cache-Control at all, so a shared
            cache could store the error page and keep
            serving it after recovery -- the exact failure
            the core's no-store error口径 exists to prevent.
            One generic body, connection closed (framing
            state is unknown here), never the reflected
            message.  The close lingers (FIN + bounded drain,
            like _reject): a malformed head may have a body
            already in flight behind it."""
            self.close_connection = True
            body = b"bad request" if code < 500 else b"error"
            try:
                # Force a status line + headers even for a
                # malformed/HTTP-0.9 request line, where
                # send_response would otherwise emit the
                # bare body with no Cache-Control at all.
                self.request_version = "HTTP/1.1"
                self.send_response(code)
                self.send_header(
                    "Content-Type", "text/plain; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Connection", "close")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if getattr(self, "command", None) != "HEAD":
                    self.wfile.write(body)
            except Exception:
                pass
            reserve = self._is_health_reserve()
            self._release_reserve_slot()
            self._shutdown_drain(only_if_unread=reserve)

        def __getattr__(self, name):
            # Dispatch EVERY legal-token method to the proxy
            # (custom methods included), not just the seven
            # do_* aliases below: BaseHTTPRequestHandler
            # would otherwise 501 a perfectly legal PURGE /
            # PROPFIND / FOO_BAR before the core ever saw
            # it.  CONNECT/TRACE dispatch too and are
            # refused explicitly in _handle (501 no-store,
            # same口径 as core/Worker/templates).  An
            # illegal-token method raises AttributeError,
            # so the base class answers via send_error
            # above (no-store).
            if name.startswith("do_") and _METHOD_TOKEN_RE.fullmatch(
                    name[3:]):
                return object.__getattribute__(self, "_handle")
            raise AttributeError(name)

        def _expect_state(self) -> Optional[str]:
            """``"100"`` / ``"other"`` / None from Expect fields."""
            values = self.headers.get_all("Expect") or []
            combined = ",".join(values).strip().lower()
            if not combined:
                return None
            return "100" if combined == "100-continue" else "other"

        def _validate_body_framing(self):
            """``("chunked", None)`` / ``("length", n)``, or
            None if already rejected.  Validation ONLY -- no
            body byte is read and no 100 Continue is sent
            here, so a refused framing/size never invites the
            body in.  Ambiguous framing -- both CL and TE,
            conflicting duplicate CL, unsupported TE, declared
            length over the cap -- is 400/413 + close before
            any upstream contact."""
            te_values = self.headers.get_all("Transfer-Encoding") or []
            te = ",".join(te_values).strip().lower()
            cl_values = self.headers.get_all("Content-Length") or []
            if te_values:
                codings = [c.strip() for c in te.split(",") if c.strip()]
                if cl_values or codings != ["chunked"]:
                    self._reject(400, b"bad request framing")
                    return None
                return ("chunked", None)
            # Strict framing integer: ASCII digits only,
            # bounded -- int() would also accept "+5",
            # "5_0" and non-ASCII digits.  Repeated fields
            # (or a comma list) must agree exactly, like
            # the response framing口径.
            lengths = []
            for value in cl_values:
                for part in value.split(","):
                    parsed = _strict_nonneg_int(part)
                    if parsed is None:
                        self._reject(400, b"bad request framing")
                        return None
                    lengths.append(parsed)
            if len(set(lengths)) > 1:
                self._reject(400, b"bad request framing")
                return None
            length = lengths[0] if lengths else 0
            if length > max_body:
                self._reject(413, b"too large")
                return None
            return ("length", length)

        # -- bounded body reader (total + minimum rate) --------
        def _begin_body(self) -> None:
            self._body_started_at = time.monotonic()
            self._body_received = 0

        def _reserve_body(self, amount: int) -> bool:
            """Take ``amount`` from the global in-flight body
            budget; False = does not fit (caller refuses 503,
            nothing buffered, no upstream contact)."""
            if not body_budget.try_acquire(amount):
                return False
            self._body_reserved += amount
            return True

        def _release_body_reservation(self) -> None:
            reserved = getattr(self, "_body_reserved", 0)
            if reserved:
                self._body_reserved = 0
                body_budget.release(reserved)

        def _body_recv(self, limit: int) -> bytes:
            """One recv armed to the body deadline: the earlier
            of the total deadline and the minimum-rate
            deadline (start + grace + received/min_rate)."""
            started = self._body_started_at
            deadline_at = started + body_deadline
            if body_min_rate > 0:
                deadline_at = min(
                    deadline_at,
                    started + body_grace
                    + self._body_received / body_min_rate)
            remaining = deadline_at - time.monotonic()
            if remaining <= 0:
                raise _BodyTimeout()
            self.connection.settimeout(remaining)
            try:
                return self.connection.recv(limit)
            except (socket.timeout, TimeoutError) as exc:
                raise _BodyTimeout() from exc

        def _read_exact(self, length: int) -> bytes:
            """Exactly ``length`` body bytes or raise
            _BodyTimeout / EOFError / OSError."""
            chunks = []
            remaining = length
            while remaining > 0:
                if self._recv_buffer:
                    take = self._recv_buffer[:remaining]
                    self._recv_buffer = \
                        self._recv_buffer[len(take):]
                    chunks.append(take)
                    self._body_received += len(take)
                    remaining -= len(take)
                    continue
                chunk = self._body_recv(min(65536, remaining))
                if not chunk:
                    raise EOFError("client closed mid-body")
                chunks.append(chunk)
                self._body_received += len(chunk)
                remaining -= len(chunk)
            return b"".join(chunks)

        def _read_line(self, limit: int = 8192) -> bytes:
            """One body-framing line (chunk size / trailer),
            bounded by ``limit`` and the body deadline.
            Over-limit returns an over-long line the caller's
            validation refuses; EOF returns the partial line."""
            while True:
                idx = self._recv_buffer.find(b"\n")
                if idx != -1:
                    line = self._recv_buffer[:idx + 1]
                    self._recv_buffer = self._recv_buffer[idx + 1:]
                    self._body_received += len(line)
                    return line
                if len(self._recv_buffer) > limit:
                    line = self._recv_buffer[:limit + 1]
                    self._recv_buffer = self._recv_buffer[limit + 1:]
                    self._body_received += len(line)
                    return line
                chunk = self._body_recv(4096)
                if not chunk:
                    line, self._recv_buffer = self._recv_buffer, b""
                    self._body_received += len(line)
                    return line
                self._recv_buffer += chunk

        def _read_body(self, plan) -> Optional[bytes]:
            """Decoded request body, or None if already rejected.

            ``plan`` came from _validate_body_framing (framing
            and declared size already judged; 100 Continue, if
            any, already sent by _handle).  Chunked bodies are
            decoded here and forwarded upstream with a plain
            Content-Length; malformed chunk sizes/trailers and
            a decoded total over the cap are 400/413 + close
            before any upstream is contacted."""
            kind, length = plan
            if kind == "length":
                return self._read_exact(length) if length else b""
            return self._read_chunked()

        def _read_chunked(self) -> Optional[bytes]:
            chunks = []
            total = 0
            while True:
                line = self._read_line(8192)
                if not line.endswith(b"\r\n"):
                    self._reject(400, b"bad chunked body")
                    return None
                size_text, _, extensions = \
                    line[:-2].partition(b";")
                size_text = size_text.strip()
                # Strict chunk-size: hex digits only, bounded
                # (int(x, 16) also accepts "+a", "0x10" and
                # "a_b").  Extensions must be clean
                # token[=token/quoted] pairs, no controls.
                if not re.fullmatch(rb"[0-9a-fA-F]+", size_text) \
                        or len(size_text.lstrip(b"0")) > 12 \
                        or any(c < 0x20 or c == 0x7f
                               for c in extensions):
                    self._reject(400, b"bad chunked body")
                    return None
                for ext in extensions.split(b";") \
                        if extensions else []:
                    ext_name, eq, ext_value = \
                        ext.strip().partition(b"=")
                    if not re.fullmatch(
                            rb"[!#$%&'*+\-.^_`|~0-9A-Za-z]+",
                            ext_name) or (eq and not re.fullmatch(
                                rb'[!#$%&\'*+\-.^_`|~0-9A-Za-z]+'
                                rb'|"(?:\\.|[^"\\])*"',
                                ext_value.strip())):
                        self._reject(400, b"bad chunked body")
                        return None
                size = int(size_text, 16)
                if size == 0:
                    # Trailers until the blank line, each one
                    # VALIDATED (bounded count/bytes, legal
                    # field line, no obs-fold, no prohibited
                    # guard/framing/routing name): a trailer
                    # is judged by nobody at header time, so
                    # a Content-Length / Cache-Control / Host
                    # arriving there must refuse the whole
                    # request, never be silently consumed.
                    # Benign trailers are consumed (not
                    # forwarded) so the next keepalive
                    # request parses cleanly.
                    trailer_bytes = 0
                    for _ in range(101):
                        trailer = self._read_line(8192)
                        if trailer == b"\r\n":
                            return b"".join(chunks)
                        trailer_bytes += len(trailer)
                        if not trailer.endswith(b"\r\n") \
                                or trailer_bytes > 65536 \
                                or trailer[:1] in (b" ", b"\t"):
                            self._reject(400, b"bad trailer")
                            return None
                        name, colon, value = \
                            trailer[:-2].partition(b":")
                        try:
                            name_text = name.decode("ascii")
                        except UnicodeDecodeError:
                            name_text = ""
                        if not colon or not _HEADER_NAME_RE \
                                .fullmatch(name_text) \
                                or _norm_header_name(name_text) \
                                in _TRAILER_PROHIBITED \
                                or any(c < 0x20 and c != 0x09
                                       or c == 0x7f
                                       for c in value):
                            self._reject(400, b"bad trailer")
                            return None
                    self._reject(400, b"bad trailer")
                    return None
                total += size
                if total > max_body:
                    self._reject(413, b"too large")
                    return None
                if not self._reserve_body(size):
                    # Global in-flight budget exhausted by
                    # other uploads: refuse 503 mid-body,
                    # before buffering this chunk or
                    # contacting upstream.  (Per-request cap
                    # above is 413; budget refusal is 503 --
                    # retry later, the body itself is legal.)
                    self._reject(503, b"service unavailable",
                                 (("Retry-After", "5"),))
                    return None
                try:
                    data = self._read_exact(size)
                    crlf = self._read_exact(2)
                except EOFError:
                    self._reject(400, b"bad chunked body")
                    return None
                if crlf != b"\r\n":
                    self._reject(400, b"bad chunked body")
                    return None
                chunks.append(data)

        def _handle(self) -> None:
            # Malformed request head fail-closed: email-parser
            # defects (a no-colon header line swallowed into
            # the payload), an illegal field name/value, or
            # an underscore framing variant (Content_Length /
            # Transfer_Encoding beside the canonical framing
            # _validate_body_framing judges) -- refused 400
            # with the connection closed, before any upstream
            # contact, so unread/ambiguous bytes can never be
            # parsed as the next keepalive request.
            # Legal-token methods dispatch here (see
            # __getattr__); normalise case once so HEAD
            # framing and the core agree.  CONNECT/TRACE
            # are refused before target/body handling --
            # no tunnelling, no echo, no upstream contact,
            # 501 no-store in every entry form.
            self.command = self.command.upper()
            if self._is_health_reserve() and not (
                    self.command in RETRYABLE_METHODS
                    and urlsplit(self.path).path == HEALTH_PATH):
                # Reserve slots are for entry health only,
                # never a back door into general traffic.
                self._reject(503, b"service unavailable")
                return
            if self.command in _REJECTED_METHODS:
                self._reject(501, b"method not supported")
                return
            # A malformed Trailer announcement (illegal
            # token, or a prohibited guard/framing name
            # announced) refuses the request before the
            # body is read; benign announcements proceed
            # and the actual trailers are validated in
            # _read_chunked (core additionally no-stores /
            # never caches any Trailer-carrying exchange).
            if _malformed_trailer_announcement(
                    list(self.headers.items())):
                self._reject(400, b"bad trailer")
                return
            # Raw request-target from the request line:
            # BaseHTTPRequestHandler collapses a leading
            # "//" to "/" before handle() sees self.path,
            # which would silently reinterpret a
            # network-path target as an origin-form path
            # on the duty machine.  Validate the spelling
            # the visitor actually sent.
            raw_parts = self.requestline.split()
            if len(raw_parts) < 2 or not _valid_request_target(
                    self.command, raw_parts[1]):
                self._reject(400, b"bad request target")
                return
            pairs = list(self.headers.items())
            if getattr(self.headers, "defects", None) \
                    or _malformed_header_fields(pairs) \
                    or any("_" in k and _norm_header_name(k)
                           in FRAMING_HEADERS for k, _ in pairs):
                self._reject(400, b"bad request headers")
                return
            # Expect is judged here, never auto-answered by
            # the parser (handle_expect_100 is suppressed):
            # an expectation this entry does not understand
            # is 417; 100-continue is sent manually below,
            # only after framing/size validation passes and
            # immediately before the body is read.
            expect = self._expect_state()
            if expect == "other":
                self._reject(417, b"expectation failed")
                return
            plan = self._validate_body_framing()
            if plan is None:
                return
            if self.command in RETRYABLE_METHODS \
                    and urlsplit(self.path).path == HEALTH_PATH:
                # Entry health short-circuits BEFORE any body
                # read, reserve slot or general: Expect/framing
                # were judged above (417 / 400 / 413 are final,
                # never a 100 inviting the body in), and a
                # health probe carrying a body (or Expect:
                # 100-continue) gets the final health status at
                # once and a lingering close -- the body is
                # never read, so it cannot pin a reserve slot
                # for the body deadline, and unread bytes can
                # never be parsed as the next request.  A
                # bodyless probe keeps the normal path (reserve
                # connections still close after one reply).
                has_body = expect == "100" \
                    or plan != ("length", 0)
                try:
                    resp = proxy.handle(
                        self.command, self.path,
                        HeaderList(self.headers.items()), b"",
                        client_ip=self.client_address[0])
                except Exception:
                    self.close_connection = True
                    self._send(ProxyResponse(503, [
                        ("Content-Type",
                         "text/html; charset=utf-8"),
                        ("Cache-Control", "no-store"),
                        ("Connection", "close"),
                    ], [DEGRADED_BODY]))
                    # Always-close reply, MSG_PEEK-judged
                    # drain: body/pipelined bytes already
                    # unread in the kernel are drained
                    # bounded; none unread (Expect with the
                    # body never sent) returns at once.  The
                    # reserve slot is released BEFORE the
                    # FIN (see _release_reserve_slot), so
                    # the next probe cannot race the close.
                    self._release_reserve_slot()
                    self._shutdown_drain(only_if_unread=True)
                    return
                reserve = self._is_health_reserve()
                if has_body or reserve:
                    self.close_connection = True
                    if resp.header("Connection") is None:
                        resp.headers.append(
                            ("Connection", "close"))
                self._send(resp)
                if has_body or reserve:
                    # MSG_PEEK-judged drain (see above):
                    # unread body/pipelined bytes already in
                    # the kernel drain bounded; a body that
                    # was declared but never sent does not
                    # pin the slot for the drain window.
                    # Reserve slot released before the FIN.
                    self._release_reserve_slot()
                    self._shutdown_drain(only_if_unread=True)
                return
            if plan[0] == "length" and plan[1] \
                    and not self._reserve_body(plan[1]):
                # Declared body does not fit the global
                # in-flight budget: 503 before any 100
                # Continue invites it in, no upstream contact.
                self._reject(503, b"service unavailable",
                             (("Retry-After", "5"),))
                return
            self._begin_body()
            if expect == "100" and plan != ("length", 0) \
                    and getattr(self, "request_version",
                                "HTTP/1.1") >= "HTTP/1.1":
                try:
                    self.wfile.write(
                        b"HTTP/1.1 100 Continue\r\n\r\n")
                    self.wfile.flush()
                except OSError:
                    self._release_body_reservation()
                    self.close_connection = True
                    return
            try:
                body = self._read_body(plan)
            except _BodyTimeout:
                # Total deadline / minimum rate missed: final
                # 408 (a 100 may already have been sent; the
                # body was invited only after validation) and
                # close -- unread body bytes must never be
                # parsed as the next request, and no upstream
                # was contacted.
                self._release_body_reservation()
                self._reject(408, b"request timeout")
                return
            except EOFError:
                self._release_body_reservation()
                self.close_connection = True   # client vanished
                return
            except (BrokenPipeError, ConnectionResetError,
                    TimeoutError, OSError):
                self._release_body_reservation()
                self.close_connection = True
                return
            if body is None:
                self._release_body_reservation()
                return
            try:
                self.connection.settimeout(self.timeout)
            except OSError:
                pass
            try:
                resp = proxy.handle(
                    self.command, self.path,
                    HeaderList(self.headers.items()), body,
                    client_ip=self.client_address[0])
            except Exception:
                # Nothing has been sent to the visitor yet (the
                # core buffers the first upstream chunk), so a
                # clean degradation page is still possible; never
                # leak a traceback into the handler / connection.
                self._release_body_reservation()
                self.close_connection = True
                self._send(ProxyResponse(503, [
                    ("Content-Type", "text/html; charset=utf-8"),
                    ("Cache-Control", "no-store"),
                    ("Connection", "close"),
                ], [DEGRADED_BODY]))
                return
            # The buffered body is dead once the upstream
            # exchange returns: free its budget before the
            # (possibly slow) response delivery.
            self._release_body_reservation()
            body = b""
            if self._is_health_reserve():
                self.close_connection = True
                if resp.header("Connection") is None:
                    resp.headers.append(("Connection", "close"))
            self._send(resp)

        def _send(self, resp: ProxyResponse) -> None:
            # Responses that must not carry a body (HEAD replies,
            # 1xx, 204, 304) get NO chunked framing either: a
            # stray "0\r\n\r\n" would be parsed as the start of
            # the next response on a keepalive connection.
            no_body = self.command == "HEAD" \
                or 100 <= resp.status < 200 \
                or resp.status in (204, 304)
            # HTTP/1.0 (and 0.9) visitors do not understand
            # chunked transfer coding: a response with no
            # Content-Length is framed close-delimited for them
            # (raw body, then close) instead of chunked.
            http_10 = getattr(self, "request_version", "HTTP/1.1") \
                .upper() in ("HTTP/1.0", "HTTP/0.9")
            # Slow-read bounds (see make_handler): one total
            # response_deadline + a minimum average rate
            # after response_grace, over the whole delivery.
            # SSE is exempt from both (live stream, long and
            # low-rate by design; per-send timeout only).
            # Each wire write is sliced and the socket
            # timeout armed to the remaining budget (capped
            # by the per-send timeout), so a visitor who
            # stops reading is cut at the budget, not at a
            # drip-reset per-send timeout; crossing the
            # budget closes mid-body without the chunked
            # terminator (truncation, never falsely complete).
            sse = _is_sse_response(resp.headers)
            delivery_started = time.monotonic()
            wire_sent = 0

            def arm_delivery_timeout() -> None:
                if sse:
                    budget = self.timeout
                else:
                    deadline_at = delivery_started \
                        + response_deadline
                    if response_min_rate > 0:
                        deadline_at = min(
                            deadline_at,
                            delivery_started + response_grace
                            + wire_sent / response_min_rate)
                    remaining = deadline_at - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError(
                            "response delivery deadline")
                    budget = min(self.timeout, remaining)
                try:
                    self.connection.settimeout(budget)
                except OSError:
                    pass

            def write_wire(data) -> None:
                nonlocal wire_sent
                view = memoryview(data)
                while view:
                    piece = view[:65536]
                    arm_delivery_timeout()
                    self.wfile.write(piece)
                    self.wfile.flush()
                    wire_sent += len(piece)
                    view = view[len(piece):]

            headers_sent = False
            try:
                arm_delivery_timeout()
                self.send_response(resp.status)
                content_length = None
                has_connection = False
                # Fields nominated by the response Connection
                # header are hop-by-hop and never reach the
                # visitor (the core strips them already; this
                # keeps locally-built responses honest too).
                nominated = _connection_tokens(resp.headers)
                for k, v in resp.headers:
                    if _norm_header_name(k) == "transfer-encoding" \
                            or _norm_header_name(k) in nominated \
                            or _is_underscore_guard_variant(k):
                        continue
                    if _norm_header_name(k) == "connection":
                        has_connection = True
                    if _norm_header_name(k) == "content-length":
                        parsed = _strict_nonneg_int(v)
                        if parsed is not None and not (
                                100 <= resp.status < 200
                                or resp.status == 204):
                            content_length = parsed
                            self.send_header(k, str(parsed))
                        continue
                    self.send_header(k, v)
                close_delimited = not no_body \
                    and content_length is None and http_10
                chunked = not no_body and content_length is None \
                    and not close_delimited
                if chunked:
                    # Chunked streaming (no upstream length, e.g.
                    # SSE): not buffered whole, error pages stay
                    # uncached via the core's Cache-Control.
                    self.send_header("Transfer-Encoding", "chunked")
                if close_delimited:
                    self.close_connection = True
                    if not has_connection:
                        self.send_header("Connection", "close")
                self.end_headers()
                headers_sent = True
                if no_body:
                    return
                sent = 0
                for chunk in resp.body:
                    if not chunk:
                        continue
                    if chunked:
                        write_wire(
                            f"{len(chunk):x}\r\n".encode() + chunk
                            + b"\r\n")
                    elif content_length is not None:
                        # Break ONLY on an overrun truncation.
                        # close_connection is already True for a
                        # perfectly normal Connection: close /
                        # HTTP/1.0 visitor -- breaking on it here
                        # delivered only the first body chunk and
                        # discarded the rest (and the cache tee
                        # never completed, so such responses also
                        # never entered the cache).
                        truncated = sent + len(chunk) > content_length
                        if truncated:
                            chunk = chunk[:content_length - sent]
                            self.close_connection = True
                        if chunk:
                            write_wire(chunk)
                        sent += len(chunk)
                        if truncated:
                            break
                        continue
                    else:
                        # Close-delimited (HTTP/1.0, no length):
                        # raw chunks until the body ends, then
                        # the connection closes below.  Consuming
                        # the whole stream also completes the
                        # cache tee, so these responses cache
                        # exactly like any other.
                        write_wire(chunk)
                        sent += len(chunk)
                if chunked:
                    write_wire(b"0\r\n\r\n")
                elif close_delimited:
                    self.close_connection = True
                elif sent != content_length:
                    # Short body: close so the visitor detects
                    # the truncation instead of hanging / parsing
                    # the next response as body bytes.
                    self.close_connection = True
            except Exception:
                # Client disconnect, or a mid-body upstream failure
                # after headers: close cleanly WITHOUT the chunked
                # terminator (visitor sees a truncation, not a
                # falsely complete body) and without a traceback
                # escaping the handler.
                self.close_connection = True
                if not headers_sent:
                    pass
            finally:
                _discard(resp.body)
                try:
                    self.connection.settimeout(self.timeout)
                except Exception:
                    pass

        do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = _handle
        do_PATCH = do_OPTIONS = _handle

        def log_message(self, *args) -> None:
            pass  # visitor IPs/paths stay out of default logs

    return Handler


def _bind_address(host, port):
    """(family, sockaddr) for a --host spelling.

    An IPv6 literal (``::`` / ``::1`` / ``[::1]`` / zoned
    ``fe80::1%eth0``) binds AF_INET6; the server then clears
    IPV6_V6ONLY where the platform allows, so ``--host ::`` is
    dual-stack (IPv4 visitors arrive as v4-mapped) instead of
    the old AF_INET socket refusing the address outright.
    Anything else (IPv4 literal, hostname, empty) keeps the
    historical AF_INET behaviour."""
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


class EntryHTTPServer(ThreadingHTTPServer):
    """Bounded visitor server: general slots + health reserve.

    ``max_concurrent`` general connection slots; beyond that,
    only GET/HEAD on ``HEALTH_PATH`` may use the
    ``health_reserve`` extra slots (peeked with MSG_PEEK --
    nothing consumed -- non-blocking on the accept loop; a
    connection whose bytes have not arrived waits briefly on
    a bounded admission thread instead, so silent excess
    connections cannot delay health queued behind them).
    Other excess connections get an immediate no-store 503
    from a bounded shed worker (or are simply closed when
    every shed slot is busy / the request line never
    arrives) -- never an unbounded thread.  Admitted
    connections then owe their head/body within the
    make_handler total deadlines, reserve included, and a
    reserve connection serves one health request only."""

    daemon_threads = True
    request_queue_size = 128

    def __init__(self, address, handler, *,
                 max_concurrent: int = DEFAULT_MAX_CONCURRENT,
                 health_reserve: Optional[int] = None):
        max_concurrent = _validate_int_range(
            max_concurrent, "max_concurrent", 1,
            MAX_CONCURRENT_CONNECTIONS)
        if health_reserve is None:
            health_reserve = DEFAULT_HEALTH_RESERVE
        health_reserve = _validate_int_range(
            health_reserve, "health_reserve", 0,
            MAX_HEALTH_RESERVE_CONNECTIONS)
        self.max_concurrent = max_concurrent
        self.health_reserve = health_reserve
        self._slots = threading.BoundedSemaphore(max_concurrent)
        self._health_slots = threading.BoundedSemaphore(
            max(1, health_reserve))
        self._admitted: dict = {}
        self._admitted_lock = threading.Lock()
        self._shed_slots = threading.BoundedSemaphore(32)
        self._admission_slots = threading.BoundedSemaphore(32)
        family, sockaddr = _bind_address(address[0], address[1])
        self.address_family = family
        super().__init__(sockaddr, handler)

    def server_bind(self) -> None:
        if self.address_family == socket.AF_INET6:
            # Dual-stack: accept IPv4 (v4-mapped) on the same
            # socket where the platform permits.  Best-effort:
            # a platform that forces V6ONLY still serves IPv6,
            # it just does not also serve IPv4 on this socket.
            try:
                self.socket.setsockopt(
                    socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
            except (OSError, AttributeError):
                pass
        super().server_bind()

    def _is_health_reserve(self, request) -> bool:
        with self._admitted_lock:
            entry = self._admitted.get(id(request))
        return bool(entry and entry[1])

    def _release_admission(self, request) -> None:
        """Release a connection's slot early (idempotent).

        Health-reserve handlers call this after the response
        is sent, before the FIN, so the next probe never
        races the handler thread's close.  The
        process_request_thread finally calls the same pop;
        whichever runs second finds nothing."""
        with self._admitted_lock:
            entry = self._admitted.pop(id(request), None)
        if entry is not None:
            entry[0].release()

    def _peek_request(self, request, timeout: float = 0.0):
        """``(method, path, pending)`` via MSG_PEEK (consumes
        nothing; the handler still parses the full request).
        ``timeout=0`` is NON-BLOCKING for the accept loop."""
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
                return None, None, False
            if b"\n" not in data:
                if remaining <= 0:
                    return None, None, True
                time.sleep(min(0.002, remaining))
                continue
            try:
                line = data.split(b"\n", 1)[0].decode("latin-1")
                parts = line.split()
                if len(parts) < 2:
                    return None, None, False
                return parts[0].upper(), \
                    parts[1].split("?", 1)[0], False
            except Exception:
                return None, None, False

    def _shed(self, request) -> None:
        """Immediate 503 for an excess connection, off the
        accept loop, with a bounded total drain so the close
        does not RST the response away."""
        deadline = time.monotonic() + 0.5
        drained = b""
        try:
            while b"\r\n\r\n" not in drained \
                    and b"\n\n" not in drained \
                    and len(drained) < 65536:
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
        method = drained.split(b" ", 1)[0].upper() \
            if drained else b""
        body = b"service unavailable"
        try:
            request.settimeout(0.5)
            request.sendall(
                b"HTTP/1.1 503 Service Unavailable\r\n"
                b"Content-Type: text/plain; charset=utf-8\r\n"
                b"Cache-Control: no-store\r\n"
                b"Retry-After: 5\r\n"
                b"Content-Length: " + str(len(body)).encode()
                + b"\r\nConnection: close\r\n\r\n"
                + (b"" if method == b"HEAD" else body))
        except OSError:
            pass
        # FIN + bounded drain for any body bytes behind the
        # head already read, so the close cannot RST the 503.
        _bounded_drain(request, len(drained))
        self._close_quietly(request)

    def _shed_async(self, request) -> None:
        if not self._shed_slots.acquire(blocking=False):
            self._close_quietly(request)
            return

        def run() -> None:
            try:
                self._shed(request)
            finally:
                self._shed_slots.release()

        try:
            threading.Thread(target=run, daemon=True,
                             name="entry-shed").start()
        except RuntimeError:
            self._shed_slots.release()
            self._close_quietly(request)

    def _admit(self, request, client_address, semaphore,
               is_reserve: bool) -> None:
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
                       method, path) -> None:
        if path is not None and self._slots.acquire(blocking=False):
            self._admit(request, client_address, self._slots,
                        False)
        elif method in RETRYABLE_METHODS and path == HEALTH_PATH \
                and self.health_reserve > 0:
            if self._health_slots.acquire(blocking=False):
                self._admit(request, client_address,
                            self._health_slots, True)
            else:
                # Reserve momentarily busy finishing the
                # previous probe: a health probe waits
                # briefly (bounded admission thread, never
                # the accept loop) for a slot instead of
                # being shed for a release that is already
                # in flight.  Still busy after the wait:
                # shed 503 as before.
                self._admit_health_wait_async(
                    request, client_address)
        elif method is not None and path is not None:
            self._shed_async(request)
        else:
            self._close_quietly(request)

    def _admit_health_wait_async(self, request,
                                 client_address) -> None:
        if not self._admission_slots.acquire(blocking=False):
            self._shed_async(request)
            return

        def run() -> None:
            try:
                if self._health_slots.acquire(timeout=1.0):
                    self._admit(request, client_address,
                                self._health_slots, True)
                else:
                    self._shed(request)
            except Exception:
                self._close_quietly(request)
            finally:
                self._admission_slots.release()

        try:
            threading.Thread(target=run, daemon=True,
                             name="entry-health-wait").start()
        except RuntimeError:
            self._admission_slots.release()
            self._shed_async(request)

    def _admit_pending_async(self, request, client_address) -> None:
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
                             name="entry-admission").start()
        except RuntimeError:
            self._admission_slots.release()
            self._close_quietly(request)

    def process_request(self, request, client_address) -> None:
        if self._slots.acquire(blocking=False):
            self._admit(request, client_address, self._slots,
                        False)
            return
        method, path, pending = self._peek_request(
            request, timeout=0.0)
        if path is not None:
            self._decide_excess(request, client_address,
                                method, path)
        elif pending:
            self._admit_pending_async(request, client_address)
        else:
            self._close_quietly(request)

    def process_request_thread(self, request,
                               client_address) -> None:
        try:
            super().process_request_thread(request,
                                           client_address)
        finally:
            self._release_admission(request)

    def handle_error(self, request, client_address) -> None:
        exc = sys.exc_info()[1]
        if isinstance(exc, (BrokenPipeError,
                            ConnectionResetError, TimeoutError)):
            return
        super().handle_error(request, client_address)


def create_entry_server(host: str, port: int, proxy: EntryProxy,
                        *, max_concurrent: int = DEFAULT_MAX_CONCURRENT,
                        health_reserve: Optional[int] = None,
                        **handler_kwargs) -> EntryHTTPServer:
    """Bounded entry server (not yet serving); handler_kwargs
    go to make_handler (max_body / max_inflight_body_bytes /
    header_deadline /
    max_header_bytes / body_deadline / body_min_rate /
    body_grace / response_deadline / response_min_rate /
    response_grace)."""
    return EntryHTTPServer(
        (host, port), make_handler(proxy, **handler_kwargs),
        max_concurrent=max_concurrent,
        health_reserve=health_reserve)


def load_upstreams(config_path: Optional[str],
                   upstream_args: list) -> dict:
    """Build the duty allowlist, failing closed on shape errors.

    An operator who passed ``--config`` asked for an allowlist;
    silently degrading to an EMPTY one is the dangerous shape,
    because ``parse_target`` treats an empty allowlist as "no
    allowlist configured" and then trusts a payload ``base_url``
    -- a poisoned target file could redirect visitors anywhere.
    So, with ``--config`` given: ``machines`` present but not a
    list refuses startup (even beside ``--upstream``: the config
    shape is malformed, not merely empty), and a config that
    yields ZERO service machines (machines missing/empty, only
    coordinator/other/missing roles, or service entries missing
    id/base_url) refuses startup unless ``--upstream`` supplies
    the allowlist instead.  A repeated id -- within the config
    (any role: fleet ids are one namespace, a service/coordinator
    collision is ambiguous), within ``--upstream``, or across
    the two -- refuses startup too: last-wins would silently
    repoint an allowlisted duty at a different URL, and
    ``--upstream`` supplements with NEW ids, never overrides.
    A PRESENT id must be a trimmed id-charset string or a
    non-negative integer number (``_valid_machine_id``):
    bool/list/dict/float/blank/padded ids refuse startup
    rather than being ``str()``-coerced into an allowlist
    key no duty payload can name.  A service entry's
    PRESENT ``base_url`` must pass ``_valid_base_url`` (and
    is stored canonicalised): an invalid or non-string one
    refuses startup, never enters the allowlist to fail
    obscurely at target time.  Missing id / missing
    base_url keep the zero-service口径 above (an explicit
    ``--upstream`` may still supplement), and duplicate
    JSON keys anywhere in the config refuse it whole
    (``_strict_json_loads``)."""
    upstreams = {}
    seen_ids = set()
    config_service_count = 0
    if config_path:
        try:
            # Bounded read (regular file, 64 KiB cap): a FIFO /
            # device / oversize config refuses startup cleanly
            # instead of hanging or buffering without bound.
            # utf-8-sig口径: a BOM from a Windows editor must
            # not refuse the whole config (load_config same).
            cfg = _strict_json_loads(
                _read_bounded_text(Path(config_path))
                .removeprefix("\ufeff"))
        except (OSError, UnicodeDecodeError, ValueError,
                RecursionError) as exc:
            # Invalid UTF-8 / malformed or non-standard
            # (NaN/Infinity) JSON / nesting deep enough to
            # exhaust the decoder: refuse to start with a
            # clean error, never a traceback -- and never
            # start with a guessed/empty allowlist either.
            raise SystemExit(
                f"cannot read --config {config_path}: "
                f"{type(exc).__name__}") from None
        if not isinstance(cfg, dict):
            raise SystemExit(
                f"--config {config_path} must be a JSON object")
        machines = cfg.get("machines", [])
        if not isinstance(machines, list):
            # Iterating a dict/str would silently extract
            # nothing (empty-allowlist downgrade above) and
            # iterating an int/None would crash with a
            # traceback.  Refuse cleanly instead.  A MISSING
            # machines key is not this case: it extracts zero
            # service machines and is judged below, so an
            # explicit --upstream can still supplement it.
            raise SystemExit(
                f"--config {config_path}: machines must be a list, "
                f"got {type(machines).__name__}")
        for m in machines:
            if not isinstance(m, dict) \
                    or m.get("id") is None:
                # Non-object / id-less entries extract
                # nothing; the zero-service judgement below
                # decides (an explicit --upstream may
                # supplement).  A PRESENT id is judged
                # strictly right here.
                continue
            mid = _valid_machine_id(m["id"])
            if mid is None:
                raise SystemExit(
                    f"--config {config_path}: machine id "
                    f"{m['id']!r} is not a trimmed id string "
                    f"([A-Za-z0-9] then [A-Za-z0-9._-], "
                    f"1-128 chars) or a non-negative integer; "
                    f"refusing to coerce it into an allowlist "
                    f"key")
            if mid in seen_ids:
                raise SystemExit(
                    f"--config {config_path}: duplicate machine "
                    f"id {mid!r}; refusing to guess which entry "
                    f"the allowlist should name")
            seen_ids.add(mid)
            # Only service machines may ever be duty.  The
            # coordinator (and any other/missing role) must not
            # enter the allowlist, or a target naming it would
            # send visitor traffic to the control machine.
            if m.get("role") == "service" \
                    and m.get("base_url") is not None:
                valid = _valid_base_url(m["base_url"])
                if valid is None:
                    raise SystemExit(
                        f"--config {config_path}: invalid "
                        f"base_url for service machine "
                        f"{mid!r}: {m['base_url']!r}; refusing "
                        f"to start with it in the allowlist")
                if valid in upstreams.values():
                    raise SystemExit(
                        f"--config {config_path}: duplicate "
                        f"base_url {valid!r} for service machine "
                        f"{mid!r}; two ids naming one upstream "
                        f"make duty identity ambiguous")
                upstreams[mid] = valid
                config_service_count += 1
    for item in upstream_args or []:
        mid, sep, url = item.partition("=")
        valid = _valid_base_url(url) if sep else None
        if not sep or _valid_machine_id(mid) is None \
                or valid is None:
            raise SystemExit(f"--upstream must be id=https://..., got {item!r}")
        if mid in seen_ids:
            raise SystemExit(
                f"duplicate machine id {mid!r} in --upstream / "
                f"--config; refusing to let one silently "
                f"override the other's allowlisted URL")
        if valid in upstreams.values():
            raise SystemExit(
                f"duplicate base_url {valid!r} in --upstream / "
                f"--config; two ids naming one upstream make "
                f"duty identity ambiguous")
        seen_ids.add(mid)
        upstreams[mid] = valid
    if config_path and config_service_count == 0 \
            and not upstream_args:
        raise SystemExit(
            f"--config {config_path} yielded no role=service "
            f"machine with id and base_url; refusing to start "
            f"with an empty allowlist (a target payload "
            f"base_url would then be trusted). Fix the config "
            f"or pass --upstream id=https://...")
    return upstreams


def _prepare_state_file(state_file: str, *, persist: bool) -> Path:
    """Validate (serving: create) the --state-file parent at
    startup, loudly.

    A missing/unwritable parent used to surface only as every
    target being refused ``floor_persist_failed`` after startup
    -- the entry looked up and served nothing.  Serving mode
    creates the parent and probes writability with a real temp
    file; --check-target is read-only, creates nothing, and a
    missing parent is a prominent startup error there instead
    (checking against a floor that cannot exist would mislead).
    """
    path = Path(state_file)
    parent = path.parent
    if os.path.lexists(path) and path.is_dir():
        raise SystemExit(
            f"ERROR: --state-file {path} is a directory; point it "
            "at the fence-floor FILE inside a writable directory")
    if not persist:
        if not parent.is_dir():
            raise SystemExit(
                f"ERROR: --state-file parent directory {parent} "
                "does not exist; --check-target is read-only and "
                "will not create it -- create the directory or "
                "fix --state-file (serving mode creates it)")
        return path
    try:
        parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise SystemExit(
            f"ERROR: cannot create --state-file parent "
            f"directory {parent} ({type(exc).__name__}: {exc}); "
            "the fence floor could not be persisted, so no "
            "target could ever be accepted -- fix the path or "
            "its permissions") from None
    if not parent.is_dir():
        raise SystemExit(
            f"ERROR: --state-file parent {parent} is not a "
            "directory; the fence floor could not be persisted "
            "-- fix --state-file")
    try:
        fd, probe = tempfile.mkstemp(
            dir=str(parent), prefix=".entry-state-probe.")
        os.close(fd)
        os.unlink(probe)
    except OSError as exc:
        raise SystemExit(
            f"ERROR: --state-file parent directory {parent} is "
            f"not writable ({type(exc).__name__}: {exc}); the "
            "fence floor could not be persisted, so no target "
            "could ever be accepted -- fix its permissions or "
            "choose another --state-file") from None
    return path


def main(argv: Optional[list] = None) -> int:
    # allow_abbrev=False: prefix matching would silently accept
    # --dev for --dev-allow-empty-allowlist (trusting an
    # unallowlisted target) -- dangerous switches in full only.
    ap = argparse.ArgumentParser(
        description="Visitor entry proxy: public door -> duty machine only",
        allow_abbrev=False)
    ap.add_argument("--init", metavar="DIR",
                    help="generate nginx/Caddy/Worker entry config examples")
    ap.add_argument("--force", action="store_true",
                    help="overwrite generated files (--init)")
    ap.add_argument("--public-host", default="www.example.com",
                    help="public entry hostname for generated configs")
    ap.add_argument("--target-file", default="entry.json",
                    help="keeper entry.target_file to read (read-only)")
    ap.add_argument("--config", default=None,
                    help="config.json; role=service machines' base_url "
                         "form the duty allowlist")
    ap.add_argument("--upstream", action="append", default=[],
                    metavar="ID=URL", help="allowlisted duty base URL")
    ap.add_argument("--dev-allow-empty-allowlist",
                    action="store_true",
                    help="DEV ONLY: allow serving/--check-target/"
                         "--init with NO allowlist, trusting a "
                         "target payload's base_url; without this "
                         "explicit switch an empty allowlist "
                         "refuses startup")
    ap.add_argument("--state-file", default=None,
                    help="persist accepted fence/at floor across "
                         "restarts (parent directory is created "
                         "and probed writable at startup)")
    ap.add_argument("--max-age", type=float, default=DEFAULT_MAX_AGE,
                    help="target expiry seconds, finite in (0, 2592000] "
                         "(> one shift + margin)")
    ap.add_argument("--host", default="0.0.0.0",
                    help="bind address (default 0.0.0.0; an IPv6 "
                         "literal such as :: binds dual-stack)")
    ap.add_argument("--port", type=int, default=8080,
                    help="bind port, 1..65535")
    ap.add_argument("--retries", type=int, default=2,
                    help="passive GET/HEAD retries on 502/etc "
                         "(0..10), re-reading the target each "
                         "attempt")
    ap.add_argument("--stale-if-error", type=int,
                    default=DEFAULT_STALE_IF_ERROR,
                    help="seconds (0..2592000) a stale static copy "
                         "may be served when the duty is "
                         "unreachable (0 disables)")
    ap.add_argument("--trial-interval", type=float, default=1.0,
                    help="min seconds, finite in (0, 3600], "
                         "between first-request trials of a "
                         "pending successor (applies to every "
                         "trial, including unsent writes)")
    ap.add_argument("--upstream-connect-timeout", type=float,
                    default=5.0,
                    help="seconds, finite in (0, 3600], to establish "
                         "the duty connection "
                         "(also capped by the upstream total "
                         "budget below)")
    ap.add_argument("--upstream-read-timeout", type=float,
                    default=60.0,
                    help="ONE total budget (seconds, finite in "
                         "(0, 86400]) for upstream "
                         "connect + request send + response "
                         "headers + first body chunk, then the "
                         "per-read body timeout; raise it for "
                         "SSE or long-polling with a heartbeat "
                         "interval above the default")
    ap.add_argument("--forwarded-proto", choices=("http", "https"),
                    default="http",
                    help="scheme stamped into X-Forwarded-Proto: "
                         "http (default; this server is plain "
                         "HTTP) or https ONLY when a TLS "
                         "terminator in front of this entry "
                         "serves visitors over https")
    ap.add_argument("--max-concurrent", type=int,
                    default=DEFAULT_MAX_CONCURRENT,
                    help="general visitor connection slots; "
                         "excess gets an immediate 503")
    ap.add_argument("--health-reserve", type=int,
                    default=DEFAULT_HEALTH_RESERVE,
                    help="extra connection slots usable only by "
                         "GET/HEAD /__tribox_entry_health when "
                         "the general slots are full")
    ap.add_argument("--header-deadline", type=float,
                    default=DEFAULT_HEADER_DEADLINE,
                    help="total seconds, finite in (0, 3600], for a "
                         "complete request "
                         "head (drip-feeding does not extend it)")
    ap.add_argument("--max-header-bytes", type=int,
                    default=DEFAULT_MAX_HEADER_BYTES,
                    help="total request-head byte cap")
    ap.add_argument("--max-body", type=int,
                    default=16 * 1024 * 1024,
                    help="request body byte cap")
    ap.add_argument("--max-inflight-body-bytes", type=int,
                    default=DEFAULT_MAX_INFLIGHT_BODY_BYTES,
                    help="global in-flight request-body byte "
                         "budget across all connections "
                         "(default 64 MiB; excess uploads get "
                         "503 + Retry-After; set >= --max-body "
                         "or a max-size upload never fits)")
    ap.add_argument("--body-deadline", type=float,
                    default=DEFAULT_BODY_DEADLINE,
                    help="total seconds, finite in (0, 86400], for "
                         "the request body")
    ap.add_argument("--body-min-rate", type=float,
                    default=DEFAULT_BODY_MIN_RATE,
                    help="minimum average request-body rate in "
                         "bytes/second after --body-grace "
                         "(0 disables the rate floor)")
    ap.add_argument("--body-grace", type=float,
                    default=DEFAULT_BODY_GRACE,
                    help="seconds, finite in [0, 86400], before the "
                         "body minimum rate "
                         "starts to bind")
    ap.add_argument("--response-deadline", type=float,
                    default=DEFAULT_RESPONSE_DEADLINE,
                    help="total seconds, finite in (0, 86400], for "
                         "delivering one "
                         "response to the visitor (slow-read "
                         "bound; SSE exempt; raise it for "
                         "huge downloads)")
    ap.add_argument("--response-min-rate", type=float,
                    default=DEFAULT_RESPONSE_MIN_RATE,
                    help="minimum average response-delivery "
                         "rate in bytes/second after "
                         "--response-grace (0 disables the "
                         "rate floor; SSE exempt)")
    ap.add_argument("--response-grace", type=float,
                    default=DEFAULT_RESPONSE_GRACE,
                    help="seconds, finite in [0, 86400], before the "
                         "response minimum "
                         "rate starts to bind")
    ap.add_argument("--check-target", action="store_true",
                    help="validate the target file once and exit "
                         "(read-only: never writes the fence floor)")
    args = ap.parse_args(argv)
    # One table for the entry's own numeric knobs: every value
    # finite and in range, judged HERE with a clean ap.error
    # (exit 2) in every mode -- never a traceback from a
    # constructor, a bind OverflowError, or a silently-dead
    # setting (max-age=inf never expires a target, trial=inf
    # never trials, retries=huge retries a visitor request
    # unboundedly, stale<0 silently disables, a giant
    # deadline/timeout pins a slot effectively forever and can
    # overflow socket arithmetic).  Ranges are generous around
    # the defaults (max-age/stale 30 days, trial/connect/header
    # 1h, read/body/response/grace 1 day, retries 10) and only
    # refuse values that cannot mean what the operator typed.
    # The library entry points (http_transport / make_handler)
    # enforce the same MAX_* caps.
    for flag, value, lo, hi, lo_open in (
            ("--port", args.port, 1, 65535, False),
            ("--max-age", args.max_age, 0,
             MAX_TARGET_MAX_AGE_SECONDS, True),
            ("--retries", args.retries, 0, MAX_RETRIES, False),
            ("--stale-if-error", args.stale_if_error,
             0, MAX_STALE_IF_ERROR_SECONDS, False),
            ("--trial-interval", args.trial_interval, 0,
             MAX_TRIAL_INTERVAL_SECONDS, True),
            ("--upstream-connect-timeout",
             args.upstream_connect_timeout, 0,
             MAX_UPSTREAM_CONNECT_TIMEOUT, True),
            ("--upstream-read-timeout",
             args.upstream_read_timeout, 0,
             MAX_UPSTREAM_READ_TIMEOUT, True),
            ("--header-deadline", args.header_deadline, 0,
             MAX_HEADER_DEADLINE, True),
            ("--body-deadline", args.body_deadline, 0,
             MAX_BODY_DEADLINE, True),
            ("--body-grace", args.body_grace, 0,
             MAX_GRACE_SECONDS, False),
            ("--response-deadline", args.response_deadline, 0,
             MAX_RESPONSE_DEADLINE, True),
            ("--response-grace", args.response_grace, 0,
             MAX_GRACE_SECONDS, False)):
        # Range comparison only (no math.isfinite): a
        # 400-digit int flag value must ap.error, never
        # OverflowError converting it to float.
        if isinstance(value, bool) \
                or not isinstance(value, (int, float)) \
                or (value <= lo if lo_open else value < lo) \
                or value > hi \
                or value != value:  # nan fails every compare
            ap.error(
                f"{flag} must be a finite number in "
                f"{'(' if lo_open else '['}{lo}, {hi}], "
                f"got {value!r}")
    try:
        # Validate the remaining bounded-server knobs up front
        # (clean CLI error, not a traceback at bind time; the
        # deadline/timeout/grace ranges are in the table above).
        if not 1 <= args.max_concurrent \
                <= MAX_CONCURRENT_CONNECTIONS \
                or not 0 <= args.health_reserve \
                <= MAX_HEALTH_RESERVE_CONNECTIONS \
                or not 1 <= args.max_body <= MAX_BODY_BYTES \
                or not 1 <= args.max_inflight_body_bytes \
                <= MAX_INFLIGHT_BODY_BYTES \
                or not 256 <= args.max_header_bytes <= 1048576 \
                or not 0 <= args.body_min_rate \
                <= MAX_MIN_RATE_BYTES \
                or (args.body_min_rate > 0
                    and args.body_grace <= 0) \
                or not 0 <= args.response_min_rate \
                <= MAX_MIN_RATE_BYTES \
                or (args.response_min_rate > 0
                    and args.response_grace <= 0):
            raise ValueError("bounded-server option out of range")
    except ValueError as exc:
        ap.error(str(exc))

    upstreams = load_upstreams(args.config, args.upstream)
    if not upstreams:
        # Serving, --check-target and --init all require a real
        # allowlist: with none, parse_target trusts a payload
        # base_url and a poisoned target file could redirect
        # visitors anywhere.  Only the explicit dev switch may
        # run that shape, and it says so loudly.
        if not args.dev_allow_empty_allowlist:
            ap.error(
                "empty duty allowlist: pass --config config.json "
                "or --upstream id=https://... for every duty "
                "machine (refusing to serve/check/generate "
                "while trusting a target payload's base_url; "
                "--dev-allow-empty-allowlist is the explicit "
                "local-dev opt-in)")
        print("WARNING: --dev-allow-empty-allowlist: NO duty "
              "allowlist configured; a target payload's base_url "
              "will be TRUSTED. Local dev only -- never expose "
              "this entry to visitors.", file=sys.stderr,
              flush=True)
    if args.init:
        for path in generate_entry_configs(
                Path(args.init), upstreams, args.public_host,
                force=args.force,
                allow_empty_allowlist=(
                    args.dev_allow_empty_allowlist)):
            print(f"wrote {path}")
        print("note: generated configs are mode 0640 -- they "
              "embed real machine ids/direct links; chgrp them "
              "(and the directory) to the web-server user's "
              "group instead of widening permissions.")
        print("Next: read docs/访客访问层.md; publish ONLY the entry "
              "address, never resting machines' direct links.")
        return 0

    store = TargetStore(
        upstreams, max_age=args.max_age,
        state_path=(_prepare_state_file(
            args.state_file, persist=not args.check_target)
            if args.state_file else None),
        # --check-target only reads: it enforces the saved floor
        # but must not create/advance the state file.
        persist_state=not args.check_target)
    target_file = TargetFile(Path(args.target_file), store)
    # Startup / --check-target are synchronous (wait=True):
    # the verdict must be known before serving / reporting.
    # Visitor/health refreshes after this are asynchronous.
    target = target_file.refresh(force=True, wait=True)
    if args.check_target:
        pending = target_file.pending(wait=True)
        if target is None and pending is None:
            print(f"no valid duty target ({target_file.last_error})",
                  file=sys.stderr)
            return 1
        if target is not None:
            print(f"duty={target.duty} fence={target.fence} "
                  f"age={int(time.time() - target.at)}s")
        if pending is not None:
            print(f"pending={pending.duty} fence={pending.fence} "
                  f"ready={pending.ready} "
                  f"age={int(time.time() - pending.at)}s "
                  f"(old duty keeps serving until cutover)")
        return 0
    proxy = EntryProxy(
        lambda force: target_file.refresh(force=force),
        transport=http_transport(
            connect_timeout=args.upstream_connect_timeout,
            read_timeout=args.upstream_read_timeout),
        pending_source=lambda force: target_file.pending(force=force),
        promote=target_file.promote,
        retries=args.retries, stale_if_error=args.stale_if_error,
        trial_interval=args.trial_interval,
        forwarded_proto=args.forwarded_proto)
    try:
        server = create_entry_server(
            args.host, args.port, proxy,
            max_concurrent=args.max_concurrent,
            health_reserve=args.health_reserve,
            max_body=args.max_body,
            max_inflight_body_bytes=
            args.max_inflight_body_bytes,
            header_deadline=args.header_deadline,
            max_header_bytes=args.max_header_bytes,
            body_deadline=args.body_deadline,
            body_min_rate=args.body_min_rate,
            body_grace=args.body_grace,
            response_deadline=args.response_deadline,
            response_min_rate=args.response_min_rate,
            response_grace=args.response_grace)
    except (ValueError, OSError) as exc:
        ap.error(f"cannot bind {args.host!r}:{args.port}: {exc}")
    bound_host, bound_port = server.server_address[:2]
    display_host = (f"[{bound_host}]" if ":" in str(bound_host)
                    else bound_host)
    print(f"entry proxy on http://{display_host}:{bound_port} "
          f"(target file {args.target_file}; duty-only, no probing)",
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
