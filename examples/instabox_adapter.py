"""Example InstaBox adapter for the keeper's ``PlatformClient`` interface.

⚠️  EXAMPLE, NOT TURNKEY.  This shows how to wire the generic keeper in
``src/keeper.py`` to an InstaBox-shaped REST API.  Endpoint paths and
response field names below are a *generalised shape* -- verify every
path, header and field against the provider's current API documentation
before pointing this at real machines, and run the keeper in shadow
mode (``plan()`` only, log what it would do) for 1-2 weeks first.

Configuration is environment-only.  Nothing real belongs in code.

Multi-account (the usual case: one machine per provider account, so a
single API key cannot see -- let alone control -- the other machines):

    ACCOUNT_A_API_KEY     account A's key (secret store / env only)
    ACCOUNT_A_MACHINE_ID  the machine that belongs to account A
    ACCOUNT_A_API_BASE    optional per-account API base; falls back to
                          the shared INSTABOX_API_BASE below
    ACCOUNT_B_API_KEY / ACCOUNT_B_MACHINE_ID [/ ACCOUNT_B_API_BASE]
    ACCOUNT_C_API_KEY / ACCOUNT_C_MACHINE_ID [/ ACCOUNT_C_API_BASE]
    ... any ACCOUNT_<LABEL>_... labels work; <LABEL> is [A-Z0-9]+.
    ACCOUNT_A_MACHINE_IDS (plural, comma-separated) is also accepted
    for an account that owns several machines.

:class:`MultiAccountAdapter` routes every call by an explicit
machine -> account mapping built from that config.  A machine id that
is not in the mapping, or that is presented to the wrong account, is
rejected *before* any network call -- it never tries the other
accounts' keys "to see which one works".  One account's outage, wrong
key or rate limit marks only that account's machines ``unknown`` in
:meth:`MultiAccountAdapter.get_all_states`; the other accounts keep
reporting normally.

Legacy single-account config (all machines under one key) still works
via :class:`InstaBoxAdapter` directly:

    INSTABOX_API_BASE     e.g. https://api.example.com   (no default:
                          you must set it, so a forgotten config fails
                          closed instead of calling the wrong host)
    INSTABOX_API_KEY      your API key (secret store / env only)
    INSTABOX_MACHINE_IDS  comma-separated machine ids, e.g.
                          "machine-a,machine-b,machine-c" as placeholders
                          for your real ids
    INSTABOX_TIMEOUT_SECONDS   optional, default 10, capped at 30
    INSTABOX_MAX_ATTEMPTS      optional, default 3, capped at 3

Use :func:`adapter_from_env` to get whichever shape is configured
(multi-account wins if any ``ACCOUNT_*`` variable is present).
Migration: split the old single key into per-account keys and move
each machine id under its owning account; nothing else changes,
because ``MultiAccountAdapter`` exposes the same
get_state/resume/suspend/start interface as the single adapter.

Fail-Closed contract (the whole point of this kit):

* Any transport error, timeout, non-2xx status, malformed JSON, or a
  state value we do not recognise raises :class:`PlatformUnknownError`.
  It NEVER guesses "probably suspended" / "probably running".
* The keeper treats that exception as ``api_ok=False`` and touches
  nothing.  A guessed state is how resting machines get woken and run
  clocks align into a simultaneous cooldown.
* Retries are bounded (max 3 attempts, exponential backoff) and only
  for transient failures (network error, 429, 5xx).  4xx other than
  429 -- including 409 conflict, which means the state changed under
  us -- is raised immediately, never retried blind.
* Mutating calls carry one Idempotency-Key per logical action, reused
  across its retries, so a retried resume/suspend cannot double-apply
  on providers that honour the header.  If your provider does not,
  verify state via ``get_state`` before any manual retry.
* Redirects are refused: a redirect to an unexpected host must not
  silently carry the API key with it.
"""

from __future__ import annotations

import concurrent.futures
import http.client
import ipaddress
import json
import math
import os
import random
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import zlib
from typing import Any, Callable, Optional

# States the keeper understands (see PlatformClient in src/keeper.py).
KNOWN_STATES = ("running", "suspended", "cooldown", "down")

# Provider status strings -> keeper states.  Extend only with values
# you have verified in the provider's docs / real responses; anything
# unmapped raises instead of guessing.
# WARNING -- verify every alias against YOUR provider's real
# responses before use.  Ambiguous words are deliberately NOT
# mapped: "idle" can mean running-but-quiet on one platform and
# idle-paused on another; "stopped"/"offline" can mean suspended
# (resumable, clock preserved) or down (gone).  Guessing wrong
# here wakes resting machines or strands duty ones, so unmapped
# values raise (unknown) instead.  (Reference deployment this kit
# was extracted from: the platform reports state "running" vs
# not-running, a separate desiredState "suspended" for manual
# suspend, and a cooldown-until timestamp -- there is no "idle"
# state word at all.)
_STATE_ALIASES = {
    "running": "running",
    "active": "running",
    "suspended": "suspended",
    "paused": "suspended",
    "idle_paused": "suspended",
    "cooldown": "cooldown",
    "cooling_down": "cooldown",
    "down": "down",
}

# Placeholder detection is IDENTICAL in both adapters -- the
# two examples must not disagree about what counts as an
# unfilled template, and neither may disagree with
# scheduler/provider_registry/runtime/keeper_main/the
# sentinel Worker.  Unmistakable template words are
# SUBSTRING-matched (a suffix glued onto ``placeholder`` /
# ``replace-me`` / ``changeme`` / ``your-`` / ``example``
# must not pass as a real secret/host merely by meeting a
# length floor); short words (``xxx``/``todo``/``none``...)
# stay exact or separator-prefix only, so a real key merely
# CONTAINING them (or "replace" without "-me") survives.
_PLACEHOLDER_SUBSTRINGS = ("placeholder", "replace-me", "replace_me",
                           "changeme", "change-me", "your-", "your_",
                           "example")
_PLACEHOLDER_VALUES = frozenset({
    "example.com", "example.org", "example.net",
    "replace-me", "replace_me", "your-api-key", "your_api_key",
    "your-machine-id", "your_machine_id", "changeme", "change-me",
    "xxx", "placeholder", "todo", "tbd", "none", "null",
})
_PLACEHOLDER_HOSTS = ("example.com", "example.org", "example.net")
_PLACEHOLDER_TLDS = (".example", ".invalid", ".test", ".localhost")
# Strict-host口径 mirrored from scheduler._canonical_hostname
# / the sentinel's _canonicalHostname: ASCII DNS labels of
# 1-63 chars or a strict dotted quad; numeric/hex-TLD
# reinterpretations refused (see _validate_base_url).
_HOST_LABEL_RE = re.compile(
    r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?")
_HEX_LAST_LABEL_RE = re.compile(r"0[xX][0-9A-Fa-f]*")
_ASCII_DIGITS_RE = re.compile(r"[0-9]+")
_URL_PATH_RE = re.compile(r"/[A-Za-z0-9\-._~!$&'()*+,;=:@/%]*\Z")


def _is_placeholder(value: str) -> bool:
    v = value.strip().lower()
    if v in _PLACEHOLDER_VALUES:
        return True
    if v.startswith(("<", "{", "${")) or v.endswith((">", "}")):
        # Unfilled template wrapping, one口径 in every layer:
        # <your-key>, {key}, {{key}}, ${KEY}, and the
        # half-wrapped spellings (leading {, trailing }/>) --
        # a brace INSIDE a real key is not a template.
        return True
    if "://" in v:
        # URL context: judge the HOST only, exactly the
        # scheduler/sentinel placeholder-host test below --
        # a path segment or a non-prefix "your-"/"example"
        # label spelling is not a placeholder host.
        try:
            host = urllib.parse.urlsplit(v).hostname or ""
        except ValueError:
            return True  # malformed URL: refuse
        host = host.rstrip(".")
        return not host or (
            "placeholder" in host or "replace-me" in host
            or host.startswith(("your-", "your_"))
            or host in _PLACEHOLDER_HOSTS
            or host.endswith(tuple("." + h
                                   for h in _PLACEHOLDER_HOSTS))
            or host.endswith(_PLACEHOLDER_TLDS))
    if any(word in v for word in _PLACEHOLDER_SUBSTRINGS):
        return True  # suffix-glued template: placeholder-123...
    if v.startswith(tuple(word + sep
                          for word in _PLACEHOLDER_VALUES
                          for sep in ("-", "_"))):
        return True  # todo-123... / xxx_123... (exact word + suffix)
    if v.startswith(("todo", "xxx")):
        return True  # todo123... / xxx123... (glued suffix)
    host = v.rstrip(".")
    # Host口径 identical to scheduler._is_placeholder_host /
    # the sentinel's _isPlaceholderHost: example.com/org/net
    # and subdomains, .example/.invalid/.test/.localhost,
    # placeholder/replace-me anywhere in the host, your-*
    # as a prefix.
    return bool(host) and (
        "placeholder" in host or "replace-me" in host
        or host.startswith(("your-", "your_"))
        or host in _PLACEHOLDER_HOSTS
        or host.endswith(tuple("." + h for h in _PLACEHOLDER_HOSTS))
        or host.endswith(_PLACEHOLDER_TLDS)
    )


def _valid_machine_id(machine_id: Any) -> str:
    if (not isinstance(machine_id, str) or not machine_id.strip()
            or machine_id != machine_id.strip() or len(machine_id) > 128
            or any(ord(c) < 33 or ord(c) == 127 for c in machine_id)
            or machine_id in (".", "..") or ".." in machine_id
            or "/" in machine_id or "\\" in machine_id
            or "%" in machine_id or "?" in machine_id
            or "#" in machine_id
            or _is_placeholder(machine_id)):
        raise PlatformUnknownError(f"invalid machine id {machine_id!r} (fail-closed)")
    return machine_id


def _retry_after_seconds(headers: Any) -> float:
    try:
        value = None
        if headers:
            value = headers.get("Retry-After")
            if value is None and hasattr(headers, "items"):
                for k2, v2 in headers.items():  # plain dicts may be lowercase
                    if str(k2).lower() == "retry-after":
                        value = v2; break
        if not value:
            return 0.0
        import math
        try:
            secs = float(value)
            if not math.isfinite(secs):  # "nan"/"inf" must not slip through
                return 0.0
            return min(max(secs, 0.0), 30.0)
        except (TypeError, ValueError):
            pass
        # HTTP-date form: "Wed, 21 Oct 2015 07:28:00 GMT"
        import datetime
        import email.utils
        when = email.utils.parsedate_to_datetime(str(value))
        if when is None:
            return 0.0
        if when.tzinfo is None:  # HTTP dates are GMT; never local time
            when = when.replace(tzinfo=datetime.timezone.utc)
        delta = when.timestamp() - time.time()
        if not math.isfinite(delta):
            return 0.0
        return min(max(delta, 0.0), 30.0)
    except Exception:
        return 0.0


class PlatformUnknownError(RuntimeError):
    """Platform state is unknown; the keeper must touch nothing."""


def _ip_literal_allowed(host: str) -> bool:
    """Global unicast / loopback / inert documentation IP
    literals only: private, CGNAT, link-local (cloud metadata
    169.254.169.254, fd00:ec2::254, 100.100.100.200), ULA,
    multicast, reserved and transition spellings (IPv4-mapped,
    NAT64, 6to4, Teredo -- embedded IPv4 another consumer may
    reinterpret) are refused, so a credential is never sent to
    a metadata/private literal.  DNS names are not resolved
    here; this closes the literal spelling only."""
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return True
    if ip.is_loopback:
        return True
    if isinstance(ip, ipaddress.IPv4Address):
        if ip in ipaddress.ip_network("192.0.2.0/24") or \
                ip in ipaddress.ip_network("198.51.100.0/24") or \
                ip in ipaddress.ip_network("203.0.113.0/24"):
            return True
        return bool(ip.is_global and not ip.is_multicast
                    and ip not in ipaddress.ip_network("192.88.99.0/24"))
    if ip in ipaddress.ip_network("2001:db8::/32"):
        return True
    if (ip.ipv4_mapped is not None or ip.sixtofour is not None
            or ip.teredo is not None
            or ip in ipaddress.ip_network("64:ff9b::/96")
            or ip in ipaddress.ip_network("64:ff9b:1::/48")
            or ip in ipaddress.ip_network("2001::/23")):
        return False
    return ip in ipaddress.ip_network("2000::/3") and bool(ip.is_global)


def _validate_base_url(base: str, *, allow_http_loopback: bool) -> str:
    """Validate https://host[:port][/path]; reject bad port/IPv6/host.

    Host/port口径 identical to scheduler._validate_https_url
    / the sentinel's _canonicalBaseUrl (the spelling is
    retained as given, never canonicalised): placeholder
    hosts refused here too (not only by the caller's
    _is_placeholder pre-check), strict ASCII DNS labels
    (1-63 chars, total <=253, one trailing root dot) or a
    strict dotted quad, numeric/hex-TLD reinterpretations
    (``999.1.1.1``, ``0177.0.0.1``, ``0x7f.1``, ``127.1``,
    ``2130706433``, ``a.b.c.123``, ``example.0x7f``)
    refused, bracketed IPv6 must parse and carry no zone id
    (``[fe80::1%25eth0]``), and the port is judged from the
    raw text -- empty (``https://host:/``), 0, non-numeric
    and out-of-range ports are all refused, never left to
    urlsplit's silent None.  At most 512 chars, same cap as
    load_config/the sentinel."""
    if len(base) > 512 or any(ord(c) < 33 or ord(c) > 126
                               for c in base):
        raise PlatformUnknownError(
            "base_url must be printable ASCII (punycode for "
            "IDN hosts) and at most 512 chars")
    match = re.match(r"([A-Za-z][A-Za-z0-9+.-]*)://", base)
    if match is None:
        raise PlatformUnknownError(
            "base_url must be https://host[/path] with no "
            "userinfo/query/fragment (fail-closed)")
    scheme = match.group(1).lower()
    authority, sep, rest = base[match.end():].partition("/")
    path = "/" + rest if sep else ""
    if not authority or "@" in authority or "?" in base \
            or "#" in base or "\\" in base:
        raise PlatformUnknownError(
            "base_url must be https://host[/path] with no "
            "userinfo/query/fragment (fail-closed)")
    port_text = None
    if authority.startswith("["):
        end = authority.find("]")
        if end == -1:
            raise PlatformUnknownError(
                "base_url has an invalid host (fail-closed)")
        host_raw, tail = authority[1:end], authority[end + 1:]
        if tail:
            if not tail.startswith(":"):
                raise PlatformUnknownError(
                    "base_url has an invalid host (fail-closed)")
            port_text = tail[1:]
        if "%" in host_raw:  # no IPv6 zone ids
            raise PlatformUnknownError(
                "base_url bracketed host must not carry a "
                "zone id (fail-closed)")
        try:
            host = ipaddress.IPv6Address(host_raw).compressed
        except ValueError as exc:
            raise PlatformUnknownError(
                "base_url bracketed host is not a valid IPv6 "
                "literal") from exc
    else:
        if "[" in authority or "]" in authority \
                or authority.count(":") > 1:
            raise PlatformUnknownError(
                "base_url has an invalid host (fail-closed)")
        host_raw, colon, port_part = authority.partition(":")
        if colon:
            port_text = port_part
        if "%" in host_raw:
            raise PlatformUnknownError(
                f"base_url host {host_raw!r} must not be "
                "percent-encoded (fail-closed)")
        host = host_raw[:-1] if host_raw.endswith(".") else host_raw
        labels = host.split(".")
        if not host or len(host) > 253 or any(
                not _HOST_LABEL_RE.fullmatch(label)
                for label in labels):
            raise PlatformUnknownError(
                f"base_url host {host_raw!r} is not a valid "
                "DNS name or IP")
        if _HEX_LAST_LABEL_RE.fullmatch(labels[-1]):
            raise PlatformUnknownError(
                f"base_url host {host_raw!r} is not a valid "
                "DNS name or IP")
        if _ASCII_DIGITS_RE.fullmatch(labels[-1]):
            # Numeric TLD: only a strict dotted quad may look
            # like this; anything else is reinterpreted as an
            # IPv4 address by some parser (inet_aton/WHATWG).
            if (len(labels) != 4
                    or not all(_ASCII_DIGITS_RE.fullmatch(label)
                               for label in labels)
                    or any((len(label) > 1
                            and label.startswith("0"))
                           or int(label) > 255
                           for label in labels)):
                raise PlatformUnknownError(
                    f"base_url host {host_raw!r} is not a "
                    "valid DNS name or IP")
        host = host.lower()
    if port_text is not None:
        if not port_text or not port_text.isascii() \
                or not port_text.isdigit():
            raise PlatformUnknownError(
                "base_url has a malformed port (fail-closed)")
        digits = port_text.lstrip("0") or "0"
        if len(digits) > 5 or not 1 <= int(digits) <= 65535:
            raise PlatformUnknownError(
                "base_url port must be within 1..65535 "
                "(fail-closed)")
    loopback = host in ("localhost", "127.0.0.1", "::1")
    scheme_ok = scheme == "https" or (
        scheme == "http" and loopback and allow_http_loopback)
    if not scheme_ok:
        raise PlatformUnknownError(
            "base_url must be https://host[/path] with no "
            "userinfo/query/fragment (fail-closed)")
    # Placeholder hosts, scheduler/sentinel口径 (see
    # _is_placeholder): the credential must never be sent to
    # one, however this function was reached.
    if ("placeholder" in host or "replace-me" in host
            or host.startswith(("your-", "your_"))
            or host in _PLACEHOLDER_HOSTS
            or host.endswith(tuple("." + h
                                   for h in _PLACEHOLDER_HOSTS))
            or host.endswith(_PLACEHOLDER_TLDS)):
        raise PlatformUnknownError(
            "base_url still contains a placeholder host")
    if not _ip_literal_allowed(host):
        raise PlatformUnknownError(
            "base_url IP literal is private/link-local/metadata/"
            "reserved (fail-closed)")
    # Path segments, same口径 as load_config / the sentinel
    # Worker / both entry forms: pchar charset only, an
    # empty ("//") segment -- trailing slashes stripped
    # first, so "/a//" is the "/a" prefix -- or a dot
    # segment is refused.  Split each segment on "%2f"/"%5c"
    # FIRST, then strip each piece's own ";params" (";" or
    # "%3b", whichever first) and "%2e"-normalise before
    # judging "."/"..": "/a/..;x", "/a/..%3bx", "/%2e%2e/b",
    # "/a%2f..", "/..%5cb" and "/a;b%2f.." are refused -- a
    # consumer decoding the separator before stripping
    # params/resolving reads the last as "/a;b/.." ->
    # "/a/..", so params in an earlier piece do not shield
    # a later piece.  Near misses stay legal and are
    # retained as spelled: "/;x", "/a/;..", "...;x",
    # "..a;x", "a%2fb", a bare "/%2f" (empty pieces), and a
    # dot inside its OWN piece's params ("/a;..%2fb",
    # "/a%2f;..").  Bad percent-encoding is refused like
    # the other forms.
    if path and (not _URL_PATH_RE.fullmatch(path)
                 or re.search(r"%(?![0-9A-Fa-f]{2})", path)):
        raise PlatformUnknownError(
            "base_url path must not contain \\, an empty "
            "segment or bad percent-encoding")
    stripped = path.rstrip("/")
    if "//" in stripped:
        raise PlatformUnknownError(
            "base_url path must not contain \\, an empty "
            "segment or bad percent-encoding")
    for segment in stripped.split("/"):
        for piece in re.split(r"%2[fF]|%5[cC]", segment):
            head = re.split(r";|%3[bB]", piece, maxsplit=1)[0]
            if head.lower().replace("%2e", ".") in (".", ".."):
                raise PlatformUnknownError(
                    "base_url path must not contain a dot "
                    "segment (.;params / %2e / %2f / %5c "
                    "spellings included)")
    return base


def _check_secret(value: str, what: str) -> str:
    """Secrets: printable ASCII, no whitespace, not a placeholder."""
    if (not value or _is_placeholder(value)
            or any(ord(c) < 33 or ord(c) > 126 for c in value)):
        raise PlatformUnknownError(
            f"{what} is blank, a placeholder, or contains "
            "whitespace/non-ASCII; refusing to run")
    return value


def _loads_json(body: str) -> Any:
    """Strict JSON: duplicate keys, big ints, non-finite floats,
    deep nesting and huge node counts are all unknown, never a
    crash or a silently-truncated value."""
    def _pairs(pairs):
        obj = {}
        for k, v in pairs:
            if k in obj:
                raise PlatformUnknownError(
                    "duplicate JSON key in response; state unknown")
            obj[k] = v
        return obj
    def _int(token):
        if len(token.lstrip("-")) > 19:
            raise PlatformUnknownError(
                "oversized integer in response; state unknown")
        return int(token)
    def _float(token):
        value = float(token)
        if not math.isfinite(value):
            raise PlatformUnknownError(
                "non-finite number in response; state unknown")
        return value
    def _const(token):
        raise PlatformUnknownError(
            f"non-standard JSON constant {token!r}; state unknown")
    try:
        parsed = json.loads(body, object_pairs_hook=_pairs,
                            parse_int=_int, parse_float=_float,
                            parse_constant=_const)
    except PlatformUnknownError:
        raise
    except (json.JSONDecodeError, ValueError, RecursionError) as exc:
        raise PlatformUnknownError(
            "malformed or too-deeply-nested JSON; state unknown") from exc
    # Iterative depth/node audit (recursion here would reintroduce
    # the crash the parser just survived).
    stack = [(parsed, 0)]
    nodes = 0
    while stack:
        node, depth = stack.pop()
        nodes += 1
        if depth > 64 or nodes > 100_000:
            raise PlatformUnknownError(
                "response JSON too deep/large; state unknown")
        if isinstance(node, dict):
            stack.extend((v, depth + 1) for v in node.values())
        elif isinstance(node, list):
            stack.extend((v, depth + 1) for v in node)
    return parsed


def _close_response_quietly(response: Any) -> None:
    """Best-effort socket shutdown so a watchdog-abandoned reader
    thread unblocks instead of lingering on a dripping peer."""
    try:
        sock = response.fp.raw._sock  # type: ignore[attr-defined]
        try:
            sock.shutdown(2)  # SHUT_RDWR
        except Exception:
            pass
        sock.close()
    except Exception:
        pass
    try:
        response.close()
    except Exception:
        pass


_WATCHDOG_THREADS: set = set()
_WATCHDOG_LOCK = threading.Lock()
_MAX_WATCHDOG_THREADS = 32


def _run_before_deadline(fn: Callable[[], Any], deadline: float,
                         what: str, on_timeout: Any = None) -> Any:
    """Run ``fn`` in a daemon watchdog thread under an ABSOLUTE
    deadline; raise unknown if it has not finished by then.

    A socket timeout alone cannot bound a slow-drip peer: response
    headers or a chunk-size line arriving one byte per (timeout-eps)
    resets the per-recv timeout forever, pinning the keeper past
    its logical-call deadline.  The watchdog frees the CALLER at
    the deadline; the abandoned daemon thread's result is
    discarded (for a mutating call the outcome is unknown, which
    is exactly what the caller is told -- never retried blind).
    ``on_timeout`` (e.g. closing the response socket) is invoked
    best-effort to unblock the abandoned thread.
    """
    holder: dict = {}

    def _run() -> None:
        try:
            holder["value"] = fn()
        except BaseException as exc:  # re-raised in the caller thread
            holder["error"] = exc

    thread = threading.Thread(target=_run, daemon=True,
                              name="adapter-deadline-watchdog")
    with _WATCHDOG_LOCK:
        _WATCHDOG_THREADS.difference_update(
            {t for t in _WATCHDOG_THREADS if not t.is_alive()})
        if len(_WATCHDOG_THREADS) >= _MAX_WATCHDOG_THREADS:
            raise PlatformUnknownError(
                f"{what}: too many abandoned watchdog threads "
                "(slow-drip/DNS); state unknown")
        _WATCHDOG_THREADS.add(thread)
    thread.start()
    thread.join(max(0.0, deadline - time.monotonic()))
    if thread.is_alive() or time.monotonic() > deadline:
        if on_timeout is not None:
            try:
                on_timeout()
            except Exception:
                pass
        raise PlatformUnknownError(
            f"{what} exceeded absolute deadline (slow drip?); "
            "state unknown")
    if "error" in holder:
        raise holder["error"]
    return holder.get("value")



def _open_before_deadline(opener: Any, request: Any, timeout: float,
                          deadline: float, what: str) -> Any:
    """Opener call (connect/TLS/request/response HEADERS) under the
    same absolute deadline: slow-drip headers reset the socket
    timeout per recv and would otherwise pin the keeper unbounded.
    A response arriving after the deadline is closed and reported
    unknown, never used."""
    def _open() -> Any:
        response = opener(request, timeout=timeout)
        if time.monotonic() > deadline:
            _close_response_quietly(response)
            raise PlatformUnknownError(
                f"{what} exceeded absolute deadline (slow drip?); "
                "state unknown")
        return response
    return _run_before_deadline(_open, deadline, what)

def _read_capped(response: Any, cap: int, deadline: float) -> bytes:
    """Chunked read under ONE absolute deadline, watchdog-enforced.

    Checking the deadline between chunks is not enough: a single
    blocking read can drip a chunk-size line / trailer byte by
    byte inside http.client, each recv resetting the socket
    timeout.  The whole loop therefore runs under
    :func:`_run_before_deadline`; on expiry the socket is shut
    down and the caller gets unknown at the deadline, not whenever
    the peer feels like finishing.
    """
    return _run_before_deadline(
        lambda: _read_capped_inner(response, cap, deadline), deadline,
        "response read",
        on_timeout=lambda: _close_response_quietly(response))


def _read_capped_inner(response: Any, cap: int, deadline: float) -> bytes:
    chunks = []
    total = 0
    read1 = getattr(response, "read1", None)
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise PlatformUnknownError(
                "response read exceeded deadline (slow drip?); "
                "state unknown")
        # Best effort: shrink the socket timeout to the remaining
        # budget so a single blocking read cannot overrun either.
        try:
            sock = response.fp.raw._sock  # type: ignore[attr-defined]
            sock.settimeout(max(remaining, 0.001))
        except Exception:
            pass
        chunk = read1(65_536) if callable(read1) else response.read(65_536)
        if chunk is None:
            raise PlatformUnknownError("response read returned None; state unknown")
        if isinstance(chunk, str):
            chunk = chunk.encode("utf-8", "replace")
        if len(chunk) > 65_536:
            raise PlatformUnknownError(
                "response read returned an oversized chunk; "
                "state unknown")
        if not chunk:
            break
        total += len(chunk)
        if total > cap:
            raise PlatformUnknownError("response too large; state unknown")
        chunks.append(chunk)
    if time.monotonic() > deadline:
        raise PlatformUnknownError(
            "response read exceeded deadline (slow drip?); state unknown")
    return b"".join(chunks)


def _header_values(headers: Any, name: str) -> list:
    if headers is None:
        return []
    get_all = getattr(headers, "get_all", None)
    if callable(get_all):
        return [str(v) for v in (get_all(name) or [])]
    if hasattr(headers, "items"):
        return [str(v) for k, v in headers.items()
                if str(k).lower() == name.lower()]
    if hasattr(headers, "get"):
        value = headers.get(name)
        return [str(value)] if value is not None else []
    return []


def _decode_body(raw: bytes, headers: Any, cap: int) -> bytes:
    """Undo Content-Encoding under a hard OUTPUT cap.

    We request identity, but an unsolicited gzip/deflate body
    from a healthy provider must not read as permanently
    unknown; a zip bomb, truncated stream, trailing garbage
    or unknown coding is unknown, never partially decoded.
    Declared Content-Length is cross-checked: conflicting
    duplicates, a declaration over the cap, or a short body
    are all unknown (a lying length must not smuggle a
    truncated state past the JSON audit)."""
    declared = []
    for value in _header_values(headers, "Content-Length"):
        for part in value.split(","):
            part = part.strip()
            if not part.isascii() or not part.isdigit():
                raise PlatformUnknownError(
                    "malformed Content-Length; state unknown")
            declared.append(int(part))
    if len(set(declared)) > 1:
        raise PlatformUnknownError(
            "conflicting Content-Length; state unknown")
    if declared and declared[0] != len(raw):
        raise PlatformUnknownError(
            "Content-Length does not match body; state unknown")
    if declared and declared[0] > cap:
        raise PlatformUnknownError("response too large; state unknown")
    tokens = []
    for value in _header_values(headers, "Content-Encoding"):
        tokens.extend(t.strip().lower() for t in value.split(",")
                      if t.strip())
    body = raw
    for token in reversed(tokens):
        if token == "identity":
            continue
        if token in ("gzip", "x-gzip"):
            wbits = 31
        elif token == "deflate":
            wbits = 15
        else:
            raise PlatformUnknownError(
                f"unsupported content-encoding {token!r}; "
                "state unknown")
        obj = zlib.decompressobj(wbits)
        try:
            body = obj.decompress(body, cap + 1)
        except zlib.error as exc:
            raise PlatformUnknownError(
                "corrupt compressed body; state unknown") from exc
        if len(body) > cap or obj.unconsumed_tail:
            raise PlatformUnknownError(
                "decompressed response too large; state unknown")
        if not obj.eof or obj.unused_data:
            raise PlatformUnknownError(
                "truncated/trailing compressed body; state unknown")
    if len(body) > cap:
        raise PlatformUnknownError("response too large; state unknown")
    return body


def _backoff_wait(attempt: int, retry_after: float) -> float:
    """Exponential backoff + jitter (429 thundering herd), never
    shorter than a server-provided Retry-After."""
    base = 2.0 ** (attempt - 1)
    jittered = base + random.uniform(0, min(1.0, base * 0.5))
    return min(max(jittered, retry_after), 30.0)


def _is_false_like(value: Any) -> bool:
    return (value is False or value is None
            or (isinstance(value, (int, float))
                and not isinstance(value, bool) and value == 0)
            or (isinstance(value, str)
                and value.strip().lower() in ("false", "0")))


def _check_ok_payload(payload: Any) -> None:
    """A 2xx body saying ok:false / success:"False" ANYWHERE --
    nested wrapper, list element, any depth -- is a failure the
    provider reported in-band; never treat it as applied.
    Iterative scan (payload depth/node count already capped by
    _loads_json; the cap here also covers direct callers)."""
    if payload is False or (isinstance(payload, str)
                             and _is_false_like(payload)):
        raise PlatformUnknownError(
            "provider returned false on 2xx; state unknown")
    stack = [payload]
    nodes = 0
    while stack:
        node = stack.pop()
        nodes += 1
        if nodes > 100_000:
            raise PlatformUnknownError(
                "response payload too large to audit; state unknown")
        if isinstance(node, dict):
            for key, value in node.items():
                if key in ("ok", "success") and _is_false_like(value):
                    raise PlatformUnknownError(
                        f"provider returned {key}=false on 2xx; "
                        "state unknown")
                stack.append(value)
        elif isinstance(node, (list, tuple)):
            stack.extend(node)


_WRAPPER_KEYS = ("machine", "data", "result")


def _wrapper_layers(payload: Any) -> list:
    """Root plus EVERY dict reachable through machine/data/result
    wrappers -- all branches, any depth, list-of-dicts included.

    Checking only the first wrapper (the old behaviour) lets a
    second wrapper contradict it unseen: {"status":"running",
    "data":{"status":"down"}} or {"data":{...},"result":{...}}
    disagreeing must be unknown, never first-one-wins.  A wrapper
    key holding a scalar is malformed evidence: unknown."""
    if not isinstance(payload, dict):
        raise PlatformUnknownError("unexpected payload shape; state unknown")
    layers = []
    seen = set()
    stack = [payload]
    while stack:
        node = stack.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        if len(seen) > 10_000:
            raise PlatformUnknownError(
                "too many wrapper layers; state unknown")
        layers.append(node)
        for key in _WRAPPER_KEYS:
            if key not in node or node[key] is None:
                continue
            value = node[key]
            if isinstance(value, dict):
                stack.append(value)
            elif isinstance(value, list):
                for item in value:
                    if not isinstance(item, dict):
                        raise PlatformUnknownError(
                            f"wrapper {key!r} list holds a non-object; "
                            "state unknown")
                    stack.append(item)
            else:
                raise PlatformUnknownError(
                    f"wrapper {key!r} is not an object; state unknown")
    return layers

def _check_id_fields(node: Any, machine_id: str) -> None:
    """Any id field present must be a string naming THIS machine;
    nested/non-string ids are unknown, not ignored."""
    if not isinstance(node, dict):
        return
    for id_field in ("id", "machine_id", "machineId"):
        if id_field in node and node[id_field] is not None:
            named = node[id_field]
            if not isinstance(named, str) or not named or named != machine_id:
                raise PlatformUnknownError(
                    f"payload id {named!r} is not {machine_id!r}; state unknown")

def _require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise PlatformUnknownError(
            f"{name} is not set; refusing to guess (fail-closed)"
        )
    if _is_placeholder(value):
        raise PlatformUnknownError(
            f"{name} still contains a placeholder value; refusing to run"
        )
    return value


def machine_ids_from_env() -> list[str]:
    """Machine ids from INSTABOX_MACHINE_IDS (comma-separated)."""
    raw = _require_env("INSTABOX_MACHINE_IDS")
    ids = [_valid_machine_id(part.strip()) for part in raw.split(",") if part.strip()]
    if len(ids) < 2:
        raise PlatformUnknownError(
            "INSTABOX_MACHINE_IDS must list at least 2 machines"
        )
    if len(set(ids)) != len(ids):
        raise PlatformUnknownError("INSTABOX_MACHINE_IDS contains duplicates")
    return ids


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        raise PlatformUnknownError("redirect refused (fail-closed)")


class InstaBoxAdapter:
    """Implements the ``PlatformClient`` protocol for an InstaBox-shaped API.

    Generalised endpoint shape (verify against current provider docs):

        GET  {base}/v1/machines/{id}            -> {"status": "...", ...}
        POST {base}/v1/machines/{id}/resume
        POST {base}/v1/machines/{id}/suspend
        POST {base}/v1/machines/{id}/start

    Auth header: ``X-API-Key: <key>`` (verify; some providers use
    ``Authorization: Bearer <key>`` instead).
    """

    def __init__(
        self,
        *,
        api_base: Optional[str] = None,
        api_key: Optional[str] = None,
        timeout_seconds: Optional[float] = None,
        max_attempts: Optional[int] = None,
        opener: Optional[Callable[..., Any]] = None,
        sleep: Callable[[float], None] = time.sleep,
        allowed_machine_ids: Optional[Any] = None,
    ) -> None:
        # Explicit arguments win (tests); otherwise environment only.
        # Explicit "" is a config error, not "use the env instead".
        raw_base = (api_base if api_base is not None
                    else _require_env("INSTABOX_API_BASE"))
        if not isinstance(raw_base, str) or not raw_base.strip():
            raise PlatformUnknownError("api_base is blank (fail-closed)")
        self._base = raw_base.strip().rstrip("/")
        if _is_placeholder(self._base):
            raise PlatformUnknownError("api_base still contains a placeholder")
        self._base = _validate_base_url(self._base, allow_http_loopback=False)
        raw_key = (api_key if api_key is not None
                   else _require_env("INSTABOX_API_KEY"))
        if not isinstance(raw_key, str):
            raise PlatformUnknownError("api_key must be a string (fail-closed)")
        self._api_key = _check_secret(raw_key.strip(), "api_key")
        timeout = timeout_seconds
        if timeout is None:
            try:
                timeout = float(os.environ.get("INSTABOX_TIMEOUT_SECONDS", "10"))
            except ValueError as exc:
                raise PlatformUnknownError("INSTABOX_TIMEOUT_SECONDS is not a number") from exc
        # Clamp to [1, 30] (documented cap), overflow-safely:
        # math.isfinite(10**400) / float(10**400) raise
        # OverflowError, so judge by comparison first -- a
        # huge int/float clamps to the cap exactly like 31
        # does, while nan/inf (env "nan"/"1e400") still fail
        # closed instead of clamping into a real timeout.
        if (isinstance(timeout, bool)
                or not isinstance(timeout, (int, float))
                or timeout != timeout
                or timeout in (math.inf, -math.inf)):
            raise PlatformUnknownError("timeout must be a finite number (fail-closed)")
        self._timeout = (1.0 if timeout < 1.0
                         else 30.0 if timeout > 30.0
                         else float(timeout))
        attempts = max_attempts
        if attempts is None:
            try:
                attempts = int(os.environ.get("INSTABOX_MAX_ATTEMPTS", "3"))
            except ValueError as exc:
                raise PlatformUnknownError("INSTABOX_MAX_ATTEMPTS is not an integer") from exc
        if isinstance(attempts, bool) or not isinstance(attempts, int):
            raise PlatformUnknownError("max_attempts must be an integer (fail-closed)")
        # Hard cap: a keeper tick must never spin retrying while the
        # duty machine burns its run cap.
        self._max_attempts = min(max(attempts, 1), 3)
        self._opener = opener or urllib.request.build_opener(
            _NoRedirect(), urllib.request.ProxyHandler({})).open  # no env proxy
        self._sleep = sleep
        # Optional allowlist binding this client to its own account's
        # machines.  MultiAccountAdapter always sets it, so even a
        # direct call on the wrong account's client is rejected before
        # any network traffic -- a machine id is never presented to a
        # key that does not own it.  Type-strict: a bare string would
        # iterate into single-character "ids", ints would be coerced.
        if allowed_machine_ids is None:
            self._allowed: Optional[frozenset] = None
        else:
            if (isinstance(allowed_machine_ids, (str, bytes))
                    or not isinstance(allowed_machine_ids,
                                      (list, tuple, set, frozenset))):
                raise PlatformUnknownError(
                    "allowed_machine_ids must be a list of machine ids")
            ids = [_valid_machine_id(mid) for mid in allowed_machine_ids]
            if not ids or len(set(ids)) != len(ids):
                raise PlatformUnknownError(
                    "allowed_machine_ids is empty or has duplicates "
                    "(fail-closed)")
            self._allowed = frozenset(ids)

    def _check_allowed(self, machine_id: str) -> None:
        _valid_machine_id(machine_id)
        if self._allowed is not None and machine_id not in self._allowed:
            raise PlatformUnknownError(
                f"machine {machine_id!r} does not belong to this account; "
                "refusing cross-account call (fail-closed)"
            )

    # -- transport -----------------------------------------------------

    def _call(
        self,
        method: str,
        path: str,
        *,
        idempotency_key: Optional[str] = None,
    ) -> Any:
        """One logical API call with bounded retries; raises on unknown."""
        url = self._base + path
        last_error: Optional[Exception] = None
        retry_after = 0.0
        # One logical call gets ONE deadline budget: worst case
        # (3 attempts x 30s timeout + backoffs) must not blow
        # through a handover window while the keeper waits.
        deadline = time.monotonic() + min(self._timeout * 2 + 10.0, 45.0)
        for attempt in range(self._max_attempts):
            if attempt:
                wait = _backoff_wait(attempt, retry_after)
                if time.monotonic() + wait >= deadline:
                    break
                self._sleep(wait)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            retry_after = 0.0  # never carry a stale Retry-After across attempts
            request = urllib.request.Request(
                url,
                data=b"{}" if method == "POST" else None,
                method=method,
            )
            request.add_header("X-API-Key", self._api_key)
            request.add_header("Accept", "application/json")
            request.add_header("Accept-Encoding", "identity")
            if method == "POST":
                request.add_header("Content-Type", "application/json")
                if idempotency_key:
                    request.add_header("Idempotency-Key", idempotency_key)
            try:
                with _open_before_deadline(
                        self._opener, request,
                        min(self._timeout, remaining), deadline,
                        f"{method} {path} response headers") as response:
                    status = getattr(response, "status", None)
                    if isinstance(status, bool) or not isinstance(status, int):
                        raise PlatformUnknownError(
                            "response has no integer status; state unknown")
                    retry_after = _retry_after_seconds(getattr(response, 'headers', None))
                    raw = _read_capped(response, 1_000_000, deadline)
                    body = _decode_body(
                        raw, getattr(response, "headers", None),
                        1_000_000).decode("utf-8", "replace")
            except urllib.error.HTTPError as exc:
                status = exc.code
                retry_after = _retry_after_seconds(getattr(exc, 'headers', None))
                # Drain bounded + close; never log/echo the body
                # (it may contain account details) -- status only.
                try:
                    if exc.fp:
                        _read_capped(exc, 65_536,
                                     min(deadline, time.monotonic() + 2.0))
                except Exception:
                    pass
                finally:
                    try:
                        exc.close()
                    except Exception:
                        pass
                body = ""
                if status == 429 or status >= 500:
                    last_error = PlatformUnknownError(
                        f"{method} {path} -> HTTP {status} (transient)"
                    )
                    continue
                # 4xx (incl. 409 conflict): state is not what we assumed.
                # Raise immediately; never retry blind, never guess.
                raise PlatformUnknownError(
                    f"{method} {path} -> HTTP {status}; treating state as unknown"
                ) from exc
            except PlatformUnknownError:
                raise  # e.g. redirect refused: fail closed, no retry
            except (urllib.error.URLError, TimeoutError, OSError,
                    http.client.HTTPException, ConnectionError) as exc:
                last_error = PlatformUnknownError(
                    f"{method} {path} transport error: {exc.__class__.__name__}"
                )
                continue
            if status == 429 or status >= 500:
                last_error = PlatformUnknownError(
                    f"{method} {path} -> HTTP {status} (transient)"
                )
                continue
            if status == 202:
                # Accepted != applied; unknown, never assume success.
                raise PlatformUnknownError(
                    f"{method} {path} -> HTTP 202 (async, unconfirmed); "
                    "state unknown")
            if not 200 <= status < 300:
                raise PlatformUnknownError(
                    f"{method} {path} -> HTTP {status}; treating state as unknown"
                )
            if not body.strip():
                return None
            payload = _loads_json(body)
            _check_ok_payload(payload)
            return payload
        raise PlatformUnknownError(
            f"{method} {path} failed after {self._max_attempts} attempts; "
            "state unknown, touching nothing"
        ) from last_error

    # -- PlatformClient interface --------------------------------------

    def get_state(self, machine_id: str) -> str:
        """Return running / suspended / cooldown / down, or raise."""
        self._check_allowed(machine_id)
        quoted = urllib.parse.quote(machine_id, safe="")
        payload = self._call("GET", f"/v1/machines/{quoted}")
        return self._extract_state(payload, machine_id)

    @staticmethod
    def _extract_state(payload: Any, machine_id: str) -> str:
        # Accept a bare object, or machine/data/result wrappers --
        # ALL branches at any depth (list-of-dicts included).
        # Checking only the first wrapper let a second one
        # contradict it unseen; disagreement below is unknown.
        if not isinstance(payload, dict):
            raise PlatformUnknownError(
                f"unexpected payload shape for {machine_id}; state unknown"
            )
        layers = _wrapper_layers(payload)
        # Ids at every wrapper layer must be strings naming THIS
        # machine (nested/non-string ids are unknown, not ignored).
        for layer in layers:
            _check_id_fields(layer, machine_id)
        # ALL status-ish fields present (outer + inner, status /
        # state / phase) must agree after alias mapping.  Picking
        # the first and ignoring a contradictory second field is
        # how a cooling machine gets read as running.
        mapped = set()
        raw_seen = False
        for layer in layers:
            for field in ("status", "state", "phase"):
                if field not in layer or layer[field] is None:
                    continue
                value = layer[field]
                if not isinstance(value, str) or not value.strip():
                    raise PlatformUnknownError(
                        f"non-string {field} for {machine_id}; state unknown")
                raw = value.strip().lower()
                if raw not in _STATE_ALIASES:
                    raise PlatformUnknownError(
                        f"unrecognised status {raw!r} for {machine_id}; "
                        "state unknown")
                raw_seen = True
                mapped.add(_STATE_ALIASES[raw])
        if not raw_seen:
            raise PlatformUnknownError(
                f"no status field for {machine_id}; state unknown")
        if len(mapped) > 1:
            raise PlatformUnknownError(
                f"contradictory status fields {sorted(mapped)} for "
                f"{machine_id}; state unknown")
        state = mapped.pop()
        # Cooldown-until: epoch seconds, epoch milliseconds, or
        # ISO-8601 -- mixing them up silently misreads cooldown by
        # 1000x, so the magnitude must land in a plausible window
        # around now; outside it the value is unknown, not a guess.
        cooldown_ts = None
        for layer in layers:
            for field in ("cooldown_until", "cooldownUntil"):
                value = layer.get(field)
                if value is None:
                    continue
                if isinstance(value, bool):
                    raise PlatformUnknownError(
                        f"invalid {field} type for {machine_id}; state unknown")
                if isinstance(value, (int, float)):
                    if not math.isfinite(value):
                        raise PlatformUnknownError(
                            f"non-finite {field} for {machine_id}; state unknown")
                    ts = value / 1000.0 if value > 1e11 else float(value)
                elif isinstance(value, str):
                    if not value.strip():
                        continue
                    import datetime
                    try:
                        dt = datetime.datetime.fromisoformat(
                            value.strip().replace("Z", "+00:00"))
                    except ValueError:
                        raise PlatformUnknownError(
                            f"unparseable {field} for {machine_id}; state unknown")
                    if dt.tzinfo is None:
                        # Naive ISO would be read as host-local time;
                        # guessing the zone misreads cooldown by hours.
                        raise PlatformUnknownError(
                            f"timezone-naive {field} for {machine_id}; state unknown")
                    ts = dt.timestamp()
                else:
                    raise PlatformUnknownError(
                        f"unexpected {field} type for {machine_id}; state unknown")
                now = time.time()
                if not (now - 366 * 86400 <= ts <= now + 31 * 86400):
                    raise PlatformUnknownError(
                        f"{field} magnitude implausible for {machine_id} "
                        "(unit mix-up?); state unknown")
                if cooldown_ts is not None and abs(ts - cooldown_ts) > 1.0:
                    raise PlatformUnknownError(
                        f"contradictory cooldown fields for {machine_id}; "
                        "state unknown")
                cooldown_ts = ts
        # desiredState=suspended with a non-running state word means
        # manually suspended (reference platform shape) -- but it
        # must never downgrade cooldown or down: keeper would try
        # to resume a cooling/gone machine or skip emergency cover.
        desired = None
        for layer in layers:
            for field in ("desiredState", "desired_state"):
                if field in layer and layer[field] is not None:
                    if not isinstance(layer[field], str):
                        raise PlatformUnknownError(
                            f"non-string {field} for {machine_id}; state unknown")
                    value = layer[field].strip().lower()
                    if desired is not None and value != desired:
                        raise PlatformUnknownError(
                            f"contradictory desiredState for {machine_id}; "
                            "state unknown")
                    desired = value
        if state == "down":
            return "down"
        if cooldown_ts is not None and cooldown_ts > time.time():
            return "cooldown"
        if state == "suspended" or (
                state not in ("running", "cooldown")
                and desired == "suspended"):
            return "suspended"
        return state

    def _action(self, machine_id: str, action: str) -> None:
        self._check_allowed(machine_id)
        quoted = urllib.parse.quote(machine_id, safe="")
        # One key per logical action, reused across bounded retries.
        self._call(
            "POST",
            f"/v1/machines/{quoted}/{action}",
            idempotency_key=uuid.uuid4().hex,
        )

    def resume(self, machine_id: str) -> None:
        self._action(machine_id, "resume")

    def suspend(self, machine_id: str) -> None:
        self._action(machine_id, "suspend")

    def start(self, machine_id: str) -> None:
        self._action(machine_id, "start")


_ACCOUNT_ENV_RE = re.compile(
    r"^ACCOUNT_([A-Z0-9]+)_(API_KEY|API_BASE|MACHINE_ID|MACHINE_IDS)$"
)
# The ACCOUNT_<LABEL>_ prefix is reserved for this adapter, but only
# variables that look like adapter config fail closed: a typo like
# ACCOUNT_C_KEY (or a lowercase label) must not silently drop an
# account, while unrelated ACCOUNT_ID / ACCOUNT_NAME variables from
# other programs are ignored.
_ACCOUNT_LIKE_RE = re.compile(r"^ACCOUNT_([A-Za-z0-9]+)_(.+)$")
_KNOWN_SUFFIXES = ("API_KEY", "API_BASE", "MACHINE_ID", "MACHINE_IDS")


def _account_labels_from_env() -> set[str]:
    labels: set[str] = set()
    for name in os.environ:
        match = _ACCOUNT_ENV_RE.match(name)
        if match:
            labels.add(match.group(1))
            continue
        like = _ACCOUNT_LIKE_RE.match(name)
        if not like:
            continue
        label, suffix = like.group(1), like.group(2)
        if suffix in _KNOWN_SUFFIXES:
            raise PlatformUnknownError(
                f"account label in {name!r} must be uppercase [A-Z0-9]+ "
                "(fail-closed)")
        if any(k in suffix for k in ("KEY", "MACHINE", "MACHIN", "BASE",
                                      "TOKEN", "API", "URL", "ID")):
            raise PlatformUnknownError(
                f"unrecognised account environment variable {name!r}; "
                "expected ACCOUNT_<LABEL>_API_KEY / _MACHINE_ID / "
                "_MACHINE_IDS / _API_BASE (fail-closed)")
        # else: unrelated ACCOUNT_* variable, ignore.
    return labels


class MultiAccountAdapter:
    """One :class:`InstaBoxAdapter` per provider account, routed by an
    explicit machine -> account mapping.

    Same interface as the single-account adapter, so the keeper does
    not care which shape it is holding.  Routing rules (fail-closed):

    * A machine id missing from the mapping raises immediately.  The
      adapter never probes other accounts to find out who owns it.
    * :meth:`get_state_for_account` (and the per-account clients'
      own allowlists) reject a machine presented to the wrong account
      before any network call.
    * :meth:`get_all_states` isolates failures per account: a dead
      API, wrong key (401/403) or rate limit (429) on account A
      yields ``"unknown"`` for A's machines only; B and C still
      report.  ``"unknown"`` is NOT a keeper state -- treat it as
      ``api_ok=False`` for that machine and touch nothing.
    """

    def __init__(
        self,
        accounts: dict[str, InstaBoxAdapter],
        machine_to_account: dict[str, str],
    ) -> None:
        if not accounts:
            raise PlatformUnknownError("no accounts configured (fail-closed)")
        if len(machine_to_account) < 2:
            raise PlatformUnknownError(
                "at least 2 machines must be mapped (fail-closed)"
            )
        if not isinstance(accounts, dict) or not isinstance(machine_to_account, dict):
            raise PlatformUnknownError(
                "accounts/machine_to_account must be dicts (fail-closed)")
        for label, client in accounts.items():
            if not isinstance(label, str) or not isinstance(client, InstaBoxAdapter):
                raise PlatformUnknownError(
                    "accounts must map string labels to InstaBoxAdapter clients")
        for machine_id, label in machine_to_account.items():
            _valid_machine_id(machine_id)
            if not isinstance(label, str) or label not in accounts:
                raise PlatformUnknownError(
                    f"machine {machine_id!r} maps to unconfigured "
                    f"account {label!r} (fail-closed)"
                )
        unmapped = set(accounts) - set(machine_to_account.values())
        if unmapped:
            raise PlatformUnknownError(
                f"accounts with no machines mapped: {sorted(unmapped)} "
                "(partial config; fail-closed)"
            )
        self._accounts = dict(accounts)
        self._machine_to_account = dict(machine_to_account)

    # -- introspection ---------------------------------------------------

    @property
    def machine_ids(self) -> list[str]:
        return sorted(self._machine_to_account)

    def account_of(self, machine_id: str) -> str:
        try:
            return self._machine_to_account[machine_id]
        except KeyError:
            raise PlatformUnknownError(
                f"machine {machine_id!r} is not in the machine->account "
                "mapping; refusing to guess its owner (fail-closed)"
            ) from None

    def _client_for(self, machine_id: str) -> InstaBoxAdapter:
        return self._accounts[self.account_of(machine_id)]

    # -- PlatformClient interface ----------------------------------------

    def get_state(self, machine_id: str) -> str:
        return self._client_for(machine_id).get_state(machine_id)

    def get_state_for_account(self, account_label: str, machine_id: str) -> str:
        """Explicit-account variant: cross-account ids are rejected."""
        owner = self.account_of(machine_id)
        if owner != account_label:
            raise PlatformUnknownError(
                f"machine {machine_id!r} belongs to account {owner!r}, "
                f"not {account_label!r}; refusing cross-account call"
            )
        return self._accounts[owner].get_state(machine_id)

    def get_all_states(self) -> dict[str, str]:
        """Per-machine states with per-account failure isolation.

        Values are keeper states, or ``"unknown"`` for machines whose
        account API failed (outage / wrong key / rate limit).  One
        account's failure never masks or blocks the others.
        """
        # Parallel per machine: serial calls stack each account's
        # deadline budget and can blow the keeper tick window.
        def _one(mid: str) -> str:
            try:
                return self.get_state(mid)
            except Exception:
                return "unknown"  # isolate; BaseException not caught
        ids = self.machine_ids
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(8, len(ids))) as pool:
            return dict(zip(ids, pool.map(_one, ids)))

    def resume(self, machine_id: str) -> None:
        self._client_for(machine_id).resume(machine_id)

    def suspend(self, machine_id: str) -> None:
        self._client_for(machine_id).suspend(machine_id)

    def start(self, machine_id: str) -> None:
        self._client_for(machine_id).start(machine_id)

    # -- construction ------------------------------------------------------

    @classmethod
    def from_env(
        cls,
        *,
        opener_factory: Optional[Callable[[str], Callable[..., Any]]] = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> "MultiAccountAdapter":
        """Build from ACCOUNT_<LABEL>_API_KEY / _MACHINE_ID(S) env vars.

        ``opener_factory(label)`` may supply a per-account opener
        (tests); production leaves it None.  Partial config -- a label
        with a key but no machine, a machine but no key, the same
        machine under two accounts -- raises instead of guessing.
        """
        labels = _account_labels_from_env()
        if not labels:
            raise PlatformUnknownError(
                "no ACCOUNT_<LABEL>_API_KEY / _MACHINE_ID variables set"
            )
        shared_base = os.environ.get("INSTABOX_API_BASE", "").strip() or None
        accounts: dict[str, InstaBoxAdapter] = {}
        machine_to_account: dict[str, str] = {}
        for label in sorted(labels):
            api_key = _require_env(f"ACCOUNT_{label}_API_KEY")
            machine_ids: list[str] = []
            single = os.environ.get(f"ACCOUNT_{label}_MACHINE_ID", "").strip()
            if single:
                machine_ids.append(_require_env(f"ACCOUNT_{label}_MACHINE_ID"))
            plural = os.environ.get(f"ACCOUNT_{label}_MACHINE_IDS", "").strip()
            if plural:
                machine_ids.extend(
                    part.strip()
                    for part in _require_env(f"ACCOUNT_{label}_MACHINE_IDS").split(",")
                    if part.strip()
                )
            if not machine_ids:
                raise PlatformUnknownError(
                    f"ACCOUNT_{label}_MACHINE_ID is not set; partial "
                    "account config (fail-closed)"
                )
            for machine_id in machine_ids:
                if machine_id in machine_to_account:
                    raise PlatformUnknownError(
                        f"machine {machine_id!r} is configured under both "
                        f"{machine_to_account[machine_id]!r} and {label!r}; "
                        "ambiguous ownership (fail-closed)"
                    )
                machine_to_account[machine_id] = label
            per_account_base = os.environ.get(
                f"ACCOUNT_{label}_API_BASE", ""
            ).strip()
            if per_account_base:
                api_base: Optional[str] = _require_env(f"ACCOUNT_{label}_API_BASE")
            elif shared_base:
                api_base = _require_env("INSTABOX_API_BASE")
            else:
                api_base = None  # constructor raises, fail-closed
            accounts[label] = InstaBoxAdapter(
                api_base=api_base,
                api_key=api_key,
                opener=opener_factory(label) if opener_factory else None,
                sleep=sleep,
                allowed_machine_ids=machine_ids,
            )
        return cls(accounts, machine_to_account)


def adapter_from_env() -> Any:
    """Multi-account if any ACCOUNT_* var is set, else legacy single.

    Both shapes expose get_state/resume/suspend/start.  The legacy
    single-account client is bound to INSTABOX_MACHINE_IDS as an
    allowlist when that variable is present.
    """
    if _account_labels_from_env():
        return MultiAccountAdapter.from_env()
    allowed = None
    if os.environ.get("INSTABOX_MACHINE_IDS", "").strip():
        allowed = machine_ids_from_env()
    return InstaBoxAdapter(allowed_machine_ids=allowed)


if __name__ == "__main__":  # pragma: no cover - manual smoke check
    # Read-only smoke check: prints each configured machine's state.
    # It never resumes/suspends anything.  This is step 1 of the
    # real-API verification in the README: get_state only, compare
    # against the provider console, then shadow-run before enabling
    # any write operation.
    adapter = adapter_from_env()
    if isinstance(adapter, MultiAccountAdapter):
        for mid, state in adapter.get_all_states().items():
            print(mid, f"(account {adapter.account_of(mid)})", state)
    else:
        for mid in machine_ids_from_env():
            try:
                print(mid, adapter.get_state(mid))
            except PlatformUnknownError as exc:
                print(mid, "UNKNOWN:", exc)
