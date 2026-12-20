"""Config-driven generic HTTP platform adapter (stdlib only).

Implements the keeper's ``PlatformClient`` interface
(``get_state`` / ``resume`` / ``suspend`` / ``start``) for any
provider whose machine control is a plain HTTP(S) JSON API, so a new
platform is a config change, not new code.  Compare
``instabox_adapter.py``, which hard-codes one provider's shape.

Configuration is one dict -- e.g. the ``platform`` section of
``config.json`` -- passed to :meth:`GenericHttpAdapter.from_config`.
The API key itself is NEVER in the dict: the dict only names the
environment variable that holds it.

    {
      "base_url": "https://api.your-provider.example",  # placeholder:
                                                        # replace it
      "api_key_env": "PROVIDER_API_KEY",   # secret lives in env only
      "auth_header": "Authorization",      # or e.g. "X-API-Key"
      "auth_prefix": "Bearer ",            # "" for a bare key header
      "paths": {                           # {machine_id} is required
        "get_state": "/v1/machines/{machine_id}",
        "resume":    "/v1/machines/{machine_id}/resume",
        "suspend":   "/v1/machines/{machine_id}/suspend",
        "start":     "/v1/machines/{machine_id}/start"
      },
      "methods": {                         # optional; shown = default
        "get_state": "GET", "resume": "POST",
        "suspend": "POST", "start": "POST"
      },
      "state_field": "status",             # dotted path ok: "data.status"
      "state_map": {                       # provider word -> keeper state
        "running": "running", "paused": "suspended",
        "cooling_down": "cooldown", "terminated": "down"
      },
      "timeout": 10,                       # seconds, (0, 30]
      "max_attempts": 3,                   # bounded retries, 1..3
      "max_response_bytes": 1000000,       # response size cap
      "allowed_machine_ids": ["machine-a", "machine-b"]   # optional
    }

Optional keys: ``headers`` (extra static, non-secret headers such as
an API-version pin), ``bodies`` (per-action JSON body template;
``{machine_id}`` inside string values is substituted),
``idempotency_header`` (default ``"Idempotency-Key"``),
``send_idempotency_key`` (default true; when false, mutating calls
are NOT retried -- a blind retry could double-apply),
``allow_non_json_action_response`` (default false), and
``allow_insecure_localhost`` (default false; permits ``http://`` only
for loopback hosts, for local testing -- never for a real provider).

Fail-Closed contract (the whole point of this kit):

* Any transport error, timeout, non-2xx status, malformed JSON, an
  oversized response, a redirect, or a state word missing from
  ``state_map`` raises :class:`PlatformUnknownError`.  It NEVER
  guesses "probably suspended" / "probably running".  The caller
  must treat that as ``api_ok=False`` and touch nothing.
* Placeholder config (``example.com`` hosts, ``replace-me`` keys,
  ``<...>`` / ``${...}`` templates, ...) is refused at construction,
  before any network call -- a forgotten edit must fail closed, not
  call the wrong host with a fake key.
* Retries are bounded (max 3 attempts, one overall deadline,
  exponential backoff honouring ``Retry-After``) and only for
  transient failures (network error, 429, 5xx).  Other 4xx --
  including 409 conflict, which means the state changed under us --
  raise immediately.
* Mutating calls carry one Idempotency-Key per logical action,
  reused across its retries.
* Redirects are refused: a redirect to an unexpected host must not
  silently carry the API key with it.
* ``base_url`` must be ``https://host[/path]`` with no userinfo,
  query or fragment, and no empty (``//``) or dot path segment
  (``;params``/``%2e``/``%2f``/``%5c`` spellings included,
  ``/a;b%2f..`` too -- segment split on the encoded
  separator first, params stripped per piece; same口径 as
  ``load_config``/sentinel/entry; ``a%2fb``, a bare ``/%2f``
  and ``/a;..%2fb`` stay legal), and path templates may not
  contain a query
  string (secrets and ids do not belong in URLs that get logged).
"""
from __future__ import annotations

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
from typing import Any, Callable, Mapping, Optional

# States the keeper understands (see PlatformClient in src/keeper.py).
KNOWN_STATES = ("running", "suspended", "cooldown", "down")

ACTIONS = ("get_state", "resume", "suspend", "start")
_MUTATING = ("resume", "suspend", "start")
_METHODS = ("GET", "POST", "PUT", "PATCH", "DELETE")

_KNOWN_KEYS = frozenset({
    "base_url", "api_key_env", "auth_env", "secret_env",
    "auth_header", "auth_prefix", "paths", "methods", "bodies",
    "headers", "state_field", "state_map", "timeout",
    "timeout_seconds", "max_attempts", "max_response_bytes",
    "allowed_machine_ids", "idempotency_header",
    "send_idempotency_key", "allow_non_json_action_response",
    "allow_insecure_localhost",
})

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
_ENV_NAME_RE = re.compile(r"^[A-Z_][A-Z0-9_]*$")
_HEADER_NAME_RE = re.compile(r"^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$")
_STATE_FIELD_RE = re.compile(r"^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*$")
# Headers urllib / the transport owns; config must not fight them.
_FORBIDDEN_HEADERS = frozenset({
    "host", "content-length", "content-type", "connection",
    "transfer-encoding", "accept-encoding",
})
# Static config headers must never carry credentials or per-request
# idempotency keys: secrets come from the env-named key only, and
# the idempotency key is generated per logical action.
_FORBIDDEN_STATIC_HEADERS = _FORBIDDEN_HEADERS | frozenset({
    "authorization", "proxy-authorization", "cookie", "set-cookie",
    "idempotency-key", "x-idempotency-key", "x-api-key", "api-key",
})


class PlatformUnknownError(RuntimeError):
    """Platform state is unknown; the keeper must touch nothing."""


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
        raise PlatformUnknownError(
            f"invalid machine id {machine_id!r} (fail-closed)")
    return machine_id


def _clean_header_value(value: Any, what: str) -> str:
    if (not isinstance(value, str)
            or any(ord(c) < 32 or ord(c) > 126 for c in value)):
        raise PlatformUnknownError(f"{what} is not a clean header value")
    return value


def _retry_after_seconds(headers: Any) -> float:
    try:
        value = None
        if headers:
            value = headers.get("Retry-After")
            if value is None and hasattr(headers, "items"):
                for k2, v2 in headers.items():  # plain dicts may be lowercase
                    if str(k2).lower() == "retry-after":
                        value = v2
                        break
        if not value:
            return 0.0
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

class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        raise PlatformUnknownError("redirect refused (fail-closed)")


class GenericHttpAdapter:
    """Config-driven adapter; see module docstring for the schema."""

    def __init__(
        self,
        cfg: Mapping[str, Any],
        *,
        opener: Optional[Callable[..., Any]] = None,
        sleep: Callable[[float], None] = time.sleep,
        environ: Optional[Mapping[str, str]] = None,
    ) -> None:
        if not isinstance(cfg, Mapping):
            raise PlatformUnknownError("platform config must be a dict")
        unknown = sorted(set(cfg) - _KNOWN_KEYS)
        if unknown:
            # A typo'd key (e.g. "timout") must not silently fall back
            # to a default the operator did not choose.
            raise PlatformUnknownError(
                f"unknown platform config keys {unknown} (fail-closed)")
        env = os.environ if environ is None else environ

        self._base = self._parse_base_url(cfg)
        self._api_key = self._load_api_key(cfg, env)

        auth_header = cfg.get("auth_header", "Authorization")
        if (not isinstance(auth_header, str)
                or not _HEADER_NAME_RE.match(auth_header)
                or auth_header.lower() in _FORBIDDEN_HEADERS):
            raise PlatformUnknownError(f"invalid auth_header {auth_header!r}")
        self._auth_header = auth_header
        prefix = cfg.get("auth_prefix")
        if prefix is None:
            prefix = "Bearer " if auth_header.lower() == "authorization" else ""
        self._auth_prefix = _clean_header_value(prefix, "auth_prefix")
        if _is_placeholder(self._auth_prefix.strip()):
            raise PlatformUnknownError("auth_prefix still contains a placeholder")

        idem_header = cfg.get("idempotency_header", "Idempotency-Key")
        if (not isinstance(idem_header, str)
                or not _HEADER_NAME_RE.match(idem_header)
                or idem_header.lower() in _FORBIDDEN_HEADERS
                or idem_header.lower() == self._auth_header.lower()):
            raise PlatformUnknownError(
                f"invalid idempotency_header {idem_header!r}")
        self._idempotency_header = idem_header
        self._paths = self._parse_paths(cfg.get("paths"))
        self._methods = self._parse_methods(cfg.get("methods"))
        self._bodies = self._parse_bodies(cfg.get("bodies"))
        self._headers = self._parse_headers(cfg.get("headers"))

        state_field = cfg.get("state_field", "status")
        if (not isinstance(state_field, str)
                or not _STATE_FIELD_RE.match(state_field)):
            raise PlatformUnknownError(f"invalid state_field {state_field!r}")
        self._state_field = state_field
        self._state_map = self._parse_state_map(cfg.get("state_map"))

        timeout = cfg.get("timeout", cfg.get("timeout_seconds", 10))
        # Range comparison alone rejects nan/inf/huge ints
        # (math.isfinite(10**400) would OverflowError).
        if (isinstance(timeout, bool) or not isinstance(timeout, (int, float))
                or not 0 < timeout <= 30):
            raise PlatformUnknownError(
                "timeout must be a number in (0, 30] seconds (fail-closed)")
        self._timeout = float(timeout)

        attempts = cfg.get("max_attempts", 3)
        if isinstance(attempts, bool) or not isinstance(attempts, int) \
                or not 1 <= attempts <= 3:
            raise PlatformUnknownError(
                "max_attempts must be an integer in 1..3 (bounded retries)")
        self._max_attempts = attempts

        cap = cfg.get("max_response_bytes", 1_000_000)
        if isinstance(cap, bool) or not isinstance(cap, int) \
                or not 1024 <= cap <= 5_000_000:
            raise PlatformUnknownError(
                "max_response_bytes must be an integer in 1024..5000000")
        self._max_response_bytes = cap

        for flag in ("send_idempotency_key",
                     "allow_non_json_action_response",
                     "allow_insecure_localhost"):
            if flag in cfg and not isinstance(cfg[flag], bool):
                raise PlatformUnknownError(f"{flag} must be true or false")
        self._send_idempotency = cfg.get("send_idempotency_key", True)
        self._allow_non_json_action = cfg.get(
            "allow_non_json_action_response", False)

        allowed = cfg.get("allowed_machine_ids")
        if allowed is None:
            self._allowed: Optional[frozenset] = None
        else:
            if isinstance(allowed, str) or not isinstance(allowed, (list, tuple)):
                raise PlatformUnknownError(
                    "allowed_machine_ids must be a list of machine ids")
            ids = frozenset(_valid_machine_id(mid) for mid in allowed)
            if not ids or len(ids) != len(allowed):
                raise PlatformUnknownError(
                    "allowed_machine_ids is empty or has duplicates "
                    "(fail-closed)")
            self._allowed = ids

        self._opener = opener or urllib.request.build_opener(
            _NoRedirect(), urllib.request.ProxyHandler({})).open  # no env proxy
        self._sleep = sleep

    @classmethod
    def from_config(cls, cfg: Mapping[str, Any], **kwargs: Any) -> "GenericHttpAdapter":
        """Build from a config dict (see module docstring)."""
        return cls(cfg, **kwargs)

    # -- config parsing -------------------------------------------------

    def _parse_base_url(self, cfg: Mapping[str, Any]) -> str:
        raw = cfg.get("base_url")
        if not isinstance(raw, str) or not raw.strip():
            raise PlatformUnknownError(
                "base_url is not set; refusing to guess (fail-closed)")
        base = raw.strip().rstrip("/")
        if _is_placeholder(base):
            raise PlatformUnknownError("base_url still contains a placeholder")
        return _validate_base_url(
            base, allow_http_loopback=cfg.get("allow_insecure_localhost") is True)

    @staticmethod
    def _load_api_key(cfg: Mapping[str, Any],
                      env: Mapping[str, str]) -> str:
        names = {cfg[k] for k in ("api_key_env", "auth_env", "secret_env")
                 if k in cfg}
        if len(names) > 1:
            raise PlatformUnknownError(
                "api_key_env/auth_env/secret_env disagree (fail-closed)")
        name = names.pop() if names else "PROVIDER_API_KEY"
        if not isinstance(name, str) or not _ENV_NAME_RE.match(name):
            raise PlatformUnknownError(
                f"invalid api_key_env {name!r}: name the environment "
                "variable holding the key, never the key itself")
        raw_value = env.get(name, "")
        if not isinstance(raw_value, str) or not raw_value.strip():
            raise PlatformUnknownError(
                f"{name} is not set; refusing to guess (fail-closed)")
        return _check_secret(raw_value.strip(), name)

    @staticmethod
    def _parse_paths(raw: Any) -> dict:
        if not isinstance(raw, Mapping):
            raise PlatformUnknownError(
                "paths must be a dict with get_state/resume/suspend/start")
        unknown = sorted(set(raw) - set(ACTIONS))
        if unknown:
            raise PlatformUnknownError(f"unknown paths keys {unknown}")
        paths = {}
        for action in ACTIONS:
            template = raw.get(action)
            if not isinstance(template, str) or not template.startswith("/"):
                raise PlatformUnknownError(
                    f"paths.{action} must be a path starting with '/'")
            if template.count("{machine_id}") != 1 or \
                    template.replace("{machine_id}", "").count("{") or \
                    template.replace("{machine_id}", "").count("}"):
                raise PlatformUnknownError(
                    f"paths.{action} must contain exactly one "
                    "{machine_id} placeholder and no other braces")
            if ("://" in template or template.startswith("//")
                    or "\\" in template or "?" in template or "#" in template
                    or any(ord(c) < 33 or ord(c) == 127 for c in template)):
                raise PlatformUnknownError(
                    f"paths.{action} must be a plain path: no scheme, "
                    "query, fragment or placeholder (fail-closed)")
            # Same segment口径 as a base-URL path, judged on
            # the template with the placeholder as one inert
            # segment: bad percent-encoding, an empty segment,
            # or a dot segment in plain / %2e / ;params /
            # %2f-spliced / DOUBLE-encoded (%252e, %252f)
            # spelling must not let the rendered call reach a
            # different endpoint than the template names (a
            # provider/proxy decoding twice reads
            # /v1/%252e%252e/admin as /v1/../admin).
            probe = template.replace("{machine_id}", "machine")
            if not _URL_PATH_RE.fullmatch(probe) or re.search(
                    r"%(?![0-9A-Fa-f]{2})", probe) or "\\" in probe \
                    or "//" in probe.rstrip("/") or any(
                        re.split(r";|%3[bB]|%253[bB]", piece,
                                 maxsplit=1)[0].lower()
                        .replace("%252e", ".").replace("%2e", ".")
                        in (".", "..")
                        for segment in probe.rstrip("/").split("/")
                        for piece in re.split(
                            r"%2[fF]|%5[cC]|%252[fF]|%255[cC]",
                            segment)):
                raise PlatformUnknownError(
                    f"paths.{action} must be a plain path: no "
                    "empty/dot segment (encoded or double-"
                    "encoded spellings included) or bad "
                    "percent-encoding (fail-closed)")
            paths[action] = template
        return paths

    @staticmethod
    def _parse_methods(raw: Any) -> dict:
        methods = {"get_state": "GET", "resume": "POST",
                   "suspend": "POST", "start": "POST"}
        if raw is None:
            return methods
        if not isinstance(raw, Mapping):
            raise PlatformUnknownError("methods must be a dict")
        unknown = sorted(set(raw) - set(ACTIONS))
        if unknown:
            raise PlatformUnknownError(f"unknown methods keys {unknown}")
        for action, method in raw.items():
            if not isinstance(method, str) or method.upper() not in _METHODS:
                raise PlatformUnknownError(
                    f"methods.{action} must be one of {_METHODS}")
            methods[action] = method.upper()
        if methods["get_state"] != "GET":
            raise PlatformUnknownError(
                "methods.get_state must be GET (a state read must not mutate)")
        for action in _MUTATING:
            if methods[action] == "GET":
                raise PlatformUnknownError(
                    f"methods.{action} must not be GET (mutating action)")
        return methods

    @staticmethod
    def _parse_bodies(raw: Any) -> dict:
        if raw is None:
            return {}
        if not isinstance(raw, Mapping):
            raise PlatformUnknownError("bodies must be a dict")
        unknown = sorted(set(raw) - set(_MUTATING))
        if unknown:
            raise PlatformUnknownError(
                f"bodies keys must be mutating actions, got {unknown}")
        for action, body in raw.items():
            # Depth/type audit: NaN/Infinity are not JSON, deep
            # nesting would blow the substitution recursion, and
            # non-JSON types must fail at config time, not mid-tick.
            stack = [(body, 0)]
            nodes = 0
            while stack:
                node, depth = stack.pop()
                nodes += 1
                if depth > 10 or nodes > 1000:
                    raise PlatformUnknownError(
                        f"bodies.{action} is nested too deep / too large")
                if isinstance(node, dict):
                    for k, v in node.items():
                        if not isinstance(k, str):
                            raise PlatformUnknownError(
                                f"bodies.{action} keys must be strings")
                        stack.append((v, depth + 1))
                elif isinstance(node, (list, tuple)):
                    stack.extend((v, depth + 1) for v in node)
                elif isinstance(node, float):
                    if not math.isfinite(node):
                        raise PlatformUnknownError(
                            f"bodies.{action} contains NaN/Infinity "
                            "(not JSON; fail-closed)")
                elif isinstance(node, int) and not isinstance(node, bool):
                    if abs(node) > 2**63 - 1:
                        raise PlatformUnknownError(
                            f"bodies.{action} contains an oversized integer")
                elif not isinstance(node, (str, bool, type(None))):
                    raise PlatformUnknownError(
                        f"bodies.{action} contains a non-JSON value")
            try:
                json.dumps(body, allow_nan=False)
            except (TypeError, ValueError) as exc:
                raise PlatformUnknownError(
                    f"bodies.{action} is not JSON-serialisable") from exc
        return dict(raw)

    def _parse_headers(self, raw: Any) -> dict:
        if raw is None:
            return {}
        if not isinstance(raw, Mapping):
            raise PlatformUnknownError("headers must be a dict")
        headers = {}
        seen_lower = set()
        for name, value in raw.items():
            if (not isinstance(name, str)
                    or not _HEADER_NAME_RE.match(name)
                    or name.lower() in _FORBIDDEN_STATIC_HEADERS
                    or name.lower() == self._auth_header.lower()
                    or name.lower() == self._idempotency_header.lower()
                    or name.lower() in seen_lower):
                raise PlatformUnknownError(
                    f"invalid/forbidden/duplicate static header {name!r} "
                    "(credentials and idempotency keys are not static config)")
            seen_lower.add(name.lower())
            value = _clean_header_value(value, f"headers.{name}")
            if _is_placeholder(value.strip()):
                raise PlatformUnknownError(
                    f"headers.{name} still contains a placeholder")
            headers[name] = value
        return headers

    @staticmethod
    def _parse_state_map(raw: Any) -> dict:
        if raw is None:
            # Identity only: provider words we have not verified are
            # unknown, never guessed.  Ambiguous words ("idle",
            # "stopped", "offline") must be mapped explicitly by the
            # operator after checking the provider's docs.
            return {state: state for state in KNOWN_STATES}
        if not isinstance(raw, Mapping) or not raw:
            raise PlatformUnknownError("state_map must be a non-empty dict")
        state_map = {}
        for word, state in raw.items():
            if not isinstance(word, str) or not word.strip() \
                    or _is_placeholder(word):
                raise PlatformUnknownError(f"invalid state_map key {word!r}")
            if state not in KNOWN_STATES:
                raise PlatformUnknownError(
                    f"state_map[{word!r}]={state!r} is not one of "
                    f"{KNOWN_STATES}")
            key = word.strip().lower()
            if key in state_map and state_map[key] != state:
                raise PlatformUnknownError(
                    f"state_map maps {key!r} to two different states")
            state_map[key] = state
        return state_map

    # -- transport ------------------------------------------------------

    def _check_allowed(self, machine_id: str) -> None:
        _valid_machine_id(machine_id)
        if self._allowed is not None and machine_id not in self._allowed:
            raise PlatformUnknownError(
                f"machine {machine_id!r} is not in allowed_machine_ids; "
                "refusing call (fail-closed)")

    def _render_body(self, action: str, machine_id: str) -> Optional[bytes]:
        if self._methods[action] in ("GET", "DELETE") \
                and action not in self._bodies:
            return None
        template = self._bodies.get(action, {})

        def subst(node: Any) -> Any:
            if isinstance(node, str):
                return node.replace("{machine_id}", machine_id)
            if isinstance(node, dict):
                return {k: subst(v) for k, v in node.items()}
            if isinstance(node, list):
                return [subst(v) for v in node]
            return node

        return json.dumps(subst(template), allow_nan=False).encode("utf-8")

    def _call(self, action: str, machine_id: str) -> Any:
        """One logical API call with bounded retries; raises on unknown."""
        method = self._methods[action]
        path = self._paths[action].replace(
            "{machine_id}", urllib.parse.quote(machine_id, safe=""))
        url = self._base + path
        mutating = action in _MUTATING
        # One key per logical action, reused across its retries.  With
        # idempotency disabled a mutating call gets a single attempt:
        # retrying blind could double-apply on the provider.
        idempotency_key = uuid.uuid4().hex if (
            mutating and self._send_idempotency) else None
        attempts = self._max_attempts if (not mutating or idempotency_key) else 1
        data = self._render_body(action, machine_id)
        last_error: Optional[Exception] = None
        retry_after = 0.0
        # One logical call gets ONE deadline budget: worst case must
        # not blow through a handover window while the keeper waits.
        deadline = time.monotonic() + min(self._timeout * 2 + 10.0, 45.0)
        for attempt in range(attempts):
            if attempt:
                wait = _backoff_wait(attempt, retry_after)
                if time.monotonic() + wait >= deadline:
                    break
                self._sleep(wait)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            retry_after = 0.0  # never carry a stale Retry-After across attempts
            request = urllib.request.Request(url, data=data, method=method)
            request.add_header(self._auth_header,
                               self._auth_prefix + self._api_key)
            request.add_header("Accept", "application/json")
            request.add_header("Accept-Encoding", "identity")
            for name, value in self._headers.items():
                request.add_header(name, value)
            if data is not None:
                request.add_header("Content-Type", "application/json")
            if idempotency_key:
                request.add_header(self._idempotency_header, idempotency_key)
            try:
                with _open_before_deadline(
                        self._opener, request,
                        min(self._timeout, remaining), deadline,
                        f"{method} {path} response headers") as response:
                    status = getattr(response, "status", None)
                    if isinstance(status, bool) or not isinstance(status, int):
                        raise PlatformUnknownError(
                            "response has no integer status; state unknown")
                    retry_after = _retry_after_seconds(
                        getattr(response, "headers", None))
                    raw = _read_capped(response, self._max_response_bytes,
                                       deadline)
                    body = _decode_body(
                        raw, getattr(response, "headers", None),
                        self._max_response_bytes).decode(
                            "utf-8", "replace")
            except urllib.error.HTTPError as exc:
                status = exc.code
                retry_after = _retry_after_seconds(getattr(exc, "headers", None))
                # Drain bounded + close; never log/echo the body (it
                # may contain account details) -- status only.  3xx
                # lands here too when the opener refuses the redirect
                # by raising: it is not 429/5xx, so it raises below.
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
                if status == 429 or status >= 500:
                    last_error = PlatformUnknownError(
                        f"{method} {path} -> HTTP {status} (transient)")
                    continue
                # 4xx (incl. 409 conflict) and 3xx: state is not what
                # we assumed.  Raise immediately; never guess.
                raise PlatformUnknownError(
                    f"{method} {path} -> HTTP {status}; treating state "
                    "as unknown") from exc
            except PlatformUnknownError:
                raise  # e.g. redirect refused / oversized: no retry
            except (urllib.error.URLError, TimeoutError, OSError,
                    http.client.HTTPException, ConnectionError) as exc:
                last_error = PlatformUnknownError(
                    f"{method} {path} transport error: "
                    f"{exc.__class__.__name__}")
                continue
            if status == 429 or status >= 500:
                last_error = PlatformUnknownError(
                    f"{method} {path} -> HTTP {status} (transient)")
                continue
            if status == 202:
                # Accepted != applied.  The action may or may not
                # land; retrying could double-apply, assuming success
                # could strand the rotation.  Unknown, touch nothing.
                raise PlatformUnknownError(
                    f"{method} {path} -> HTTP 202 (async, unconfirmed); "
                    "state unknown")
            if not 200 <= status < 300:
                # Includes 3xx returned by a non-urllib opener.
                raise PlatformUnknownError(
                    f"{method} {path} -> HTTP {status}; treating state "
                    "as unknown")
            if not body.strip():
                return None
            try:
                payload = _loads_json(body)
            except PlatformUnknownError:
                if mutating and self._allow_non_json_action:
                    return None  # 2xx status is the evidence; body ignored
                raise
            _check_ok_payload(payload)
            return payload
        raise PlatformUnknownError(
            f"{method} {path} failed after {attempts} attempts; "
            "state unknown, touching nothing") from last_error

    # -- PlatformClient interface ---------------------------------------

    def get_state(self, machine_id: str) -> str:
        """Return running / suspended / cooldown / down, or raise."""
        self._check_allowed(machine_id)
        payload = self._call("get_state", machine_id)
        if not isinstance(payload, dict):
            raise PlatformUnknownError(
                f"unexpected payload shape for {machine_id}; state unknown")
        # Every wrapper layer (all machine/data/result branches,
        # any depth) must name THIS machine and agree on state.
        # First-wrapper-wins would let a second wrapper contradict
        # the first unseen -- that is unknown, never a guess.
        layers = _wrapper_layers(payload)
        for layer in layers:
            _check_id_fields(layer, machine_id)
        node: Any = payload
        for segment in self._state_field.split("."):
            if not isinstance(node, dict) or segment not in node:
                raise PlatformUnknownError(
                    f"state_field {self._state_field!r} missing for "
                    f"{machine_id}; state unknown")
            node = node[segment]
        if not isinstance(node, str) or not node.strip():
            raise PlatformUnknownError(
                f"state value for {machine_id} is not a string; "
                "state unknown")
        state = self._state_map.get(node.strip().lower())
        if state is None:
            raise PlatformUnknownError(
                f"unrecognised status {node!r} for {machine_id}; "
                "state unknown (map it in state_map only after "
                "verifying it against the provider's docs)")
        fields = {"status", "state", "phase",
                  self._state_field.split(".")[-1]}
        mapped = {state}
        for layer in layers:
            for field in fields:
                if field not in layer or layer[field] is None:
                    continue
                value = layer[field]
                if not isinstance(value, str) or not value.strip():
                    raise PlatformUnknownError(
                        f"non-string {field} for {machine_id}; "
                        "state unknown")
                other = self._state_map.get(value.strip().lower())
                if other is None:
                    raise PlatformUnknownError(
                        f"unrecognised status {value!r} for "
                        f"{machine_id}; state unknown")
                mapped.add(other)
        if len(mapped) > 1:
            raise PlatformUnknownError(
                f"contradictory status fields {sorted(mapped)} for "
                f"{machine_id}; state unknown")
        return state

    def resume(self, machine_id: str) -> None:
        self._check_allowed(machine_id)
        self._call("resume", machine_id)

    def suspend(self, machine_id: str) -> None:
        self._check_allowed(machine_id)
        self._call("suspend", machine_id)

    def start(self, machine_id: str) -> None:
        self._check_allowed(machine_id)
        self._call("start", machine_id)


# Alias so callers can distinguish this module's error from the
# InstaBox example's identically-named one when catching both.
GenericPlatformUnknownError = PlatformUnknownError

__all__ = ["GenericHttpAdapter", "PlatformUnknownError",
           "GenericPlatformUnknownError", "KNOWN_STATES"]
