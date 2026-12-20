"""Machine-count-agnostic anti-cooldown scheduling core.

Pure functions plus small stateful helpers.  No network, no platform SDK,
no secrets: callers feed in observed state and act on the decisions here.

Core ideas
----------
* Exactly one *duty* machine serves at a time; the rest must be left
  alone so they can idle-pause and reset their continuous-run clocks.
* Duty-start phase offset is ``index * shift_minutes`` (the
  effective shift), so duty windows are staggered by one full
  shift over the ``N * shift`` cycle, run clocks never line up
  and machines do not enter cooldown together.
* ``may_touch`` is the single gate for probing / health-checking a
  machine.  It is Fail-Closed: unknown API state means "do not touch".
  Probing a resting machine wakes it ("fake sleep"), resets its idle
  timer and aligns its run clock with the duty machine -- the root
  cause of simultaneous-cooldown accidents this kit exists to prevent.
* A monotonic fencing token arbitrates "who is allowed to act" so a
  stale coordinator that wakes up late cannot issue old commands.
* A pending-deployment queue supersedes only the same target's
  unclaimed (or lease-expired) items -- a live-claimed item is
  never superseded, the newer item queues behind it.  Execution
  is single-executor via ``claim()`` (the claim token/lease is a
  crash/race guard, not exactly-once, so execution must be
  idempotent); ``pending()`` is inspection only.  The queue
  never truncates and is written atomically.
"""

from __future__ import annotations

import contextlib
import copy
import glob as _glob
import difflib
import fcntl
import hmac
import math
import re
import ipaddress
import json
import os
import stat
import threading
import tempfile
import time
import uuid
import warnings
from urllib.parse import urlsplit
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Optional, Sequence

__all__ = [
    "load_config",
    "phase_offsets",
    "generate_rotation",
    "generate_pool_rotation",
    "eff_duty_minutes",
    "rotation_feasibility",
    "safe_window_minutes",
    "coordinator_deploy_window",
    "should_pad_handover",
    "may_touch",
    "refresh_plan",
    "RefreshEpoch",
    "FencingArbiter",
    "PendingQueue",
    "PENDING_QUEUE_MAX_PAYLOAD_DEPTH",
    "PENDING_QUEUE_MAX_PAYLOAD_EXPANDED_SIZE",
    "PENDING_QUEUE_MAX_PAYLOAD_INT_DIGITS",
    "PENDING_QUEUE_MAX_ITEMS",
    "PENDING_QUEUE_MAX_CORRUPT_FILES",
    "MAX_STATE_FILE_BYTES",
    "PENDING_QUEUE_MAX_FILE_BYTES",
    "MAX_TIMING_MINUTES",
    "MAX_FLEET_MACHINES",
    "MAX_HANDOVER_DRAIN_SECONDS",
    "MAX_HANDOVER_TIMEOUT_SECONDS",
]


# ---------------------------------------------------------------------------
# Validation helpers / unified config
# ---------------------------------------------------------------------------

def _is_finite_number(value: Any) -> bool:
    """Overflow-safe finite check: ``math.isfinite(10**400)`` raises
    OverflowError converting the huge JSON integer to float.  Such a
    value is simply not a usable finite number (Fail-Closed), never
    a crash."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    try:
        return math.isfinite(float(value))
    except OverflowError:
        return False


def _finite(value: Any, name: str) -> float:
    if not _is_finite_number(value):
        raise ValueError(f"{name} must be a finite number")
    return float(value)


def _pos_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive integer")
    return value


# Sane upper bounds for fleet/handover timing numbers, ONE
#口径 across load_config, the feasibility formulas and the
# runtime runner (provider_registry already caps per-machine
# run_cap/cooldown at the same 100_000 minutes): a finite-but-
# giant 1e308 shift/cooldown/drain is a typo, not a plan --
# left in, (N-1)*eff overflows to inf and feasibility reported
# an infinite resting window as feasible, and a giant drain /
# fault-exclude silently disables suspend/cover for geological
# time.  100_000 minutes is ~69 days, far above any real cap
# ladder (120/240/480) or cooldown.
MAX_TIMING_MINUTES = 100_000.0
MAX_FLEET_MACHINES = 100_000
# Handover second-fields: drain may legitimately be long
# (entry grace), entry/startup budgets are ready-timeouts.
MAX_HANDOVER_DRAIN_SECONDS = 86_400.0
MAX_HANDOVER_TIMEOUT_SECONDS = 3_600.0


def _bounded_minutes(value: Any, name: str, *, lo: float,
                     lo_open: bool) -> float:
    v = _finite(value, name)
    if (v <= lo if lo_open else v < lo) or v > MAX_TIMING_MINUTES:
        raise ValueError(
            f"{name} must be in ({lo:g}, {MAX_TIMING_MINUTES:g}] "
            f"minutes" if lo_open else
            f"{name} must be in [{lo:g}, {MAX_TIMING_MINUTES:g}] "
            "minutes")
    return v


@contextlib.contextmanager
def _file_lock(path: Path, timeout_seconds: float = 10.0):
    """Cross-process POSIX flock on a sibling lockfile, with timeout.

    Fail-Closed: if the lock cannot be acquired within
    ``timeout_seconds`` this raises ``TimeoutError`` instead of
    blocking forever (a wedged holder must not silently stall every
    keeper tick) and instead of proceeding unlocked (which would
    allow two coordinators to act at once).  Callers must treat the
    timeout as "do nothing this tick", never as permission to act.
    """
    if not _is_finite_number(timeout_seconds) or timeout_seconds < 0:
        raise ValueError("timeout_seconds must be a finite number >= 0")
    # Resolve aliases first: ``link/state.json`` and
    # ``real/state.json`` are one state file and must share ONE
    # lockfile, or two processes serialise on different locks and
    # race the same file.  The lockfile itself is opened
    # O_NOFOLLOW: a planted ``state.json.lock`` symlink must not
    # redirect the flock (or the fchmod below) onto an unrelated
    # file -- that fails closed instead.
    resolved = Path(path).resolve()
    resolved.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(resolved) + ".lock",
                 os.O_CREAT | os.O_RDWR
                 | getattr(os, "O_NOFOLLOW", 0)
                 | getattr(os, "O_CLOEXEC", 0), 0o600)
    try:
        # A pre-existing lockfile may carry wider permissions
        # from an older/umask-created deployment; tighten it.
        # Best-effort: a lockfile owned by another user still
        # flocks correctly, and refusing would break a shared
        # state directory that otherwise works.
        os.fchmod(fd, 0o600)
    except OSError:
        pass
    deadline = time.monotonic() + float(timeout_seconds)
    try:
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        f"could not acquire lock {path}.lock within "
                        f"{timeout_seconds}s; failing closed")
                time.sleep(min(0.01, max(0.0, deadline - time.monotonic())))
        try:
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def _reject_json_constant(name: str):
    # json.loads accepts NaN/Infinity by default; state/config files
    # must never carry them (they poison comparisons silently).
    raise ValueError(f"non-finite JSON constant {name!r} not allowed")


# A *valid* surrogate pair in JSON ("\ud83d\ude00") is combined by
# the decoder into one code point, so any remaining U+D800..U+DFFF
# code unit is an unpaired (lone) surrogate: it cannot be encoded
# as UTF-8, so adopting it would only explode later -- on re-save,
# in a log line, or at a peer -- far from the corrupt input.
_LONE_SURROGATE_RE = re.compile(r"[\ud800-\udfff]")


def _has_lone_surrogate(value: str) -> bool:
    return _LONE_SURROGATE_RE.search(value) is not None


def _reject_lone_surrogates(data: Any) -> None:
    """Reject lone surrogates in any string (key or value) of a
    freshly decoded JSON document, iteratively: the decoder accepts
    nesting far deeper than a recursive scan survives, and a
    recursive scan crashing with RecursionError would bypass every
    loader's corrupt/ignore handling.  The iterator stack stays
    O(depth) even for a very wide document."""
    stack: list[Any] = []
    node: Any = data
    while True:
        if isinstance(node, str):
            if _has_lone_surrogate(node):
                raise ValueError("lone surrogate in JSON string not allowed")
        elif isinstance(node, dict):
            stack.append(
                child for pair in node.items() for child in pair)
        elif isinstance(node, list):
            stack.append(iter(node))
        while stack:
            try:
                node = next(stack[-1])
                break
            except StopIteration:
                stack.pop()
        else:
            return


def _object_no_duplicate_keys(pairs: list) -> dict:
    """``object_pairs_hook`` rejecting duplicate keys at any level.

    Bare ``json.loads`` is last-wins: ``{"running_since": {...},
    "running_since": {}}`` would silently adopt the second value
    and discard the first, so a hand-edited / merged / tampered
    state or config file could erase exactly the field a loader
    is about to trust.  Keys are compared AFTER decoding, so an
    escaped spelling (``"\\u0061"``) colliding with ``"a"`` is a
    duplicate too.  Raising ValueError routes the document into
    every loader's existing corrupt handling."""
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"duplicate JSON key {key!r} not allowed")
        obj[key] = value
    return obj


def _loads_strict(text: str, *, parse_int=None) -> Any:
    # parse_constant rejects NaN/Infinity/-Infinity anywhere in the
    # document (including unknown/junk keys a schema would strip:
    # they must never be adopted, compared or re-persisted), the
    # object_pairs_hook rejects duplicate keys anywhere (never
    # last-wins), and the iterative scan likewise rejects lone
    # surrogates anywhere -- a "\ud800" escape decodes happily but
    # can never be written back as UTF-8.  A pathologically nested
    # document raises RecursionError from the decoder; convert it
    # to ValueError so every loader's existing corrupt/ignore
    # handling applies (Fail-Closed in execute, warn-and-continue
    # in shadow) instead of crashing the tick.
    try:
        # ``parse_int`` is opt-in per loader (only the pending
        # queue passes one: chunked exact conversion up to
        # its fixed 4300-digit cap, a sentinel it then
        # classifies field by field above it); every other
        # loader keeps the default conversion, so an integer
        # over this process's limit in config/state stays a
        # plain ValueError there and no sentinel can leak
        # into them.
        data = json.loads(
            text, parse_constant=_reject_json_constant,
            object_pairs_hook=_object_no_duplicate_keys,
            parse_int=parse_int)
    except RecursionError as exc:
        raise ValueError("JSON nesting too deep") from exc
    _reject_lone_surrogates(data)
    return data


_PLACEHOLDER_HOSTS = ("example.com", "example.org", "example.net")
# Path characters a URL parser passes through unchanged.  Anything
# else (non-ASCII, <>"`{}|^\ and friends) is percent-encoded by
# some parsers and left raw by others, so one spelling could name
# two different prefixes -- refused, never guessed.
_URL_PATH_RE = re.compile(r"/[A-Za-z0-9\-._~!$&'()*+,;=:@/%]*\Z")
_BAD_PERCENT_RE = re.compile(r"%(?![0-9A-Fa-f]{2})")
_PERCENT_ESCAPE_RE = re.compile(r"%([0-9A-Fa-f]{2})")
_UNRESERVED = frozenset(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~")
# Hostname口径 mirrored from the entry layer's ``_valid_hostname``
# (examples/entry_proxy.py): strict ASCII DNS labels only -- IDN
# must be spelled in punycode (``xn--...``) -- or a strict dotted
# quad.  The label regex is the whole charset whitelist: 1-63
# alnum/hyphen chars, no leading/trailing hyphen, no underscore
# or other punctuation (``a^b`` / ``a|b`` are not hostnames a
# resolver and a URL parser agree on).
_HOST_LABEL_RE = re.compile(
    r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?")
# Machine-id口径: the intersection of the sentinel table rule
# (1-128 chars, no whitespace/control/slash, no "..") and the
# entry layer's id rule (alphanumeric first, then
# alnum/``.``/``_``/``-``).  An id is interpolated into the
# generated sentinel table, entry allowlists and provider
# paths, so ``..``/``a..b``, a 129-char id, or a leading
# ``-``/``.``/``_`` must be refused at config load -- not
# discovered when the sentinel/entry layer refuses the table
# this config generated.  (".." needs its own test: the
# charset alone spells it.)
_MACHINE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
# Hexadecimal LAST label (``127.0.0.0x1``, ``example.0x7f``, bare
# ``0x``): WHATWG/inet_aton-style parsers read it as a hex IPv4
# part, so it is refused rather than left to reinterpretation.
# Only the last label counts (``0x7f.example.com`` is a name).
_HEX_LAST_LABEL_RE = re.compile(r"0[xX][0-9A-Fa-f]*")
# ASCII digits ONLY for the numeric-TLD / dotted-quad test:
# ``str.isdigit()`` also matches e.g. Arabic-Indic digits, which
# ``int()`` happily parses -- ``١٢٧.٠.٠.١`` must not pass as an
# IPv4 literal (nor be IDNA-encoded into a different host).
_ASCII_DIGITS_RE = re.compile(r"[0-9]+")


def _is_placeholder_host(host: str) -> bool:
    """Placeholder-host test, mirroring the sentinel Worker's
    ``_isPlaceholderHost`` exactly: example.com/org/net (and
    subdomains), the reserved .example/.invalid/.test/.localhost
    suffixes, and placeholder/replace-me/your-* spellings.  A
    config the sentinel would refuse as a placeholder must be
    refused here first, not discovered after deployment."""
    h = host.lower().rstrip(".")
    if not h:
        return True
    if any(h == p or h.endswith("." + p) for p in _PLACEHOLDER_HOSTS):
        return True
    if h.endswith((".example", ".invalid", ".test", ".localhost")):
        return True
    return ("placeholder" in h or "replace-me" in h
            or h.startswith("your-") or h.startswith("your_"))


def _canonical_hostname(host_raw: str, name: str) -> str:
    """Canonical hostname or raise: lowercase, ONE trailing root
    dot dropped.  Same口径 as the entry layer's
    ``_valid_hostname``: strict ASCII DNS labels (the
    ``_HOST_LABEL_RE`` charset whitelist -- no underscore, no
    ``^``/``|`` punctuation, no leading/trailing hyphen, no
    empty label) or a strict dotted-quad IPv4.

    Non-ASCII hosts are REFUSED, never IDNA-encoded here: IDN
    must be spelled in punycode (``xn--...``).  Encoding it
    ourselves disagrees with the consumers -- Python's IDNA
    codec maps ``faß`` to ``fass`` while the sentinel's URL
    parser punycodes it to ``xn--fa-hia``, so the config's
    canonical form and the sentinel's probed host would be two
    different machines and the ``faß``/``xn--fa-hia`` twins
    would not compare as the duplicate they are; other labels
    are lossy-mapped (final sigma ``ς`` -> ``σ``).  Punycode
    spelling is unambiguous in every parser.  Percent-encoded
    hosts are likewise refused (``%65xample.com`` is
    example.com to a URL parser -- a placeholder bypass), as
    are numeric/hex-TLD spellings that are not a strict dotted
    quad (``999.1.1.1``, ``0177.0.0.1``, ``0x7f.1``,
    ``a.b.c.123``: other parsers reinterpret them as IPv4
    addresses).  The dotted-quad test uses ASCII digits only:
    ``isdigit()``/``int()`` accept Arabic-Indic digits, so
    ``١٢٧.٠.٠.١`` would otherwise pass as 127.0.0.1."""
    if "%" in host_raw:
        raise ValueError(f"{name} host must not be percent-encoded")
    if not host_raw.isascii():
        raise ValueError(
            f"{name} host must be ASCII "
            "(spell IDN in punycode, xn--...)")
    host = host_raw[:-1] if host_raw.endswith(".") else host_raw
    if not host or len(host) > 253:
        raise ValueError(f"{name} must be an https URL with a host")
    labels = host.split(".")
    if any(not _HOST_LABEL_RE.fullmatch(label) for label in labels):
        raise ValueError(f"{name} has an invalid host")
    if _HEX_LAST_LABEL_RE.fullmatch(labels[-1]):
        raise ValueError(f"{name} has an invalid host")
    if _ASCII_DIGITS_RE.fullmatch(labels[-1]):
        # Numeric TLD: only a strict dotted quad may look like
        # this; anything else is a reinterpretation risk.  Four
        # labels AND every label ASCII-numeric, checked BEFORE
        # any int() conversion.
        if (len(labels) != 4
                or not all(_ASCII_DIGITS_RE.fullmatch(label)
                           for label in labels)
                or any((len(label) > 1 and label.startswith("0"))
                       or int(label) > 255 for label in labels)):
            raise ValueError(f"{name} has an invalid host")
    return host.lower()


def _validate_https_url(value: Any, name: str, *, allow_placeholder: bool) -> str:
    """Validate an https URL field and return its canonical form.

    Same acceptance口径 as the sentinel Worker's ``_validBaseUrl``
    (the machine table is derived from this config, so anything
    the sentinel would reject -- query/fragment including the
    empty ``?``/``#`` spellings, userinfo including empty
    ``https://@host``, placeholder hosts, a port outside
    1..65535 including 0, over 512 chars -- is rejected here),
    plus the spellings URL parsers disagree on (any whitespace/
    control character, backslash separators, dot/empty path
    segments -- each segment is split on an encoded
    separator (``%2f``/``%5c``) FIRST, then each piece's
    ``;params`` (``;`` or ``%3b``) is stripped and ``%2e``
    normalised before judging ``.``/``..``: ``/a/..;x``,
    ``/a/..%3bx``, ``/a%2f..``, ``/..%5cb`` and
    ``/a;b%2f..`` (params in an earlier piece do not shield
    a later piece) are refused in every position, while
    ``a%2fb``, a bare ``/%2f`` and a dot inside its own
    piece's params (``/a;..%2fb``) stay legal -- bad
    percent-encoding)
    and a non-ASCII / non-label
    hostname (IDN must be punycode -- see
    ``_canonical_hostname``): refused Fail-Closed rather than
    resolved differently by each consumer.  Canonical form:
    lowercase scheme/host, trailing root dot and default :443
    dropped, IPv6 compressed, trailing path slashes stripped,
    percent-escapes of unreserved characters decoded and the
    rest uppercased -- so two spellings of one base URL compare
    equal exactly when they name the same machine, which is
    what the duplicate-base_url check in ``load_config`` relies
    on.  ``allow_placeholder`` waives ONLY the placeholder-host
    test, never the format rules."""
    if not isinstance(value, str) or not value or len(value) > 512:
        raise ValueError(f"{name} must be a non-empty https URL")
    if any(c.isspace() or ord(c) < 0x20 or ord(c) == 0x7F
           for c in value):
        raise ValueError(f"{name} must not contain whitespace/control")
    if any(c in value for c in "?#\\"):
        raise ValueError(f"{name} must not contain a query, fragment "
                         "or backslash")
    # urlsplit, NEVER urlparse: urlparse splits ";params" off
    # the LAST path segment, so "/a;b" canonicalised to "/a"
    # (and "/;x" to "/") while "/a;b/" and "/a;b/c" kept the
    # ";..." -- the sentinel's URL parser keeps it in every
    # position, so the config's canonical form named a
    # different prefix than the sentinel probes, "/a;b" vs
    # "/a" falsely collided as duplicates, and "/a;b" vs
    # "/a;b/" falsely did not.  urlsplit keeps the whole path.
    parsed = urlsplit(value)
    if parsed.scheme.lower() != "https" or not parsed.netloc:
        raise ValueError(f"{name} must be an https URL with a host")
    authority = parsed.netloc
    if "@" in authority:
        raise ValueError(f"{name} must not contain credentials")
    port: Optional[int] = None
    if authority.startswith("["):
        end = authority.find("]")
        if end == -1:
            raise ValueError(f"{name} has an invalid host")
        host_raw, tail = authority[1:end], authority[end + 1:]
        if tail:
            if not tail.startswith(":"):
                raise ValueError(f"{name} has an invalid host")
            port_text: Optional[str] = tail[1:]
        else:
            port_text = None
        if "%" in host_raw:  # no IPv6 zone ids
            raise ValueError(f"{name} has an invalid host")
        try:
            host = ipaddress.IPv6Address(host_raw).compressed
        except ValueError as exc:
            raise ValueError(f"{name} has an invalid host") from exc
        host_for_url = f"[{host}]"
    else:
        if "[" in authority or "]" in authority \
                or authority.count(":") > 1:
            raise ValueError(f"{name} has an invalid host")
        host_raw, colon, port_part = authority.partition(":")
        port_text = port_part if colon else None
        host = _canonical_hostname(host_raw, name)
        host_for_url = host
    if port_text is not None:
        # Validated from the raw text: urlsplit's .port silently
        # accepts 0 and an empty port, and the sentinel rejects
        # both -- a :0 base URL must not pass config validation
        # only to fail (or be reinterpreted) downstream.
        if not port_text or not port_text.isascii() \
                or not port_text.isdigit():
            raise ValueError(f"{name} has a malformed port")
        digits = port_text.lstrip("0") or "0"
        if len(digits) > 5:
            raise ValueError(f"{name} has a malformed port")
        port = int(digits)
        if not 1 <= port <= 65535:
            raise ValueError(f"{name} port must be within 1..65535")
    if not allow_placeholder and _is_placeholder_host(host):
        raise ValueError(f"{name} still a placeholder")
    path = parsed.path
    if path:
        if not _URL_PATH_RE.fullmatch(path) \
                or _BAD_PERCENT_RE.search(path):
            raise ValueError(f"{name} has an invalid path")
        path = path.rstrip("/")
        if "//" in path:
            raise ValueError(f"{name} has an invalid path")
        for segment in path.split("/"):
            # Split the segment on an encoded separator
            # ("%2f"/"%5c") FIRST, then judge EACH piece
            # with its own ";params" stripped (";" or
            # "%3b", whichever first) and "%2e" normalised
            # to ".".  Order matters: a consumer that
            # decodes %2f/%5c into a separator before
            # stripping params/resolving reads "/a;b%2f.."
            # as "/a;b/.." -> "/a/..", so params in an
            # earlier piece must not shield a dot piece
            # after the separator; likewise "/a/..;x",
            # "/%2e%2e;x", "/a/..%3bx" (params-stripping
            # consumers, Java servlet containers and
            # friends), "/a%2f.." and "/..%5cb" are dot
            # segments, and the allowlisted prefix would
            # not be the prefix actually probed/served.
            # Near misses stay legal only where the dot
            # is inside its OWN piece's params
            # ("/a;..%2fb", "/a%2f;.."), a params-only
            # segment ("/;x", "/a/;.."), a near-miss head
            # ("...;x", "..a;x"), ordinary pieces
            # ("a%2fb") and empty pieces (a bare "/%2f"):
            # ";..." itself is part of the path (see the
            # urlsplit note above).  Same rule in the
            # sentinel Worker, both entry forms, both
            # adapters and runtime's _valid_https_url.
            for piece in re.split(r"%2[fF]|%5[cC]", segment):
                head = re.split(r";|%3[bB]", piece, maxsplit=1)[0]
                if head.lower().replace("%2e", ".") in (".", ".."):
                    raise ValueError(f"{name} has an invalid path")
        path = _PERCENT_ESCAPE_RE.sub(
            lambda m: chr(int(m.group(1), 16))
            if chr(int(m.group(1), 16)) in _UNRESERVED
            else "%" + m.group(1).upper(), path)
    if port == 443:
        port = None  # default port: canonical
    port_part = f":{port}" if port is not None else ""
    return f"https://{host_for_url}{port_part}{path}"


# Unknown-key whitelist for the main config.  A typo'd key
# (``shift_minuts``, ``keeper.tick_second``,
# ``machines[].provider.ready_timout_seconds``) used to be
# silently ignored while the default it meant to override kept
# running -- the operator believes a safety timing changed and it
# did not.  Every level the config schema owns is therefore
# whitelisted: top level, each section, each machine, and each
# provider/platform block.  Keys starting with ``_`` are
# annotations (``_comment`` / ``_cooldown_comment`` / ...): they
# are stripped before anything consumes the config and are always
# allowed, at every level.  The VALUES of provider
# ``paths``/``methods``/``bodies``/``headers``/``state_map`` are
# operator data (action names, header names, provider state
# words), not schema keys, and are validated by their consumers
# instead.  Derived keys load_config itself adds to its OUTPUT
# (``machine_to_account`` / ``sentinel_machines``) are not input
# keys: writing them into config.json is an unknown-key error,
# never a way to override the derivation.
_CONFIG_TOP_KEYS = frozenset({
    "machines", "shift_minutes", "run_cap_minutes", "run_cap_tiers",
    "cooldown_tiers", "cooldown_minutes", "cooldown_tier_minutes",
    "idle_pause_minutes", "prewarm_minutes",
    "keeper", "pad_skip", "platform", "rotation", "sentinel",
    "entry", "handover",
})
_CONFIG_SECTION_KEYS = {
    "keeper": frozenset({
        "fail_closed", "tick_seconds", "suspend_after_minutes",
        "api_timeout_seconds", "max_consecutive_failures",
        "holder_id"}),
    "pad_skip": frozenset({"pad_minutes", "guard_minutes"}),
    "rotation": frozenset({"anchor_epoch"}),
    "sentinel": frozenset({"enabled", "base_url", "token_env"}),
    "entry": frozenset({
        "target_file", "webhook_url", "token_env", "file_mode"}),
    "handover": frozenset({
        "enabled", "drain_seconds", "entry_timeout_seconds",
        "fault_exclude_minutes", "startup_margin_seconds"}),
}
_CONFIG_MACHINE_KEYS = frozenset({
    "id", "role", "account", "base_url", "provider",
    "run_cap_minutes", "cooldown_minutes",
})
# Provider/platform block, judged in provider-type CONTEXT: a key
# that only one adapter consumes is dead config on the other type
# (an instabox machine carrying generic_http ``paths`` /
# ``auth_header`` / ``max_attempts`` believes a setting is wired
# that nothing reads), so inapplicable keys are refused exactly
# like unknown ones.  Common keys are the registry spec keys both
# types consume (``base_url`` included: app base for instabox,
# API base for generic_http); generic-only keys are the
# generic_http adapter options plus ``auth_header``/``auth_prefix``/
# ``state_field``, which only that adapter reads.  There are no
# instabox-only keys.  A machine's effective type is its
# ``provider.type``, else ``platform.type``, else the registry
# default ``instabox``; the ``platform`` defaults block is judged
# against the set of effective types it actually feeds (a
# generic-only default is live when ANY machine is generic_http,
# dead -- and refused -- when none is).  An unrecognised type
# value is judged by the spec validation, not here: its block is
# checked against the union so this pass never masks that error.
_CONFIG_PROVIDER_COMMON_KEYS = frozenset({
    "type", "api_base_env", "api_key_env", "auth_env", "secret_env",
    "state_map",
    "api_timeout_seconds", "timeout_seconds", "timeout",
    "ready_timeout_seconds", "app_ready_timeout_seconds",
    "poll_interval_seconds", "ready_path", "ready_url",
    "ready_expect", "app_ready_required",
    "run_cap_minutes", "cooldown_minutes", "base_url",
})
_CONFIG_PROVIDER_GENERIC_KEYS = frozenset({
    "auth_header", "auth_prefix", "state_field",
    "paths", "methods", "bodies", "headers",
    "idempotency_header", "max_attempts", "max_response_bytes",
    "allowed_machine_ids", "send_idempotency_key",
    "allow_non_json_action_response", "allow_insecure_localhost",
})
_CONFIG_PROVIDER_KEYS = (_CONFIG_PROVIDER_COMMON_KEYS
                         | _CONFIG_PROVIDER_GENERIC_KEYS)
_CONFIG_PROVIDER_TYPES = ("instabox", "generic_http")


def _provider_keys_for(types) -> frozenset:
    """Whitelist for a provider block feeding ``types`` (empty =
    type not yet judged: the union, so only truly unknown keys
    are reported here)."""
    if not types:
        return _CONFIG_PROVIDER_KEYS
    if "generic_http" in types:
        return _CONFIG_PROVIDER_KEYS
    return _CONFIG_PROVIDER_COMMON_KEYS


def _reject_unknown_config_keys(data: dict) -> None:
    """Raise ValueError listing every config key problem.

    All levels are checked and reported together (one fix-up pass
    for the operator, not one restart per typo), each unknown key
    with a did-you-mean hint when a whitelisted key is close.
    Provider/platform blocks are judged in effective-type context
    (see above): a generic_http-only key on an instabox machine --
    or in ``platform`` defaults no generic_http machine inherits
    -- is reported as inapplicable, not silently ignored.  A
    non-object ``provider``/``platform`` is merged into the same
    problem list (its keys cannot be whitelisted at all) instead
    of raising on the spot and discarding every problem already
    found; the remaining machines/sections are still checked, so
    one report names everything.  Other shape errors (a section
    or machine that is not an object) belong to later validation."""
    problems: list[str] = []

    def check(obj: dict, allowed: frozenset, where: str,
              *, known: frozenset = None, types=()) -> None:
        for key in obj:
            if isinstance(key, str) and key.startswith("_"):
                continue  # annotation, stripped before use
            if key in allowed:
                continue
            label = f"{where}.{key}" if where else f"{key}"
            if known is not None and key in known:
                problems.append(
                    f"{label} does not apply to provider type "
                    f"{'/'.join(sorted(types))} (generic_http only); "
                    "remove it or change the type -- nothing reads "
                    "it there")
                continue
            hint = ""
            if isinstance(key, str):
                close = difflib.get_close_matches(
                    key, sorted(known or allowed), n=1, cutoff=0.7)
                if close:
                    hint = f" (did you mean {close[0]!r}?)"
            problems.append(f"{label}{hint}")

    def effective_type(machine) -> str:
        provider = machine.get("provider") \
            if isinstance(machine, dict) else None
        if isinstance(provider, dict) and "type" in provider:
            raw = provider["type"]
        elif isinstance(data.get("platform"), dict) \
                and "type" in data["platform"]:
            raw = data["platform"]["type"]
        else:
            raw = "instabox"  # registry default
        return raw if raw in _CONFIG_PROVIDER_TYPES else ""

    check(data, _CONFIG_TOP_KEYS, "")
    for section, allowed in _CONFIG_SECTION_KEYS.items():
        value = data.get(section)
        if isinstance(value, dict):
            check(value, allowed, section)
    machines = data.get("machines")
    machine_list = machines if isinstance(machines, list) else []
    platform = data.get("platform")
    if "platform" in data and not isinstance(platform, dict):
        problems.append("platform must be an object")
    elif isinstance(platform, dict):
        fed = {t for t in (effective_type(m) for m in machine_list
                           if isinstance(m, dict)) if t}
        if not fed and not any(isinstance(m, dict)
                               for m in machine_list):
            raw = platform.get("type", "instabox")
            fed = {raw} if raw in _CONFIG_PROVIDER_TYPES else set()
        check(platform, _provider_keys_for(fed), "platform",
              known=_CONFIG_PROVIDER_KEYS, types=fed)
    for index, machine in enumerate(machine_list):
        if not isinstance(machine, dict):
            continue  # judged by the machine validation below
        mid = machine.get("id")
        where = (f"machines[{mid!r}]" if isinstance(mid, str)
                 else f"machines[{index}]")
        check(machine, _CONFIG_MACHINE_KEYS, where)
        if "provider" in machine:
            provider = machine["provider"]
            if not isinstance(provider, dict):
                problems.append(f"{where}.provider must be an object")
            else:
                ptype = effective_type(machine)
                types = {ptype} if ptype else set()
                check(provider, _provider_keys_for(types),
                      f"{where}.provider",
                      known=_CONFIG_PROVIDER_KEYS, types=types)
    if problems:
        raise ValueError(
            "config key problem(s): " + "; ".join(problems)
            + " -- unknown/inapplicable keys are refused at "
              "startup, never silently ignored (a typo or a key "
              "for the wrong provider type would otherwise leave "
              "the default running); fix the spelling, remove "
              "the key, or prefix an annotation key with '_' "
              "(e.g. _comment)")


# Bounded regular-file reads, ONE shared implementation for the
# keeper config and every state file (epoch / fence / keeper /
# runtime duty, entry, handover, node-health, counters, cover,
# startup stats, pending queue): ``O_NONBLOCK`` so opening a FIFO
# with no writer cannot hang the keeper, ``fstat`` refuses
# anything that is not a regular file and anything already over
# the cap BEFORE a byte is read, and the read stops at cap+1 so
# a file growing past the cap mid-read is refused whole instead
# of buffered unboundedly.  A symlink to a small regular file is
# fine (fstat judges the target).  Missing stays
# FileNotFoundError and genuine IO errors (permission, ...) stay
# OSError -- callers distinguish "new deployment" / fail-closed
# IO from corruption.  Non-regular / oversize / grew-past-cap is
# the caller's ``error_cls``: OSError for the config (startup
# config error), ``_BoundedStateReadError`` (a ValueError) for
# state files, so it routes into every loader's existing
# corrupt handling -- Fail-Closed corrupt errors in execute,
# warn-and-keep-memory in shadow, isolate-and-restart for the
# pending queue -- never a hang, never an unbounded buffer,
# never a silent reset.
MAX_CONFIG_BYTES = 1024 * 1024
# 1 MiB is far above any real state document here (counters,
# fence, duty/entry/cover records, handover + history,
# node-health, startup samples, the keeper ledger with its
# pruned tick set) and far above the ~8 KiB example config.
MAX_STATE_FILE_BYTES = 1024 * 1024
# The pending queue gets a deliberately WIDE cap: one payload
# may legitimately expand to ~100k (PENDING_QUEUE_MAX_PAYLOAD_
# EXPANDED_SIZE), keep_done defaults to 100 done items and
# pending items are never truncated, so a healthy queue file
# can be many MiB.  64 MiB still bounds the read (hundreds of
# max-size payloads) without isolating a legitimate queue.
PENDING_QUEUE_MAX_FILE_BYTES = 64 * 1024 * 1024


class _BoundedStateReadError(ValueError):
    """State file is not a small regular file (FIFO/device/
    directory/oversize): corrupt state, refused whole."""


def _read_bounded_regular_text(path, *, max_bytes: int, label: str,
                               error_cls, encoding: str = "utf-8") -> str:
    flags = os.O_RDONLY | getattr(os, "O_NONBLOCK", 0) \
        | getattr(os, "O_CLOEXEC", 0)
    fd = os.open(str(path), flags)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise error_cls(
                f"{path}: not a regular file; refusing to read "
                f"it as {label}")
        if st.st_size > max_bytes:
            raise error_cls(
                f"{path}: {st.st_size} bytes exceeds the "
                f"{max_bytes}-byte {label} cap")
        chunks = []
        total = 0
        while total <= max_bytes:
            chunk = os.read(fd, min(65536, max_bytes + 1 - total))
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
        if total > max_bytes:
            raise error_cls(
                f"{path}: grew past the {max_bytes}-byte "
                f"{label} cap while reading")
        return b"".join(chunks).decode(encoding)
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def _same_file_alias(a, b) -> bool:
    """True when two paths name one file: same realpath
    (covers ``./``/``..`` spellings and symlinked parents,
    existing or not) or, when both exist, the same inode
    (hardlinks).  Runtime-path alias checks (entry target vs
    config/env/state) share this one口径."""
    if os.path.realpath(a) == os.path.realpath(b):
        return True
    try:
        # stat, NOT lstat: a symlink to a file and a hardlink to
        # that same file name one inode, but lstat reports the
        # symlink's own inode and the alias slips through.
        sta, stb = os.stat(a), os.stat(b)
    except OSError:
        return False
    return (sta.st_dev, sta.st_ino) == (stb.st_dev, stb.st_ino)


def _read_state_text(path, *,
                     max_bytes: int = MAX_STATE_FILE_BYTES) -> str:
    """Bounded state-file text (see the shared-read comment
    above): non-regular/oversize raises _BoundedStateReadError
    (ValueError -> the loader's corrupt handling); missing /
    permission stay OSError for the caller to classify."""
    return _read_bounded_regular_text(
        path, max_bytes=max_bytes, label="state",
        error_cls=_BoundedStateReadError)


def _read_config_text(path: str | Path) -> str:
    return _read_bounded_regular_text(
        path, max_bytes=MAX_CONFIG_BYTES, label="config",
        error_cls=OSError, encoding="utf-8-sig")


def load_config(path: str | Path, *, allow_placeholders: bool = False) -> dict[str, Any]:
    """Load and validate the single config source (config.json).

    This is the ONE place machine/role/account and timing parameters
    are declared.  Derive the adapter's machine->account mapping and
    the sentinel's MACHINES table from the returned dict instead of
    hand-syncing three copies.  Secrets never live here (env only);
    ``keeper.fail_closed`` must stay true.  ``run_cap_tiers`` is the
    continuous-run cap ladder (120->240->480); ``cooldown_minutes``
    is the planning cooldown scalar, optionally refined by
    ``cooldown_tier_minutes`` when the platform escalates cooldowns.
    When both are set the planning scalar is the *maximum* of the
    explicit scalar and the worst tier -- never the smaller, more
    optimistic one -- and an invalid explicit scalar is an error,
    never silently overwritten by the tier value.
    The legacy key ``cooldown_tiers`` is accepted as an alias for
    ``run_cap_tiers`` (it always meant the cap ladder) -- but only
    on its own: setting BOTH keys is rejected Fail-Closed, even
    with equal values, because silently preferring one spelling
    would hide which ladder the operator meant to edit.
    Machine ``base_url`` validation mirrors the sentinel Worker's
    machine-table口径 (canonical form, strict ASCII/punycode
    hostname, no query/fragment, port 1..65535, ``account``
    label ``[A-Z0-9]{1,16}``, the same placeholder hosts) and
    duplicate canonical base_urls are
    rejected, and machine ids must match the sentinel/entry
    id口径 (1-128 chars, alphanumeric first, then
    alnum/``.``/``_``/``-``, never containing ``..``), so a
    config that loads here cannot produce a sentinel table
    the sentinel itself refuses on id/base_url grounds (the
    sentinel's 64-machine table cap is enforced when the
    table is generated, ``--generate-sentinel``: a larger
    fleet that never uses the sentinel still loads); every
    section
    present (``handover`` included) must be an object.
    Unknown keys are refused at every schema level (top level,
    sections, machines, provider/platform blocks; ``_``-prefixed
    annotation keys always allowed, generic_http-only keys
    refused where no generic_http machine reads them) so a typo
    cannot silently leave a default running.  The file itself is
    read bounded (regular file only, 1 MiB cap, O_NONBLOCK: a
    FIFO/device/oversize config is a clean OSError, never a hang
    or an unbounded buffer).  A UTF-8 BOM is tolerated
    (``utf-8-sig``: Windows editors write one, and refusing the
    whole config over it helps nobody).
    """
    data = _loads_strict(_read_config_text(path))
    if not isinstance(data, dict):
        raise ValueError("config must be a JSON object")
    _reject_unknown_config_keys(data)
    machines = data.get("machines")
    if not isinstance(machines, list) or len(machines) < 2:
        raise ValueError("config.machines must list at least 2 machines")
    seen: set[str] = set()
    seen_base_urls: dict[str, str] = {}
    canonical_machines: list[dict[str, Any]] = []
    for m in machines:
        if not isinstance(m, dict):
            raise ValueError("each machine must be an object")
        mid, role = m.get("id"), m.get("role")
        if (not isinstance(mid, str)
                or not _MACHINE_ID_RE.fullmatch(mid)
                or ".." in mid):
            raise ValueError(
                "machine id must be 1-128 chars, alphanumeric "
                "first, then [A-Za-z0-9._-], without '..' "
                f"(got {mid!r})")
        if mid in seen:
            raise ValueError(f"duplicate machine id {mid!r}")
        seen.add(mid)
        if role not in ("service", "coordinator"):
            raise ValueError(f"machine {mid!r} role must be service/coordinator")
        account = m.get("account")
        # Same label口径 as the sentinel's ACCOUNT_RE: an
        # over-long label would build a PROVIDER_CREDENTIAL_<label>
        # env name the sentinel table itself rejects.
        if account is not None and not (
                isinstance(account, str)
                and re.fullmatch(r"[A-Z0-9]{1,16}", account)):
            raise ValueError(
                f"machine {mid!r} account must be an "
                "[A-Z0-9]{1,16} env label")
        base = m.get("base_url", "")
        if not isinstance(base, str):
            raise ValueError(f"machine {mid!r} base_url must be a string")
        machine = dict(m)
        if base:
            # Format always validated (https, host, no
            # credentials/query/fragment, port 1..65535);
            # placeholder hosts only rejected for real configs.
            # The CANONICAL form is what the returned config (and
            # the derived sentinel table) carries, so every
            # consumer compares/probes the same spelling.
            canonical = _validate_https_url(
                base, f"machine {mid!r} base_url",
                allow_placeholder=allow_placeholders)
            # Two machine ids sharing one canonical base_url are
            # one physical machine wearing two names (the
            # sentinel rejects the same table): probing/waking
            # "the standby" would touch the duty machine itself
            # and align run clocks.  Compared AFTER
            # canonicalisation, so case/trailing-dot/:443/
            # trailing-slash spellings cannot slip past.
            if canonical in seen_base_urls:
                raise ValueError(
                    f"machines {seen_base_urls[canonical]!r} and "
                    f"{mid!r} share base_url {canonical!r}")
            seen_base_urls[canonical] = mid
            machine["base_url"] = canonical
        canonical_machines.append(machine)
    if sum(1 for m in machines if m["role"] == "service") < 2:
        raise ValueError("need at least 2 service machines")
    # provider.ready_url is PER-MACHINE only.  A platform-level
    # ready_url is refused outright: inherited, every machine
    # would probe ONE endpoint as its own app-ready signal
    # (probing "the standby" wakes whichever machine that URL
    # really is, and its 2xx says nothing about the standby);
    # overridden everywhere, it is dead config.  Either way it
    # must not load silently -- set ready_url per machine, or
    # rely on base_url + ready_path.  Per-machine values get
    # format/placeholder validation (same口径 as machine/
    # sentinel/entry URLs), canonical cross-machine dedup,
    # and a pointing-at-another-machine check: a ready_url
    # under ANOTHER machine's base_url prefix probes (wakes)
    # that machine, however plausible the path looks.  The
    # effective app_ready_url (ready_url or base+ready_path)
    # dedup lives in provider_registry.specs_from_config,
    # which sees the merged spec; "" is the unset spelling
    # and the operator's spelling is otherwise preserved.
    platform_block = data.get("platform")
    if isinstance(platform_block, dict) \
            and platform_block.get("ready_url") not in (None, ""):
        raise ValueError(
            "platform.ready_url is not allowed: a fleet-wide "
            "ready endpoint would be inherited as every "
            "machine's own app-ready probe (or be dead config "
            "where overridden); set provider.ready_url per "
            "machine, or use base_url + ready_path")
    seen_ready_urls: dict[str, str] = {}
    for machine in canonical_machines:
        provider = machine.get("provider")
        if not isinstance(provider, dict):
            continue
        ready_url = provider.get("ready_url")
        if ready_url is None or ready_url == "":
            continue
        canonical = _validate_https_url(
            ready_url,
            f"machine {machine['id']!r} provider.ready_url",
            allow_placeholder=allow_placeholders)
        if canonical in seen_ready_urls:
            raise ValueError(
                f"machines {seen_ready_urls[canonical]!r} and "
                f"{machine['id']!r} share provider.ready_url "
                f"{canonical!r}: one endpoint cannot be two "
                "machines' app-ready probe")
        seen_ready_urls[canonical] = machine["id"]
        # Longest base_url prefix wins, so path-routed fleets
        # on one host (https://host/a, https://host/b) judge
        # https://host/a/readyz as machine-a's, while
        # https://host/b/readyz on machine-a is refused.
        owner = None
        for other in canonical_machines:
            base = other.get("base_url") or ""
            if base and (canonical == base
                         or canonical.startswith(base + "/")):
                if owner is None or len(base) > len(owner[1]):
                    owner = (other["id"], base)
        if owner is not None and owner[0] != machine["id"]:
            raise ValueError(
                f"machine {machine['id']!r} provider.ready_url "
                f"{canonical!r} points at machine {owner[0]!r} "
                f"(under its base_url {owner[1]!r}); probing it "
                "would wake that machine and report ITS "
                "readiness as this machine's")
    # Sections present but of the wrong type (list/null/string) are
    # config errors, never silently treated as empty.
    for section in ("keeper", "pad_skip", "platform", "rotation",
                    "sentinel", "entry", "handover"):
        if section in data and not isinstance(data[section], dict):
            raise ValueError(f"config.{section} must be an object")
    keeper = data.get("keeper") or {}
    if keeper.get("fail_closed", True) is not True:
        raise ValueError("keeper.fail_closed must stay true")
    if "holder_id" in keeper and (
            not isinstance(keeper["holder_id"], str)
            or (keeper["holder_id"]
                and keeper["holder_id"] != keeper["holder_id"].strip())
            or len(keeper["holder_id"]) > 256):
        # The holder id is the fencing identity: "" is the
        # documented unset spelling, but a non-string / padded
        # value loading cleanly here only fails (or worse,
        # silently differs) at the keeper boundary.
        raise ValueError(
            "keeper.holder_id must be a trimmed string "
            "of at most 256 chars (\"\" = unset)")
    for machine in canonical_machines:
        provider = machine.get("provider")
        if isinstance(provider, dict) and "type" in provider \
                and provider["type"] not in _CONFIG_PROVIDER_TYPES:
            raise ValueError(
                f"machine {machine['id']!r} provider.type must be "
                "instabox or generic_http")
    out = dict(data)
    out["machines"] = canonical_machines
    if "run_cap_tiers" in data and "cooldown_tiers" in data:
        raise ValueError(
            "config must not set both run_cap_tiers and its legacy "
            "alias cooldown_tiers; keep only run_cap_tiers")
    tiers = data.get("run_cap_tiers", data.get("cooldown_tiers"))
    if tiers is not None:
        if (not isinstance(tiers, list) or not tiers
                or any(not 0 < _finite(t, "run_cap_tiers")
                       <= MAX_TIMING_MINUTES for t in tiers)
                or any(b <= a for a, b in zip(tiers, tiers[1:]))):
            raise ValueError(
                "run_cap_tiers must be a non-empty strictly ascending list")
        out["run_cap_tiers"] = [float(t) for t in tiers]
        out.pop("cooldown_tiers", None)
    # Validate the explicit scalar BEFORE merging tiers: merging
    # first would mask an invalid scalar (negative / non-number /
    # null / huge int) by overwriting it with the tier value.
    cooldown_scalar: Optional[float] = None
    if "cooldown_minutes" in data:
        cooldown_scalar = _finite(
            data["cooldown_minutes"], "cooldown_minutes")
        if not 0 <= cooldown_scalar <= MAX_TIMING_MINUTES:
            raise ValueError(
                f"cooldown_minutes must be in "
                f"[0, {MAX_TIMING_MINUTES:g}]")
    cd_tiers = data.get("cooldown_tier_minutes")
    if cd_tiers is not None:
        if (not isinstance(cd_tiers, list) or not cd_tiers
                or any(not 0 <= _finite(t, "cooldown_tier_minutes")
                       <= MAX_TIMING_MINUTES for t in cd_tiers)
                or cd_tiers != sorted(cd_tiers)):
            raise ValueError(
                "cooldown_tier_minutes must be a non-empty ascending list >= 0")
        out["cooldown_tier_minutes"] = [float(t) for t in cd_tiers]
        # Planning scalar = max(explicit scalar, worst tier), so
        # feasibility checks are honest in both directions: a
        # scalar above the worst tier is the operator's longer
        # planning cooldown and must not be shrunk to the tier.
        out["cooldown_minutes"] = max(
            out["cooldown_tier_minutes"]
            + ([] if cooldown_scalar is None else [cooldown_scalar]))
    for key in ("shift_minutes", "idle_pause_minutes", "run_cap_minutes"):
        if key in out:
            _bounded_minutes(out[key], key, lo=0, lo_open=True)
    for key in ("cooldown_minutes", "prewarm_minutes"):
        if key in out:
            _bounded_minutes(out[key], key, lo=0, lo_open=False)
    pad = (data.get("pad_skip") or {})
    for key in ("pad_minutes", "guard_minutes"):
        if key in pad:
            _bounded_minutes(pad[key], f"pad_skip.{key}",
                             lo=0, lo_open=False)
    # Per-machine / provider / platform cap overrides: same
    # bounds here as in the registry spec, so a giant override
    # is a config error at load, not only at spec build.
    cap_blocks = [(platform_block, "platform")] \
        if isinstance(platform_block, dict) else []
    for machine in canonical_machines:
        cap_blocks.append((machine, f"machine {machine['id']!r}"))
        if isinstance(machine.get("provider"), dict):
            cap_blocks.append(
                (machine["provider"],
                 f"machine {machine['id']!r} provider"))
    for block, where in cap_blocks:
        if "run_cap_minutes" in block:
            _bounded_minutes(block["run_cap_minutes"],
                             f"{where}.run_cap_minutes",
                             lo=0, lo_open=True)
        if "cooldown_minutes" in block:
            _bounded_minutes(block["cooldown_minutes"],
                             f"{where}.cooldown_minutes",
                             lo=0, lo_open=False)
    platform = data.get("platform") or {}
    if platform.get("type", "instabox") not in ("instabox", "generic_http"):
        raise ValueError("platform.type must be instabox or generic_http")
    rotation = data.get("rotation") or {}
    if "anchor_epoch" in rotation and not 0 <= _finite(
            rotation["anchor_epoch"], "rotation.anchor_epoch") \
            <= 4102444800:  # 2100-01-01, runtime's bound
        raise ValueError(
            "rotation.anchor_epoch must be epoch seconds in "
            "[0, 4102444800] (2100-01-01)")
    if "suspend_after_minutes" in keeper:
        _bounded_minutes(keeper["suspend_after_minutes"],
                         "keeper.suspend_after_minutes",
                         lo=0, lo_open=True)
    if "api_timeout_seconds" in keeper and not 0 < _finite(
            keeper["api_timeout_seconds"],
            "keeper.api_timeout_seconds") <= 30:
        raise ValueError(
            "keeper.api_timeout_seconds must be in (0, 30]")
    if "max_consecutive_failures" in keeper:
        max_fail = keeper["max_consecutive_failures"]
        if isinstance(max_fail, bool) \
                or not isinstance(max_fail, int) \
                or not 1 <= max_fail <= 100_000:
            raise ValueError(
                "keeper.max_consecutive_failures must be an "
                "integer in [1, 100000]")
    # Handover timings were previously validated only by the
    # runtime runner, with no upper bound: drain/entry/
    # fault-exclude/startup-margin giants load cleanly here
    # and then disable suspend/cover/retry for geological
    # time.  Bound them at load (runtime re-checks the same
    # caps for hand-built configs).
    handover = data.get("handover") or {}
    if "enabled" in handover \
            and not isinstance(handover["enabled"], bool):
        raise ValueError("handover.enabled must be true/false")
    for key, hi, lo_open in (
            ("drain_seconds", MAX_HANDOVER_DRAIN_SECONDS, False),
            ("entry_timeout_seconds",
             MAX_HANDOVER_TIMEOUT_SECONDS, True),
            ("startup_margin_seconds",
             MAX_HANDOVER_TIMEOUT_SECONDS, False)):
        if key in handover:
            v = _finite(handover[key], f"handover.{key}")
            if (v <= 0 if lo_open else v < 0) or v > hi:
                raise ValueError(
                    f"handover.{key} must be in "
                    f"{'(0' if lo_open else '[0'}, {hi:g}] seconds")
    if "fault_exclude_minutes" in handover:
        _bounded_minutes(handover["fault_exclude_minutes"],
                         "handover.fault_exclude_minutes",
                         lo=0, lo_open=False)
    # tick_seconds floor is 5s everywhere (config here, runtime
    # KeeperRunner/run, keeper --interval): a sub-5s tick hammers
    # the platform API every tick (get_state for the whole fleet)
    # and can keep resting machines looking active.
    if "tick_seconds" in keeper and not 5 <= _finite(
            keeper["tick_seconds"], "keeper.tick_seconds") <= 3600:
        raise ValueError(
            "keeper.tick_seconds must be >= 5 and <= 3600")
    sentinel = data.get("sentinel") or {}
    if "enabled" in sentinel and not isinstance(sentinel["enabled"], bool):
        raise ValueError("sentinel.enabled must be true/false")
    if sentinel.get("base_url"):
        # Format always; placeholder rejected when actually
        # enabled.  Canonical form written back: the keeper
        # appends /heartbeat to this base, so a query/fragment/
        # trailing-slash spelling must not reach it.
        out["sentinel"] = dict(sentinel)
        out["sentinel"]["base_url"] = _validate_https_url(
            sentinel["base_url"], "sentinel.base_url",
            allow_placeholder=allow_placeholders or not sentinel.get("enabled"))
    elif sentinel.get("enabled"):
        raise ValueError("sentinel.enabled needs a real https base_url")
    for section in ("sentinel", "entry"):
        token_env = (data.get(section) or {}).get("token_env")
        # entry.token_env "" is the documented "webhook needs no
        # auth" spelling (runtime honours it); sentinel has no such
        # mode, so "" stays invalid there.
        if section == "entry" and token_env == "":
            continue
        if token_env is not None and (
                not isinstance(token_env, str)
                or not re.fullmatch(r"[A-Z][A-Z0-9_]*", token_env)):
            raise ValueError(
                f"{section}.token_env must be an env var name"
                + (' or "" for no auth' if section == "entry" else ""))
    entry = data.get("entry") or {}
    if entry.get("webhook_url"):
        # Same format/placeholder口径 as every other URL field
        # (query/fragment/port-0 refused), but the operator's
        # spelling is preserved: a webhook endpoint's trailing
        # slash can be significant to its server, unlike a base
        # URL paths are appended to.
        _validate_https_url(entry["webhook_url"], "entry.webhook_url",
                            allow_placeholder=allow_placeholders)
    target_file = entry.get("target_file")
    if target_file is not None and not isinstance(target_file, str):
        raise ValueError("entry.target_file must be a string")
    out["machine_to_account"] = {
        m["id"]: m["account"] for m in canonical_machines
        if m.get("account")}
    out["sentinel_machines"] = [
        {"id": m["id"], "account": m.get("account"), "role": m["role"],
         "baseUrl": m.get("base_url", "")} for m in canonical_machines]
    return out


# ---------------------------------------------------------------------------
# Rotation / phase
# ---------------------------------------------------------------------------

def _check_ids(machine_ids: Sequence[str]) -> list[str]:
    if isinstance(machine_ids, (str, bytes)) \
            or not isinstance(machine_ids, Sequence):
        # A bare string would otherwise split into one-letter
        # "machine ids" and silently schedule a phantom fleet.
        raise ValueError("machine_ids must be a sequence of ids")
    ids = list(machine_ids)
    if len(ids) < 2:
        raise ValueError("need at least 2 machines for anti-cooldown rotation")
    if len(ids) > MAX_FLEET_MACHINES:
        raise ValueError(
            f"machine_ids must list at most {MAX_FLEET_MACHINES} machines")
    if any(not isinstance(mid, str) or not mid.strip()
           or mid != mid.strip() or len(mid) > 128 for mid in ids):
        raise ValueError(
            "machine ids must be non-empty trimmed strings "
            "of at most 128 chars")
    if len(set(ids)) != len(ids):
        raise ValueError("machine ids must be unique")
    return ids


def phase_offsets(machine_ids: Sequence[str], shift_minutes: float) -> dict[str, float]:
    """Duty-start phase offset per machine: ``index * shift_minutes``.

    Machine i starts its duty shift this many minutes into the
    N * shift cycle, so duty windows (and run clocks) are staggered
    by one full effective shift -- matching generate_rotation's
    start times and the README gantt.  (An earlier shift/N
    definition was metadata inconsistent with the rotation table.)
    """
    ids = _check_ids(machine_ids)
    shift = _bounded_minutes(
        shift_minutes, "shift_minutes", lo=0, lo_open=True)
    return {mid: i * shift for i, mid in enumerate(ids)}


def generate_rotation(
    machine_ids: Sequence[str],
    shift_minutes: float,
    rounds: int = 1,
    start_offset_minutes: float = 0.0,
) -> list[dict[str, Any]]:
    """Round-robin duty table for ``rounds`` full cycles.

    Each entry: duty machine, its phase offset, and the half-open
    ``[start, end)`` window in minutes relative to an arbitrary origin.
    """
    ids = _check_ids(machine_ids)
    shift_minutes = _bounded_minutes(
        shift_minutes, "shift_minutes", lo=0, lo_open=True)
    start_offset_minutes = _finite(
        start_offset_minutes, "start_offset_minutes")
    if abs(start_offset_minutes) > 1e15:
        raise ValueError(
            "start_offset_minutes is implausibly large")
    rounds = _pos_int(rounds, "rounds")
    if rounds * len(ids) > 100_000:
        # An unbounded table is a memory blow-up, not a plan.
        raise ValueError(
            "rotation table would exceed 100000 entries; "
            "reduce rounds or fleet size")
    offsets = phase_offsets(ids, shift_minutes)
    table: list[dict[str, Any]] = []
    index = 0
    for _ in range(rounds):
        for pos, mid in enumerate(ids):
            standby = ids[(pos + 1) % len(ids)]
            start = start_offset_minutes + index * shift_minutes
            table.append(
                {
                    "index": index,
                    "duty": mid,
                    "phase_offset_minutes": offsets[mid],
                    "start_minutes": start,
                    "end_minutes": start + shift_minutes,
                    "standby": standby,
                    "resting": [m for m in ids
                                if m not in (mid, standby)]
                    if len(ids) > 2 else [],
                }
            )
            index += 1
    return table


def generate_pool_rotation(
    machine_ids: Sequence[str],
    shift_minutes: float,
    rounds: int = 1,
    standby_count: int = 1,
) -> list[dict[str, Any]]:
    """Rotation for a service pool of >= 4 machines.

    One duty, ``standby_count`` warm standbys (the next in line, allowed
    a prewarm window only), everyone else resting and untouchable.
    With more machines the same shift length means each machine rests
    longer, so cooldown risk falls -- at the cost of more machines to
    keep configured and patched.
    """
    ids = _check_ids(machine_ids)
    if len(ids) < 4:
        raise ValueError("pool rotation is for >= 4 machines; use generate_rotation below that")
    standby_count = _pos_int(standby_count, "standby_count")
    if not 1 <= standby_count <= len(ids) - 2:
        raise ValueError("standby_count must leave at least one machine fully resting")
    base = generate_rotation(ids, shift_minutes, rounds=rounds)
    for entry in base:
        duty_pos = entry["index"] % len(ids)
        standby = [ids[(duty_pos + 1 + k) % len(ids)]
                   for k in range(standby_count)]
        standby_set = set(standby)
        entry["standby"] = standby
        entry["resting"] = [m for m in ids
                            if m != entry["duty"]
                            and m not in standby_set]
    return base


# ---------------------------------------------------------------------------
# Effective duty / PAD (pre-emptive avoidance of the run cap)
# ---------------------------------------------------------------------------

def eff_duty_minutes(
    shift_minutes: float,
    run_cap_minutes: float,
    pad_minutes: float = 15.0,
) -> float:
    """Usable duty length: the shift, shortened so handover finishes
    ``pad_minutes`` before the continuous-run cap forces a cooldown.

    PAD = Pre-emptive Avoidance Deadline.  When the cap ladder is still
    low (e.g. 120) and the nominal shift is 180, effective duty is
    ``120 - pad``; once the cap rises above ``shift + pad`` the full
    shift is usable.
    """
    shift_minutes = _bounded_minutes(
        shift_minutes, "shift_minutes", lo=0, lo_open=True)
    run_cap_minutes = _bounded_minutes(
        run_cap_minutes, "run_cap_minutes", lo=0, lo_open=True)
    pad_minutes = _bounded_minutes(
        pad_minutes, "pad_minutes", lo=0, lo_open=False)
    return max(0.0, min(float(shift_minutes), float(run_cap_minutes) - float(pad_minutes)))


def rotation_feasibility(
    machine_count: int,
    shift_minutes: float,
    run_cap_minutes: float,
    *,
    pad_minutes: float = 15.0,
    idle_pause_minutes: float = 30.0,
    prewarm_minutes: float = 5.0,
    cooldown_minutes: float = 60.0,
    margin_minutes: float = 10.0,
    scheduler_max_delay_minutes: float = 0.0,
    handover_minutes: float = 5.0,
) -> dict[str, Any]:
    """Check rotation parameters against the hard feasibility formulas.

    Returns effective duty, the resting window each machine gets, and a
    list of violated constraints (empty = feasible).  The formulas:

    * Resting window ``(N-1) * eff_duty - prewarm`` (off-duty time
      before prewarm wakes it) must exceed ``idle_pause + margin``
      or a machine is called back
      before it ever idle-pauses and its run clock never resets.
      At N=2 this is the binding constraint.
    * One machine's cooldown must be coverable by the others:
      ``cooldown <= (N-1) * eff_duty - prewarm``.  The prewarm term
      matters: the covering machine is woken ``prewarm`` minutes
      before its shift, so that much of the cover window is spent
      overlapping the outgoing duty rather than extending cover.
    * PAD must absorb keeper scheduling jitter:
      ``pad >= scheduler_max_delay + handover + margin`` when a delay
      estimate is supplied (e.g. GitHub Actions cron jitter).
    * Handover itself must fit inside one shift:
      ``handover < shift``.  A handover that takes a whole shift (or
      more) can never complete before the next rotation point, so
      every shift starts already behind.

    ``run_cap_minutes`` must be the *lowest* cap across machines: when
    caps differ (one machine tiered up after a cooldown), scheduling
    each machine by its own cap makes phases drift until they align.
    """
    machine_count = _pos_int(machine_count, "machine_count")
    if machine_count < 2:
        raise ValueError("need at least 2 machines")
    if machine_count > MAX_FLEET_MACHINES:
        # A huge int here used to OverflowError in
        # (N-1) * eff; a giant fleet is a config typo.
        raise ValueError(
            f"machine_count must be <= {MAX_FLEET_MACHINES}")
    bounded = {}
    for _name, _val in (("idle_pause_minutes", idle_pause_minutes),
                        ("prewarm_minutes", prewarm_minutes),
                        ("cooldown_minutes", cooldown_minutes),
                        ("margin_minutes", margin_minutes),
                        ("scheduler_max_delay_minutes", scheduler_max_delay_minutes),
                        ("handover_minutes", handover_minutes)):
        bounded[_name] = _bounded_minutes(
            _val, _name, lo=0, lo_open=False)
    idle_pause_minutes = bounded["idle_pause_minutes"]
    prewarm_minutes = bounded["prewarm_minutes"]
    cooldown_minutes = bounded["cooldown_minutes"]
    margin_minutes = bounded["margin_minutes"]
    scheduler_max_delay_minutes = \
        bounded["scheduler_max_delay_minutes"]
    handover_minutes = bounded["handover_minutes"]
    pad_minutes = _bounded_minutes(
        pad_minutes, "pad_minutes", lo=0, lo_open=False)
    eff = eff_duty_minutes(shift_minutes, run_cap_minutes, pad_minutes)
    rest_window = (machine_count - 1) * eff - prewarm_minutes
    problems: list[str] = []
    if not (math.isfinite(eff) and math.isfinite(rest_window)):
        # Defence in depth behind the input caps: a non-finite
        # derived window must read INFEASIBLE, never feasible
        # (inf comparisons made every constraint pass).
        problems.append(
            "non-finite effective duty/resting window: "
            "timing parameters are out of sane range")
    if eff <= 0:
        problems.append("effective duty is zero: pad at/above run cap")
    if rest_window <= idle_pause_minutes + margin_minutes:
        problems.append(
            "resting window too short to idle-pause and reset the run clock"
        )
    if cooldown_minutes > (machine_count - 1) * eff - prewarm_minutes:
        problems.append("cooldown longer than the other machines can cover")
    if scheduler_max_delay_minutes > 0 and pad_minutes < (
        scheduler_max_delay_minutes + handover_minutes + margin_minutes
    ):
        problems.append("pad too small for keeper scheduling jitter")
    if scheduler_max_delay_minutes > 0 and prewarm_minutes < (
        scheduler_max_delay_minutes + handover_minutes
    ):
        problems.append(
            "prewarm window too small for keeper scheduling jitter "
            "(prewarm >= scheduler max delay + resume/handover time)")
    if handover_minutes >= float(shift_minutes):
        problems.append(
            "handover not shorter than one shift "
            "(handover must finish within a single shift)")
    return {
        "feasible": not problems,
        "eff_duty_minutes": eff,
        "rest_window_minutes": rest_window,
        "problems": problems,
    }


def _state_age_ok(state_age_seconds, max_state_age_seconds) -> bool:
    """TOCTOU guard for snapshot-based gates: a state observed
    long ago must not authorise touching a machine now (it may
    have suspended/cooled since).  ``None`` age keeps the legacy
    contract -- the caller owns freshness -- but a supplied age
    is judged strictly: finite, non-negative, within the TTL."""
    if state_age_seconds is None:
        return True
    return (_is_finite_number(state_age_seconds)
            and _is_finite_number(max_state_age_seconds)
            and 0 <= state_age_seconds <= max_state_age_seconds
            and max_state_age_seconds > 0)


def safe_window_minutes(shift_minutes: float, pad_minutes: float = 45.0) -> float:
    """Middle-of-shift window where a coordinator may safely do heavy
    work (refreshes, backups): ``shift - 2 * pad``.

    This is the tight constraint at N=2: a 180-minute shift with a
    45-minute guard on each side leaves only 90 safe minutes, which
    conflicts with hourly jobs -- hence refresh delegation below.
    """
    shift = _bounded_minutes(
        shift_minutes, "shift_minutes", lo=0, lo_open=False)
    pad = _bounded_minutes(
        pad_minutes, "pad_minutes", lo=0, lo_open=False)
    return max(0.0, shift - 2.0 * pad)


def coordinator_deploy_window(
    minutes_into_shift: float,
    eff_duty: float,
    *,
    guard_minutes: float = 45.0,
    coordinator_state: Optional[str] = None,
    api_ok: bool = True,
    state_age_seconds: Optional[float] = None,
    max_state_age_seconds: float = 300.0,
) -> bool:
    """Whether pending work for the coordinator machine may be applied now.

    The coordinator never takes a duty shift, so the duty-window deploy
    rule ("apply pending when the machine becomes duty") would leave its
    pending items stuck forever.  Instead, coordinator deploys / heavy
    jobs run only in the middle of a shift: at least ``guard_minutes``
    after the last handover and at least ``guard_minutes`` before the
    next one, so coordinator activity can never align with a handover
    or wake a resting service machine.  Fail-Closed like everything
    else: unknown API state, or a coordinator whose state is unknown /
    cooldown / down, means wait.  A known-suspended coordinator may be
    resumed inside this window (that resume is the scheduled refresh
    window, not a probe); a running one is simply used.
    """
    if api_ok is not True:
        return False
    if not _state_age_ok(state_age_seconds, max_state_age_seconds):
        return False
    try:
        minutes_into_shift = _finite(minutes_into_shift, "minutes_into_shift")
        eff_duty = _bounded_minutes(
            eff_duty, "eff_duty", lo=0, lo_open=True)
        guard_minutes = _bounded_minutes(
            guard_minutes, "guard_minutes", lo=0, lo_open=False)
    except ValueError:
        return False
    if coordinator_state not in ("running", "suspended"):
        return False
    if eff_duty <= 2.0 * guard_minutes:
        return False
    return guard_minutes <= minutes_into_shift <= eff_duty - guard_minutes


def should_pad_handover(
    run_minutes: float,
    run_cap_minutes: float,
    pad_minutes: float = 15.0,
) -> bool:
    """True when the duty machine must hand over now to beat its cap.

    A pad at/above the cap is a misconfiguration, not "hand over at
    minute zero": clamp the threshold at 0 so the result is still
    monotone in run_minutes instead of trivially true for negatives.
    """
    run_minutes = _finite(run_minutes, "run_minutes")
    # A negative pad pushes the threshold past the cap itself --
    # the exact collision this function exists to prevent; a
    # giant cap/pad is a typo that would disable PAD for
    # geological time.  run_minutes itself stays unbounded: an
    # externally-woken machine really can be past any cap.
    pad_minutes = _bounded_minutes(
        pad_minutes, "pad_minutes", lo=0, lo_open=False)
    run_cap_minutes = _bounded_minutes(
        run_cap_minutes, "run_cap_minutes", lo=0, lo_open=True)
    return run_minutes >= max(0.0, run_cap_minutes - pad_minutes)


# ---------------------------------------------------------------------------
# may_touch: the Fail-Closed probing gate
# ---------------------------------------------------------------------------

def may_touch(
    state: Optional[str],
    *,
    api_ok: bool,
    is_duty: bool,
    minutes_into_shift: Optional[float] = None,
    eff_duty: Optional[float] = None,
    minutes_until_own_shift: Optional[float] = None,
    prewarm_minutes: float = 5.0,
    is_serving: bool = False,
    is_cover: bool = False,
    is_handover_candidate: bool = False,
    state_age_seconds: Optional[float] = None,
    max_state_age_seconds: float = 300.0,
) -> bool:
    """Decide whether probing / health-checking a machine is allowed.

    Rules (all must hold):
    * ``api_ok`` -- if the platform API is unreachable or its answer is
      unknown, Fail-Closed: touch nothing.  Guessing "probably asleep"
      and probing is exactly how resting machines get woken.
    * ``state == "running"`` -- never probe a suspended/cooldown/down
      or unknown-state machine; a probe may wake it.
    * The machine is relevant to this tick's service: the duty machine
      inside its effective-duty window, the next duty inside its
      prewarm window (the few minutes before handover where waking it
      is intentional), the machine actually serving (``is_serving``),
      a cover machine standing in for the duty (``is_cover``), or the
      candidate of an active handover (``is_handover_candidate``).
      A resting machine -- even one an outsider woke to ``running`` --
      is none of these and is never probed (A11).

    Resuming a machine on schedule is a separate, explicit keeper
    action -- it is not a "touch" and does not go through this gate.
    """
    if api_ok is not True:
        return False
    if not isinstance(is_duty, bool):
        return False
    if not all(isinstance(flag, bool) for flag in
               (is_serving, is_cover, is_handover_candidate)):
        return False
    if state != "running":
        return False
    if not _state_age_ok(state_age_seconds, max_state_age_seconds):
        return False
    for _v in (minutes_into_shift, eff_duty, minutes_until_own_shift, prewarm_minutes):
        if _v is not None and not _is_finite_number(_v):
            return False
    # A giant prewarm/eff window would make every resting
    # machine "inside its window" and touchable -- the exact
    # fake-sleep wake this gate exists to prevent.
    if not 0 <= prewarm_minutes <= MAX_TIMING_MINUTES:
        return False
    if eff_duty is not None and eff_duty > MAX_TIMING_MINUTES:
        return False
    if is_serving or is_cover or is_handover_candidate:
        return True
    if is_duty:
        if minutes_into_shift is None or eff_duty is None:
            return False
        # Half-open [0, eff): at exactly eff the shift has ended and
        # the machine is outgoing/resting -- probing it then is the
        # fake-sleep wake this gate exists to prevent.
        return eff_duty > 0 and 0.0 <= minutes_into_shift < eff_duty
    if minutes_until_own_shift is None:
        return False
    return 0.0 <= minutes_until_own_shift <= prewarm_minutes


def _fsync_dir_best_effort(directory: Path) -> None:
    """fsync a directory so a rename/creation inside it is durable.

    Best-effort after a successful ``os.replace``: reporting failure
    at that point would tear caller state (disk updated, memory not)
    and invite a duplicate retry, which is worse than the small
    durability window on filesystems that reject directory fsync.
    """
    try:
        dir_fd = os.open(str(directory), os.O_DIRECTORY)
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


def _atomic_write_text(path: Path, text: str) -> None:
    # Collect every ancestor this call creates: fsyncing only
    # the immediate parent's parent leaves a freshly created
    # intermediate directory entry itself non-durable, so a
    # crash can lose the whole subtree (and the state in it)
    # even though the file write was fsynced.
    missing = []
    ancestor = path.parent
    while not ancestor.exists():
        missing.append(ancestor)
        if ancestor.parent == ancestor:
            break
        ancestor = ancestor.parent
    path.parent.mkdir(parents=True, exist_ok=True)
    for created in missing:
        _fsync_dir_best_effort(created.parent)
    fd, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix=f".{path.name}.", suffix=".tmp")
    try:
        # mkstemp already creates 0o600; set it explicitly so
        # the state file never exists with wider permissions
        # than intended, whatever the platform/umask does.
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush(); os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    except BaseException:
        try: os.unlink(tmp_name)
        except OSError: pass
        raise
    _fsync_dir_best_effort(path.parent)


def _atomic_write_json(path: Path, payload: Any) -> None:
    # allow_nan=False: NaN/Infinity must never reach disk,
    # where they would poison every later comparison.  The
    # pending queue does NOT come through here: its payload
    # integers may exceed this process's int<->str digit
    # limit, so it encodes via _queue_json_text (chunked)
    # into _atomic_write_text instead.
    text = json.dumps(payload, ensure_ascii=False, indent=2,
                      allow_nan=False)
    if len(text.encode("utf-8")) > MAX_STATE_FILE_BYTES:
        # Every reader of these state files caps at
        # MAX_STATE_FILE_BYTES: writing past it would create a
        # file the next load refuses as corrupt -- fail here,
        # before the replace, with memory and disk still in
        # agreement, instead of poisoning the state.
        raise ValueError(
            f"state payload for {path} exceeds the "
            f"{MAX_STATE_FILE_BYTES}-byte state cap; refusing "
            "to write a file no loader could read back")
    _atomic_write_text(path, text)


# ---------------------------------------------------------------------------
# Refresh placement: 2 machines delegate to duty, >= 3 use coordinator
# ---------------------------------------------------------------------------

def refresh_plan(service_count: int) -> dict[str, Any]:
    """Where periodic refresh jobs should run for a given fleet size.

    N=2 has no spare machine for a coordinator and the safe window is
    too tight for hourly work, so light refreshes are delegated to the
    duty machine itself, guarded by a per-shift epoch (see
    ``RefreshEpoch``) so a handover cannot make two machines run the
    same refresh.  Heavy / infrequent jobs still wait for the safe
    window.  N>=3 can afford a coordinator machine that runs refreshes
    inside the duty machine's safe window.
    """
    service_count = _pos_int(service_count, "service_count")
    if service_count < 2:
        raise ValueError("need at least 2 service machines")
    if service_count == 2:
        return {
            "mode": "duty_local",
            "light_refresh_owner": "duty",
            "heavy_refresh_owner": "duty_safe_window",
            "epoch_guard": True,
            "note": "no coordinator; epoch prevents double-run across handover",
        }
    return {
        "mode": "coordinator",
        "light_refresh_owner": "coordinator",
        "heavy_refresh_owner": "coordinator_safe_window",
        "epoch_guard": True,
        "note": "coordinator must still respect may_touch for resting machines",
    }


def _resolve_state_path(path, *, require_existing: bool = False,
                        label: str = "state") -> Path:
    """Canonical state-file path, alias-safe.

    Resolved once at construction (like PendingQueue): a
    relative path keeps naming the same file after a chdir,
    and symlink/``..`` aliases of one file share one lockfile
    instead of splitting into two racers.  A DANGLING symlink
    is refused: its target was deleted, and treating it as
    "new deployment" would silently reset the guard to zero
    and re-run/re-issue everything it existed to prevent.
    ``require_existing`` additionally refuses a plain missing
    file, for deployments that have already initialised state
    and must never silently reset after a wiped state dir.
    """
    raw = Path(path)
    if raw.is_symlink() and not raw.exists():
        raise RuntimeError(
            f"{label} state path {raw} is a dangling symlink; "
            "refusing to reset state to a fresh deployment")
    resolved = raw.resolve()
    if require_existing and not resolved.exists():
        raise FileNotFoundError(
            f"{label} state file {resolved} does not exist "
            "and require_existing is set; refusing to reset "
            "state to a fresh deployment")
    return resolved


@dataclass
class RefreshEpoch:
    """Epoch guard for duty-local refreshes (the N=2 pattern).

    Each shift has a monotonically increasing epoch.  A refresh for
    epoch E may run only on the machine that owns epoch E and only if
    it has not already run for E.  After handover the old duty's epoch
    is stale, so a late timer on the old machine is rejected instead
    of double-running.

    Use ``claim()`` to run a job: it checks-and-marks atomically
    under the cross-process lock.  The older two-step
    ``should_run()`` + ``mark_ran()`` pair releases the lock between
    check and mark, so two processes can both pass ``should_run``;
    it is kept for compatibility/diagnostics only.

    Missing-file semantics: a missing state file at construction
    means "new deployment" and is created immediately (under lock).
    If the file later disappears, operations raise instead of
    silently resetting to epoch 0 -- a reset would re-run refreshes.
    The state directory must therefore be persistent; pointing this
    at a tmpfs that clears on reboot defeats the guard.
    """

    current_epoch: int = 0
    owner: Optional[str] = None
    state_path: Optional[str] = None
    require_existing: bool = field(default=False, kw_only=True)
    _ran: set[tuple[int, str]] = field(default_factory=set)
    _lock: threading.RLock = field(default_factory=threading.RLock, repr=False)
    _state_established: bool = field(default=False, repr=False)

    # One shift per second for ~31 years; past this the epoch
    # is corrupt/forged, and begin_shift refuses rather than
    # wrapping or growing without bound.  Jobs per epoch are
    # likewise capped so the state file cannot outgrow the
    # 1 MiB state cap and lock the guard out on next load.
    MAX_EPOCH = 1_000_000_000
    MAX_JOBS_PER_EPOCH = 10_000

    def __post_init__(self) -> None:
        if isinstance(self.current_epoch, bool) or not isinstance(self.current_epoch, int) or not 0 <= self.current_epoch <= self.MAX_EPOCH:
            raise ValueError(
                "current_epoch must be an integer in "
                f"[0, {self.MAX_EPOCH}]")
        if self.owner is not None and (
                not isinstance(self.owner, str) or not self.owner.strip()
                or len(self.owner) > 128):
            raise ValueError(
                "owner must be a non-empty string of at most "
                "128 chars or None")
        if not isinstance(self.require_existing, bool):
            raise ValueError("require_existing must be a bool")
        if self.state_path:
            self.state_path = str(_resolve_state_path(
                self.state_path,
                require_existing=self.require_existing,
                label="epoch"))
            # Construction reads/creates state under the flock, so two
            # processes starting together cannot both see "missing"
            # and diverge.
            with self._lock, self._flock():
                if Path(self.state_path).exists():
                    self._load_locked()
                else:
                    self._persist()
                self._state_established = True

    def _load_locked(self) -> None:
        """Read+validate state file.  Caller must hold the flock."""
        data = _loads_strict(_read_state_text(self.state_path))
        if not isinstance(data, dict):
            raise ValueError("corrupt epoch state; expected JSON object")
        epoch = data.get("current_epoch")
        if isinstance(epoch, bool) or not isinstance(epoch, int) or not 0 <= epoch <= self.MAX_EPOCH:
            raise ValueError("corrupt epoch state; refusing to reset")
        owner = data.get("owner")
        if owner is not None and (not isinstance(owner, str) or not owner.strip() or len(owner) > 128):
            raise ValueError("corrupt epoch state; bad owner")
        ran_raw = data.get("ran", [])
        if not isinstance(ran_raw, list) \
                or len(ran_raw) > self.MAX_JOBS_PER_EPOCH:
            raise ValueError("corrupt epoch state; ran must be a list")
        ran: set[tuple[int, str]] = set()
        for entry in ran_raw:
            if (not isinstance(entry, (list, tuple)) or len(entry) != 2
                    or isinstance(entry[0], bool)
                    or not isinstance(entry[0], int)
                    or entry[0] < 0 or entry[0] > epoch
                    or not isinstance(entry[1], str) or not entry[1]
                    or len(entry[1]) > 256):
                # A ran entry from a future epoch would poison the
                # guard (that job could never run when its epoch
                # arrives); anything malformed refuses to load.
                raise ValueError("corrupt epoch state; bad ran entry")
            if entry[0] == epoch:
                ran.add((entry[0], entry[1]))
        # Commit only after every field validated.
        self.current_epoch, self.owner, self._ran = epoch, owner, ran

    def _persist(self, epoch=None, owner=None, ran=None) -> None:
        if not self.state_path:
            return
        epoch = self.current_epoch if epoch is None else epoch
        ran = self._ran if ran is None else ran
        _atomic_write_json(Path(self.state_path), {
            "current_epoch": epoch,
            "owner": self.owner if owner is None else owner,
            # Only the current epoch can ever run again; older entries
            # are pruned so the set/file cannot grow without bound.
            "ran": sorted([list(x) for x in ran if x[0] == epoch]),
        })

    def _flock(self):
        return _file_lock(Path(self.state_path)) if self.state_path else contextlib.nullcontext()

    def _reload_locked(self) -> None:
        if not self.state_path:
            return
        if not Path(self.state_path).exists():
            if self._state_established:
                raise RuntimeError(
                    "epoch state file disappeared; refusing to reset "
                    "to epoch 0 (would double-run refreshes)")
            return
        # Reload unconditionally under the lock: another process may
        # have begun a shift or claimed a job since we last looked.
        # (The file is the truth; memory is only a cache.)
        self._load_locked()

    def begin_shift(self, owner: str) -> int:
        if not isinstance(owner, str) or not owner.strip() \
                or len(owner) > 128:
            raise ValueError(
                "owner must be a non-empty string of at most "
                "128 chars")
        with self._lock, self._flock():
            self._reload_locked()
            if self.current_epoch >= self.MAX_EPOCH:
                raise RuntimeError(
                    "refresh epoch space exhausted; rotate the "
                    "fleet epoch manually")
            new_epoch = self.current_epoch + 1
            new_ran = {x for x in self._ran if x[0] == new_epoch}
            # Write first, commit memory after: a failed write must
            # not leave memory ahead of disk (state tearing).
            self._persist(new_epoch, owner, new_ran)
            self.current_epoch, self.owner, self._ran = new_epoch, owner, new_ran
            return self.current_epoch

    def _should_run_locked(self, machine_id: str, epoch: int, job: str) -> bool:
        if (not isinstance(machine_id, str) or not machine_id
                or len(machine_id) > 128
                or not isinstance(job, str) or not job
                or len(job) > 256
                or isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0
                or epoch != self.current_epoch or machine_id != self.owner):
            return False
        return (epoch, job) not in self._ran

    def should_run(self, machine_id: str, epoch: int, job: str) -> bool:
        """Diagnostic check only -- NOT atomic with a later mark.

        Prefer ``claim()``.  Cross-process: another keeper may have
        begun a shift or claimed this job; stale memory must not
        re-run it, so this reloads under the lock.
        """
        with self._lock, self._flock():
            self._reload_locked()
            return self._should_run_locked(machine_id, epoch, job)

    def claim(self, machine_id: str, epoch: int, job: str) -> bool:
        """Atomically check-and-mark a refresh job for this epoch.

        Returns True exactly once per (epoch, job) across threads
        and processes sharing the state file; the caller that gets
        True owns running the job.  The mark is persisted before
        returning True, so a crash after claiming does not re-run
        (at-most-once: a crash mid-job loses that refresh rather
        than double-running it -- the safe direction here).
        """
        with self._lock, self._flock():
            self._reload_locked()
            if not self._should_run_locked(machine_id, epoch, job):
                return False
            if len(self._ran) >= self.MAX_JOBS_PER_EPOCH:
                return False  # state-size guard, fail closed
            new_ran = set(self._ran) | {(epoch, job)}
            self._persist(ran=new_ran)  # write before committing memory
            self._ran = new_ran
            return True

    def mark_ran(self, machine_id: str, epoch: int, job: str) -> bool:
        """Compatibility alias for ``claim()`` (same atomic semantics)."""
        return self.claim(machine_id, epoch, job)


# ---------------------------------------------------------------------------
# Fencing tokens
# ---------------------------------------------------------------------------

class FencingArbiter:
    """Monotonic fencing-token arbitration.

    Only the holder of the current token may act.  Tokens only ever
    increase; a command carrying an older token is rejected, and a
    token above ``max_fence`` is rejected as corrupt/forged rather
    than adopted (adopting it would lock out every legitimate actor).
    """

    def __init__(self, max_fence: int = 1_000_000_000,
                 state_path: str | Path | None = None,
                 max_observe_jump: int = 1024,
                 require_existing: bool = False) -> None:
        if isinstance(max_fence, bool) or not isinstance(max_fence, int) or max_fence < 1:
            raise ValueError("max_fence must be a positive integer")
        if (isinstance(max_observe_jump, bool)
                or not isinstance(max_observe_jump, int)
                or max_observe_jump < 1):
            raise ValueError("max_observe_jump must be a positive integer")
        self.max_fence = max_fence
        # A peer token further than this ahead of ours is treated as
        # corrupt/forged, not adopted: adopting a huge jump would
        # lock out every legitimate actor (fence poisoning).  Real
        # takeovers advance the token by small steps.
        self.max_observe_jump = max_observe_jump
        self.current_token = 0
        self.current_holder: Optional[str] = None
        # Persistence is what makes fencing survive a keeper restart:
        # without it a restarted arbiter re-issues token 1 and a stale
        # coordinator holding the old token 1 is accepted again.
        # Missing file at construction = new deployment (created
        # under lock); disappearing later raises rather than
        # re-issuing token 1.
        if not isinstance(require_existing, bool):
            raise ValueError("require_existing must be a bool")
        self.state_path = (_resolve_state_path(
            state_path, require_existing=require_existing,
            label="fencing") if state_path else None)
        self._lock = threading.RLock()
        self._state_established = False
        # Last rejected observe() as (holder, token, reason):
        # a jump rejection is exactly the signal an operator
        # needs to start the resync procedure below, so it is
        # surfaced instead of vanishing into a bare False.
        self.last_observe_rejection: Optional[
            tuple[Any, Any, str]] = None
        if self.state_path:
            with self._locked():
                if self.state_path.exists():
                    self._reload_locked()
                else:
                    self._persist_locked()
                self._state_established = True

    def _locked(self):
        return _file_lock(self.state_path) if self.state_path else contextlib.nullcontext()

    def _reload_locked(self) -> None:
        if not self.state_path:
            return
        if not self.state_path.exists():
            if self._state_established:
                raise RuntimeError(
                    "fencing state file disappeared; refusing to "
                    "re-issue token 1")
            return
        data = _loads_strict(_read_state_text(self.state_path))
        if not isinstance(data, dict):
            raise ValueError("corrupt fencing state; expected JSON object")
        token = data.get("current_token")
        holder = data.get("current_holder")
        if isinstance(token, bool) or not isinstance(token, int) or not 0 <= token <= self.max_fence:
            raise ValueError("corrupt fencing state; refusing to reset token")
        if holder is not None and (not isinstance(holder, str) or not holder.strip() or len(holder) > 256):
            raise ValueError("corrupt fencing state; bad holder")
        if (token == 0) != (holder is None):
            raise ValueError(
                "corrupt fencing state; token/holder mismatch")
        if token < self.current_token:
            # The file went BACKWARDS (reset/tampered/restored
            # stale copy): silently keeping memory ahead would
            # let issue() overwrite it and mask a split-brain.
            raise RuntimeError(
                "fencing state regressed on disk; refusing to "
                "continue -- inspect/resync manually")
        if token == self.current_token and holder != self.current_holder:
            raise RuntimeError(
                "fencing state holder conflict at the same "
                "token; refusing to continue -- inspect/resync "
                "manually")
        if token > self.current_token:
            self.current_token = token
            self.current_holder = holder

    def _persist_locked(self, token=None, holder=None) -> None:
        if self.state_path:
            _atomic_write_json(self.state_path, {
                "current_token": self.current_token if token is None else token,
                "current_holder": self.current_holder if holder is None else holder})

    def current(self) -> tuple[int, Optional[str]]:
        """Thread+cross-process safe (token, holder) snapshot."""
        with self._lock, self._locked():
            self._reload_locked()
            return self.current_token, self.current_holder

    def headroom(self) -> int:
        """Tokens left before exhaustion (cross-process safe)."""
        with self._lock, self._locked():
            self._reload_locked()
            return self.max_fence - self.current_token

    def exhaustion_warning(self, threshold_tokens: int = 1000) -> bool:
        """True when headroom is at/below ``threshold_tokens``.

        Poll this (or watch for the RuntimeWarning issue()
        emits inside the threshold) so token exhaustion is an
        alerted maintenance event, not a surprise lockout."""
        if isinstance(threshold_tokens, bool) \
                or not isinstance(threshold_tokens, int) \
                or threshold_tokens < 0:
            raise ValueError(
                "threshold_tokens must be a non-negative integer")
        return self.headroom() <= threshold_tokens

    def resync(self, holder: str, token: int, *,
               expected_current: Optional[int] = None) -> bool:
        """Operator-confirmed resync past a rejected jump.

        observe() refuses a peer token further than
        ``max_observe_jump`` ahead (fence poisoning), but a
        legitimately long-offline arbiter would then be stuck
        stale forever with no recovery path.  This is that
        path -- and it is deliberately explicit: call it only
        after verifying the peer's (holder, token) out of band,
        never automatically on an observe() rejection (that
        would re-open the poisoning hole).  Forward-only,
        capped at ``max_fence``, optionally compare-and-swap
        on ``expected_current`` so a race with another resync
        fails instead of silently landing elsewhere."""
        if not isinstance(holder, str) or not holder.strip() \
                or len(holder) > 256:
            return False
        if isinstance(token, bool) or not isinstance(token, int) \
                or token < 1 or token > self.max_fence:
            return False
        if expected_current is not None and (
                isinstance(expected_current, bool)
                or not isinstance(expected_current, int)
                or expected_current < 0):
            return False
        with self._lock, self._locked():
            self._reload_locked()
            if expected_current is not None \
                    and expected_current != self.current_token:
                return False
            if token <= self.current_token:
                return False
            self._persist_locked(token, holder)  # disk first
            self.current_token, self.current_holder = token, holder
            self.last_observe_rejection = None
            return True

    def issue(self, holder: str) -> int:
        if not isinstance(holder, str) or not holder.strip() \
                or len(holder) > 256:
            raise ValueError(
                "holder must be a non-empty string of at most "
                "256 chars")
        with self._lock, self._locked():
            self._reload_locked()
            if self.current_token >= self.max_fence:
                raise RuntimeError("fencing token space exhausted; rotate the fleet epoch manually")
            new_token = self.current_token + 1
            self._persist_locked(new_token, holder)  # disk first
            self.current_token, self.current_holder = new_token, holder
            if self.max_fence - new_token <= 1000:
                warnings.warn(
                    "fencing token space nearly exhausted: "
                    f"{self.max_fence - new_token} tokens left; "
                    "plan a fleet-epoch rotation",
                    RuntimeWarning, stacklevel=2)
            return new_token

    def accept(self, holder: str, token: int) -> bool:
        """True only for the current holder presenting the current token."""
        if isinstance(token, bool) or not isinstance(token, int) or token < 1 or token > self.max_fence:
            return False
        with self._lock, self._locked():
            self._reload_locked()
            return token == self.current_token and holder == self.current_holder

    def observe(self, holder: str, token: int) -> bool:
        """Adopt a strictly newer token seen from a peer; reject stale,
        out-of-range, or implausibly-jumping tokens (fence poisoning:
        a forged far-future token would lock out legitimate actors)
        without changing state."""
        if isinstance(token, bool) or not isinstance(token, int) or token < 1 or token > self.max_fence:
            self.last_observe_rejection = (holder, token, "out_of_range")
            return False
        if not isinstance(holder, str) or not holder.strip() or len(holder) > 256:
            self.last_observe_rejection = (holder, token, "bad_holder")
            return False
        with self._lock, self._locked():
            self._reload_locked()
            if token <= self.current_token:
                self.last_observe_rejection = (holder, token, "stale")
                return False
            if token - self.current_token > self.max_observe_jump:
                self.last_observe_rejection = (holder, token, "jump")
                return False
            self._persist_locked(token, holder)  # disk first
            self.current_token, self.current_holder = token, holder
            self.last_observe_rejection = None
            return True


# ---------------------------------------------------------------------------
# Pending deployment queue
# ---------------------------------------------------------------------------

# Payload caps.  A payload is arbitrary caller JSON, so it cannot
# be schema-rebuilt like the fixed records elsewhere; the bounds
# are what keep every later deepcopy (pending/mark_done/enqueue
# return) and re-encode safe.  Depth alone is not enough:
# * The JSON decoder accepts nesting an order of magnitude deeper
#   than deepcopy tolerates, so an uncapped payload loads fine
#   and then crashes the first queue operation (depth cap).
# * A payload built by reusing one sub-object -- ``x = {"l": x,
#   "r": x}`` repeated -- is a shallow DAG with few unique nodes,
#   yet deepcopy's memo aside, JSON encoding (and the tree a
#   reload parses back) expands it exponentially: 30 doublings
#   are depth 31 but ~2**31 expanded nodes.  The same holds for
#   one long string referenced from many places, and for one
#   big integer: ``10**200000`` is a single node but re-encodes
#   to 200001 digits.  So the audit also counts the *expanded*
#   size: every occurrence of a node counts 1, every occurrence
#   of a string additionally counts its length (keys included --
#   they are re-encoded at every occurrence just like values),
#   and every occurrence of an integer additionally counts its
#   decimal digits (plus the sign).  100k units is far above any
#   real deployment payload and bounds one item's
#   re-encode/deepcopy to well under a megabyte of JSON even
#   with escaping.
PENDING_QUEUE_MAX_PAYLOAD_DEPTH = 64
# Item-count cap: the 64 MiB file cap alone permits ~500k tiny
# items, and every queue operation reloads/deep-copies under
# the flock -- that is an OOM/lock-contention wedge, not a
# deployment queue.  Enqueue refuses (never truncates) past
# this; a file already past it is isolated as corrupt.
PENDING_QUEUE_MAX_ITEMS = 10_000
# Isolated corrupt files kept for forensics.  Without a cap, a
# repeatedly-corrupting writer fills the disk 64 MiB at a time.
PENDING_QUEUE_MAX_CORRUPT_FILES = 5
PENDING_QUEUE_MAX_PAYLOAD_EXPANDED_SIZE = 100_000
# One integer may carry at most this many decimal digits (sign
# excluded) in a payload: Python's default int<->str
# conversion limit (4300 since 3.10.7/3.11).  Fixed, not read
# from ``sys.get_int_max_str_digits()``: the queue file is
# shared across processes, so its口径 must not depend on one
# process having raised (or lowered) its own limit -- and the
# queue honours the fixed cap in BOTH directions even when
# this process's limit is lower (``PYTHONINTMAXSTRDIGITS=640``
# is the minimum configurable value): integers up to the cap
# are parsed and encoded in chunks (see _parse_queue_int /
# _queue_json_text), never by raising the process limit --
# that is global state another thread may be relying on for
# exactly the hardening the operator lowered it for.  A
# longer integer is refused by the audit up front instead of
# wedging the queue on its first save/reload.  Chunking
# covers only the queue's own parse/encode: caller code in
# a 640-limit process that itself repr()/str()/json.dumps()
# a payload holding a >640-digit integer still trips the
# process limit -- truncate/redact before logging a
# pending() snapshot, or store such values as strings.
PENDING_QUEUE_MAX_PAYLOAD_INT_DIGITS = 4300
# Chunk width for those conversions: far below the 640-digit
# minimum configurable process limit, so converting one chunk
# can never trip it, however the process is configured.
_QUEUE_INT_CHUNK_DIGITS = 100
_QUEUE_INT_CHUNK_BASE = 10 ** _QUEUE_INT_CHUNK_DIGITS


class _OversizedQueueInt:
    """Sentinel for an on-disk queue integer over the digit cap.

    A plain ``json.loads`` refuses an integer over this
    process's int conversion limit outright (ValueError)
    BEFORE any field validation runs, so one such value --
    even a ``claim_expires_at`` the far-future rule would
    simply count as expired -- isolated the whole queue and
    every other pending item with it.  The queue loader
    therefore parses integers through ``_parse_queue_int``:
    at most ``PENDING_QUEUE_MAX_PAYLOAD_INT_DIGITS`` digits
    convert (in chunks, so a process limit lowered below
    the cap does not change the verdict), longer ones
    become this sentinel (sign + digit
    count only; the value itself is never materialised, capped
    or silently rewritten) and each field then classifies it:
    a positive ``claim_expires_at`` normalises to expired
    ``0.0``, a payload occurrence fails the payload audit
    (isolate-and-restart, original digits preserved in the
    isolated file), any other schema field fails its type
    check, and an unknown junk key is stripped with the rest
    of the junk.  The sentinel must never be retained in a
    loaded item or re-persisted -- every path above either
    normalises, rejects or strips it."""

    __slots__ = ("negative", "digits")

    def __init__(self, negative: bool, digits: int) -> None:
        self.negative = negative
        self.digits = digits

    def __repr__(self) -> str:  # never the (unmaterialised) value
        return (f"<oversized queue int: "
                f"{'-' if self.negative else ''}{self.digits} digits>")


def _parse_queue_int(token: str):
    """``parse_int`` for the queue file only (see the sentinel
    class above).  JSON integer tokens are ``-?(0|[1-9][0-9]*)``,
    so the digit count is the token length minus the sign; a
    >cap token is necessarily non-zero, so its sign alone
    decides the expiry classification.

    At most the cap converts EXACTLY, assembled from
    ``_QUEUE_INT_CHUNK_DIGITS``-digit chunks: ``int(token)``
    on the whole token raises when this process's limit was
    lowered below the token length (640 < 1000 <= 4300), and
    the queue file's fixed口径 must not shrink with it -- a
    1000-digit payload integer or ``claim_expires_at`` is
    in-cap here whatever ``PYTHONINTMAXSTRDIGITS`` says."""
    negative = token.startswith("-")
    digits = len(token) - (1 if negative else 0)
    if digits > PENDING_QUEUE_MAX_PAYLOAD_INT_DIGITS:
        return _OversizedQueueInt(negative, digits)
    body = token[1:] if negative else token
    value = 0
    for start in range(0, len(body), _QUEUE_INT_CHUNK_DIGITS):
        part = body[start:start + _QUEUE_INT_CHUNK_DIGITS]
        value = value * 10 ** len(part) + int(part)
    return -value if negative else value


def _int_decimal_text(value: int) -> str:
    """Exact decimal text of ``value``, chunked like the
    parser: ``str(value)`` / ``json.dump`` raise past this
    process's int-to-string limit, but an in-cap (<=4300
    digit) queue integer must re-encode exactly even at a
    640-digit process limit.  Each chunk converts at most
    ``_QUEUE_INT_CHUNK_DIGITS`` digits, so no single
    conversion can trip the limit."""
    if value == 0:
        return "0"
    negative = value < 0
    magnitude = -value if negative else value
    chunks = []
    while magnitude:
        magnitude, chunk = divmod(magnitude,
                                   _QUEUE_INT_CHUNK_BASE)
        chunks.append(chunk)
    parts = [str(chunks[-1])]
    parts.extend(f"{chunk:0{_QUEUE_INT_CHUNK_DIGITS}d}"
                 for chunk in reversed(chunks[:-1]))
    return ("-" if negative else "") + "".join(parts)


def _queue_json_text(items: Any) -> str:
    """The queue file's JSON text: byte-identical to
    ``json.dumps(items, ensure_ascii=False, indent=2,
    allow_nan=False)`` for the queue's schema/audited-payload
    types (list / dict with str keys / str / int / float /
    bool / None), except integers encode via
    ``_int_decimal_text`` so an in-cap integer survives a
    process limit lowered below its digit count -- the
    encode half of the fixed 4300-digit口径 (the parse half
    is ``_parse_queue_int``).  Anything outside those exact
    types raises TypeError instead of taking ``json``'s
    tuple/int-key coercions: the payload audit already
    refuses them, so reaching one here is a bug, and
    Fail-Closed beats silently writing a different value.
    Iterative (explicit action stack): payload depth is
    audited, but the encoder does not need to trust that."""
    out: list[str] = []
    # Actions: (is_text, payload, indent_level).  Text actions
    # append verbatim; value actions expand.  Pushed in
    # reverse so they pop in document order.
    stack: list[tuple[bool, Any, int]] = [(False, items, 0)]
    while stack:
        is_text, value, level = stack.pop()
        if is_text:
            out.append(value)
            continue
        value_type = type(value)
        if value is None:
            out.append("null")
        elif value_type is bool:
            out.append("true" if value else "false")
        elif value_type is int:
            out.append(_int_decimal_text(value))
        elif value_type is float:
            # json's own float spelling; allow_nan=False
            # raises ValueError on inf/NaN exactly as the
            # generic writer did.
            out.append(json.dumps(value, allow_nan=False))
        elif value_type is str:
            out.append(json.dumps(value, ensure_ascii=False))
        elif value_type is list:
            if not value:
                out.append("[]")
                continue
            inner = "\n" + "  " * (level + 1)
            actions: list[tuple[bool, Any, int]] = [
                (True, "[" + inner, 0)]
            for index, child in enumerate(value):
                if index:
                    actions.append((True, "," + inner, 0))
                actions.append((False, child, level + 1))
            actions.append(
                (True, "\n" + "  " * level + "]", 0))
            stack.extend(reversed(actions))
        elif value_type is dict:
            if not value:
                out.append("{}")
                continue
            inner = "\n" + "  " * (level + 1)
            actions = [(True, "{" + inner, 0)]
            for index, (key, child) in enumerate(
                    value.items()):
                if type(key) is not str:
                    raise TypeError(
                        "queue JSON keys must be strings, "
                        f"got {type(key).__name__}")
                if index:
                    actions.append((True, "," + inner, 0))
                actions.append((True, json.dumps(
                    key, ensure_ascii=False) + ": ", 0))
                actions.append((False, child, level + 1))
            actions.append(
                (True, "\n" + "  " * level + "}", 0))
            stack.extend(reversed(actions))
        else:
            raise TypeError(
                "queue JSON values must be list/dict/str/int/"
                f"float/bool/None, got {value_type.__name__}")
    return "".join(out)


def _decimal_digits_capped(value: int, cap: int) -> int:
    """Decimal digit count of ``value`` (sign excluded), exact when
    it is ``<= cap`` and ``cap + 1`` when it exceeds ``cap``.

    Never converts via ``str``: that raises past Python's
    int-to-string digit limit and materialises the whole digit
    string for an integer the audit is about to refuse anyway.
    A bit-length bound refuses astronomically large integers in
    O(1); near the cap an estimate from the bit length is
    corrected exactly against powers of ten (bounded by the cap,
    so the correction itself stays cheap)."""
    if cap < 1:
        return cap + 1
    magnitude = -value if value < 0 else value
    if magnitude < 10:
        return 1
    bits = magnitude.bit_length()
    if bits > 4 * (cap + 1):
        # magnitude >= 2**(4*cap+4) = 16**(cap+1) > 10**cap, so
        # it has more than ``cap`` digits without computing them.
        return cap + 1
    estimate = int(bits * 0.3010299956639812) + 1  # ~log10(2) * bits
    while 10 ** estimate <= magnitude:
        estimate += 1
    while 10 ** (estimate - 1) > magnitude:
        estimate -= 1
    return estimate if estimate <= cap else cap + 1


def _payload_children(container: Any):
    # Yields (child, is_key): key position is where the audit
    # enforces string keys, so it must survive the flattening.
    if type(container) is dict:
        for key, value in container.items():
            yield key, True
            yield value, False
    else:
        for value in container:
            yield value, False


def _payload_problem(
    root: Any,
    depth_limit: int = PENDING_QUEUE_MAX_PAYLOAD_DEPTH,
    expanded_limit: int = PENDING_QUEUE_MAX_PAYLOAD_EXPANDED_SIZE,
) -> Optional[str]:
    """Why ``root`` is not a storable payload, or None if it is.

    One iterative audit for everything that would make a payload
    explode, mutate or fail on a later deepcopy/re-encode/reload:

    * Depth over ``depth_limit`` or expanded size over
      ``expanded_limit`` (see the caps comment above).  Counting
      is per *occurrence*: a shared sub-object, string or big
      integer is re-traversed and re-counted at every place it
      appears, exactly as JSON encoding / a reload expands it --
      memoising shared structure here (as a pure depth audit
      can) is what let a shallow DAG through to explode later.
      Counting aborts the moment either cap is exceeded, so
      auditing a payload whose expansion is astronomical costs
      O(cap), never O(expansion), and the iterator stack stays
      O(depth) even for a very wide container.  Depth counts
      containers: a scalar is 0, ``{}`` is 1, ``{"a": {"b": 1}}``
      is 2; a cycle is unbounded depth/expansion.
    * Non-JSON types.  Values must be exactly dict/list/str/int/
      finite-float/bool/None and keys exactly str.  A tuple
      would silently reload as a list, an int/bool/None key
      would silently reload as a string (``{1: .., "1": ..}``
      even writes duplicate keys), a set/bytes/custom object
      fails only mid-save, and NaN/Infinity -- including the
      ``1e999`` a JSON file parses to ``inf`` -- poison every
      later comparison.  Exact builtin types, not subclasses:
      a subclass can override iteration/length to lie to this
      audit while the encoder still writes the real content,
      and exact types are what a reload produces anyway.
    * An integer over ``PENDING_QUEUE_MAX_PAYLOAD_INT_DIGITS``
      decimal digits (sign excluded), whether it arrives as a
      Python int at ``enqueue`` or as the loader's
      ``_OversizedQueueInt`` sentinel from disk: past the
      queue's fixed digit cap it is refused as-is -- never
      capped, truncated or otherwise silently rewritten
      into a different value.  (At or under the cap it
      round-trips exactly even when this process's own
      int<->str limit is lower: parse/encode are chunked.)
    * Lone surrogates in any string, key or value: they decode
      from ``\\ud800``-style escapes (or arrive in a Python str)
      but can never be written back as UTF-8.
    """
    total = 0
    ancestors: set[int] = set()
    # Exact digit counts of big ints already audited, by identity:
    # a DAG reusing one big int is re-counted at every occurrence
    # (the total still grows per occurrence) but its digits are
    # only measured once.  The payload keeps every audited object
    # alive for the whole audit, so ids cannot be recycled here.
    int_digits: dict[int, int] = {}
    # Frames: (child iterator, container id, container depth).
    stack: list[tuple[Any, int, int]] = []
    node: Any = root
    is_key = False
    depth = 1 if type(node) in (dict, list) else 0
    while True:
        total += 1
        if total > expanded_limit:
            return f"expanded size over {expanded_limit}"
        node_type = type(node)
        if is_key:
            if node_type is not str:
                return (f"payload keys must be strings, "
                        f"got {node_type.__name__}")
            total += len(node)
            if total > expanded_limit:
                return f"expanded size over {expanded_limit}"
            if _has_lone_surrogate(node):
                return "lone surrogate in payload key"
        elif node_type is str:
            total += len(node)
            if total > expanded_limit:
                return f"expanded size over {expanded_limit}"
            if _has_lone_surrogate(node):
                return "lone surrogate in payload string"
        elif node_type is _OversizedQueueInt:
            # From disk, over the digit cap by construction:
            # refuse, never adopt a capped/rewritten value.
            return (f"integer over "
                    f"{PENDING_QUEUE_MAX_PAYLOAD_INT_DIGITS} digits")
        elif node_type is int:
            # Digits (plus sign) at every occurrence, keys
            # included via the key branch above being str-only:
            # a big-int key is refused as a non-string key, and
            # a big numeric string key is counted by its length.
            allowance = expanded_limit - total - (1 if node < 0 else 0)
            digits = int_digits.get(id(node))
            if digits is None:
                digits = _decimal_digits_capped(node, allowance)
                if digits <= allowance and node.bit_length() > 60:
                    int_digits[id(node)] = digits
            if digits > PENDING_QUEUE_MAX_PAYLOAD_INT_DIGITS:
                # Over the fixed digit cap: refused here,
                # explicitly, instead of exploding at save
                # time (enqueue) or isolating on the next
                # load.  Checked before the
                # expanded-size verdict so the error names the
                # real limit whenever the count is known to
                # exceed it (digits is exact up to the
                # allowance, and allowance+1 past it).
                return (f"integer over "
                        f"{PENDING_QUEUE_MAX_PAYLOAD_INT_DIGITS} digits")
            if digits > allowance:
                return f"expanded size over {expanded_limit}"
            total += digits + (1 if node < 0 else 0)
        elif node_type is float:
            if not math.isfinite(node):
                return "payload floats must be finite"
        elif node_type in (dict, list):
            if depth > depth_limit:
                return f"depth over {depth_limit}"
            node_id = id(node)
            if node_id in ancestors:
                return "payload contains a cycle"
            ancestors.add(node_id)
            stack.append((_payload_children(node), node_id, depth))
        elif node_type is bool or node is None:
            pass
        else:
            return (f"payload values must be JSON types "
                    f"(dict/list/str/int/finite float/bool/None), "
                    f"got {node_type.__name__}")
        # Advance to the next unvisited occurrence, unwinding
        # finished containers (which also frees their ids, so a
        # shared sibling subtree is re-entered and re-counted).
        while stack:
            children, node_id, parent_depth = stack[-1]
            try:
                node, is_key = next(children)
            except StopIteration:
                stack.pop()
                ancestors.discard(node_id)
                continue
            depth = (parent_depth + 1
                     if type(node) in (dict, list)
                     else parent_depth)
            break
        else:
            return None


def _payload_exceeds_limits(
    root: Any,
    depth_limit: int = PENDING_QUEUE_MAX_PAYLOAD_DEPTH,
    expanded_limit: int = PENDING_QUEUE_MAX_PAYLOAD_EXPANDED_SIZE,
) -> bool:
    """True when ``root`` fails the payload audit for any reason
    (depth, expanded size, non-JSON type, lone surrogate)."""
    return _payload_problem(root, depth_limit, expanded_limit) is not None


def _validate_queue_target(target: Any) -> str:
    """The ONE target rule, shared by enqueue/pending/claim/load.

    A target is an identity: ``" machine-a "`` and ``"machine-a"``
    must never coexist as two targets (that would split the
    per-target supersede/order guarantees and let two deployments
    to the same machine run at once), so padded spellings are
    rejected everywhere -- never silently trimmed into a
    different item than the caller named, and a padded target on
    disk is corruption (isolate-and-restart), not a second
    spelling to adopt.  Internal whitespace stays allowed."""
    if (not isinstance(target, str) or not target.strip()
            or target != target.strip() or len(target) > 256
            or _has_lone_surrogate(target)):
        raise ValueError(
            "queue target must be a non-empty trimmed string "
            "of at most 256 chars without lone surrogates")
    return target


# Claim tokens are generated here (uuid4 hex), never chosen by
# callers, so the on-disk charset can be strict: printable ASCII
# with no whitespace, 1..256 chars.  Anything else on disk
# (non-ASCII, padded, control characters) is corruption -- in
# particular a non-ASCII token must never be adopted and then
# crash token comparison (hmac.compare_digest rejects non-ASCII
# str) at mark_done time, wedging the claimed item.
_CLAIM_TOKEN_RE = re.compile(r"[\x21-\x7e]{1,256}")

# Longest claim lease claim()/renew_claim() will ever issue, and
# the wall-clock skew tolerated when judging an on-disk expiry
# against it (the issuer's clock may be this far ahead of the
# observer's).  An expiry further out than now + max lease + skew
# cannot be a lease this queue issued: it is treated as already
# expired (see _claim_live), never as a claim that blocks the
# item for years.
_PENDING_CLAIM_MAX_LEASE_SECONDS = 30 * 86400
_PENDING_CLAIM_CLOCK_SKEW_SECONDS = 300.0


def _normalise_claim_expiry(value: Any) -> Optional[float]:
    """On-disk ``claim_expires_at`` as a representable float, or
    None when it is corruption (non-number, bool, negative,
    NaN/-inf).

    A POSITIVE expiry too large to represent -- a huge JSON
    integer (``10**400``: ``float()`` overflows; chunked
    parsing materialises it exactly up to the 4300-digit
    cap even at a lowered process limit), one over that cap
    (the loader's ``_OversizedQueueInt`` sentinel; a plain
    parse would have refused the whole file before this
    classification could run), or ``1e999``
    (parses to ``+inf``) -- is not corruption to isolate the
    whole queue over: by the far-future rule it cannot be a
    lease this queue issued, so it counts as already expired,
    exactly like a finite expiry past now + 30 days + skew.
    It is normalised to ``0.0`` (the epoch: expired for every
    ``now >= 0``, and representable, so the item can be
    re-persisted as valid JSON) while the claim TOKEN is
    retained untouched -- the holder can still complete /
    renew / release until a reclaim or supersede replaces it,
    same as an ordinary lapsed lease.  (A literal ``Infinity``
    / ``NaN`` token is not JSON and is still refused by
    ``_loads_strict`` before this ever runs.)"""
    if isinstance(value, _OversizedQueueInt):
        # Sign decides, exactly like the representable cases:
        # positive = far-future = already expired; negative =
        # corruption.
        return None if value.negative else 0.0
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if isinstance(value, float):
        if math.isfinite(value):
            return value if value >= 0 else None
        return 0.0 if value > 0 else None  # +inf expired; -inf/NaN corrupt
    if value < 0:
        return None
    try:
        return float(value)
    except OverflowError:
        return 0.0


class PendingQueue:
    """Durable queue of pending deployments / commands.

    Execution model -- SINGLE EXECUTOR: exactly one executor
    (one process/thread) may claim-and-execute items.  Producers
    may enqueue from several processes (the flock serialises
    them), but do not run two executors hoping the claim makes
    that safe: the claim token/lease below is a crash/race
    guard, not exactly-once.  An executor that crashes after
    its side effect but before ``mark_done``, or that runs past
    its lease, leaves the item reclaimable, so execution must
    be idempotent and the lease must exceed the worst-case
    execution time (or be renewed).  The executor loop is::

        item = queue.claim(lease_seconds=900)   # atomic, token+lease
        if item is not None:
            deploy(item["target"], item["payload"])   # idempotent
            queue.mark_done(item["id"], item["claim_token"])

    ``pending()`` is inspection only -- executing from a
    ``pending()`` snapshot without claiming reopens the
    two-executors / superseded-mid-flight races claim exists
    to close.  (``mark_done(id)`` without a token still works
    for a never-claimed item, for legacy callers; a claimed
    item can only be completed/released/renewed by presenting
    its current claim token.)

    Semantics that matter under failure:
    * Enqueueing for a target supersedes only that target's
      UNCLAIMED pending items (an expired claim counts as
      unclaimed); a live-claimed item is never superseded out
      from under its executor, and other targets are untouched.
      The newer item queues behind the claimed one and becomes
      claimable only after it completes -- per-target order is
      preserved, never two deployments to one target at once.
      A ``claim_expires_at`` further out than ``now`` + 30 days
      (the longest lease ever issued) + 300 s clock-skew
      allowance cannot be a lease this queue issued, so it
      counts as already expired -- reclaimable and
      supersedeable, not corruption to isolate and not a claim
      that wedges the item for years.  Exactly at that bound
      the claim is still live.  An expiry too large to even
      represent (``10**400``, ``1e999`` -> ``+inf``, or an
      integer over the fixed 4300-digit cap, which the loader
      caps into a sentinel instead of letting the JSON parser
      refuse the whole file; at or under the cap the loader
      parses in chunks, so a process int limit lowered to
      640 does not shrink the口径) is the
      same case, not corruption: it is normalised to ``0.0``
      (already expired, re-persistable) on load and the claim
      token is retained until a reclaim/supersede replaces
      it, so the holder can still complete in the meantime.
    * ``claim`` is atomic (thread lock + cross-process flock +
      disk-first persist): it stamps the oldest claimable item
      with a fresh claim token and a wall-clock lease expiry
      and returns it, or None.  Only the head item per target
      is claimable.  An expired claim may be reclaimed (new
      token; the old token then fails ``mark_done``).
    * The queue is never truncated to a max length -- silently dropping
      the oldest pending item loses a deployment.  (Bound it by
      alerting on length, not by discarding.)
    * Writes are atomic: unique temp file in the same directory,
      ``fsync`` the file, ``os.replace``, ``fsync`` the directory.
    * A corrupt queue file is isolated (renamed aside) and the queue
      restarts empty, instead of crashing the keeper or being silently
      overwritten -- the isolated file stays available for forensics.
    * Items are rebuilt from exactly ``{id, target, payload,
      status}`` plus, for a claimed pending item, its
      ``{claim_token, claim_expires_at}`` pair on load: unknown
      keys -- deeply nested junk included -- are stripped, never
      retained/deepcopied/re-persisted.  A half-present,
      malformed or duplicated claim pair is corruption (below),
      never silently dropped -- dropping it would make a
      live-claimed item look unclaimed and supersedeable.  The payload itself is caller JSON and cannot
      be schema-rebuilt, so it is audited (iteratively) instead:
      deeper than ``PENDING_QUEUE_MAX_PAYLOAD_DEPTH``, larger
      than ``PENDING_QUEUE_MAX_PAYLOAD_EXPANDED_SIZE`` once shared
      substructure/strings/big integers (counted by decimal
      digits, keys included) are counted at every occurrence (a
      shallow DAG expands exponentially on re-encode), carrying
      non-JSON types (non-string keys, tuples, non-finite floats,
      ...), carrying an integer over
      ``PENDING_QUEUE_MAX_PAYLOAD_INT_DIGITS`` (4300) decimal
      digits (refused as-is, never capped into a different
      value; at or under the cap it parses/encodes in
      chunks and round-trips exactly even when this
      process's int<->str limit is lowered below its digit
      count), or carrying lone surrogates is
      corruption and goes
      through isolate-and-restart, and ``enqueue`` refuses such a
      payload up front -- before touching the queue file --
      rather than storing a queue that explodes or mutates on
      its first deepcopy/re-encode.
    * Targets are identities and must be trimmed:
      ``enqueue``/``pending``/``claim`` all reject a padded,
      empty or lone-surrogate target (never silently trim it
      into another spelling), and a padded target on disk is
      corruption.  Claim tokens on disk must be printable ASCII
      without whitespace (``_CLAIM_TOKEN_RE``); a non-ASCII or
      padded token is corruption, and token comparison is done
      on UTF-8 bytes so presenting a non-ASCII token simply
      fails to match instead of raising.
    """

    def __init__(self, path: str | Path, keep_done: int = 100,
                 *, require_existing: bool = False) -> None:
        if isinstance(keep_done, bool) or not isinstance(keep_done, int) or not 0 <= keep_done <= PENDING_QUEUE_MAX_ITEMS:
            raise ValueError(
                "keep_done must be an integer in "
                f"[0, {PENDING_QUEUE_MAX_ITEMS}]")
        if not isinstance(require_existing, bool):
            raise ValueError("require_existing must be a bool")
        self.keep_done = keep_done
        self._lock = threading.RLock()
        # Resolve once, at construction: a relative path must
        # keep naming the same queue (and the same sibling
        # lockfile) after the process chdirs, and symlink / ``..``
        # aliases of one queue must not split into two queues
        # with two locks.  A dangling symlink is refused (its
        # target queue was deleted; silently starting empty
        # would drop deployments without a trace).
        self.path = _resolve_state_path(
            path, require_existing=require_existing, label="queue")
        self.items: list[dict[str, Any]] = []
        self.isolated_corrupt_path: Optional[Path] = None
        # Corruption is never silent: every isolation warns,
        # counts, and records the error for alerting callers.
        self.corrupt_isolation_count = 0
        self.last_corrupt_error: Optional[str] = None
        self._loaded_signature: Any = False  # False = never loaded
        with self._lock, self._locked():
            self._load()

    def _file_signature(self):
        try:
            st = os.stat(self.path)
        except FileNotFoundError:
            return None
        return (st.st_dev, st.st_ino, st.st_size,
                st.st_mtime_ns, st.st_ctime_ns)

    def _prune_corrupt_files(self, keep: Path) -> None:
        """Bound isolated-corrupt forensics to the newest
        PENDING_QUEUE_MAX_CORRUPT_FILES (``keep`` always kept)."""
        try:
            siblings = [
                q for q in self.path.parent.glob(
                    _glob.escape(self.path.name) + ".corrupt.*")
                if q != keep and q.is_file() and not q.is_symlink()]
        except OSError:
            return
        siblings.sort(key=lambda q: q.stat().st_mtime_ns,
                      reverse=True)
        for stale in siblings[PENDING_QUEUE_MAX_CORRUPT_FILES - 1:]:
            try:
                stale.unlink()
            except OSError:
                pass

    # -- persistence ---------------------------------------------------
    def _load(self) -> None:
        # Signature cache: every operation reloads under the
        # flock, and re-parsing a many-MiB queue each time is
        # the lock-contention/OOM wedge.  An unchanged file
        # (same inode/size/mtime/ctime -- ctime moves even if
        # mtime is forged back) is already in memory; any
        # cooperating writer replaces the file and changes it.
        signature = self._file_signature()
        if signature == self._loaded_signature:
            return
        if signature is None:
            self.items = []  # missing file = empty queue, no ghost items
            self._loaded_signature = None
            return
        try:
            # parse_int converts <=4300-digit integers exactly
            # (chunked: a lowered process int limit must not
            # shrink the fixed cap) and caps longer ones into
            # the _OversizedQueueInt sentinel so field
            # validation below can classify them (expiry ->
            # expired, payload -> audit refusal, other schema
            # fields -> type failure, unknown junk ->
            # stripped) instead of the parser refusing the
            # whole file -- and every unrelated pending item
            # -- up front.
            # Wide cap (PENDING_QUEUE_MAX_FILE_BYTES): a healthy
            # queue of max-size payloads is legitimately many
            # MiB; a FIFO/oversize file is corrupt and isolated
            # below, never hung on or buffered unboundedly.
            data = _loads_strict(
                _read_state_text(
                    self.path,
                    max_bytes=PENDING_QUEUE_MAX_FILE_BYTES),
                parse_int=_parse_queue_int)
            if not isinstance(data, list):
                raise ValueError("queue file is not a list")
            if len(data) > PENDING_QUEUE_MAX_ITEMS:
                raise ValueError(
                    f"queue file holds {len(data)} items, over "
                    f"the {PENDING_QUEUE_MAX_ITEMS}-item cap")
            seen_ids: set[str] = set()
            seen_claim_tokens: set[str] = set()
            items: list[dict[str, Any]] = []
            for item in data:
                # Per-field validation: a malformed item (missing /
                # duplicate id, bad status, non-object payload) is
                # corruption and goes through isolate-and-restart,
                # never silently trusted.
                if not isinstance(item, dict):
                    raise ValueError("queue item is not an object")
                item_id, target = item.get("id"), item.get("target")
                if (not isinstance(item_id, str) or not item_id
                        or len(item_id) > 256
                        or item_id in seen_ids
                        or item.get("status") not in ("pending", "done")
                        or not isinstance(item.get("payload"), dict)):
                    raise ValueError("queue item failed field validation")
                # Same trimmed-target rule as the public API: a
                # padded target on disk is corruption, never a
                # second spelling of the same machine.
                _validate_queue_target(target)
                # Claim pair: both fields or neither, only on a
                # pending item, token unique across the queue.
                # Anything else is corruption -- never strip a
                # malformed claim and present the item as
                # unclaimed (supersedeable / double-executable).
                has_token = "claim_token" in item
                has_expiry = "claim_expires_at" in item
                if has_token != has_expiry:
                    raise ValueError(
                        "queue item claim token/expiry half-present")
                if has_token:
                    token = item["claim_token"]
                    # Unrepresentably large positive expiry
                    # (10**400 / 1e999) normalises to 0.0 =
                    # already expired, token retained -- NOT
                    # corruption (see _normalise_claim_expiry).
                    normalised_expiry = _normalise_claim_expiry(
                        item["claim_expires_at"])
                    if (item.get("status") != "pending"
                            or not isinstance(token, str)
                            or not _CLAIM_TOKEN_RE.fullmatch(token)
                            or token in seen_claim_tokens
                            or normalised_expiry is None):
                        raise ValueError(
                            "queue item claim failed field validation")
                    seen_claim_tokens.add(token)
                # Audit the retained payload (iteratively, expanded
                # occurrences counted): over the depth/expanded-
                # size caps, non-JSON types (a ``1e999`` in the
                # file parses to a non-finite float) or lone
                # surrogates are corruption, isolated like any
                # other -- retaining them would crash/explode/
                # mutate on the first deepcopy or re-save instead.
                # (Lone surrogates anywhere in the document are
                # already refused by _loads_strict above; the
                # audit re-checks the retained payload so the
                # invariant does not depend on the parse path.)
                problem = _payload_problem(item["payload"])
                if problem is not None:
                    raise ValueError(
                        f"queue item payload rejected: {problem}")
                seen_ids.add(item_id)
                # Rebuilt from exactly the schema fields: unknown
                # keys (deeply nested junk included) are stripped
                # here, so they are never retained, deepcopied or
                # re-persisted by a later save.
                rebuilt = {"id": item_id, "target": target,
                           "payload": item["payload"],
                           "status": item["status"]}
                if has_token:
                    rebuilt["claim_token"] = item["claim_token"]
                    rebuilt["claim_expires_at"] = normalised_expiry
                items.append(rebuilt)
            self.items = items
            # Cache only if the file did not change under us
            # (a non-cooperating writer); otherwise the next
            # operation re-reads.
            self._loaded_signature = (
                signature if self._file_signature() == signature
                else False)
        except (ValueError, UnicodeDecodeError) as exc:
            # Only genuine corruption is isolated -- including a
            # non-regular/oversize queue file, whose bounded-read
            # error is a ValueError (_BoundedStateReadError).
            # OSError (permission, transient IO) propagates
            # fail-closed instead of quarantining a healthy queue
            # and losing deployments.
            isolated = self.path.with_name(
                f"{self.path.name}.corrupt.{uuid.uuid4().hex[:12]}"
            )
            try:
                os.replace(self.path, isolated)
            except OSError as replace_exc:
                # Fail-Closed: leaving the corrupt file in place and
                # clearing memory would let the next enqueue silently
                # overwrite the forensic evidence (and lose items).
                raise RuntimeError(
                    f"corrupt queue file {self.path} could not be isolated"
                ) from replace_exc
            self.isolated_corrupt_path = isolated
            self.items = []
            self._loaded_signature = None
            self.corrupt_isolation_count += 1
            self.last_corrupt_error = f"{type(exc).__name__}: {exc}"
            self._prune_corrupt_files(isolated)
            # NEVER silent: pending deployments in the isolated
            # file are not in the restarted queue, and the
            # operator must hear about it (attribute + warning
            # for alerting callers), not discover it later.
            warnings.warn(
                f"corrupt pending queue isolated to {isolated} "
                f"({self.last_corrupt_error}); queue restarted "
                "empty -- items in the isolated file need "
                "manual recovery",
                RuntimeWarning, stacklevel=3)

    def _save(self, items=None) -> None:
        # Chunked-int encoder, not _atomic_write_json: an
        # in-cap payload integer must save exactly even when
        # this process's int-to-string limit is lowered
        # below its digit count (fixed 4300-digit口径).
        text = _queue_json_text(
            self.items if items is None else items)
        if len(text.encode("utf-8")) > PENDING_QUEUE_MAX_FILE_BYTES:
            # Writing past the read cap would make the NEXT
            # load isolate the whole queue as corrupt -- every
            # pending deployment lost at once.  Refuse this
            # save instead; disk and memory stay in agreement.
            raise ValueError(
                "pending queue would exceed the "
                f"{PENDING_QUEUE_MAX_FILE_BYTES}-byte queue cap; "
                "refusing to save")
        _atomic_write_text(self.path, text)
        self._loaded_signature = self._file_signature()

    # -- queue operations ----------------------------------------------
    def _locked(self):
        return _file_lock(self.path)

    def _reload_locked(self) -> None:
        # Another process may have enqueued since we loaded; reloading
        # under the lock prevents lost updates.  Corrupt files keep the
        # isolate-and-restart behaviour of _load.
        self._load()

    def _pruned(self, items):
        done = [i for i in items if i.get("status") == "done"]
        if len(done) <= self.keep_done:
            return items
        excess = len(done) - self.keep_done
        kept = []
        for item in items:
            if excess > 0 and item.get("status") == "done":
                excess -= 1
                continue
            kept.append(item)
        return kept

    # -- claim helpers -------------------------------------------------
    @staticmethod
    def _queue_now(now: Optional[float]) -> float:
        if now is None:
            return time.time()
        if not _is_finite_number(now) or now < 0:
            raise ValueError("now must be a finite epoch >= 0")
        return float(now)

    @staticmethod
    def _lease_expiry(now: float, lease_seconds: float) -> float:
        if (not _is_finite_number(lease_seconds)
                or lease_seconds <= 0
                or lease_seconds > _PENDING_CLAIM_MAX_LEASE_SECONDS):
            raise ValueError(
                "lease_seconds must be finite, > 0 and <= 30 days")
        expiry = now + float(lease_seconds)
        if not math.isfinite(expiry):
            raise ValueError("lease expiry overflows")
        return expiry

    @staticmethod
    def _claim_live(item: dict[str, Any], now: float) -> bool:
        """True while ``item`` carries an unexpired claim.

        The expiry must also be *plausible*: no lease this queue
        issues exceeds 30 days, so an expiry beyond
        ``now + 30 days + 300 s`` skew allowance (hand-edited,
        restored from a skewed clock, forged) is treated as
        already expired -- the item is reclaimable /
        supersedeable instead of wedged until that far-future
        date.  Exactly at the bound is still live: a max-length
        lease issued by a clock exactly 300 s ahead lands there.
        This is expiry, not corruption: the file is not isolated
        and the token still matches until a reclaim/supersede
        replaces it, exactly like an ordinary lapsed lease."""
        expiry = item.get("claim_expires_at")
        return ("claim_token" in item
                and _is_finite_number(expiry)
                and now < expiry <= now
                + _PENDING_CLAIM_MAX_LEASE_SECONDS
                + _PENDING_CLAIM_CLOCK_SKEW_SECONDS)

    @staticmethod
    def _token_matches(item: dict[str, Any],
                       claim_token: Optional[str]) -> bool:
        stored = item.get("claim_token")
        if stored is None:
            # Never claimed (or claim released): only the legacy
            # tokenless completion matches; presenting a token
            # for an unclaimed item means it is stale.
            return claim_token is None
        if not isinstance(claim_token, str) or len(claim_token) > 256:
            # Valid tokens are <= 256 chars (see _CLAIM_TOKEN_RE);
            # anything longer cannot match and is refused without
            # encoding an arbitrarily large caller string.
            return False
        try:
            # Compare as BYTES: hmac.compare_digest raises
            # TypeError on non-ASCII str, so a presented (or, if
            # this is ever reached without _load's charset check,
            # stored) non-ASCII token would crash mark_done /
            # renew / release instead of simply not matching.
            # Lone surrogates cannot encode at all: no match.
            stored_bytes = stored.encode("utf-8")
            presented_bytes = claim_token.encode("utf-8")
        except (AttributeError, UnicodeEncodeError):
            return False
        return hmac.compare_digest(stored_bytes, presented_bytes)

    def enqueue(self, target: str, payload: dict[str, Any],
                *, now: Optional[float] = None) -> dict[str, Any]:
        """Add an item for ``target``, superseding that target's
        unclaimed (or claim-expired) pending items only -- a
        live-claimed item is kept and the new item queues behind
        it.  Returns the stored item."""
        _validate_queue_target(target)
        if type(payload) is not dict:
            raise ValueError("queue payload must be an object")
        # Refuse before any deepcopy/save -- and before even
        # reloading, so the queue file is left exactly as it was:
        # a payload over the depth/expanded-size caps (a cycle
        # counts as unbounded; a shallow DAG of shared nodes,
        # strings or big integers expands exponentially/by digits
        # on re-encode), with non-JSON types (tuple, non-string
        # keys, non-finite floats, ...) or with lone surrogates
        # would either explode/mutate here or be isolated as
        # corrupt on the next load, taking the whole queue with it.
        problem = _payload_problem(payload)
        if problem is not None:
            raise ValueError(f"queue payload rejected: {problem}")
        moment = self._queue_now(now)
        with self._lock, self._locked():
            self._reload_locked()
            # Supersede only unclaimed: removing a live-claimed
            # item would let its executor finish a deployment
            # the queue no longer knows about (mark_done then
            # fails) while the replacement also runs.
            kept = [i for i in self.items
                    if not (i.get("target") == target
                            and i.get("status") == "pending"
                            and not self._claim_live(i, moment))]
            item = {"id": uuid.uuid4().hex, "target": target,
                    "payload": copy.deepcopy(payload), "status": "pending"}
            kept.append(item)
            kept = self._pruned(kept)
            if len(kept) > PENDING_QUEUE_MAX_ITEMS:
                raise ValueError(
                    "pending queue is full "
                    f"({PENDING_QUEUE_MAX_ITEMS} items); refusing "
                    "to enqueue rather than truncating")
            self._save(kept)  # disk first, then commit memory
            self.items = kept
            return copy.deepcopy(item)

    def pending(self, target: Optional[str] = None, *,
                include_claimed: bool = False,
                now: Optional[float] = None) -> list[dict[str, Any]]:
        """Pending items for inspection (NOT an execution claim).

        Live-claimed items are excluded by default -- they are
        in flight, not awaiting an executor; pass
        ``include_claimed=True`` to see them too.  Claim-expired
        items are included (they are claimable again)."""
        if target is not None:
            # Same rule as enqueue/claim: a padded/empty/non-string
            # filter is a caller bug, not an empty result -- quietly
            # returning [] for " machine-a " would hide exactly the
            # split-spelling mistake the trimmed rule exists for.
            _validate_queue_target(target)
        moment = self._queue_now(now)
        with self._lock, self._locked():
            self._reload_locked()
            return copy.deepcopy([
                item for item in self.items
                if item.get("status") == "pending"
                and (target is None or item.get("target") == target)
                and (include_claimed
                     or not self._claim_live(item, moment))])

    def claim(self, target: Optional[str] = None, *,
              lease_seconds: float = 300.0,
              now: Optional[float] = None) -> Optional[dict[str, Any]]:
        """Atomically claim the oldest claimable pending item.

        Stamps it (disk-first, under the thread lock + flock, so
        no second claimer -- thread or process -- can take the
        same item) with a fresh ``claim_token`` and
        ``claim_expires_at = now + lease_seconds`` (wall clock,
        so the lease survives restarts; a wall-clock step can
        shorten/extend it, another reason for ONE executor and
        idempotent work).  Returns a copy including the token,
        or None when nothing is claimable.

        Only the head pending item per target is claimable: if
        that head is live-claimed, later items for the same
        target wait (per-target order; never two deployments to
        one target at once), while other targets may proceed.
        A claim-expired head is reclaimable with a NEW token --
        the previous holder's token stops matching, so its late
        ``mark_done`` is refused instead of completing the new
        claim.  Choose a lease longer than the worst-case
        execution, or ``renew_claim`` while working."""
        if target is not None:
            _validate_queue_target(target)
        moment = self._queue_now(now)
        expiry = self._lease_expiry(moment, lease_seconds)
        with self._lock, self._locked():
            self._reload_locked()
            seen_targets: set[str] = set()
            for index, item in enumerate(self.items):
                if item.get("status") != "pending":
                    continue
                item_target = item.get("target")
                if item_target in seen_targets:
                    continue  # not the head for its target
                seen_targets.add(item_target)
                if target is not None and item_target != target:
                    continue
                if self._claim_live(item, moment):
                    continue  # head in flight; target waits
                # Shallow list copy + copy of the one mutated
                # item: deep-copying the whole queue under the
                # flock is the contention wedge at scale, and
                # payloads are never mutated in place.
                new_items = list(self.items)
                claimed = dict(item)
                new_items[index] = claimed
                claimed["claim_token"] = uuid.uuid4().hex
                claimed["claim_expires_at"] = expiry
                self._save(new_items)  # disk first, then memory
                self.items = new_items
                return copy.deepcopy(claimed)
            return None

    def renew_claim(self, item_id: str,
                    claim_token: Optional[str], *,
                    lease_seconds: float = 300.0,
                    now: Optional[float] = None) -> bool:
        """Extend a claim's lease; True only for the current
        token holder.  A token that has been superseded by a
        reclaim (or whose item was superseded away after the
        lease lapsed) cannot renew."""
        moment = self._queue_now(now)
        expiry = self._lease_expiry(moment, lease_seconds)
        with self._lock, self._locked():
            self._reload_locked()
            for index, item in enumerate(self.items):
                if item.get("id") == item_id \
                        and item.get("status") == "pending" \
                        and "claim_token" in item \
                        and self._token_matches(item, claim_token):
                    new_items = list(self.items)
                    renewed = dict(item)
                    renewed["claim_expires_at"] = expiry
                    new_items[index] = renewed
                    self._save(new_items)  # disk first
                    self.items = new_items
                    return True
            return False

    def release_claim(self, item_id: str,
                      claim_token: Optional[str]) -> bool:
        """Give a claim back without completing the item (the
        executor failed before/without side effects and the
        item should be claimable again immediately, not only
        at lease expiry).  True only for the current token."""
        with self._lock, self._locked():
            self._reload_locked()
            for index, item in enumerate(self.items):
                if item.get("id") == item_id \
                        and item.get("status") == "pending" \
                        and "claim_token" in item \
                        and self._token_matches(item, claim_token):
                    new_items = list(self.items)
                    released = dict(item)
                    released.pop("claim_token", None)
                    released.pop("claim_expires_at", None)
                    new_items[index] = released
                    self._save(new_items)  # disk first
                    self.items = new_items
                    return True
            return False

    def mark_done(self, item_id: str,
                  claim_token: Optional[str] = None) -> bool:
        """Complete a pending item, validating the claim.

        A claimed item completes ONLY for its current claim
        token: a stale holder (lease lapsed and item reclaimed,
        or item superseded away) gets False and cannot complete
        the new claim.  Tokenless completion is accepted only
        for a never-claimed item (legacy callers); presenting
        any token for an unclaimed item is a stale claim and
        gets False.  The claim pair is cleared on completion."""
        with self._lock, self._locked():
            self._reload_locked()
            for index, item in enumerate(self.items):
                if item.get("id") == item_id \
                        and item.get("status") == "pending" \
                        and self._token_matches(item, claim_token):
                    new_items = list(self.items)
                    completed = dict(item)
                    completed["status"] = "done"
                    completed.pop("claim_token", None)
                    completed.pop("claim_expires_at", None)
                    new_items[index] = completed
                    new_items = self._pruned(new_items)
                    self._save(new_items)  # disk first
                    self.items = new_items
                    return True
            return False

    def __len__(self) -> int:
        with self._lock, self._locked():
            self._reload_locked()
            return len(self.items)
