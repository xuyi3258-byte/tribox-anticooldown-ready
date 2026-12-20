"""Per-machine provider registry for cross-cloud rotation.

Historically the whole fleet shared one ``platform`` section: one
provider type, one API base, one state vocabulary, one timeout.  That
breaks as soon as the machines live on different clouds (e.g. two
machines on an Instabox-shaped API and one behind a generic HTTP API),
because each machine then needs its OWN provider type, credential env
vars, state-word mapping and timeouts -- and "the resume API returned
success" stops meaning "the machine is serving".

Config shape (all secrets stay in env vars; config only NAMES them)::

    "platform": {"type": "instabox", ...},        # fleet-wide defaults
    "machines": [
      {"id": "machine-a", "role": "service", "account": "A",
       "base_url": "https://a.example.org",
       "provider": {
         "type": "instabox",
         "api_base_env": "ACCOUNT_A_API_BASE",
         "api_key_env": "ACCOUNT_A_API_KEY",
         "api_timeout_seconds": 10,
         "ready_timeout_seconds": 300,       # instance -> running
         "app_ready_timeout_seconds": 300,   # running -> /readyz 2xx
         "poll_interval_seconds": 5,
         "ready_path": "/readyz",
         "run_cap_minutes": 120,             # this node's cap
         "cooldown_minutes": 60}},
      {"id": "machine-c", "role": "service", "account": "C",
       "base_url": "https://c.example.org",
       "provider": {
         "type": "generic_http",
         "api_base_env": "CLOUD_C_API_BASE",
         "api_key_env": "CLOUD_C_API_KEY",
         "auth_header": "Authorization", "auth_prefix": "Bearer ",
         "paths": {"get_state": "/v1/machines/{machine_id}", ...},
         "state_map": {"RUNNING": "running", "PAUSED": "suspended",
                       "COOLING": "cooldown", "STOPPED": "down"},
         "ready_timeout_seconds": 600}}]

Per-machine ``provider`` keys override the fleet ``platform`` defaults
(``state_map``/``paths``/``methods``/``bodies``/``headers`` merge per
key).  Machines without a ``provider`` block inherit the fleet shape,
so single-cloud configs keep working unchanged.

Three different "ready" signals, never conflated:

1. **API accepted** -- the resume/start call itself succeeded.  An
   HTTP 202 is exactly this and nothing more: the provider took the
   request asynchronously.  ``perform_action`` reports it as
   ``accepted_async=True`` instead of the old behaviour (adapters
   raise on 202 as "unconfirmed", which made an accepted async start
   indistinguishable from a failure).
2. **Instance running** -- the provider's state read reports the
   machine ``running`` (after this machine's ``state_map``).
3. **App ready** -- the application's own readiness endpoint
   (``ready_url``, or ``base_url + ready_path``, default ``/readyz``)
   answers 2xx.  A running instance whose app is still booting (or
   wedged) must not receive traffic.

``wait_until_ready`` polls 2 then 3, each with its own per-provider
timeout, and reports which stage timed out.  It never treats stage 1
as readiness.  ``ProviderRegistry`` itself implements the keeper's
PlatformClient interface (get_state/resume/suspend/start/
get_all_states) routing each machine to its own client, so the keeper
does not care that the fleet is mixed.  Fail-Closed throughout: an
unmapped state word (including a keeper word outside an explicit
state_map's keys and values), a state_map remapping a keeper word,
a missing/placeholder credential or an invalid spec raises / is
reported -- never guessed or silently ignored.
"""
from __future__ import annotations

import concurrent.futures
import ipaddress
import math
import os
import re
import threading
import time
import zlib
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping, Optional

KNOWN_STATES = ("running", "suspended", "cooldown", "down")
PROVIDER_TYPES = ("instabox", "generic_http")
# Numeric caps shared by config-built specs AND the library
# entry points (hand-built spec / wait_until_ready overrides):
# a finite-but-giant 1e308 timeout must be refused exactly
# like a huge int, never pin a keeper tick effectively
# forever or overflow deadline/sleep arithmetic.
MAX_API_TIMEOUT_SECONDS = 30.0
MAX_READY_TIMEOUT_SECONDS = 3600.0
MAX_POLL_INTERVAL_SECONDS = 60.0
WRITE_ACTIONS = ("resume", "suspend", "start")

_ENV_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_PLACEHOLDER_SECRETS = {"replace-me", "replace_me", "changeme",
                        "change-me", "example", "placeholder", "todo",
                        "tbd", "none", "null", "xxx", "your-token",
                        "your-api-key"}
# Placeholder SUBSTRINGS, one口径 in every layer (runtime,
# keeper_main, both adapters, the sentinel Worker): appending a
# suffix to a template word (``placeholder-1234567890``,
# ``changeme1234567890``, ``xx-your-key-...``) must not turn it
# into a "real" secret that merely passes the length check.
# Only these unmistakable template words are substring-matched;
# short words (``xxx``/``todo``) are exact/prefix-only, so a real
# key merely CONTAINING them is not false-killed.
_PLACEHOLDER_SUBSTRINGS = ("placeholder", "replace-me", "replace_me",
                           "changeme", "change-me", "your-", "your_",
                           "example")
_PLACEHOLDER_HOSTS = ("example.com", "example.org", "example.net")
_PLACEHOLDER_TLDS = (".example", ".invalid", ".test", ".localhost")
# Strict-URL口径 mirrored from scheduler._validate_https_url /
# the sentinel Worker's _canonicalBaseUrl (this module stays
# importable standalone, so the rules are mirrored, not
# imported -- the differential corpus in
# tests/test_placeholder_alignment.py locks the agreement).
_HOST_LABEL_RE = re.compile(
    r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?")
_HEX_LAST_LABEL_RE = re.compile(r"0[xX][0-9A-Fa-f]*")
_ASCII_DIGITS_RE = re.compile(r"[0-9]+")
_URL_PATH_RE = re.compile(r"/[A-Za-z0-9\-._~!$&'()*+,;=:@/%]*\Z")
_BAD_PERCENT_RE = re.compile(r"%(?![0-9A-Fa-f]{2})")
# Keys merged per-entry instead of replaced when a machine overrides
# the fleet platform defaults.
_MERGE_KEYS = ("state_map", "paths", "methods", "bodies", "headers")
# Provider keys the registry itself understands; anything else is kept
# in spec.options and passed to the concrete adapter builder.
_SPEC_KEYS = frozenset({
    "type", "api_base_env", "api_key_env", "auth_env", "secret_env",
    "auth_header", "auth_prefix", "state_map", "state_field",
    "api_timeout_seconds", "timeout_seconds", "timeout",
    "ready_timeout_seconds", "app_ready_timeout_seconds",
    "poll_interval_seconds", "ready_path", "ready_url",
    "ready_expect", "app_ready_required",
    "run_cap_minutes", "cooldown_minutes", "base_url",
})


class ProviderUnknownError(RuntimeError):
    """Provider state/action outcome unknown; touch nothing."""


def is_placeholder_secret(value: Any) -> bool:
    if not isinstance(value, str):
        return True
    s = value.strip().lower()
    return (not s or s in _PLACEHOLDER_SECRETS
            # Template wrapping, one口径 in every layer:
            # ``<key>`` / ``{key}`` / ``{{key}}`` / ``${KEY}``
            # and the half-wrapped spellings (leading ``{``,
            # trailing ``}``/``>``) are unfilled templates,
            # never real secrets; a brace INSIDE a key is not.
            or s.startswith(("<", "{", "${"))
            or s.endswith((">", "}"))
            or any(word in s for word in _PLACEHOLDER_SUBSTRINGS)
            # Short template words with a suffix glued on
            # (``todo1234567890`` / ``xxx-1234567890``) are
            # still templates; merely containing them is not.
            or s.startswith(tuple(word + sep
                                  for word in _PLACEHOLDER_SECRETS
                                  for sep in ("-", "_")))
            or s.startswith(("todo", "xxx")))


def _is_placeholder_host(host: str) -> bool:
    """Placeholder-host test, identical to scheduler's
    ``_is_placeholder_host`` / the sentinel's
    ``_isPlaceholderHost``: example.com/org/net (and
    subdomains), the reserved .example/.invalid/.test/
    .localhost suffixes, and placeholder/replace-me/your-*
    spellings (``placeholder``/``replace-me`` anywhere in the
    host, ``your-``/``your_`` as a prefix)."""
    h = host.lower().rstrip(".")
    if not h:
        return True
    if any(h == p or h.endswith("." + p) for p in _PLACEHOLDER_HOSTS):
        return True
    if h.endswith(_PLACEHOLDER_TLDS):
        return True
    return ("placeholder" in h or "replace-me" in h
            or h.startswith(("your-", "your_")))


def is_placeholder_url(value: Any) -> bool:
    """True when the URL's host is a placeholder host (the
    scheduler/sentinel口径 above) or there is no usable host
    at all.  A percent-encoded host (``%65xample.com`` is
    example.com to a URL parser) and userinfo are refused
    here too, never decoded/guessed into a real host.
    Format strictness beyond the host is
    ``_valid_https_url``'s job."""
    if not isinstance(value, str) or not value.strip():
        return True
    try:
        parts = urllib.parse.urlsplit(value.strip())
        host = (parts.hostname or "").lower().rstrip(".")
    except ValueError:
        return True
    if not host or "%" in host or "@" in parts.netloc:
        return True
    return _is_placeholder_host(host)


def _canonical_hostname(host_raw: str) -> Optional[str]:
    """Canonical hostname or None: lowercase, ONE trailing
    root dot dropped, strict ASCII DNS labels (1-63 chars,
    no leading/trailing hyphen/underscore/percent/non-ASCII
    -- IDN in punycode) or a strict dotted quad.  Numeric/
    hex-TLD reinterpretations (``999.1.1.1``, ``0177.0.0.1``,
    ``0x7f.1``, ``127.1``, ``a.b.c.123``) are refused, same
    as scheduler._canonical_hostname."""
    if "%" in host_raw or not host_raw.isascii():
        return None
    host = host_raw[:-1] if host_raw.endswith(".") else host_raw
    if not host or len(host) > 253:
        return None
    labels = host.split(".")
    if any(not _HOST_LABEL_RE.fullmatch(label) for label in labels):
        return None
    if _HEX_LAST_LABEL_RE.fullmatch(labels[-1]):
        return None
    if _ASCII_DIGITS_RE.fullmatch(labels[-1]):
        if (len(labels) != 4
                or not all(_ASCII_DIGITS_RE.fullmatch(label)
                           for label in labels)
                or any((len(label) > 1 and label.startswith("0"))
                       or int(label) > 255 for label in labels)):
            return None
    return host.lower()


def _ip_literal_allowed(host: str) -> bool:
    """IP-literal host policy: global unicast, loopback and the
    inert documentation nets only.  Private / CGNAT / link-local
    (cloud metadata 169.254.169.254, fd00:ec2::254, 100.100.100.200)
    / ULA / multicast / reserved / unspecified literals are
    refused, as are transition spellings (IPv4-mapped/compatible,
    NAT64, 6to4, Teredo) whose embedded IPv4 another consumer
    might reinterpret.  DNS names are not resolved here (that
    would be a TOCTOU-prone lookup, not a pin); this closes the
    literal spelling only.  Documentation nets stay allowed:
    they are unroutable test addresses, and the alignment corpus
    treats [2001:db8::1] as a format-good URL."""
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return True  # DNS name, judged elsewhere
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
    # Global unicast is 2000::/3; everything else (ULA,
    # link-local, multicast, discard, reserved) is refused.
    return ip in ipaddress.ip_network("2000::/3") and bool(ip.is_global)


def _valid_https_url(value: Any, *,
                     allow_http_loopback: bool = False) -> bool:
    """Strict https-URL acceptance, same口径 as
    scheduler._validate_https_url / the sentinel's
    _canonicalBaseUrl: no whitespace/control/backslash/
    query/fragment (empty ``?``/``#`` included), no userinfo
    (empty ``https://@host`` included), no placeholder host,
    port 1..65535 from the raw text (empty/0 refused), strict
    hostname (see _canonical_hostname) or a bracketed IPv6
    literal with no zone id, path charset + bad-percent +
    empty/dot-segment rules (segment split on ``%2f``/``%5c``
    first, then each piece's ``;params`` stripped and
    ``%2e`` normalised), at most 512 chars.  The one
    relaxation is ``allow_http_loopback`` (the ready probe,
    and a generic_http API base whose
    ``allow_insecure_localhost`` is true): it additionally
    accepts http for a loopback host only."""
    if not isinstance(value, str) or not value or len(value) > 512:
        return False
    if any(c.isspace() or ord(c) < 0x20 or ord(c) == 0x7F
           for c in value):
        return False
    if any(c in value for c in "?#\\"):
        return False
    match = re.match(r"([A-Za-z][A-Za-z0-9+.-]*)://", value)
    if match is None:
        return False
    scheme = match.group(1).lower()
    authority, sep, rest = value[match.end():].partition("/")
    path = "/" + rest if sep else ""
    if not authority or "@" in authority:
        return False
    port_text: Optional[str] = None
    if authority.startswith("["):
        end = authority.find("]")
        if end == -1:
            return False
        host_raw, tail = authority[1:end], authority[end + 1:]
        if tail:
            if not tail.startswith(":"):
                return False
            port_text = tail[1:]
        if "%" in host_raw:  # no IPv6 zone ids
            return False
        try:
            host = ipaddress.IPv6Address(host_raw).compressed
        except ValueError:
            return False
    else:
        if "[" in authority or "]" in authority \
                or authority.count(":") > 1:
            return False
        host_raw, colon, port_part = authority.partition(":")
        if colon:
            port_text = port_part
        canonical = _canonical_hostname(host_raw)
        if canonical is None:
            return False
        host = canonical
    if port_text is not None:
        if not port_text or not port_text.isascii() \
                or not port_text.isdigit():
            return False
        digits = port_text.lstrip("0") or "0"
        if len(digits) > 5 or not 1 <= int(digits) <= 65535:
            return False
    loopback = host in ("127.0.0.1", "localhost", "::1")
    if scheme != "https" and not (allow_http_loopback
                                  and scheme == "http" and loopback):
        return False
    if _is_placeholder_host(host):
        return False
    if not _ip_literal_allowed(host):
        return False
    if path:
        if not _URL_PATH_RE.fullmatch(path) \
                or _BAD_PERCENT_RE.search(path):
            return False
        stripped = path.rstrip("/")
        if "//" in stripped:
            return False
        for segment in stripped.split("/"):
            for piece in re.split(r"%2[fF]|%5[cC]", segment):
                head = re.split(r";|%3[bB]", piece, maxsplit=1)[0]
                if head.lower().replace("%2e", ".") in (".", ".."):
                    return False
    return True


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


def _num(value: Any, name: str, default: float, *,
         lo: float, hi: float, lo_open: bool = True) -> float:
    if value is None:
        return float(default)
    if not _is_finite_number(value):
        raise ValueError(f"{name} must be a finite number, got {value!r}")
    v = float(value)
    if (v <= lo if lo_open else v < lo) or v > hi:
        raise ValueError(
            f"{name} must be in ({lo}, {hi}], got {value!r}")
    return v


def normalize_state_map(raw: Any, *, where: str) -> dict[str, str]:
    """Provider word -> keeper state, keys lower-cased.

    Values must be keeper states; two spellings of one word mapping to
    different states is a config error, not a coin flip.  A keeper
    state word itself (``running``/``suspended``/``cooldown``/
    ``down``) may only map to itself: adapters may already have
    normalized a provider word to keeper vocabulary before the
    registry sees it, so remapping a known word (``running`` ->
    ``suspended``) is ambiguous and is rejected here at validation
    time instead of being silently ignored by ``map_state``.
    """
    if raw is None:
        return {s: s for s in KNOWN_STATES}
    if not isinstance(raw, Mapping) or not raw:
        raise ValueError(f"{where}.state_map must be a non-empty object")
    out: dict[str, str] = {}
    for word, state in raw.items():
        if not isinstance(word, str) or not word.strip():
            raise ValueError(f"{where}.state_map key {word!r} is not a word")
        if state not in KNOWN_STATES:
            raise ValueError(
                f"{where}.state_map[{word!r}]={state!r} is not one of "
                f"{KNOWN_STATES}")
        key = word.strip().lower()
        if key in KNOWN_STATES and state != key:
            raise ValueError(
                f"{where}.state_map remaps keeper state {key!r} to "
                f"{state!r}; known words are identity-only (an "
                "adapter may already return keeper vocabulary), so "
                "map the provider's own word instead")
        if key in out and out[key] != state:
            raise ValueError(
                f"{where}.state_map maps {word!r} to two different states")
        out[key] = state
    return out


@dataclass(frozen=True)
class ProviderSpec:
    """One machine's provider: type, credential env names, state
    vocabulary, readiness endpoint and ITS OWN timeouts/caps."""
    machine_id: str
    provider_type: str
    account: Optional[str] = None
    base_url: str = ""                 # app base (readyz lives here)
    api_base_url: str = ""             # literal API base (generic_http
                                       # legacy platform.base_url)
    api_base_env: str = ""
    api_key_env: str = ""
    auth_header: str = ""
    auth_prefix: Optional[str] = None
    state_map: Mapping[str, str] = field(default_factory=dict)
    state_map_explicit: bool = False
    api_timeout_seconds: float = 10.0
    ready_timeout_seconds: float = 300.0
    app_ready_timeout_seconds: float = 300.0
    poll_interval_seconds: float = 5.0
    ready_path: str = "/readyz"
    ready_url: str = ""
    ready_expect: str = ""
    app_ready_required: bool = True
    run_cap_minutes: Optional[float] = None
    cooldown_minutes: Optional[float] = None
    options: Mapping[str, Any] = field(default_factory=dict)

    @property
    def app_ready_url(self) -> str:
        if self.ready_url:
            return self.ready_url
        if self.base_url:
            return self.base_url.rstrip("/") + self.ready_path
        return ""

    def map_state(self, raw: Any) -> str:
        """Raw provider word -> keeper state, Fail-Closed.

        The explicit ``state_map`` is consulted FIRST and is the
        vocabulary: a word in it maps exactly as configured, and
        a word outside it is unknown -- including a keeper state
        word the map neither names as a key nor produces as a
        value (``down`` when the map is RUNNING/PAUSED only), which
        must not bypass the explicit vocabulary by identity.  The
        one identity case kept is a keeper word the map PRODUCES
        (PAUSED -> ``suspended``, then an adapter that already
        normalized returns ``suspended``): that is the map's own
        output vocabulary, with the same meaning.  Config-built
        specs additionally reject remapping a known word at
        validation time (see normalize_state_map), so a configured
        remap is a startup error, never silently ignored; with no
        explicit map the identity map names every known word.
        """
        if isinstance(raw, str):
            word = raw.strip().lower()
            mapped = self.state_map.get(word)
            if mapped in KNOWN_STATES:
                return mapped
            if word in KNOWN_STATES and (
                    not self.state_map_explicit
                    or word in self.state_map.values()):
                return word
        raise ProviderUnknownError(
            f"unrecognised state {raw!r} for {self.machine_id} "
            f"({self.provider_type}); map it in provider.state_map "
            "only after verifying what it means")


@dataclass
class ActionResult:
    """Outcome of one write call.  ``api_ok`` means the provider
    ACCEPTED the request (2xx, incl. async 202) -- it does NOT mean
    the instance is running or the app is ready."""
    machine_id: str
    action: str
    api_ok: bool
    accepted_async: bool = False       # HTTP 202
    status_code: Optional[int] = None
    error: str = ""


@dataclass
class ReadinessResult:
    """wait_until_ready outcome, stage by stage."""
    machine_id: str
    ready: bool
    api_ok: bool = False               # a state read succeeded
    instance_running: bool = False
    app_ready: Optional[bool] = None   # None = not required/checked
    stage: str = "provider"            # provider|app|ready|failed
    last_state: Optional[str] = None
    polls: int = 0
    elapsed_seconds: float = 0.0
    error: str = ""


def _merged_provider_cfg(cfg: Mapping[str, Any],
                         machine: Mapping[str, Any]) -> dict:
    platform = cfg.get("platform")
    merged: dict[str, Any] = {}
    if isinstance(platform, Mapping):
        merged.update({k: v for k, v in platform.items()
                       if not (isinstance(k, str) and k.startswith("_"))})
    provider = machine.get("provider")
    if provider is not None:
        if not isinstance(provider, Mapping):
            raise ValueError(
                f"machine {machine.get('id')!r} provider must be an object")
        for key, value in provider.items():
            if isinstance(key, str) and key.startswith("_"):
                continue
            if key in _MERGE_KEYS and isinstance(value, Mapping) \
                    and isinstance(merged.get(key), Mapping):
                combined = dict(merged[key])
                combined.update({k: v for k, v in value.items()
                                 if not (isinstance(k, str)
                                         and k.startswith("_"))})
                merged[key] = combined
            else:
                merged[key] = value
    return merged


_PERCENT_ESCAPE_RE = re.compile(r"%([0-9A-Fa-f]{2})")
_UNRESERVED = frozenset(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~")


def _canonical_url_key(url: Any) -> Optional[str]:
    """Conservative comparison key for a ready/base URL, or None
    when it is not a usable https URL (validity itself is judged
    elsewhere).  This key is ONLY for duplicate / points-at
    checks, never fetched, so it canonicalises harder than the
    wire spelling: lowercase scheme/host, trailing root dot and
    default :443 dropped, IPv6 compressed, loopback aliases
    (localhost / 127.0.0.0/8 / ::1) unified, and the path is
    percent-decoded REPEATEDLY (bounded) before empty/dot
    segments are resolved (``;params`` stays part of the
    path, per the established口径) -- so ``/a%2fb``,
    ``/a%252fb``, ``/a/b``, ``/a%3bx/b``-style and
    ``/%252e%252e/`` spellings that some consumer decodes into
    the same endpoint compare equal here even though the wire
    forms differ.  Refusing a merely-encoding-distinct endpoint
    as a duplicate is the Fail-Closed direction."""
    if not isinstance(url, str) or not _valid_https_url(url):
        return None
    match = re.match(r"([A-Za-z][A-Za-z0-9+.-]*)://", url)
    authority, sep, rest = url[match.end():].partition("/")
    path = ("/" + rest) if sep else ""
    port_text = None
    if authority.startswith("["):
        end = authority.find("]")
        host = ipaddress.IPv6Address(
            authority[1:end]).compressed
        host_for_url = f"[{host}]"
        tail = authority[end + 1:]
        if tail.startswith(":"):
            port_text = tail[1:]
    else:
        host_raw, colon, port_part = authority.partition(":")
        host_for_url = _canonical_hostname(host_raw)
        if host_for_url is None:
            return None
        if colon:
            port_text = port_part
    if host_for_url in ("localhost", "[::1]") or (
            host_for_url.startswith("127.")
            and _ASCII_DIGITS_RE.fullmatch(
                host_for_url.replace(".", ""))):
        host_for_url = "loopback"
    port = int(port_text) if port_text else None
    if port == 443:
        port = None
    decoded = path
    for _ in range(5):
        nxt = _PERCENT_ESCAPE_RE.sub(
            lambda m: chr(int(m.group(1), 16)), decoded)
        if nxt == decoded:
            break
        decoded = nxt
    segments: list[str] = []
    for segment in decoded.replace("\\", "/").split("/"):
        head = segment
        if head in ("", "."):
            continue
        if head == "..":
            if segments:
                segments.pop()
            continue
        segments.append(head)
    key_path = "/" + "/".join(segments) if segments else ""
    return (f"https://{host_for_url}"
            f"{f':{port}' if port else ''}{key_path}")


def _check_ready_endpoints(specs: Mapping[str, "ProviderSpec"],
                           base_urls: Mapping[str, str]) -> None:
    """Cross-machine ready-endpoint safety, judged on the
    EFFECTIVE app_ready_url (explicit ready_url, else
    base_url + ready_path):

    * two machines sharing one effective endpoint -- probing
      either wakes/reports the same physical app, so the
      other's readiness is fiction;
    * a ready endpoint under ANOTHER machine's base_url
      prefix (longest prefix wins, so path-routed fleets on
      one host judge correctly) -- probing this machine
      wakes that one (fake sleep, run clocks align).

    Empty/invalid endpoints are skipped here; their own
    validation (handover requires a usable endpoint) reports
    them.  Raises ValueError naming both machines."""
    bases = {}
    for mid, base in base_urls.items():
        key = _canonical_url_key(base)
        if key:
            bases[mid] = key
    seen: dict[str, str] = {}
    for mid, spec in specs.items():
        key = _canonical_url_key(spec.app_ready_url)
        if not key:
            continue
        if key in seen:
            raise ValueError(
                f"machines {seen[key]!r} and {mid!r} share "
                f"app-ready endpoint {key!r} (ready_url or "
                "base_url + ready_path): one endpoint cannot "
                "be two machines' readiness probe")
        seen[key] = mid
        owner = None
        for other_id, base in bases.items():
            if key == base or key.startswith(base + "/"):
                if owner is None or len(base) > len(owner[1]):
                    owner = (other_id, base)
        if owner is not None and owner[0] != mid:
            raise ValueError(
                f"machine {mid!r} app-ready endpoint {key!r} "
                f"points at machine {owner[0]!r} (under its "
                f"base_url {owner[1]!r}); probing it would "
                "wake that machine and report ITS readiness "
                f"as {mid!r}'s")


def spec_from_machine(cfg: Mapping[str, Any],
                      machine: Mapping[str, Any]) -> ProviderSpec:
    mid = machine.get("id")
    if not isinstance(mid, str) or not mid.strip():
        raise ValueError("machine id must be a non-empty string")
    mid = mid.strip()
    # Same id shape load_config enforces: a hand-built config
    # must not smuggle a slash/percent/space id past the
    # registry into an adapter path (``a%2fb`` double-decodes
    # to a different machine on some providers), nor a
    # whitespace-padded twin of another machine's id.
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", mid) \
            or ".." in mid:
        raise ValueError(
            f"machine id {mid!r} is not a safe id "
            "([A-Za-z0-9._-], no '..')")
    merged = _merged_provider_cfg(cfg, machine)
    where = f"machine {mid!r} provider"
    ptype = merged.get("type", "instabox")
    if ptype not in PROVIDER_TYPES:
        raise ValueError(
            f"{where}.type must be one of {PROVIDER_TYPES}, got {ptype!r}")
    account = machine.get("account")
    account = account if isinstance(account, str) and account else None
    # Credential env names: explicit per-machine wins; defaults keep
    # the legacy shapes (ACCOUNT_<LABEL>_API_KEY / INSTABOX_API_KEY /
    # PLATFORM_API_KEY) so old configs resolve identically.
    api_key_env = merged.get("api_key_env") or merged.get("auth_env") \
        or merged.get("secret_env")
    if not api_key_env:
        if ptype == "instabox":
            api_key_env = (f"ACCOUNT_{account}_API_KEY" if account
                           else "INSTABOX_API_KEY")
        else:
            api_key_env = "PLATFORM_API_KEY"
    api_base_env = merged.get("api_base_env")
    if not api_base_env:
        if ptype == "instabox":
            api_base_env = (f"ACCOUNT_{account}_API_BASE" if account
                            else "INSTABOX_API_BASE")
        else:
            api_base_env = "PLATFORM_API_BASE"
    for name, value in (("api_key_env", api_key_env),
                        ("api_base_env", api_base_env)):
        if not isinstance(value, str) or not _ENV_NAME_RE.match(value):
            raise ValueError(
                f"{where}.{name} must be an env var NAME (secrets never "
                f"live in config), got {value!r}")
    keeper_cfg = cfg.get("keeper") if isinstance(cfg, Mapping) else None
    default_api_timeout = 10.0
    if isinstance(keeper_cfg, Mapping) \
            and keeper_cfg.get("api_timeout_seconds") is not None:
        default_api_timeout = _num(
            keeper_cfg.get("api_timeout_seconds"),
            "keeper.api_timeout_seconds", 10.0, lo=0,
            hi=MAX_API_TIMEOUT_SECONDS)
    api_timeout = _num(
        merged.get("api_timeout_seconds",
                   merged.get("timeout_seconds", merged.get("timeout"))),
        f"{where}.api_timeout_seconds", default_api_timeout, lo=0,
        hi=MAX_API_TIMEOUT_SECONDS)
    ready_timeout = _num(merged.get("ready_timeout_seconds"),
                         f"{where}.ready_timeout_seconds", 300.0,
                         lo=0, hi=MAX_READY_TIMEOUT_SECONDS)
    app_timeout = _num(merged.get("app_ready_timeout_seconds"),
                       f"{where}.app_ready_timeout_seconds", 300.0,
                       lo=0, hi=MAX_READY_TIMEOUT_SECONDS)
    poll = _num(merged.get("poll_interval_seconds"),
                f"{where}.poll_interval_seconds", 5.0, lo=0,
                hi=MAX_POLL_INTERVAL_SECONDS)
    if poll > min(ready_timeout, app_timeout):
        raise ValueError(
            f"{where}.poll_interval_seconds ({poll}) exceeds its own "
            "ready timeout; the first poll would already be late")
    ready_path = merged.get("ready_path", "/readyz")
    # Same path口径 as a base-URL path (it is appended to
    # base_url to form the probe URL): plain pchar path, no
    # query/fragment/backslash, no empty ("//") segment
    # anywhere (a pure-slash "//"/"///" or a trailing
    # "/readyz//" included -- rstrip("/") would hide those)
    # or dot segment ("%2f"-spliced / ";params" spellings included),
    # no bad percent-encoding -- "/../readyz" or
    # "//other/readyz" must not probe a different endpoint
    # than the one configured.
    if not isinstance(ready_path, str) \
            or not _URL_PATH_RE.fullmatch(ready_path) \
            or _BAD_PERCENT_RE.search(ready_path) \
            or "//" in ready_path \
            or any(re.split(r";|%3[bB]|%253[bB]", piece,
                            maxsplit=1)[0]
                   .lower().replace("%252e", ".")
                   .replace("%2e", ".") in (".", "..")
                   for segment in ready_path.rstrip("/").split("/")
                   for piece in re.split(
                       r"%2[fF]|%5[cC]|%252[fF]|%255[cC]",
                       segment)):
        raise ValueError(
            f"{where}.ready_path must be a plain path like '/readyz', "
            f"got {ready_path!r}")
    ready_url = merged.get("ready_url")
    if ready_url is None:
        ready_url = ""
    # Full format + placeholder-host validation, same口径 as
    # every other URL field (scheduler/sentinel): a
    # placeholder host, query/fragment, userinfo, empty/0
    # port, reinterpreted IP or zone id is a config error at
    # spec build, not a probe that silently never succeeds
    # (or probes the wrong host) at handover time.
    if ready_url != "" and not _valid_https_url(ready_url):
        raise ValueError(
            f"{where}.ready_url must be a real https URL "
            "(no placeholder host, credentials, query/fragment "
            f"or malformed host/port), got {ready_url!r}")
    app_required = merged.get("app_ready_required", True)
    if not isinstance(app_required, bool):
        raise ValueError(f"{where}.app_ready_required must be true/false")
    base_url = machine.get("base_url") or merged.get("base_url") or ""
    if not isinstance(base_url, str):
        raise ValueError(f"machine {mid!r} base_url must be a string")
    # NOTE: for generic_http the fleet platform.base_url is the API
    # base, not the app base; only the machine's own base_url (or an
    # explicit ready_url) may host /readyz.
    if ptype == "generic_http" and not machine.get("base_url"):
        base_url = ""
    run_cap = merged.get("run_cap_minutes",
                         machine.get("run_cap_minutes"))
    cooldown = merged.get("cooldown_minutes",
                          machine.get("cooldown_minutes"))
    return ProviderSpec(
        machine_id=mid, provider_type=ptype, account=account,
        base_url=base_url.strip(),
        api_base_url=str(merged.get("base_url") or "").strip()
        if ptype == "generic_http" else "",
        api_base_env=api_base_env,
        api_key_env=api_key_env,
        auth_header=str(merged.get("auth_header") or ""),
        auth_prefix=merged.get("auth_prefix"),
        state_map=normalize_state_map(merged.get("state_map"), where=where),
        state_map_explicit=merged.get("state_map") is not None,
        api_timeout_seconds=api_timeout,
        ready_timeout_seconds=ready_timeout,
        app_ready_timeout_seconds=app_timeout,
        poll_interval_seconds=poll,
        ready_path=ready_path, ready_url=ready_url.strip(),
        ready_expect=str(merged.get("ready_expect") or ""),
        app_ready_required=app_required,
        run_cap_minutes=None if run_cap is None else _num(
            run_cap, f"{where}.run_cap_minutes", 0, lo=0, hi=100000),
        cooldown_minutes=None if cooldown is None else _num(
            cooldown, f"{where}.cooldown_minutes", 0, lo=0, hi=100000,
            lo_open=False),
        options={k: v for k, v in merged.items() if k not in _SPEC_KEYS},
    )


def specs_from_config(cfg: Mapping[str, Any], *,
                      service_only: bool = True) -> dict[str, ProviderSpec]:
    """{machine_id: ProviderSpec} for the fleet, config order kept."""
    if not isinstance(cfg, Mapping):
        raise ValueError("config must be an object")
    machines = cfg.get("machines")
    if not isinstance(machines, list) or not machines:
        raise ValueError("config.machines must be a non-empty list")
    specs: dict[str, ProviderSpec] = {}
    seen_folded: dict[str, str] = {}
    for machine in machines:
        if not isinstance(machine, Mapping):
            raise ValueError("each machine must be an object")
        if service_only and machine.get("role") != "service":
            continue
        spec = spec_from_machine(cfg, machine)
        if spec.machine_id in specs:
            raise ValueError(f"duplicate machine id {spec.machine_id!r}")
        folded = spec.machine_id.casefold()
        if folded in seen_folded:
            raise ValueError(
                f"machine ids {seen_folded[folded]!r} and "
                f"{spec.machine_id!r} differ only by case; "
                "provider id case-sensitivity is not assumed")
        seen_folded[folded] = spec.machine_id
        specs[spec.machine_id] = spec
    if service_only and len(specs) < 2:
        raise ValueError("need at least 2 service machines")
    # Effective ready endpoints must be per-machine (see
    # _check_ready_endpoints).  Base URLs come from the spec
    # AND the raw machine block (a generic_http machine's
    # base_url is its app base even when the spec leaves
    # base_url empty for want of one).
    base_urls = {mid: spec.base_url for mid, spec in specs.items()}
    for machine in machines:
        # Every fleet machine's base counts as a pointing-at
        # target, coordinator included: probing it wakes it
        # even though it never takes a duty shift.
        if isinstance(machine, Mapping) \
                and isinstance(machine.get("id"), str) \
                and isinstance(machine.get("base_url"), str) \
                and machine["base_url"]:
            base_urls[machine["id"]] = machine["base_url"]
    _check_ready_endpoints(specs, base_urls)
    return specs


def has_per_machine_provider(cfg: Mapping[str, Any]) -> bool:
    machines = cfg.get("machines") if isinstance(cfg, Mapping) else None
    return any(isinstance(m, Mapping) and isinstance(m.get("provider"),
                                                     Mapping)
               for m in (machines or []))


def weakest_run_cap_minutes(cfg: Mapping[str, Any]) -> Optional[float]:
    """Smallest per-node run cap, or None if no node overrides it.

    Rotation is planned by the WEAKEST node: scheduling each machine
    by its own cap makes phases drift until two machines hit their
    caps together.  One global effective duty from the minimum cap
    keeps every node's shift inside its own limit.
    """
    caps = [s.run_cap_minutes for s in specs_from_config(cfg).values()
            if s.run_cap_minutes is not None]
    return min(caps) if caps else None


def worst_cooldown_minutes(cfg: Mapping[str, Any]) -> Optional[float]:
    """Largest per-node cooldown (the cover window must fit it)."""
    cds = [s.cooldown_minutes for s in specs_from_config(cfg).values()
           if s.cooldown_minutes is not None]
    return max(cds) if cds else None


def validate_specs(cfg: Mapping[str, Any],
                   environ: Optional[Mapping[str, str]] = None, *,
                   require_secrets: bool = True,
                   handover_enabled: bool = False,
                   ) -> tuple[list[str], list[str]]:
    """(errors, warnings) for provider config + env consistency.

    Errors are startup blockers: unknown type, bad env name, missing /
    placeholder credential, API base missing/placeholder/non-https
    (sole exception: a generic_http machine with
    ``allow_insecure_localhost=true`` may use an http loopback API
    base for local testing, exactly as its adapter accepts; a
    non-bool value for that key is itself an error),
    a state_map that cannot express ``running`` (readiness could
    never be observed) or that remaps a keeper state word to a
    different state (known words are identity-only; see
    normalize_state_map), an account env mapping naming a different
    machine, and -- when the handover state machine is on -- no
    usable app-ready endpoint.  Warnings are smells that still work:
    shared credential env across machines, generic_http without an
    explicit state_map (identity assumed, unknown words fail closed).
    """
    env = os.environ if environ is None else environ
    errors: list[str] = []
    warnings: list[str] = []
    try:
        specs = specs_from_config(cfg)
    except ValueError as exc:
        return [str(exc)], warnings
    platform = cfg.get("platform") if isinstance(cfg, Mapping) else None
    if isinstance(platform, Mapping) \
            and platform.get("ready_url") not in (None, ""):
        # Same rule as load_config, for hand-built configs:
        # inherited it makes every machine probe one endpoint
        # as its own; overridden everywhere it is dead config.
        errors.append(
            "platform.ready_url is not allowed: a fleet-wide "
            "ready endpoint would be inherited as every "
            "machine's own app-ready probe (or be dead config "
            "where overridden); set provider.ready_url per "
            "machine, or use base_url + ready_path")
    seen_key_env: dict[str, str] = {}
    for spec in specs.values():
        where = f"machine {spec.machine_id!r} ({spec.provider_type})"
        if "running" not in spec.state_map.values():
            errors.append(
                f"{where}: state_map never maps any word to 'running'; "
                "readiness could never be observed")
        if spec.provider_type == "generic_http":
            paths = spec.options.get("paths")
            if not isinstance(paths, Mapping) or not all(
                    isinstance(paths.get(a), str)
                    for a in ("get_state", "resume", "suspend", "start")) \
                    and not (isinstance(paths, Mapping)
                             and isinstance(paths.get("state"), str)):
                errors.append(
                    f"{where}: generic_http needs provider.paths with "
                    "get_state/resume/suspend/start templates")
            # Same bool-only rule the adapter constructor
            # applies: a truthy string/int must not read as
            # "local testing allowed" here and then be
            # refused (or, worse, honoured differently) at
            # construction.
            if "allow_insecure_localhost" in spec.options \
                    and not isinstance(
                        spec.options["allow_insecure_localhost"], bool):
                errors.append(
                    f"{where}: allow_insecure_localhost must be "
                    "true or false")
        if spec.provider_type == "generic_http" \
                and not spec.state_map_explicit:
            warnings.append(
                f"{where}: no explicit state_map; identity mapping "
                "assumed and unknown provider words will fail closed")
        if require_secrets:
            secret = env.get(spec.api_key_env, "")
            if is_placeholder_secret(secret) or len(secret.strip()) < 8:
                errors.append(
                    f"{where}: {spec.api_key_env} is missing, a "
                    "placeholder or too short in the environment")
            base = env.get(spec.api_base_env, "") or spec.api_base_url
            if not base.strip() and spec.provider_type == "instabox":
                base = env.get("INSTABOX_API_BASE", "")
            # Full format + placeholder-host口径 (the adapter
            # constructor applies the same rules; preflight
            # must not wave through a base -- placeholder
            # host, query, empty/0 port, reinterpreted IP,
            # zone id, over-long label -- that construction
            # would then refuse, nor refuse one construction
            # accepts).  The one scheme exception mirrors the
            # generic adapter's documented local-testing key:
            # generic_http + allow_insecure_localhost=true
            # permits http for a loopback host only, every
            # other rule still applying; instabox never gets
            # the exception (its adapter hard-codes https-only
            # and load_config refuses the key there as
            # inapplicable).  Env values are stripped first,
            # exactly as the adapters strip them.
            allow_http_loopback = (
                spec.provider_type == "generic_http"
                and spec.options.get("allow_insecure_localhost")
                is True)
            if not isinstance(base, str) \
                    or not _valid_https_url(
                        base.strip(),
                        allow_http_loopback=allow_http_loopback):
                errors.append(
                    f"{where}: API base from {spec.api_base_env} must "
                    "be a real https URL in the environment"
                    + (" (http is accepted only for a loopback "
                       "host with allow_insecure_localhost=true, "
                       "for local testing)"
                       if spec.provider_type == "generic_http"
                       else ""))
        other = seen_key_env.setdefault(spec.api_key_env, spec.machine_id)
        if other != spec.machine_id:
            warnings.append(
                f"machines {other!r} and {spec.machine_id!r} share "
                f"credential env {spec.api_key_env}; cross-cloud "
                "machines should each have their own key")
        # Account env mapping, when present, must name THIS machine.
        if spec.account:
            for suffix in ("MACHINE_ID", "MACHINE_IDS"):
                raw = env.get(f"ACCOUNT_{spec.account}_{suffix}", "")
                ids = {p.strip() for p in raw.split(",") if p.strip()}
                if ids and spec.machine_id not in ids:
                    errors.append(
                        f"{where}: ACCOUNT_{spec.account}_{suffix} "
                        f"{sorted(ids)} does not name this machine; "
                        "config/env mapping mismatch")
        if handover_enabled and spec.app_ready_required:
            url = spec.app_ready_url
            if not _valid_https_url(url):
                errors.append(
                    f"{where}: handover needs an app-ready endpoint; "
                    "set a real https base_url (ready_path "
                    f"{spec.ready_path}) or provider.ready_url, or "
                    "explicitly set app_ready_required=false")
    return errors, warnings


def _status_code_of(exc: BaseException) -> Optional[int]:
    for attr in ("status_code", "status", "code"):
        value = getattr(exc, attr, None)
        if isinstance(value, int) and not isinstance(value, bool):
            return value
    if "HTTP 202" in str(exc):
        return 202
    return None


class ProviderRegistry:
    """Routes each machine to its own provider client.

    ``clients`` maps machine_id -> an adapter exposing
    get_state/resume/suspend/start for THAT machine only.  A machine
    with no client, or a call for an unknown machine, raises --
    never probes another cloud's API to find the owner.

    Thread-safety口径: ``get_all_states`` reads machines in bounded
    parallel (see there), so DISTINCT client objects may receive
    concurrent ``get_state`` calls and must tolerate that (the
    shipped adapters are stateless after construction, apart from
    their opener).  The SAME client object registered for several
    machines is never called concurrently by this registry: calls
    into one object are serialised on a per-object lock, so a
    shared client needs no thread-safety of its own.  Two distinct
    wrapper objects sharing one underlying session are distinct
    objects to the registry -- that sharing is the caller's to make
    safe.
    """

    def __init__(self, specs: Mapping[str, ProviderSpec],
                 clients: Mapping[str, Any], *,
                 ready_probe: Optional[Callable[[ProviderSpec], bool]] = None,
                 clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep):
        if set(specs) != set(clients):
            raise ValueError(
                "provider specs/clients mismatch: specs "
                f"{sorted(specs)} vs clients {sorted(clients)}")
        if len(specs) < 2:
            raise ValueError("need at least 2 service machines")
        _check_ready_endpoints(
            specs, {mid: spec.base_url
                    for mid, spec in specs.items()})
        self.specs = dict(specs)
        self.clients = dict(clients)
        # One lock per distinct client OBJECT (identity, not
        # equality): a client shared by several machines is
        # serialised, distinct clients run in parallel.  RLock so
        # a client that re-enters the registry on the same thread
        # cannot self-deadlock.
        self._client_locks: dict[int, threading.RLock] = {}
        self._client_locks_guard = threading.Lock()
        for client in self.clients.values():
            self._client_locks.setdefault(id(client),
                                          threading.RLock())
        self.ready_probe = ready_probe
        self.clock = clock
        self.sleep = sleep

    # -- routing -----------------------------------------------------
    def spec(self, machine_id: str) -> ProviderSpec:
        try:
            return self.specs[machine_id]
        except KeyError:
            raise ProviderUnknownError(
                f"machine {machine_id!r} is not in the provider "
                "registry; refusing to guess its provider") from None

    def _client(self, machine_id: str) -> Any:
        self.spec(machine_id)
        return self.clients[machine_id]

    def _lock_for(self, client: Any) -> threading.RLock:
        # setdefault under a guard: a client swapped into the
        # public clients dict after construction still gets its
        # serialisation lock instead of a KeyError.
        with self._client_locks_guard:
            return self._client_locks.setdefault(
                id(client), threading.RLock())

    @property
    def machine_ids(self) -> list[str]:
        return list(self.specs)

    def provider_type(self, machine_id: str) -> str:
        return self.spec(machine_id).provider_type

    # -- PlatformClient interface (keeper-facing) --------------------
    def get_state(self, machine_id: str) -> str:
        spec = self.spec(machine_id)
        client = self._client(machine_id)
        with self._lock_for(client):
            raw = client.get_state(machine_id)
        return spec.map_state(raw)

    def get_all_states(self) -> dict[str, str]:
        """Per-machine states; one cloud's outage yields "unknown"
        for its machines only, never masks the others.

        Bounded parallel: at most ``min(8, N)`` machines are read
        at once, so one slow cloud's deadline budget does not stack
        serially onto every other machine's (a serial sweep of N
        dead APIs could blow the keeper tick window), while a huge
        fleet still cannot fan out unboundedly.  Result order is
        the registry (config) order regardless of completion order,
        and each machine's failure is isolated to its own
        ``"unknown"``.  Machines sharing one client object are
        serialised by the per-object lock in ``get_state`` (see the
        class thread-safety口径); distinct clients run truly in
        parallel."""
        ids = list(self.specs)

        def _one(mid: str) -> str:
            try:
                return self.get_state(mid)
            except Exception:
                return "unknown"  # isolate; BaseException not caught

        with concurrent.futures.ThreadPoolExecutor(
                max_workers=min(8, len(ids)),
                thread_name_prefix="provider-states") as pool:
            # pool.map yields in submission order: config order
            # is preserved even if a later machine answers first.
            return dict(zip(ids, pool.map(_one, ids)))

    def perform_action(self, machine_id: str, action: str) -> ActionResult:
        """One write call, outcome classified, never raised for a
        provider-side failure (callers decide retry vs fail).  A 202
        -- returned or raised by an adapter that treats it as
        unconfirmed -- is ``api_ok`` + ``accepted_async``: accepted,
        NOT ready; poll with wait_until_ready."""
        if action not in WRITE_ACTIONS:
            raise ValueError(f"unknown action {action!r}")
        client = self._client(machine_id)
        try:
            with self._lock_for(client):
                result = getattr(client, action)(machine_id)
        except Exception as exc:
            code = _status_code_of(exc)
            if code == 202:
                return ActionResult(machine_id, action, api_ok=True,
                                    accepted_async=True, status_code=202)
            return ActionResult(
                machine_id, action, api_ok=False, status_code=code,
                error=f"{type(exc).__name__}: {exc}"[:300])
        code = None
        if isinstance(result, int) and not isinstance(result, bool):
            code = result
        elif isinstance(result, Mapping):
            raw = result.get("status_code", result.get("status"))
            if isinstance(raw, int) and not isinstance(raw, bool):
                code = raw
        if code is not None and not 200 <= code < 300:
            return ActionResult(machine_id, action, api_ok=False,
                                status_code=code,
                                error=f"provider returned HTTP {code}")
        return ActionResult(machine_id, action, api_ok=True,
                            accepted_async=(code == 202),
                            status_code=code)

    def resume(self, machine_id: str) -> None:
        self._raise_unless_accepted(self.perform_action(machine_id, "resume"))

    def start(self, machine_id: str) -> None:
        self._raise_unless_accepted(self.perform_action(machine_id, "start"))

    def suspend(self, machine_id: str) -> None:
        self._raise_unless_accepted(
            self.perform_action(machine_id, "suspend"))

    @staticmethod
    def _raise_unless_accepted(result: ActionResult) -> None:
        if not result.api_ok:
            raise ProviderUnknownError(
                f"{result.action} {result.machine_id} not accepted: "
                f"{result.error or 'unknown provider error'}")

    # -- readiness ---------------------------------------------------
    def probe_app_ready(self, machine_id: str) -> bool:
        """One app-ready probe (GET ready_url).  Only call this on a
        machine already known running: probing a resting machine's
        app URL could wake it on some platforms."""
        spec = self.spec(machine_id)
        if self.ready_probe is not None:
            return bool(self.ready_probe(spec))
        return http_ready_probe(spec)

    def wait_until_ready(
            self, machine_id: str, *,
            ready_timeout_seconds: Optional[float] = None,
            app_ready_timeout_seconds: Optional[float] = None,
            poll_interval_seconds: Optional[float] = None,
            ready_probe: Optional[Callable[[ProviderSpec], bool]] = None,
            clock: Optional[Callable[[], float]] = None,
            sleep: Optional[Callable[[float], None]] = None,
            ) -> ReadinessResult:
        """Poll instance-running, then app-ready, each on ITS OWN
        per-provider timeout.  Returns as soon as both hold; a stage
        timeout reports that stage.  cooldown/down fail fast (the
        instance is not coming up by polling); transient API errors
        are retried until the stage deadline, Fail-Closed (never
        reported ready on an error)."""
        spec = self.spec(machine_id)
        clock = clock or self.clock
        sleep = sleep or self.sleep
        provider_timeout = spec.ready_timeout_seconds \
            if ready_timeout_seconds is None else ready_timeout_seconds
        app_timeout = spec.app_ready_timeout_seconds \
            if app_ready_timeout_seconds is None \
            else app_ready_timeout_seconds
        poll = spec.poll_interval_seconds \
            if poll_interval_seconds is None else poll_interval_seconds
        # Same caps as spec_from_machine, judged overflow-
        # safely by range comparison (nan/inf/1e308/10**400
        # all fail it without a float conversion): a giant
        # override -- or a hand-built spec carrying one --
        # must not pin the wait or overflow sleep/deadline
        # arithmetic.
        for name, value, cap in (
                ("ready_timeout_seconds", provider_timeout,
                 MAX_READY_TIMEOUT_SECONDS),
                ("app_ready_timeout_seconds", app_timeout,
                 MAX_READY_TIMEOUT_SECONDS),
                ("poll_interval_seconds", poll,
                 MAX_POLL_INTERVAL_SECONDS)):
            if isinstance(value, bool) \
                    or not isinstance(value, (int, float)) \
                    or not 0 < value <= cap:
                raise ValueError(
                    f"{name} must be a finite number in "
                    f"(0, {cap:g}], got {value!r}")
        probe = ready_probe or self.ready_probe
        started = clock()
        if isinstance(started, bool) or not isinstance(
                started, (int, float)) or not math.isfinite(started):
            raise ValueError("clock must return finite seconds")
        result = ReadinessResult(machine_id=machine_id, ready=False)

        def finish(stage: str, error: str = "") -> ReadinessResult:
            result.stage = stage
            result.error = error
            result.elapsed_seconds = max(0.0, clock() - started)
            return result

        # Stage 2: instance running.
        deadline = started + provider_timeout
        while True:
            result.polls += 1
            try:
                state = self.get_state(machine_id)
                result.api_ok = True
                result.last_state = state
                result.error = ""
            except Exception as exc:
                state = None
                result.error = f"{type(exc).__name__}: {exc}"[:300]
            if state == "running":
                result.instance_running = True
                running_seen_at = clock()
                break
            if state in ("cooldown", "down"):
                return finish(
                    "failed",
                    f"instance is {state}; polling will not bring it up")
            remaining = deadline - clock()
            if remaining <= 0:
                return finish(
                    "provider",
                    result.error or
                    f"instance not running within {provider_timeout:.0f}s "
                    f"(last state {result.last_state!r})")
            sleep(min(poll, remaining))
        # Stage 3: app ready.
        if not spec.app_ready_required:
            result.app_ready = None
            result.ready = True
            return finish("ready")
        result.app_ready = False
        app_deadline = clock() + app_timeout
        # may_touch TOCTOU: the running observation that
        # authorises an app probe ages.  Probing a machine
        # that has since been suspended can wake a resting
        # machine (fake sleep / aligned clocks), so a probe
        # is only issued on a running observation younger
        # than this TTL; older evidence is refreshed through
        # the provider API first, and a machine no longer
        # running is never probed again in this wait.
        state_ttl = min(max(float(poll), 1.0), 30.0)
        while True:
            result.polls += 1
            if clock() - running_seen_at > state_ttl:
                try:
                    state = self.get_state(machine_id)
                    result.api_ok = True
                    result.last_state = state
                except Exception as exc:
                    state = None
                    result.error = (
                        f"{type(exc).__name__}: {exc}")[:300]
                if state == "running":
                    running_seen_at = clock()
                elif state in ("suspended", "cooldown", "down"):
                    result.instance_running = False
                    return finish(
                        "failed",
                        f"instance became {state} during app "
                        "wait; not probing a resting machine")
                else:
                    # Unknown: touch nothing this round.
                    remaining = app_deadline - clock()
                    if remaining <= 0:
                        return finish(
                            "app", result.error or
                            "app not ready; instance state "
                            "unknown at deadline")
                    sleep(min(poll, remaining))
                    continue
            try:
                ok = bool(probe(spec)) if probe is not None \
                    else http_ready_probe(spec)
                result.error = "" if ok else "app not ready yet"
            except Exception as exc:
                ok = False
                result.error = f"{type(exc).__name__}: {exc}"[:300]
            if ok:
                result.app_ready = True
                result.ready = True
                return finish("ready")
            remaining = app_deadline - clock()
            if remaining <= 0:
                return finish(
                    "app",
                    result.error or
                    f"app not ready within {app_timeout:.0f}s")
            sleep(min(poll, remaining))

    def resume_and_wait(self, machine_id: str, *,
                        action: str = "resume", **wait_kw: Any,
                        ) -> tuple[ActionResult, Optional[ReadinessResult]]:
        """Accept-then-poll: API success (incl. 202) only starts the
        readiness wait; it is never itself readiness.  If the API
        rejects the action, no polling happens."""
        accepted = self.perform_action(machine_id, action)
        if not accepted.api_ok:
            return accepted, None
        return accepted, self.wait_until_ready(machine_id, **wait_kw)



_PROBE_THREADS: set = set()
_PROBE_THREADS_LOCK = threading.Lock()
_MAX_PROBE_THREADS = 32


def _content_encodings(headers: Any) -> list[str]:
    values = []
    if headers is not None:
        get_all = getattr(headers, "get_all", None)
        if callable(get_all):
            values = list(get_all("Content-Encoding") or [])
        elif hasattr(headers, "get"):
            value = headers.get("Content-Encoding")
            if value is None and hasattr(headers, "items"):
                value = ",".join(str(v) for k, v in headers.items()
                                 if str(k).lower() == "content-encoding")
            if value:
                values = [value]
    tokens = []
    for value in values:
        tokens.extend(t.strip().lower() for t in str(value).split(",")
                      if t.strip())
    return tokens


def _decode_content(raw: bytes, headers: Any, cap: int) -> bytes:
    """Undo Content-Encoding with a hard OUTPUT cap.

    We ask for identity, but a peer may still send gzip/deflate
    unsolicited: decoding it bounded (output cap, complete-stream
    and no-trailing-garbage checks) beats treating a healthy
    provider as permanently unknown, and a zip bomb hits the
    same cap as a plain oversized body.  Unknown codings raise.
    """
    body = raw
    for token in reversed(_content_encodings(headers)):
        if token == "identity":
            continue
        if token in ("gzip", "x-gzip"):
            wbits = 31
        elif token == "deflate":
            wbits = 15
        else:
            raise ValueError(f"unsupported content-encoding {token!r}")
        obj = zlib.decompressobj(wbits)
        try:
            body = obj.decompress(body, cap + 1)
        except zlib.error as exc:
            raise ValueError("corrupt compressed body") from exc
        if len(body) > cap or obj.unconsumed_tail:
            raise ValueError("decompressed body too large")
        if not obj.eof or obj.unused_data:
            raise ValueError("truncated/trailing compressed body")
    if len(body) > cap:
        raise ValueError("body too large")
    return body


def http_ready_probe(spec: ProviderSpec) -> bool:
    """Default /readyz probe: https (http only for loopback), no
    redirects, 2xx (+ optional body substring) means ready.

    ``api_timeout_seconds`` is a TOTAL deadline for the probe,
    not a per-recv socket timeout: a slow-drip peer (headers or
    body a byte at a time, each recv resetting a plain socket
    timeout) must not pin the keeper tick.  The whole probe
    therefore runs in a daemon watchdog thread joined only
    until the deadline -- mirroring the provider adapters --
    and the body is additionally read in chunks against the
    deadline, the underlying socket timeout shrunk to the time
    remaining before every chunk.  Exceeding the deadline is
    simply not-ready (False), never a hang; on expiry the
    response socket is shut down best-effort so the abandoned
    thread unblocks.  With no ``ready_expect`` substring the
    2xx status alone proves readiness, so the body is not read
    at all; with one, reading stops as soon as it is found, at
    EOF, at the 64KiB body cap, or at the deadline, whichever
    is first.  Misconfiguration (no URL, non-https,
    credentials, bad timeout) still raises
    ProviderUnknownError; connect/header transport errors
    propagate to the caller, which treats them as not-ready,
    and a body read error is not-ready."""
    url = spec.app_ready_url
    if not url:
        raise ProviderUnknownError(
            f"machine {spec.machine_id!r} has no app-ready URL "
            "(set base_url/ready_path or provider.ready_url)")
    # Defence in depth for a hand-built spec that never went
    # through spec_from_machine: the same strict format +
    # placeholder-host口径 (http only for loopback), refused
    # before any network touch -- a placeholder/malformed
    # ready URL must never be probed.
    if not _valid_https_url(url, allow_http_loopback=True):
        raise ProviderUnknownError(
            f"refusing ready probe for {spec.machine_id!r}: "
            "ready URL is not a real https URL (placeholder "
            "host, credentials, query/fragment or malformed "
            "host/port)")
    # Same (0, 30] cap spec_from_machine enforces, range-
    # judged so 1e308/10**400/nan/inf/bool on a hand-built
    # spec are refused before any deadline arithmetic.
    if isinstance(spec.api_timeout_seconds, bool) \
            or not isinstance(spec.api_timeout_seconds,
                              (int, float)) \
            or not 0 < spec.api_timeout_seconds \
            <= MAX_API_TIMEOUT_SECONDS:
        raise ProviderUnknownError(
            f"machine {spec.machine_id!r} api_timeout_seconds must "
            f"be a finite number in (0, "
            f"{MAX_API_TIMEOUT_SECONDS:g}]")

    class _NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *a, **k):
            return None

    req = urllib.request.Request(url, method="GET",
                                 headers={"Accept": "application/json",
                                          "Accept-Encoding": "identity"})
    opener = urllib.request.build_opener(_NoRedirect,
                                         urllib.request.ProxyHandler({}))
    deadline = time.monotonic() + float(spec.api_timeout_seconds)
    holder: dict[str, Any] = {}

    def _probe() -> bool:
        with opener.open(req, timeout=spec.api_timeout_seconds) as resp:
            holder["resp"] = resp
            if time.monotonic() >= deadline:
                return False  # headers alone ate the total deadline
            if not 200 <= int(resp.status) < 300:
                return False
            if not spec.ready_expect:
                # Status alone proves readiness; no body read.
                return True
            expect = spec.ready_expect.encode("utf-8", "replace")
            encodings = _content_encodings(
                getattr(resp, "headers", None))
            compressed = any(t != "identity" for t in encodings)
            body = bytearray()
            read_chunk = getattr(resp, "read1", None) or resp.read
            while len(body) < 65536:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False  # total deadline exceeded
                # Shrink the socket timeout to the time left, so
                # a stall after a slow drip also ends at the
                # deadline instead of one full timeout past it.
                # Best-effort: the watchdog join and the deadline
                # check after every chunk are the bounds that
                # always apply.
                try:
                    sock = resp.fp.raw._sock  # type: ignore[attr-defined]
                    sock.settimeout(remaining)
                except Exception:
                    pass
                try:
                    chunk = read_chunk(min(8192, 65536 - len(body)))
                except (TimeoutError, OSError):
                    # A socket timeout here is the deadline
                    # expiring mid-drip (timeout was set to the
                    # remainder); any other read error is
                    # likewise not-ready evidence, never a
                    # tick-pinning retry.
                    return False
                if time.monotonic() >= deadline:
                    return False  # arrived past the total deadline
                if not chunk:
                    break  # EOF
                body += chunk
                if not compressed and expect in body:
                    return True
            if compressed:
                try:
                    decoded = _decode_content(
                        bytes(body), getattr(resp, "headers", None),
                        65536)
                except ValueError:
                    return False
                return expect in decoded
            return expect in body

    def _run() -> None:
        try:
            holder["value"] = _probe()
        except BaseException as exc:  # re-raised in the caller
            holder["error"] = exc

    thread = threading.Thread(target=_run, daemon=True,
                              name="ready-probe-deadline-watchdog")
    with _PROBE_THREADS_LOCK:
        _PROBE_THREADS.difference_update(
            {t for t in _PROBE_THREADS if not t.is_alive()})
        if len(_PROBE_THREADS) >= _MAX_PROBE_THREADS:
            # Abandoned slow-drip/DNS threads must not
            # accumulate without bound across ticks.
            return False
        _PROBE_THREADS.add(thread)
    thread.start()
    thread.join(max(0.0, deadline - time.monotonic()))
    if thread.is_alive() or time.monotonic() >= deadline:
        # Slow drip past the total deadline: not-ready, and the
        # tick is freed now.  Shut the response socket down
        # best-effort so the abandoned daemon thread unblocks
        # instead of lingering on the dripping peer.
        resp = holder.get("resp")
        if resp is not None:
            try:
                sock = resp.fp.raw._sock  # type: ignore[attr-defined]
                try:
                    sock.shutdown(2)  # SHUT_RDWR
                except Exception:
                    pass
                sock.close()
            except Exception:
                pass
            try:
                resp.close()
            except Exception:
                pass
        return False
    if "error" in holder:
        raise holder["error"]
    return bool(holder.get("value"))


__all__ = [
    "KNOWN_STATES", "PROVIDER_TYPES", "WRITE_ACTIONS",
    "ProviderUnknownError", "ProviderSpec", "ActionResult",
    "ReadinessResult", "ProviderRegistry", "spec_from_machine",
    "specs_from_config", "has_per_machine_provider",
    "weakest_run_cap_minutes", "worst_cooldown_minutes",
    "validate_specs", "normalize_state_map", "http_ready_probe",
    "is_placeholder_secret", "is_placeholder_url",
]
