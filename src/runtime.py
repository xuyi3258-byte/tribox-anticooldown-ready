"""Turnkey keeper runtime: rotation clock + tick loop + heartbeat.

Given config.json (single source) and a platform adapter, it computes
who is duty/next/prev from a wall-clock anchor, plans with the
Fail-Closed keeper, and -- only when execution is explicitly enabled
-- executes, issues/renews the fencing token, sends the sentinel
heartbeat, and pushes the confirmed-running duty target to an entry
layer (file and/or webhook and/or callback).

Shadow mode (``execute=False``, the default) is READ-ONLY with respect
to every side effect this module owns: it issues no fencing token,
sends no heartbeat, pushes no entry, writes no state files and calls
no resume/suspend/start.  The ``fence`` in a shadow result is only the
current token read back if this holder already owns it, else None.

Actual serving machine (cover): when an emergency/prewarm/PAD cover
wake is confirmed running, the entry push and the sentinel heartbeat
point at the COVER, not at the rotation duty that is down/cooldown
(or, for a prewarm/PAD cover, at the incoming machine the cover
substitutes for).  The cover override is persisted
(``serving-state.json``) so later ticks and keeper restarts keep
pointing at the machine actually serving, until the rotation duty
is confirmed running again (recovery, or a handover to a running
duty -- which may be the cover itself) or the cover is known to
have stopped.  The keeper plan is serving-aware: once the new
serving machine is confirmed (app-ready too in handover mode) and
the drain since the entry/serving switch elapsed, the superseded
outgoing machine (previous duty, or the rotation duty after an
early handover) is actively suspended instead of being left to hit
its run cap and cool down; the serving machine itself is never
suspended, and a just-suspended machine is not immediately
re-woken as a cover candidate (hysteresis, persisted in
``duty-state.json``).  A crashed tick's
pending intent is replayed only while it is young (see
``PENDING_INTENT_MAX_AGE_SECONDS``) and still relevant to the current
rotation slot; an expired/irrelevant intent is discarded and the tick
re-plans from live state instead of waking/suspending whoever the old
intent named.  A heartbeat sequence fault skips the heartbeat only --
it never kills the tick or blocks the entry push.  Entry pushes are
de-duplicated per channel+destination but refreshed after
``ENTRY_REFRESH_SECONDS`` so the entry target's ``at`` stays fresh
inside a long shift and a changed destination is pushed immediately.
Entry ``at`` is strictly monotonic across pushes (persisted before
each push, millisecond-bumped within the same second), so a
same-tick rollback followed by a switch -- or a failed switch
followed by its rollback -- is never rejected by the entry layer
as an ambiguous same-fence/same-``at`` replay naming another duty.

State reads and PAD -- read this before wiring an adapter:
``read_states`` reads the state of ALL service machines every tick,
because ``Keeper.plan`` needs the full picture (cold start, cover and
post-handover suspend all depend on non-duty states).  That is only
safe under a hard adapter contract: ``get_state``/``get_all_states``
MUST be side-effect free platform-API metadata reads.  They must not
probe/health-check the machine itself, wake it, reset its idle timer
or extend/reset its continuous-run clock.  Verify that property
against your provider's docs / a throwaway machine BEFORE enabling
``--execute`` (and ideally before shadow, so shadow observations are
honest); if a state read has side effects on your platform, this
runtime's full-state read is not safe to use as-is -- do not "fix" it
by probing only the duty machine, because plan() would then be
deciding on invented states.  PAD (``pad_skip.pad_minutes``) is the
pre-emptive avoidance deadline -- hand over that long before the run
cap.  It is NOT activity padding: nothing here probes a machine to
earn tier-up extensions, and resting machines are never touched by
any write action.

Cross-cloud handover (``handover.enabled``, see provider_registry):
each machine may sit on a different provider with its own type,
credential env, state map and timeouts; rotation is planned by the
weakest node (minimum run cap, maximum cooldown).  A scheduled
handover is a persisted state machine -- PREPARE -> RESUME_NEXT ->
WAIT_PROVIDER -> WAIT_APP_READY -> SWITCH_TRAFFIC -> VERIFY_ENTRY ->
DRAIN_OLD -> SUSPEND_OLD -> COMPLETE -- advanced one tick at a time
and persisted after every transition, so a keeper crash resumes from
the recorded phase instead of re-deciding.  Traffic switches only
when the incoming machine is provider-running AND app-ready
(/readyz), never merely because the shift clock ran out: if the new
machine times out, the old one keeps serving and is not suspended;
if the entry switch/verify fails, the old one is not suspended
either (and a partial switch is rolled back; after a rollback the
candidate recovering ready does not flip serving back by itself).
App-ready timeouts measure CONTINUOUS probe failure from the first
failed probe, and a switching candidate gets a short grace, so one
/readyz jitter neither wakes a cover, excludes the serving machine,
switches entry, nor kills a handover.  Probing itself is A11-gated
through ``may_touch``: only the serving machine, the duty machine,
the next duty inside its prewarm window, the active handover
candidate and cover machines are ever app-ready probed -- a resting
machine that happens to be running is never probed -- and one probe
result per machine is cached for the whole tick so every consumer
sees the same answer.  Startup durations
(resume -> app-ready) are recorded per machine and widen the prewarm
window dynamically -- including the last-resort threshold for an
excluded/avoided candidate (cap - PAD - its dynamic prewarm), so a
slow starter is woken in time; a node that fails a handover is
excluded from rotation candidacy for a cooldown period.  Persisted
handover/node-health numeric fields are validated on load (a bad
value is a clean corrupt-state error, Fail-Closed in every execute
mode -- legacy included, since it still honours entry-rollback
protection from the terminal record -- and warning-only in shadow,
never a tick crash loop; a terminal record carrying an unresolved
entry rollback must also carry a valid ``finished_at``, the stamp
restart derivation keys on; a non-terminal active handover found
while handover is disabled/legacy likewise Fail-Closes every
execute construction/reload -- the legacy plan must never run over
an in-flight handover -- and only warns in shadow; ``history: null``
loads normalised to ``[]``, and ``cover_after`` is fully validated
-- a prewarm cover must carry an integer ``shift_index``, ``reason``
must be a string or null, ``since`` finite -- and normalised to the
known cover fields, so terminal derivation cannot crash on it).
Every state file is parsed strictly: NaN/Infinity constants are
rejected anywhere in the document and pathologically deep nesting
becomes the loader's usual corrupt/ignore outcome instead of a
RecursionError crash (shadow included).  Handover records (history
entries and the inherited-rollback marker included), node-health
records and the serving cover are all rebuilt from their known
schema fields on load -- unknown keys, deeply nested junk included,
are stripped rather than retained/deepcopied/re-persisted; the
keeper pending intent is rebuilt the same way, and discarding a
stale one rewrites ``keeper.json`` from the keeper-state schema
rather than echoing the raw file back; and
``entry_destinations`` must map channel -> destination-hash string;
event timestamps in the future are
clamped to the tick's ``now`` and persisted by an executing
fence-holding tick,
so phase deadlines and the drain are measured from the clamp, not
deferred by clock skew.  The DRAIN_OLD/SUSPEND_OLD gate re-checks
the entry switch age for the CURRENT destinations: a destination
changed (or channel added) during drain must first receive a
ready:true push and drain afresh -- a failed push neither
terminates the handover nor suspends the old machine.  Cover
crash-recovery inference also consults entry-state ready:true
evidence for a current destination, so with N>=4 the actually
serving machine is recovered instead of sticking on a down duty
(the inferred machine must still be running and app-ready).
"""
from __future__ import annotations

import contextlib
import copy
import fcntl
import hashlib
import http.client
import ipaddress
import json
import logging
import math
import os
import re
import socket
import sys
import tempfile
import threading
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Optional

try:
    from .provider_registry import (http_ready_probe, specs_from_config,
                                    weakest_run_cap_minutes,
                                    worst_cooldown_minutes)
    from .keeper import (Keeper, KeeperDecision, MAX_FENCE_COUNTER,
                         _normalize_keeper_state,
                         _pending_intent_view)
    from .scheduler import (FencingArbiter, MAX_HANDOVER_DRAIN_SECONDS,
                            MAX_HANDOVER_TIMEOUT_SECONDS,
                            MAX_TIMING_MINUTES, _atomic_write_json,
                            _file_lock, _loads_strict, _read_state_text,
                            _same_file_alias, _validate_https_url,
                            eff_duty_minutes, load_config, may_touch,
                            rotation_feasibility)
except ImportError:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from provider_registry import (http_ready_probe, specs_from_config,
                                   weakest_run_cap_minutes,
                                   worst_cooldown_minutes)
    from keeper import (Keeper, KeeperDecision, MAX_FENCE_COUNTER,
                        _normalize_keeper_state,
                        _pending_intent_view)
    from scheduler import (FencingArbiter, MAX_HANDOVER_DRAIN_SECONDS,
                           MAX_HANDOVER_TIMEOUT_SECONDS,
                           MAX_TIMING_MINUTES, _atomic_write_json,
                           _file_lock, _loads_strict, _read_state_text,
                           _same_file_alias, _validate_https_url,
                           eff_duty_minutes, load_config, may_touch,
                           rotation_feasibility)

log = logging.getLogger("tribox.keeper")

KNOWN_STATES = ("running", "suspended", "cooldown", "down")
WRITE_ACTIONS = ("resume", "suspend", "start")
_PLACEHOLDER_SECRETS = {"replace-me", "replace_me", "changeme", "change-me",
                        "example", "placeholder", "todo", "tbd", "none",
                        "null", "xxx", "your-token", "your-api-key"}
# Placeholder SUBSTRINGS, one口径 in every layer
# (provider_registry, keeper_main, both adapters, the
# sentinel Worker): a suffix glued onto a template word
# (``placeholder-1234567890``, ``changeme1234567890``,
# ``xx-your-key-...``) must not pass as a real secret merely
# by meeting the length floor.  Short words (``xxx``/
# ``todo``) stay exact/prefix-only so a real key merely
# containing them is not false-killed.
_PLACEHOLDER_SUBSTRINGS = ("placeholder", "replace-me", "replace_me",
                           "changeme", "change-me", "your-", "your_",
                           "example")
_ENV_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_HOLDER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
# rotation.anchor_epoch sanity bound: 2100-01-01 UTC.  0 is allowed
# (deterministic phase, just arbitrary) but keeper_main warns on it.
_MAX_ANCHOR_EPOCH = 4102444800.0
_MIN_SECRET_LEN = 16
# A pending intent older than this is never replayed: it is discarded
# and the tick re-plans from live state.  Re-planning re-derives any
# still-needed action, so a tight bound loses nothing; replaying a
# stale intent could resume a now-resting machine or suspend the
# current duty.  30 min is far above a normal crash-recovery gap
# (one tick) and far below a rotation cycle.
PENDING_INTENT_MAX_AGE_SECONDS = 30 * 60.0
# Intent timestamps slightly in the future are clock skew; beyond this
# the timestamp cannot be trusted for the age check, so discard.
_PENDING_FUTURE_SKEW_SECONDS = 300.0
# Entry de-duplication window: re-push the (unchanged) serving target
# once the last successful push is older than this, so the entry
# layer's target ``at`` never ages toward its max-age inside a long
# shift / long cover, and a lost entry state self-heals within ~1h.
ENTRY_REFRESH_SECONDS = 3600.0
# Entry payload ``at`` future tolerance at the entry layer
# (entry_proxy CLOCK_SKEW_SECONDS): a persisted entry-at floor
# further than this ahead of ``now`` can never allocate an
# acceptable payload again under the same fence.
_ENTRY_AT_FUTURE_SKEW_SECONDS = 300.0
# Sequence counters (heartbeat seq / tick counter) above this are
# corrupt/forged, not a long-lived deployment (~31 years at 1/s):
# adopting one would poison every later comparison, so loading or
# allocating past the cap is an explicit corrupt-state error.
_MAX_SEQ_COUNTER = 1_000_000_000
# Every file the runner itself owns inside state_dir.  An
# entry.target_file aliasing any of these (same realpath or
# hardlink) would let an entry push overwrite fence/duty/
# handover state with a duty payload -- refused at
# construction.  A target elsewhere in state_dir (the
# templates' entry.json) stays legitimate.
_STATE_FILENAMES = (
    "fence.json", "keeper.json", "heartbeat-seq.json",
    "tick-counter.json", "duty-state.json", "entry-state.json",
    "entry-at.json", "serving-state.json",
    "handover-state.json", "startup-stats.json",
    "node-health.json", "tick.lock")
# Keeper wake reasons that put a cover machine into actual service.
# PAD early handover (next duty) and serving-PAD relief are early
# handovers, not mere prewarms: once the incoming machine is
# confirmed running (and app-ready in handover mode) serving
# switches to it immediately, and the superseded outgoing machine
# is retire-suspended after drain instead of cooling down at cap.
_COVER_REASONS = frozenset({
    "duty_unavailable_cover", "duty_unavailable_cover_candidate",
    "prewarm_cover_candidate", "late_prewarm_cover_candidate",
    "pad_early_handover", "pad_early_handover_cover_candidate",
    "serving_pad_early_handover",
    "serving_pad_early_handover_cover_candidate"})
_PREWARM_COVER_REASONS = frozenset({
    "prewarm_cover_candidate", "late_prewarm_cover_candidate",
    "pad_early_handover", "pad_early_handover_cover_candidate",
    "serving_pad_early_handover",
    "serving_pad_early_handover_cover_candidate"})
# Plain prewarm wakes only become the serving machine when the duty
# itself is not running (duty suspended/down in its prewarm window);
# a normal prewarm while the duty serves must not cut over early.
_PREWARM_REASONS = frozenset({
    "scheduled_prewarm", "late_prewarm_missed_window"})
# Persisted handover state machine (cross-cloud).  FAILED is the only
# extra terminal phase: the old machine keeps serving, untouched.
HANDOVER_PHASES = ("PREPARE", "RESUME_NEXT", "WAIT_PROVIDER",
                   "WAIT_APP_READY", "SWITCH_TRAFFIC", "VERIFY_ENTRY",
                   "DRAIN_OLD", "SUSPEND_OLD", "COMPLETE")
HANDOVER_TERMINAL = ("COMPLETE", "FAILED")
# The only fields a serving cover / handover ``cover_after`` may
# carry; anything else on disk is junk and is stripped on load.
_COVER_FIELDS = ("machine_id", "kind", "reason", "rotation_duty",
                 "shift_index", "since")
# Phases in which traffic still belongs to the outgoing machine.
_HANDOVER_OLD_SERVES = frozenset({
    "PREPARE", "RESUME_NEXT", "WAIT_PROVIDER", "WAIT_APP_READY",
    "SWITCH_TRAFFIC", "VERIFY_ENTRY"})
_STARTUP_SAMPLES_KEPT = 20
# A handover candidate that was verified app-ready and then fails
# ONE /readyz probe in SWITCH_TRAFFIC..SUSPEND_OLD is not instantly
# fault-exited: the failure must persist for this short grace (a
# later probe still failing, with no ready probe in between) before
# the handover rolls back and excludes it.  Known provider death
# (cooldown/down/suspended) is not a probe jitter and still rolls
# back immediately.  Likewise the running-but-not-ready timeout in
# _filter_plan_writes is anchored at the first observed failure
# (not_ready_since), never at running_since: a machine that served
# ready for hours does not "time out" on its first failed probe.
_CANDIDATE_NOT_READY_GRACE_SECONDS = 30.0
# Intermittent readiness must not evade the app-ready
# timeout / candidate rollback forever (ready, fail, ready,
# fail -- never continuously failing, never reliably
# serving), but ONE ready probe after a single jitter is a
# genuine recovery and clears the episode exactly as
# before.  Compromise: recoveries are counted as flaps in a
# window (duty-state not_ready_flap_since/not_ready_flaps,
# handover candidate_* equivalents); at the threshold the
# episode anchors at the window start and thereafter
# clears only on SUSTAINED readiness (ready probes spanning
# _READY_SUSTAINED_SECONDS with no failed probe between).
_READY_SUSTAINED_SECONDS = 30.0
_NOT_READY_FLAP_THRESHOLD = 3


class _FenceLost(Exception):
    """Fencing token lost mid-tick: stop all further writes at once.

    Raised by the write guards (handover transition / platform
    perform / entry push) so a stale keeper cannot suspend the old
    machine, push entry, or commit state after another holder took
    over.  The persisted phase is left exactly as the new holder
    will recover it.
    """


@dataclass
class RotationSlot:
    duty_id: str
    next_duty_id: str
    prev_duty_id: str
    minutes_into_shift: float
    minutes_until_handover: float
    minutes_since_handover: float
    shift_index: int
    eff_duty: float


def _is_finite_number(value: Any) -> bool:
    """Safe finite check for persisted/config numbers.

    ``math.isfinite`` on a huge JSON integer (e.g. 10**400) raises
    OverflowError converting it to float; such a value is simply
    not a usable finite number here, never a tick crash.  This is
    the finite half of ``KeeperRunner._valid_epoch`` semantics,
    shared by every loader/check that may see untrusted numbers.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    try:
        return math.isfinite(float(value))
    except OverflowError:
        return False


def rotation_slot(service_ids: list[str], *, eff_duty: float,
                  anchor_epoch: float, now: float) -> RotationSlot:
    """Duty/next/prev + timings from a fixed wall-clock anchor.

    Deterministic across restarts/processes: shift k covers
    [anchor + k*eff, anchor + (k+1)*eff), duty = ids[k mod N].
    """
    if len(service_ids) < 2:
        raise ValueError("need at least 2 service machines")
    if not _is_finite_number(eff_duty) or eff_duty <= 0:
        raise ValueError("eff_duty must be positive")
    if not (_is_finite_number(anchor_epoch) and _is_finite_number(now)):
        raise ValueError("anchor/now must be finite")
    elapsed_min = (now - anchor_epoch) / 60.0
    k = math.floor(elapsed_min / eff_duty)
    into = elapsed_min - k * eff_duty
    n = len(service_ids)
    return RotationSlot(
        duty_id=service_ids[k % n],
        next_duty_id=service_ids[(k + 1) % n],
        prev_duty_id=service_ids[(k - 1) % n],
        minutes_into_shift=into,
        minutes_until_handover=eff_duty - into,
        minutes_since_handover=into,
        shift_index=k,
        eff_duty=eff_duty,
    )


def _section(cfg: Any, name: str) -> dict:
    """Config section as a dict; anything else is treated as absent.

    Runtime-side defence (config validation proper lives in
    scheduler.load_config): a malformed sentinel/entry/keeper section
    must degrade to "feature off / defaults", never crash a tick.
    """
    if isinstance(cfg, dict):
        value = cfg.get(name)
        if isinstance(value, dict):
            return value
    return {}


def _num(value: Any, name: str, default: float) -> float:
    if value is None:
        return float(default)
    if isinstance(value, bool) or not isinstance(value, (int, float)) \
            or not _is_finite_number(value):
        raise ValueError(f"{name} must be a finite number, got {value!r}")
    return float(value)


def run_cap_from_config(cfg: dict[str, Any]) -> float:
    """Planning run cap = weakest node: the minimum of the fleet
    ``run_cap_minutes`` and every per-machine provider cap.  One
    global effective duty from the minimum keeps phases aligned and
    every shift inside every node's own cap."""
    cap = _num(cfg.get("run_cap_minutes"), "run_cap_minutes", 120)
    weakest = weakest_run_cap_minutes(cfg)
    return min(cap, weakest) if weakest is not None else cap


def cooldown_from_config(cfg: dict[str, Any]) -> float:
    """Planning cooldown = worst node: maximum of the fleet scalar
    (already the worst tier when tiers are configured) and every
    per-machine provider cooldown."""
    cooldown = _num(cfg.get("cooldown_minutes"), "cooldown_minutes", 60)
    worst = worst_cooldown_minutes(cfg)
    return max(cooldown, worst) if worst is not None else cooldown


def eff_from_config(cfg: dict[str, Any]) -> float:
    pad = _section(cfg, "pad_skip")
    return eff_duty_minutes(
        _num(cfg.get("shift_minutes"), "shift_minutes", 180),
        run_cap_from_config(cfg),
        _num(pad.get("pad_minutes"), "pad_skip.pad_minutes", 15))


def feasibility_from_config(cfg: dict[str, Any]) -> dict[str, Any]:
    machines = cfg.get("machines") if isinstance(cfg, dict) else None
    service = [m for m in (machines or [])
               if isinstance(m, dict) and m.get("role") == "service"]
    pad = _section(cfg, "pad_skip")
    return rotation_feasibility(
        len(service),
        _num(cfg.get("shift_minutes"), "shift_minutes", 180),
        run_cap_from_config(cfg),
        pad_minutes=_num(pad.get("pad_minutes"), "pad_skip.pad_minutes", 15),
        idle_pause_minutes=_num(cfg.get("idle_pause_minutes"),
                                "idle_pause_minutes", 30),
        prewarm_minutes=_num(cfg.get("prewarm_minutes"), "prewarm_minutes", 5),
        cooldown_minutes=cooldown_from_config(cfg))


def _is_placeholder_secret(secret: str) -> bool:
    s = secret.strip().lower()
    return (not s or s in _PLACEHOLDER_SECRETS
            # Template wrapping, one口径 in every layer:
            # ``<key>`` / ``{key}`` / ``{{key}}`` / ``${KEY}``
            # and half-wrapped spellings (leading ``{``,
            # trailing ``}``/``>``); an inner brace is not.
            or s.startswith(("<", "{", "${"))
            or s.endswith((">", "}"))
            or any(word in s for word in _PLACEHOLDER_SUBSTRINGS)
            or s.startswith(tuple(word + sep
                                  for word in _PLACEHOLDER_SECRETS
                                  for sep in ("-", "_")))
            or s.startswith(("todo", "xxx")))


def _secret_ok(secret: Any, *, min_len: int = _MIN_SECRET_LEN) -> bool:
    return (isinstance(secret, str) and len(secret.strip()) >= min_len
            and not _is_placeholder_secret(secret))


def _is_placeholder_holder_id(holder_id: Any) -> bool:
    """Placeholder holder-id test, same substring口径 as
    secrets: the generated ``keeper-main-CHANGE-ME`` template
    and every glued-on variant (``keeper-change-me-1``,
    ``placeholder-keeper``, ``your-holder``, ``example-1``,
    ``todo-keeper`` ...) is an UNFILLED template, not a unique
    identity -- two keepers left on it are indistinguishable to
    the fence arbiter and re-adopt each other's token.  Case
    does not matter.  A real holder merely containing a short
    word (``xxx``/``todo``) away from the start is not killed,
    exactly as for secrets."""
    return not isinstance(holder_id, str) \
        or _is_placeholder_secret(holder_id)


_METADATA_IPS = frozenset({
    "169.254.169.254", "169.254.170.2", "100.100.100.200",
    "fd00:ec2::254", "fe80::a9fe:a9fe"})


def _unusable_ip_literal(host: Any) -> bool:
    """True for an IP-literal host that must never be an
    outbound keeper/entry destination: cloud-metadata
    addresses (incl. the CGNAT-spelled Alibaba one and
    IPv4-mapped spellings), link-local, unspecified,
    multicast and reserved space.  RFC1918 / ULA / CGNAT
    (Tailscale-style) and loopback literals stay legal --
    a duty machine / webhook on a private network is a
    legitimate deployment; a metadata endpoint is not a
    duty machine, and a bearer token must never be POSTed
    to one because a config value was poisoned.  Hostnames
    are not judged here (DNS is the resolver's business;
    the allowlist/placeholder guards cover names)."""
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


def _valid_https_url(url: Any) -> bool:
    """Strict https-URL acceptance, delegated to
    scheduler._validate_https_url so the口径 cannot drift:
    this is the defence-in-depth re-check of
    sentinel.base_url / entry.webhook_url on a hand-built cfg
    that never went through load_config, so it must refuse
    exactly what load_config refuses -- placeholder hosts
    (example.com/org/net, .example/.invalid/.test/
    .localhost, placeholder/replace-me/your-*), userinfo
    (empty ``https://@host`` included), query/fragment
    (empty ``?``/``#`` included), whitespace/control/
    backslash, empty/0/out-of-range port, percent-encoded
    or non-ASCII host, reinterpreted-IP spellings
    (``999.1.1.1``, ``0177.0.0.1``, ``0x7f.1``), over-long
    labels, IPv6 zone ids, and empty/dot path segments
    ("%2f"-spliced / ";params" spellings included).  No
    stripping: a padded spelling is refused, never trimmed
    into validity."""
    try:
        _validate_https_url(url, "url", allow_placeholder=False)
    except (ValueError, TypeError):
        return False
    # Defence in depth beyond the shared validator (which
    # other layers share): a metadata / link-local /
    # unspecified / multicast / reserved IP literal is
    # never a sentinel or entry webhook (see
    # _unusable_ip_literal).
    try:
        host = urllib.parse.urlsplit(url).hostname
    except (ValueError, TypeError):
        return False
    return not _unusable_ip_literal(host)


def _atomic_write_json_mode(path: Path, payload: Any, mode: int) -> None:
    """Atomic JSON write with an explicit final permission mode.

    The mode is applied to the temp file before os.replace, so the
    target never exists with wider permissions than requested.
    The directory fsync after the replace is BEST-EFFORT (same
    口径 as scheduler._atomic_write_text): the rename has already
    landed, so reporting failure then would tear caller state
    (disk updated, memory not) and invite a duplicate retry --
    worse than the small durability window on filesystems that
    reject directory fsync.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=str(path.parent),
                                    prefix=f".{path.name}.", suffix=".tmp")
    try:
        os.fchmod(fd, mode)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
    try:
        dir_fd = os.open(str(path.parent), os.O_DIRECTORY)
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


class KeeperRunner:
    """One-process keeper: tick() once or run() the loop.

    ``holder_id`` must be UNIQUE per keeper process/host sharing a
    state directory / fence file: two live keepers with the same
    holder_id are indistinguishable to the arbiter.  Restarting with
    the same holder_id re-adopts the existing token instead of
    unconditionally issuing a new one (which would fence out peers
    and churn the sentinel fence on every restart).

    ``heartbeat_post(url, body, token) -> http_status`` must send the
    token in the ``X-Sentinel-Token`` header (the sentinel contract);
    the default does.  ``entry_post(url, body, token)`` is the entry
    webhook equivalent and defaults to ``Authorization: Bearer``.
    """

    def __init__(self, cfg: dict[str, Any], adapter: Any, *,
                 state_dir: str | Path = ".keeper-state",
                 execute: bool = False,
                 holder_id: Optional[str] = None,
                 clock: Callable[[], float] = time.time,
                 monotonic: Callable[[], float] = time.monotonic,
                 heartbeat_post: Optional[Callable[[str, dict, str], int]] = None,
                 entry_post: Optional[Callable[[str, dict, str], int]] = None,
                 entry_push: Optional[Callable[[dict], None]] = None,
                 ready_probe: Optional[Callable[[str], bool]] = None):
        if not isinstance(cfg, dict):
            raise ValueError("config must be an object")
        if not isinstance(execute, bool):
            # execute="false"/1/[] must never read as a mode:
            # truthiness once turned the string "false" into
            # a live executor.
            raise ValueError(
                f"execute must be true/false, got {execute!r}")
        if holder_id is None:
            # Explicit holder only: the argument, else a
            # non-empty keeper.holder_id from config.  There
            # is NO built-in default identity any more -- the
            # old "keeper-main" default meant every hand-wired
            # runner that forgot holder_id shared one fence
            # identity and re-adopted each other's token.
            cfg_holder = _section(cfg, "keeper").get("holder_id")
            if isinstance(cfg_holder, str) and cfg_holder.strip():
                holder_id = cfg_holder.strip()
        if holder_id is None:
            if execute:
                raise ValueError(
                    "holder_id is required to execute: give "
                    "every keeper process a unique holder id "
                    "(holder_id=... / --holder-id / "
                    "KEEPER_HOLDER_ID / keeper.holder_id); "
                    "refusing to execute under a shared "
                    "default identity")
            holder_id = "keeper-main"  # shadow label only
        if not isinstance(holder_id, str) or not _HOLDER_RE.match(holder_id):
            raise ValueError(
                "holder_id must be 1-128 chars of [A-Za-z0-9._-] starting "
                f"alphanumeric, got {holder_id!r}; give every keeper "
                "process a unique holder id (--holder-id / KEEPER_HOLDER_ID)")
        if execute and _is_placeholder_holder_id(holder_id):
            # Defence in depth behind keeper_main's preflight: a
            # hand-wired runner must not execute under the
            # unfilled template holder either -- every keeper
            # left on it shares one fence identity.  Shadow
            # stays allowed (read-only; it only reports a fence
            # this holder already owns).
            raise ValueError(
                f"holder_id {holder_id!r} is a placeholder; refusing "
                "to execute -- give every keeper process a unique "
                "holder id (--holder-id / KEEPER_HOLDER_ID / "
                "keeper.holder_id)")
        self.cfg = cfg
        self.adapter = adapter
        self.execute_enabled = execute
        self.holder_id = holder_id
        self.clock = clock
        self.monotonic = monotonic
        self.heartbeat_post = heartbeat_post or (
            lambda url, body, token: _http_post_json(
                url, body, token, header_name="X-Sentinel-Token",
                header_value=token))
        self.entry_post = entry_post or (
            lambda url, body, token: _http_post_json(url, body, token))
        self.entry_push = entry_push
        # ready_probe(machine_id) -> bool: app-readiness override
        # (tests / custom health endpoints).  Default: the adapter's
        # probe_app_ready (ProviderRegistry) or an https GET of the
        # machine's ready_url (base_url + ready_path).
        self.ready_probe = ready_probe
        self.state_dir = Path(state_dir)
        entry_target = _section(cfg, "entry").get("target_file")
        if isinstance(entry_target, str) and entry_target.strip():
            if _same_file_alias(entry_target, self.state_dir):
                raise ValueError(
                    f"entry.target_file {entry_target!r} is the "
                    "state directory itself; point it at a file "
                    "(e.g. <state-dir>/entry.json)")
            for _state_name in _STATE_FILENAMES:
                if _same_file_alias(
                        entry_target, self.state_dir / _state_name):
                    raise ValueError(
                        f"entry.target_file {entry_target!r} "
                        f"aliases keeper state file "
                        f"{_state_name!r} in {self.state_dir}: "
                        "an entry push would overwrite keeper "
                        "state; use a distinct file (e.g. "
                        "<state-dir>/entry.json)")
        if self.execute_enabled:
            self.state_dir.mkdir(parents=True, exist_ok=True)
        # Shadow: do not even create the state directory.
        machines = cfg.get("machines") or []
        self.service_ids = [m["id"] for m in machines
                            if isinstance(m, dict) and m.get("role") == "service"
                            and isinstance(m.get("id"), str)]
        if len(self.service_ids) < 2:
            raise ValueError("config needs at least 2 service machines")
        if len(set(self.service_ids)) != len(self.service_ids):
            raise ValueError("service machine ids must be unique")
        self.eff = eff_from_config(cfg)
        if self.eff <= 0:
            raise ValueError("effective duty is zero: pad at/above run cap; "
                             "fix shift/run_cap/pad in config")
        rot = _section(cfg, "rotation")
        self.anchor = _num(rot.get("anchor_epoch"),
                           "rotation.anchor_epoch", 0)
        if not 0 <= self.anchor <= _MAX_ANCHOR_EPOCH:
            raise ValueError(
                "rotation.anchor_epoch must be epoch seconds between 0 "
                f"and {_MAX_ANCHOR_EPOCH:.0f} (2100-01-01), got "
                f"{self.anchor!r}; --init sets it to now")
        # Cross-parameter checks: individually-valid values can still
        # make the rotation unworkable (prewarm window wider than the
        # shift, suspend window swallowed by the next prewarm, a tick
        # slower than the prewarm window it must land in).
        keeper_cfg = _section(cfg, "keeper")
        self.prewarm_minutes = _num(cfg.get("prewarm_minutes"),
                                    "prewarm_minutes", 5)
        self.suspend_after_minutes = _num(
            keeper_cfg.get("suspend_after_minutes"),
            "keeper.suspend_after_minutes", 5)
        self.tick_seconds = _num(keeper_cfg.get("tick_seconds"),
                                 "keeper.tick_seconds", 60)
        if self.prewarm_minutes < 0:
            raise ValueError("prewarm_minutes must be >= 0")
        if self.prewarm_minutes >= self.eff:
            raise ValueError(
                f"prewarm_minutes ({self.prewarm_minutes}) must be < "
                f"effective duty ({self.eff} min), else the next duty "
                "is being prewarmed for the whole shift")
        if self.suspend_after_minutes < 0:
            raise ValueError("keeper.suspend_after_minutes must be >= 0")
        if self.suspend_after_minutes + self.prewarm_minutes >= self.eff:
            raise ValueError(
                "keeper.suspend_after_minutes + prewarm_minutes "
                f"({self.suspend_after_minutes}+{self.prewarm_minutes}) "
                f"must be < effective duty ({self.eff} min), else the "
                "post-handover suspend window never opens")
        if not 5 <= self.tick_seconds <= 3600:
            raise ValueError(
                "keeper.tick_seconds must be in [5, 3600]")
        if self.tick_seconds >= self.eff * 60:
            raise ValueError(
                f"keeper.tick_seconds ({self.tick_seconds}) must be < "
                f"effective duty ({self.eff * 60:.0f}s)")
        if self.prewarm_minutes > 0 \
                and self.tick_seconds > self.prewarm_minutes * 60:
            raise ValueError(
                f"keeper.tick_seconds ({self.tick_seconds}) is longer "
                f"than the prewarm window ({self.prewarm_minutes} min); "
                "ticks can step over the whole prewarm window -- "
                "shorten the tick or widen prewarm_minutes")
        max_fail = keeper_cfg.get("max_consecutive_failures", 5)
        if isinstance(max_fail, bool) or not isinstance(max_fail, int) \
                or not 1 <= max_fail <= 100_000:
            raise ValueError(
                "keeper.max_consecutive_failures must be an "
                "integer in [1, 100000]")
        self.max_consecutive_failures = max_fail
        # Cross-cloud provider specs (per-machine type/env/state-map/
        # timeouts/caps).  Parsing is strict: a malformed provider
        # block is a startup error, never a silent fleet default.
        self.provider_specs = specs_from_config(cfg)
        # Persisted handover state machine config.  Absent section =
        # legacy behaviour (keeper plan prewarm/suspend); the shipped
        # config example enables it.
        handover_cfg = _section(cfg, "handover")
        if "handover" in cfg and not isinstance(cfg.get("handover"), dict):
            raise ValueError("config.handover must be an object")
        self.handover_enabled = handover_cfg.get("enabled", False)
        if not isinstance(self.handover_enabled, bool):
            raise ValueError("handover.enabled must be true/false")
        self.handover_drain_seconds = _num(
            handover_cfg.get("drain_seconds"), "handover.drain_seconds", 30)
        self.handover_entry_timeout_seconds = _num(
            handover_cfg.get("entry_timeout_seconds"),
            "handover.entry_timeout_seconds", 120)
        self.handover_fault_exclude_minutes = _num(
            handover_cfg.get("fault_exclude_minutes"),
            "handover.fault_exclude_minutes", 60)
        self.startup_margin_seconds = _num(
            handover_cfg.get("startup_margin_seconds"),
            "handover.startup_margin_seconds", 60)
        # Same upper bounds load_config enforces (hand-built
        # configs re-checked here): a giant drain/fault-
        # exclude would silently disable suspend/cover.
        for _name, _value, _hi, _lo_open in (
                ("handover.drain_seconds",
                 self.handover_drain_seconds,
                 MAX_HANDOVER_DRAIN_SECONDS, False),
                ("handover.entry_timeout_seconds",
                 self.handover_entry_timeout_seconds,
                 MAX_HANDOVER_TIMEOUT_SECONDS, True),
                ("handover.fault_exclude_minutes",
                 self.handover_fault_exclude_minutes,
                 MAX_TIMING_MINUTES, False),
                ("handover.startup_margin_seconds",
                 self.startup_margin_seconds,
                 MAX_HANDOVER_TIMEOUT_SECONDS, False)):
            if (_value <= 0 if _lo_open else _value < 0) \
                    or _value > _hi:
                raise ValueError(
                    f"{_name} must be in "
                    f"{'(0' if _lo_open else '[0'}, {_hi:g}]")
        if self.execute_enabled:
            feas = feasibility_from_config(cfg)
            if not feas.get("feasible"):
                raise ValueError(
                    "rotation parameters are infeasible; refusing to "
                    "execute (shadow mode still allowed): "
                    + "; ".join(str(p) for p in feas.get("problems") or []))
        if self.execute_enabled:
            self.arbiter = FencingArbiter(
                state_path=self.state_dir / "fence.json")
        else:
            # Shadow must not write state: an in-memory arbiter seeded
            # read-only from any existing fence file, so the result
            # can report the current token without issuing/persisting.
            self.arbiter = FencingArbiter(state_path=None)
            fence_path = self.state_dir / "fence.json"
            if fence_path.exists():
                try:
                    data = _loads_strict(_read_state_text(fence_path))
                    token = data.get("current_token")
                    if isinstance(token, int) \
                            and not isinstance(token, bool) and token >= 0:
                        self.arbiter.current_token = token
                        holder = data.get("current_holder")
                        self.arbiter.current_holder = \
                            holder if isinstance(holder, str) else None
                except (OSError, ValueError, AttributeError, RecursionError):
                    pass  # shadow reports fence=None; execute will fail closed
        self._token: Optional[int] = None
        self._active_token: Optional[int] = None
        self.pad_minutes = _num(_section(cfg, "pad_skip").get("pad_minutes"),
                                "pad_skip.pad_minutes", 15)
        self.run_cap_minutes = run_cap_from_config(cfg)
        self._entry_rollback_needed = False
        # Per-tick app-ready probe scope/cache (A11): only serving /
        # duty / prewarm-window next / active-handover candidate /
        # cover machines may be probed, through may_touch, and one
        # probe result per machine per tick is reused everywhere so
        # the tick cannot disagree with itself.  No tick context =
        # no probe (Fail-Closed).
        self._probe_cache: dict[str, bool] = {}
        self._probe_slot: Optional[RotationSlot] = None
        self._probe_serving: Optional[str] = None
        self._probe_cover_ids: set[str] = set()
        self._probe_context_active = False
        # Last tick time each machine was actually probe-observed
        # (in-memory): a not-ready streak separated from the
        # current observation by an unobserved gap (resting /
        # shadow / fenced-out ticks) is not CONTINUOUS failure.
        self._probe_observed_at: dict[str, float] = {}
        # "missing" (no entry-state file: bookkeeping genuinely
        # lost) vs "present" (file exists, even if corrupt/empty/
        # all-invalid): only the former may use the handover-record
        # switch-age fallback; the latter must re-push and re-drain.
        self._entry_state_status = "present"
        # Persistent counters are loaded lazily-strict: a corrupt file
        # must Fail-Closed when USED (never silently reset to 0, which
        # would replay heartbeat seq / tick ids), but must not stop a
        # read-only shadow tick from reporting the plan.
        self._seq, self._seq_error = self._load_counter(
            self._seq_path(), "heartbeat seq")
        self._tick_counter, self._tick_counter_error = self._load_counter(
            self._tick_counter_path(), "tick counter")
        # Duty-state is Fail-Closed in execute mode: running_since
        # is the PAD/run-cap clock, so guessing "empty" on a
        # corrupt file would re-stamp a long-running machine as
        # freshly started (PAD never fires, cap collision) and
        # the next commit would overwrite the evidence.  The
        # corrupt file is left exactly in place -- quarantined
        # by refusal, never overwritten or renamed away (a
        # rename would let the next start proceed on empty
        # state).  Shadow only warns and stays read-only.
        (self._running_since, self._not_ready_since,
         self._last_suspend_at, self._ready_since,
         self._not_ready_flap_since, self._not_ready_flaps,
         self._duty_state_error) = self._load_duty_state()
        if self._duty_state_error and self.execute_enabled:
            raise ValueError(self._duty_state_error)
        if self._duty_state_error:
            log.warning("%s (shadow: duty-state ignored, "
                        "file left untouched)",
                        self._duty_state_error)
        self._entry_done: dict[str, dict] = self._load_entry_done()
        # Last entry payload ``at`` ever allocated (persisted before
        # the push it belongs to): the monotonic floor that stops a
        # same-second duty change / rollback being rejected as an
        # ambiguous replay, across restarts too.  Corrupt state
        # Fail-Closes entry pushes when used, never resets to 0.
        self._entry_last_at, self._entry_at_error = self._load_entry_at()
        self._cover, self._cover_cleared_at = self._load_cover_state()
        self._cover_dirty = False  # cover change not yet persisted
        # Handover / startup-stats / node-health: read-only load here
        # (shadow writes nothing).  A corrupt handover record is
        # Fail-Closed in EVERY execute mode, handover or legacy:
        # guessing "no handover in flight" could suspend the
        # machine still serving traffic, and legacy mode still
        # honours the terminal record's entry-rollback protection,
        # so it must not execute on a guessed-empty record either.
        # A non-terminal active handover under disabled/legacy
        # handover is the same class of error (see _load_handover):
        # the legacy plan has no state machine to advance it and
        # must not execute over it.  Shadow only warns either way:
        # it writes nothing and can still report the plan.
        self._handover_active, self._handover_last, _herr = \
            self._load_handover()
        if _herr and self.execute_enabled:
            raise ValueError(_herr)
        if _herr:
            log.warning("%s (shadow: handover state ignored)", _herr)
        self._startup_samples: dict[str, list[float]] = \
            self._load_startup_samples()
        self._node_health, _nerr = self._load_node_health()
        if _nerr and self.execute_enabled and self.handover_enabled:
            raise ValueError(_nerr)
        if _nerr:
            log.warning("%s (shadow/legacy: node-health ignored)", _nerr)
        self._derive_terminal_side_effects(persist=False)
        self.keeper = Keeper(
            adapter, prewarm_minutes=self.prewarm_minutes,
            # Shadow: no state_path/arbiter, so constructing the
            # keeper cannot persist anything either.
            state_path=(str(self.state_dir / "keeper.json")
                        if self.execute_enabled else None),
            holder_id=holder_id,
            arbiter=self.arbiter if self.execute_enabled else None,
            fence_token=None)

    # -- persistent counters (heartbeat seq / tick id), Fail-Closed
    def _seq_path(self) -> Path:
        return self.state_dir / "heartbeat-seq.json"

    def _tick_counter_path(self) -> Path:
        return self.state_dir / "tick-counter.json"

    @staticmethod
    def _load_counter(path: Path, label: str) -> tuple[int, Optional[str]]:
        if not path.exists():
            return 0, None
        try:
            data = _loads_strict(_read_state_text(path))
        except (OSError, ValueError, RecursionError) as exc:
            return 0, (f"corrupt {label} state {path}: {exc}; refusing "
                       "to reset it to 0 (that would replay sequence "
                       "numbers) -- inspect/fix the file manually")
        seq = data.get("seq") if isinstance(data, dict) else None
        if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
            return 0, (f"corrupt {label} state {path}: expected "
                       '{"seq": <non-negative int>}; refusing to reset '
                       "it to 0 -- inspect/fix the file manually")
        if seq > _MAX_SEQ_COUNTER:
            return 0, (f"corrupt {label} state {path}: seq {seq} is "
                       f"above the seq counter cap {_MAX_SEQ_COUNTER}; "
                       "refusing to adopt a corrupt/forged counter "
                       "(that would poison every later sequence) -- "
                       "inspect/fix the file manually")
        return seq, None

    def _next_counter(self, path: Path, label: str, attr: str,
                      error_attr: str) -> int:
        with _file_lock(path):
            current, error = self._load_counter(path, label)
            if error:
                raise ValueError(error)
            if getattr(self, error_attr):
                raise ValueError(getattr(self, error_attr))
            value = max(getattr(self, attr), current) + 1
            if value > _MAX_SEQ_COUNTER:
                raise ValueError(
                    f"corrupt {label} state {path}: seq counter "
                    f"exhausted at cap {_MAX_SEQ_COUNTER}; refusing "
                    "to allocate a seq above the cap -- inspect/"
                    "rotate the counter state manually")
            _atomic_write_json(path, {"seq": value})
            setattr(self, attr, value)
            return value

    def _next_seq(self) -> int:
        return self._next_counter(self._seq_path(), "heartbeat seq",
                                  "_seq", "_seq_error")

    def _new_tick_id(self, decisions: list, slot: RotationSlot) -> str:
        """Persistent monotonic tick id + action digest.

        The counter (persisted BEFORE execute) makes every new
        decision a new tick even within the same minute -- the old
        minute-bucket id swallowed a second, different decision made
        in the same minute.  Crash replay does not use this: it
        reuses the pending intent's original tick_id (see tick()).
        The digest is for human/log correlation only.
        """
        n = self._next_counter(self._tick_counter_path(), "tick counter",
                               "_tick_counter", "_tick_counter_error")
        digest = hashlib.sha256(json.dumps(
            [[d.action, d.machine_id, d.reason] for d in decisions]
            + [slot.shift_index, slot.duty_id],
            sort_keys=True).encode("utf-8")).hexdigest()[:12]
        return f"tick-{n}-{digest}"

    # -- duty running-since (dutyResumedAt) + entry bookkeeping
    def _duty_state_path(self) -> Path:
        return self.state_dir / "duty-state.json"

    def _load_duty_state(self) -> tuple[dict, dict, dict, dict,
                                        dict, dict, Optional[str]]:
        """(running_since, not_ready_since, last_suspend_at,
        ready_since, not_ready_flap_since, not_ready_flaps,
        error).

        ``not_ready_since`` is the first observed app-ready failure
        of the current continuous failure streak (cleared by a ready
        probe or a known stop); legacy files without it load as an
        empty streak, so an upgraded keeper never treats a long-
        serving machine's first failed probe as an instant timeout.
        ``last_suspend_at`` records keeper-issued suspends for the
        cover-candidate hysteresis (a just-suspended previous duty
        must not be immediately re-woken as cover); legacy files
        without it load empty.

        A MISSING file is a new deployment (empty, no error).
        A present-but-corrupt file -- unparseable, duplicate
        keys, non-object, a section that is not an object, or a
        timestamp that is not a finite non-negative epoch --
        returns an error instead of empty dicts: silently
        resetting ``running_since`` would restart every run
        clock at first observation (PAD/run-cap protection
        lost) and the next commit would overwrite the corrupt
        file, destroying the only record of when machines
        actually started.  Callers Fail-Close in execute mode
        and keep the file untouched; shadow warns read-only.
        Unknown top-level keys are ignored (forward compat;
        NaN/duplicate keys inside them are already refused by
        ``_loads_strict``)."""
        path = self._duty_state_path()
        if not path.exists():
            return {}, {}, {}, {}, {}, {}, None

        def corrupt(reason: str):
            return {}, {}, {}, {}, {}, {}, (
                f"corrupt duty-state {path}: {reason}; refusing "
                "to reset running_since/not_ready_since/"
                "last_suspend_at to empty (that would restart "
                "every run clock and overwrite the record) -- "
                "inspect/fix the file manually; it is left "
                "untouched")

        try:
            data = _loads_strict(_read_state_text(path))
        except FileNotFoundError:
            return {}, {}, {}, {}, {}, {}, None  # raced removal: new deploy
        except (OSError, ValueError, RecursionError) as exc:
            return corrupt(str(exc))
        if not isinstance(data, dict):
            return corrupt("expected a JSON object")

        sections: dict[str, dict[str, float]] = {}
        for key in ("running_since", "not_ready_since",
                    "last_suspend_at", "ready_since",
                    "not_ready_flap_since", "not_ready_flaps"):
            raw = data.get(key)
            if raw is None and key not in data:
                sections[key] = {}  # legacy file without the section
                continue
            if not isinstance(raw, dict):
                return corrupt(f"{key} must be an object")
            times: dict[str, float] = {}
            for mid, value in raw.items():
                if not isinstance(mid, str) or not mid.strip() \
                        or mid != mid.strip():
                    return corrupt(
                        f"{key} has a bad machine id {mid!r}")
                if key == "not_ready_flaps":
                    if isinstance(value, bool) \
                            or not isinstance(value, int) \
                            or not 0 <= value <= 1000:
                        return corrupt(
                            f"{key}[{mid!r}] must be an integer "
                            "in [0, 1000]")
                    times[mid] = value
                    continue
                if not self._valid_epoch(value):
                    return corrupt(
                        f"{key}[{mid!r}] must be a finite "
                        "non-negative epoch")
                times[mid] = float(value)
            sections[key] = times
        return (sections["running_since"],
                sections["not_ready_since"],
                sections["last_suspend_at"],
                sections["ready_since"],
                sections["not_ready_flap_since"],
                sections["not_ready_flaps"], None)

    def _commit_duty_state(self, running_since: dict[str, float],
                           not_ready_since: dict[str, float],
                           last_suspend_at: Optional[dict] = None,
                           ready_since: Optional[dict] = None,
                           flap_since: Optional[dict] = None,
                           flaps: Optional[dict] = None) -> bool:
        """Disk-first duty-state commit: a failed save leaves both
        memory and disk at the old records and the next tick
        retries, instead of acting on an unpersisted streak.

        While a corrupt duty-state error stands, commit is
        refused outright: no code path (clamp, running-since
        update, suspend record) may overwrite the corrupt file
        and erase the running_since evidence it still holds."""
        if getattr(self, "_duty_state_error", None):
            log.warning("duty-state commit refused: %s",
                        self._duty_state_error)
            return False
        if last_suspend_at is None:
            last_suspend_at = self._last_suspend_at
        if ready_since is None:
            ready_since = getattr(self, "_ready_since", {})
        if flap_since is None:
            flap_since = getattr(self, "_not_ready_flap_since", {})
        if flaps is None:
            flaps = getattr(self, "_not_ready_flaps", {})
        if running_since == self._running_since \
                and not_ready_since == self._not_ready_since \
                and last_suspend_at == self._last_suspend_at \
                and ready_since == getattr(self, "_ready_since", {}) \
                and flap_since == getattr(
                    self, "_not_ready_flap_since", {}) \
                and flaps == getattr(self, "_not_ready_flaps", {}):
            return True
        try:
            _atomic_write_json(
                self._duty_state_path(),
                {"running_since": running_since,
                 "not_ready_since": not_ready_since,
                 "last_suspend_at": last_suspend_at,
                 "ready_since": ready_since,
                 "not_ready_flap_since": flap_since,
                 "not_ready_flaps": flaps})
        except OSError as exc:
            log.warning("duty-state persist failed: %s", exc)
            return False
        self._running_since = running_since
        self._not_ready_since = not_ready_since
        self._last_suspend_at = last_suspend_at
        self._ready_since = ready_since
        self._not_ready_flap_since = flap_since
        self._not_ready_flaps = flaps
        return True

    def _record_suspends(self, entries: list[str], now: float) -> None:
        """Persist keeper-issued suspend times (hysteresis input).

        Only called by an executing fence-holding tick after the
        writes landed; shadow never records.  Parses both plan
        execute entries (``suspend:<mid>:<reason>``) and handover
        events (``handover:suspend:<mid>:<accepted|202>``); machine
        ids may contain ``:``, reasons may not."""
        updated = {m: at for m, at in self._last_suspend_at.items()
                   if m in self.service_ids
                   and now - at <= 24 * 3600.0}
        changed = updated != self._last_suspend_at
        for entry in entries:
            parts = entry.split(":")
            if len(parts) >= 3 and parts[0] == "suspend":
                mid = ":".join(parts[1:-1])
            elif len(parts) >= 4 and parts[:2] == ["handover", "suspend"]:
                mid = ":".join(parts[2:-1])
            else:
                continue
            if mid in self.service_ids:
                updated[mid] = now
                changed = True
        if changed:
            self._commit_duty_state(dict(self._running_since),
                                    dict(self._not_ready_since),
                                    updated)

    def _recently_suspended_ids(self, now: float) -> list[str]:
        """Machines suspended inside the hysteresis window.

        Window = suspend_after (the drain), at least one minute:
        long enough to break wake/suspend alternation, short
        enough that a PAD relief wake still lands well before the
        cap (hysteresis + drain < pad in the shipped config)."""
        window = max(self.suspend_after_minutes, 1.0) * 60.0
        return [mid for mid in self.service_ids
                if mid in self._last_suspend_at
                and 0.0 <= now - self._last_suspend_at[mid] < window]

    def _clamp_duty_times(self, now: float, *, persist: bool) -> None:
        """Clamp future duty timestamps to ``now``.

        A wall-clock step backwards (or a hand-edited / restored
        duty-state) must not leave running_since in the future
        (run length unknowable, PAD never fires), not_ready_since
        in the future (app-ready timeout postponed by the skew),
        or last_suspend_at in the future (hysteresis bypassed:
        ``0 <= now - at`` is false).  Clamping to now restarts
        each clock at first observation after the skew -- the
        conservative direction for all three.  Shadow clamps in
        memory only (read-only); an executing fence-holding tick
        persists the clamped records."""
        clamped = tuple(
            {mid: min(at, now) for mid, at in times.items()}
            for times in (self._running_since, self._not_ready_since,
                          self._last_suspend_at, self._ready_since,
                          self._not_ready_flap_since))
        if clamped == (self._running_since, self._not_ready_since,
                       self._last_suspend_at, self._ready_since,
                       self._not_ready_flap_since):
            return
        log.warning("duty-state timestamps in the future clamped "
                    "to now (clock skew?)")
        if persist:
            if self._commit_duty_state(*clamped):
                return
            # Persist failed: memory still follows the clamp for
            # this tick's decisions; the next tick retries.
        (self._running_since, self._not_ready_since,
         self._last_suspend_at, self._ready_since,
         self._not_ready_flap_since) = clamped

    def _update_running_since(self, states: dict, now: float) -> None:
        """Track first-observed-running per machine, persisted.

        dutyResumedAt must be when the duty machine actually started
        running (prewarm resume / cold start / handover), not "now"
        refreshed every tick -- refreshing it would stretch the
        sentinel's cold-start tolerance forever.  Unknown states
        leave the record untouched (unknown != stopped).  A known
        stop also clears any not-ready streak: the next boot gets a
        fresh app-ready budget.
        """
        self._clamp_duty_times(now, persist=False)
        updated = dict(self._running_since)
        not_ready = dict(self._not_ready_since)
        ready_since = dict(self._ready_since)
        flap_since = dict(self._not_ready_flap_since)
        flaps = dict(self._not_ready_flaps)
        for mid, st in states.items():
            if st == "running" and mid not in updated:
                updated[mid] = now
            elif st in ("suspended", "cooldown", "down"):
                updated.pop(mid, None)
                not_ready.pop(mid, None)
                ready_since.pop(mid, None)
                flap_since.pop(mid, None)
                flaps.pop(mid, None)
        self._commit_duty_state(updated, not_ready,
                                ready_since=ready_since,
                                flap_since=flap_since, flaps=flaps)

    def _observe_readiness(self, states: dict, now: float,
                           machine_ids: Optional[list] = None) -> None:
        """Record app-ready observations into the failure streak.

        Handover mode only (the timeout consumer lives there), and
        only ever called by an executing fence-holding tick, so
        shadow stays read-only.  A failed probe starts the
        episode if absent and otherwise leaves the original
        start untouched; a ready probe after a single jitter
        clears it (genuine recovery), but recoveries are
        counted as flaps in a window and at
        _NOT_READY_FLAP_THRESHOLD the episode anchors at the
        window start and clears only on SUSTAINED readiness
        (_READY_SUSTAINED_SECONDS, ready_since persisted) --
        intermittent ready/fail must not evade the app-ready
        timeout forever.  The timeout is measured
        over the episode, not from boot (running_since) and
        not from the latest probe.  Unknown state leaves the
        episode untouched (unknown is neither ready nor a
        failed probe).

        A11: only probe-relevant machines (serving / duty /
        prewarm-window next / active-handover candidate / cover)
        are probed.  A running resting machine is never probed and
        its streak is cleared: with no continuous observation a
        stale streak must not fault-exit it the tick it becomes
        relevant again.
        """
        if not self.handover_enabled:
            return
        self._clamp_duty_times(now, persist=False)
        not_ready = dict(self._not_ready_since)
        ready_since = dict(self._ready_since)
        flap_since = dict(self._not_ready_flap_since)
        flaps = dict(self._not_ready_flaps)
        for mid in (machine_ids if machine_ids is not None
                    else self.service_ids):
            state = states.get(mid)
            if state in ("suspended", "cooldown", "down"):
                not_ready.pop(mid, None)
                ready_since.pop(mid, None)
                flap_since.pop(mid, None)
                flaps.pop(mid, None)
            elif state == "running":
                if not self._probe_allowed(mid, states):
                    not_ready.pop(mid, None)
                    ready_since.pop(mid, None)
                    flap_since.pop(mid, None)
                    flaps.pop(mid, None)
                    continue
                ready = self._ready_status(mid, states)
                if ready is True:
                    if mid in not_ready:
                        last_seen = self._probe_observed_at.get(mid)
                        gap = last_seen is not None and \
                            now - last_seen > max(
                                2.0 * self.tick_seconds, 120.0)
                        if flaps.get(mid, 0) >= \
                                _NOT_READY_FLAP_THRESHOLD:
                            # Anchored flapping episode: only
                            # sustained readiness clears it.
                            since_ready = ready_since.get(mid)
                            if since_ready is not None and not gap \
                                    and now - since_ready >= \
                                    _READY_SUSTAINED_SECONDS:
                                not_ready.pop(mid, None)
                                ready_since.pop(mid, None)
                                flap_since.pop(mid, None)
                                flaps.pop(mid, None)
                            elif since_ready is None or gap:
                                ready_since[mid] = now
                        else:
                            # Recovery from a jitter / early
                            # flap: count it in the window and
                            # clear the episode as before.  At
                            # the threshold, anchor the episode
                            # at the window start instead.
                            window = flap_since.get(
                                mid, not_ready[mid])
                            window_len = max(
                                self.provider_specs[mid]
                                .app_ready_timeout_seconds, 300.0)
                            count = flaps.get(mid, 0)
                            if now - window > window_len:
                                window, count = not_ready[mid], 0
                            count += 1
                            flap_since[mid] = window
                            flaps[mid] = count
                            if count >= _NOT_READY_FLAP_THRESHOLD:
                                not_ready[mid] = window
                                ready_since[mid] = now
                            else:
                                not_ready.pop(mid, None)
                                ready_since.pop(mid, None)
                    else:
                        ready_since.pop(mid, None)
                        window = flap_since.get(mid)
                        if window is not None and now - window > max(
                                self.provider_specs[mid]
                                .app_ready_timeout_seconds, 300.0):
                            flap_since.pop(mid, None)
                            flaps.pop(mid, None)
                    self._probe_observed_at[mid] = now
                elif ready is False:
                    ready_since.pop(mid, None)
                    last_seen = self._probe_observed_at.get(mid)
                    if mid in not_ready and last_seen is not None \
                            and now - last_seen > max(
                                2.0 * self.tick_seconds, 120.0):
                        # Unobserved gap since the streak was last
                        # confirmed: continuity is broken, restart
                        # the streak at this observation instead of
                        # fault-exiting on stale evidence.  (No
                        # last_seen = first observation after a
                        # restart: the persisted streak stands.)
                        not_ready[mid] = now
                    else:
                        not_ready.setdefault(mid, now)
                    self._probe_observed_at[mid] = now
        self._commit_duty_state(dict(self._running_since), not_ready,
                                ready_since=ready_since,
                                flap_since=flap_since, flaps=flaps)

    def _entry_state_path(self) -> Path:
        return self.state_dir / "entry-state.json"

    def _load_entry_done(self) -> dict[str, dict]:
        """Per-channel last successful entry push: {"key": [...],
        "at": epoch, "since": epoch}.  ``since`` is when the entry
        target last SWITCHED to the key's serving machine (a
        same-target refresh updates ``at`` only), so retire-suspend
        drain is measured from the actual entry switch.  The legacy
        format (channel -> key list, no timestamp/destination) is
        migrated with at=0, which forces one refresh push after
        upgrade instead of trusting an unknown-age record.

        Records ``_entry_state_status``: "missing" only when the
        file does not exist at all.  A present-but-corrupt / empty /
        all-invalid file is "present": its (non-)switch evidence
        must not be bypassed by the handover-record fallback -- the
        entry layer is re-pushed and the drain restarts instead."""
        path = self._entry_state_path()
        if not path.exists():
            self._entry_state_status = "missing"
            return {}
        self._entry_state_status = "present"
        try:
            data = _loads_strict(_read_state_text(path))
        except (OSError, ValueError, RecursionError):
            return {}
        if not isinstance(data, dict):
            return {}
        done: dict[str, dict] = {}

        def _scalar_key(key: Any) -> bool:
            # A real entry key is [machine_id, fence, shift,
            # destination_hash, ready]: scalars only.  A nested
            # junk element is dropped with its channel record
            # (file stays "present", so the channel re-pushes)
            # instead of being retained and crashing the
            # deepcopy in _push_entry at moderate nesting depth.
            return isinstance(key, list) and all(
                item is None or isinstance(item, (str, int, bool))
                for item in key)

        for name, value in data.items():
            if _scalar_key(value):
                done[str(name)] = {"key": list(value), "at": 0.0,
                                   "since": 0.0}
            elif isinstance(value, dict) \
                    and _scalar_key(value.get("key")) \
                    and self._valid_epoch(value.get("at")):
                since = value.get("since")
                if not self._valid_epoch(since):
                    since = value["at"]  # pre-since record: last push
                record = {"key": list(value["key"]),
                          "at": float(value["at"]),
                          "since": float(since)}
                payload_at = value.get("payload_at")
                if self._valid_epoch(payload_at):
                    record["payload_at"] = float(payload_at)
                done[str(name)] = record
        return done

    def _entry_at_path(self) -> Path:
        return self.state_dir / "entry-at.json"

    def _entry_at_seed(self) -> float:
        """Monotonic floor implied by entry-state bookkeeping:
        the newest push/payload ``at`` any channel recorded.  Used
        when entry-at.json is absent (upgrade / lost file) so the
        next push still cannot reuse an ``at`` naming another
        duty in the same second."""
        seed = -1.0  # no recorded push: at=0 is still allocatable
        for done in self._entry_done.values():
            for field in ("at", "payload_at"):
                value = done.get(field)
                if self._valid_epoch(value):
                    seed = max(seed, float(value))
        return seed

    def _load_entry_at(self) -> tuple[float, Optional[str]]:
        path = self._entry_at_path()
        if not path.exists():
            return self._entry_at_seed(), None
        try:
            data = _loads_strict(_read_state_text(path))
        except (OSError, ValueError, RecursionError) as exc:
            return self._entry_at_seed(), (
                f"corrupt entry-at state {path}: {exc}; refusing to "
                "reset the entry at floor (that could replay an at "
                "naming another duty) -- inspect/fix manually")
        at = data.get("at") if isinstance(data, dict) else None
        if not self._valid_epoch(at):
            return self._entry_at_seed(), (
                f"corrupt entry-at state {path}: expected "
                '{"at": <finite non-negative number>}; refusing to '
                "reset the entry at floor -- inspect/fix manually")
        return max(float(at), self._entry_at_seed()), None

    def _allocate_entry_at(self, now: float) -> float:
        """Next entry payload ``at``: strictly greater than every
        previously allocated one, persisted BEFORE the push.

        Base is ``int(now)`` (the historical payload shape); when
        that would not exceed the persisted floor -- same-second
        duty change/rollback, a restart in the same second, or a
        backwards clock -- bump by one millisecond past the floor
        instead.  Persisting first means a crash after the entry
        layer accepted the push but before bookkeeping landed
        still cannot reuse this ``at`` for another duty.  Raises
        ValueError/OSError on corrupt/unwritable state: the caller
        Fail-Closes the push rather than risk an ambiguous replay.

        An allocation that would land beyond the entry layer's
        future tolerance (``at > now + skew - 0.001``, the same
        boundary the tick-start floor recovery triggers on) is
        refused BEFORE anything is persisted or booked: that is
        the recovery-persist-failed case, where the poisoned
        future floor is still on disk.  Allocating it anyway
        would push a payload the entry layer rejects as a future
        target while the keeper's own bookkeeping recorded a
        switch ``since`` and drained/suspended the old machine.
        Refusing makes every pending channel report False this
        tick (no ``since``, no drain/suspend progress) and the
        next tick retries the fence-bump floor recovery.
        """
        path = self._entry_at_path()
        with _file_lock(path):
            floor, error = self._load_entry_at()
            if error:
                raise ValueError(error)
            self._entry_at_error = None  # repaired since last load
            floor = max(floor, self._entry_last_at)
            base = float(int(now)) if _is_finite_number(now) else 0.0
            at = base if base > floor else floor + 0.001
            # int(now) truncates toward zero; a fractional now in
            # the same second as the floor still bumps past it.
            if _is_finite_number(now) and at > float(now) \
                    + _ENTRY_AT_FUTURE_SKEW_SECONDS - 0.001:
                raise ValueError(
                    f"entry at floor {floor:.3f} would allocate "
                    f"future at {at:.3f} beyond the entry layer "
                    f"skew tolerance at now {float(now):.3f}; "
                    "refusing to push/book a future target -- "
                    "floor recovery retries next tick")
            _atomic_write_json(path, {"at": at})
            self._entry_last_at = at
            return at

    def _recover_future_entry_at_floor(
            self, now: float, token: Optional[int]) -> Optional[int]:
        """Recover a poisoned future entry-at floor at tick start.

        If the clock jumped forward, allocated entry ``at`` values
        (persisted floor in entry-at.json, or the entry-state
        at/payload_at seed when that file is absent) sit far in
        the future; after the clock is corrected every allocation
        under the same fence is ``floor + epsilon`` -- rejected
        by the entry layer as a future target until wall time
        catches up, potentially for the whole skew.  Simply
        clamping the floor down under the same fence is NOT an
        option: the entry layer's (fence, at) high-water mark
        would refuse the lower ``at`` as stale_at / an ambiguous
        replay.  Instead bump the fence first (the new fence
        outranks the poisoned floor, and any delayed push under
        the old fence is refused as stale_fence), then re-allocate
        the floor at ``now`` and persist it.  Runs before the
        reload clamp, while the raw future seed is still visible
        as evidence.  Only an executing fence-holding tick
        recovers; shadow/fenced-out ticks change nothing, and a
        corrupt entry-at file stays Fail-Closed for manual repair
        (never overwritten here)."""
        if not self.execute_enabled or token is None \
                or not self._valid_epoch(now) \
                or not self._fence_still_ours(token):
            return token
        saved_done = self._entry_done
        saved_status = self._entry_state_status
        try:
            self._entry_done = self._load_entry_done()
            floor, error = self._load_entry_at()
        finally:
            self._entry_done = saved_done
            self._entry_state_status = saved_status
        floor = max(floor, self._entry_last_at)
        # Allocation bumps 1ms past the floor, so a floor at
        # now+skew-0.001 would already allocate at/above the entry
        # layer's future tolerance (floor == now+300 allocates
        # now+300.001, rejected as a future target).  Recover from
        # that boundary on, not only strictly past the skew.
        if error or floor < now + _ENTRY_AT_FUTURE_SKEW_SECONDS - 0.001:
            return token
        log.warning("entry at floor %.3f is %.0fs in the future "
                    "(clock jump?); bumping fence and reallocating "
                    "the floor at now", floor, floor - now)
        new_token = self.arbiter.issue(self.holder_id)
        self._token = new_token
        self.keeper.fence_token = new_token
        self._active_token = new_token
        try:
            with _file_lock(self._entry_at_path()):
                _atomic_write_json(self._entry_at_path(),
                                   {"at": float(now)})
        except OSError as exc:
            # Fence already bumped (old-fence pushes are stale);
            # the on-disk future floor will re-trigger recovery
            # next tick.  This tick's allocation refuses the
            # future at outright (see _allocate_entry_at), so no
            # channel is pushed or booked switched and no drain/
            # suspend advances -- Fail-Closed, old serving kept.
            log.error("entry at floor reset persist failed (%s); "
                      "will retry recovery next tick", exc)
            return new_token
        self._entry_last_at = float(now)
        self._entry_at_error = None
        log.info("fencing token bumped to %s for entry at floor "
                 "recovery; floor reallocated at %.3f",
                 new_token, now)
        return new_token

    def _commit_entry_done(self, updated: dict[str, dict]) -> bool:
        """Disk-first entry bookkeeping: on save failure memory
        stays at the old record, so the next tick re-pushes
        (idempotent) instead of de-duplicating a push whose record
        never landed."""
        try:
            _atomic_write_json(self._entry_state_path(), updated)
        except OSError as exc:
            log.warning("entry-state persist failed: %s", exc)
            return False
        self._entry_done = updated
        self._entry_state_status = "present"
        return True

    def _clamp_entry_state(self, now: float, *, persist: bool) -> None:
        """Clamp future entry-state at/since/payload_at to ``now``.

        A future ``since`` (clock step backwards / restored file)
        otherwise wedges DRAIN_OLD forever: the entry switch age
        stays None (since > now) and every drain-gate re-push
        preserves the future since as a same-target refresh.
        Clamping at reload restarts the drain clock at first
        observation after the skew, exactly like the handover
        verified_at clamp.  Shadow/fenced-out ticks clamp in
        memory only; an executing fence-holding tick persists.
        A failed persist keeps the clamped memory for this tick
        and retries next tick (the on-disk future values are
        re-clamped then, so no drain progress is credited from
        an unpersisted clamp)."""
        if not self._valid_epoch(now):
            return
        changed = False
        for record in self._entry_done.values():
            for field in ("at", "since", "payload_at"):
                value = record.get(field)
                if self._valid_epoch(value) and float(value) > now:
                    record[field] = now
                    changed = True
        if not changed:
            return
        log.warning("entry-state timestamps in the future clamped "
                    "to now (clock skew?)")
        if persist and not self._commit_entry_done(self._entry_done):
            log.warning("clamped entry-state persist failed; "
                        "retrying next tick")

    # -- actual serving machine (cover override), persisted
    def _serving_state_path(self) -> Path:
        return self.state_dir / "serving-state.json"

    def _cover_field_error(self, cover: Any) -> Optional[str]:
        """Why a cover / cover_after record is malformed, or None.

        Shared by the serving-state loader (malformed = ignored)
        and handover validation (malformed = corrupt, Fail-Closed)
        so both enforce exactly the same schema: known machine and
        kind, ``reason`` a string or null, ``since`` a finite
        non-negative epoch or null, ``rotation_duty`` a service
        machine or null, and an integer ``shift_index`` -- required
        for a prewarm cover (it ends on a shift comparison), while
        an emergency cover may omit it and load normalisation
        fills it (see _normalize_cover)."""
        if not isinstance(cover, dict) \
                or cover.get("machine_id") not in self.service_ids \
                or cover.get("kind") not in ("emergency", "prewarm"):
            return "machine_id/kind"
        reason = cover.get("reason")
        if reason is not None and not isinstance(reason, str):
            return "reason must be a string or null"
        if cover.get("since") is not None \
                and not self._valid_epoch(cover["since"]):
            return "since must be a finite non-negative number or null"
        shift = cover.get("shift_index")
        if cover["kind"] == "prewarm" and (
                isinstance(shift, bool) or not isinstance(shift, int)):
            return "shift_index must be an integer for a prewarm cover"
        if shift is not None and (isinstance(shift, bool)
                                  or not isinstance(shift, int)):
            return "shift_index must be an integer"
        if cover.get("rotation_duty") is not None \
                and cover["rotation_duty"] not in self.service_ids:
            return "rotation_duty"
        return None

    @staticmethod
    def _normalize_cover(cover: dict,
                         fallback_shift: int = 0) -> dict:
        """A validated cover reduced to exactly the known fields.

        Unknown keys -- deeply nested junk included -- are dropped
        rather than adopted into the persisted serving cover (where
        a later deepcopy/commit could crash on them); missing
        reason/rotation_duty/since load as null and an emergency
        cover's missing/null shift_index is filled, so serving
        resolution can index every field without a KeyError."""
        normalized = {key: cover.get(key) for key in _COVER_FIELDS}
        if normalized["shift_index"] is None:
            normalized["shift_index"] = fallback_shift
        return normalized

    def _load_cover_state(self) -> tuple[Optional[dict], float]:
        try:
            data = _loads_strict(_read_state_text(self._serving_state_path()))
        except (OSError, ValueError, RecursionError):
            return None, 0.0
        if not isinstance(data, dict):
            return None, 0.0
        cleared_at = data.get("cover_cleared_at")
        cleared_at = float(cleared_at) \
            if self._valid_epoch(cleared_at) else 0.0
        cover = data.get("cover")
        if cover is not None and self._cover_field_error(cover) is None:
            return self._normalize_cover(cover), cleared_at
        if cover is not None:
            log.warning("ignoring malformed serving-state cover record")
        return None, cleared_at

    def _commit_cover(self, cover: Optional[dict], now: float) -> bool:
        """Disk-first cover commit with a cleared-at tombstone, so
        crash derivation from a COMPLETE record can tell "cover
        save never landed" apart from "cover legitimately cleared
        later".  On failure memory is untouched (rollback)."""
        cleared_at = now if cover is None else self._cover_cleared_at
        try:
            _atomic_write_json(self._serving_state_path(),
                               {"cover": cover,
                                "cover_cleared_at": cleared_at})
        except OSError as exc:
            log.warning("serving-state persist failed: %s", exc)
            return False
        self._cover = cover
        self._cover_cleared_at = cleared_at
        return True

    def _clamp_cover_cleared_at(self, now: float, *,
                                persist: bool) -> None:
        """Clamp a future cover_cleared_at tombstone to ``now``.

        The tombstone only has to stay >= the terminal record it
        supersedes; a far-future value (clock skew / restored
        file) would also block derivation of any later COMPLETE
        cover whose finished_at is legitimately before it.
        Clamping to first observation keeps the tombstone
        effective for everything already finished.  Persisted
        only by an executing fence-holding tick; a failed save
        keeps clamped memory and retries next tick."""
        if not self._valid_epoch(now) \
                or not self._cover_cleared_at > now:
            return
        log.warning("serving-state cover_cleared_at in the future "
                    "clamped to now (clock skew?)")
        if persist:
            try:
                _atomic_write_json(
                    self._serving_state_path(),
                    {"cover": self._cover,
                     "cover_cleared_at": now})
            except OSError as exc:
                log.warning("clamped serving-state persist failed "
                            "(%s); retrying next tick", exc)
        self._cover_cleared_at = now

    def _next_after(self, serving_id: str, slot: RotationSlot) -> str:
        """nextDutyId/next for heartbeat+entry: the rotation next,
        unless that IS the serving machine (emergency cover = next
        duty), in which case the following machine in rotation order
        -- the sentinel rejects nextDutyId == dutyId, and the standby
        should be whoever would serve after the cover anyway."""
        if slot.next_duty_id != serving_id:
            return slot.next_duty_id
        idx = self.service_ids.index(serving_id)
        return self.service_ids[(idx + 1) % len(self.service_ids)]

    # -- app-ready probe scope (A11) + per-tick cache ---------------
    def _begin_probe_context(self, slot: RotationSlot) -> None:
        self._probe_cache = {}
        self._probe_slot = slot
        self._probe_serving = None
        self._probe_cover_ids = set()
        self._probe_context_active = True

    def _end_probe_context(self) -> None:
        self._probe_cache = {}
        self._probe_slot = None
        self._probe_serving = None
        self._probe_cover_ids = set()
        self._probe_context_active = False

    def _invalidate_probe_cache(self) -> None:
        """Drop cached probe results after a write side effect
        (platform resume/suspend, entry push, plan writes): a
        candidate that dies during the entry switch must be seen
        by the VERIFY/DRAIN re-check in the same tick, not masked
        by its pre-switch ready probe.  Between writes, one result
        per machine is reused by every consumer."""
        self._probe_cache = {}

    def _ensure_probe_context(
            self, slot: Optional[RotationSlot] = None,
            serving_id: Optional[str] = None) -> None:
        """Tick entry points set the context; internal helpers
        called directly (tests / one-off pushes) establish it from
        their slot argument instead of probing ungated.  Within a
        tick the cache is never reset by a helper."""
        if not self._probe_context_active:
            if slot is None:
                return
            self._begin_probe_context(slot)
        elif slot is not None:
            self._probe_slot = slot
        if serving_id is not None:
            self._probe_serving = serving_id

    def _register_probe_cover(self, machine_id: Any) -> None:
        """Mark a machine this tick intentionally woke / identified
        as cover, so its readiness may be probed this tick."""
        if isinstance(machine_id, str) \
                and machine_id in self.service_ids:
            self._probe_cover_ids.add(machine_id)

    def _register_executed_wakes(self, executed: list) -> None:
        for entry in executed or []:
            if not isinstance(entry, str):
                continue
            parts = entry.split(":")
            if parts and parts[0] == "already":
                parts = parts[1:]
            if len(parts) >= 3 and parts[0] in ("resume", "start"):
                self._register_probe_cover(":".join(parts[1:-1]))

    def _entry_evidence_votes(self) -> set[str]:
        """Machines entry-state shows a ready:true switch to, for
        CURRENT destinations (one vote per such channel; channels
        may disagree).  No channels / malformed config / no such
        record votes for nobody -- that is unknown entry state,
        not evidence entry points anywhere in particular."""
        channels = self._entry_channel_destinations()
        if not channels:  # none configured, or malformed config
            return set()
        votes: set[str] = set()
        for name, destination in channels:
            done = self._entry_done.get(name) or {}
            key = done.get("key")
            if isinstance(key, list) and len(key) >= 5 \
                    and key[0] in self.service_ids \
                    and key[3] == self._entry_dest_key(destination, name) \
                    and key[4] is True:
                votes.add(key[0])
        return votes

    def _entry_evidence_vote(self, duty_id: str) -> Optional[str]:
        """Single machine entry-state votes for (see
        _entry_evidence_candidate), without probing it."""
        votes = self._entry_evidence_votes() - {duty_id}
        return votes.pop() if len(votes) == 1 else None

    def _probe_allowed(self, machine_id: str, states: dict) -> bool:
        """A11 gate: may this machine be app-ready probed now?

        Only serving / duty / prewarm-window next-duty / active
        handover candidate / cover machines, decided through
        ``may_touch``.  A running resting machine (externally
        woken, outgoing prev duty, idle extra node at N>=4) is
        never probed: probing resets its idle timer and aligns
        its run clock with the duty machine."""
        slot = self._probe_slot
        if machine_id not in self.service_ids:
            return False
        state = states.get(machine_id)
        is_serving = machine_id == self._probe_serving
        is_cover = machine_id in self._probe_cover_ids or (
            self._cover is not None
            and self._cover.get("machine_id") == machine_id)
        is_candidate = False
        active = self._handover_active or {}
        if active:
            if machine_id == active.get("from_id"):
                is_serving = True
            if machine_id == active.get("to_id"):
                is_candidate = True
        last = self._handover_last or {}
        if last.get("phase") == "FAILED" \
                and machine_id in (last.get("from_id"),
                                   last.get("to_id")) \
                and self._failed_relevant(
                    last, self._probe_serving, states):
            # Relevance gate: a stale FAILED record superseded by
            # a third-party serving machine (base serving AND
            # entry evidence both point there, ready) grants its
            # from/to machines no probe scope -- they are resting
            # machines again, and probing resets their idle timer.
            channels = last.get("entry_channels") or {}
            # A rollback resolution that confirmed the TO machine
            # as actual serving (entry_rollback_resolved_to) is a
            # takeover, not a rollback to the old machine: the
            # to machine stays in probe scope as serving/cover.
            takeover = bool(
                last.get("entry_rolled_back")
                and last.get("entry_rollback_resolved_to")
                == last.get("to_id")) or (
                bool(last.get("verified_at"))
                and not last.get("entry_rolled_back")
                and isinstance(channels, dict)
                and all(channels.values()))
            if takeover and machine_id == last.get("to_id"):
                is_cover = True  # entry-verified: actually serving
            elif not takeover and machine_id == last.get("from_id"):
                is_serving = True  # FAILED-protected outgoing
        if slot is not None \
                and not (is_serving or is_cover or is_candidate):
            if machine_id == self._entry_evidence_vote(slot.duty_id):
                is_cover = True
            elif state == "running" and machine_id != slot.duty_id \
                    and self._cover is None \
                    and self._probe_serving in (None, slot.duty_id) \
                    and states.get(slot.duty_id) in (
                        "down", "cooldown", "suspended"):
                # Inferred cover (mirrors _resolve_serving: only
                # when no cover/serving is established): next duty
                # standing in, or the sole other running machine.
                # With a cover already serving, the next duty is
                # just resting standby and must not be probed.
                others = [m for m in self.service_ids
                          if m != slot.duty_id
                          and states.get(m) == "running"]
                if machine_id == slot.next_duty_id \
                        or others == [machine_id]:
                    is_cover = True
        # No tick context: only explicitly-identified serving /
        # cover / candidate relevance (above) can pass; duty and
        # prewarm relevance need a slot and fail closed without one.
        is_next = slot is not None and machine_id == slot.next_duty_id
        return may_touch(
            state, api_ok=state is not None,
            is_duty=slot is not None and machine_id == slot.duty_id,
            minutes_into_shift=(
                slot.minutes_into_shift if slot is not None else None),
            eff_duty=slot.eff_duty if slot is not None else None,
            minutes_until_own_shift=(
                slot.minutes_until_handover if is_next else None),
            prewarm_minutes=(
                self.dynamic_prewarm_minutes(machine_id)
                if is_next else self.prewarm_minutes),
            is_serving=is_serving, is_cover=is_cover,
            is_handover_candidate=is_candidate)

    def _ready_status(self, machine_id: str,
                      states: dict) -> Optional[bool]:
        """True = running AND app-ready verified; False = known
        not ready (known non-running, or probe says no); None =
        unknown state, legacy mode with no probe mechanism
        configured (unverified -- entry payload then omits
        ``ready`` and the entry layer trials, as before), or a
        running machine outside this tick's probe scope (A11:
        resting machines are not probed, so their readiness is
        unverified, never assumed)."""
        state = states.get(machine_id)
        if state is None:
            return None
        if state != "running":
            return False
        spec = self.provider_specs[machine_id]
        if not spec.app_ready_required:
            return True
        if self.ready_probe is not None or callable(
                getattr(self.adapter, "probe_app_ready", None)) \
                or self.handover_enabled:
            if not self._probe_allowed(machine_id, states):
                return None
            return self._probe_app_ready(machine_id, states)
        return None

    def _verified_ready(self, machine_id: str, states: dict) -> bool:
        return self._ready_status(machine_id, states) is True

    def _machine_run_cap(self, machine_id: str) -> float:
        cap = self.provider_specs[machine_id].run_cap_minutes
        return float(cap) if cap else self.run_cap_minutes

    def _run_minutes_map(self, states: dict,
                         now: float) -> dict[str, float]:
        """Continuous-run minutes per running machine, from the
        persisted first-observed-running record (falling back to
        cover-since / handover-complete time after a state loss).
        Machines with no record are omitted: unknown run length
        must not be invented as 0 for PAD purposes in plan(), and
        _update_running_since stamps first observation each tick."""
        out: dict[str, float] = {}
        for mid in self.service_ids:
            if states.get(mid) != "running":
                continue
            since = self._running_since.get(mid)
            if since is None and self._cover is not None \
                    and self._cover.get("machine_id") == mid:
                since = self._cover.get("since")
            if since is None and self._handover_last is not None \
                    and self._handover_last.get("phase") == "COMPLETE" \
                    and self._handover_last.get("to_id") == mid:
                since = self._handover_last.get("finished_at")
            if self._valid_epoch(since) and since <= now:
                out[mid] = (now - float(since)) / 60.0
        return out

    def _entry_evidence_candidate(self, duty_id: str,
                                  states: dict) -> Optional[str]:
        """Machine the entry layer was last switched to, per
        entry-state: a ready:true push recorded for a CURRENT
        destination (channel added since / destination changed
        simply has no such record and does not vote; channels
        voting for different machines are ambiguous and vote for
        nobody).  Only a candidate still provider-running AND
        app-ready verified counts -- entry evidence never resurrects
        a stopped or unready machine as serving."""
        candidate = self._entry_evidence_vote(duty_id)
        if candidate is not None \
                and states.get(candidate) == "running" \
                and self._verified_ready(candidate, states):
            return candidate
        return None

    def _resolve_serving(self, slot: RotationSlot, states: dict,
                         executed: list[str], now: float, *,
                         persist: bool) -> str:
        """Who is actually serving: rotation duty, or a cover.

        ``persist`` is True only for an executing, fence-holding tick;
        shadow/fenced-out ticks compute the same answer read-only.
        In handover mode a serving switch (cover activation,
        inference, or handing back to a recovered duty) requires
        the incoming machine running AND app-ready verified; an
        unready cover wake leaves the old serving in place (entry
        keeps pointing at it, or nowhere new) until readiness or
        the app-ready timeout fault-exits it.  See the module
        docstring for the cover lifecycle.
        """
        self._ensure_probe_context(slot)
        self._register_executed_wakes(executed)
        duty_state = states.get(slot.duty_id)
        duty_ready = duty_state == "running" and (
            not self.handover_enabled
            or self._verified_ready(slot.duty_id, states))
        cover = self._cover
        # 1. A cover wake executed/recovered THIS tick and confirmed
        #    running (and, in handover mode, app-ready) becomes the
        #    serving machine immediately.
        activated: Optional[dict] = None
        clear_cover = False
        for entry in executed:
            parts = entry.split(":")
            if parts and parts[0] == "already":
                parts = parts[1:]
            if len(parts) < 3 or parts[0] not in ("resume", "start"):
                continue
            # Machine ids may contain ":"; action/reason cannot.
            machine_id, reason = ":".join(parts[1:-1]), parts[-1]
            if machine_id not in self.service_ids \
                    or states.get(machine_id) != "running":
                continue
            if self.handover_enabled and not self._verified_ready(
                    machine_id, states):
                continue  # woken but not ready: old serving stays
            if machine_id == slot.duty_id:
                # Serving-PAD relief that woke the rotation duty
                # itself: serving returns to the duty now, even if
                # the cover was a prewarm cover (which normally
                # only ends at a shift change).
                if reason in ("serving_pad_early_handover",
                              "serving_pad_early_handover_cover_candidate"):
                    clear_cover = True
                continue
            if reason in _COVER_REASONS:
                kind = "prewarm" if (reason in _PREWARM_COVER_REASONS
                                     and duty_state == "running") \
                    else "emergency"
            elif reason in _PREWARM_REASONS and duty_state != "running":
                # Plain prewarm preparation while a confirmed cover
                # is already serving must not cut over early: the
                # cover keeps serving until rotation catches up.
                if cover is not None \
                        and cover["machine_id"] != machine_id \
                        and states.get(cover["machine_id"]) == "running" \
                        and (not self.handover_enabled
                             or self._verified_ready(
                                 cover["machine_id"], states)):
                    continue
                kind = "emergency"
            else:
                continue
            activated = {"machine_id": machine_id, "kind": kind,
                         "reason": reason, "rotation_duty": slot.duty_id,
                         "shift_index": slot.shift_index, "since": now}
        if activated is not None:
            cover = activated
        elif clear_cover:
            cover = None  # relief wake returned serving to the duty
        elif cover is not None:
            cover_id = cover["machine_id"]
            if cover_id == slot.duty_id and duty_state == "running":
                cover = None  # rotation caught up with the cover
            elif states.get(cover_id) in ("suspended", "cooldown", "down"):
                cover = None  # cover known stopped; re-derive below
            elif duty_ready and (
                    cover["kind"] == "emergency"
                    or slot.shift_index != cover["shift_index"]) and not (
                    (self._run_minutes_map(states, now).get(
                        slot.duty_id) or 0)
                    >= self.run_cap_minutes - self.pad_minutes):
                # Emergency cover: rotation duty recovered ready (or
                # a handover landed on a ready duty).  Prewarm
                # cover: only a handover / shift change ends it --
                # before that the duty is the outgoing machine and
                # the cover is the incoming substitute, so
                # duty-running must not flap back.  A duty that is
                # running but NOT app-ready never takes serving
                # back from a cover in handover mode.  Neither does
                # a duty already at the PAD line: that is the
                # superseded old serving machine rotation just
                # caught up with (relief cover activated minutes
                # before the boundary), and flipping serving back
                # to it sends it into cooldown while the fresh
                # cover stands idle -- keep the cover, retire the
                # old duty after drain instead.
                cover = None
            # Unknown cover/duty state keeps the override: unknown
            # is not stopped, and the entry target already points at
            # the cover.
        if cover is None and duty_state in ("down", "cooldown",
                                            "suspended"):
            # Inference for the crash window (cover resumed and the
            # tick ledgered, keeper died before persisting the
            # override), for a cover that was already running, and
            # for a missed prewarm (duty suspended, previous duty
            # still running): duty known unavailable + next running,
            # or exactly one other machine running, is unambiguous
            # actual service.  Anything more ambiguous stays
            # Fail-Closed on the duty.  In handover mode the
            # inferred cover must also be app-ready verified.
            # With N>=4 several others may be running (next idle,
            # cover serving, ...): entry-state ready:true evidence
            # for a current destination names the machine visitors
            # were actually switched to, so it outranks the
            # next/single heuristics and serving does not stick on
            # the down duty -- still only when that machine is
            # running and app-ready verified now.
            others = [m for m in self.service_ids
                      if m != slot.duty_id and states.get(m) == "running"]
            inferred = self._entry_evidence_candidate(
                slot.duty_id, states)
            if inferred is None:
                if slot.next_duty_id in others:
                    inferred = slot.next_duty_id
                elif len(others) == 1:
                    inferred = others[0]
                if inferred is not None and self.handover_enabled \
                        and not self._verified_ready(inferred, states):
                    inferred = None
            if inferred is not None:
                cover = {"machine_id": inferred, "kind": "emergency",
                         "reason": "inferred_cover_running",
                         "rotation_duty": slot.duty_id,
                         "shift_index": slot.shift_index, "since": now}
        if cover is not None:
            # Legacy/hand-written cover records may lack a usable
            # switch time; stamp first observation so the retire
            # drain clock starts then instead of never.
            since = cover.get("since")
            if not (self._valid_epoch(since) and since <= now):
                cover = dict(cover, since=now)
        if persist and (cover != self._cover or self._cover_dirty):
            changed = cover != self._cover
            # Disk first; a failed persist rolls memory back to the
            # old cover and is retried on later ticks (dirty flag)
            # instead of being forgotten until the next change.
            self._cover_dirty = not self._commit_cover(cover, now)
            if changed and not self._cover_dirty:
                if cover is not None:
                    log.info("serving cover %s (%s, rotation duty %s)",
                             cover["machine_id"], cover["reason"],
                             slot.duty_id)
                else:
                    log.info("cover cleared; rotation duty %s serving",
                             slot.duty_id)
        return cover["machine_id"] if cover is not None else slot.duty_id

    def _failed_entry_verified(self, record: dict, states: dict) -> bool:
        """A FAILED handover whose entry switch nevertheless
        verified on a ready new machine (failure was later, e.g.
        drain/suspend) AND was not rolled back to the old machine:
        traffic really is on the new machine.  Once entry has been
        rolled back to the old machine, the candidate recovering
        ready must not flip serving back to it -- the old machine
        keeps serving (and stays protected from suspend) until a
        real handover or cover decision moves traffic, never by
        this record alone.  A rollback resolution that instead
        confirmed the TO machine as actual serving
        (``entry_rollback_resolved_to`` == to, force-pushed
        ready:true to every channel or no channel configured) is
        the opposite booking: entry was confirmed on the new
        machine, so protection lifts while it is verified ready
        -- booking it must not flip serving back to the old
        machine it just confirmed traffic had left."""
        if record.get("entry_rolled_back") \
                and record.get("entry_rollback_resolved_to") \
                == record.get("to_id"):
            self._register_probe_cover(record.get("to_id"))
            return self._verified_ready(record["to_id"], states)
        channels = record.get("entry_channels") or {}
        if not (bool(record.get("verified_at"))
                and not record.get("entry_rolled_back")
                and isinstance(channels, dict)
                and all(channels.values())):
            return False
        # Entry-verified takeover: the candidate is the machine
        # actually serving, hence in probe scope (cover).
        self._register_probe_cover(record.get("to_id"))
        return self._verified_ready(record["to_id"], states)

    def _failed_relevant(self, record: dict,
                         base_serving: Optional[str],
                         states: Optional[dict] = None) -> bool:
        """Is a terminal FAILED record still about who serves now?

        Takeover/protection (and the probe scope and entry
        rollback derived from them) only take effect while the
        record is relevant: the base serving machine (cover/duty
        resolution, before FAILED adjustment) is its from/to, or
        entry evidence (a ready:true switch recorded for a
        current destination) points at its from/to.  When base
        serving AND entry evidence both point at a third party
        that is running and app-ready verified, the record is
        superseded -- traffic has demonstrably moved on (e.g. a
        later cover/duty took over without a handover record
        replacing ``last``) -- and it must not probe its from/to
        resting machines, protect the old machine, flip serving
        back to it, or roll entry back to it.

        Conservative edges stay relevant: entry state unknown
        (channels configured but no ready:true evidence, or a
        malformed entry config) cannot prove supersession, and
        a third-party base that is not itself running+ready
        cannot supersede the still-serving old machine.  With
        no entry channel configured there is no entry evidence
        to wait for: a ready third-party base alone supersedes.
        The from machine still serving across a shift boundary
        (base == from, entry still pointing at it) is relevant
        exactly as before."""
        from_id, to_id = record.get("from_id"), record.get("to_id")
        if base_serving in (from_id, to_id):
            return True
        votes = self._entry_evidence_votes()
        if votes & {from_id, to_id}:
            return True
        channels = self._entry_channel_destinations()
        if channels is None or (channels and not votes):
            return True  # entry state unknown: cannot supersede
        if base_serving is None:
            # No base known yet (probe-scope check during serving
            # resolution): entry evidence pointing at a third
            # party alone already denies from/to probe scope.
            return not votes
        # Base is a third party and entry evidence points at a
        # third party (or no entry layer exists): superseded
        # only while that base is actually ready to serve.
        if states is not None and not (
                states.get(base_serving) == "running"
                and self._verified_ready(base_serving, states)):
            return True
        return False

    def _failed_protection(self, states: dict,
                           base_serving: Optional[str] = None
                           ) -> Optional[dict]:
        """The last FAILED record while its outgoing machine must
        still be protected: it is running and the new machine has
        not (ready + entry-verified) taken over, and no alternative
        handover has completed since (that would replace ``last``).
        The ready judgement is made here, before any write, so a
        plain plan suspend can never kill the still-serving old
        machine after a failed handover.  A superseded record
        (see _failed_relevant) protects nobody and probes nobody:
        the relevance gate runs before the takeover ready probe."""
        last = self._handover_last or {}
        if last.get("phase") != "FAILED":
            return None
        if not self._failed_relevant(last, base_serving, states):
            return None
        if states.get(last.get("from_id")) != "running":
            return None
        if self._failed_entry_verified(last, states):
            return None
        return last

    def _true_serving(self, slot: RotationSlot, states: dict,
                      executed: list[str], now: float, *,
                      persist: bool) -> str:
        """Actual serving machine incl. handover override and
        FAILED protection.  Computed BEFORE plan filtering so
        write decisions protect the real serving machine, not
        merely the rotation duty."""
        self._ensure_probe_context(slot)
        base = self._resolve_serving(slot, states, executed, now,
                                     persist=persist)
        self._probe_serving = base
        if not self.handover_enabled:
            return base
        override = self.handover_serving_override()
        if override is not None:
            if states.get(override) == "running":
                active = self._handover_active or {}
                if override == active.get("to_id") \
                        and not self._verified_ready(override, states) \
                        and base != override \
                        and self._verified_ready(base, states):
                    return base  # verified-then-died: old still ready
                self._probe_serving = override
                return override
            if states.get(base) != "running":
                self._probe_serving = override
                return override
            return base  # override died, a ready cover is serving
        protected = self._failed_protection(states, base)
        if protected is not None:
            self._probe_serving = protected["from_id"]
            return protected["from_id"]
        last = self._handover_last or {}
        if last.get("phase") == "FAILED" and base == last.get("from_id") \
                and self._failed_relevant(last, base, states) \
                and self._failed_entry_verified(last, states):
            self._probe_serving = last["to_id"]
            return last["to_id"]
        return base

    def _serving_confirmed(self, serving_id: str, states: dict,
                           now: Optional[float] = None) -> bool:
        """Serving machine confirmed for retire-suspend purposes:
        provider-running, and in handover mode app-ready verified
        (the same ready gate that switches entry).  Legacy mode
        has no app-ready gate, so running is confirmed.

        A serving machine in an anchored flapping episode
        (not_ready_since retained at the flap threshold) is NOT
        confirmed by one ready probe: retire-suspending the old
        machine on that probe, then watching serving fail again
        next tick, is how oscillation drags the pair down.
        Confirmation waits for sustained readiness; meanwhile
        the old machine stays up (and the app-ready timeout
        will fault-exit the flapping serving if it keeps
        failing, so this cannot drag forever either)."""
        self._probe_serving = serving_id
        if states.get(serving_id) != "running":
            return False
        if not self.handover_enabled:
            return True
        if not self._verified_ready(serving_id, states):
            return False
        if serving_id in self._not_ready_since and \
                self._not_ready_flaps.get(serving_id, 0) >= \
                _NOT_READY_FLAP_THRESHOLD:
            since_ready = self._ready_since.get(serving_id)
            return since_ready is not None and now is not None \
                and now - since_ready >= _READY_SUSTAINED_SECONDS
        return True

    def _entry_channel_destinations(
            self) -> Optional[list[tuple[str, str]]]:
        """[(channel, destination)] currently configured, [] when
        no entry channel is configured, None when the entry config
        is malformed (never counts as switched)."""
        entry = self.cfg.get("entry")
        if entry is not None and not isinstance(entry, dict):
            return None
        entry = entry or {}
        channels: list[tuple[str, str]] = []
        if entry.get("target_file"):
            channels.append(("file", str(entry["target_file"])))
        if entry.get("webhook_url"):
            channels.append(("webhook", str(entry["webhook_url"])))
        if self.entry_push is not None:
            channels.append(("callback", "callback"))
        return channels

    @staticmethod
    def _entry_dest_key(destination: str,
                        channel: Optional[str] = None) -> str:
        """Destination identity hash, over the NORMALISED
        destination: equivalent spellings of one destination
        dedupe / drain as one, and a retargeted symlink is a
        different destination.

        * webhook: scheme/host lower-cased, one trailing root
          dot and the default port dropped, IPv6 compressed,
          empty path read as ``/``, percent-hex upper-cased
          with unreserved encodings decoded (``%7e`` == ``~``;
          double-encoded ``%252e`` stays double-encoded --
          one decode layer is the contract everywhere).
          A trailing slash is NOT folded: ``/hook`` and
          ``/hook/`` may be different routes.
        * file: ``realpath`` -- ``./entry.json``,
          ``dir/../entry.json`` and a symlinked parent name
          one destination; retargeting the final symlink
          changes the identity, so the drain gate re-pushes
          instead of crediting the new target file with the
          old one's switch.  (Inode is deliberately NOT part
          of the identity: every push atomically replaces
          the file, so its inode changes under a stable
          destination.)
        * callback: the constant ``"callback"``.

        The hash input is the normalised destination string
        itself, so an already-canonical destination hashes
        exactly as before this normalisation existed."""
        text = str(destination)
        if channel == "callback" or text == "callback":
            normalized = "callback"
        elif channel == "webhook" or text[:8].lower() == "https://":
            normalized = KeeperRunner._normalize_webhook_dest(text)
        else:
            normalized = os.path.realpath(text)
        return hashlib.sha256(
            normalized.encode("utf-8")).hexdigest()[:16]

    @staticmethod
    def _normalize_webhook_dest(url: str) -> str:
        try:
            parts = urllib.parse.urlsplit(url)
            host = parts.hostname
            port = parts.port
        except (ValueError, TypeError):
            return url
        if not host:
            return url
        host = host.lower()
        if host.endswith("."):
            host = host[:-1]
        if ":" in host:
            try:
                host = "[" + ipaddress.IPv6Address(host).compressed + "]"
            except ValueError:
                host = "[" + host + "]"
        if port == 443:
            port = None
        path = parts.path or "/"
        unreserved = frozenset(
            "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
            "0123456789-._~")

        def _pct(match):
            char = chr(int(match.group(1), 16))
            return char if char in unreserved \
                else "%" + match.group(1).upper()

        path = re.sub(r"%([0-9a-fA-F]{2})", _pct, path)
        return ("https://" + host
                + (f":{port}" if port is not None else "") + path)

    def _entry_destination_hashes(self) -> dict[str, str]:
        """{channel: destination hash} for the currently
        configured destinations, recorded into the handover
        record at switch/verify/drain time so the switch-age
        fallback can later prove the verified switch went to
        the SAME destination visitors use now -- channel name
        alone cannot (a webhook URL / target file can change
        under the same channel name).  {} when no channel is
        configured or the entry config is malformed."""
        channels = self._entry_channel_destinations()
        if not channels:
            return {}
        return {name: self._entry_dest_key(destination, name)
                for name, destination in channels}

    def _entry_destination_well_formed(self, name: str,
                                       destination: str) -> bool:
        """Is this configured destination one a push could
        actually have switched?  A malformed destination (a
        non-string target_file stringified by the channel list,
        a non-https webhook) never counts as switched, however
        well its hash matches a record."""
        if name == "callback":
            return destination == "callback"
        if name == "webhook":
            return _valid_https_url(destination)
        if name == "file":
            entry = self.cfg.get("entry")
            raw = entry.get("target_file") \
                if isinstance(entry, dict) else None
            return isinstance(raw, str) and bool(raw.strip()) \
                and destination == raw
        return False

    def _fallback_destination_identity_ok(
            self, record: dict,
            destinations: list[tuple[str, str]]) -> bool:
        """Destination identity for the switch-age fallback:
        every current channel's destination must be well-formed
        and hash-identical to the destination recorded in the
        handover record at switch/verify/drain time.  A legacy
        record with no recorded hash proves nothing about a
        file/webhook destination (it may have changed since):
        no fallback, push first and re-drain.  The callback
        destination is the constant ``"callback"`` -- it cannot
        change identity -- so a hashless legacy callback record
        still counts; a recorded callback hash that is not the
        constant's hash is a malformed record and does not."""
        hashes = record.get("entry_destinations")
        if not isinstance(hashes, dict):
            hashes = {}
        for name, destination in destinations:
            if not self._entry_destination_well_formed(
                    name, destination):
                return False
            recorded = hashes.get(name)
            if name == "callback" and recorded is None:
                continue  # constant destination: legacy allowed
            if recorded != self._entry_dest_key(destination, name):
                return False
        return True

    def _probe_mechanism(self, machine_id: str) -> bool:
        """Can this keeper verify app-readiness for ``machine_id``
        (and therefore ever push ready:true for it)?  An explicit
        ready_probe / adapter probe, handover mode's built-in
        ready_url probe, or app_ready_required=false (running IS
        ready, by explicit operator assertion)."""
        return (not self.provider_specs[machine_id].app_ready_required
                or self.ready_probe is not None
                or callable(getattr(self.adapter, "probe_app_ready",
                                    None))
                or self.handover_enabled)

    def _entry_switch_age_minutes(self, serving_id: str,
                                  now: float) -> Optional[float]:
        """Minutes since every configured entry channel switched
        to ``serving_id``, or None when entry has not switched
        there yet.  No entry channel configured returns infinity:
        nothing to switch.

        A switch counts only on a ready:true push to the CURRENT
        destination.  A ready-absent legacy push is merely pending
        at the entry layer (first-request trial promotion is
        invisible to the keeper), so its push time must never
        start the retire drain clock -- the old machine may still
        be entry ``current`` long after that push.  Likewise a
        push to a since-changed destination switched the OLD
        destination, not the one visitors use now."""
        channels = self._entry_channel_destinations()
        if channels is None:
            return None  # malformed entry config: never switched
        if not channels:
            return math.inf
        ages = []
        for name, destination in channels:
            done = self._entry_done.get(name) or {}
            key = done.get("key")
            if not (isinstance(key, list) and len(key) >= 5
                    and key[0] == serving_id
                    and key[3] == self._entry_dest_key(destination, name)
                    and key[4] is True):
                return None
            since = done.get("since", done.get("at"))
            if not (self._valid_epoch(since) and since <= now):
                return None
            ages.append((now - float(since)) / 60.0)
        return min(ages)

    def _serving_switch_age_minutes(
            self, slot: RotationSlot, serving_id: str,
            states: dict, now: float) -> Optional[float]:
        """Drain clock for retire suspend: minutes since serving
        (and entry, when configured) actually switched to
        ``serving_id``.  None = switch time unknown / entry not
        switched yet, which blocks retire suspend Fail-Closed.
        Shadow mode assumes entry would switch with serving (it
        pushes nothing), so the plan stays a faithful preview --
        except legacy mode with an entry channel but no ready
        probe mechanism, where a ready:true push can never happen
        and execute mode would block retire forever; the preview
        must say so instead of promising a suspend."""
        if serving_id == slot.duty_id and self._cover is None:
            age: Optional[float] = slot.minutes_since_handover
        elif self._cover is not None \
                and self._cover.get("machine_id") == serving_id:
            since = self._cover.get("since")
            age = ((now - float(since)) / 60.0
                   if self._valid_epoch(since) and since <= now
                   else None)
        else:
            age = None
            for record in (self._handover_active, self._handover_last):
                if record and record.get("to_id") == serving_id:
                    for field in ("verified_at", "app_ready_at",
                                  "finished_at"):
                        at = record.get(field)
                        if self._valid_epoch(at) and at <= now:
                            age = (now - float(at)) / 60.0
                            break
                    if age is not None:
                        break
            if age is None and serving_id == slot.duty_id:
                age = slot.minutes_since_handover
        if not self.execute_enabled:
            if self._entry_channel_destinations() \
                    and not self._probe_mechanism(serving_id):
                return None
            return age
        entry_age = self._entry_switch_age_minutes(serving_id, now)
        destinations = self._entry_channel_destinations()
        if entry_age is None and destinations and not self._entry_done \
                and self._entry_state_status == "missing":
            # A handover record with a verified entry switch to
            # this serving machine is equally good evidence when
            # entry-state bookkeeping was LOST after the switch --
            # the file does not exist at all.  Only then, and only
            # when the current destinations are well-formed and
            # non-empty: a malformed entry config (destinations
            # None) never counts as switched, and ANY surviving
            # entry-state file -- a residual record under a
            # since-removed channel (file -> webhook swap), or a
            # present-but-corrupt / empty / all-invalid file --
            # that does not show a ready:true switch to the
            # current destination means the current entry layer
            # has not (provably) switched yet.  The verified
            # record must not override that: the tick re-pushes
            # the current destinations first and the drain
            # restarts from that push.
            # The record must also name every CURRENT channel:
            # current channel names must be a subset of the
            # record's entry_channels, each recorded True.  A
            # record that switched only "file" is no evidence the
            # current "webhook"/"callback" destination ever
            # switched; extra since-removed channels in the
            # record are irrelevant.  Channel name is not
            # destination identity, though: the destination hash
            # recorded at switch/verify/drain must match the
            # current destination's hash for every channel (a
            # changed webhook URL / target file under the same
            # channel name was never switched), a hashless legacy
            # record proves no file/webhook destination at all
            # (callback's constant destination excepted), and a
            # malformed current destination never counts.  Any
            # mismatch: no fallback -- the tick pushes the
            # current destinations first and re-drains.
            current_names = {name for name, _ in destinations}
            for record in (self._handover_active, self._handover_last):
                if not record or record.get("to_id") != serving_id \
                        or (record.get("entry_rolled_back")
                            and record.get(
                                "entry_rollback_resolved_to")
                            != serving_id):
                    # Rolled back to the old machine: no fallback.
                    # Resolved TO this serving machine: the
                    # verified switch evidence stands.
                    continue
                channels = record.get("entry_channels") or {}
                at = record.get("verified_at")
                if isinstance(channels, dict) \
                        and current_names <= set(channels) \
                        and all(channels[name] is True
                                for name in current_names) \
                        and self._fallback_destination_identity_ok(
                            record, destinations) \
                        and self._valid_epoch(at) and at <= now:
                    entry_age = (now - float(at)) / 60.0
                    break
        elif entry_age is not None and destinations:
            # Rollback resolution confirmed THIS serving machine
            # (the FAILED to machine) with a force ready:true
            # push.  That push may have recreated entry-state
            # bookkeeping with since=now, but it did not move
            # traffic just now: when the original switch verified
            # to the same current destinations (channel subset +
            # destination identity, as in the fallback above),
            # the drain clock runs from that verified switch,
            # not from the confirmation push.  A changed/added
            # destination fails the identity check and keeps the
            # fresh entry-state age (re-drain).
            last = self._handover_last or {}
            channels = last.get("entry_channels") or {}
            verified_at = last.get("verified_at")
            current_names = {name for name, _ in destinations}
            if last.get("phase") == "FAILED" \
                    and last.get("to_id") == serving_id \
                    and last.get("entry_rolled_back") \
                    and last.get("entry_rollback_resolved_to") \
                    == serving_id \
                    and isinstance(channels, dict) \
                    and current_names <= set(channels) \
                    and all(channels[name] is True
                            for name in current_names) \
                    and self._fallback_destination_identity_ok(
                        last, destinations) \
                    and self._valid_epoch(verified_at) \
                    and float(verified_at) <= now:
                entry_age = max(
                    entry_age, (now - float(verified_at)) / 60.0)
        if entry_age is None:
            return None  # entry still points elsewhere: do not retire
        if age is None:
            return entry_age if _is_finite_number(entry_age) else None
        return min(age, entry_age)

    # -- cross-cloud handover state machine (persisted) --------------
    def _handover_state_path(self) -> Path:
        return self.state_dir / "handover-state.json"

    def _startup_stats_path(self) -> Path:
        return self.state_dir / "startup-stats.json"

    def _node_health_path(self) -> Path:
        return self.state_dir / "node-health.json"

    # Event timestamps in a handover record: every one is a past
    # event (created / entered / started / verified / finished),
    # so a future value is clock skew or a hand-edited/restored
    # file, never a deadline to honour as-is.
    _HANDOVER_TIME_FIELDS = (
        "created_at", "updated_at", "phase_entered_at",
        "resume_started_at", "provider_ready_at", "app_ready_at",
        "switch_started_at", "verified_at", "suspend_started_at",
        "candidate_not_ready_since", "candidate_ready_since",
        "candidate_flap_since", "finished_at",
        "entry_rollback_resolved_at")
    _HANDOVER_BOOL_FIELDS = (
        "entry_switched", "entry_rolled_back", "node_fault",
        "resume_api_ok", "resume_accepted_async", "suspend_issued")
    # The complete persisted handover-record schema: every field
    # this code writes or reads.  Load normalisation rebuilds a
    # validated record from exactly these keys, so unknown keys
    # (deeply nested junk included) are never retained, deepcopied
    # by a transition, or re-persisted by a commit.
    _HANDOVER_RECORD_FIELDS = (
        "id", "from_id", "to_id", "phase", "shift_index",
        "provider_type", "error", "suspend_warning",
        "entry_channels", "entry_destinations", "entry_failed_tos",
        "entry_rollback_inherited_from",
        "entry_rollback_resolved_to", "cover_after", "history",
        "candidate_not_ready_flaps", "last_confirmed_healthy_id",
    ) + _HANDOVER_TIME_FIELDS + _HANDOVER_BOOL_FIELDS

    @staticmethod
    def _valid_epoch(value: Any) -> bool:
        # Huge int literal in a JSON file: _is_finite_number
        # captures the OverflowError, so this is False, not a crash.
        return _is_finite_number(value) and value >= 0

    def _handover_record_error(self, record: Any, label: str,
                               path: Path) -> Optional[str]:
        """Clean corrupt-state error for one record, or None.

        Every numeric field the state machine does arithmetic on
        is validated here, at load: a string/NaN/inf/negative
        timestamp must Fail-Closed with this one error, not crash
        every tick at a float() deep in phase-deadline math (the
        crash-loop this validation exists to prevent)."""
        def bad(what: str) -> str:
            return (f"corrupt handover state {path}: bad {label} "
                    f"record ({what}); refusing to guess whether a "
                    "handover is in flight -- inspect/fix manually")
        if not isinstance(record, dict) \
                or record.get("from_id") not in self.service_ids \
                or record.get("to_id") not in self.service_ids \
                or record.get("from_id") == record.get("to_id") \
                or record.get("phase") not in HANDOVER_PHASES \
                + ("FAILED",):
            return bad("from_id/to_id/phase")
        if label == "last" and record["phase"] not in HANDOVER_TERMINAL:
            return bad("last record is not terminal")
        if label == "active" \
                and record["phase"] not in HANDOVER_TERMINAL \
                and (record.get("entry_rolled_back")
                     or record.get("entry_rollback_resolved_to")
                     is not None):
            # A rollback resolution can only be booked on the
            # terminal record, after the force ready:true push
            # lands.  Pre-setting it on a non-terminal active
            # record would erase that record's own switch
            # ambiguity (and any obligation it later overwrites)
            # before any resolution push ever happened.
            return bad("non-terminal active record must not preset "
                       "entry_rolled_back/"
                       "entry_rollback_resolved_to")
        if not self._valid_epoch(record.get("created_at")):
            return bad("created_at must be a finite non-negative number")
        for field in self._HANDOVER_TIME_FIELDS:
            value = record.get(field)
            if value is not None and not self._valid_epoch(value):
                return bad(f"{field} must be a finite non-negative "
                           "number or null")
        shift = record.get("shift_index")
        if shift is not None and (isinstance(shift, bool)
                                  or not isinstance(shift, int)):
            return bad("shift_index must be an integer")
        flaps = record.get("candidate_not_ready_flaps")
        if flaps is not None and (isinstance(flaps, bool)
                                  or not isinstance(flaps, int)
                                  or not 0 <= flaps <= 1000):
            return bad("candidate_not_ready_flaps must be an "
                       "integer in [0, 1000]")
        anchor = record.get("last_confirmed_healthy_id")
        if anchor is not None and anchor not in self.service_ids:
            return bad("last_confirmed_healthy_id must be a "
                       "service machine or null")
        for field in self._HANDOVER_BOOL_FIELDS:
            if field in record and not isinstance(record[field], bool):
                return bad(f"{field} must be true/false")
        for field in ("id", "provider_type", "error", "suspend_warning"):
            if field in record and record[field] is not None \
                    and not isinstance(record[field], str):
                return bad(f"{field} must be a string")
        inherited = record.get("entry_rollback_inherited_from")
        if inherited is not None:
            if not isinstance(inherited, dict) \
                    or inherited.get("from_id") not in self.service_ids \
                    or inherited.get("to_id") not in self.service_ids \
                    or inherited.get("from_id") == inherited.get("to_id"):
                return bad("entry_rollback_inherited_from from_id/to_id")
            if inherited.get("id") is not None \
                    and not isinstance(inherited.get("id"), str):
                return bad("entry_rollback_inherited_from.id must be "
                           "a string")
            parties = inherited.get("parties")
            if parties is not None and (
                    not isinstance(parties, list) or not parties
                    or not all(m in self.service_ids for m in parties)):
                return bad("entry_rollback_inherited_from.parties must "
                           "be a non-empty list of service machines")
        resolved_to = record.get("entry_rollback_resolved_to")
        if resolved_to is not None and (
                # isinstance first: an unhashable junk value (dict/
                # list) must be this clean error, not a TypeError
                # from the set membership test.
                not isinstance(resolved_to, str)
                or resolved_to not in self._rollback_parties(record)
                or record.get("entry_rolled_back") is not True):
            return bad("entry_rollback_resolved_to must name a party "
                       "of a booked entry rollback")
        if record["phase"] in HANDOVER_TERMINAL \
                and self._entry_rollback_required(record) \
                and not self._valid_epoch(record.get("finished_at")):
            # A terminal record carrying an UNRESOLVED entry
            # rollback (own FAILED switch, an inherited-only
            # FAILED, or a COMPLETE that inherited one -- in the
            # active slot awaiting promotion or in ``last``) is
            # restored after a restart by derivation, which keys
            # on finished_at: without a valid one the obligation
            # would be silently dropped and entry could keep
            # pointing at a party nobody force-pushes or protects
            # any more.  Fail-Closed instead of guessing a finish
            # time from created/updated stamps.  Legacy records
            # stay compatible where nothing is owed: a plain
            # COMPLETE, a pre-switch FAILED, or an already-booked
            # resolution without finished_at still loads (no
            # derivation is needed), as does a non-terminal
            # in-flight record, which legitimately has none yet.
            # Records this code writes always carry finished_at
            # (see _handover_fail / _handover_complete).
            return bad("terminal record with an unresolved entry "
                       "rollback must carry a valid finished_at")
        channels = record.get("entry_channels")
        if channels is not None and (
                not isinstance(channels, dict)
                or not all(isinstance(k, str)
                           and isinstance(v, bool)
                           for k, v in channels.items())):
            return bad("entry_channels must map channel -> true/false")
        failed_tos = record.get("entry_failed_tos")
        if failed_tos is not None and (
                not isinstance(failed_tos, list)
                or not all(isinstance(m, str) for m in failed_tos)):
            return bad("entry_failed_tos must be a list of machine ids")
        # entry_destinations is channel -> destination hash, both
        # strings (see _entry_destination_hashes); it is compared
        # against the current destinations at drain/verify time
        # and re-persisted with the record, so a non-string value
        # (nested junk included) is corrupt, never retained.
        destinations = record.get("entry_destinations")
        if destinations is not None and (
                not isinstance(destinations, dict)
                or not all(isinstance(k, str)
                           and isinstance(v, str)
                           for k, v in destinations.items())):
            return bad("entry_destinations must map channel -> "
                       "destination hash string")
        # ``history: null`` (or absent) is accepted here and
        # normalised to [] on load (see _normalize_handover_record):
        # history is audit-only, so a null must neither Fail-Close
        # a healthy handover nor crash-loop every transition at
        # ``setdefault("history", []).append(...)`` on the None.
        # Any other non-list history is corrupt and rejected.
        history = record.get("history")
        if history is not None:
            if not isinstance(history, list) or not all(
                    isinstance(h, dict) for h in history):
                return bad("history must be a list of objects")
            for entry in history:
                if entry.get("at") is not None \
                        and not self._valid_epoch(entry["at"]):
                    return bad("history[].at must be a finite "
                               "non-negative number")
                for field in ("phase", "note"):
                    if field in entry and entry[field] is not None \
                            and not isinstance(entry[field], str):
                        return bad(f"history[].{field} must be a string")
        # cover_after is adopted as the serving cover by terminal
        # derivation, so it is validated with exactly the serving
        # cover schema (see _cover_field_error): a prewarm cover
        # without an integer shift_index would KeyError/miscompare
        # on every tick, ``reason`` is logged and persisted with
        # the cover, and ``since`` must be a finite epoch or null
        # (never a float() crash in derivation).  Missing
        # reason/rotation_duty/since load as null and an emergency
        # cover's missing shift_index is filled from the record on
        # load (see _normalize_handover_record), so the derived
        # cover always carries every known field.
        cover_after = record.get("cover_after")
        if cover_after is not None:
            cover_error = self._cover_field_error(cover_after)
            if cover_error is not None:
                return bad(f"cover_after.{cover_error}")
        return None

    def _clamp_handover_record(self, record: Optional[dict],
                               now: float) -> bool:
        """Clamp future event timestamps to ``now`` in place;
        True when anything changed.  Deadlines/drain then run
        from the clamp: a WAIT_PROVIDER resume_started_at in the
        future defers at most one ready-timeout from first
        observation, and a DRAIN_OLD verified_at in the future
        drains from now instead of never."""
        if record is None or not _is_finite_number(now) or now < 0:
            return False
        changed = False
        for field in self._HANDOVER_TIME_FIELDS:
            value = record.get(field)
            if self._valid_epoch(value) and float(value) > now:
                record[field] = now
                changed = True
        for entry in record.get("history") or []:
            if isinstance(entry, dict) \
                    and self._valid_epoch(entry.get("at")) \
                    and float(entry["at"]) > now:
                entry["at"] = now
                changed = True
        cover_after = record.get("cover_after")
        if isinstance(cover_after, dict) \
                and self._valid_epoch(cover_after.get("since")) \
                and float(cover_after["since"]) > now:
            cover_after["since"] = now
            changed = True
        if changed:
            log.warning("handover %s -> %s timestamps in the future "
                        "clamped to now (clock skew?)",
                        record.get("from_id"), record.get("to_id"))
        return changed

    @classmethod
    def _normalize_handover_record(
            cls, record: Optional[dict]) -> Optional[dict]:
        """Load normalisation of a VALIDATED record: a fresh dict
        rebuilt from exactly the known schema fields.

        Unknown keys -- at record level, inside ``history``
        entries, inside ``entry_rollback_inherited_from`` and
        inside ``cover_after`` -- are stripped, deeply nested
        junk included: retained junk would crash a later
        transition's deepcopy at moderate nesting depth (the
        decoder accepts far deeper nesting than deepcopy does)
        and would be re-persisted by every commit.  (NaN/Infinity
        never reach here: _loads_strict rejects them anywhere in
        the file.)  ``history: null``/absent becomes ``[]`` so
        every later transition/fail/complete append works instead
        of crash-looping on ``None.append``, and each history
        entry is reduced to {phase, at, note}.  The inherited
        marker is reduced to {id, from_id, to_id, parties}.
        ``cover_after`` goes through the shared cover
        normalisation, with an emergency cover's missing/null
        ``shift_index`` filled from the record's own shift (0
        when that is unusable) so the derived cover stays
        loadable by _load_cover_state instead of being dropped
        and re-derived every reload.  Absent optional fields stay
        absent (only history/cover fields are filled), preserving
        the legacy-record semantics validation relies on."""
        if record is None:
            return None
        normalized = {key: record[key]
                      for key in cls._HANDOVER_RECORD_FIELDS
                      if key in record}
        history = record.get("history")
        normalized["history"] = [
            {key: entry.get(key) for key in ("phase", "at", "note")}
            for entry in history] if isinstance(history, list) else []
        inherited = record.get("entry_rollback_inherited_from")
        if isinstance(inherited, dict):
            marker = {key: inherited[key] for key in
                      ("id", "from_id", "to_id", "parties")
                      if key in inherited}
            if isinstance(marker.get("parties"), list):
                marker["parties"] = list(marker["parties"])
            normalized["entry_rollback_inherited_from"] = marker
        for key in ("entry_channels", "entry_destinations"):
            if isinstance(normalized.get(key), dict):
                normalized[key] = dict(normalized[key])
        if isinstance(normalized.get("entry_failed_tos"), list):
            normalized["entry_failed_tos"] = \
                list(normalized["entry_failed_tos"])
        cover_after = record.get("cover_after")
        if isinstance(cover_after, dict):
            shift = record.get("shift_index")
            normalized["cover_after"] = cls._normalize_cover(
                cover_after,
                fallback_shift=shift if (
                    isinstance(shift, int)
                    and not isinstance(shift, bool)) else 0)
        return normalized

    def _load_handover(self) -> tuple[Optional[dict], Optional[dict],
                                      Optional[str]]:
        path = self._handover_state_path()
        if not path.exists():
            return None, None, None
        try:
            data = _loads_strict(_read_state_text(path))
        except (OSError, ValueError, RecursionError) as exc:
            return None, None, (f"corrupt handover state {path}: {exc}; "
                                "refusing to guess whether a handover "
                                "is in flight -- inspect/fix manually")
        if not isinstance(data, dict):
            return None, None, f"corrupt handover state {path}: not an object"
        active, last = data.get("active"), data.get("last")
        for label, record in (("active", active), ("last", last)):
            if record is None:
                continue
            error = self._handover_record_error(record, label, path)
            if error:
                return None, None, error
        active = self._normalize_handover_record(active)
        last = self._normalize_handover_record(last)
        if active is not None and active["phase"] in HANDOVER_TERMINAL:
            if last is not None \
                    and self._entry_rollback_required(last):
                # Promoting the terminal active record overwrites
                # ``last``: an unresolved rollback on it must be
                # inherited by the promoted record (parties merged,
                # even when the promoted record has an obligation
                # of its own), never silently erased.  When
                # inheritance cannot take effect -- the promoted
                # record already claims a booked resolution, or
                # lacks the finished_at derivation needs to restore
                # the obligation after a restart -- Fail-Closed
                # instead of guessing the ambiguity is resolved.
                if active.get("entry_rolled_back") \
                        or not self._valid_epoch(
                            active.get("finished_at")):
                    return None, None, (
                        f"corrupt handover state {path}: terminal "
                        "active record would overwrite an unresolved "
                        "entry rollback on last, but already claims "
                        "entry_rolled_back or lacks finished_at, so "
                        "the obligation can neither be inherited nor "
                        "derived -- inspect/fix manually")
                promoted = copy.deepcopy(active)
                self._inherit_entry_rollback(
                    promoted, old=last, merge_even_if_own=True)
                last = promoted
            else:
                last = active
            active = None
        if active is not None and not self.handover_enabled:
            # A remaining active record is non-terminal (terminal
            # ones were promoted to ``last`` above, and legacy
            # mode still honours their rollback derivation).  With
            # handover disabled/absent there is no state machine
            # to advance it: executing the legacy keeper plan over
            # an in-flight handover could suspend the machine
            # entry still points at, wake a resting candidate, or
            # flip serving away from the verified takeover.  This
            # is a corrupt-state-class error, so every execute
            # construction and per-tick reload Fail-Closes on it
            # (including the save-failure recovery reload, which
            # keys on the "corrupt handover state" prefix) and
            # shadow only warns and reports its read-only plan.
            return None, None, (
                f"corrupt handover state {path}: non-terminal "
                f"active handover {active.get('from_id')} -> "
                f"{active.get('to_id')} (phase "
                f"{active.get('phase')}) present while handover "
                "is disabled/legacy; refusing to execute the "
                "legacy plan over an in-flight handover -- enable "
                "handover.enabled or inspect/fix manually")
        return active, last, None

    def _check_write_fence(self) -> None:
        """Re-verify the fence immediately before a write.  Only
        armed during an executing tick (``_active_token``)."""
        if self._active_token is not None and not self._fence_still_ours(
                self._active_token):
            raise _FenceLost(
                f"fence token {self._active_token} lost mid-tick")

    def _commit_handover(self, active: Optional[dict],
                         last: Optional[dict]) -> None:
        """Disk-first handover commit: the file is written before
        memory moves, so a save failure leaves both at the old
        phase (never a torn memory/disk pair, and a FAILED save
        failure never points serving at the unready new machine).
        Terminal records carry everything needed to derive their
        side effects (cover / exclusion / entry rollback), so the
        terminal commit and its side effects are crash-atomic:
        a crash after this write is healed by derivation on the
        next load/reload."""
        self._check_write_fence()
        _atomic_write_json(self._handover_state_path(),
                           {"active": active, "last": last})
        self._handover_active, self._handover_last = active, last

    @staticmethod
    def _inherited_rollback(record: Any) -> Optional[dict]:
        """Well-formed ``entry_rollback_inherited_from`` or None.

        The field is the explicit obligation a terminal record
        inherited from the ``last`` record it overwrote: the
        source record's id/from/to plus every party whose actual
        serving can resolve it (accumulated across a chain of
        alternative handovers).  It deliberately carries NO
        ``verified_at`` / ``entry_channels``: those were the old
        switch's evidence, and copying them onto the new record
        would fake a verified takeover by its candidate and
        credit its drain clock with the old switch."""
        if not isinstance(record, dict):
            return None
        inherited = record.get("entry_rollback_inherited_from")
        if not isinstance(inherited, dict):
            return None
        from_id, to_id = inherited.get("from_id"), inherited.get("to_id")
        if not (isinstance(from_id, str) and isinstance(to_id, str)
                and from_id != to_id):
            return None
        parties = inherited.get("parties")
        if parties is not None and (
                not isinstance(parties, list) or not parties
                or not all(isinstance(m, str) for m in parties)):
            return None
        return inherited

    @classmethod
    def _rollback_parties(cls, record: Any) -> set:
        """Machines whose actual serving can resolve this record's
        entry rollback: its own from/to, the last-confirmed-
        healthy anchor recorded at creation, plus any inherited
        obligation's parties.  The anchor matters when serving
        at creation was inferred (cover/evidence) rather than
        the nominal from: rollback protection/resolution must
        recognise the machine that was actually healthy, not
        only the two named parties."""
        if not isinstance(record, dict):
            return set()
        parties = {m for m in (record.get("from_id"),
                               record.get("to_id"),
                               record.get("last_confirmed_healthy_id"))
                   if isinstance(m, str)}
        inherited = cls._inherited_rollback(record)
        if inherited is not None:
            parties.update((inherited["from_id"], inherited["to_id"]))
            parties.update(inherited.get("parties") or [])
        return parties

    @staticmethod
    def _own_entry_rollback_required(record: dict) -> bool:
        """This record's OWN switch may have landed at the entry
        layer and is unresolved.  A COMPLETE record's own switch
        verified (that is how it completed), so it never requires
        a rollback of its own -- only an inherited one can."""
        return bool(record.get("phase") != "COMPLETE"
                    and (record.get("entry_switched")
                         or record.get("switch_started_at"))
                    and not record.get("entry_rolled_back"))

    @classmethod
    def _entry_rollback_required(cls, record: dict) -> bool:
        """Entry may point at a handover candidate and the
        ambiguity must be resolved by a force ready:true push of
        the actual serving machine.  ``switch_started_at`` is
        persisted BEFORE the entry push, so it covers the crash
        window where the push landed at the entry layer but the
        keeper died before recording ``entry_switched`` /
        ``entry_channels`` -- keying rollback on entry_switched
        alone would leave entry pointing at a dead candidate
        forever.  A switch that was attempted but never landed
        rolls back harmlessly: the force push is idempotent.
        An inherited obligation (see _inherited_rollback) counts
        exactly like an own one, on a FAILED or a COMPLETE
        record alike, until ``entry_rolled_back`` books its
        resolution."""
        if not isinstance(record, dict) \
                or record.get("entry_rolled_back"):
            return False
        return bool(cls._own_entry_rollback_required(record)
                    or cls._inherited_rollback(record) is not None)

    def _inherit_entry_rollback(
            self, updated: dict, old: Optional[dict] = None, *,
            merge_even_if_own: bool = False) -> bool:
        """Carry an unresolved rollback obligation across the
        terminal overwrite of ``last``, in ``updated`` (not yet
        committed, so the inheritance is crash-atomic with the
        terminal record and survives restart via derivation).

        Only when the old record's rollback is still unresolved.
        An own switch obligation on the new record does NOT make
        the marker redundant: the same force push resolves both
        ambiguities, but the parties differ -- an alternative
        a->c failing after its own switch started names only
        {a, c}, while entry may still point at the old a->b
        candidate b, which must stay a rollback party (pending
        for serving=b, protected from retire-suspend while
        another party serves).  The FAILED terminal path and
        the ``_load_handover`` promotion path therefore pass
        ``merge_even_if_own`` to merge the parties even then; a
        COMPLETE record never carries an own obligation (its
        switch verified), so it inherits without the flag.  An
        obligation ``updated`` already carries as an inherited
        marker is merged, never
        overwritten, so no party from either chain is lost.
        Equal ids never skip inheritance: a same-second retry
        (same shift/from/to, ``int(now)`` id) reuses the old
        record's id, and skipping on id equality would erase
        the old obligation exactly when the retry fails
        pre-switch.  Without this, an alternative handover that
        fails (or completes) before its own switch would
        silently erase the old obligation -- entry could keep
        pointing at the old candidate while dedup bookkeeping
        claims the serving machine, and no later tick would
        ever force-push to resolve it.  Only the obligation and
        its parties are inherited, never the old
        ``verified_at`` / ``entry_channels``.  Returns whether
        ``updated`` now requires a rollback."""
        if old is None:
            old = self._handover_last
        if isinstance(old, dict) \
                and old.get("phase") in HANDOVER_TERMINAL \
                and self._entry_rollback_required(old) \
                and not updated.get("entry_rolled_back") \
                and (merge_even_if_own
                     or not self._own_entry_rollback_required(
                         updated)):
            parties = self._rollback_parties(old) \
                | self._rollback_parties(updated)
            inherited: dict[str, Any] = {
                "from_id": old.get("from_id"),
                "to_id": old.get("to_id"),
                "parties": [m for m in self.service_ids
                            if m in parties],
            }
            if isinstance(old.get("id"), str):
                inherited = {"id": old["id"], **inherited}
            updated["entry_rollback_inherited_from"] = inherited
            log.warning(
                "handover %s -> %s inherits unresolved entry "
                "rollback from %s -> %s; force ready:true push of "
                "the actual serving machine still owed",
                updated.get("from_id"), updated.get("to_id"),
                old.get("from_id"), old.get("to_id"))
        return self._entry_rollback_required(updated)

    def _rollback_pending_for_serving(self, serving_id: str) -> bool:
        """A terminal entry rollback is still unresolved AND the
        actual serving machine is one of its parties.

        Serving may be the outgoing (from) machine -- the usual
        protected-old case -- or the incoming (to) machine, when
        the entry switch verified and the failure came later
        (drain/suspend) or the old machine died: the switch
        ambiguity (did the candidate push land?) is unresolved
        either way, so either serving machine must be force-pushed
        ready:true to resolve it.  An inherited obligation widens
        the parties to the overwritten record's from/to (serving
        may be the old to machine even when the alternative
        record names other machines), and it stays pending on a
        COMPLETE record that inherited it -- while a plain
        COMPLETE (own switch verified, nothing inherited) is
        never a rollback target, however stale the in-memory
        flag.  A serving machine that is no party at all is not
        this record's rollback target (a superseded record must
        not roll entry back to a resting machine)."""
        last = self._handover_last or {}
        return bool(self._entry_rollback_needed
                    and last.get("phase") in HANDOVER_TERMINAL
                    and self._entry_rollback_required(last)
                    and serving_id in self._rollback_parties(last))

    def _rollback_protected_old_ids(
            self, serving_id: str) -> set:
        """Machines that must not be retire-suspended while the
        entry rollback for ``serving_id`` is unresolved: entry
        may still point at any of them, whatever dedup
        bookkeeping claims.  That is EVERY rollback party except
        the actual serving machine -- this record's from/to plus
        every inherited party (an old candidate entry may point
        at is neither record's from machine in a chain, so
        protecting only the from machines would let it be
        suspended, by plan or by pending-intent replay, while
        entry still points at it).  Empty once resolved / not a
        party serving."""
        if not self._rollback_pending_for_serving(serving_id):
            return set()
        return {m for m in self._rollback_parties(
                    self._handover_last or {})
                if m in self.service_ids and m != serving_id}

    def _rollback_protected_old_id(
            self, serving_id: str) -> Optional[str]:
        """This record's protected old (from) machine, or None;
        see _rollback_protected_old_ids for the full set."""
        from_id = (self._handover_last or {}).get("from_id")
        return from_id if from_id in self._rollback_protected_old_ids(
            serving_id) else None

    def _commit_entry_rolled_back(
            self, resolved_to: str,
            now: Optional[float] = None) -> Optional[dict]:
        """Book ``entry_rolled_back`` on the terminal record and
        clear the in-memory flag, disk-first.  Callers must only
        call this once the rollback push actually resolved the
        ambiguity: every channel succeeded with ``ready: true``,
        or no entry channel is configured at all.  A ready:false
        or legacy ready-absent landing is merely pending at the
        entry layer and must never be booked here.

        ``resolved_to`` records WHICH party the resolution
        confirmed as actual serving -- the old (from) machine the
        entry was rolled back to, or the new (to) machine whose
        takeover the force push confirmed.  The distinction is
        load-bearing: without it, booking a to-confirmation as a
        plain rollback would flip FAILED protection back to the
        old machine and serving away from the machine just
        confirmed.  ``resolved_to`` may name any rollback party:
        this record's from/to, or an inherited obligation's
        from/to when the actual serving machine is one of those
        (e.g. the old to machine serving past an alternative
        record that names other machines).  A plain COMPLETE
        record (nothing inherited, own switch verified) has no
        rollback to book.  Returns the committed record, or
        None (flag retained for retry) when the fence was lost
        recording it or the target is no party."""
        last = self._handover_last or {}
        if last.get("phase") not in HANDOVER_TERMINAL \
                or not self._entry_rollback_required(last) \
                or resolved_to not in self._rollback_parties(last):
            return None
        rolled = copy.deepcopy(last)
        rolled["entry_rolled_back"] = True
        rolled["entry_rollback_resolved_to"] = resolved_to
        if self._valid_epoch(now):
            rolled["entry_rollback_resolved_at"] = float(now)
        try:
            self._commit_handover(self._handover_active, rolled)
        except _FenceLost:
            log.error("fence lost recording entry rollback")
            return None
        self._entry_rollback_needed = False
        return rolled

    def _derive_terminal_side_effects(self, *, persist: bool) -> None:
        """Reconstruct cover / exclusion / entry-rollback from the
        terminal handover record.  Covers the crash window between
        the terminal commit and its side-effect saves, and lost
        serving-state / node-health files.  Idempotent; tombstones
        (cover_cleared_at / node cleared_at) stop it resurrecting
        state that was legitimately cleared afterwards."""
        last = self._handover_last or {}
        phase = last.get("phase")
        finished = last.get("finished_at")
        if phase not in HANDOVER_TERMINAL \
                or not self._valid_epoch(finished):
            self._entry_rollback_needed = False
            return
        finished = float(finished)
        # FAILED own/inherited rollback, or a COMPLETE record
        # carrying an inherited one (its own verified switch
        # alone never requires a rollback): derivation restores
        # the obligation after a restart/crash exactly as the
        # terminal commit recorded it.
        self._entry_rollback_needed = \
            self._entry_rollback_required(last)
        # Cover derivation (COMPLETE).
        if phase == "COMPLETE":
            if "cover_after" in last:
                derived = last.get("cover_after")
            else:  # legacy record: derive from to/shift/finished
                # A null/unusable record shift_index must not leak
                # into the derived prewarm cover (serving
                # resolution compares it against the slot shift
                # and _load_cover_state requires an integer).
                shift = last.get("shift_index")
                derived = {"machine_id": last["to_id"], "kind": "prewarm",
                           "reason": "handover_complete",
                           "rotation_duty": last.get("from_id"),
                           "shift_index": shift if (
                               isinstance(shift, int)
                               and not isinstance(shift, bool)) else 0,
                           "since": finished}
            cover = self._cover
            cover_since = cover.get("since") if cover else None
            adopt = False
            if derived is None:
                adopt = cover is not None \
                    and isinstance(cover_since, (int, float)) \
                    and cover_since <= finished \
                    and self._cover_cleared_at < finished
            elif cover != derived and (
                    (cover is None and self._cover_cleared_at < finished)
                    or (isinstance(cover_since, (int, float))
                        and cover_since < finished)):
                adopt = True
            if adopt:
                if persist:
                    self._cover_dirty = not self._commit_cover(
                        derived, finished)
                if self._cover != derived:
                    # Derived from the on-disk terminal record:
                    # memory follows disk truth even if the
                    # redundant cover copy could not be saved.
                    self._cover = derived
                    self._cover_dirty = True
        # Exclusion / clear derivation (node health).
        updated = copy.deepcopy(self._node_health)
        changed = False
        if phase == "FAILED" and last.get("node_fault"):
            mid = last["to_id"]
            until = finished + self.handover_fault_exclude_minutes * 60.0
            health = updated.setdefault(mid, {})
            if (float(health["cleared_at"]) if self._valid_epoch(
                        health.get("cleared_at")) else 0.0) <= finished \
                    and (float(health["excluded_until"]) if self._valid_epoch(
                        health.get("excluded_until")) else 0.0) < until:
                health["excluded_until"] = until
                health["last_failure_at"] = max(
                    (float(health["last_failure_at"]) if self._valid_epoch(
                        health.get("last_failure_at")) else 0.0), finished)
                health.setdefault("last_error", last.get("error", ""))
                changed = True
        if phase == "COMPLETE":
            health = updated.get(last["to_id"]) or {}
            if health.get("excluded_until") \
                    and (float(health["last_failure_at"]) if self._valid_epoch(
                        health.get("last_failure_at")) else 0.0) < finished \
                    and (float(health["cleared_at"]) if self._valid_epoch(
                        health.get("cleared_at")) else 0.0) < finished:
                health["excluded_until"] = 0
                health["failures"] = 0
                health["cleared_at"] = finished
                changed = True
        if changed:
            if persist:
                self._commit_node_health(updated)
            if self._node_health != updated:
                self._node_health = updated  # disk-derived, as above

    def _reload_persisted_state(
            self, now: Optional[float] = None) -> None:
        """Reload every persisted record inside the tick lock,
        after acquiring the fence: a concurrent/previous keeper's
        handover, cover, node-health, entry, startup and
        running-since state must never be acted on from a stale
        in-memory snapshot.

        ``now`` is the tick's authoritative time: future handover /
        node-health / entry-state / serving tombstone timestamps
        are clamped to it here (in
        memory for shadow / fenced-out ticks, persisted by an
        executing fence-holding tick before any decision uses
        them), so deadlines and drain run from the clamp.  A
        failed clamp persist keeps the clamped memory for this
        tick and retries next tick -- the on-disk future value is
        re-clamped to that tick's now, so drain/deadline progress
        is never credited from an unpersisted clamp."""
        persist = bool(self.execute_enabled
                       and self._active_token is not None
                       and self._fence_still_ours(self._active_token))
        active, last, error = self._load_handover()
        if error:
            # Every execute mode Fail-Closes (legacy included:
            # it still honours rollback protection from this
            # record, and a non-terminal active handover under
            # disabled/legacy handover must never be planned
            # over); shadow only warns and keeps its in-memory
            # snapshot for the read-only plan.
            if self.execute_enabled:
                raise ValueError(error)
            log.warning("%s (shadow: keeping in-memory state)", error)
            active, last = self._handover_active, self._handover_last
        clamped = False
        if now is not None:
            clamped_active = self._clamp_handover_record(active, now)
            clamped_last = self._clamp_handover_record(last, now)
            clamped = clamped_active or clamped_last
        self._handover_active, self._handover_last = active, last
        if clamped and persist and not error:
            try:
                self._commit_handover(active, last)
            except (OSError, _FenceLost) as exc:
                log.warning("clamped handover persist failed (%s); "
                            "retrying next tick", exc)
                self._handover_active, self._handover_last = active, last
        self._cover, self._cover_cleared_at = self._load_cover_state()
        self._cover_dirty = False
        if now is not None:
            self._clamp_cover_cleared_at(now, persist=persist)
        node_health, nerror = self._load_node_health()
        if nerror:
            if self.execute_enabled and self.handover_enabled:
                raise ValueError(nerror)
            log.warning("%s (shadow: keeping in-memory state)", nerror)
        else:
            self._node_health = node_health
            if now is not None \
                    and self._clamp_node_health(now) and persist:
                clamped_health = copy.deepcopy(self._node_health)
                if not self._commit_node_health(clamped_health):
                    # Keep clamped memory; next tick re-clamps the
                    # on-disk future values and retries the save.
                    self._node_health = clamped_health
        self._startup_samples = self._load_startup_samples()
        self._entry_done = self._load_entry_done()
        if now is not None:
            # Before _load_entry_at: the seed is derived from the
            # clamped bookkeeping (a far-future payload_at seed is
            # handled earlier, at tick start, by the fence-bump
            # recovery -- see _recover_future_entry_at_floor).
            self._clamp_entry_state(now, persist=persist)
        entry_at, entry_at_error = self._load_entry_at()
        # The at floor never moves backwards in this process, even
        # if the file was restored to an older copy mid-run.
        self._entry_last_at = max(self._entry_last_at, entry_at)
        self._entry_at_error = entry_at_error
        (running_since, not_ready_since, last_suspend_at,
         ready_since, flap_since, flaps,
         duty_error) = self._load_duty_state()
        if duty_error:
            # Corrupted mid-run (or restored corrupt): execute
            # Fail-Closes rather than re-stamping running_since
            # from now and overwriting the file; shadow keeps
            # its in-memory snapshot for the read-only plan and
            # the commit guard keeps the file untouched.
            self._duty_state_error = duty_error
            if self.execute_enabled:
                raise ValueError(duty_error)
            log.warning("%s (shadow: keeping in-memory state)",
                        duty_error)
        else:
            self._duty_state_error = None
            (self._running_since, self._not_ready_since,
             self._last_suspend_at, self._ready_since,
             self._not_ready_flap_since,
             self._not_ready_flaps) = (
                running_since, not_ready_since, last_suspend_at,
                ready_since, flap_since, flaps)
        self._derive_terminal_side_effects(persist=persist)

    def _load_startup_samples(self) -> dict[str, list[float]]:
        try:
            data = _loads_strict(_read_state_text(self._startup_stats_path()))
            raw = data.get("samples") if isinstance(data, dict) else None
            if isinstance(raw, dict):
                # Same (0, 7200] bound _record_startup_sample
                # enforces: a hand-edited/restored file must not
                # inject a 1e308 "sample" the recorder itself
                # would never write.
                return {str(k): [float(v) for v in vals
                                 if _is_finite_number(v)
                                 and 0 < v <= 7200][
                                     -_STARTUP_SAMPLES_KEPT:]
                        for k, vals in raw.items()
                        if isinstance(vals, list)}
        except (OSError, ValueError, RecursionError):
            pass
        return {}

    def _record_startup_sample(self, machine_id: str, seconds: float) -> None:
        if not (_is_finite_number(seconds) and 0 < seconds <= 7200):
            return
        updated = {k: list(v) for k, v in self._startup_samples.items()}
        samples = updated.setdefault(machine_id, [])
        samples.append(float(seconds))
        del samples[:-_STARTUP_SAMPLES_KEPT]
        try:
            _atomic_write_json(self._startup_stats_path(),
                               {"samples": updated})
        except OSError as exc:
            log.warning("startup-stats persist failed: %s", exc)
            return  # disk-first: memory rolls back with the save
        self._startup_samples = updated

    def dynamic_prewarm_minutes(self, machine_id: str) -> float:
        """Prewarm window for waking ``machine_id``: the configured
        floor, widened by its observed startup time (resume ->
        app-ready, p95 + margin) so a slow cloud is woken early
        enough to be READY by handover, capped at half the effective
        duty so prewarm never swallows the shift."""
        samples = sorted(self._startup_samples.get(machine_id) or [])
        if not samples:
            return self.prewarm_minutes
        # Interpolated p95 (linear, rank 0.95*(n-1)): the old
        # nearest-rank index ceil(0.95n)-1 is the MAXIMUM for
        # n<=20, so one outlier startup (kept for 20 handovers)
        # pinned prewarm at the eff/2 cap long after the cloud
        # recovered.  Interpolation keeps a single sample exact
        # (n=1: p95 is the sample) while one outlier among many
        # only widens the window proportionally.
        rank = 0.95 * (len(samples) - 1)
        low = int(rank)
        high = min(low + 1, len(samples) - 1)
        p95 = samples[low] + (samples[high] - samples[low]) \
            * (rank - low)
        widened = (p95 + self.startup_margin_seconds) / 60.0
        return max(self.prewarm_minutes, min(widened, self.eff / 2.0))

    def _load_node_health(self) -> tuple[dict[str, dict],
                                         Optional[str]]:
        """Validated node-health, or ({}, corrupt-error).

        Numeric fields are checked at load exactly like handover
        timestamps: a string/NaN/inf excluded_until must not be
        silently ignored (exclusion lost), exclude forever, or
        crash derivation/marking at a float()/int() every tick.
        Each node record is rebuilt from exactly the known fields,
        so unknown keys (deeply nested junk included) are stripped
        instead of crashing a later deepcopy/commit; NaN/Infinity
        anywhere in the file are rejected by _loads_strict before
        that.  The caller Fail-Closes in execute+handover mode and
        keeps in-memory state in shadow, mirroring handover
        records."""
        path = self._node_health_path()
        if not path.exists():
            return {}, None
        try:
            data = _loads_strict(_read_state_text(path))
        except (OSError, ValueError, RecursionError) as exc:
            return {}, (f"corrupt node-health state {path}: {exc}; "
                        "refusing to guess fault exclusions -- "
                        "inspect/fix manually")
        raw = data.get("nodes") if isinstance(data, dict) else None
        if not isinstance(raw, dict):
            return {}, (f"corrupt node-health state {path}: expected "
                        '{"nodes": {...}}; refusing to guess fault '
                        "exclusions -- inspect/fix manually")
        nodes: dict[str, dict] = {}
        for mid, health in raw.items():
            if not isinstance(health, dict):
                return {}, (f"corrupt node-health state {path}: node "
                            f"{mid!r} is not an object; refusing to "
                            "guess fault exclusions")
            health = {key: health[key] for key in (
                "excluded_until", "last_failure_at", "cleared_at",
                "failures", "last_error") if key in health}
            for field in ("excluded_until", "last_failure_at",
                          "cleared_at"):
                value = health.get(field)
                if value is None:
                    if field in health:
                        health[field] = 0
                elif not self._valid_epoch(value):
                    return {}, (f"corrupt node-health state {path}: "
                                f"node {mid!r} {field} must be a "
                                "finite non-negative number; refusing "
                                "to guess fault exclusions")
            failures = health.get("failures")
            if failures is not None and (
                    isinstance(failures, bool)
                    or not isinstance(failures, int) or failures < 0):
                return {}, (f"corrupt node-health state {path}: node "
                            f"{mid!r} failures must be a non-negative "
                            "integer; refusing to guess fault "
                            "exclusions")
            if health.get("last_error") is not None \
                    and not isinstance(health["last_error"], str):
                return {}, (f"corrupt node-health state {path}: node "
                            f"{mid!r} last_error must be a string")
            nodes[str(mid)] = health
        return nodes, None

    def _clamp_node_health(self, now: float) -> bool:
        """Clamp future node-health times in memory; True if any
        changed (caller persists).  last_failure_at/cleared_at are
        past events, clamped to ``now`` like handover timestamps.
        excluded_until is legitimately in the future, so it is
        bounded to one fault-exclusion window from first
        observation instead: a clock step backwards (or a restored
        far-future value) cannot exclude a node indefinitely, and
        a normal exclusion is untouched."""
        if not _is_finite_number(now) or now < 0:
            return False
        bound = now + self.handover_fault_exclude_minutes * 60.0
        changed = False
        for mid, health in self._node_health.items():
            for field in ("last_failure_at", "cleared_at"):
                value = health.get(field)
                if self._valid_epoch(value) and float(value) > now:
                    health[field] = now
                    changed = True
            until = health.get("excluded_until")
            if self._valid_epoch(until) and float(until) > bound:
                health["excluded_until"] = bound
                changed = True
                log.warning("node %s excluded_until in the far "
                            "future clamped to one exclusion window "
                            "from now (clock skew?)", mid)
        return changed

    def _commit_node_health(self, updated: dict[str, dict]) -> bool:
        try:
            _atomic_write_json(self._node_health_path(),
                               {"nodes": updated})
        except OSError as exc:
            log.warning("node-health persist failed: %s", exc)
            return False
        self._node_health = updated
        return True

    def excluded_nodes(self, now: float) -> dict[str, float]:
        """{machine_id: excluded_until} for fault-exited nodes,
        including the exclusion derived from a terminal FAILED
        record whose node-health save never landed."""
        out = {}
        for mid, health in self._node_health.items():
            until = health.get("excluded_until")
            if mid in self.service_ids \
                    and self._valid_epoch(until) and until > now:
                out[mid] = float(until)
        last = self._handover_last or {}
        if last.get("phase") == "FAILED" and last.get("node_fault") \
                and self._valid_epoch(last.get("finished_at")):
            mid = last["to_id"]
            health = self._node_health.get(mid) or {}
            if (float(health["cleared_at"]) if self._valid_epoch(
                        health.get("cleared_at")) else 0.0) \
                    <= float(last["finished_at"]):
                until = float(last["finished_at"]) \
                    + self.handover_fault_exclude_minutes * 60.0
                if until > now:
                    out[mid] = max(out.get(mid, 0.0), until)
        return out

    def _mark_node_fault(self, machine_id: str, now: float,
                         reason: str) -> bool:
        updated = copy.deepcopy(self._node_health)
        health = updated.setdefault(machine_id, {})
        health["failures"] = int(health.get("failures") or 0) + 1
        health["last_failure_at"] = now
        health["last_error"] = reason
        health["excluded_until"] = \
            now + self.handover_fault_exclude_minutes * 60.0
        ok = self._commit_node_health(updated)
        log.error("node %s fault-exited from rotation until %.0f: %s%s",
                  machine_id, health["excluded_until"], reason,
                  "" if ok else " (persist failed; terminal record "
                  "derivation still excludes it)")
        return ok

    def _clear_node_fault(self, machine_id: str,
                          now: Optional[float] = None) -> bool:
        health = self._node_health.get(machine_id)
        if not health or not health.get("excluded_until"):
            return True
        updated = copy.deepcopy(self._node_health)
        updated[machine_id]["excluded_until"] = 0
        updated[machine_id]["failures"] = 0
        updated[machine_id]["cleared_at"] = \
            self.clock() if now is None else now
        return self._commit_node_health(updated)

    def _handover_candidate(self, slot: RotationSlot, from_id: str,
                            states: dict, now: float, *,
                            urgent: bool = False,
                            avoid: frozenset = frozenset()
                            ) -> Optional[str]:
        """Next machine after ``from_id`` in rotation order.
        Healthy (not fault-excluded, not avoided) known
        suspended/running nodes first; unknown state is never a
        candidate (no blind wake).  Only when ``urgent`` (serving
        run at cap - PAD - the last-resort candidate's own dynamic
        prewarm, no healthy alternative; see _handover_due) does
        exclusion degrade to a priority and an excluded/avoided
        node become a last-resort candidate instead of a deadlock.
        Waking it only at the PAD line would leave a slow-starting
        candidate no time to be ready before the cap."""
        excluded = self.excluded_nodes(now)
        idx = self.service_ids.index(from_id)
        ordered = [self.service_ids[(idx + step) % len(self.service_ids)]
                   for step in range(1, len(self.service_ids))]
        for mid in ordered:
            if mid not in excluded and mid not in avoid \
                    and states.get(mid) in ("suspended", "running"):
                return mid
        if urgent:
            for mid in ordered:
                if states.get(mid) in ("suspended", "running"):
                    return mid
        return None

    def _handover_due(self, slot: RotationSlot, serving_id: str,
                      states: dict, now: float) -> Optional[str]:
        """Candidate to hand over to now, or None.

        Due is constrained by the serving machine's CONTINUOUS RUN
        (running-since vs its own run cap minus PAD minus the
        candidate's dynamic prewarm), not merely by the rotation
        clock: a cover that started early, or a machine serving
        past a skipped fault node, hands over when its run says
        so instead of defaulting to a full extra rotation.  The
        rotation prewarm window and missed-window / FAILED-
        alternative cases are due as before.  An excluded/avoided
        last-resort candidate is due at that same run threshold
        (cap - PAD - its dynamic prewarm), so a slow starter is
        woken early enough to be ready, not at the PAD line."""
        self._ensure_probe_context(slot, serving_id)
        if states.get(serving_id) != "running":
            return None
        run = self._run_minutes_map(states, now).get(serving_id)
        cap = self._machine_run_cap(serving_id)
        last = self._handover_last or {}
        protected = self._failed_protection(states, serving_id)
        avoid = frozenset()
        if last.get("phase") == "FAILED" \
                and last.get("from_id") == serving_id \
                and last.get("shift_index") == slot.shift_index:
            # Entry failures this shift (carried across alternative
            # attempts): prefer a fresh alternative over looping
            # the same switch(es); retry only last-resort urgent
            # or next shift.
            failed_tos = {last["to_id"]} if not last.get("node_fault") \
                else set()
            failed_tos.update(
                m for m in last.get("entry_failed_tos") or []
                if m in self.service_ids)
            avoid = frozenset(failed_tos)
        candidate = self._handover_candidate(
            slot, serving_id, states, now, urgent=False, avoid=avoid)
        if candidate is None:
            # No healthy candidate: the last-resort (excluded and/or
            # avoided) candidate becomes urgent at the same due
            # threshold a healthy one would -- cap - PAD - ITS
            # dynamic prewarm -- not only at the PAD line, by when
            # a slow starter could no longer be ready in time.
            candidate = self._handover_candidate(
                slot, serving_id, states, now, urgent=True,
                avoid=avoid)
            if candidate is None:
                return None
            needed = 0.0 if self._verified_ready(candidate, states) \
                else self.dynamic_prewarm_minutes(candidate)
            if run is None or run < cap - self.pad_minutes - needed:
                return None
        prewarm_needed = 0.0 if self._verified_ready(candidate, states) \
            else self.dynamic_prewarm_minutes(candidate)
        run_due = run is not None and run >= \
            cap - self.pad_minutes - prewarm_needed
        if protected is not None and candidate != last.get("to_id"):
            return candidate  # alternative relieves the protected old
        if serving_id == slot.duty_id:
            if slot.minutes_until_handover <= prewarm_needed or run_due:
                return candidate
            return None
        # Serving is a cover / previous duty / FAILED outgoing.
        if candidate == slot.duty_id and serving_id == slot.prev_duty_id:
            return candidate  # missed window: rotation already moved
        if candidate == slot.duty_id and self._cover is not None \
                and self._cover.get("machine_id") == serving_id \
                and self._cover.get("shift_index", slot.shift_index) \
                < slot.shift_index:
            return candidate  # cover from an earlier shift, duty back
        if run_due:
            return candidate
        if candidate == slot.next_duty_id \
                and slot.minutes_until_handover <= prewarm_needed:
            return candidate  # prepare the next shift from the cover
        return None

    def _probe_app_ready(self, machine_id: str,
                         states: Optional[dict] = None) -> bool:
        """One app-ready probe, A11-gated and cached per tick.

        Only a probe-relevant machine (serving / duty / prewarm
        next / active candidate / cover, via may_touch) known
        provider-running is ever probed; a gated-out machine
        returns False WITHOUT probing and without caching the
        denial (it may become relevant later in the same tick).
        An actual probe result -- ready or not -- is cached
        until the next write side effect in the tick, so every
        consumer (observe streak, serving resolution, handover,
        entry push) sees the same answer instead of re-probing
        the same machine repeatedly; a write (resume/suspend/
        entry push) invalidates it, so a candidate dying during
        the switch is re-probed at VERIFY, not masked."""
        spec = self.provider_specs[machine_id]
        if not spec.app_ready_required:
            return True
        if machine_id in self._probe_cache:
            return self._probe_cache[machine_id]
        gate_states = states if states is not None \
            else {machine_id: "running"}
        if not self._probe_allowed(machine_id, gate_states):
            return False
        try:
            if self.ready_probe is not None:
                result = bool(self.ready_probe(machine_id))
            else:
                probe = getattr(self.adapter, "probe_app_ready", None)
                result = bool(probe(machine_id)) if callable(probe) \
                    else http_ready_probe(spec)
        except Exception as exc:
            log.info("app-ready probe %s not ready: %s",
                     machine_id, type(exc).__name__)
            result = False
        self._probe_cache[machine_id] = result
        return result

    def _perform(self, machine_id: str, action: str) -> tuple[bool, bool, str]:
        """(api_ok, accepted_async, error) for one write, via the
        registry when present.  API-ok (incl. 202) is acceptance
        only -- never readiness.  The fence is re-checked
        immediately before the platform write; losing it raises
        _FenceLost so no stale suspend/resume is issued."""
        self._check_write_fence()
        try:
            perform = getattr(self.adapter, "perform_action", None)
            if callable(perform):
                try:
                    result = perform(machine_id, action)
                except Exception as exc:
                    return False, False, \
                        f"{type(exc).__name__}: {exc}"[:300]
                return (bool(result.api_ok),
                        bool(result.accepted_async),
                        str(result.error or ""))
            try:
                getattr(self.adapter, action)(machine_id)
                return True, False, ""
            except Exception as exc:
                if "HTTP 202" in str(exc) \
                        or getattr(exc, "status_code", None) == 202:
                    return True, True, ""
                return False, False, f"{type(exc).__name__}: {exc}"[:300]
        finally:
            self._invalidate_probe_cache()

    @staticmethod
    def _append_history(record: dict, entry: dict) -> None:
        """Append a history entry, tolerating a null/absent (or
        otherwise non-list) in-memory history.

        Load normalisation already turns ``history: null`` into
        ``[]`` and validation rejects other non-lists, so this is
        defence in depth for a record that reached a transition
        without going through _load_handover: history is
        audit-only and must never crash-loop a phase change."""
        history = record.get("history")
        if not isinstance(history, list):
            history = []
            record["history"] = history
        history.append(entry)

    def _handover_transition(self, record: dict, phase: str, now: float,
                             note: str = "", **fields) -> dict:
        """Disk-first phase transition on a copy; returns the
        committed record.  A save failure raises with memory and
        disk both still at the old phase."""
        updated = copy.deepcopy(record)
        updated.update(fields)
        updated["phase"] = phase
        updated["updated_at"] = now
        updated["phase_entered_at"] = now
        self._append_history(
            updated, {"phase": phase, "at": now, "note": note})
        self._commit_handover(updated, self._handover_last)
        log.info("handover %s -> %s: %s %s", updated["from_id"],
                 updated["to_id"], phase, note)
        return updated

    def _handover_update(self, record: dict, now: float, **fields) -> dict:
        """Disk-first intent/field update within a phase (persisted
        BEFORE the side effect it guards)."""
        updated = copy.deepcopy(record)
        updated.update(fields)
        updated["updated_at"] = now
        self._commit_handover(updated, self._handover_last)
        return updated

    def _handover_fail(self, record: dict, now: float, reason: str, *,
                       node_fault: bool, slot: Optional[RotationSlot] = None,
                       states: Optional[dict] = None,
                       token: Optional[int] = None) -> dict:
        """Terminal FAILED, committed atomically (active=None,
        last=FAILED with derivation fields) BEFORE side effects.
        The old machine keeps serving and is never suspended by
        this path; entry is rolled back to it when the switch had
        already happened and it is verified ready, and a crash
        before that rollback is healed by derivation next tick.
        An unresolved rollback on the ``last`` record this
        overwrites is inherited explicitly (see
        _inherit_entry_rollback), parties merged even when this
        record's own switch already started, so an alternative
        handover failing pre- OR post-switch cannot erase the
        old obligation or drop its parties (the old candidate
        may be neither this record's from nor its to)."""
        updated = copy.deepcopy(record)
        updated.update({"error": reason, "node_fault": node_fault,
                        "finished_at": now, "phase": "FAILED",
                        "updated_at": now, "phase_entered_at": now})
        self._append_history(
            updated, {"phase": "FAILED", "at": now, "note": reason})
        self._inherit_entry_rollback(updated, merge_even_if_own=True)
        self._commit_handover(None, updated)
        log.error("handover %s -> %s FAILED (%s); %s keeps serving, "
                  "not suspended", updated["from_id"], updated["to_id"],
                  reason, updated["from_id"])
        if node_fault and (self._active_token is None
                           or self._fence_still_ours(self._active_token)):
            self._mark_node_fault(updated["to_id"], now, reason)
        if self._entry_rollback_required(updated):
            self._entry_rollback_needed = True
            # Immediate rollback push only for this record's OWN
            # switch ambiguity, to its from machine (the protected
            # serving machine in that case).  An inherited-only
            # obligation must not blindly push this record's from
            # machine -- the actual serving machine may be the old
            # to machine or another party -- so it is left to the
            # tick's force push of the actual serving machine
            # (tick-end this tick, early push on later ticks),
            # which books resolved_to for whoever really serves.
            if self._own_entry_rollback_required(updated) \
                    and slot is not None and states is not None \
                    and token is not None \
                    and self._verified_ready(updated["from_id"], states):
                channels = self._push_entry(
                    slot, token, states, updated["from_id"], now,
                    force=True, ready=True)
                # ready:true was pushed (from verified ready
                # above), or no channel exists: all-success books
                # the rollback.  On fence loss the flag is retained
                # and derivation retries under the new holder.
                if all(channels.values()):
                    rolled = self._commit_entry_rolled_back(
                        updated["from_id"], now)
                    if rolled is not None:
                        updated = rolled
        return updated

    def handover_serving_override(self) -> Optional[str]:
        """Who entry/heartbeat must point at while a handover runs:
        the old machine until the switch is verified, then the new
        one -- regardless of what the rotation clock says."""
        record = self._handover_active
        if record is None:
            return None
        if record["phase"] in _HANDOVER_OLD_SERVES \
                and not record.get("verified_at"):
            return record["from_id"]
        return record["to_id"]

    def _advance_handover(self, slot: RotationSlot, token: int,
                          states: dict, now: float,
                          serving_id: str, *,
                          allow_create: bool = True,
                          defer_resume: bool = False) -> list[str]:
        """Create (when due) and advance the persisted handover as
        far as current conditions allow this tick.

        Safety rules, every phase: transitions/intents are
        committed disk-first; the fence is re-checked before every
        write (resume / entry push / suspend / state commit); in
        SWITCH_TRAFFIC..SUSPEND_OLD the candidate is re-checked
        running AND app-ready -- a known down/cooldown/suspended
        candidate immediately rolls entry back to the old machine,
        keeps it serving and unsuspended, and fault-exits the
        candidate, while a running-but-not-ready candidate must
        fail probes continuously for a short grace
        (_CANDIDATE_NOT_READY_GRACE_SECONDS, persisted in the
        record) before that rollback, so one /readyz jitter never
        kills a handover; every non-terminal phase has a
        deadline, after which the old machine is kept, the
        candidate fault-exited, and an alternative can be tried
        next tick.  Unknown state of an unrelated machine never
        freezes this: only from/to states gate each phase, and an
        unknown candidate is waited on (never blind-woken) until
        its phase deadline."""
        self._ensure_probe_context(slot, serving_id)
        events: list[str] = []
        try:
            record = self._handover_active
            if record is None:
                if not allow_create:
                    return events
                candidate = self._handover_due(slot, serving_id,
                                               states, now)
                if candidate is None:
                    return events
                # Rollback anchor: the machine last CONFIRMED
                # healthy at creation -- serving itself when
                # verified, else a verified entry-evidence vote
                # or duty machine (never the candidate), else
                # serving as the nominal fallback.  Recorded so
                # the rollback chain stays anchored to a real
                # healthy machine even when from_id was only
                # inferred serving.
                anchor = serving_id
                if not self._verified_ready(serving_id, states):
                    for _cand in (self._entry_evidence_vote(
                            slot.duty_id), slot.duty_id):
                        if _cand and _cand != candidate and \
                                self._verified_ready(_cand, states):
                            anchor = _cand
                            break
                record = {
                    "id": f"handover-{slot.shift_index}-{serving_id}-"
                          f"{candidate}-{int(now)}",
                    "from_id": serving_id, "to_id": candidate,
                    "last_confirmed_healthy_id": anchor,
                    "phase": "PREPARE", "shift_index": slot.shift_index,
                    "created_at": now, "updated_at": now,
                    "phase_entered_at": now,
                    "history": [{"phase": "PREPARE", "at": now,
                                 "note": "dynamic prewarm "
                                 f"{self.dynamic_prewarm_minutes(candidate):.1f}m"}],
                    "provider_type":
                        self.provider_specs[candidate].provider_type,
                    "entry_failed_tos": sorted(
                        {m for m in
                         (self._handover_last or {}).get(
                             "entry_failed_tos") or []
                         if m in self.service_ids}
                        | ({self._handover_last["to_id"]}
                           if (self._handover_last or {}).get(
                               "phase") == "FAILED"
                           and not (self._handover_last or {}).get(
                               "node_fault")
                           and (self._handover_last or {}).get(
                               "from_id") == serving_id
                           and (self._handover_last or {}).get(
                               "shift_index") == slot.shift_index
                           else set())),
                }
                self._commit_handover(record, self._handover_last)
                events.append(f"handover:PREPARE:{candidate}")
            # Bounded phase loop: each iteration must change phase
            # or stop.
            for _ in range(len(HANDOVER_PHASES) + 4):
                record = self._handover_active
                if record is None:
                    break
                if defer_resume and record["phase"] in (
                        "PREPARE", "RESUME_NEXT"):
                    break  # one wake per tick; resume next tick
                self._check_write_fence()
                from_id, to_id = record["from_id"], record["to_id"]
                spec = self.provider_specs[to_id]
                from_spec = self.provider_specs[from_id]
                phase = record["phase"]
                to_state = states.get(to_id)
                from_state = states.get(from_id)
                entered = float(record.get("phase_entered_at")
                                or record.get("updated_at")
                                or record["created_at"])

                def phase_deadline() -> float:
                    if phase == "PREPARE":
                        return entered + spec.ready_timeout_seconds
                    if phase in ("RESUME_NEXT", "WAIT_PROVIDER"):
                        started = float(record.get("resume_started_at")
                                        or entered)
                        return started + spec.ready_timeout_seconds
                    if phase == "WAIT_APP_READY":
                        started = float(record.get("provider_ready_at")
                                        or entered)
                        return started + spec.app_ready_timeout_seconds
                    if phase in ("SWITCH_TRAFFIC", "VERIFY_ENTRY"):
                        started = float(record.get("switch_started_at")
                                        or entered)
                        return started + self.handover_entry_timeout_seconds
                    if phase == "DRAIN_OLD":
                        started = float(record.get("verified_at")
                                        or entered)
                        return started + self.handover_drain_seconds \
                            + self.handover_entry_timeout_seconds
                    started = float(record.get("suspend_started_at")
                                    or entered)
                    return started + from_spec.ready_timeout_seconds

                deadline = phase_deadline()
                overall_deadline = float(record["created_at"]) \
                    + 2 * spec.ready_timeout_seconds \
                    + spec.app_ready_timeout_seconds \
                    + 2 * self.handover_entry_timeout_seconds \
                    + self.handover_drain_seconds \
                    + from_spec.ready_timeout_seconds
                # HARD deadline: even the exemptions below
                # (verified candidate, grace-pending candidate,
                # entry drain re-push) end here.  Without it an
                # oscillating candidate (ready/fail alternating,
                # never continuously failing for the grace) or a
                # permanently failing drain-gate push hangs the
                # state machine forever -- and an active handover
                # blocks fallback cover wake, so the old machine
                # rides into its run cap with no alternative.
                # Verified-and-draining normally finishes far
                # inside this; a keeper outage spanning overall
                # still completes (gate passage / sustained
                # readiness are checked before this clock in
                # their phases, and hard adds a full entry
                # timeout + drain on top of overall).
                hard_deadline = overall_deadline \
                    + self.handover_entry_timeout_seconds \
                    + self.handover_drain_seconds
                gate_push_failed = False

                def fail(reason: str, *, node_fault: bool) -> None:
                    self._handover_fail(
                        record, now, reason, node_fault=node_fault,
                        slot=slot, states=states, token=token)
                    events.append(f"handover:FAILED:{to_id}")

                def candidate_bad() -> tuple[Optional[str], bool]:
                    """(rollback reason, grace-pending) for the
                    candidate in a phase where traffic is switching
                    or about to.  Known provider death is immediate
                    rollback; unknown waits for the phase deadline;
                    running-but-not-ready must fail continuously for
                    the grace window (first failure persisted in the
                    record) before it rolls back and fault-exits --
                    one probe jitter neither kills the handover nor
                    excludes it, and while pending the old machine
                    is not suspended and entry is not switched to
                    the candidate.  Recoveries count as flaps; at
                    _NOT_READY_FLAP_THRESHOLD the episode anchors
                    at the flap-window start and only sustained
                    readiness clears it, so ready/fail oscillation
                    cannot reset the grace forever."""
                    nonlocal record
                    if to_state in ("cooldown", "down", "suspended"):
                        return (f"candidate became {to_state} in {phase}",
                                False)
                    if to_state != "running":
                        return None, False
                    if self._verified_ready(to_id, states):
                        since = record.get("candidate_not_ready_since")
                        if since is None:
                            return None, False
                        flaps = record.get(
                            "candidate_not_ready_flaps") or 0
                        if flaps >= _NOT_READY_FLAP_THRESHOLD:
                            ready_since = record.get(
                                "candidate_ready_since")
                            if self._valid_epoch(ready_since) \
                                    and now - float(ready_since) \
                                    >= _READY_SUSTAINED_SECONDS:
                                record = self._handover_update(
                                    record, now,
                                    candidate_not_ready_since=None,
                                    candidate_ready_since=None,
                                    candidate_flap_since=None,
                                    candidate_not_ready_flaps=None)
                                return None, False
                            if ready_since is None:
                                record = self._handover_update(
                                    record, now,
                                    candidate_ready_since=now)
                            return None, True
                        window = record.get("candidate_flap_since")
                        if not self._valid_epoch(window) \
                                or now - float(window) > max(
                                    spec.app_ready_timeout_seconds,
                                    300.0):
                            window, flaps = since, 0
                        flaps += 1
                        if flaps >= _NOT_READY_FLAP_THRESHOLD:
                            record = self._handover_update(
                                record, now,
                                candidate_not_ready_since=window,
                                candidate_flap_since=window,
                                candidate_not_ready_flaps=flaps,
                                candidate_ready_since=now)
                            return None, True
                        record = self._handover_update(
                            record, now,
                            candidate_not_ready_since=None,
                            candidate_flap_since=window,
                            candidate_not_ready_flaps=flaps,
                            candidate_ready_since=None)
                        return None, False
                    if record.get("candidate_ready_since") is not None:
                        record = self._handover_update(
                            record, now, candidate_ready_since=None)
                    since = record.get("candidate_not_ready_since")
                    if self._valid_epoch(since) and since <= now:
                        if now - float(since) >= \
                                _CANDIDATE_NOT_READY_GRACE_SECONDS:
                            return (
                                f"candidate not app-ready continuously "
                                f"for {now - float(since):.0f}s in "
                                f"{phase}", False)
                        return None, True
                    record = self._handover_update(
                        record, now, candidate_not_ready_since=now)
                    log.info("handover candidate %s not app-ready in "
                             "%s; grace %.0fs before rollback",
                             to_id, phase,
                             _CANDIDATE_NOT_READY_GRACE_SECONDS)
                    return None, True

                def entry_drain_gate() -> bool:
                    """DRAIN_OLD/SUSPEND_OLD entry gate for the
                    CURRENT destinations.  True only when every
                    currently configured channel switched ready:true
                    to the candidate at least drain_seconds ago
                    (_entry_switch_age_minutes(to) >= drain).  A
                    destination changed or a channel added during
                    drain has no such switch (age None): push
                    ready:true to the current destinations first,
                    then wait out a fresh drain -- the old machine
                    is not suspended on the strength of a switch
                    the current entry layer never received.  A
                    failed push stays in phase, non-terminal, old
                    unsuspended, and retries next tick; it is
                    deliberately not recorded as entry_channels
                    failure, so the overall deadline cannot turn
                    an entry-layer outage into a terminal FAILED
                    while traffic may still be on the old machine
                    at the new destination."""
                    nonlocal record, gate_push_failed
                    age = self._entry_switch_age_minutes(to_id, now)
                    if age is None:
                        # Snapshot destination identity BEFORE the
                        # push: the hashes recorded below must name
                        # the destinations this push actually went
                        # to, for the switch-age fallback.
                        dest_hashes = self._entry_destination_hashes()
                        channels = self._push_entry(
                            slot, token, states, to_id, now,
                            force=True, ready=True)
                        if channels.get("fence") is False:
                            raise _FenceLost(
                                "fence lost before entry drain push")
                        if not channels \
                                or not all(channels.values()):
                            log.warning(
                                "handover %s -> %s: entry switch to "
                                "current destination(s) failed %s in "
                                "%s; staying non-terminal, old "
                                "machine not suspended, retrying",
                                from_id, to_id, channels, phase)
                            events.append(
                                f"handover:entry_drain_wait:{to_id}")
                            # Hard-deadline terminal only when
                            # the SAME destinations keep failing.
                            # A channel added / destination
                            # changed mid-drain is deliberately
                            # non-terminal however old: the new
                            # destination may still route to the
                            # old machine, and failing the
                            # handover cannot fix an entry-layer
                            # outage -- recovery re-pushes and
                            # re-drains (existing contract).
                            gate_push_failed = record.get(
                                "entry_destinations") == dest_hashes
                            return False
                        fields: dict[str, Any] = {
                            "entry_channels": channels,
                            "entry_destinations": dest_hashes,
                            "entry_switched": True}
                        if not record.get("verified_at"):
                            fields["verified_at"] = now
                        record = self._handover_update(
                            record, now, **fields)
                        events.append(
                            f"handover:entry_drain:{to_id}")
                        age = self._entry_switch_age_minutes(to_id, now)
                        if age is None:
                            # Push reported success but its
                            # bookkeeping did not land (or the
                            # destination changed mid-push): no
                            # drain clock yet, retry next tick.
                            gate_push_failed = record.get(
                                "entry_destinations") == dest_hashes
                            return False
                    if age * 60.0 < self.handover_drain_seconds:
                        log.info(
                            "handover %s -> %s: waiting entry drain "
                            "for current destination(s) (%.0fs of "
                            "%.0fs) in %s; old machine not suspended",
                            from_id, to_id, age * 60.0,
                            self.handover_drain_seconds, phase)
                        return False
                    recorded = record.get("entry_channels")
                    current = self._entry_channel_destinations() or []
                    dest_hashes = self._entry_destination_hashes()
                    if current and (
                            (isinstance(recorded, dict) and recorded
                             and not all(recorded.values()))
                            or record.get("entry_destinations")
                            != dest_hashes):
                        # Current-destination switch age proves the
                        # entry layer did switch to THESE
                        # destinations; refresh a stale partial
                        # record (so the overall deadline cannot
                        # fault this verified handover) and record
                        # the destination hashes the age just
                        # proved, for the switch-age fallback.
                        record = self._handover_update(
                            record, now,
                            entry_channels={name: True
                                            for name, _ in current},
                            entry_destinations=dest_hashes,
                            entry_switched=True)
                    return True

                # Overall deadline: a keeper outage spanning it
                # must not fault-exit a candidate whose entry
                # switch already verified (verified_at, or every
                # entry channel recorded successful) -- traffic is
                # on the new machine, and DRAIN_OLD/SUSPEND_OLD
                # simply resume where they left off.  A verified
                # candidate that has since truly died is still
                # caught by candidate_bad below (known death /
                # continuous not-ready), never by this clock.
                # In SWITCH_TRAFFIC..SUSPEND_OLD the overall check
                # runs AFTER candidate_bad (below), so candidate
                # death keeps node_fault=True while a pure entry
                # switch/verify timeout keeps the phase deadline's
                # node_fault=False -- the entry layer failing is
                # not the node's fault.
                _channels = record.get("entry_channels")
                _entry_ok = isinstance(_channels, dict) \
                    and all(_channels.values())
                _entry_bad = isinstance(_channels, dict) \
                    and bool(_channels) and not _entry_ok
                verified_exempt = phase in (
                    "SWITCH_TRAFFIC", "VERIFY_ENTRY", "DRAIN_OLD",
                    "SUSPEND_OLD") and not _entry_bad and bool(
                        record.get("verified_at") or _entry_ok)
                if phase not in ("SWITCH_TRAFFIC", "VERIFY_ENTRY",
                                 "DRAIN_OLD", "SUSPEND_OLD") \
                        and now > overall_deadline:
                    fail(f"handover overall deadline exceeded in {phase}",
                         node_fault=True)
                    break
                if phase == "PREPARE":
                    if to_state in ("cooldown", "down"):
                        fail(f"candidate is {to_state}", node_fault=True)
                        break
                    if to_state not in ("suspended", "running"):
                        if now > deadline:
                            fail(f"candidate state unknown in PREPARE "
                                 f"past deadline ({to_state!r})",
                                 node_fault=True)
                        break  # unknown: wait, touch nothing
                    record = self._handover_transition(
                        record, "RESUME_NEXT", now)
                    events.append(f"handover:RESUME_NEXT:{to_id}")
                    continue
                if phase == "RESUME_NEXT":
                    if to_state == "running":
                        record = self._handover_transition(
                            record, "WAIT_PROVIDER", now, "already running",
                            provider_ready_at=record.get(
                                "provider_ready_at", now))
                        continue
                    if to_state in ("cooldown", "down"):
                        fail(f"candidate became {to_state}",
                             node_fault=True)
                        break
                    if to_state != "suspended":
                        if now > deadline:
                            fail("candidate state unknown in RESUME_NEXT "
                                 "past deadline; not blind-woken",
                                 node_fault=True)
                        break
                    if not record.get("resume_started_at"):
                        record = self._handover_update(
                            record, now, resume_started_at=now)
                    api_ok, accepted_async, error = self._perform(
                        to_id, "resume")
                    if not api_ok:
                        record = self._handover_update(
                            record, now, resume_api_ok=False, error=error)
                        if now > deadline:
                            fail(f"resume API not accepted within "
                                 f"{spec.ready_timeout_seconds:.0f}s: "
                                 f"{error}", node_fault=True)
                        break  # retry next tick; old keeps serving
                    record = self._handover_transition(
                        record, "WAIT_PROVIDER", now,
                        "202 accepted (async)" if accepted_async
                        else "api accepted",
                        resume_api_ok=True,
                        resume_accepted_async=accepted_async)
                    events.append(f"handover:resume:{to_id}:"
                                  f"{'202' if accepted_async else 'accepted'}")
                    states, _ = self.read_states()
                    continue
                if phase == "WAIT_PROVIDER":
                    if to_state == "running":
                        record = self._handover_transition(
                            record, "WAIT_APP_READY", now,
                            provider_ready_at=record.get(
                                "provider_ready_at", now))
                        events.append(f"handover:running:{to_id}")
                        continue
                    if to_state in ("cooldown", "down"):
                        fail(f"instance {to_state} while waiting",
                             node_fault=True)
                        break
                    if now > deadline:
                        fail(f"instance not running within "
                             f"{spec.ready_timeout_seconds:.0f}s "
                             f"(last state {to_state!r})", node_fault=True)
                    break  # poll again next tick; old keeps serving
                if phase == "WAIT_APP_READY":
                    if to_state in ("cooldown", "down", "suspended"):
                        fail(f"instance {to_state} before app ready",
                             node_fault=True)
                        break
                    if to_state != "running":
                        if now > deadline:
                            fail("instance state unknown in "
                                 "WAIT_APP_READY past deadline",
                                 node_fault=True)
                        break
                    if self._probe_app_ready(to_id):
                        if record.get("resume_started_at"):
                            self._record_startup_sample(
                                to_id, now - record["resume_started_at"])
                        record = self._handover_transition(
                            record, "SWITCH_TRAFFIC", now,
                            app_ready_at=now)
                        events.append(f"handover:app_ready:{to_id}")
                        continue
                    if now > deadline:
                        fail(f"app not ready within "
                             f"{spec.app_ready_timeout_seconds:.0f}s",
                             node_fault=True)
                    break
                if phase in ("SWITCH_TRAFFIC", "VERIFY_ENTRY",
                             "DRAIN_OLD", "SUSPEND_OLD"):
                    bad, grace_pending = candidate_bad()
                    if bad is not None:
                        fail(bad + "; entry rolled back, old kept",
                             node_fault=True)
                        break
                    if grace_pending:
                        if now > hard_deadline or (
                                now > overall_deadline
                                and not verified_exempt):
                            # Oscillating / never-sustained
                            # candidate past the hard clock:
                            # roll back and fault-exit it so an
                            # alternative can be tried; the old
                            # machine was never suspended.
                            fail(f"candidate not reliably app-ready "
                                 f"in {phase} past handover hard "
                                 f"deadline; entry rolled back, "
                                 f"old kept", node_fault=True)
                        break  # re-probe next tick; touch nothing
                    if to_state != "running":
                        # Unknown candidate: never suspend the old
                        # machine, never switch entry; wait for the
                        # phase deadline, then fault-exit it.
                        if now > deadline:
                            fail(f"candidate state unknown in {phase} "
                                 "past deadline; entry rolled back, "
                                 "old kept", node_fault=True)
                        break
                    if phase in ("DRAIN_OLD", "SUSPEND_OLD"):
                        # Current-destination entry gate BEFORE the
                        # overall deadline: a destination changed /
                        # channel added during drain (or a failed
                        # re-push to it) waits non-terminally with
                        # the old machine unsuspended, however old
                        # the handover record is.  Gate passage is
                        # itself verified entry evidence.
                        if not entry_drain_gate():
                            if gate_push_failed \
                                    and now > hard_deadline:
                                # Entry push to the current
                                # destinations has failed past
                                # the hard clock: terminal FAILED
                                # (not a node fault -- the entry
                                # layer is failing), old machine
                                # unsuspended, rollback obligation
                                # retained, state machine released
                                # so cover/alternative logic can
                                # act instead of hanging forever.
                                fail(f"entry drain push failed in "
                                     f"{phase} past handover hard "
                                     f"deadline; old kept",
                                     node_fault=False)
                            break
                        verified_exempt = True
                    if now > overall_deadline and not verified_exempt:
                        # Candidate is verified running+ready here
                        # (candidate_bad passed): only the entry
                        # switch/verify is outstanding, so this is
                        # the phase deadline's entry failure, not a
                        # node fault.  DRAIN_OLD without verified
                        # evidence lands here too.
                        fail(f"handover overall deadline exceeded "
                             f"in {phase}", node_fault=False)
                        break
                if phase == "SWITCH_TRAFFIC":
                    if not record.get("switch_started_at"):
                        record = self._handover_update(
                            record, now, switch_started_at=now)
                    # Candidate verified running+ready above; the
                    # ready:true push is what promotes it at the
                    # entry layer BEFORE the old machine may drain
                    # or suspend.  Destination hashes are snapshotted
                    # before the push and recorded with its result:
                    # they are the identity evidence the switch-age
                    # fallback later checks the then-current
                    # destinations against.
                    dest_hashes = self._entry_destination_hashes()
                    channels = self._push_entry(
                        slot, token, states, to_id, now, ready=True)
                    if channels.get("fence") is False:
                        raise _FenceLost("fence lost before entry switch")
                    record = self._handover_update(
                        record, now, entry_channels=channels,
                        entry_destinations=dest_hashes,
                        entry_switched=any(channels.values()))
                    if all(channels.values()):
                        record = self._handover_transition(
                            record, "VERIFY_ENTRY", now)
                        events.append(f"handover:switch:{to_id}")
                        continue
                    if now > deadline:
                        fail(f"entry switch failed {channels}; old kept",
                             node_fault=False)
                    break  # retry switch next tick; old keeps serving
                if phase == "VERIFY_ENTRY":
                    entry_ok = all(
                        (record.get("entry_channels") or {}).values())
                    if entry_ok:
                        # Record destination identity at verify
                        # ONLY when the current destinations are
                        # proven switched (entry-state switch age
                        # for the candidate exists): a destination
                        # changed since the switch push must keep
                        # the switch-time hashes, so the drain gate
                        # re-pushes the new destination and the
                        # fallback can never credit it with the old
                        # destination's switch.  A legacy hashless
                        # record likewise stays hashless here
                        # unless that proof exists.
                        verify_fields: dict[str, Any] = {
                            "verified_at": now}
                        if self._entry_switch_age_minutes(
                                to_id, now) is not None:
                            verify_fields["entry_destinations"] = \
                                self._entry_destination_hashes()
                        record = self._handover_transition(
                            record, "DRAIN_OLD", now, **verify_fields)
                        events.append(f"handover:verified:{to_id}")
                        continue
                    if now > deadline:
                        fail("entry verify failed; rolled back, old kept",
                             node_fault=False)
                        break
                    record = self._handover_transition(
                        record, "SWITCH_TRAFFIC", now, "verify retry")
                    break  # one switch/verify attempt per tick
                if phase == "DRAIN_OLD":
                    # entry_drain_gate() above already required the
                    # current destinations' switch age >= drain
                    # (pushing ready:true first when it was None);
                    # the verified_at drain must elapse too.
                    if now - float(record.get("verified_at") or entered) \
                            >= self.handover_drain_seconds:
                        record = self._handover_transition(
                            record, "SUSPEND_OLD", now)
                        continue
                    break
                if phase == "SUSPEND_OLD":
                    # Candidate re-verified running+ready above,
                    # immediately before suspending the old machine.
                    if from_state in ("suspended", "cooldown", "down"):
                        self._handover_complete(record, slot, now, states)
                        events.append(f"handover:COMPLETE:{to_id}")
                        break
                    if from_state != "running":
                        if now > deadline:
                            record = self._handover_update(
                                record, now,
                                suspend_warning="old machine state "
                                "unknown past suspend deadline; entry "
                                "verified on new machine")
                            self._handover_complete(record, slot, now,
                                                    states)
                            events.append(f"handover:COMPLETE:{to_id}:"
                                          "suspend_warning")
                        break
                    if not record.get("suspend_started_at"):
                        record = self._handover_update(
                            record, now, suspend_started_at=now,
                            suspend_issued=True)
                    api_ok, accepted_async, error = self._perform(
                        from_id, "suspend")
                    if api_ok:
                        events.append(
                            f"handover:suspend:{from_id}:"
                            f"{'202' if accepted_async else 'accepted'}")
                        states, _ = self.read_states()
                        if states.get(from_id) != "running":
                            if self._verified_ready(to_id, states):
                                self._handover_complete(record, slot, now,
                                                        states)
                                events.append(f"handover:COMPLETE:{to_id}")
                            else:
                                fail("candidate died after old suspend; "
                                     "emergency cover required",
                                     node_fault=True)
                        elif now > deadline:
                            record = self._handover_update(
                                record, now,
                                suspend_warning="suspend accepted but "
                                "old machine still running past deadline")
                            self._handover_complete(record, slot, now,
                                                    states)
                            events.append(f"handover:COMPLETE:{to_id}:"
                                          "suspend_warning")
                        # else async suspend in flight: re-check
                        # next tick, bounded by the phase deadline.
                        break
                    record = self._handover_update(record, now, error=error)
                    if now > deadline:
                        # Traffic already verified on the new
                        # machine; a stubborn old machine is a
                        # warning, not a rollback.
                        record = self._handover_update(
                            record, now, suspend_warning=error)
                        self._handover_complete(record, slot, now, states)
                        events.append(f"handover:COMPLETE:{to_id}:"
                                      "suspend_warning")
                    break
                break  # COMPLETE/FAILED: nothing to advance
        except _FenceLost as exc:
            log.error("handover advance stopped: %s; no further writes, "
                      "old machine not suspended by this keeper", exc)
            events.append("handover:fenced")
        except OSError as exc:
            # State save failed: memory/disk both stayed at the old
            # phase (disk-first).  Reload disk truth and stop this
            # tick's handover writes; the next tick retries.
            log.error("handover state save failed (%s); reloading "
                      "disk state, stopping handover writes this "
                      "tick", exc)
            events.append("handover:save_failed")
            try:
                self._reload_persisted_state(now)
            except ValueError as exc:
                if self.execute_enabled \
                        and "corrupt handover state" in str(exc):
                    # A handover load error Fail-Closes every
                    # execute tick, this recovery reload included:
                    # continuing to the tick-end entry push on the
                    # stale in-memory record would guess at exactly
                    # the state that just proved unreadable.
                    raise
                log.exception("reload after save failure failed")
            except Exception:
                log.exception("reload after save failure failed")
        return events

    def _handover_complete(self, record: dict, slot: RotationSlot,
                           now: float, states: dict) -> dict:
        """Terminal COMPLETE committed atomically with its cover
        derivation (``cover_after``) before side effects; a crash
        before the cover/fault-clear saves is healed by derivation
        on next load/reload.  Like _handover_fail, it must not
        silently erase an unresolved entry rollback on the
        ``last`` record it overwrites: the obligation is
        inherited explicitly and the tick-end force ready:true
        push of the actual serving machine (this record's to
        machine, in the usual case) books its resolution --
        a plain COMPLETE with nothing inherited requires no
        rollback, its own switch having verified."""
        to_id = record["to_id"]
        cover_after = None
        if slot.duty_id != to_id:
            cover_after = {"machine_id": to_id, "kind": "prewarm",
                           "reason": "handover_complete",
                           "rotation_duty": slot.duty_id,
                           "shift_index": slot.shift_index, "since": now}
        updated = copy.deepcopy(record)
        updated.update({"finished_at": now, "phase": "COMPLETE",
                        "updated_at": now, "phase_entered_at": now,
                        "cover_after": cover_after})
        self._append_history(
            updated, {"phase": "COMPLETE", "at": now, "note": ""})
        if self._inherit_entry_rollback(updated):
            self._entry_rollback_needed = True
        self._commit_handover(None, updated)
        if self._active_token is None or self._fence_still_ours(
                self._active_token):
            self._clear_node_fault(to_id, now)
            # Keep entry/heartbeat on the new machine until
            # rotation catches up with it (cover override).
            self._cover_dirty = not self._commit_cover(cover_after, now)
            if self._cover_dirty:
                self._cover = cover_after  # terminal-derived
        return updated

    # -- fencing
    def _ensure_token(self) -> Optional[int]:
        """Adopt/issue the fence; None if fenced out mid-run.

        Same holder restarting re-adopts its existing token (no
        unconditional re-issue).  A fresh process whose holder differs
        from the recorded one issues a new token (operator takeover
        by restart).  But if THIS process already held a token and
        another holder has since taken over, it must not fight back
        by re-issuing -- that fence war is exactly what fencing
        exists to prevent; it stands down (no writes, no heartbeat,
        no entry) until an operator restarts it deliberately.
        """
        cur, holder = self.arbiter.current()
        if cur > 0 and holder == self.holder_id:
            if self._token != cur:
                log.info("fencing token adopted (same holder): %s", cur)
            self._token = cur
            self.keeper.fence_token = cur
            return cur
        if self._token is not None:
            log.error("fenced out: token %s held by %r, we held %s as "
                      "%r; standing down (restart deliberately to take "
                      "over)", cur, holder, self._token, self.holder_id)
            self.keeper.fence_token = None
            return None
        self._token = self.arbiter.issue(self.holder_id)
        self.keeper.fence_token = self._token
        log.info("fencing token issued: %s", self._token)
        return self._token

    def _fence_still_ours(self, token: Optional[int]) -> bool:
        return token is not None and self.arbiter.accept(
            self.holder_id, token)

    def slot(self, now: Optional[float] = None) -> RotationSlot:
        return rotation_slot(self.service_ids, eff_duty=self.eff,
                             anchor_epoch=self.anchor,
                             now=self.clock() if now is None else now)

    def read_states(self) -> tuple[dict[str, Optional[str]], bool]:
        """Full service-state read; see module docstring for the
        side-effect-free adapter contract this relies on.  Any
        unknown/unrecognised state makes api_ok False (Fail-Closed).
        """
        states: dict[str, Optional[str]] = {}
        api_ok = True
        get_all = getattr(self.adapter, "get_all_states", None)
        if callable(get_all):
            try:
                raw = get_all()
            except Exception:
                raw = {}
            if not isinstance(raw, dict):
                raw = {}
            for mid in self.service_ids:
                st = raw.get(mid)
                if st in KNOWN_STATES:
                    states[mid] = st
                else:
                    states[mid] = None
                    api_ok = False
            return states, api_ok
        for mid in self.service_ids:
            try:
                st = self.adapter.get_state(mid)
            except Exception:
                st = None
            if st in KNOWN_STATES:
                states[mid] = st
            else:
                states[mid] = None
                api_ok = False
        return states, api_ok

    def _pending_intent(self) -> Optional[dict]:
        """Unresolved keeper pending intent from disk (fresh, not
        this process's possibly stale memory), rebuilt as a shallow
        schema view (``_pending_intent_view``): unknown keys --
        deeply nested junk included -- are stripped, never retained
        for a later deepcopy/re-persist, while malformed known
        fields stay visible to the stale check as malformed so the
        intent is discarded and re-planned, exactly as before.
        Corrupt state (unreadable file, no usable tick_id) raises
        (Fail-Closed) rather than being treated as "no pending"."""
        path = self.state_dir / "keeper.json"
        if not path.exists():
            pending = getattr(self.keeper, "_pending_intent", None)
            return (_pending_intent_view(pending)
                    if isinstance(pending, dict) else None)
        try:
            data = _loads_strict(_read_state_text(path))
        except (OSError, ValueError, RecursionError) as exc:
            raise ValueError(
                f"corrupt keeper state; unreadable pending intent "
                f"({exc})") from exc
        if not isinstance(data, dict):
            raise ValueError("corrupt keeper state; expected JSON object")
        pending = data.get("pending_intent")
        if pending is None:
            return None
        return _pending_intent_view(pending)

    def _pending_stale_reason(self, pending: dict, slot: RotationSlot,
                              states: dict, api_ok: bool,
                              now: float) -> Optional[str]:
        """Why a pending intent must NOT be replayed, or None.

        Two gates, checked before any replay: age (older than
        PENDING_INTENT_MAX_AGE_SECONDS, a future/unusable timestamp)
        and current-slot relevance (every stored action must still
        make sense for THIS duty/next/prev and live states -- an old
        suspend naming the now-duty, or an old resume naming a
        now-resting machine, is exactly the accident replay must not
        cause).  Age is judged even when the API is down; relevance
        needs live states, so an unexpired intent stays blocked
        (Fail-Closed) while api_ok is False.  Discarding is safe:
        the tick re-plans from live state and re-derives any action
        that is still actually needed.
        """
        at = pending.get("at")
        if not self._valid_epoch(at):
            return "unusable intent timestamp"
        age = now - float(at)
        if age > PENDING_INTENT_MAX_AGE_SECONDS:
            return (f"intent age {age:.0f}s exceeds "
                    f"{PENDING_INTENT_MAX_AGE_SECONDS:.0f}s cap")
        if age < -_PENDING_FUTURE_SKEW_SECONDS:
            return f"intent timestamp {-age:.0f}s in the future"
        if not api_ok:
            return None
        actions = pending.get("actions")
        if not isinstance(actions, list):
            return "malformed intent actions"
        duty_state = states.get(slot.duty_id)
        next_state = states.get(slot.next_duty_id)
        in_prewarm = slot.minutes_until_handover \
            <= self.prewarm_minutes + 1.0
        serving = self._true_serving(slot, states, [], now,
                                      persist=False)
        serving_confirmed = self._serving_confirmed(
            serving, states, now)
        switch_age = self._serving_switch_age_minutes(
            slot, serving, states, now)
        drain_ok = (switch_age is not None
                    and switch_age >= self.suspend_after_minutes)
        run_map = self._run_minutes_map(states, now)

        def at_pad(mid: str) -> bool:
            run = run_map.get(mid)
            return run is not None and run >= \
                self.run_cap_minutes - self.pad_minutes
        for raw in actions:
            if not isinstance(raw, (list, tuple)) or len(raw) != 3 \
                    or not all(isinstance(x, str) or x is None
                               for x in raw):
                return "malformed intent action"
            action, machine_id, _reason = raw
            if action == "none":
                continue
            if machine_id not in self.service_ids:
                return f"{action} targets unknown machine {machine_id!r}"
            if action == "probe":
                if machine_id != slot.duty_id:
                    return f"probe targets non-duty {machine_id}"
            elif action == "suspend":
                if machine_id in self._rollback_protected_old_ids(
                        serving):
                    # Entry rollback unresolved for the actual
                    # serving machine (any party): entry may
                    # still point at any other party, so a stored
                    # retire-suspend of one must not replay before
                    # the force ready:true push resolves it.
                    # Discarding is safe: this tick resolves the
                    # rollback first, then re-plans the retire.
                    return ("suspend of FAILED handover outgoing "
                            f"machine {machine_id} before entry "
                            "rollback resolved")
                if self.handover_enabled:
                    protected = self._failed_protection(states, serving)
                    if protected is not None and machine_id == \
                            protected.get("from_id"):
                        return ("suspend of FAILED handover outgoing "
                                f"machine {machine_id} still serving")
                    if self._handover_active and machine_id == \
                            self._handover_active.get("from_id"):
                        return ("suspend of handover outgoing machine "
                                f"{machine_id} owned by state machine")
                if machine_id == serving:
                    return f"suspend of actual serving {machine_id}"
                # Retire suspends are relevant only while the same
                # serving switch that justified them is confirmed
                # and drained; anything else re-plans from live
                # state instead of replaying a stale suspend.
                if _reason == "post_handover_suspend":
                    relevant = (
                        machine_id == slot.prev_duty_id
                        and machine_id != slot.duty_id
                        and serving == slot.duty_id
                        and serving_confirmed and drain_ok
                        and slot.minutes_since_handover
                        >= self.suspend_after_minutes
                        and slot.minutes_until_handover
                        > self.prewarm_minutes)
                elif _reason == "cover_serving_retire_suspend":
                    relevant = (
                        machine_id == slot.prev_duty_id
                        and machine_id != slot.duty_id
                        and serving != slot.duty_id
                        and serving_confirmed and drain_ok
                        and not (machine_id == slot.next_duty_id
                                 and slot.minutes_until_handover
                                 <= self.prewarm_minutes))
                elif _reason == "serving_switch_retire_suspend":
                    relevant = (
                        serving_confirmed and drain_ok
                        and ((machine_id == slot.duty_id
                              and serving != slot.duty_id)
                             or (machine_id != serving
                                 and at_pad(machine_id)
                                 and not (
                                     machine_id == slot.next_duty_id
                                     and slot.minutes_until_handover
                                     <= self.prewarm_minutes))))
                else:
                    relevant = False
                if not relevant:
                    return (f"suspend of {machine_id} ({_reason}) no "
                            "longer the retire suspend for this slot")
            elif action in ("resume", "start"):
                if self.handover_enabled and self._handover_active \
                        and machine_id != self._handover_active.get(
                            "to_id"):
                    # Replaying a cover wake beside a non-terminal
                    # handover is the double-wake the plan filter
                    # defers; discard and re-plan instead (the
                    # filter defers, the handover terminates on
                    # its own deadlines, fallback fires after).
                    return (f"wake of {machine_id} while handover "
                            f"{self._handover_active.get('from_id')} "
                            f"-> {self._handover_active.get('to_id')} "
                            "is active")
                if self.handover_enabled \
                        and machine_id in self.excluded_nodes(now) \
                        and duty_state == "running":
                    return (f"wake of fault-excluded {machine_id} "
                            "while duty serves")
                if machine_id == serving \
                        and states.get(machine_id) == "running":
                    continue  # already serving; wake is a no-op
                if _reason in ("serving_pad_early_handover",
                               "serving_pad_early_handover_cover_candidate"):
                    if serving != slot.duty_id and serving_confirmed \
                            and at_pad(serving):
                        continue
                    return (f"serving-PAD wake of {machine_id} no "
                            "longer justified for this slot")
                if _reason in ("pad_early_handover",
                               "pad_early_handover_cover_candidate"):
                    if at_pad(slot.duty_id):
                        continue
                    return (f"PAD wake of {machine_id} no longer "
                            "justified for this slot")
                if machine_id == slot.duty_id:
                    continue  # waking the duty is always its job
                if machine_id == slot.next_duty_id:
                    if duty_state in ("down", "cooldown", "suspended") \
                            or in_prewarm \
                            or next_state == "running":
                        continue
                    return (f"wake of next duty {machine_id} outside "
                            "cover/prewarm relevance")
                # Cover candidate (neither duty nor next): only while
                # the duty is unavailable, or in the prewarm window
                # with the next duty known unavailable.
                if duty_state in ("down", "cooldown") or (
                        in_prewarm
                        and next_state in ("cooldown", "down")):
                    continue
                return (f"wake of cover candidate {machine_id} no "
                        "longer justified for this slot")
            else:
                return f"unknown intent action {action!r}"
        return None

    def _discard_pending(self, pending: dict, now: float,
                         why: str) -> None:
        """Drop a stale pending intent from keeper state (under the
        keeper's own flock) and ledger its tick_id as resolved, so
        the tick can re-plan fresh.

        The rewrite is by schema, not by echoing the raw file:
        ``_normalize_keeper_state`` rebuilds exactly
        ``{heartbeats, executed_ticks, tick_seq, pending_intent,
        retired_boots}`` -- unknown top-level/intent keys, deeply
        nested junk included, are stripped instead of being
        re-persisted (where the re-encode could RecursionError),
        and every other schema field is preserved validated.  A
        corrupt known field raises Fail-Closed rather than being
        silently dropped or written back; the discarded intent
        itself is replaced without validation, since dropping a
        malformed-but-identified intent is the point.  If the
        file's current intent is no longer this tick's, nothing
        is written."""
        tick_id = pending["tick_id"]
        log.warning("discarding stale pending intent %s: %s; "
                    "re-planning from live state", tick_id, why)
        path = self.state_dir / "keeper.json"
        if path.exists():
            with _file_lock(path):
                try:
                    data = _loads_strict(_read_state_text(path))
                except (OSError, ValueError, RecursionError) as exc:
                    raise ValueError(
                        "corrupt keeper state; unreadable while "
                        f"discarding pending intent ({exc})") from exc
                if not isinstance(data, dict):
                    raise ValueError(
                        "corrupt keeper state; expected JSON object")
                current = data.get("pending_intent")
                if isinstance(current, dict) \
                        and current.get("tick_id") == tick_id:
                    fence_cap = getattr(self.keeper, "_fence_cap", None)
                    payload = _normalize_keeper_state(
                        data,
                        fence_cap=fence_cap() if callable(fence_cap)
                        else MAX_FENCE_COUNTER,
                        now=now, pending_override=None)
                    payload["executed_ticks"][tick_id] = now
                    _atomic_write_json(path, payload)
        # Keep this process's keeper memory in step with disk.
        if getattr(self.keeper, "_pending_intent", None) is not None \
                and self.keeper._pending_intent.get("tick_id") == tick_id:
            self.keeper._pending_intent = None
        executed = getattr(self.keeper, "_executed_ticks", None)
        if isinstance(executed, dict):
            executed[tick_id] = now

    @contextlib.contextmanager
    def _tick_lock(self):
        """Non-blocking whole-tick lock (execute mode): an overlapping
        cron/manual tick skips instead of racing the same decisions
        with a different tick_id.  Yields True if acquired."""
        path = self.state_dir / "tick.lock"
        fd = os.open(str(path), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                yield False
                return
            try:
                yield True
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    def tick(self, now: Optional[float] = None) -> dict[str, Any]:
        now = self.clock() if now is None else now
        if not self.execute_enabled:
            return self._tick(now)
        with self._tick_lock() as acquired:
            if not acquired:
                slot = self.slot(now)
                log.warning("tick skipped: another keeper tick holds "
                            "the tick lock")
                return {"at": now, "duty": slot.duty_id,
                        "next": slot.next_duty_id, "prev": slot.prev_duty_id,
                        "states": {}, "api_ok": False, "fence": None,
                        "plan": [], "executed": [], "shadow": False,
                        "serving": slot.duty_id, "cover": None,
                        "pending_discarded": None,
                        "skipped": "tick_in_progress",
                        "minutes_until_handover":
                            round(slot.minutes_until_handover, 2)}
            return self._tick(now)

    def _filter_plan_writes(self, slot: RotationSlot, states: dict,
                            now: float, pre_serving: str,
                            due_to: Optional[str],
                            writes: list) -> list:
        """Handover-mode gate on plain plan writes.

        The state machine owns resume-next / suspend-old; plan
        writes must never suspend the actual serving machine, a
        FAILED-protected outgoing machine, or anyone at all until
        serving is verified ready.  Emergency cover is
        exclusion-aware: a healthy alternative is substituted for
        an excluded wake target, exclusion degrades to last-resort
        only when serving is unavailable and no healthy candidate
        exists, and a cover/duty whose app-ready probes fail
        CONTINUOUSLY past its app-ready timeout (anchored at the
        first failed probe, not at running-since) is fault-exited
        so an alternative is woken instead of deadlocking -- one
        failed probe after hours of ready service wakes nobody,
        excludes nobody and switches no entry.  When a healthy
        handover candidate is already due (``due_to``), plan wakes
        defer to the state machine instead of last-resort waking
        an excluded machine this tick and the healthy candidate
        the next (two wakes, aligned run clocks).

        While a handover is ACTIVE (non-terminal) every plan wake
        defers to it -- plan, substitution and fallback alike, in
        every phase.  The candidate is already woken/waking; a
        second cover wake (serving down or app-ready-timed-out
        during WAIT_PROVIDER, candidate ready during
        SWITCH_TRAFFIC) would leave two machines running with
        aligned run clocks, one of them idle, and risks entry
        flapping between them.  No exception is taken for a
        candidate that looks bad or hopeless: candidate_bad /
        phase deadlines terminate the handover (this same tick's
        advance, after plan filtering), and the fallback wake
        then fires on the next tick against a terminal record --
        one tick of delay, never a double wake, and no alt-cover
        takeover protocol that would have to stand the handover
        down and retire its already-woken candidate."""
        if not self.handover_enabled:
            # Legacy plan writes are otherwise ungated, but an
            # unresolved FAILED entry rollback still protects the
            # old machine from retire-suspend until the force
            # ready:true push to the actual serving machine (from
            # or to) resolves where entry points.
            old_ids = self._rollback_protected_old_ids(pre_serving)
            if not old_ids:
                return writes
            return [d for d in writes
                    if not (d.action == "suspend"
                            and d.machine_id in old_ids)]
        self._ensure_probe_context(slot, pre_serving)
        if self._active_token is not None and not self._fence_still_ours(
                self._active_token):
            log.error("fence lost before plan filtering; no writes")
            return []
        excluded = self.excluded_nodes(now)
        serving_state = states.get(pre_serving)
        # Record this tick's probes first: a first failure starts
        # the streak now (duration 0, never an instant timeout for
        # a long-serving machine), a ready probe clears it.
        self._observe_readiness(states, now)
        serving_ready = self._verified_ready(pre_serving, states)
        # App-ready probes failing continuously past the timeout,
        # anchored at the first observed failure of this streak.
        # A11: only probe-relevant machines are even checked -- a
        # resting running machine is never probed to find out
        # whether it timed out (its streak was cleared unobserved).
        timed_out = []
        for mid in self.service_ids:
            if states.get(mid) != "running" \
                    or not self._probe_allowed(mid, states) \
                    or self._verified_ready(mid, states):
                continue
            since = self._not_ready_since.get(mid)
            if since is not None and now - since > \
                    self.provider_specs[mid].app_ready_timeout_seconds:
                timed_out.append(mid)
        # A healthy due handover candidate outranks every plan
        # wake: the state machine wakes it this same tick (plan
        # wakes would defer its resume to the next tick, waking
        # two machines on consecutive ticks).
        healthy_due = due_to if due_to is not None \
            and due_to not in excluded \
            and states.get(due_to) in ("suspended", "running") else None
        duty_unavailable = states.get(slot.duty_id) in (
            "down", "cooldown", "suspended")
        others_running = [m for m in self.service_ids
                          if m != slot.duty_id
                          and states.get(m) == "running"]
        for mid in list(timed_out):
            if mid != pre_serving and duty_unavailable and (
                    mid == slot.next_duty_id
                    or (self._cover is not None
                        and self._cover.get("machine_id") == mid)
                    or others_running == [mid]):
                self._mark_node_fault(
                    mid, now, "cover app not ready continuously past "
                    f"{self.provider_specs[mid].app_ready_timeout_seconds:.0f}s")
                excluded = self.excluded_nodes(now)
        active = self._handover_active or {}
        # Never plan-suspend the serving machine, the handover
        # outgoing machine (state machine owns it), or the incoming
        # candidate (active/due) even if its run clock is near cap.
        protected = {pre_serving, active.get("from_id"),
                     active.get("to_id"), due_to}
        failed = self._failed_protection(states, pre_serving)
        if failed is not None:
            # FAILED handover, old machine still serving: defer
            # every plain plan suspend.  In particular the rotation
            # duty is the incoming candidate awaiting an alternative
            # handover, not a superseded duty to retire, and the
            # old machine is only suspended by that handover after
            # entry promotes the new machine.
            protected.update(self.service_ids)
        # Unresolved FAILED entry rollback with the to machine
        # actually serving (verified takeover, later failure):
        # FAILED protection above does not apply, yet entry may
        # still point at the old machine until the force
        # ready:true push to the serving machine lands -- never
        # retire-suspend the old machine before that resolves.
        protected.update(
            self._rollback_protected_old_ids(pre_serving))

        def healthy_suspended(exclude: Optional[str] = None
                              ) -> Optional[str]:
            idx = self.service_ids.index(slot.duty_id)
            for step in range(1, len(self.service_ids)):
                mid = self.service_ids[(idx + step)
                                       % len(self.service_ids)]
                if mid != exclude and mid not in excluded \
                        and mid not in (active.get("to_id"), due_to) \
                        and states.get(mid) == "suspended":
                    return mid
            return None

        serving_timed_out = pre_serving in timed_out
        # A cover/candidate already woken and running but not yet
        # app-ready, inside its budget: wait for it (or its
        # timeout fault-exit) instead of waking yet another
        # machine and aligning run clocks.
        # Relevance BEFORE readiness: probing every running
        # machine to build this list was the A11 leak.
        pending_cover = [
            m for m in self.service_ids
            if m != pre_serving and m not in timed_out
            and states.get(m) == "running"
            and (m == active.get("to_id")
                 or (duty_unavailable and (
                     m == slot.next_duty_id
                     or (self._cover is not None
                         and self._cover.get("machine_id") == m)
                     or others_running == [m])))
            and not self._verified_ready(m, states)]
        kept: list = []
        wake_kept = False
        for d in writes:
            if d.action == "suspend":
                if d.machine_id in protected or not serving_ready:
                    log.info("plan suspend of %s deferred: serving %s "
                             "protected/not verified ready",
                             d.machine_id, pre_serving)
                    continue
                kept.append(d)
                continue
            if d.action not in ("resume", "start"):
                kept.append(d)
                continue
            target = d.machine_id
            if active:
                log.info("plan wake of %s deferred: handover "
                         "%s -> %s active in %s; no second cover "
                         "wake", target, active.get("from_id"),
                         active.get("to_id"), active.get("phase"))
                continue
            if target in (active.get("to_id"), due_to):
                log.info("plan wake of %s deferred to handover "
                         "state machine", target)
                continue
            if healthy_due is not None:
                # Healthy candidate already due: never substitute
                # or last-resort wake another (excluded) machine
                # ahead of it; the state machine wakes due_to now.
                log.info("plan wake of %s deferred: healthy "
                         "handover candidate %s is due", target,
                         healthy_due)
                continue
            if due_to is not None and target in excluded:
                # Last-resort due candidate chosen by the state
                # machine likewise outranks a second excluded
                # plan wake (one wake, not two consecutive ticks).
                log.info("plan wake of excluded %s deferred: "
                         "last-resort handover candidate %s is due",
                         target, due_to)
                continue
            if serving_ready:
                log.info("plan wake of %s deferred: serving %s "
                         "verified ready", target, pre_serving)
                continue
            if pending_cover and target not in pending_cover:
                log.info("plan wake of %s deferred: cover %s "
                         "awaiting app-ready", target, pending_cover)
                continue
            if states.get(target) not in ("suspended", "down"):
                continue  # never blind-wake unknown/running/cooldown
            if target in excluded:
                alt = healthy_suspended(exclude=target)
                if alt is not None and (serving_state != "running"
                                        or serving_timed_out):
                    kept.append(KeeperDecision(
                        "resume", alt, "duty_unavailable_cover_candidate"))
                    wake_kept = True
                    log.info("plan wake of excluded %s substituted "
                             "with healthy cover %s", target, alt)
                elif serving_state != "running" or serving_timed_out:
                    kept.append(d)  # last resort: no healthy cover
                    wake_kept = True
                    log.warning("last-resort wake of fault-excluded %s: "
                                "serving unavailable, no healthy "
                                "alternative", target)
                else:
                    log.info("plan wake of excluded %s deferred", target)
                continue
            if serving_state == "running" and not serving_timed_out:
                # Serving is up but not ready yet, inside its
                # app-ready budget: wait for readiness instead of
                # waking another machine and aligning run clocks.
                log.info("plan wake of %s deferred: serving %s "
                         "awaiting app-ready", target, pre_serving)
                continue
            kept.append(d)
            wake_kept = True
        if not wake_kept and not pending_cover and not serving_ready \
                and due_to is None and not active and (
                    serving_state != "running" or serving_timed_out):
            # No fallback cover wake while a handover candidate is
            # due or a handover is active: the state machine owns
            # the one wake instead.
            alt = healthy_suspended()
            if alt is not None:
                kept.append(KeeperDecision(
                    "resume", alt, "duty_unavailable_cover_candidate"))
                wake_kept = True
            elif serving_state != "running":
                idx = self.service_ids.index(slot.duty_id)
                for step in range(1, len(self.service_ids)):
                    mid = self.service_ids[(idx + step)
                                           % len(self.service_ids)]
                    if mid in excluded \
                            and states.get(mid) == "suspended" \
                            and mid not in (active.get("to_id"), due_to):
                        kept.append(KeeperDecision(
                            "resume", mid,
                            "duty_unavailable_cover_candidate"))
                        wake_kept = True
                        log.warning("last-resort wake of fault-excluded "
                                    "%s: serving unavailable, no "
                                    "healthy alternative", mid)
                        break
        if serving_timed_out and (wake_kept or healthy_due is not None):
            # Continuous failure confirmed and a relief wake is
            # happening (plan cover, or the due healthy handover
            # candidate): fault-exit the serving machine too.
            self._mark_node_fault(
                pre_serving, now, "serving app not ready continuously "
                "past "
                f"{self.provider_specs[pre_serving].app_ready_timeout_seconds:.0f}s")
        return kept

    def _tick(self, now: float) -> dict[str, Any]:
        slot = self.slot(now)
        if self.execute_enabled:
            token = self._ensure_token()
        else:
            # Shadow is read-only: never issue.  Report the current
            # token only if this holder already owns it.
            cur, holder = self.arbiter.current()
            token = cur if cur > 0 and holder == self.holder_id else None
        self._active_token = token if self.execute_enabled else None
        # Fresh per-tick probe scope/cache (A11): one probe result
        # per relevant machine, reused by every consumer this tick.
        self._begin_probe_context(slot)
        try:
            return self._tick_inner(now, slot, token)
        finally:
            self._end_probe_context()
            self._active_token = None

    def _tick_inner(self, now: float, slot: RotationSlot,
                    token: Optional[int]) -> dict[str, Any]:
        # Tick start, before the reload clamp erases the evidence:
        # a far-future entry-at floor bumps the fence and resets.
        token = self._recover_future_entry_at_floor(now, token)
        # Inside the tick lock, after acquiring the fence: reload
        # all persisted state so no decision uses a stale snapshot.
        self._reload_persisted_state(now)
        self._clamp_duty_times(
            now, persist=bool(self.execute_enabled
                              and token is not None
                              and self._fence_still_ours(token)))
        states, api_ok = self.read_states()
        executed: list[str] = []
        recovered: list[str] = []
        pending_blocked: Optional[str] = None
        pending_discarded: Optional[str] = None
        if self.execute_enabled and token is not None \
                and self._fence_still_ours(token):
            self._update_running_since(states, now)
        # Relevant-state decision making: an unknown unrelated
        # machine does not freeze the tick.  plan() itself
        # fail-closes unknown next/prev/candidates; the handover
        # machine gates on from/to only.  api_ok in the result
        # still reports "every state known".
        duty_known = states.get(slot.duty_id) is not None
        if self.execute_enabled and token is not None \
                and self._fence_still_ours(token):
            pending = self._pending_intent()
            if pending is not None:
                pending_id = pending["tick_id"]
                stale = self._pending_stale_reason(
                    pending, slot, states, duty_known, now)
                if stale is not None:
                    self._discard_pending(pending, now, stale)
                    pending_discarded = pending_id
                elif duty_known:
                    recovered = self.keeper.execute(
                        [], api_ok=True, tick_id=pending_id)
                    executed.extend(recovered)
                    self._register_executed_wakes(recovered)
                    self._invalidate_probe_cache()
                    states, api_ok = self.read_states()
                    if self._fence_still_ours(token):
                        self._record_suspends(recovered, now)
                        self._update_running_since(states, now)
                        self._observe_readiness(states, now)
                    still = self._pending_intent()
                    if still is not None \
                            and still.get("tick_id") == pending_id:
                        pending_blocked = pending_id
                else:
                    pending_blocked = pending_id
                if pending_blocked:
                    log.error("pending intent %s unresolved "
                              "(duty_known=%s); no new plan writes "
                              "this tick", pending_blocked, duty_known)
        # True serving (incl. FAILED protection, ready judgement)
        # BEFORE any plan write is filtered or executed.
        pre_serving = self._true_serving(slot, states, executed, now,
                                         persist=False)
        if self.execute_enabled and token is not None \
                and self._rollback_pending_for_serving(pre_serving) \
                and self._verified_ready(pre_serving, states) \
                and self._fence_still_ours(token):
            # Crash-window entry rollback derived from the
            # terminal record (own FAILED switch, or an obligation
            # inherited across an alternative FAILED/COMPLETE
            # overwrite): force-push the ACTUAL serving machine --
            # the protected old (from) machine, the incoming (to)
            # machine when it verified and took over before the
            # failure, or an inherited party still serving --
            # ready:true immediately, before any plan
            # retire-suspend or alternative handover switch.
            # ``force`` bypasses dedup: bookkeeping may already
            # claim this exact target while the entry layer still
            # points at another party.  A superseded record
            # (base serving + entry both on a ready third party)
            # never reaches here: pre_serving is that third party,
            # no rollback party, so entry is not rolled back to
            # a resting machine.  Success (ready:true on every
            # channel, or no channel at all) books the rollback
            # and clears the flag; failure retains both, and the
            # plan filter keeps the old machine unsuspended.
            channels = self._push_entry(slot, token, states, pre_serving,
                                        now, force=True, ready=True)
            if all(channels.values()):
                self._commit_entry_rolled_back(pre_serving, now)
        due_to = None
        if self.handover_enabled and self._handover_active is None:
            due_to = self._handover_due(slot, pre_serving, states, now)
        active_to = (self._handover_active or {}).get("to_id")
        self.keeper.prewarm_minutes = self.dynamic_prewarm_minutes(
            due_to or active_to or slot.next_duty_id)
        excluded = self.excluded_nodes(now)
        idx = self.service_ids.index(slot.duty_id)
        rotation_order = [self.service_ids[(idx + step)
                                           % len(self.service_ids)]
                          for step in range(1, len(self.service_ids))]
        # Healthy cover candidates first, fault-excluded last
        # (last-resort only; see _filter_plan_writes).
        cover_order = sorted(rotation_order,
                             key=lambda m: m in excluded)
        decisions = self.keeper.plan(
            api_ok=duty_known, states=states, duty_id=slot.duty_id,
            next_duty_id=slot.next_duty_id, prev_duty_id=slot.prev_duty_id,
            minutes_into_shift=slot.minutes_into_shift, eff_duty=self.eff,
            minutes_until_handover=slot.minutes_until_handover,
            minutes_since_handover=slot.minutes_since_handover,
            suspend_after_minutes=self.suspend_after_minutes,
            fleet_ids=self.service_ids,
            cover_candidate_ids=cover_order,
            run_minutes=self._run_minutes_map(states, now),
            run_cap_minutes=self.run_cap_minutes,
            pad_minutes=self.pad_minutes,
            serving_id=pre_serving,
            serving_confirmed=self._serving_confirmed(
                pre_serving, states, now),
            minutes_since_serving_switch=(
                self._serving_switch_age_minutes(
                    slot, pre_serving, states, now)),
            recently_suspended_ids=self._recently_suspended_ids(now))
        plan = [f"{d.action}:{d.machine_id}:{d.reason}" for d in decisions]
        wake_executed = any(
            e.split(":")[0] in ("resume", "start")
            or e.startswith("already:resume:")
            or e.startswith("already:start:") for e in executed)
        if self.execute_enabled and token is not None \
                and pending_blocked is None and duty_known:
            writes = [d for d in decisions if d.action in WRITE_ACTIONS]
            writes = self._filter_plan_writes(
                slot, states, now, pre_serving, due_to, writes)
            if writes and self._fence_still_ours(token):
                tick_id = self._new_tick_id(writes, slot)
                done = self.keeper.execute(
                    writes, api_ok=True, tick_id=tick_id)
                executed.extend(done)
                self._register_executed_wakes(done)
                self._invalidate_probe_cache()
                wake_executed = wake_executed or any(
                    e.split(":")[0] in ("resume", "start") for e in done)
                states, api_ok = self.read_states()
                if self._fence_still_ours(token):
                    self._record_suspends(done, now)
                    self._update_running_since(states, now)
                    # A just-woken cover's not-ready streak starts
                    # at its wake tick, so its app-ready timeout
                    # is measured from continuous failure since
                    # then -- not from a later first observation.
                    self._observe_readiness(states, now)
            elif writes:
                log.error("fence lost before plan writes; not executing")
        if self.handover_enabled and self.execute_enabled \
                and token is not None and self._fence_still_ours(token):
            # Advance/create the persisted handover on relevant
            # (from/to) known states even if an unrelated machine
            # is unknown.  One wake per tick: a plan/pending wake
            # defers creation and the resume phases to next tick.
            pre_serving = self._true_serving(slot, states, executed, now,
                                             persist=False)
            events = self._advance_handover(
                slot, token, states, now, pre_serving,
                allow_create=pending_blocked is None
                and not wake_executed,
                defer_resume=wake_executed)
            if events:
                executed.extend(events)
                states, api_ok = self.read_states()
                if self._fence_still_ours(token):
                    self._record_suspends(events, now)
                    self._update_running_since(states, now)
                    self._observe_readiness(states, now)
        serving_id = self._true_serving(
            slot, states, executed, now,
            persist=bool(self.execute_enabled and token is not None
                         and self._fence_still_ours(token)))
        if self.execute_enabled and token is not None \
                and self._fence_still_ours(token) \
                and serving_id in self.excluded_nodes(now) \
                and self._verified_ready(serving_id, states):
            # Actually serving verified-ready (e.g. last-resort
            # wake succeeded): the fault exclusion has served its
            # purpose.
            self._clear_node_fault(serving_id, now)
        result = {
            "at": now, "duty": slot.duty_id, "next": slot.next_duty_id,
            "prev": slot.prev_duty_id, "states": states, "api_ok": api_ok,
            "fence": token, "plan": plan, "executed": executed,
            "recovered": recovered, "pending_blocked": pending_blocked,
            "pending_discarded": pending_discarded,
            "serving": serving_id,
            "cover": serving_id if serving_id != slot.duty_id else None,
            "shadow": not self.execute_enabled,
            "minutes_until_handover": round(slot.minutes_until_handover, 2),
            "handover": (dict(self._handover_active)
                         if self._handover_active else
                         dict(self._handover_last)
                         if self._handover_last else None),
            "excluded_nodes": self.excluded_nodes(now),
            "dynamic_prewarm_minutes": round(
                self.dynamic_prewarm_minutes(slot.next_duty_id), 2),
            "provider_types": {mid: spec.provider_type
                               for mid, spec in
                               self.provider_specs.items()},
        }
        log.info("tick duty=%s serving=%s states=%s api_ok=%s plan=%s "
                 "executed=%s shadow=%s",
                 slot.duty_id, serving_id, states, api_ok, plan, executed,
                 not self.execute_enabled)
        if self.execute_enabled and token is not None:
            if self._fence_still_ours(token):
                self._update_running_since(states, now)
            if self._fence_still_ours(token):
                try:
                    self._send_heartbeat(slot, token, states, serving_id, now)
                except Exception:
                    log.exception("heartbeat failed; entry push continues")
            else:
                log.error("fence lost before heartbeat; not sending")
            if self._fence_still_ours(token):
                # Unresolved terminal rollback (own or inherited)
                # for the actual serving machine: force the push
                # so dedup cannot swallow the resolution/retry.
                # Book
                # entry_rolled_back only when it truly resolved:
                # every channel succeeded with ready:true (serving
                # verified ready, pushed explicitly), or no entry
                # channel is configured at all ({} -- nothing
                # ambiguous).  A ready:false landing (handover
                # mode, serving not app-ready) or a legacy
                # ready-absent landing is merely pending at the
                # entry layer: retain rollback_needed and retry
                # next tick, however cleanly the push itself went.
                force_rollback = self._rollback_pending_for_serving(
                    serving_id)
                rollback_ready = force_rollback and \
                    self._verified_ready(serving_id, states)
                channels = self._push_entry(
                    slot, token, states, serving_id, now,
                    force=force_rollback,
                    ready=True if rollback_ready else "auto")
                if force_rollback and all(channels.values()) \
                        and (rollback_ready or not channels):
                    rolled = self._commit_entry_rolled_back(
                        serving_id, now)
                    if rolled is not None and \
                            self._handover_active is None:
                        # Result snapshot predates this tick-end
                        # booking; report the record as booked.
                        result["handover"] = dict(rolled)
            else:
                log.error("fence lost before entry push; not pushing")
        return result

    def _send_heartbeat(self, slot: RotationSlot, token: int,
                        states: dict, serving_id: str,
                        now: Optional[float] = None) -> None:
        sentinel = self.cfg.get("sentinel")
        if sentinel is None:
            return
        if not isinstance(sentinel, dict):
            log.warning("config.sentinel must be an object; heartbeat skipped")
            return
        if sentinel.get("enabled") is not True:
            if sentinel.get("enabled"):
                log.warning("sentinel.enabled must be true/false; "
                            "heartbeat skipped")
            return
        base = sentinel.get("base_url")
        if not _valid_https_url(base):
            log.warning("sentinel enabled but base_url is not a real "
                        "https URL; heartbeat skipped")
            return
        token_env = sentinel.get("token_env", "SENTINEL_TOKEN")
        if not isinstance(token_env, str) or not _ENV_NAME_RE.match(token_env):
            log.warning("sentinel.token_env must be an env var name; "
                        "heartbeat skipped")
            return
        secret = os.environ.get(token_env, "")
        if not _secret_ok(secret):
            log.warning("sentinel token in %s is missing, a placeholder "
                        "or shorter than %d chars; heartbeat skipped",
                        token_env, _MIN_SECRET_LEN)
            return
        # Seq allocation is Fail-Closed (a corrupt counter must never
        # silently reset and replay sequence numbers) but isolated:
        # on fault, skip THIS heartbeat only -- never kill the tick
        # or block the entry push that follows.
        try:
            seq = self._next_seq()
        except Exception as exc:
            log.error("heartbeat seq allocation failed (%s); heartbeat "
                      "skipped this tick, entry push unaffected", exc)
            return
        # dutyId is the ACTUAL serving machine (cover when one is in
        # service): the sentinel probes dutyId, so naming the down
        # rotation duty would make it probe/wake the wrong machine.
        serving_state = states.get(serving_id)
        body: dict[str, Any] = {
            "dutyId": serving_id,
            "nextDutyId": self._next_after(serving_id, slot),
            "fence": token, "seq": seq,
            # Sentinel contract: platformStatus is the serving (duty)
            # machine's status string, not a per-machine map.
            "platformStatus": serving_state
            if serving_state in KNOWN_STATES else "unknown",
        }
        resumed = self._running_since.get(serving_id)
        if serving_state == "running" and resumed is not None:
            # Epoch SECONDS (sentinel contract); the persisted
            # first-running time, never refreshed per tick.
            # Clamped to the tick clock: a wall-clock step
            # backwards inside the tick must not emit a future
            # resumed-at (the sentinel clamps too, but the
            # sender should not rely on the receiver).
            if now is not None:
                resumed = min(resumed, now)
            body["dutyResumedAt"] = int(resumed)
        try:
            status = self.heartbeat_post(
                str(base).rstrip("/") + "/heartbeat", body, secret.strip())
            if status is not None and not 200 <= int(status) < 300:
                log.warning("sentinel heartbeat HTTP %s", status)
        except Exception as exc:  # heartbeat must never kill the tick
            log.warning("sentinel heartbeat failed: %s", type(exc).__name__)

    def _push_entry(self, slot: RotationSlot, token: int,
                    states: dict, serving_id: str, now: float, *,
                    force: bool = False,
                    ready: Any = "auto") -> dict[str, bool]:
        """Push the serving target; returns per-channel success.

        {} means no entry channel is configured (nothing to switch).
        The payload carries ``ready: true`` only when the serving
        machine is verified running AND app-ready -- that is what
        promotes it at the entry layer before the old machine may
        suspend.  In handover mode an unverified serving machine
        is pushed ``ready: false`` (pending; old duty keeps
        visitors); in legacy mode with no probe mechanism the
        field is omitted (entry layer trials, as before).  The
        fence is re-checked immediately before pushing."""
        # The push target is by construction the serving machine
        # (or the active candidate / rollback old machine): it is
        # in probe scope, resting machines never are.
        self._ensure_probe_context(slot, serving_id)
        if token is not None and not self._fence_still_ours(token):
            log.error("fence lost before entry push; not pushing")
            return {"fence": False}
        entry = self.cfg.get("entry")
        if entry is None and self.entry_push is None:
            return {}
        if entry is not None and not isinstance(entry, dict):
            log.warning("config.entry must be an object; entry push skipped")
            return {"config": False}
        entry = entry or {}
        if states.get(serving_id) != "running":
            # Never point the entry layer at a serving machine that
            # is not confirmed running; retry next tick once it is.
            return {"serving": False}
        if ready == "auto":
            if self.handover_enabled:
                ready_value: Optional[bool] = self._verified_ready(
                    serving_id, states)
            else:
                ready_value = True if self._verified_ready(
                    serving_id, states) else None
        else:
            ready_value = bool(ready)
        channels: list[tuple[str, str, Callable[[dict], bool]]] = []
        target_file = entry.get("target_file")
        if target_file:
            channels.append(("file", str(target_file),
                             lambda payload: self._entry_file(
                                 entry, target_file, payload)))
        webhook = entry.get("webhook_url")
        if webhook:
            channels.append(("webhook", str(webhook),
                             lambda payload: self._entry_webhook(
                                 entry, webhook, payload)))
        if self.entry_push is not None:
            def _callback(payload: dict) -> bool:
                try:
                    self.entry_push(payload)
                    return True
                except Exception as exc:
                    log.warning("entry callback failed: %s",
                                type(exc).__name__)
                    return False
            channels.append(("callback", "callback", _callback))
        # Per-channel de-duplication; the key carries destination
        # (hashed), shift and the ready flag, so a ready:false ->
        # ready:true promotion for the same machine is never
        # de-duplicated away.  ``force`` (entry rollback) bypasses
        # de-duplication entirely: bookkeeping may already claim
        # the old machine (the candidate push landed at the entry
        # layer in the crash window before its record did), and
        # the rollback push must actually land -- re-pushing the
        # same target is idempotent.  Bookkeeping commits
        # disk-first: a failed save re-pushes next tick instead
        # of forgetting.  Dedup is decided BEFORE allocating the
        # payload ``at``: a fully de-duplicated push allocates
        # nothing, so refresh timing/semantics are unchanged.
        updated_done = copy.deepcopy(self._entry_done)
        dirty = False
        results: dict[str, bool] = {}
        pending: list[tuple[str, str, Callable[[dict], bool],
                            list, Optional[dict]]] = []
        for name, destination, push in channels:
            dest_key = self._entry_dest_key(destination, name)
            key = [serving_id, token, slot.shift_index, dest_key,
                   ready_value]
            done = updated_done.get(name)
            if not force and done is not None and done.get("key") == key \
                    and self._valid_epoch(done.get("at")):
                age = now - float(done["at"])
                if 0.0 <= age <= ENTRY_REFRESH_SECONDS:
                    results[name] = True  # already pointing here
                    continue
            pending.append((name, destination, push, key, done))
        if not pending:
            return results
        # Strictly monotonic ``at``, allocated + persisted before
        # any channel sees the payload: same-tick/same-second duty
        # changes (rollback then switch, failed switch then its
        # rollback) bump past the previous at instead of being
        # rejected as an ambiguous same-fence/same-at replay, and
        # a restart cannot reuse an at.  Allocation failure
        # Fail-Closes this push (channels not already pointing
        # here report False and retry next tick).
        try:
            payload_at = self._allocate_entry_at(now)
        except (OSError, ValueError, RecursionError) as exc:
            log.error("entry at allocation failed (%s); entry push "
                      "skipped this tick, will retry", exc)
            for name, _destination, _push, _key, _done in pending:
                results[name] = False
            return results
        payload = {"duty": serving_id,
                   "next": self._next_after(serving_id, slot),
                   "fence": token,
                   # int when whole (historical shape), else the
                   # millisecond bump past the previous at.
                   "at": int(payload_at)
                   if float(payload_at).is_integer() else payload_at}
        if ready_value is not None:
            payload["ready"] = ready_value
        for name, destination, push, key, done in pending:
            dest_key = key[3]
            if token is not None and not self._fence_still_ours(token):
                log.error("fence lost mid entry push; stopping channels")
                results["fence"] = False
                break
            results[name] = bool(push(payload))
            if results[name]:
                # ``since`` = when this channel's target switched
                # to this serving machine (ready promotion counts
                # as a switch: traffic only moves then); a
                # same-target, same-destination refresh keeps the
                # original since so retire drain is not reset by
                # refresh pushes.  A DESTINATION change is a new
                # switch for drain purposes: the new destination
                # only just started pointing here, however long
                # the old one had.
                prev_key = done.get("key") if done else None
                # Only a since at/before now is preserved: a
                # future since (skew that bypassed the reload
                # clamp) restarts the drain clock at this push
                # instead of being carried forward forever.
                same_target = bool(
                    prev_key and len(prev_key) >= 5
                    and prev_key[0] == serving_id
                    and prev_key[3] == dest_key
                    and prev_key[4] == ready_value
                    and self._valid_epoch(done.get("since"))
                    and float(done["since"]) <= now)
                updated_done[name] = {
                    "key": key, "at": now, "payload_at": payload_at,
                    "since": float(done["since"]) if same_target else now}
                dirty = True
        if dirty:
            self._commit_entry_done(updated_done)
        # The push is a write side effect: readiness cached before
        # it must not mask a candidate dying during the switch.
        self._invalidate_probe_cache()
        return results

    def _entry_file(self, entry: dict, target_file: Any,
                    payload: dict) -> bool:
        if not isinstance(target_file, str) or not target_file.strip():
            log.warning("entry.target_file must be a path string; skipped")
            return False
        mode = self._entry_file_mode(entry.get("file_mode"))
        if mode is None:
            return False
        try:
            _atomic_write_json_mode(Path(target_file), payload, mode)
            return True
        except OSError as exc:
            log.warning("entry target_file write failed: %s", exc)
            return False

    @staticmethod
    def _entry_file_mode(raw: Any) -> Optional[int]:
        """entry.file_mode: "0640" (octal string, preferred in JSON)
        or an int of permission bits; default 0o640.  The payload
        names the duty machine, so it is group-readable at most
        by default: run the entry layer as the keeper user or
        chgrp the file to the entry process's group (the keeper
        rewrites it atomically, so the group must come from the
        directory setgid bit or a same-group keeper).  An
        explicitly world-accessible mode is honoured but warned
        about on every push -- it publishes which machine is
        serving to every local user."""
        if raw is None:
            return 0o640
        mode = None
        if isinstance(raw, str) and re.fullmatch(r"0?[0-7]{3,4}", raw.strip()):
            mode = int(raw.strip(), 8) & 0o777
        elif isinstance(raw, int) and not isinstance(raw, bool) \
                and 0 <= raw <= 0o777:
            mode = raw
        if mode is None:
            log.warning("entry.file_mode must be an octal string "
                        'like "0640"; entry file push skipped')
            return None
        if mode & 0o007:
            log.warning("entry.file_mode %04o is world-accessible: "
                        "every local user can read which machine "
                        "is serving; prefer 0640 with the entry "
                        "process in the file's group", mode)
        return mode

    def _entry_webhook(self, entry: dict, webhook: Any,
                       payload: dict) -> bool:
        if not _valid_https_url(webhook):
            log.warning("entry.webhook_url is not a real https URL; skipped")
            return False
        token_env = entry.get("token_env", "ENTRY_TOKEN")
        secret = ""
        if token_env:
            if not isinstance(token_env, str) \
                    or not _ENV_NAME_RE.match(token_env):
                log.warning("entry.token_env must be an env var name or "
                            '"" for no auth; webhook skipped')
                return False
            secret = os.environ.get(token_env, "")
            if not _secret_ok(secret):
                log.warning("entry token in %s is missing, a placeholder "
                            "or shorter than %d chars; webhook skipped "
                            '(set entry.token_env to "" only if the '
                            "webhook really needs no auth)",
                            token_env, _MIN_SECRET_LEN)
                return False
            secret = secret.strip()
        try:
            status = self.entry_post(str(webhook), payload, secret)
        except Exception as exc:
            log.warning("entry webhook failed: %s", type(exc).__name__)
            return False
        if status is not None and not 200 <= int(status) < 300:
            log.warning("entry webhook HTTP %s; will retry next tick", status)
            return False
        return True

    def run(self, *, interval_seconds: float = 60.0,
            max_ticks: Optional[int] = None,
            max_consecutive_failures: Optional[int] = None,
            sleep: Callable[[float], None] = time.sleep) -> int:
        """Tick loop.  A tick failure is logged and the loop continues
        (Fail-Closed: a failed tick touched nothing new), but
        ``max_consecutive_failures`` in a row (default from
        keeper.max_consecutive_failures, 5) exits by raising
        RuntimeError so a supervisor/cron can restart and alert --
        an indefinitely looping broken keeper looks alive while
        never handing over.  Sleep is scheduled on the monotonic
        clock, so wall-clock jumps do not stretch/shrink the period.
        """
        if isinstance(interval_seconds, bool) \
                or not isinstance(interval_seconds, (int, float)) \
                or not _is_finite_number(interval_seconds) \
                or not 5 <= interval_seconds <= 86400:
            raise ValueError(
                "interval_seconds must be in [5, 86400]")
        threshold = self.max_consecutive_failures \
            if max_consecutive_failures is None else max_consecutive_failures
        if isinstance(threshold, bool) or not isinstance(threshold, int) \
                or threshold < 1:
            raise ValueError("max_consecutive_failures must be a "
                             "positive integer")
        ticks = 0
        consecutive_failures = 0
        while max_ticks is None or ticks < max_ticks:
            started = self.monotonic()
            try:
                self.tick()
                consecutive_failures = 0
            except Exception as exc:
                consecutive_failures += 1
                log.exception("tick failed (%d/%d consecutive)",
                              consecutive_failures, threshold)
                if consecutive_failures >= threshold:
                    raise RuntimeError(
                        f"keeper tick failed {consecutive_failures} times "
                        f"in a row (last: {type(exc).__name__}: {exc}); "
                        "exiting so a supervisor can restart/alert"
                    ) from exc
            ticks += 1
            if max_ticks is not None and ticks >= max_ticks:
                break
            # Clamp elapsed into [0, interval]: a monotonic
            # source that steps backwards (injected clock, VM
            # time weirdness) must not turn one sleep into
            # interval+skew and stall the keeper; a tick that
            # overran sleeps 0 and the next runs immediately
            # (no burst catch-up).
            elapsed = min(max(self.monotonic() - started, 0.0),
                          interval_seconds)
            sleep(interval_seconds - elapsed)
        return ticks


# Bounded watchdog workers for _http_post_json: a peer that
# drips headers (or a DNS lookup that hangs) leaves its daemon
# thread alive past the caller deadline; without a cap, every
# tick spawns another and threads/connections pile up for as
# long as the peer keeps dripping.  The slot is released only
# when the worker actually finishes, never by the caller
# timing out.
_HTTP_POST_WORKERS = threading.BoundedSemaphore(8)


def _http_post_json(url: str, body: dict, bearer: str, *,
                    header_name: str = "Authorization",
                    header_value: Optional[str] = None,
                    timeout_seconds: float = 10.0) -> int:
    """POST JSON, return the HTTP status.

    ``timeout_seconds`` is a TOTAL deadline for the whole call
    (connect + TLS + headers + body), not a per-recv socket
    timeout: a slow-drip sentinel/entry peer (a byte at a time,
    each recv resetting a plain socket timeout) must not pin
    the keeper tick.  The call therefore runs in a daemon
    watchdog thread joined only until the deadline -- mirroring
    provider_registry.http_ready_probe and the adapters -- the
    body is read in chunks against the deadline with the socket
    timeout shrunk to the remainder, and on expiry the response
    socket is shut down best-effort so the abandoned thread
    unblocks.  Exceeding the deadline raises TimeoutError (the
    heartbeat/entry callers already treat any post failure as
    skip-this-tick / retry-next-tick); a status arriving past
    the deadline is never reported as success.  No redirects,
    and NO environment proxy: ``ProxyHandler({})`` -- a bearer
    token must never be routed through whatever http_proxy /
    https_proxy happens to be set in the keeper's environment.
    """
    # Scheme is case-insensitive (RFC 3986): every validator
    # upstream accepts ``HTTPS://host/hook`` (load_config
    # preserves the operator's webhook spelling), so the
    # sender must not refuse it here -- normalise the scheme
    # to lowercase and send to exactly the validated URL.
    if not isinstance(url, str) \
            or url[:8].lower() != "https://":
        raise ValueError("refusing non-https POST")
    if isinstance(timeout_seconds, bool) \
            or not isinstance(timeout_seconds, (int, float)) \
            or not _is_finite_number(timeout_seconds) \
            or not 0 < timeout_seconds <= 3600:
        raise ValueError("timeout_seconds must be in (0, 3600]")
    url = "https://" + url[8:]
    value = f"Bearer {bearer}" if header_value is None else header_value
    # identity only: the body is drained-and-discarded under a
    # byte cap and never decompressed, so a gzip body is just
    # capped bytes -- say so explicitly instead of letting a
    # peer choose an encoding nobody asked for.
    headers = {"Content-Type": "application/json",
               "Accept-Encoding": "identity"}
    if value:
        headers[header_name] = value
    req = urllib.request.Request(
        url, data=json.dumps(body).encode("utf-8"), method="POST",
        headers=headers)

    class _NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *a, **k):
            return None

    deadline = time.monotonic() + float(timeout_seconds)
    holder: dict[str, Any] = {"sockets": []}

    class _Conn(http.client.HTTPSConnection):
        # Register the raw socket BEFORE the TLS handshake and
        # the wrapped socket after it, so the caller can shut
        # the connection down at the deadline even while the
        # worker is still inside opener.open() waiting for
        # response headers (the old code had no response object
        # to close then, and each dripped byte reset the socket
        # timeout, pinning the abandoned thread indefinitely).
        def connect(self):
            self.sock = socket.create_connection(
                (self.host, self.port), self.timeout,
                self.source_address)
            holder["sockets"].append(self.sock)
            if self._tunnel_host:
                self._tunnel()
                server_hostname = self._tunnel_host
            else:
                server_hostname = self.host
            self.sock = self._context.wrap_socket(
                self.sock, server_hostname=server_hostname)
            holder["sockets"].append(self.sock)
            if time.monotonic() >= deadline:
                try:
                    self.sock.shutdown(2)
                except Exception:
                    pass
                self.sock.close()
                raise TimeoutError(
                    "POST connect/TLS exceeded the total "
                    f"{timeout_seconds:g}s deadline")

    class _Https(urllib.request.HTTPSHandler):
        def https_open(self, req):
            return self.do_open(_Conn, req, context=self._context)

    opener = urllib.request.build_opener(
        _NoRedirect, urllib.request.ProxyHandler({}), _Https())

    def _post() -> int:
        with opener.open(req, timeout=float(timeout_seconds)) as resp:
            holder["resp"] = resp
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    "POST response headers exceeded the total "
                    f"{timeout_seconds:g}s deadline")
            # Drain up to the 64KiB cap (the body itself is not
            # used) in chunks against the deadline, shrinking
            # the socket timeout to the remainder so a stall
            # after a slow drip also ends at the deadline.
            read_chunk = getattr(resp, "read1", None) or resp.read
            total = 0
            while total < 65536:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        "POST response body exceeded the total "
                        f"{timeout_seconds:g}s deadline")
                try:
                    sock = resp.fp.raw._sock  # type: ignore[attr-defined]
                    sock.settimeout(remaining)
                except Exception:
                    pass
                chunk = read_chunk(min(8192, 65536 - total))
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        "POST response body exceeded the total "
                        f"{timeout_seconds:g}s deadline")
                if not chunk:
                    break
                total += len(chunk)
            return int(resp.status)

    def _run() -> None:
        try:
            holder["value"] = _post()
        except BaseException as exc:  # re-raised in the caller
            holder["error"] = exc
        finally:
            _HTTP_POST_WORKERS.release()

    if not _HTTP_POST_WORKERS.acquire(blocking=False):
        raise TimeoutError(
            "POST not started: too many in-flight watchdog "
            "workers (slow-drip peers?); outcome unknown")
    thread = threading.Thread(target=_run, daemon=True,
                              name="http-post-deadline-watchdog")
    try:
        thread.start()
    except BaseException:
        _HTTP_POST_WORKERS.release()
        raise
    thread.join(max(0.0, deadline - time.monotonic()))
    if thread.is_alive():
        # Slow drip past the total deadline: free the tick now
        # and shut every registered socket down best-effort so
        # the abandoned daemon thread unblocks instead of
        # lingering on the dripping peer -- including when it
        # is still inside opener.open() (headers dripping, no
        # response object yet), which is exactly the case the
        # socket registration above exists for.  Only a hang
        # before connect (DNS) has no socket; the worker cap
        # bounds those threads.
        for sock in list(holder.get("sockets") or []):
            try:
                sock.shutdown(2)  # SHUT_RDWR
            except Exception:
                pass
            try:
                sock.close()
            except Exception:
                pass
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
        raise TimeoutError(
            f"POST exceeded the total {timeout_seconds:g}s "
            "deadline (slow drip?); outcome unknown")
    if "error" in holder:
        raise holder["error"]
    return int(holder["value"])

def check_adapter(cfg: dict[str, Any], adapter: Any) -> dict[str, Any]:
    """Read-only verification: states only, never resume/suspend/start,
    and no fence/heartbeat/entry side effects."""
    runner_states: dict[str, Optional[str]] = {}
    ok = True
    machines = cfg.get("machines") if isinstance(cfg, dict) else None
    for m in machines or []:
        if not isinstance(m, dict) or m.get("role") != "service" \
                or not isinstance(m.get("id"), str):
            continue
        try:
            st = adapter.get_state(m["id"])
        except Exception as exc:
            runner_states[m["id"]] = None
            ok = False
            log.warning("check %s failed: %s", m["id"], type(exc).__name__)
            continue
        runner_states[m["id"]] = st if st in KNOWN_STATES else None
        if runner_states[m["id"]] is None:
            ok = False
    try:
        feas = feasibility_from_config(cfg)
    except (ValueError, TypeError, KeyError) as exc:
        feas = {"feasible": False, "problems": [str(exc)]}
    try:
        providers = {mid: spec.provider_type for mid, spec in
                     specs_from_config(cfg).items()}
    except ValueError as exc:
        providers = {}
        ok = False
        log.warning("check provider specs failed: %s", exc)
    return {"ok": ok, "states": runner_states, "feasibility": feas,
            "providers": providers}
