"""Fail-Closed keeper skeleton.

The keeper is the only component allowed to start / resume / suspend
machines.  Its prime directive:

    If the platform API answer is unknown (``api_ok`` is not exactly
    True, the call raised, or the payload is malformed), do nothing.

Fail-Open ("API failed, assume it is asleep, resume something") is how
two machines end up awake with aligned run clocks and cool down
together.  Fail-Closed costs availability in the worst case -- a
handover may be delayed until the API recovers -- but it never
*creates* a simultaneous-cooldown accident.  That trade is deliberate;
see the README safety section.

This is a skeleton: ``PlatformClient`` is an interface placeholder.
Implement it against your provider's API, reading credentials from
environment variables only -- never from config files or code.  An
InstaBox-shaped example lives in ``examples/instabox_adapter.py``
(including ``MultiAccountAdapter`` for the usual one-account-per-
machine free-tier shape, routed by an explicit machine -> account
mapping with cross-account calls rejected); verify its
endpoints/fields against your provider's current docs, read-only
first, and shadow-run before trusting it with real machines.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import math
import sys
import threading
import time
import uuid
from pathlib import Path
from dataclasses import dataclass, field
from typing import Any, Mapping, Optional, Protocol, Sequence

try:  # package import (src.keeper) or flat layout (core bundle)
    from .scheduler import (MAX_TIMING_MINUTES, FencingArbiter,
                            _atomic_write_json, _file_lock,
                            _loads_strict, _read_state_text, may_touch,
                            _resolve_state_path, should_pad_handover)
except ImportError:  # run from src/ or flat: scheduler sits beside keeper
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from scheduler import (MAX_TIMING_MINUTES, FencingArbiter,
                           _atomic_write_json, _file_lock,
                           _loads_strict, _read_state_text, may_touch,
                           _resolve_state_path, should_pad_handover)

KNOWN_STATES = ("running", "suspended", "cooldown", "down")
ACTION_WHITELIST = ("none", "probe", "resume", "suspend", "start")
WAKE_ACTIONS = ("resume", "start")
# Anti-poisoning caps: a forged heartbeat/observe with a far-future
# fence or sequence would otherwise make every legitimate later
# heartbeat look stale.  Real advances are small steps.
MAX_FENCE_JUMP = 1024
MAX_SEQ_JUMP = 100_000
# Sequence counters (heartbeat seq / keeper tick_seq / pending seq)
# above this are corrupt/forged, not a long-lived deployment: at one
# tick per second 1e9 is ~31 years.  Adopting a larger value would
# poison every later comparison, so it is an explicit corrupt-state
# error wherever a counter is loaded or allocated.
MAX_SEQ_COUNTER = 1_000_000_000
# Fence tokens above this are likewise corrupt/forged, never a
# long-lived deployment (one takeover per second for ~31 years):
# adopting one -- from a persisted heartbeat, a constructor
# argument, or an arbiter configured past it -- would poison
# every later fence comparison.  The effective cap is the
# arbiter's own max_fence when that is smaller.
MAX_FENCE_COUNTER = 1_000_000_000
# Executed-tick ledger capacity.  Retention is 7 days; at a
# 60 s tick that is 10,080 ticks, so the old 1,000-entry cap
# silently evicted ticks after ~16.7 h and an ancient tick id
# became re-executable long before its retention expired
# (capacity inversion).  16,384 covers a 60 s tick for the
# full 7 days with headroom, and _pruned_ticks additionally
# byte-bounds the ledger so it cannot outgrow the 1 MiB
# state-file cap with long tick ids.
MAX_EXECUTED_TICKS = 16_384
EXECUTED_TICK_RETENTION_SECONDS = 7 * 24 * 3600
# Retired boot ids remembered per machine (replay guard).
# Rolling past this forgets the oldest boot; 64 reboots of
# history is far beyond any replay window (wall-age freshness
# rejects old packets anyway), at ~2 KiB per machine.
MAX_RETIRED_BOOTS = 64
MAX_HEARTBEATS = 4096
MAX_PENDING_ACTIONS = 4096
MAX_TICK_ID_CHARS = 256
# Persisted wall timestamps further than this into the future
# are poison (clock step / forged floor): rejected as corrupt
# rather than clamped down, because clamping a floor down is
# what replays already-executed work.  Fix the clock/state
# explicitly; never silently reset.
MAX_FUTURE_SKEW_SECONDS = 300.0


class PlatformClient(Protocol):
    """Interface placeholder for a cloud-machine provider API.

    Implementations must raise (or return ``api_ok=False`` upstream) on
    any transport / auth / parse failure.  Returning a guessed state
    is a bug: the keeper treats "unknown" as "touch nothing".
    """

    def get_state(self, machine_id: str) -> str:
        """Return one of: running / suspended / cooldown / down."""
        ...

    def resume(self, machine_id: str) -> None:
        ...

    def suspend(self, machine_id: str) -> None:
        ...

    def start(self, machine_id: str) -> None:
        ...


@dataclass
class Heartbeat:
    """Anti-fake-alive heartbeat.

    A stale file or a replayed timestamp must not count as "alive".
    Freshness requires all of: same boot id, a strictly advancing
    sequence number, an advancing monotonic clock, and a wall-clock
    age within bounds.  A machine that rebooted gets a new boot id,
    which resets sequence expectations explicitly instead of looking
    like a replay.
    """

    machine_id: str
    boot_id: str
    seq: int
    monotonic_ts: float
    wall_ts: float
    fence_token: int = 0
    state: str = "running"

    @classmethod
    def new(cls, machine_id: str, fence_token: int = 0) -> "Heartbeat":
        return cls(
            machine_id=machine_id,
            boot_id=uuid.uuid4().hex,
            seq=0,
            monotonic_ts=time.monotonic(),
            wall_ts=time.time(),
            fence_token=fence_token,
        )

    def advance(self) -> "Heartbeat":
        if isinstance(self.seq, bool) or not isinstance(self.seq, int) \
                or self.seq >= MAX_SEQ_COUNTER:
            raise ValueError(
                "heartbeat seq counter exhausted/corrupt; "
                "refusing to advance past the cap")
        return Heartbeat(
            machine_id=self.machine_id,
            boot_id=self.boot_id,
            seq=self.seq + 1,
            monotonic_ts=time.monotonic(),
            wall_ts=time.time(),
            fence_token=self.fence_token,
            state=self.state,
        )


def _finite_number(value: Any) -> bool:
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


def _pending_intent_digest(tick_id: str, seq: int,
                           actions: list, at: float) -> str:
    """Hash snapshot anchoring a pending intent's contents.

    Written with the intent before any platform call and
    verified on load: an intent whose actions were edited on
    disk (tamper / torn merge / stale restore) no longer
    matches its digest and is corrupt, instead of replaying
    actions nobody planned.  Legacy intents without a digest
    still load (they predate the field); every intent this
    code writes carries one."""
    canonical = json.dumps(
        [tick_id, seq, actions, at],
        ensure_ascii=False, separators=(",", ":"),
        sort_keys=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _normalize_pending_intent(pending: Any, *,
                              now: Optional[float] = None) -> Optional[dict]:
    """A pending intent rebuilt from exactly its schema fields.

    ``{tick_id, seq, actions: [[action, machine_id, reason]], at}``
    is the whole schema: unknown keys -- deeply nested junk
    included -- are stripped rather than retained in memory and
    re-persisted by every later keeper write (the JSON decoder
    accepts far deeper nesting than deepcopy / re-encoding paths
    tolerate, so retained junk is a deferred RecursionError).
    Known fields are validated exactly as keeper state load always
    has; a malformed known field is corrupt state (ValueError),
    never silently repaired.  Missing ``seq``/``at`` load as 0,
    matching the historical defaults.
    """
    if pending is None:
        return None
    if not isinstance(pending, dict):
        raise ValueError(
            "corrupt keeper state; pending_intent must be object/null")
    acts = pending.get("actions")
    seq = pending.get("seq", 0)
    at = pending.get("at", 0)
    moment = time.time() if now is None else now
    if (not isinstance(pending.get("tick_id"), str)
            or not pending.get("tick_id")
            or len(pending["tick_id"]) > MAX_TICK_ID_CHARS
            or isinstance(seq, bool) or not isinstance(seq, int)
            or seq < 0 or seq > MAX_SEQ_COUNTER
            or not _finite_number(at) or at < 0
            or at > moment + MAX_FUTURE_SKEW_SECONDS
            or not isinstance(acts, list)
            or len(acts) > MAX_PENDING_ACTIONS
            or any(not isinstance(a, (list, tuple)) or len(a) != 3
                   or a[0] not in ACTION_WHITELIST
                   or not (a[1] is None
                           or (isinstance(a[1], str) and a[1]
                               and len(a[1]) <= 128))
                   or (a[0] != "none" and a[1] is None)
                   or not isinstance(a[2], str) or len(a[2]) > 512
                   for a in acts)):
        raise ValueError("corrupt keeper state; bad pending_intent")
    rebuilt = {
        "tick_id": pending["tick_id"],
        "seq": seq,
        "actions": [[a[0], a[1], a[2]] for a in acts],
        "at": float(at),
    }
    digest = pending.get("digest")
    if digest is not None:
        if not isinstance(digest, str) or digest != \
                _pending_intent_digest(
                    rebuilt["tick_id"], seq,
                    rebuilt["actions"], rebuilt["at"]):
            raise ValueError(
                "corrupt keeper state; pending_intent digest "
                "mismatch (actions edited after intent was "
                "written; refusing to replay)")
        rebuilt["digest"] = digest
    return rebuilt


def _pending_intent_view(pending: Any) -> dict:
    """Shallow schema view of a pending intent for stale checks.

    The runtime decides discard-vs-replay from ``tick_id``/``at``/
    ``actions`` and deliberately discards (rather than
    corrupt-crashing on) an intent whose known fields are
    malformed, so this view must not raise on those -- but it must
    never retain unknown keys or nested junk either.  Unknown keys
    are dropped; a usable ``seq``/``at`` is copied as a scalar, an
    unusable one is omitted (the stale check reads a missing
    ``at`` as unusable and discards); each action is rebuilt as a
    scalar triple, or as ``[]`` -- a malformed marker the stale
    check discards on -- when it is not one.  Only an intent
    without a usable ``tick_id`` is corrupt here: there is nothing
    to discard or replay by name.
    """
    if not isinstance(pending, dict) \
            or not isinstance(pending.get("tick_id"), str) \
            or not pending.get("tick_id"):
        raise ValueError("corrupt keeper state; bad pending_intent")
    view: dict[str, Any] = {"tick_id": pending["tick_id"]}
    seq = pending.get("seq")
    if not isinstance(seq, bool) and isinstance(seq, int) \
            and 0 <= seq <= MAX_SEQ_COUNTER:
        view["seq"] = seq
    if _finite_number(pending.get("at")):
        view["at"] = float(pending["at"])
    acts = pending.get("actions")
    if isinstance(acts, list) and len(acts) > MAX_PENDING_ACTIONS:
        view["actions"] = [[]]  # malformed marker: discard, don't retain
    elif isinstance(acts, list):
        view["actions"] = [
            [a[0], a[1], a[2]]
            if isinstance(a, (list, tuple)) and len(a) == 3
            and all(x is None or isinstance(x, str) for x in a)
            else []
            for a in acts]
    return view


def _normalize_keeper_state(data: Any, *,
                            fence_cap: int = MAX_FENCE_COUNTER,
                            now: Optional[float] = None,
                            pending_override: Any = "__keep__") -> dict:
    """Keeper state rebuilt from exactly its schema fields.

    The one schema for ``keeper.json`` --
    ``{heartbeats, executed_ticks, tick_seq, pending_intent,
    retired_boots}`` -- shared by keeper load and by the runtime's
    discard-pending rewrite, so the two can never drift.  Unknown
    top-level keys and unknown ``pending_intent`` keys (deeply
    nested junk included) are stripped, never retained or
    re-persisted; known fields are validated exactly as load
    always has (heartbeat extra fields stay corrupt, counters
    above their caps stay corrupt) and rebuilt as fresh
    dicts/lists of scalars.  ``pending_override`` replaces the
    stored intent without validating it (the discard path drops
    an intent it has already identified by tick_id, malformed
    actions included); the default keeps and validates it.
    Legacy ``executed_ticks`` list form loads as ``{tick: now}``.
    """
    if not isinstance(data, dict):
        raise ValueError("corrupt keeper state; expected JSON object")
    moment = time.time() if now is None else now
    hbs = data.get("heartbeats", {})
    if not isinstance(hbs, dict) or len(hbs) > MAX_HEARTBEATS:
        raise ValueError("corrupt keeper state; heartbeats must be object")
    heartbeats = {}
    for mid, hb in hbs.items():
        if not isinstance(mid, str) or not mid or len(mid) > 128 \
                or not isinstance(hb, dict):
            raise ValueError("corrupt keeper state; heartbeat must be object")
        if set(hb) - {"machine_id", "boot_id", "seq", "monotonic_ts",
                      "wall_ts", "fence_token", "state"}:
            raise ValueError("corrupt keeper state; heartbeat extra fields")
        seq, fence = hb.get("seq"), hb.get("fence_token")
        if (hb.get("machine_id") != mid
                or not isinstance(hb.get("boot_id"), str)
                or not hb.get("boot_id") or len(hb["boot_id"]) > 256
                or isinstance(seq, bool) or not isinstance(seq, int)
                or seq < 0 or seq > MAX_SEQ_COUNTER
                or not _finite_number(hb.get("monotonic_ts"))
                or hb["monotonic_ts"] < 0
                or not _finite_number(hb.get("wall_ts"))
                or hb["wall_ts"] < 0
                or hb["wall_ts"] > moment + MAX_FUTURE_SKEW_SECONDS
                or isinstance(fence, bool) or not isinstance(fence, int)
                or fence < 0 or fence > fence_cap
                or hb.get("state") not in KNOWN_STATES):
            # A persisted fence above the cap (arbiter max_fence,
            # else 1e9) is corrupt/forged: adopting it would poison
            # the slot so every legitimate later heartbeat looks
            # stale.  Fail-Closed with a corrupt-state error,
            # exactly like seq.
            raise ValueError(
                f"corrupt keeper state; bad heartbeat {mid!r} "
                f"(fence_token must be an int in [0, {fence_cap}])")
        heartbeats[mid] = {
            "machine_id": mid, "boot_id": hb["boot_id"], "seq": seq,
            "monotonic_ts": float(hb["monotonic_ts"]),
            "wall_ts": float(hb["wall_ts"]), "fence_token": fence,
            "state": hb["state"]}
    raw_ticks = data.get("executed_ticks", {})
    if isinstance(raw_ticks, list):  # legacy format
        stamp = time.time() if now is None else now
        if any(not isinstance(x, str) or not x
               or len(x) > MAX_TICK_ID_CHARS for x in raw_ticks):
            raise ValueError("corrupt keeper state; bad executed_ticks")
        raw_ticks = {x: stamp for x in raw_ticks}
    if not isinstance(raw_ticks, dict):
        raise ValueError(
            "corrupt keeper state; executed_ticks must be object")
    executed = {}
    for tick_id, at in raw_ticks.items():
        if (not isinstance(tick_id, str) or not tick_id
                or len(tick_id) > MAX_TICK_ID_CHARS
                or not _finite_number(at) or at < 0
                or at > moment + MAX_FUTURE_SKEW_SECONDS):
            # A future ledger timestamp is a poisoned floor:
            # adopting it evicts real entries by capacity and
            # never ages out.  Reject, never clamp down.
            raise ValueError(
                "corrupt keeper state; bad executed_ticks entry")
        executed[tick_id] = float(at)
    if len(executed) > MAX_EXECUTED_TICKS:
        # Capacity trim (newest kept), not corruption: the
        # runtime discard path ledgers one tick into a full
        # ledger, and refusing to load would lock the keeper
        # out entirely.  Retention is still age+capacity
        # bounded in _pruned_ticks on every write.
        executed = dict(sorted(
            executed.items(), key=lambda kv: kv[1])
            [-MAX_EXECUTED_TICKS:])
    tick_seq = data.get("tick_seq", 0)
    if (isinstance(tick_seq, bool) or not isinstance(tick_seq, int)
            or tick_seq < 0 or tick_seq > MAX_SEQ_COUNTER):
        raise ValueError(
            "corrupt keeper state; tick_seq must be an int in "
            f"[0, {MAX_SEQ_COUNTER}] (above the seq counter cap is "
            "corrupt/forged, refusing to adopt it)")
    retired_raw = data.get("retired_boots", {})
    if not isinstance(retired_raw, dict) \
            or len(retired_raw) > MAX_HEARTBEATS:
        raise ValueError(
            "corrupt keeper state; retired_boots must be object")
    retired = {}
    for mid, boots in retired_raw.items():
        if (not isinstance(mid, str) or not mid or len(mid) > 128
                or not isinstance(boots, list)
                or len(boots) > MAX_RETIRED_BOOTS
                or len(set(boots)) != len(boots)
                or any(not isinstance(b, str) or not b
                       or len(b) > 256 for b in boots)):
            # Over-cap is REJECTED, not silently truncated:
            # truncating drops the oldest retired boot and
            # re-admits its replay.  Legitimate writers cap
            # at MAX_RETIRED_BOOTS themselves.
            raise ValueError("corrupt keeper state; bad retired_boots")
        retired[mid] = list(boots)
    pending = (_normalize_pending_intent(
        data.get("pending_intent"), now=moment)
        if pending_override == "__keep__" else pending_override)
    if pending is not None and pending_override == "__keep__":
        if pending.get("tick_id") in executed:
            raise ValueError(
                "corrupt keeper state; pending_intent tick "
                "already in executed ledger")
    return {
        "heartbeats": heartbeats,
        "executed_ticks": executed,
        "tick_seq": tick_seq,
        "pending_intent": pending,
        "retired_boots": retired,
    }


def heartbeat_is_fresh(
    previous: Optional[Heartbeat],
    current: Heartbeat,
    *,
    now_wall: Optional[float] = None,
    max_age_seconds: float = 180.0,
    clock_skew_seconds: float = 5.0,
    retired_boot_ids: frozenset = frozenset(),
) -> bool:
    if (isinstance(current.seq, bool) or not isinstance(current.seq, int)
            or current.seq < 0 or current.seq > MAX_SEQ_COUNTER):
        return False
    if (not isinstance(current.machine_id, str) or not current.machine_id
            or len(current.machine_id) > 128
            or not isinstance(current.boot_id, str) or not current.boot_id
            or len(current.boot_id) > 256
            or current.state not in KNOWN_STATES
            or isinstance(current.fence_token, bool)
            or not isinstance(current.fence_token, int)
            or not 0 <= current.fence_token <= MAX_FENCE_COUNTER
            or not _finite_number(current.wall_ts) or current.wall_ts < 0
            or not _finite_number(current.monotonic_ts)
            or current.monotonic_ts < 0
            or not _finite_number(max_age_seconds) or max_age_seconds < 0
            or not _finite_number(clock_skew_seconds) or clock_skew_seconds < 0):
        return False
    if previous is not None and (
            not _finite_number(previous.wall_ts)
            or not _finite_number(previous.monotonic_ts)
            or isinstance(previous.seq, bool)
            or not isinstance(previous.seq, int)):
        return False
    now = time.time() if now_wall is None else now_wall
    if not _finite_number(now):
        return False
    # Small clock skew is normal; a heartbeat a few seconds "from the
    # future" is not a replay.  Beyond the tolerance it is rejected.
    if not (-clock_skew_seconds <= now - current.wall_ts <= max_age_seconds):
        return False
    if current.boot_id in retired_boot_ids:
        return False  # replay from a boot already superseded by a reboot
    if previous is None:
        # First sight: bound seq so a forged huge seq cannot poison
        # the slot for every legitimate heartbeat that follows.
        return current.seq <= MAX_SEQ_JUMP
    if current.boot_id != previous.boot_id:
        # Reboot: sequence comparison across boots is invalid, but a
        # delayed packet from an OLD boot must not retire the new
        # one -- require wall-clock order (within skew tolerance).
        return (current.wall_ts >= previous.wall_ts - clock_skew_seconds
                and current.seq <= MAX_SEQ_JUMP)
    # Same boot: seq/monotonic must advance, but only by plausible
    # steps -- a forged jump would poison the slot just like a
    # replay in reverse.  Plausibility is RATE-based: monotonic
    # time cannot run far ahead of wall time on one boot (a
    # +3600 s monotonic jump in one interval would reject every
    # legitimate heartbeat for the next hour), and seq cannot
    # advance faster than a generous heartbeat rate.  A long
    # keeper outage still passes: both deltas grow together.
    # Monotonic lagging wall (VM suspend) stays allowed.
    wall_delta = current.wall_ts - previous.wall_ts
    monotonic_delta = current.monotonic_ts - previous.monotonic_ts
    seq_delta = current.seq - previous.seq
    return (
        0 < seq_delta <= min(
            MAX_SEQ_JUMP, 1024 + 10 * max(0.0, wall_delta))
        and monotonic_delta > 0
        and monotonic_delta <= max(0.0, wall_delta) + 300.0
        and wall_delta >= -clock_skew_seconds
    )


@dataclass
class KeeperDecision:
    action: str  # none / resume / suspend / probe / start
    machine_id: Optional[str]
    reason: str


@dataclass
class Keeper:
    """Minimal Fail-Closed decision loop (one tick = one decision set).

    ``plan`` is pure: it takes observed states plus ``api_ok`` and
    returns decisions without executing them, so it is unit-testable
    and can be run in shadow mode ("log what you would do") before
    being trusted with real machines.  ``execute`` is the only place
    that calls the platform client, and it re-checks ``api_ok``.

    ``plan`` never wakes more than one machine, and its wake choice
    is, in priority order: emergency cover when the duty is known
    down/cooldown (next duty if suspended, otherwise another known-
    suspended cover candidate when the next duty is known
    unavailable), prewarm/late-prewarm of the next duty (or a cover
    candidate if the next duty is known unavailable), PAD early
    handover when the duty's continuous run reaches cap-pad (needs
    ``run_minutes``/``run_cap_minutes``), then cold-start of the duty
    itself when nobody is serving.  An unknown next-duty state never
    triggers a cover wake: the unknown machine might be the one
    serving.

    Serving-aware retire suspend: callers that know the actual
    serving machine (entry target, possibly a cover) pass
    ``serving_id`` + ``serving_confirmed`` (confirmed running and,
    in handover mode, app-ready -- the caller owns that gate) +
    ``minutes_since_serving_switch`` (drain clock, started when
    entry/serving actually switched).  Once that drain elapses,
    plan suspends the superseded outgoing machine -- the previous
    duty while a cover serves, or the rotation duty itself after a
    PAD/cover early handover -- instead of leaving it to hit its
    run cap and cool down.  The serving machine is never suspended,
    and no retire suspend fires while serving is unconfirmed.
    ``recently_suspended_ids`` is hysteresis: a just-suspended
    machine (typically the previous duty) is not immediately
    re-woken as a cover candidate while somebody confirmed is
    serving, which breaks wake/suspend alternation; it remains a
    last-resort emergency cover when nobody is serving.  Callers
    that pass none of this keep the legacy boundary-anchored
    post-handover suspend.
    """

    client: PlatformClient
    prewarm_minutes: float = 5.0
    # Restart persistence: heartbeats + executed-tick ledger survive a
    # keeper restart, so a replayed heartbeat / re-run tick after a
    # crash is recognised instead of re-executed.  Corrupt state
    # raises (fail-closed) rather than silently resetting.
    state_path: Optional[str] = None
    holder_id: str = "keeper"
    arbiter: Optional[FencingArbiter] = None
    require_existing_state: bool = field(default=False, kw_only=True)
    fence_token: Optional[int] = None
    _last_heartbeat: dict[str, Heartbeat] = field(default_factory=dict)
    # tick_id -> executed-at wall time; pruned by age (7 days) and a
    # hard cap, so an ancient tick id cannot silently become
    # re-executable while the ledger stays bounded.  Tick ids should
    # still embed a date/sequence (see execute docstring).
    _executed_ticks: dict[str, float] = field(default_factory=dict)
    _tick_seq: int = 0
    _pending_intent: Optional[dict] = None
    _retired_boots: dict[str, list[str]] = field(default_factory=dict)
    _lock: threading.RLock = field(default_factory=threading.RLock, repr=False)
    _state_established: bool = field(default=False, repr=False)

    def _fence_cap(self) -> int:
        """Effective fence ceiling: the arbiter's max_fence when
        configured smaller, never above MAX_FENCE_COUNTER -- an
        arbiter mutated/configured past the cap cannot widen it."""
        raw = getattr(self.arbiter, "max_fence", MAX_FENCE_COUNTER) \
            if self.arbiter is not None else MAX_FENCE_COUNTER
        if isinstance(raw, bool) or not isinstance(raw, int) or raw < 1:
            return MAX_FENCE_COUNTER
        return min(raw, MAX_FENCE_COUNTER)

    def __post_init__(self) -> None:
        if not _finite_number(self.prewarm_minutes) \
                or not 0 <= self.prewarm_minutes <= MAX_TIMING_MINUTES:
            raise ValueError(
                "prewarm_minutes must be a finite number in "
                f"[0, {MAX_TIMING_MINUTES:g}]")
        if not isinstance(self.holder_id, str) \
                or not self.holder_id.strip() \
                or len(self.holder_id) > 256:
            raise ValueError(
                "holder_id must be a non-empty string of at "
                "most 256 chars")
        if not isinstance(self.require_existing_state, bool):
            raise ValueError("require_existing_state must be a bool")
        if self.state_path:
            self.state_path = str(_resolve_state_path(
                self.state_path,
                require_existing=self.require_existing_state,
                label="keeper"))
        # Constructor parameters are capped like loaded state: an
        # arbiter whose max_fence exceeds the fence cap, or a
        # fence_token above the effective cap, is corrupt/forged
        # input, not a deployment to adopt.
        if self.arbiter is not None:
            raw_cap = getattr(self.arbiter, "max_fence", None)
            if raw_cap is not None and (
                    isinstance(raw_cap, bool)
                    or not isinstance(raw_cap, int)
                    or not 1 <= raw_cap <= MAX_FENCE_COUNTER):
                raise ValueError(
                    "arbiter.max_fence must be an int in "
                    f"[1, {MAX_FENCE_COUNTER}]")
        if self.fence_token is not None and (
                isinstance(self.fence_token, bool)
                or not isinstance(self.fence_token, int)
                or not 0 <= self.fence_token <= self._fence_cap()):
            raise ValueError(
                "fence_token must be an int in "
                f"[0, {self._fence_cap()}] or None")
        with self._lock, self._flock():
            self._load_from_disk(initial=True)

    def _load_from_disk(self, *, initial: bool = False) -> None:
        """Reload persisted state.  MUST be called under _flock before
        every read-modify-write: two keeper processes sharing a
        state_path (overlapping cron, rolling restart) otherwise
        re-execute finished ticks, accept replayed heartbeats and
        overwrite each other's ledgers from stale memory.

        Missing-file semantics: missing at construction = new
        deployment (created immediately); disappearing later raises
        instead of silently resetting the ledger/heartbeats, which
        would re-execute ticks and accept replays.
        """
        if not self.state_path:
            return
        if not Path(self.state_path).exists():
            if initial:
                self._persist()
                self._state_established = True
                return
            if self._state_established:
                raise RuntimeError(
                    "keeper state file disappeared; refusing to reset "
                    "the tick ledger / heartbeat state")
            return
        data = _loads_strict(_read_state_text(self.state_path))
        # Rebuilt from the schema (unknown keys, deeply nested
        # junk included, stripped); commit only after every field
        # validated, so a corrupt file leaves memory untouched.
        state = _normalize_keeper_state(data, fence_cap=self._fence_cap())
        self._last_heartbeat = {
            mid: Heartbeat(**hb)
            for mid, hb in state["heartbeats"].items()}
        self._executed_ticks = state["executed_ticks"]
        self._tick_seq = state["tick_seq"]
        self._pending_intent = state["pending_intent"]
        self._retired_boots = state["retired_boots"]
        self._state_established = True

    @staticmethod
    def _pruned_ticks(ticks: dict, *, now: Optional[float] = None) -> dict:
        """Age (7 d) + capacity + byte-bounded ledger prune.

        Capacity must cover the retention at a realistic tick
        rate (see MAX_EXECUTED_TICKS); the byte bound keeps
        long tick ids from outgrowing the 1 MiB state cap.
        Future timestamps past the skew allowance are dropped
        here only for in-memory callers -- on-disk future
        entries are corrupt and rejected in normalize."""
        moment = time.time() if now is None else now
        cutoff = moment - EXECUTED_TICK_RETENTION_SECONDS
        kept = {k: v for k, v in ticks.items()
                if cutoff <= v <= moment + MAX_FUTURE_SKEW_SECONDS}
        if len(kept) <= MAX_EXECUTED_TICKS and \
                sum(len(k) + 32 for k in kept) <= 768 * 1024:
            return kept
        ordered = sorted(kept.items(), key=lambda kv: kv[1])
        ordered = ordered[-MAX_EXECUTED_TICKS:]
        total = sum(len(k) + 32 for k, _ in ordered)
        drop = 0
        while total > 768 * 1024 and drop < len(ordered):
            total -= len(ordered[drop][0]) + 32
            drop += 1
        return dict(ordered[drop:])

    def _state_payload(self, *, heartbeats=None, executed=None, tick_seq=None,
                       pending="__keep__", retired=None) -> dict:
        # The intent is rebuilt from its schema at the persist
        # boundary too: whatever reached memory (load already
        # normalises, execute builds it clean), unknown keys --
        # deeply nested junk included -- never reach disk, and a
        # malformed intent raises instead of being written corrupt.
        raw_pending = self._pending_intent if pending == "__keep__" else pending
        return {
            "heartbeats": {m: vars(h) for m, h in
                           (self._last_heartbeat if heartbeats is None else heartbeats).items()},
            "executed_ticks": self._pruned_ticks(
                self._executed_ticks if executed is None else executed),
            "tick_seq": self._tick_seq if tick_seq is None else tick_seq,
            "pending_intent": _normalize_pending_intent(raw_pending),
            "retired_boots": {m: list(b) for m, b in
                              (self._retired_boots if retired is None
                               else retired).items()},
        }

    def _persist(self, payload: Optional[dict] = None) -> None:
        # Prune even without a state_path: a long-lived in-memory
        # keeper must not grow the tick ledger without bound.
        self._executed_ticks = self._pruned_ticks(self._executed_ticks)
        if not self.state_path:
            return
        _atomic_write_json(Path(self.state_path),
                           payload if payload is not None else self._state_payload())

    def _flock(self):
        return _file_lock(Path(self.state_path)) if self.state_path else contextlib.nullcontext()

    def plan(
        self,
        *,
        api_ok: bool,
        states: dict[str, Optional[str]],
        duty_id: str,
        next_duty_id: Optional[str],
        minutes_into_shift: float,
        eff_duty: float,
        minutes_until_handover: float,
        prev_duty_id: Optional[str] = None,
        minutes_since_handover: Optional[float] = None,
        suspend_after_minutes: float = 5.0,
        fleet_ids: Optional[Sequence[str]] = None,
        cover_candidate_ids: Optional[Sequence[str]] = None,
        run_minutes: Optional[Mapping[str, float]] = None,
        run_cap_minutes: Optional[float] = None,
        pad_minutes: float = 15.0,
        serving_id: Optional[str] = None,
        serving_confirmed: bool = False,
        minutes_since_serving_switch: Optional[float] = None,
        recently_suspended_ids: Optional[Sequence[str]] = None,
        cover_excluded_ids: Optional[Sequence[str]] = None,
        states_age_seconds: Optional[float] = None,
        max_states_age_seconds: float = 300.0,
    ) -> list[KeeperDecision]:
        """Pure Fail-Closed planning.  See class docstring for the
        wake priority order and the serving-aware retire suspend.

        ``fleet_ids`` (optional, for compatibility with older
        callers): when given, ``states`` must cover exactly the
        fleet and duty/next/prev must belong to it -- a missing
        machine is Fail-Closed, never read as "probably asleep".
        ``cover_candidate_ids`` orders fallback cover machines when
        the next duty is known unavailable; by default candidates
        are the other machines in ``states`` order with the previous
        duty last.  ``run_minutes`` + ``run_cap_minutes`` enable PAD
        early handover (duty run >= cap - ``pad_minutes``), and the
        same PAD line on a cover serving machine triggers a relief
        wake when the rotation duty cannot relieve it itself.
        ``cover_excluded_ids`` are fault-excluded candidates:
        skipped while any other cover exists, usable only as a
        last-resort emergency/PAD relief.  ``states_age_seconds``
        is the TOCTOU guard: a state snapshot older than
        ``max_states_age_seconds`` plans nothing.
        """
        if api_ok is not True:
            return [KeeperDecision("none", None, "api_unknown_fail_closed")]
        if states_age_seconds is not None and (
                not _finite_number(states_age_seconds)
                or not _finite_number(max_states_age_seconds)
                or not 0 <= states_age_seconds
                <= max_states_age_seconds
                or max_states_age_seconds <= 0):
            return [KeeperDecision(
                "none", None, "stale_state_fail_closed")]
        # Fail-Closed on malformed inputs instead of crashing the
        # tick (TypeError on None/NaN comparisons) or acting on them.
        _nums = [minutes_into_shift, eff_duty, minutes_until_handover,
                 suspend_after_minutes, self.prewarm_minutes, pad_minutes]
        if minutes_since_handover is not None:
            _nums.append(minutes_since_handover)
        if run_cap_minutes is not None:
            _nums.append(run_cap_minutes)
        if minutes_since_serving_switch is not None:
            _nums.append(minutes_since_serving_switch)
        invalid = [KeeperDecision("none", None, "invalid_input_fail_closed")]
        if (not isinstance(duty_id, str) or not duty_id
                or not isinstance(states, dict) or duty_id not in states
                or any(not isinstance(k, str) or not k
                       or v not in KNOWN_STATES + (None,)
                       for k, v in states.items())
                or any(not _finite_number(v) for v in _nums)
                or not 0 < eff_duty <= MAX_TIMING_MINUTES
                or not 0 <= minutes_into_shift <= 1_000_000
                or abs(minutes_until_handover) > 1_000_000
                or not 0 <= suspend_after_minutes <= MAX_TIMING_MINUTES
                or not 0 <= pad_minutes <= MAX_TIMING_MINUTES
                or (minutes_since_handover is not None
                    and not 0 <= minutes_since_handover <= 1_000_000)
                or (run_cap_minutes is not None
                    and not 0 < run_cap_minutes <= MAX_TIMING_MINUTES)
                or (next_duty_id is not None
                    and (not isinstance(next_duty_id, str)
                         or not next_duty_id
                         or next_duty_id not in states))
                or (prev_duty_id is not None
                    and (not isinstance(prev_duty_id, str)
                         or not prev_duty_id
                         or prev_duty_id not in states))
                or not isinstance(serving_confirmed, bool)
                or (serving_id is not None
                    and (not isinstance(serving_id, str) or not serving_id
                         or serving_id not in states))
                or (minutes_since_serving_switch is not None
                    and not 0 <= minutes_since_serving_switch
                    <= 1_000_000)):
            return invalid
        if recently_suspended_ids is not None:
            if (isinstance(recently_suspended_ids, (str, bytes))
                    or not isinstance(recently_suspended_ids, Sequence)
                    or any(not isinstance(m, str) or not m
                           or m not in states
                           for m in recently_suspended_ids)
                    or len(set(recently_suspended_ids))
                    != len(recently_suspended_ids)):
                return invalid
        recently_suspended = set(recently_suspended_ids or ())
        if cover_excluded_ids is not None:
            if (isinstance(cover_excluded_ids, (str, bytes))
                    or not isinstance(cover_excluded_ids, Sequence)
                    or any(not isinstance(m, str) or not m
                           or m not in states
                           for m in cover_excluded_ids)
                    or len(set(cover_excluded_ids))
                    != len(cover_excluded_ids)
                    or duty_id in cover_excluded_ids):
                return invalid
        cover_excluded = set(cover_excluded_ids or ())
        if run_minutes is not None:
            if (not isinstance(run_minutes, Mapping)
                    or run_cap_minutes is None
                    or any(not isinstance(k, str) or k not in states
                           or not _finite_number(v)
                           or not 0 <= v <= 1_000_000
                           for k, v in run_minutes.items())):
                return invalid
        if fleet_ids is not None:
            if (isinstance(fleet_ids, (str, bytes))
                    or not isinstance(fleet_ids, Sequence)
                    or len(fleet_ids) < 2
                    or any(not isinstance(m, str) or not m for m in fleet_ids)
                    or len(set(fleet_ids)) != len(fleet_ids)
                    or set(states) != set(fleet_ids)
                    or duty_id not in fleet_ids
                    or (next_duty_id is not None
                        and next_duty_id not in fleet_ids)
                    or (prev_duty_id is not None
                        and prev_duty_id not in fleet_ids)):
                return invalid
        if cover_candidate_ids is not None:
            if (isinstance(cover_candidate_ids, (str, bytes))
                    or not isinstance(cover_candidate_ids, Sequence)
                    or any(not isinstance(m, str) or not m
                           for m in cover_candidate_ids)
                    or len(set(cover_candidate_ids)) != len(cover_candidate_ids)
                    or duty_id in cover_candidate_ids
                    or any(m not in states
                           for m in cover_candidate_ids)
                    or (fleet_ids is not None and any(
                        m not in fleet_ids for m in cover_candidate_ids))):
                return invalid
            candidates = list(cover_candidate_ids)
        else:
            # Rotation order as given by states, previous duty last:
            # it just handed over, so prefer a fully-rested machine.
            candidates = [m for m in states
                          if m not in (duty_id, next_duty_id, prev_duty_id)]
            if (prev_duty_id is not None
                    and prev_duty_id not in (duty_id, next_duty_id)
                    and prev_duty_id in states):
                candidates.append(prev_duty_id)

        decisions: list[KeeperDecision] = []
        duty_state = states.get(duty_id)
        if next_duty_id == duty_id:
            next_duty_id = None  # config guard: duty is not its own cover
        next_state = states.get(next_duty_id) if next_duty_id else None
        # The next duty is a usable wake target only when known
        # suspended; cover fallback requires it to be KNOWN
        # unavailable (cooldown/down) or absent -- unknown (None /
        # missing) might be serving, so Fail-Closed.
        next_unavailable = (next_duty_id is None
                            or next_state in ("cooldown", "down"))

        # Actual serving machine (entry target / cover), when the
        # caller knows it.  serving_ok requires the caller's
        # confirmation (running + app-ready in handover mode) AND
        # the observed state running -- either alone is not enough
        # to retire the outgoing machine.
        serving_state = states.get(serving_id) if serving_id else None
        serving_ok = bool(serving_id is not None and serving_confirmed
                          and serving_state == "running")
        serving_run = (run_minutes.get(serving_id)
                       if run_minutes is not None and serving_id else None)
        serving_pad_due = bool(
            serving_ok and serving_id != duty_id
            and serving_run is not None
            and should_pad_handover(serving_run, run_cap_minutes,
                                    pad_minutes))
        # A confirmed cover serving below its PAD line needs no
        # relief wake: waking another cover now would switch
        # serving prematurely and align run clocks.  Unknown run
        # length does not suppress (relief may be urgent); the
        # serving guard + hysteresis still prevent jitter.
        serving_cover_healthy = bool(
            serving_ok and serving_id != duty_id
            and serving_run is not None and not serving_pad_due)

        def cover_candidate(allow_recent: bool = False,
                            allow_excluded: bool = False) -> Optional[str]:
            for mid in candidates:
                if (mid != next_duty_id and mid != serving_id
                        and states.get(mid) == "suspended"
                        and (allow_recent
                             or mid not in recently_suspended)
                        and (allow_excluded
                             or mid not in cover_excluded)):
                    return mid
            return None

        def emergency_cover_candidate() -> Optional[str]:
            # Hysteresis/exclusion yield to availability in
            # tiers: rested candidate, then fault-excluded,
            # then (only when nobody is confirmed serving) a
            # just-suspended machine as last resort.  Tiering
            # is what stops candidate oscillation: a flapping
            # excluded/recent machine is never preferred over
            # a rested one, tick after tick.
            cand = cover_candidate()
            if cand is None:
                cand = cover_candidate(allow_excluded=True)
            if cand is None and not serving_ok:
                cand = cover_candidate(
                    allow_recent=True, allow_excluded=True)
            return cand

        def serving_pad_relief() -> Optional[KeeperDecision]:
            """Relief wake for a cover serving at its PAD line."""
            # Inside the prewarm window the incoming duty is the
            # natural relief; otherwise a rested cover candidate
            # continues the rotation past the serving cover, then
            # the suspended rotation duty itself, then next duty.
            if (minutes_until_handover <= self.prewarm_minutes
                    and next_state == "suspended"
                    and next_duty_id != serving_id):
                return KeeperDecision(
                    "resume", next_duty_id, "serving_pad_early_handover")
            cand = cover_candidate()
            if cand is not None:
                return KeeperDecision(
                    "resume", cand,
                    "serving_pad_early_handover_cover_candidate")
            for mid in (duty_id, next_duty_id):
                if (mid is not None and mid != serving_id
                        and states.get(mid) == "suspended"):
                    return KeeperDecision(
                        "resume", mid, "serving_pad_early_handover")
            # Serving is about to hit its cap; an excluded or
            # just-suspended candidate is better than a
            # cooldown, and once it becomes serving the guard
            # protects it (no jitter).
            cand = cover_candidate(allow_excluded=True)
            if cand is None:
                cand = cover_candidate(
                    allow_recent=True, allow_excluded=True)
            if cand is not None:
                return KeeperDecision(
                    "resume", cand,
                    "serving_pad_early_handover_cover_candidate")
            return None

        # Next duty running but already at the PAD line (externally
        # woken / crawler): letting it take over means it cools down
        # almost immediately.  A known-suspended cover candidate is
        # the better wake target when run data is available.
        next_near_cap = bool(
            next_state == "running" and run_minutes is not None
            and run_minutes.get(next_duty_id) is not None
            and should_pad_handover(run_minutes[next_duty_id],
                                    run_cap_minutes, pad_minutes))
        cover_fallback_ok = next_unavailable or next_near_cap

        # Probe the duty machine only inside its effective-duty window.
        if may_touch(
            duty_state,
            api_ok=api_ok,
            is_duty=True,
            minutes_into_shift=minutes_into_shift,
            eff_duty=eff_duty,
            state_age_seconds=states_age_seconds,
            max_state_age_seconds=max_states_age_seconds,
        ):
            decisions.append(KeeperDecision("probe", duty_id, "duty_in_eff_window"))

        # Exactly one wake per tick, chosen by priority.  Waking two
        # machines aligns their run clocks -- the accident this kit
        # exists to prevent.
        wake: Optional[KeeperDecision] = None
        if serving_pad_due and duty_state in ("running", "suspended"):
            # The cover actually serving is at its PAD line while
            # the rotation duty is superseded (running) or suspended:
            # duty-keyed prewarm/PAD/cold-start branches would not
            # switch serving in time, so relieve the serving machine
            # directly.  Duty down/cooldown is handled by the
            # emergency branch below, which already switches serving.
            wake = serving_pad_relief()
        elif serving_cover_healthy:
            # Confirmed cover serving below its PAD line: no
            # emergency/PAD cover wake (that would switch serving
            # prematurely).  Only prepare the next duty inside its
            # prewarm window; the entry layer keeps pointing at the
            # cover until the rotation catches up.
            if (0.0 <= minutes_until_handover <= self.prewarm_minutes
                    and next_state == "suspended"
                    and next_duty_id != serving_id):
                wake = KeeperDecision("resume", next_duty_id,
                                      "scheduled_prewarm")
        elif duty_state in ("down", "cooldown"):
            # Emergency cover.  Unknown duty state (None) does not
            # trigger this: Fail-Closed.
            if next_state == "suspended" and next_duty_id != serving_id:
                wake = KeeperDecision("resume", next_duty_id,
                                      "duty_unavailable_cover")
            elif cover_fallback_ok:
                cand = emergency_cover_candidate()
                if cand is not None:
                    wake = KeeperDecision("resume", cand,
                                          "duty_unavailable_cover_candidate")
        if wake is None and duty_state == "running":
            if 0.0 <= minutes_until_handover <= self.prewarm_minutes:
                # Scheduled prewarm resume is an explicit action, not
                # a probe.  Only inside the prewarm window, and only
                # a machine known to be suspended (never guess).
                if next_state == "suspended":
                    wake = KeeperDecision("resume", next_duty_id,
                                          "scheduled_prewarm")
                elif cover_fallback_ok and not (
                        serving_ok and serving_id != duty_id):
                    cand = cover_candidate()
                    if cand is not None:
                        wake = KeeperDecision("resume", cand,
                                              "prewarm_cover_candidate")
            elif minutes_until_handover < 0.0:
                # Late prewarm: handover time already passed (window
                # missed during an API outage) but duty still running.
                # Resume the incoming machine now instead of waiting
                # for duty to hit its cap and cool down.
                if next_state == "suspended":
                    wake = KeeperDecision("resume", next_duty_id,
                                          "late_prewarm_missed_window")
                elif cover_fallback_ok and not (
                        serving_ok and serving_id != duty_id):
                    cand = cover_candidate()
                    if cand is not None:
                        wake = KeeperDecision(
                            "resume", cand, "late_prewarm_cover_candidate")
            if wake is None and run_minutes is not None:
                # PAD early handover: the duty machine's continuous
                # run is about to hit the cap (e.g. its cap tier is
                # lower than the rotation assumed, or it was woken
                # externally before its shift).  Wake the incoming
                # machine now; the entry layer switches serving to
                # it (runtime cover activation), and the superseded
                # duty is retired after drain (below).  If a cover
                # is already confirmed serving, duty PAD must not
                # wake yet another machine -- serving PAD relief
                # above owns that case.
                duty_run = run_minutes.get(duty_id)
                if duty_run is not None and should_pad_handover(
                        duty_run, run_cap_minutes, pad_minutes) and not (
                        serving_ok and serving_id != duty_id):
                    if next_state == "suspended":
                        wake = KeeperDecision("resume", next_duty_id,
                                              "pad_early_handover")
                    elif cover_fallback_ok:
                        cand = cover_candidate()
                        if cand is not None:
                            wake = KeeperDecision(
                                "resume", cand,
                                "pad_early_handover_cover_candidate")
        if wake is None and duty_state in ("suspended", "down"):
            # Cold start / liveness: the duty machine itself is known
            # suspended/down and nobody else is running.  Resuming
            # the *duty* machine is not touching a resting machine --
            # without this, a missed prewarm window (e.g. API outage)
            # leaves every machine suspended and plan() returns
            # "none" forever.  Fail-Closed: ONLY when the next duty
            # is known non-running (or absent) AND no other machine
            # is running AND no state is unknown.
            others_known_idle = all(
                st in ("suspended", "cooldown", "down")
                for mid, st in states.items() if mid != duty_id)
            if (others_known_idle
                    and (next_duty_id is None
                         or next_state in ("suspended", "cooldown", "down"))):
                # Duty suspended inside its prewarm window with the
                # next duty suspended: prewarm above only fires when
                # duty is running, so cold-start duty here would wake
                # duty while next is about to take over.  Prefer
                # waking the next duty in that window.
                if (duty_state == "suspended"
                        and minutes_until_handover <= self.prewarm_minutes
                        and next_state == "suspended"):
                    wake = KeeperDecision(
                        "resume", next_duty_id,
                        "scheduled_prewarm"
                        if minutes_until_handover >= 0
                        else "late_prewarm_missed_window")
                elif (duty_state == "suspended"
                        and minutes_until_handover <= self.prewarm_minutes
                        and cover_fallback_ok
                        and (cold_cand := cover_candidate()) is not None):
                    wake = KeeperDecision(
                        "resume", cold_cand,
                        "prewarm_cover_candidate"
                        if minutes_until_handover >= 0
                        else "late_prewarm_cover_candidate")
                elif duty_state == "suspended":
                    wake = KeeperDecision("resume", duty_id,
                                          "duty_suspended_cold_start")
                elif next_state == "suspended":
                    # Duty down + next suspended was handled as cover
                    # above; reaching here means cover was suppressed
                    # (should not happen) -- keep single-wake anyway.
                    wake = KeeperDecision("resume", next_duty_id,
                                          "duty_unavailable_cover")
                else:
                    wake = KeeperDecision("start", duty_id,
                                          "duty_down_cold_start")
        if wake is None and serving_pad_due:
            # Duty down/cooldown but the emergency branch found no
            # usable target (e.g. next running near cap, candidate
            # just suspended): relieve the serving cover directly.
            wake = serving_pad_relief()
        if wake is not None:
            decisions.append(wake)

        # Retire suspend: the outgoing machine must be actively
        # suspended after handover + drain, or it keeps its run
        # clock accumulating ("fake sleep"), aligns with the new
        # serving machine, and eventually cools down at its cap.
        # Serving-aware (caller passed serving_id): once the actual
        # serving machine is confirmed (running, and app-ready in
        # handover mode) and the drain since the entry/serving
        # switch elapsed, suspend the superseded machine(s) -- the
        # previous duty while a cover serves, and/or the rotation
        # duty itself after a PAD/cover early handover whose
        # boundary is still far away.  Never suspend the serving
        # machine; never retire anyone while serving is unconfirmed
        # (that can leave ZERO machines serving).  With a 2-machine
        # pool the previous duty IS the next duty: suspend it anyway
        # (prewarm will resume it), unless its prewarm window is near.
        # Legacy callers (no serving_id) keep the boundary-anchored
        # post-handover suspend gated on a running duty.
        prev_running = (
            prev_duty_id is not None
            and prev_duty_id != duty_id
            and states.get(prev_duty_id) == "running")
        boundary_drained = (
            minutes_since_handover is not None
            and minutes_since_handover >= suspend_after_minutes
            and minutes_until_handover > self.prewarm_minutes)
        if serving_id is not None and not serving_ok:
            if prev_running and prev_duty_id != serving_id \
                    and boundary_drained:
                # Surface it instead of acting: the new serving
                # machine is not confirmed yet.
                decisions.append(KeeperDecision(
                    "none", prev_duty_id,
                    "post_handover_suspend_skipped_serving_not_confirmed"))
        elif serving_ok:
            drain_ok = (
                minutes_since_serving_switch is not None
                and minutes_since_serving_switch >= suspend_after_minutes)
            if prev_running and prev_duty_id != serving_id:
                if serving_id == duty_id:
                    # Normal handover: boundary drain AND entry/
                    # serving switch drain (a delayed entry push
                    # delays the suspend; unknown switch time
                    # blocks Fail-Closed).
                    if boundary_drained and drain_ok:
                        decisions.append(KeeperDecision(
                            "suspend", prev_duty_id,
                            "post_handover_suspend"))
                elif drain_ok and not (
                        prev_duty_id == next_duty_id
                        and minutes_until_handover <= self.prewarm_minutes):
                    decisions.append(KeeperDecision(
                        "suspend", prev_duty_id,
                        "cover_serving_retire_suspend"))
            if (duty_state == "running" and duty_id != serving_id
                    and drain_ok):
                # Superseded rotation duty (PAD/cover early
                # handover): serving already switched and drained,
                # so suspend it now instead of at the far boundary
                # -- by then it would have hit its cap and cooled
                # down, which is the degraded cycle this fixes.
                decisions.append(KeeperDecision(
                    "suspend", duty_id, "serving_switch_retire_suspend"))
            if drain_ok and run_minutes is not None:
                # The superseded serving machine is not always the
                # prev/duty: after a cover switch at a boundary it
                # can be the next duty (its shift is still far, its
                # run clock is at the PAD line).  Retire any other
                # known-running machine at the PAD line once serving
                # switched and drained -- except an incoming next
                # duty inside its prewarm window, whose short run
                # is intentional preparation.  Fresh/resting
                # machines below the PAD line are left alone.
                already = {d.machine_id for d in decisions
                           if d.action == "suspend"}
                for mid, st in states.items():
                    if (st != "running" or mid == serving_id
                            or mid in already
                            or (mid == next_duty_id
                                and minutes_until_handover
                                <= self.prewarm_minutes)):
                        continue
                    run = run_minutes.get(mid)
                    if run is not None and should_pad_handover(
                            run, run_cap_minutes, pad_minutes):
                        decisions.append(KeeperDecision(
                            "suspend", mid,
                            "serving_switch_retire_suspend"))
        elif prev_running and boundary_drained:
            if duty_state == "running":
                decisions.append(
                    KeeperDecision("suspend", prev_duty_id, "post_handover_suspend")
                )
            else:
                # Never suspend the outgoing machine before the new
                # duty is confirmed running: that can leave ZERO
                # machines serving.  Surface it instead of acting.
                decisions.append(KeeperDecision(
                    "none", prev_duty_id,
                    "post_handover_suspend_skipped_duty_not_running"))

        # Deliberately absent: probing, resuming or suspending resting
        # machines.  Resting machines are left alone to idle-pause.
        seen: set[tuple[str, Optional[str]]] = set()
        unique: list[KeeperDecision] = []
        for d in decisions:
            key = (d.action, d.machine_id)
            if key not in seen:
                seen.add(key); unique.append(d)
        decisions = unique
        if not decisions:
            # Multi-machine continuous fault: duty known
            # down/cooldown, nobody confirmed serving, and no
            # wake target exists -- surface that explicitly
            # instead of a bland nothing_due an operator (or
            # alert rule) cannot distinguish from healthy idle.
            reason = ("no_cover_available"
                      if duty_state in ("down", "cooldown")
                      and not serving_ok else "nothing_due")
            decisions.append(KeeperDecision("none", None, reason))
        return decisions

    def execute(self, decisions: list[KeeperDecision], *, api_ok: bool,
                tick_id: Optional[str] = None,
                max_duration_seconds: Optional[float] = None) -> list[str]:
        """Execute decisions; refuses everything unless ``api_ok`` is
        exactly True.

        Safety contract, regardless of what the caller passes:
        * action whitelist (none/probe/resume/suspend/start); anything
          else is reported ``invalid:...`` and never executed;
        * at most ONE wake (resume/start) per tick -- extra wakes are
          reported ``skipped_extra_wake:...``;
        * every write is preceded by a live state re-check and only
          runs from its expected pre-state (resume: suspended,
          start: down, suspend: running); already-at-target and
          wrong-state writes are skipped, unknown state is skipped
          Fail-Closed;
        * if the wake fails or is skipped, suspends in the same tick
          are skipped too (never suspend the outgoing machine when
          the incoming one did not come up);
        * fencing: when an arbiter is configured, only the current
          holder/token may execute, re-validated before every write;
        * idempotency: pass a stable ``tick_id`` per logical tick;
          re-running the same tick is a no-op.  Intent is persisted
          before any platform call; if a crash left an intent, retry
          the SAME tick_id and recovery re-checks live state per
          action.  If recovery cannot determine live state, the
          intent is kept and the tick is NOT ledgered, so it stays
          retryable.  Probe-only ticks never overwrite or clear an
          unresolved intent from another tick.
        * hard duration budget: with ``max_duration_seconds``,
          no NEW platform call starts after the budget (a call
          already in flight cannot be safely interrupted, so
          adapters still need their own timeouts); a timed-out
          tick keeps its intent un-ledgered and retryable
          instead of starting suspends on stale information.
        """
        done: list[str] = []
        if tick_id is not None and (
                not isinstance(tick_id, str) or tick_id == ""
                or len(tick_id) > MAX_TICK_ID_CHARS):
            raise ValueError(
                "tick_id must be a non-empty string of at most "
                f"{MAX_TICK_ID_CHARS} chars or None")
        if max_duration_seconds is not None and (
                not _finite_number(max_duration_seconds)
                or not 0 < max_duration_seconds <= 3600):
            raise ValueError(
                "max_duration_seconds must be finite, > 0 and "
                "<= 3600 or None")
        if api_ok is not True:
            return done
        if not isinstance(decisions, (list, tuple)):
            raise ValueError("decisions must be a list of KeeperDecision")
        if len(decisions) > MAX_PENDING_ACTIONS:
            raise ValueError(
                f"decisions exceed {MAX_PENDING_ACTIONS} entries; "
                "refusing to execute an unbounded tick")
        deadline = (None if max_duration_seconds is None
                    else time.monotonic() + float(max_duration_seconds))
        with self._lock, self._flock():
            self._load_from_disk()  # cross-process: never act on stale memory
            if self.arbiter is not None:
                if self.fence_token is None or not self.arbiter.accept(
                        self.holder_id, self.fence_token):
                    return done  # stale coordinator: touch nothing
            if tick_id is not None and tick_id in self._executed_ticks:
                return done
            recovering = bool(tick_id and self._pending_intent
                              and self._pending_intent.get("tick_id") == tick_id)
            if recovering:
                # Replay the STORED intent, not whatever decisions
                # the caller happened to pass on retry.
                raw = [KeeperDecision(str(a), m, str(r)) for a, m, r
                       in self._pending_intent.get("actions", [])]
            else:
                raw = list(decisions)
            # Whitelist + dedupe + single-wake normalization.  Invalid
            # or extra-wake decisions are reported, never executed,
            # and never written into the intent.
            uniq: list[KeeperDecision] = []
            seen: set[tuple[str, Optional[str]]] = set()
            wake_seen = False
            for d in raw:
                action = getattr(d, "action", None)
                machine_id = getattr(d, "machine_id", None)
                reason = getattr(d, "reason", "")
                if (action not in ACTION_WHITELIST
                        or not isinstance(reason, str) or len(reason) > 512
                        or (action != "none" and (
                            not isinstance(machine_id, str)
                            or not machine_id or len(machine_id) > 128))
                        or (action == "none" and machine_id is not None
                            and (not isinstance(machine_id, str)
                                 or len(machine_id) > 128))):
                    done.append(
                        f"invalid:{action}:{machine_id}:"
                        f"{str(reason)[:128]}")
                    continue
                if (action, machine_id) in seen:
                    continue
                seen.add((action, machine_id))
                if action in WAKE_ACTIONS:
                    if wake_seen:
                        done.append(
                            f"skipped_extra_wake:{action}:{machine_id}:{reason}")
                        continue
                    wake_seen = True
                uniq.append(KeeperDecision(action, machine_id, reason))
            has_writes = any(d.action in WAKE_ACTIONS + ("suspend",)
                             for d in uniq)
            # An unresolved intent from another tick must never be
            # silently overwritten: the caller must retry THAT tick
            # (recovery re-checks live state) before new write work
            # runs.  Probe-only ticks may still run and must leave
            # the intent untouched.
            if (self._pending_intent and not recovering and has_writes):
                return [f"pending_intent_unresolved:"
                        f"{self._pending_intent.get('tick_id')}"]
            # Wakes before suspends, whatever order the caller used:
            # the incoming machine must be up before the outgoing
            # one is suspended.
            ordered = ([d for d in uniq if d.action == "probe"]
                       + [d for d in uniq if d.action in WAKE_ACTIONS]
                       + [d for d in uniq if d.action == "suspend"]
                       + [d for d in uniq if d.action == "none"])
            if tick_id is not None and not recovering and has_writes:
                # Crash-atomicity: persist intent BEFORE any platform
                # call (disk first, then commit memory -- a failed
                # write leaves both untouched).
                new_seq = self._tick_seq + 1
                if new_seq > MAX_SEQ_COUNTER:
                    raise ValueError(
                        "corrupt keeper state; tick_seq counter "
                        f"exhausted at cap {MAX_SEQ_COUNTER}; refusing "
                        "to allocate a seq above the cap -- inspect/"
                        "rotate the keeper state manually")
                intent = {
                    "tick_id": tick_id, "seq": new_seq,
                    "actions": [[d.action, d.machine_id, d.reason]
                                for d in ordered],
                    "at": time.time()}
                intent["digest"] = _pending_intent_digest(
                    intent["tick_id"], new_seq,
                    intent["actions"], intent["at"])
                self._persist(self._state_payload(tick_seq=new_seq, pending=intent))
                self._tick_seq, self._pending_intent = new_seq, intent
            wake_failed = False
            recovery_unknown = False
            timed_out = False
            for d in ordered:
                if d.machine_id is None or d.action == "none":
                    continue
                if deadline is not None \
                        and time.monotonic() >= deadline:
                    timed_out = True
                    done.append(
                        f"timeout:{d.action}:{d.machine_id}:{d.reason}")
                    break
                # Re-validate fencing before EVERY write: a slow first
                # action may span another coordinator taking a newer
                # token; stale-token writes must stop mid-tick.
                if self.arbiter is not None and d.action in WAKE_ACTIONS + ("suspend",):
                    if self.fence_token is None or not self.arbiter.accept(
                            self.holder_id, self.fence_token):
                        done.append(f"fenced:{d.action}:{d.machine_id}:{d.reason}")
                        if d.action in WAKE_ACTIONS:
                            wake_failed = True
                        break
                if d.action == "suspend" and wake_failed:
                    done.append(
                        f"skipped_suspend_after_wake_failure:"
                        f"{d.machine_id}:{d.reason}")
                    continue
                try:
                    if d.action == "probe":
                        state = self.client.get_state(d.machine_id)
                        if state not in KNOWN_STATES:
                            done.append(f"error:probe:{d.machine_id}:{d.reason}")
                        else:
                            done.append(f"probe:{d.machine_id}:{state}:{d.reason}")
                        continue
                    # Live pre-state re-check before every write.
                    try:
                        live = self.client.get_state(d.machine_id)
                    except Exception:
                        live = None
                    if live not in KNOWN_STATES:
                        # Unknown: touch nothing.  During recovery the
                        # action may already have been applied before
                        # the crash, so keep the intent un-ledgered
                        # and retryable; on a fresh tick nothing was
                        # attempted for this machine and the next tick
                        # re-plans from fresh state.
                        if recovering:
                            recovery_unknown = True
                            done.append(
                                f"recover_unknown:{d.action}:"
                                f"{d.machine_id}:{d.reason}")
                        else:
                            done.append(
                                f"skip_unknown_state:{d.action}:"
                                f"{d.machine_id}:{d.reason}")
                        if d.action in WAKE_ACTIONS:
                            wake_failed = True
                        continue
                    if (d.action in WAKE_ACTIONS and live == "running") or \
                       (d.action == "suspend" and live == "suspended"):
                        done.append(f"already:{d.action}:{d.machine_id}:{d.reason}")
                        continue
                    expected = {"resume": "suspended", "start": "down",
                                "suspend": "running"}[d.action]
                    if live != expected:
                        prefix = "skip_recover" if recovering else "skip_precheck"
                        done.append(
                            f"{prefix}:{d.action}:{d.machine_id}:{live}:{d.reason}")
                        if d.action in WAKE_ACTIONS:
                            wake_failed = True
                        continue
                    if d.action == "resume":
                        self.client.resume(d.machine_id)
                    elif d.action == "suspend":
                        self.client.suspend(d.machine_id)
                    elif d.action == "start":
                        self.client.start(d.machine_id)
                except Exception:
                    done.append(f"error:{d.action}:{d.machine_id}:{d.reason}")
                    if d.action in WAKE_ACTIONS:
                        wake_failed = True
                    continue
                done.append(f"{d.action}:{d.machine_id}:{d.reason}")
            if tick_id is not None and not recovery_unknown \
                    and not timed_out:
                # Ledger the tick.  Clear the intent only if it is
                # this tick's (recovery or just-created); a probe-only
                # tick must preserve another tick's unresolved intent.
                new_ticks = dict(self._executed_ticks)
                new_ticks[tick_id] = time.time()
                new_ticks = self._pruned_ticks(new_ticks)
                clear_intent = recovering or has_writes
                self._persist(self._state_payload(
                    executed=new_ticks,
                    pending=None if clear_intent else "__keep__"))
                self._executed_ticks = new_ticks
                if clear_intent:
                    self._pending_intent = None
            elif tick_id is None:
                self._executed_ticks = self._pruned_ticks(self._executed_ticks)
            # recovery_unknown / timed_out: intent kept, tick
            # not ledgered -- retrying the same tick_id
            # re-checks live state per action.
        return done

    def pending_intent_info(self) -> Optional[dict]:
        """Snapshot of the unresolved intent (or None), with age.

        The intent blocks new write ticks by design; this is
        the operator's window into WHAT is blocking and for
        how long, so a stuck intent is an alertable condition
        rather than a silent stall."""
        with self._lock, self._flock():
            self._load_from_disk()
            if not self._pending_intent:
                return None
            info = dict(self._pending_intent)
            info["actions"] = [list(a) for a in info.get("actions", [])]
            info["age_seconds"] = max(
                0.0, time.time() - float(info.get("at", 0)))
            return info

    def discard_pending_intent(self, expected_tick_id: str) -> bool:
        """Operator-confirmed discard of a stuck pending intent.

        Automatic expiry would be unsafe (the actions may have
        partially applied), so this is explicit: the caller
        must name the exact tick, having verified live state
        out of band.  The tick is LEDGERED as executed, so it
        can never replay later; new ticks then unblock.  The
        runtime's stale-intent path does the same on disk --
        this is the keeper-side equivalent for direct users."""
        if not isinstance(expected_tick_id, str) \
                or not expected_tick_id:
            return False
        with self._lock, self._flock():
            self._load_from_disk()
            if not self._pending_intent or \
                    self._pending_intent.get("tick_id") \
                    != expected_tick_id:
                return False
            new_ticks = dict(self._executed_ticks)
            new_ticks[expected_tick_id] = time.time()
            new_ticks = self._pruned_ticks(new_ticks)
            self._persist(self._state_payload(
                executed=new_ticks, pending=None))
            self._executed_ticks = new_ticks
            self._pending_intent = None
            return True

    def observe_heartbeat(self, hb: Heartbeat) -> bool:
        # A fence above the arbiter ceiling is corrupt/forged; storing
        # it would poison this machine's slot (every legitimate later
        # heartbeat would look stale by comparison).
        if (not isinstance(hb.machine_id, str) or not hb.machine_id
                or len(hb.machine_id) > 128
                or not isinstance(hb.boot_id, str) or not hb.boot_id
                or len(hb.boot_id) > 256
                or hb.state not in KNOWN_STATES
                or not _finite_number(hb.wall_ts) or hb.wall_ts < 0
                or not _finite_number(hb.monotonic_ts)
                or hb.monotonic_ts < 0):
            return False
        if (isinstance(hb.fence_token, bool)
                or not isinstance(hb.fence_token, int)
                or not 0 <= hb.fence_token <= self._fence_cap()):
            return False
        with self._lock, self._flock():
            self._load_from_disk()
            if self.arbiter is not None:
                # Require EXACTLY the current token, checked
                # under the keeper lock (same lock order as
                # execute): a forged future-but-in-range token
                # (e.g. max_fence-1) would otherwise poison the
                # slot so every real heartbeat afterwards looks
                # stale.  The arbiter is the sole issuer; peers
                # adopt via observe().
                cur_token, _holder = self.arbiter.current()
                if hb.fence_token != cur_token:
                    return False
            prev = self._last_heartbeat.get(hb.machine_id)
            if prev is None and len(self._last_heartbeat) \
                    >= MAX_HEARTBEATS:
                return False  # state-size guard, fail closed
            if prev is not None and hb.fence_token < prev.fence_token:
                return False
            if self.arbiter is None:
                # Without an arbiter to anchor the fence, cap jumps
                # (and first sight) so a forged far-future fence
                # cannot poison the slot.
                fence_ceiling = (prev.fence_token if prev is not None else 0) \
                    + MAX_FENCE_JUMP
                if hb.fence_token > fence_ceiling:
                    return False
            retired = frozenset(self._retired_boots.get(hb.machine_id, []))
            fresh = heartbeat_is_fresh(prev, hb, retired_boot_ids=retired)
            if fresh:
                new_heartbeats = dict(self._last_heartbeat)
                new_retired = {m: list(b) for m, b in self._retired_boots.items()}
                if prev is not None and prev.boot_id != hb.boot_id:
                    boots = new_retired.setdefault(hb.machine_id, [])
                    if prev.boot_id not in boots:
                        boots.append(prev.boot_id)
                    new_retired[hb.machine_id] = boots[-MAX_RETIRED_BOOTS:]
                new_heartbeats[hb.machine_id] = hb
                # Disk first, then commit memory (no tearing).  The
                # payload keeps any unresolved pending intent.
                self._persist(self._state_payload(
                    heartbeats=new_heartbeats, retired=new_retired))
                self._last_heartbeat, self._retired_boots = new_heartbeats, new_retired
            return fresh

class UnimplementedPlatformClient:
    """Placeholder client: wire this to your provider.

    Read any credential from an environment variable at call time.
    Do not hard-code credentials, machine ids, or URLs here.
    """

    def get_state(self, machine_id: str) -> str:
        raise NotImplementedError("implement against your provider API")

    def resume(self, machine_id: str) -> None:
        raise NotImplementedError("implement against your provider API")

    def suspend(self, machine_id: str) -> None:
        raise NotImplementedError("implement against your provider API")

    def start(self, machine_id: str) -> None:
        raise NotImplementedError("implement against your provider API")
