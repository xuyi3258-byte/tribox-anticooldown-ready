"""Patrol / alerting decision helpers (pure functions, no network).

These helpers encode generic lessons from operating a free-tier
rotation fleet: config-completeness checks, pending-push
reconciliation, per-signature alert deduplication, a just-woken
unreachable grace window, observation-only counters, and strict
status-enum parsing (including ``-stale`` variants).

Scope, stated plainly so nobody over-reads this module:

* Nothing here probes a machine, fetches a peer status, sends an
  alert, or persists state.  Callers supply observations they
  obtained through channels that are already allowed (in
  particular: never probe a resting machine to feed these
  helpers), act on the returned decision, and persist
  ``AlertDeduper`` / ``ObservationCounters`` state themselves
  (``to_dict`` / ``from_dict`` are provided for that).
* This module is **not wired into** the keeper tick
  (``src/runtime.py``) or the sentinel (``sentinel/worker.js``).
  It is a toolbox for a patrol/alerting layer you run beside the
  keeper; until you wire it in, it changes no runtime behaviour.
* Observation counters are observation only.  Do not branch
  takeover / handover logic on them; they exist so a human (or a
  later, separately reviewed change) can see how often a path is
  being hit before anyone decides it should mean something.
"""

from __future__ import annotations

import copy
import math
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping, Optional

__all__ = [
    "config_completeness",
    "may_probe_peer_status",
    "pending_reconcile_decision",
    "AlertDeduper",
    "unreachable_alert_decision",
    "ObservationCounters",
    "OBSERVATION_COUNTER_NAMES",
    "normalize_status",
    "parse_status_payload",
    "DEFAULT_WAKE_GRACE_SECONDS",
]

#: Default grace after a machine is woken before an
#: ``unreachable`` observation may raise an alert.  Tune it
#: together with your patrol interval (see
#: ``unreachable_alert_decision``); 180s is an example口径 from
#: one production fleet, not a platform guarantee.
DEFAULT_WAKE_GRACE_SECONDS = 180.0


def _is_finite_number(value: Any) -> bool:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    try:
        return math.isfinite(float(value))
    except OverflowError:
        return False


def _require_epoch(value: Any, name: str) -> float:
    if not _is_finite_number(value) or float(value) < 0:
        raise ValueError(f"{name} must be a finite epoch number >= 0")
    return float(value)


def _require_name(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    return value


# ---------------------------------------------------------------------------
# 1. Config completeness: roster vs receivers
# ---------------------------------------------------------------------------

def _receiver_is_valid(value: Any) -> bool:
    """A receiver entry is valid when it actually names somewhere
    to deliver to: a non-empty string, or a mapping carrying a
    non-empty ``endpoint`` / ``url`` / ``address`` string.  Empty
    strings, ``None``, booleans and empty mappings are present-
    but-useless entries and count as invalid, not as coverage."""
    if isinstance(value, str):
        return bool(value.strip())
    if isinstance(value, Mapping):
        for key in ("endpoint", "url", "address"):
            inner = value.get(key)
            if isinstance(inner, str) and inner.strip():
                return True
        return False
    return False


def config_completeness(expected_nodes: Iterable[str], self_id: str,
                        receivers: Mapping[str, Any]) -> dict[str, Any]:
    """Check one node's local view: roster vs receiver table.

    The failure this catches: the node roster lists every machine
    in the fleet, but the receiver table (where pushes/alerts for
    each peer are delivered) is missing one machine -- typically
    the most recently added one.  Everything else looks healthy,
    yet that peer can never be reached, and a patrol that only
    checks "is my own entry present" stays green forever.  The
    check must therefore be roster-wide, and a missing peer must
    surface as a persistent ``degraded`` condition, not a
    one-off log line.

    Each node runs this against its *own* config: self plus every
    peer receiver present and valid means not degraded; only a
    node whose own table lacks a peer (or itself) reports
    degraded.  A node cannot vouch for a peer's config -- the
    peer's own check does that.

    Returns ``{"degraded": bool, "missing": [...],
    "invalid": [...], "unknown": [...], "reasons": [...]}``
    with node lists in roster order (unknown receivers sorted).
    ``unknown`` receivers (entries for nodes not on the roster)
    also degrade: a stale entry usually means the roster and the
    table were edited in different places and one of them is
    behind.  Malformed argument *types* raise ``ValueError``;
    data problems are reported, not raised, so a patrol can
    alert on them instead of crashing.
    """
    _require_name(self_id, "self_id")
    if isinstance(expected_nodes, (str, bytes)) \
            or not isinstance(expected_nodes, Iterable):
        raise ValueError("expected_nodes must be an iterable of node ids")
    roster: list[str] = []
    for node in expected_nodes:
        _require_name(node, "expected_nodes entry")
        if node in roster:
            raise ValueError(f"expected_nodes has duplicate node {node!r}")
        roster.append(node)
    if not roster:
        raise ValueError("expected_nodes must not be empty")
    if not isinstance(receivers, Mapping):
        raise ValueError("receivers must be a mapping of node id -> receiver")
    for key in receivers:
        _require_name(key, "receivers key")

    missing = [n for n in roster if n not in receivers]
    invalid = [n for n in roster
               if n in receivers and not _receiver_is_valid(receivers[n])]
    unknown = sorted(n for n in receivers if n not in roster)
    reasons: list[str] = []
    if self_id not in roster:
        reasons.append("self_not_in_roster")
    if missing:
        reasons.append("missing_receivers")
    if invalid:
        reasons.append("invalid_receivers")
    if unknown:
        reasons.append("unknown_receivers")
    return {
        "degraded": bool(reasons),
        "missing": missing,
        "invalid": invalid,
        "unknown": unknown,
        "reasons": reasons,
    }


# ---------------------------------------------------------------------------
# 2. Pending-push reconciliation against the peer's own record
# ---------------------------------------------------------------------------

def may_probe_peer_status(*, peer_is_effective_duty: bool,
                          in_handover_window: bool) -> bool:
    """Whether fetching the peer's status endpoint is allowed at
    all right now: only while the peer is the effective duty
    machine, or inside a handover window where it is already
    awake.  Outside those, a status fetch is a probe of a resting
    machine -- it wakes the peer, resets its idle timer and
    aligns run clocks, which is the accident this kit exists to
    prevent.  When this returns False, do not fetch; keep the
    pending item and wait for an allowed window."""
    for name, value in (("peer_is_effective_duty", peer_is_effective_duty),
                        ("in_handover_window", in_handover_window)):
        if not isinstance(value, bool):
            raise ValueError(f"{name} must be a bool")
    return peer_is_effective_duty or in_handover_window


def _parse_generated_at(value: Any) -> Optional[float]:
    """Epoch seconds from a peer ``generatedAt``-style value, or
    ``None`` when it cannot be parsed unambiguously.

    Accepts finite epoch numbers and ISO-8601 strings carrying an
    explicit timezone (``Z`` or an offset).  Naive timestamps are
    rejected as unparseable: guessing a timezone can move the
    value by hours and clear a debt that was never delivered.
    Booleans, empty strings and other types are unparseable.
    """
    if _is_finite_number(value):
        return float(value) if float(value) >= 0 else None
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    epoch = parsed.astimezone(timezone.utc).timestamp()
    return epoch if epoch >= 0 else None


def pending_reconcile_decision(
        pending_epoch: Any, peer_generated_at: Any, *,
        peer_is_effective_duty: bool,
        in_handover_window: bool) -> dict[str, Any]:
    """Decide what to do with one undelivered ("pending") push
    before re-sending it.

    A push can be recorded as pending locally even though it
    actually landed -- the acknowledgement was lost, not the
    payload.  Blindly re-sending on every patrol round duplicates
    work and can re-apply stale state.  Instead, reconcile
    against the peer's own record of what it last received
    (its push records' ``generatedAt``):

    * peer ``generatedAt`` epoch >= the pending item's epoch:
      the peer already has this (or something newer) -- clear
      the debt, do not re-send (``action == "clear"``).
    * peer epoch < pending epoch: the peer really is behind --
      re-send (``action == "resend"``).
    * ``generatedAt`` missing/unparseable: **never clear on a
      parse failure** -- hold the debt and surface the parse
      problem (``action == "hold"``).  Clearing on garbage turns
      a format change into silent data loss.
    * peer not probeable (not effective duty, not in a handover
      window): hold without fetching anything, whatever values
      were passed in -- the gate is re-checked here so a caller
      bug cannot turn reconciliation into a resting-machine
      probe (``action == "hold"``,
      ``reason == "peer_not_probeable_do_not_touch"``).

    Both epochs must be in the same unit (epoch seconds
    recommended); this helper compares numbers as given and
    converts ISO-8601 ``peer_generated_at`` strings to epoch
    seconds, so a pending epoch recorded in milliseconds would
    miscompare against an ISO peer value.  Normalise units at
    the call site.
    """
    pending = _require_epoch(pending_epoch, "pending_epoch")
    if not may_probe_peer_status(
            peer_is_effective_duty=peer_is_effective_duty,
            in_handover_window=in_handover_window):
        return {"action": "hold",
                "reason": "peer_not_probeable_do_not_touch",
                "pending_epoch": pending, "peer_epoch": None}
    peer_epoch = _parse_generated_at(peer_generated_at)
    if peer_epoch is None:
        return {"action": "hold",
                "reason": "peer_generated_at_unparseable",
                "pending_epoch": pending, "peer_epoch": None}
    if peer_epoch >= pending:
        return {"action": "clear",
                "reason": "peer_already_has_newer_or_equal",
                "pending_epoch": pending, "peer_epoch": peer_epoch}
    return {"action": "resend", "reason": "peer_behind_pending",
            "pending_epoch": pending, "peer_epoch": peer_epoch}


# ---------------------------------------------------------------------------
# 3. Alert deduplication: one last_notified per signature
# ---------------------------------------------------------------------------

_ALERT_STATES = ("alerting", "healthy", "unchecked", "sleeping",
                 "unreachable")


class AlertDeduper:
    """Per-signature alert deduplication for a patrol loop.

    Each alert signature (object + fault kind + key state
    fingerprint -- see production-lessons #10: dedup by incident
    identity, never by rounding the clock) carries its own
    ``last_notified``.  Signatures are independent: one incident
    being notified never suppresses a different incident, and
    one incident recovering never clears another's state.

    ``observe(signature, state, now, detail=...)`` semantics:

    * ``state == "alerting"``: notify if this signature has not
      been notified yet, or if ``renotify_after_seconds`` is set
      and that interval has elapsed since ``last_notified``.
      Otherwise suppress (same incident, already told a human).
      The returned dict carries ``detail`` through so the alert
      message can say *what* is wrong, not just that something
      is.
    * ``state == "healthy"``: the only state that clears the
      signature.  Explicitly observed health ends the incident;
      a later fault is a new incident and notifies again.  With
      ``notify_recovery=True``, clearing a previously notified
      signature returns ``notify=True, recovery=True`` once.
    * ``state in ("unchecked", "sleeping", "unreachable")``:
      retain state, never notify, never clear.  "We did not
      check", "the machine is asleep on purpose" and "we could
      not reach it to check" are not evidence of health --
      clearing on them re-alerts the same incident next round,
      and notifying on them alerts on absence of evidence.
      (Unreachability *as the fault itself* goes through
      ``unreachable_alert_decision`` first; only its alert
      verdict becomes an ``"alerting"`` observation here.)

    A clock that moves backwards never triggers a re-notify.
    State is in-memory; persist ``to_dict()`` between patrol
    runs or every restart re-alerts every open incident.
    """

    def __init__(self, *, renotify_after_seconds: Optional[float] = None,
                 notify_recovery: bool = False) -> None:
        if renotify_after_seconds is not None:
            if not _is_finite_number(renotify_after_seconds) \
                    or float(renotify_after_seconds) <= 0:
                raise ValueError(
                    "renotify_after_seconds must be a finite number > 0")
            renotify_after_seconds = float(renotify_after_seconds)
        if not isinstance(notify_recovery, bool):
            raise ValueError("notify_recovery must be a bool")
        self.renotify_after_seconds = renotify_after_seconds
        self.notify_recovery = notify_recovery
        self._last_notified: dict[str, float] = {}

    def observe(self, signature: str, state: str, now: Any,
                detail: Any = None) -> dict[str, Any]:
        _require_name(signature, "signature")
        if state not in _ALERT_STATES:
            raise ValueError(
                f"state must be one of {_ALERT_STATES}, got {state!r}")
        moment = _require_epoch(now, "now")
        result: dict[str, Any] = {
            "notify": False, "recovery": False,
            "signature": signature, "state": state,
            "detail": copy.deepcopy(detail),
            "last_notified": self._last_notified.get(signature),
        }
        if state == "healthy":
            was_notified = self._last_notified.pop(signature, None)
            result["last_notified"] = None
            if was_notified is not None and self.notify_recovery:
                result["notify"] = True
                result["recovery"] = True
            return result
        if state != "alerting":
            # unchecked / sleeping / unreachable: retain, stay quiet.
            return result
        last = self._last_notified.get(signature)
        due = last is None or (
            self.renotify_after_seconds is not None
            and moment - last >= self.renotify_after_seconds)
        if due:
            self._last_notified[signature] = moment
            result["notify"] = True
            result["last_notified"] = moment
        return result

    def open_signatures(self) -> dict[str, float]:
        """Copy of ``{signature: last_notified}`` for incidents
        currently notified and not yet observed healthy."""
        return dict(self._last_notified)

    def to_dict(self) -> dict[str, Any]:
        return {
            "renotify_after_seconds": self.renotify_after_seconds,
            "notify_recovery": self.notify_recovery,
            "last_notified": dict(self._last_notified),
        }

    @classmethod
    def from_dict(cls, data: Any) -> "AlertDeduper":
        if not isinstance(data, Mapping):
            raise ValueError("AlertDeduper state must be a mapping")
        unknown = set(data) - {"renotify_after_seconds",
                               "notify_recovery", "last_notified"}
        if unknown:
            raise ValueError(f"unknown AlertDeduper state keys: {sorted(unknown)}")
        deduper = cls(
            renotify_after_seconds=data.get("renotify_after_seconds"),
            notify_recovery=data.get("notify_recovery", False))
        last = data.get("last_notified", {})
        if not isinstance(last, Mapping):
            raise ValueError("last_notified must be a mapping")
        for signature, moment in last.items():
            _require_name(signature, "last_notified signature")
            deduper._last_notified[signature] = _require_epoch(
                moment, "last_notified value")
        return deduper


# ---------------------------------------------------------------------------
# 4. Just-woken unreachable: grace window before alerting
# ---------------------------------------------------------------------------

def unreachable_alert_decision(
        *, unreachable_since: Optional[Any], now: Any,
        consecutive_unreachable_rounds: int,
        just_woken_at: Optional[Any] = None,
        grace_seconds: float = DEFAULT_WAKE_GRACE_SECONDS,
) -> dict[str, Any]:
    """Whether an ``unreachable`` observation should alert yet.

    A machine that was just woken (handover prewarm, cover
    resume) routinely refuses connections while it boots.
    Alerting on the first failed probe after every wake trains
    humans to ignore the channel.  So inside the grace window
    (default 180s from the wake) an unreachable observation is
    log-only.  Alert when either:

    * the grace window has expired (``now`` strictly past
      ``just_woken_at + grace_seconds``; exactly at the boundary
      is still grace), or
    * this is at least the second consecutive unreachable patrol
      round -- two independent sightings are evidence, one
      sighting right after a wake is mostly boot noise.

    Tune the two together: if your patrol interval is much
    shorter than the grace window, the two-round rule fires
    first and the effective grace is one patrol interval.  The
    result always carries ``duration_seconds`` (how long the
    machine has been unreachable) so the alert can state it.

    This is the *alerting* layer.  The sentinel has its own
    cold-start tolerance for the *wake* decision; do not stack
    both blindly on the same signal or a genuinely dead duty
    machine waits out two graces before anyone hears about it.

    ``unreachable_since=None`` means "not currently unreachable"
    and never alerts.  A ``unreachable_since`` in the future
    (clock skew) is clamped to duration 0 and stays log-only
    unless the round count says otherwise.
    """
    moment = _require_epoch(now, "now")
    if isinstance(consecutive_unreachable_rounds, bool) \
            or not isinstance(consecutive_unreachable_rounds, int) \
            or consecutive_unreachable_rounds < 1:
        raise ValueError(
            "consecutive_unreachable_rounds must be an int >= 1")
    if not _is_finite_number(grace_seconds) or float(grace_seconds) < 0:
        raise ValueError("grace_seconds must be a finite number >= 0")
    grace = float(grace_seconds)
    if unreachable_since is None:
        return {"alert": False, "log_only": False,
                "duration_seconds": 0.0, "reason": "not_unreachable"}
    since = _require_epoch(unreachable_since, "unreachable_since")
    duration = max(0.0, moment - since)
    reference = since if just_woken_at is None else _require_epoch(
        just_woken_at, "just_woken_at")
    past_grace = moment - reference > grace
    confirmed = consecutive_unreachable_rounds >= 2
    if past_grace or confirmed:
        reason = "grace_expired" if past_grace else "consecutive_rounds"
        return {"alert": True, "log_only": False,
                "duration_seconds": duration, "reason": reason}
    return {"alert": False, "log_only": True,
            "duration_seconds": duration, "reason": "within_wake_grace"}


# ---------------------------------------------------------------------------
# 5. Observation-only counters
# ---------------------------------------------------------------------------

#: The counter names one production patrol found worth counting
#: before deciding whether they should ever mean anything:
#: status fetches that failed, PAD probes that failed, and
#: rounds where the effective duty machine could not be
#: confirmed.  Fixed names on purpose -- a typo'd counter name
#: must fail loudly, not silently start a new series.
OBSERVATION_COUNTER_NAMES = (
    "status_fetch_failed",
    "pad_probe_failed",
    "eff_unconfirmed",
)


class ObservationCounters:
    """Windowed counters that observe and do nothing else.

    ``record(name)`` increments; ``snapshot()`` returns every
    known counter (zero-filled) plus the window id.
    ``begin_window(window_id)`` starts a fresh window (counts
    reset) when the id changes -- use a patrol round id, an hour
    bucket, whatever your reporting cadence is -- and is a no-op
    for the current id, so callers may call it every round.

    Hard rule, by design intent rather than by enforcement:
    **nothing may branch takeover/handover/alerting logic on
    these numbers.**  They exist to size a phenomenon ("how
    often does the status fetch actually fail inside a window?")
    before anyone proposes giving it teeth.  The moment a
    counter gates a decision it stops being an observation and
    needs the full review a scheduling change gets.
    """

    def __init__(self, window_id: Any = None) -> None:
        self._window_id = window_id
        self._window_started = window_id is not None
        self._counts = {name: 0 for name in OBSERVATION_COUNTER_NAMES}

    @property
    def window_id(self) -> Any:
        return self._window_id

    def begin_window(self, window_id: Any) -> bool:
        """Start ``window_id`` if it differs from the current
        window (resetting counts); returns True when a new
        window actually began."""
        if self._window_started and window_id == self._window_id:
            return False
        self._window_id = window_id
        self._window_started = True
        self._counts = {name: 0 for name in OBSERVATION_COUNTER_NAMES}
        return True

    def record(self, name: str, amount: int = 1) -> int:
        if name not in self._counts:
            raise ValueError(
                f"unknown observation counter {name!r}; known: "
                f"{list(OBSERVATION_COUNTER_NAMES)}")
        if isinstance(amount, bool) or not isinstance(amount, int) \
                or amount < 1:
            raise ValueError("amount must be an int >= 1")
        self._counts[name] += amount
        return self._counts[name]

    def snapshot(self) -> dict[str, Any]:
        return {"window_id": self._window_id,
                "counts": dict(self._counts)}

    def to_dict(self) -> dict[str, Any]:
        return self.snapshot()

    @classmethod
    def from_dict(cls, data: Any) -> "ObservationCounters":
        if not isinstance(data, Mapping):
            raise ValueError("ObservationCounters state must be a mapping")
        unknown = set(data) - {"window_id", "counts"}
        if unknown:
            raise ValueError(
                f"unknown ObservationCounters state keys: {sorted(unknown)}")
        counters = cls(window_id=data.get("window_id"))
        counters._window_started = True  # restored state is a live window
        counts = data.get("counts", {})
        if not isinstance(counts, Mapping):
            raise ValueError("counts must be a mapping")
        for name, value in counts.items():
            if name not in counters._counts:
                raise ValueError(f"unknown observation counter {name!r}")
            if isinstance(value, bool) or not isinstance(value, int) \
                    or value < 0:
                raise ValueError(f"count for {name!r} must be an int >= 0")
            counters._counts[name] = value
        return counters


# ---------------------------------------------------------------------------
# 6. Status enums: ``-stale`` variants and unknown-value rejection
# ---------------------------------------------------------------------------

_STALE_SUFFIX = "-stale"


def _known_status_set(known_statuses: Iterable[str]) -> set[str]:
    if isinstance(known_statuses, (str, bytes)) \
            or not isinstance(known_statuses, Iterable):
        raise ValueError("known_statuses must be an iterable of status names")
    known: set[str] = set()
    for status in known_statuses:
        _require_name(status, "known_statuses entry")
        known.add(status)
    if not known:
        raise ValueError("known_statuses must not be empty")
    return known


def normalize_status(value: Any,
                     known_statuses: Iterable[str]) -> dict[str, Any]:
    """Normalise one status enum value against the known set.

    The trap: a producer distinguishes a live condition from a
    remembered one with a ``-stale`` variant (``collision`` vs
    ``collision-stale`` -- "two machines collided" vs "the last
    record we have says they had collided, not re-confirmed
    since").  A consumer that maps unknown values onto the
    nearest known base, or strips suffixes, turns the stale
    variant into a live alarm: humans get paged for a collision
    that may have ended hours ago, and learn to ignore the real
    one.  So:

    * an exact known value returns ``{"status": value,
      "stale": False, "raw": value}``;
    * ``"<base>-stale"`` with ``<base>`` known returns
      ``{"status": base, "stale": True, "raw": value}`` -- the
      base for routing, the stale flag preserved for wording
      and severity, never silently dropped.  (Listing the
      variant itself in ``known_statuses`` does not change
      this: a ``-stale`` value is stale by construction.)
    * anything else -- unknown value, unknown ``-stale`` base,
      non-string, empty -- raises ``ValueError``.  Unknown enums
      are never passed through "for forward compatibility": a
      value this build does not understand may mean the opposite
      of the nearest guess, and the safe move is to reject the
      payload and alert on the version skew.
    """
    known = _known_status_set(known_statuses)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"status must be a non-empty string, got {value!r}")
    raw = value.strip()
    if raw.endswith(_STALE_SUFFIX):
        base = raw[: -len(_STALE_SUFFIX)]
        if base in known and not base.endswith(_STALE_SUFFIX):
            return {"status": base, "stale": True, "raw": raw}
        raise ValueError(f"unknown status variant {raw!r}")
    if raw in known:
        return {"status": raw, "stale": False, "raw": raw}
    raise ValueError(f"unknown status {raw!r}")


def parse_status_payload(payload: Any, known_statuses: Iterable[str],
                         *, field: str = "status") -> dict[str, Any]:
    """Validate a whole status payload and return a normalised
    copy: ``field`` replaced by the base status, plus
    ``"<field>_stale"`` (bool) and ``"<field>_raw"`` (the value
    as received).  The input is not mutated.

    Rejection is whole-payload: an unknown enum raises before
    any field is handed to the caller, so no code path can act
    on the rest of a payload whose status it did not understand.
    """
    _require_name(field, "field")
    if not isinstance(payload, Mapping):
        raise ValueError("payload must be a mapping")
    if field not in payload:
        raise ValueError(f"payload is missing status field {field!r}")
    normalised = normalize_status(payload[field], known_statuses)
    result = copy.deepcopy(dict(payload))
    result[field] = normalised["status"]
    result[f"{field}_stale"] = normalised["stale"]
    result[f"{field}_raw"] = normalised["raw"]
    return result
