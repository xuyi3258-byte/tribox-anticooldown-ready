#!/usr/bin/env python3
"""Turnkey keeper entry point (shadow by default).

    python3 examples/keeper_main.py --init        # generate config + .env
    python3 examples/keeper_main.py --init --platform generic_http
                                                  # generic-platform shape
    # --machines N: service machines (2-5, default 3); --coordinator:
    # extra non-serving coordinator machine.  --init bakes the chosen
    # shape into EACH machine's provider block; the top-level platform
    # section is only defaults overridden per key by provider, so
    # editing platform alone does NOT switch machines -- edit each
    # machines[].provider (preflight errors/warns on type mismatch).
    python3 examples/keeper_main.py --check       # read-only verify
    python3 examples/keeper_main.py               # shadow loop (safe)
    python3 examples/keeper_main.py --once        # one shadow tick
    python3 examples/keeper_main.py --execute     # actually act
    python3 examples/keeper_main.py --generate-sentinel wrangler.toml

Fill config.json (machines/timings) and .env (secrets) after --init.
Machines may each carry their own provider block (mixed clouds:
per-machine type/credential env/state_map/timeouts); startup safety
checks (preflight: placeholders, mapping, feasibility, clock) run
before any adapter is built and refuse startup on error.
Nothing executes unless --execute is passed explicitly; shadow mode
issues no fencing token, sends no heartbeat and pushes no entry.
Give every keeper process a UNIQUE holder id (--holder-id, or
KEEPER_HOLDER_ID in .env, or keeper.holder_id in config); the
hostname-derived default is only a fallback for a single keeper.
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import os
import re
import socket
import stat
import sys
import tempfile
import unicodedata
import uuid
import time
from pathlib import Path

# Shadow/--check must be zero-write on disk: importing the
# local modules must not drop __pycache__ beside them (the
# state dir is likewise only created under --execute).
sys.dont_write_bytecode = True
ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from provider_registry import (ProviderRegistry, has_per_machine_provider,  # noqa: E402
                               _valid_https_url as _provider_valid_url,
                               is_placeholder_secret, is_placeholder_url,
                               normalize_state_map, specs_from_config,
                               validate_specs)
from runtime import (KeeperRunner, _STATE_FILENAMES,  # noqa: E402
                     _valid_https_url, check_adapter,
                     feasibility_from_config)
from scheduler import load_config  # noqa: E402

_ENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ACCOUNT_ENV_RE = re.compile(
    r"^ACCOUNT_([A-Z0-9]+)_(API_KEY|API_BASE|MACHINE_ID|MACHINE_IDS)$")
def _is_placeholder(value: str) -> bool:
    """One placeholder口径 for secrets AND URLs, delegated to
    provider_registry so it cannot drift from the other
    layers: template-word substrings (placeholder /
    replace-me / changeme / your- / example, suffix-glued
    spellings included) for secrets, and the scheduler/
    sentinel placeholder-host test (example.com/org/net,
    .example/.invalid/.test/.localhost, placeholder/
    replace-me/your-* hosts) for URLs."""
    if not isinstance(value, str) or not value.strip():
        return True
    if "://" in value:
        # URL context: host判定 only (a path segment or a
        # non-prefix label spelling is not a placeholder).
        return is_placeholder_url(value)
    return is_placeholder_secret(value)


# .env is a small secrets file; read it BOUNDED (same口径 as the
# config/entry bounded reads): O_NONBLOCK so a FIFO with no writer
# cannot hang keeper startup, fstat refuses non-regular files and
# anything over the cap before a byte is read, and the read stops
# at cap+1 so growth past the cap is refused whole.  A MISSING
# .env is fine (secrets may come from the real environment); a
# FIFO/device/directory/oversize one raises OSError and the
# caller exits 2, never hangs and never buffers unboundedly.
MAX_ENV_FILE_BYTES = 1024 * 1024


def _read_env_text(path: Path) -> str | None:
    """Bounded .env text, or None when the file does not exist."""
    flags = os.O_RDONLY | getattr(os, "O_NONBLOCK", 0) \
        | getattr(os, "O_CLOEXEC", 0)
    try:
        fd = os.open(str(path), flags)
    except FileNotFoundError:
        return None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise OSError(
                f"{path}: not a regular file; refusing to read "
                "it as .env")
        if st.st_size > MAX_ENV_FILE_BYTES:
            raise OSError(
                f"{path}: {st.st_size} bytes exceeds the "
                f"{MAX_ENV_FILE_BYTES}-byte .env cap")
        chunks = []
        total = 0
        while total <= MAX_ENV_FILE_BYTES:
            chunk = os.read(
                fd, min(65536, MAX_ENV_FILE_BYTES + 1 - total))
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
        if total > MAX_ENV_FILE_BYTES:
            raise OSError(
                f"{path}: grew past the {MAX_ENV_FILE_BYTES}-byte "
                ".env cap while reading")
        return b"".join(chunks).decode("utf-8-sig")
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def _unescape_double_quoted(inner: str) -> str:
    """Single-pass ``\\n`` / ``\\"`` / ``\\\\`` unescape.

    One left-to-right scan, each escape consumed exactly once:
    a chained ``str.replace`` re-reads its own output, so the
    file spelling ``"a\\\\nb"`` (a, backslash, backslash, n, b --
    a literal backslash then an ``n``) came out as a-backslash-
    NEWLINE-b.  Unknown escapes keep both characters verbatim
    (``\\d`` stays ``\\d``), as before."""
    out = []
    i = 0
    while i < len(inner):
        ch = inner[i]
        if ch == "\\" and i + 1 < len(inner):
            nxt = inner[i + 1]
            if nxt == "n":
                out.append("\n")
                i += 2
                continue
            if nxt in ('"', "\\"):
                out.append(nxt)
                i += 2
                continue
        out.append(ch)
        i += 1
    return "".join(out)


def _parse_env_value(value: str, path: Path, lineno: int,
                     key: str) -> str:
    """One .env value (already stripped), quotes/comments resolved.

    Quoted values may carry a trailing ``# comment`` (with or
    without preceding whitespace); a ``#`` INSIDE the quotes is
    data.  A value that STARTS with a quote must be a well-formed
    quoted string followed by nothing but whitespace/comment:
    unterminated quotes, a mismatched closing quote, or junk
    after the closing quote (``"a"b``, ``"a" 'b'``) are a hard
    ValueError -- guessing would silently run with a secret that
    still carries its quote characters (or half of one).  The
    error names only path/line/key, NEVER the value.  Unquoted
    values keep the dotenv rule: a whitespace + ``#`` suffix is a
    comment; quote characters mid-value are literal data."""
    if value[:1] in ("'", '"'):
        quote = value[0]
        i = 1
        while i < len(value):
            ch = value[i]
            if quote == '"' and ch == "\\" and i + 1 < len(value):
                i += 2  # escaped char cannot close the string
                continue
            if ch == quote:
                break
            i += 1
        else:
            raise ValueError(
                f"{path}:{lineno}: malformed quoted value for env "
                f"name {key!r} (unterminated {quote} quote); fix "
                "the quoting -- value not shown")
        rest = value[i + 1:].strip()
        if rest and not rest.startswith("#"):
            raise ValueError(
                f"{path}:{lineno}: malformed quoted value for env "
                f"name {key!r} (junk after the closing quote; "
                "only a # comment may follow); fix the quoting "
                "-- value not shown")
        inner = value[1:i]
        return inner if quote == "'" \
            else _unescape_double_quoted(inner)
    # Unquoted: a whitespace + "#..." suffix is a comment.
    match = re.search(r"\s#", value)
    if match:
        value = value[:match.start()].rstrip()
    return value


# Env names whose host-vs-file disagreement must never be
# resolved silently: holder identity, credentials, API bases
# (a redirected base receives the key) and machine-id mapping.
# A conflict on one of these is a startup error; any other
# name warns loudly and the host value wins.  Names only are
# ever reported, never values.
_SENSITIVE_ENV_RE = re.compile(
    r"(^KEEPER_HOLDER_ID$"
    r"|(^|_)(KEY|TOKEN|SECRET|PASSWORD|PASSWD|CREDENTIAL)($|_)"
    r"|API_BASE|MACHINE_IDS?$)")


def _load_env_file(path: Path) -> None:
    """Load KEY=value lines into os.environ.

    Precedence: a variable already in the host environment
    wins over the .env file -- but never SILENTLY when the
    two disagree.  Same name, different value: holder /
    credential / API-base / machine-id names (see
    ``_SENSITIVE_ENV_RE``) are a hard ValueError (caller exits
    2; remove one of the two definitions -- e.g. delete the
    .env line when the host/secret manager provides the
    value, placeholder lines included), every other name
    prints a loud warning naming the key and the host value
    wins.  Identical values are fine.  Values are never
    printed.  Nothing is applied until the whole file parses
    AND the conflict check passes.

    Tolerates a UTF-8 BOM, ``export KEY=value``, single/double
    quoted values (double quotes process \\n/\\"/\\\\ escapes,
    single-pass) and trailing ``# comment`` on quoted AND
    unquoted values.  Lines without ``=`` / with an invalid name
    are warned about and skipped, never executed -- this file is
    data, not shell (cron/systemd/Docker templates all pass
    --env-file to this parser -- never systemd
    EnvironmentFile= or Docker env_file, whose quoting/
    comment rules differ -- and never source it).  A DUPLICATE key or
    a MALFORMED quoted value is a hard error (ValueError, caller
    exits 2): first-wins/last-wins or quote-guessing could
    silently run with the stale/wrong secret or holder id -- and
    the error names only the key and line numbers, never a
    value.  Nothing is applied to os.environ until the whole
    file parses.  Read bounded (see ``_read_env_text``): missing
    is fine, FIFO/oversize raises.
    """
    text = _read_env_text(path)
    if text is None:
        return
    parsed: dict[str, str] = {}
    first_seen: dict[str, int] = {}
    for lineno, raw in enumerate(text.splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].lstrip()
        if "=" not in line:
            print(f"warning: {path}:{lineno}: ignoring line without '='",
                  file=sys.stderr)
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        if not _ENV_KEY_RE.match(key):
            print(f"warning: {path}:{lineno}: ignoring invalid env "
                  f"name {key!r}", file=sys.stderr)
            continue
        if key in parsed:
            raise ValueError(
                f"{path}:{lineno}: duplicate env name {key!r} "
                f"(first defined on line {first_seen[key]}); "
                "refusing to guess which value wins -- remove "
                "one of the lines")
        parsed[key] = _parse_env_value(
            value.strip(), path, lineno, key)
        first_seen[key] = lineno
    conflicts = [key for key, value in parsed.items()
                 if key in os.environ
                 and os.environ[key] != value]
    sensitive = [key for key in conflicts
                 if _SENSITIVE_ENV_RE.search(key)]
    if sensitive:
        raise ValueError(
            f"{path}: host environment and .env file disagree "
            f"on {', '.join(sorted(sensitive))} (values not "
            "shown): the host value would silently shadow the "
            ".env value, so the keeper could run with a stale "
            "holder id / credential / API base / machine "
            "mapping nobody chose. Remove one definition -- "
            "delete the .env line if the host provides it, or "
            "unset the host variable to use the file")
    for key in sorted(conflicts):
        print(f"WARNING: {path}: host environment value for "
              f"{key} differs from the .env file and wins "
              "(values not shown); remove one definition to "
              "silence this", file=sys.stderr)
    for key, value in parsed.items():
        if key not in os.environ:
            os.environ[key] = value

def _strip_comments(value):
    """Drop ``_comment``-style documentation keys recursively, so
    config annotations never reach an adapter as unknown options."""
    if isinstance(value, dict):
        return {k: _strip_comments(v) for k, v in value.items()
                if not (isinstance(k, str) and k.startswith("_"))}
    if isinstance(value, list):
        return [_strip_comments(v) for v in value]
    return value


def _config_machines(cfg: dict) -> list[dict]:
    machines = cfg.get("machines") if isinstance(cfg, dict) else None
    return [m for m in (machines or []) if isinstance(m, dict)
            and isinstance(m.get("id"), str)]


def _validate_instabox_env(cfg: dict) -> None:
    """Strong config<->env consistency for the instabox adapter.

    config.json is the single source for machine->account mapping;
    the env ACCOUNT_<LABEL>_MACHINE_ID(S) declarations must match it
    EXACTLY (no missing machine, no extra account, no machine under
    the wrong account), and keys/bases must not be placeholders.
    The legacy single-account shape must list exactly the service
    machines.  Raises ValueError with a human message otherwise.
    """
    machines = _config_machines(cfg)
    by_account: dict[str, set] = {}
    for m in machines:
        account = m.get("account")
        if isinstance(account, str) and account:
            by_account.setdefault(account, set()).add(m["id"])
    env_accounts: dict[str, dict[str, str]] = {}
    for name, value in os.environ.items():
        match = _ACCOUNT_ENV_RE.match(name)
        if match:
            env_accounts.setdefault(match.group(1), {})[match.group(2)] = value
    if env_accounts:
        if set(env_accounts) != set(by_account):
            raise ValueError(
                "env ACCOUNT_<LABEL>_* accounts "
                f"{sorted(env_accounts)} do not match config machine "
                f"accounts {sorted(by_account)}; config.json is the "
                "single source -- fix .env or config so they agree")
        for label, expected_ids in sorted(by_account.items()):
            env = env_accounts[label]
            ids = set()
            if env.get("MACHINE_ID", "").strip():
                ids.add(env["MACHINE_ID"].strip())
            ids.update(p.strip() for p in
                       env.get("MACHINE_IDS", "").split(",") if p.strip())
            if ids != expected_ids:
                raise ValueError(
                    f"ACCOUNT_{label}_MACHINE_ID(S) {sorted(ids)} does "
                    f"not match config machines for account {label} "
                    f"{sorted(expected_ids)}")
            if _is_placeholder(env.get("API_KEY", "")) \
                    or len(env.get("API_KEY", "").strip()) < 8:
                raise ValueError(
                    f"ACCOUNT_{label}_API_KEY is missing/a placeholder "
                    "in .env")
            base = env.get("API_BASE", "") or os.environ.get(
                "INSTABOX_API_BASE", "")
            if not _provider_valid_url(base.strip()):
                raise ValueError(
                    f"API base for account {label} (ACCOUNT_{label}_"
                    "API_BASE or INSTABOX_API_BASE) must be a real "
                    "https URL in .env")
        return
    # Legacy single-account shape.
    service_ids = {m["id"] for m in machines if m.get("role") == "service"}
    raw_ids = os.environ.get("INSTABOX_MACHINE_IDS", "")
    ids = {p.strip() for p in raw_ids.split(",") if p.strip()}
    if ids != service_ids:
        raise ValueError(
            f"INSTABOX_MACHINE_IDS {sorted(ids)} does not match config "
            f"service machines {sorted(service_ids)} (or use the "
            "ACCOUNT_<LABEL>_* multi-account env shape)")
    if _is_placeholder(os.environ.get("INSTABOX_API_KEY", "")) \
            or len(os.environ.get("INSTABOX_API_KEY", "").strip()) < 8:
        raise ValueError("INSTABOX_API_KEY is missing/a placeholder in .env")
    base = os.environ.get("INSTABOX_API_BASE", "")
    if not _provider_valid_url(base.strip()):
        raise ValueError("INSTABOX_API_BASE must be a real https URL in .env")



def _runtime_path_alias_errors(cfg, *, config_path=None,
                               env_path=None, state_dir=None,
                               extra=()) -> list[str]:
    """Pairwise runtime-path alias refusal.

    config file / env file / entry.target_file (and any
    ``extra`` named output, e.g. the generated sentinel
    file) must be distinct files, and none of them may alias
    the state directory or a keeper-owned state file inside
    it.  Alias = same realpath (``./``/``..``/symlinked
    parent spellings) or same inode (hardlink), via
    ``_same_file_alias``.  Without this, entry.target_file
    pointing at config.json/.env/fence.json lets the first
    entry push overwrite the config, the secrets, or the
    fence with a duty payload; config==env parses secrets
    as config (or vice versa).  A target/config/env merely
    LIVING in the state directory under its own name
    (entry.json, config.json) stays legitimate -- only
    aliasing a keeper-owned name is refused."""
    named = []
    if config_path:
        named.append(("config file", config_path))
    if env_path:
        named.append(("env file", env_path))
    entry = cfg.get("entry") if isinstance(cfg, dict) else None
    target = entry.get("target_file") if isinstance(entry, dict) \
        else None
    if isinstance(target, str) and target.strip():
        named.append(("entry.target_file", target))
    named.extend(extra)
    errors = []
    for i, (label_a, path_a) in enumerate(named):
        for label_b, path_b in named[i + 1:]:
            if _same_file_alias(Path(path_a), Path(path_b)):
                errors.append(
                    f"{label_a} {path_a!r} and {label_b} "
                    f"{path_b!r} name the same file (alias); "
                    "refusing to start -- each runtime path "
                    "must be its own file")
    if state_dir:
        for label, path in named:
            if _same_file_alias(Path(path), Path(state_dir)):
                errors.append(
                    f"{label} {path!r} is the state directory "
                    f"{state_dir!r} itself (alias); point it "
                    "at its own file")
                continue
            for state_name in _STATE_FILENAMES:
                if _same_file_alias(
                        Path(path), Path(state_dir) / state_name):
                    errors.append(
                        f"{label} {path!r} aliases keeper "
                        f"state file {state_name!r} in "
                        f"{state_dir!r}; refusing to start -- "
                        "it would be overwritten by keeper "
                        "state (or overwrite it)")
                    break
    return errors


def preflight(cfg: dict, *, execute: bool = False, check: bool = False,
              holder_explicit: bool = True,
              holder_id: str | None = None,
              now: float | None = None,
              state_dir: str | None = None,
              config_path: str | None = None,
              env_path: str | None = None) -> tuple[list[str], list[str]]:
    """Startup safety checks, run BEFORE any adapter is built or any
    tick runs.  Returns (errors, warnings); errors refuse startup.

    Covers: rotation feasibility (weakest-node cap / worst cooldown),
    per-machine provider specs, credential env presence + placeholder
    rejection, config<->env machine mapping, state_map completeness,
    app-ready endpoint presence when handover is enabled, the
    legacy-entry ready-probe requirement below, sentinel /
    entry token placeholders, holder-id explicitness, state-dir
    writability (execute), and clock sanity (anchor in the future /
    absurd wall clock would rotate duty to the wrong machine).
    """
    errors: list[str] = []
    warnings: list[str] = []
    errors.extend(_runtime_path_alias_errors(
        cfg, config_path=config_path, env_path=env_path,
        state_dir=state_dir))
    now = time.time() if now is None else now
    # Clock sanity first: every rotation decision trusts it.
    if not math.isfinite(now) or now < 1577836800 or now > 4102444800:
        errors.append(
            f"system clock {now!r} is outside 2020..2100; fix NTP "
            "before trusting rotation timing")
    anchor = ((cfg.get("rotation") or {}).get("anchor_epoch")
              if isinstance(cfg.get("rotation"), dict) else None)
    if anchor == 0:
        warnings.append(
            "rotation.anchor_epoch is 0 (placeholder): duty phase is "
            "deterministic but arbitrary; --init sets it to now -- "
            "set it deliberately before --execute")
    elif isinstance(anchor, (int, float)) and anchor > now + 300:
        errors.append(
            f"rotation.anchor_epoch {anchor} is in the future "
            f"(now {now:.0f}); clock or config is wrong")
    # Feasibility by weakest node (runtime computes min cap/max cd).
    try:
        feas = feasibility_from_config(cfg)
    except (ValueError, TypeError, KeyError) as exc:
        errors.append(f"config error: {exc}")
        feas = {"feasible": False, "problems": []}
    if not feas.get("feasible"):
        problems = "; ".join(str(p) for p in feas.get("problems") or [])
        if execute and not check:
            errors.append(
                f"rotation parameters infeasible, refusing --execute: "
                f"{problems}; fix the timings, or run shadow/--check")
        elif problems:
            warnings.append(f"rotation parameters infeasible: {problems}")
    # platform.type vs per-machine provider.type: provider wins per
    # machine, platform is only overridden defaults.  Editing only
    # platform.type (the old documented shortcut) therefore used to
    # do NOTHING silently when --init had baked a provider block
    # into every machine.  Never ignore that again: all-mismatch
    # (platform.type matches no service machine = dead/misleading
    # config) is a startup error; partial mismatch is a loud
    # warning (legitimate mixed fleets exist, but say so).
    platform_cfg = cfg.get("platform") if isinstance(cfg, dict) else None
    if isinstance(platform_cfg, dict) and "type" in platform_cfg:
        ptype = platform_cfg.get("type")
        if ptype not in ("instabox", "generic_http"):
            errors.append(
                f"platform.type {ptype!r} must be 'instabox' or "
                "'generic_http'; a per-machine provider.type would "
                "otherwise silently override the invalid value")
        else:
            explicit = [
                (m["id"], m["provider"]["type"])
                for m in _config_machines(cfg)
                if m.get("role") == "service"
                and isinstance(m.get("provider"), dict)
                and "type" in m["provider"]]
            mismatched = [(mid, t) for mid, t in explicit
                          if t != ptype]
            if explicit and len(mismatched) == len(explicit):
                errors.append(
                    f"platform.type {ptype!r} disagrees with EVERY "
                    f"service machine's provider.type "
                    f"{sorted(set(t for _, t in explicit))}: the "
                    "per-machine provider block wins, so platform "
                    "alone switches nothing. Either re-run --init "
                    f"--platform {ptype} (plus --machines/"
                    "--coordinator as needed), edit each "
                    "machines[].provider, or set platform.type to "
                    "match the machines")
            elif mismatched:
                warnings.append(
                    f"platform.type {ptype!r} differs from "
                    "provider.type for "
                    + ", ".join(f"{mid}={t!r}" for mid, t in mismatched)
                    + "; per-machine provider wins and platform is "
                    "only defaults (mixed fleet?). If you meant to "
                    "switch the whole fleet, edit each "
                    "machines[].provider or re-init with --platform")
    # Per-machine providers: type/env/state-map/timeouts/mapping.
    handover = cfg.get("handover") if isinstance(cfg, dict) else None
    handover_enabled = isinstance(handover, dict) \
        and handover.get("enabled") is True
    spec_errors, spec_warnings = validate_specs(
        cfg, require_secrets=True, handover_enabled=handover_enabled)
    errors.extend(spec_errors)
    warnings.extend(spec_warnings)
    if not has_per_machine_provider(cfg):
        platform = cfg.get("platform") or {}
        if isinstance(platform, dict) \
                and platform.get("type", "instabox") == "instabox":
            try:
                _validate_instabox_env(cfg)
            except ValueError as exc:
                errors.append(str(exc))
    # Ready-time budget: prewarm + PAD must cover the slowest node's
    # instance+app readiness, or handover routinely finishes after
    # the old machine's cap deadline (old keeps serving, at risk).
    try:
        specs = specs_from_config(cfg)
        slowest_ready_min = max(
            (s.ready_timeout_seconds + s.app_ready_timeout_seconds) / 60.0
            for s in specs.values())
        prewarm = float(cfg.get("prewarm_minutes", 5))
        pad = float((cfg.get("pad_skip") or {}).get("pad_minutes", 15)) \
            if isinstance(cfg.get("pad_skip"), dict) else 15.0
        if handover_enabled and prewarm + pad < slowest_ready_min:
            warnings.append(
                f"prewarm ({prewarm:.0f}m) + PAD ({pad:.0f}m) is less "
                f"than the slowest node's ready budget "
                f"({slowest_ready_min:.0f}m); widen prewarm or shorten "
                "provider ready timeouts")
    except (ValueError, TypeError):
        pass  # spec errors already reported above
    # Sentinel / entry tokens: placeholders must not silently disable
    # a configured safety channel at startup.
    sentinel = cfg.get("sentinel") if isinstance(cfg, dict) else None
    if isinstance(sentinel, dict) and sentinel.get("enabled") is True:
        token_env = sentinel.get("token_env", "SENTINEL_TOKEN")
        secret = os.environ.get(token_env, "") \
            if isinstance(token_env, str) else ""
        if _is_placeholder(secret) or len(secret.strip()) < 16:
            errors.append(
                f"sentinel enabled but {token_env} is missing/a "
                "placeholder/shorter than 16 chars")
    # Sentinel/entry URLs carry bearer tokens: judge them by
    # the provider口径 too, so a private/link-local/metadata
    # IP literal is refused at preflight, not discovered as
    # a token sent to 169.254.169.254 at heartbeat time.
    if isinstance(sentinel, dict) and sentinel.get("enabled") is True:
        if not _provider_valid_url(sentinel.get("base_url")):
            errors.append(
                "sentinel.base_url must be a real https URL "
                "(no placeholder/private/metadata IP literal)")
    entry = cfg.get("entry") if isinstance(cfg, dict) else None
    if isinstance(entry, dict) and entry.get("webhook_url"):
        if not _provider_valid_url(entry.get("webhook_url")):
            errors.append(
                "entry.webhook_url must be a real https URL "
                "(no placeholder/private/metadata IP literal)")
    # Legacy mode (handover disabled) + a configured entry channel
    # + no ready probe: entry pushes carry no ready flag, so the
    # entry layer holds the new duty pending and trial-promotes it
    # invisibly to the keeper.  The retire drain clock can then
    # only start at a ready:true push that never happens -- the
    # old machine (possibly still entry ``current``) would either
    # be suspended under live traffic or never retired at all.
    # Refuse --execute in that shape (shadow/--check warn, like
    # infeasible timings); legacy with NO entry channel is
    # unaffected, and handover mode already requires the probe
    # via validate_specs above.
    if isinstance(entry, dict) and (entry.get("target_file")
                                    or entry.get("webhook_url")) \
            and not handover_enabled:
        try:
            unprobed = sorted(
                mid for mid, spec in specs_from_config(cfg).items()
                if spec.app_ready_required and (
                    not _provider_valid_url(spec.app_ready_url)))
        except (ValueError, TypeError):
            unprobed = []  # spec errors already reported above
        if unprobed:
            msg = (
                "entry is configured but handover.enabled is off "
                f"and no ready probe is configured for {unprobed}: "
                "legacy entry pushes carry no ready flag, the entry "
                "layer trial-promotes the new duty invisibly to the "
                "keeper, and the old machine could be retire-"
                "suspended while it is still entry current (or "
                "never retired). Enable handover.enabled, or "
                "configure a ready probe for every service machine "
                "(base_url + ready_path, or provider.ready_url; "
                "app_ready_required=false only if running really "
                "means app-ready), or remove the entry channel")
            if execute and not check:
                errors.append(msg + "; refusing --execute")
            else:
                warnings.append(msg)
    if isinstance(entry, dict) and entry.get("webhook_url"):
        token_env = entry.get("token_env", "ENTRY_TOKEN")
        if token_env:
            secret = os.environ.get(token_env, "") \
                if isinstance(token_env, str) else ""
            if _is_placeholder(secret) or len(secret.strip()) < 16:
                errors.append(
                    f"entry webhook configured but {token_env} is "
                    "missing/a placeholder/shorter than 16 chars "
                    '(set entry.token_env to "" only if the webhook '
                    "really needs no auth)")
    if not holder_explicit:
        # Non-explicit holder = hostname-derived fallback OR an
        # unfilled placeholder template (keeper-main-CHANGE-ME
        # and glued-on variants, any source, any case): two
        # keepers on it share one fence identity and re-adopt
        # each other's token.  Shadow/--check warn; --execute
        # refuses outright.
        if holder_id and is_placeholder_secret(holder_id):
            msg = (f"holder id {holder_id!r} is a placeholder; "
                   "set a unique --holder-id / KEEPER_HOLDER_ID "
                   "/ keeper.holder_id per keeper process")
        else:
            msg = ("holder id derived from hostname; set a "
                   "unique --holder-id / KEEPER_HOLDER_ID per "
                   "keeper process before running more than one "
                   "keeper")
        if execute and not check:
            errors.append(msg + "; refusing --execute")
        else:
            warnings.append(msg)
    if execute and state_dir:
        path = Path(state_dir)
        probe = path if path.exists() else path.parent
        if not os.access(probe, os.W_OK):
            errors.append(
                f"state dir {state_dir} is not writable; handover/"
                "fence state could not be persisted")
    return errors, warnings



# Provider/platform keys the registry spec consumes (common to
# both provider types, plus the generic auth/state/timeout
# spellings): they must NOT reach GenericHttpAdapter raw.  The
# adapter rejects unknown keys, so a common key leaking through
# (ready_path, run_cap_minutes, api_timeout_seconds, ...) made a
# whitelisted config fail on the legacy path while the registry
# path worked; and alias spellings left beside the normalised
# value (timeout beside timeout_seconds, auth_env/secret_env
# beside api_key_env, an empty auth_header) made the adapter
# pick a different value than the spec -- or refuse outright.
# Both pcfg builders therefore share ONE filter/normalise step:
# strip every spec key, then re-add exactly one resolved value
# per concept.  Truly unknown keys are NOT stripped: they still
# reach the adapter and fail closed there.
_GENERIC_SPEC_KEYS = frozenset({
    "type", "api_base_env", "base_url",
    "api_key_env", "auth_env", "secret_env",
    "auth_header", "auth_prefix", "state_map",
    "api_timeout_seconds", "timeout_seconds", "timeout",
    "ready_timeout_seconds", "app_ready_timeout_seconds",
    "poll_interval_seconds", "ready_path", "ready_url",
    "ready_expect", "app_ready_required",
    "run_cap_minutes", "cooldown_minutes",
    "allowed_machine_ids",
})


def _validate_declared_allowed(source: dict,
                               allowed_machine_ids,
                               fleet_machine_ids) -> None:
    """Judge a hand-written ``allowed_machine_ids`` declaration
    before pcfg filtering replaces it with the derived
    allowlist: the declaration must never be silently
    discarded dead config (an operator who wrote a narrower
    or wrong allowlist believes it is wired).  It must be a
    non-empty list/tuple of distinct machine-id strings,
    name only service machines in the fleet, and include
    every machine this client is derived for -- a platform
    fleet declaration ``[a, b]`` is therefore valid for a
    per-machine registry client derived as ``[a]`` (the
    client is narrowed to its own machine, never widened
    past the declaration), while ``[b]`` for machine ``a``,
    an unknown/coordinator id, duplicates, a bare string or
    unhashable/non-string entries are startup errors.  On
    the legacy fleet path derived == fleet, so the same
    rule is exact agreement with the service machines."""
    if "allowed_machine_ids" not in source:
        return
    declared = source["allowed_machine_ids"]
    derived = list(allowed_machine_ids)
    fleet = list(fleet_machine_ids)
    if (not isinstance(declared, (list, tuple))
            or not declared
            or any(not isinstance(mid, str) or not mid
                   for mid in declared)
            or len(set(declared)) != len(declared)
            or len({m.casefold() for m in declared}) != len(declared)
            or not set(declared) <= set(fleet)
            or not set(derived) <= set(declared)):
        raise ValueError(
            "allowed_machine_ids declaration "
            f"{declared!r} does not agree with config service "
            f"machines {sorted(fleet)} for a client derived "
            f"for {sorted(derived)}: it must be a non-empty "
            "list of distinct service machine ids including "
            "every machine this client serves (fix or remove "
            "the declaration; the derived allowlist is never "
            "silently substituted for a contradictory one)")


def _generic_pcfg(source: dict, *, base_url, api_key_env,
                  auth_header, auth_prefix, state_map,
                  timeout_seconds, allowed_machine_ids,
                  fleet_machine_ids=None) -> dict:
    """Adapter config from a platform/provider block: spec keys
    filtered out, single-source resolved values re-added.

    ``timeout_seconds`` is the ONLY timeout spelling the adapter
    sees (spec precedence api_timeout_seconds > timeout_seconds
    > timeout > keeper.api_timeout_seconds > 10, resolved by
    the caller); ``api_key_env`` the only credential-env spelling
    (api_key_env > auth_env > secret_env); an empty/absent
    ``auth_header`` is omitted so the adapter default applies
    instead of an invalid empty header, and ``auth_prefix`` is
    omitted when None so the adapter's per-header default
    applies.  ``paths.state`` is renamed to ``get_state`` (only
    when ``get_state`` is absent; both present still fails in
    the adapter, never silently picks one).  A declared
    ``allowed_machine_ids`` in ``source`` is validated
    against the derived allowlist/fleet before filtering
    (see ``_validate_declared_allowed``), never silently
    dropped."""
    _validate_declared_allowed(
        source, allowed_machine_ids,
        allowed_machine_ids if fleet_machine_ids is None
        else fleet_machine_ids)
    pcfg = {k: v for k, v in source.items()
            if k not in _GENERIC_SPEC_KEYS}
    paths = pcfg.get("paths")
    if isinstance(paths, dict):
        paths = dict(paths)
        if "state" in paths and "get_state" not in paths:
            paths["get_state"] = paths.pop("state")
        pcfg["paths"] = paths
    pcfg["base_url"] = base_url
    pcfg["api_key_env"] = api_key_env
    if auth_header:
        pcfg["auth_header"] = auth_header
    if auth_prefix is not None:
        pcfg["auth_prefix"] = auth_prefix
    if state_map is not None:
        pcfg["state_map"] = dict(state_map)
    pcfg["timeout_seconds"] = timeout_seconds
    pcfg["allowed_machine_ids"] = list(allowed_machine_ids)
    return pcfg


def _build_registry_adapter(cfg: dict):
    """Mixed-fleet adapter: one client per machine, routed by the
    ProviderRegistry.  Each machine uses its own provider type,
    credential env vars, state map and API timeout."""
    errors, _warnings = validate_specs(
        cfg, require_secrets=True,
        handover_enabled=isinstance(cfg.get("handover"), dict)
        and cfg["handover"].get("enabled") is True)
    if errors:
        raise ValueError("; ".join(errors))
    specs = specs_from_config(cfg)
    platform = _strip_comments(cfg.get("platform") or {})
    clients = {}
    for machine in _config_machines(cfg):
        if machine.get("role") != "service":
            continue
        mid = machine["id"]
        spec = specs[mid]
        merged = dict(platform)
        provider = _strip_comments(machine.get("provider") or {})
        for key, value in provider.items():
            if key in ("paths", "state_map", "methods", "bodies",
                       "headers") and isinstance(value, dict) \
                    and isinstance(merged.get(key), dict):
                combined = dict(merged[key])
                combined.update(value)
                merged[key] = combined
            else:
                merged[key] = value
        # A declared allowlist is judged for every client
        # type, not only generic_http pcfg: an instabox
        # client derived for [mid] must not silently ignore
        # a contradictory declaration either.
        _validate_declared_allowed(merged, [mid], list(specs))
        if spec.provider_type == "instabox":
            from instabox_adapter import InstaBoxAdapter
            base = os.environ.get(spec.api_base_env, "") \
                or os.environ.get("INSTABOX_API_BASE", "")
            clients[mid] = InstaBoxAdapter(
                api_base=base,
                api_key=os.environ.get(spec.api_key_env, ""),
                timeout_seconds=spec.api_timeout_seconds,
                allowed_machine_ids=[mid])
        else:
            from generic_http_adapter import GenericHttpAdapter
            pcfg = _generic_pcfg(
                merged,
                base_url=os.environ.get(spec.api_base_env, "")
                or spec.api_base_url,
                api_key_env=spec.api_key_env,
                auth_header=spec.auth_header,
                auth_prefix=spec.auth_prefix,
                state_map=spec.state_map,
                timeout_seconds=spec.api_timeout_seconds,
                allowed_machine_ids=[mid],
                fleet_machine_ids=list(specs))
            clients[mid] = GenericHttpAdapter.from_config(pcfg)
    return ProviderRegistry(specs, clients)



def build_adapter(cfg: dict):
    if has_per_machine_provider(cfg):
        return _build_registry_adapter(cfg)
    platform = cfg.get("platform") or {}
    if not isinstance(platform, dict):
        raise ValueError("config.platform must be an object")
    platform = _strip_comments(platform)
    keeper_cfg = _strip_comments(cfg.get("keeper") or {})
    # keeper.api_timeout_seconds is wired, not decorative: it is the
    # default adapter API timeout when the platform section / env
    # does not set its own.
    api_timeout = keeper_cfg.get("api_timeout_seconds") \
        if isinstance(keeper_cfg, dict) else None
    if platform.get("type", "instabox") == "generic_http":
        from generic_http_adapter import GenericHttpAdapter
        # Resolve the spec-owned concepts exactly as
        # spec_from_machine does (same precedence, same
        # defaults), then share the registry path's
        # filter/normalise step -- the legacy shape must not
        # diverge: common keys (ready_*/run_cap/...) are spec
        # input, not adapter options; timeout has ONE source
        # (api_timeout_seconds > timeout_seconds > timeout >
        # keeper.api_timeout_seconds > 10); credential env has
        # one spelling (api_key_env > auth_env > secret_env >
        # PLATFORM_API_KEY, the name validate_specs checks);
        # the API base env (api_base_env, default
        # PLATFORM_API_BASE) wins over a literal base_url, as
        # on the registry path.
        if api_timeout is not None and (
                isinstance(api_timeout, bool)
                or not isinstance(api_timeout, (int, float))
                or not 0 < api_timeout <= 30):
            raise ValueError(
                "keeper.api_timeout_seconds must be in (0, 30], "
                f"got {api_timeout!r}")
        raw_timeout = platform.get(
            "api_timeout_seconds",
            platform.get("timeout_seconds",
                         platform.get("timeout")))
        timeout_seconds = raw_timeout if raw_timeout is not None \
            else (api_timeout if api_timeout is not None else 10.0)
        api_key_env = platform.get("api_key_env") \
            or platform.get("auth_env") \
            or platform.get("secret_env") or "PLATFORM_API_KEY"
        api_base_env = platform.get("api_base_env") \
            or "PLATFORM_API_BASE"
        for name, value in (("api_key_env", api_key_env),
                            ("api_base_env", api_base_env)):
            if not isinstance(value, str) \
                    or not _ENV_KEY_RE.match(value):
                raise ValueError(
                    f"platform.{name} must be an env var NAME "
                    f"(secrets never live in config), got {value!r}")
        # Derive the allowlist from config (single source); a
        # hand-written one is validated in _generic_pcfg
        # (derived == fleet here, so exact agreement).
        service_ids = [m["id"] for m in _config_machines(cfg)
                       if m.get("role") == "service"]
        pcfg = _generic_pcfg(
            platform,
            base_url=os.environ.get(api_base_env, "")
            or str(platform.get("base_url") or "").strip(),
            api_key_env=api_key_env,
            auth_header=str(platform.get("auth_header") or ""),
            auth_prefix=platform.get("auth_prefix"),
            state_map=(normalize_state_map(
                platform.get("state_map"), where="platform")
                if platform.get("state_map") is not None else None),
            timeout_seconds=timeout_seconds,
            allowed_machine_ids=service_ids,
            fleet_machine_ids=service_ids)
        return GenericHttpAdapter.from_config(pcfg)
    if platform.get("type", "instabox") != "instabox":
        raise ValueError("platform.type must be instabox or generic_http")
    _validate_declared_allowed(
        platform,
        [m["id"] for m in _config_machines(cfg)
         if m.get("role") == "service"],
        [m["id"] for m in _config_machines(cfg)
         if m.get("role") == "service"])
    _validate_instabox_env(cfg)
    if api_timeout is not None \
            and not os.environ.get("INSTABOX_TIMEOUT_SECONDS"):
        os.environ["INSTABOX_TIMEOUT_SECONDS"] = str(api_timeout)
    from instabox_adapter import adapter_from_env
    return adapter_from_env()


class _GeneratedFileRefused(ValueError):
    """A generated-file destination was refused at preflight
    (exists without force / symlink / not a regular file).
    ``exists`` distinguishes the plain overwrite refusal (exit 1,
    the historical --init/--generate-sentinel口径) from the
    unsafe-destination refusal (exit 2)."""

    def __init__(self, message: str, *, exists: bool = False):
        super().__init__(message)
        self.exists = exists


def _fsync_dir_best_effort(directory: Path) -> None:
    """Directory fsync after a landed rename: best-effort, same
    口径 as scheduler/runtime/entry (reporting failure after the
    file has landed would tear caller state)."""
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


def _preflight_generated(items: list) -> None:
    """Judge every ``(path, text, mode, overwrite)`` destination
    BEFORE any write: a symlink is refused even when overwriting
    (never write secrets/config through a link, never silently
    replace an operator-placed link), a non-regular destination
    is refused, an existing regular file needs its overwrite
    flag.  ALIASED destinations in one set are refused too: two
    spellings of one file (``./x`` vs ``x``, a symlinked parent
    directory -- caught by realpath) or two hardlinks to one
    inode would otherwise let the second commit silently
    clobber/roll back the first."""
    seen_real: dict = {}
    seen_inode: dict = {}
    for path, _text, _mode, overwrite in items:
        real = unicodedata.normalize(
            "NFC", os.path.realpath(path)).casefold()
        if real in seen_real:
            raise _GeneratedFileRefused(
                f"{path} and {seen_real[real]} name the same "
                "file in one generated set (alias); refusing to "
                "guess which content wins")
        seen_real[real] = path
        try:
            st = os.lstat(path)
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(st.st_mode):
            raise _GeneratedFileRefused(
                f"{path} is a symlink; refusing to write "
                "generated files through it or replace it -- "
                "remove the link or choose another path")
        if not stat.S_ISREG(st.st_mode):
            raise _GeneratedFileRefused(
                f"{path} exists and is not a regular file; "
                "refusing to generate over it")
        inode = (st.st_dev, st.st_ino)
        if inode in seen_inode:
            raise _GeneratedFileRefused(
                f"{path} and {seen_inode[inode]} are hardlinks "
                "to the same file in one generated set (alias); "
                "refusing to guess which content wins")
        seen_inode[inode] = path
        if not overwrite:
            raise _GeneratedFileRefused(
                f"{path} exists", exists=True)


def _same_file_alias(a: Path, b: Path) -> bool:
    """True when two paths name one file: same realpath (covers
    ``./``/``..`` spellings and symlinked parents, existing or
    not) or, when both exist, the same inode (hardlinks)."""
    # Case/NFC-folded realpaths too: on a case-insensitive or
    # normalising filesystem (APFS/NTFS) Config.json and
    # config.json are one file even though neither exists yet
    # for the inode check below; on Linux refusing the pair
    # is merely conservative.
    fold = lambda p: unicodedata.normalize(
        "NFC", os.path.realpath(p)).casefold()
    if fold(a) == fold(b):
        return True
    try:
        sta, stb = os.lstat(a), os.lstat(b)
    except OSError:
        return False
    return (sta.st_dev, sta.st_ino) == (stb.st_dev, stb.st_ino)


def _ensure_generated_parent(parent: Path) -> None:
    """Create missing parent directories mode 0700 each.

    ``mkdir(parents=True)`` leaves intermediate directories at
    the umask default, so a freshly created secrets directory
    could be world-traversable even though the files land
    0600.  Each missing component is created 0700; a
    component that appears concurrently as a symlink or
    non-directory is refused rather than followed."""
    missing = []
    cur = parent
    while not os.path.lexists(cur):
        missing.append(cur)
        if cur.parent == cur:
            break
        cur = cur.parent
    for directory in reversed(missing):
        try:
            os.mkdir(directory, 0o700)
        except FileExistsError:
            st = os.lstat(directory)
            if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
                raise _GeneratedFileRefused(
                    f"{directory} appeared as a symlink or "
                    "non-directory during generation; refusing")
        _fsync_dir_best_effort(directory.parent)
    if not parent.is_dir():
        raise _GeneratedFileRefused(
            f"{parent} is not a directory; refusing to "
            "generate files in it")


def _write_generated_files(items: list) -> None:
    """Write a generated set as one unit, or leave it as found.

    Full preflight (alias/symlink/non-regular/exists) first,
    create parents, re-preflight, stage EVERY file to a temp in
    its own directory (mode set before commit, fsynced), then
    hardlink-backup every destination that already exists and
    will be overwritten, and only then commit each atomically:
    ``os.replace`` over a backed-up destination (inode re-checked
    first, so a file swapped in after preflight is never
    clobbered), ``os.link`` where the destination was absent
    (fails rather than overwriting a file that appeared after
    preflight, force or not).

    If ANY commit step fails after earlier files have landed,
    the already-written files are ROLLED BACK in reverse order:
    overwritten files are restored from their hardlink backup
    (same inode: content, mode and ownership intact), newly
    created files are removed.  Backups are deleted only after
    the whole set commits; if that cleanup only partly succeeds,
    a file whose backup was already deleted can no longer be
    restored -- its NEW content is left in place and listed as
    not rolled back, never deleted to fake a rollback (only a
    destination that was originally absent is removed).  If
    rollback itself cannot restore something, the error carries
    an explicit list of what was
    rolled back and what was not (with the retained backup path
    for manual recovery) -- never a silent half-written set.
    A refusal/staging/backup failure touches no destination."""
    _preflight_generated(items)
    encoded = [(path, text.encode("utf-8"), mode, overwrite)
               for path, text, mode, overwrite in items]
    for path, _data, _mode, _overwrite in encoded:
        _ensure_generated_parent(path.parent)
    _preflight_generated(items)  # re-judge after parent creation
    # Pin each parent directory's identity: if a parent path
    # is swapped for another directory (symlink/bind) after
    # staging, committing through the spelling would land
    # the generated file in the wrong place.  Re-checked
    # before backup, before every commit and before rollback.
    parent_ids = {}
    for path, _data, _mode, _overwrite in encoded:
        st = os.stat(path.parent)
        parent_ids[str(path)] = (st.st_dev, st.st_ino)

    def _check_parent(path) -> None:
        st = os.stat(path.parent)
        if (st.st_dev, st.st_ino) != parent_ids[str(path)]:
            raise OSError(
                f"{path.parent} changed during generation; "
                "refusing to write through the replacement")
    # entry: [tmp, path, overwrite, backup|None, existed_inode,
    #         committed, tmp_consumed, staged_inode]
    staged: list = []
    failing = None
    try:
        for path, data, mode, overwrite in encoded:
            fd, tmp_name = tempfile.mkstemp(
                dir=str(path.parent),
                prefix=f".{path.name}.", suffix=".tmp")
            entry = [Path(tmp_name), path, overwrite, None, None,
                     False, False, None]
            staged.append(entry)
            try:
                fst = os.fstat(fd)
                entry[7] = (fst.st_dev, fst.st_ino)
                os.fchmod(fd, mode)
                view = memoryview(data)
                while view:
                    view = view[os.write(fd, view):]
                os.fsync(fd)
            finally:
                os.close(fd)
        # Re-judge after staging, then snapshot + backup every
        # pre-existing destination BEFORE the first commit.
        _preflight_generated(items)
        for entry in staged:
            _tmp, path, overwrite = entry[0], entry[1], entry[2]
            failing = path
            _check_parent(path)
            try:
                st = os.lstat(path)
            except FileNotFoundError:
                continue  # absent: commit by link, rollback=unlink
            if not stat.S_ISREG(st.st_mode):
                raise _GeneratedFileRefused(
                    f"{path} is no longer a regular file; "
                    "refusing to generate over it")
            if not overwrite:
                raise FileExistsError(
                    f"{path} appeared during generation")
            entry[4] = (st.st_dev, st.st_ino)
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
            entry[3] = backup
            _fsync_dir_best_effort(path.parent)
        failing = None
        for entry in staged:
            tmp, path = entry[0], entry[1]
            failing = path
            _check_parent(path)
            if entry[4] is not None:
                st = os.lstat(path)
                if not stat.S_ISREG(st.st_mode) or \
                        (st.st_dev, st.st_ino) != entry[4]:
                    raise OSError(
                        f"{path} changed during generation; "
                        "refusing to overwrite the replacement")
                os.replace(tmp, path)
                entry[5] = entry[6] = True
            else:
                os.link(tmp, path)  # FileExists: never overwrite
                entry[5] = True
                os.unlink(tmp)
                entry[6] = True
            _fsync_dir_best_effort(path.parent)
        failing = None
        # Whole set committed: only now drop the backups (a
        # leftover backup of .env would be a second secrets
        # copy, so a cleanup failure rolls the set back too).
        for entry in staged:
            if entry[3] is not None:
                failing = entry[1]
                os.unlink(entry[3])
                entry[3] = None
                _fsync_dir_best_effort(entry[1].parent)
        failing = None
    except BaseException as exc:
        rolled_back: list = []
        failures: list = []
        for entry in reversed(staged):
            _tmp, path, _ow, backup = entry[0], entry[1], \
                entry[2], entry[3]
            if entry[5]:  # committed: restore or remove
                try:
                    _check_parent(path)
                    # Only roll back OUR file: if the destination
                    # was swapped after commit, deleting/restoring
                    # over the replacement would destroy foreign
                    # content -- report it instead.
                    cur = os.lstat(path)
                    if entry[7] is not None and \
                            (cur.st_dev, cur.st_ino) != entry[7]:
                        raise OSError(
                            "destination was replaced after commit; "
                            "refusing to roll back over it")
                    if backup is not None:
                        os.replace(backup, path)
                        entry[3] = None
                    elif entry[4] is None:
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
                # Never committed: original untouched, drop backup.
                try:
                    os.unlink(backup)
                    entry[3] = None
                except OSError as rb_exc:
                    failures.append(
                        f"{path}: removing unused backup {backup} "
                        f"failed ({type(rb_exc).__name__}: "
                        f"{rb_exc}); remove it manually")
        for entry in staged:
            if not entry[6]:
                try:
                    os.unlink(entry[0])
                except OSError:
                    pass
        if failures:
            raise _GeneratedFileRefused(
                f"generated write failed "
                f"({type(exc).__name__}: {exc}); rollback "
                "incomplete -- rolled back: "
                f"{rolled_back or 'none'}; NOT rolled back:\n  - "
                + "\n  - ".join(failures)) from exc
        if isinstance(exc, FileExistsError) and failing is not None:
            raise _GeneratedFileRefused(
                f"{failing} exists", exists=True) from exc
        if rolled_back and isinstance(exc, OSError):
            raise OSError(
                f"{exc}; rolled back already-written: "
                f"{rolled_back}") from exc
        raise

def _atomic_write_text(path: Path, text: str, mode: int = 0o644,
                       *, overwrite: bool = True) -> None:
    _write_generated_files([(path, text, mode, overwrite)])


def cmd_init(args) -> int:
    config_path, env_path = Path(args.config), Path(args.env_file)
    if _same_file_alias(config_path, env_path):
        # Even when an existing .env is "kept" (not a write
        # destination), --force writing the config onto the same
        # file would clobber the secrets it claims to keep.
        print(f"error: --config {config_path} and --env-file "
              f"{env_path} name the same file (alias); refusing "
              "--init", file=sys.stderr)
        return 2
    if isinstance(args.machines, bool) or not 2 <= args.machines <= 5:
        print(f"error: --machines must be between 2 and 5, got "
              f"{args.machines}", file=sys.stderr)
        return 2
    n = args.machines
    labels = ["A", "B", "C", "D", "E"][:n]
    machines = []
    for label in labels:
        provider = {
            "type": args.platform,
            "ready_path": "/readyz", "app_ready_required": True,
            "api_timeout_seconds": 10, "ready_timeout_seconds": 300,
            "app_ready_timeout_seconds": 300,
            "poll_interval_seconds": 5,
            "run_cap_minutes": 120, "cooldown_minutes": 60,
            "_comment": "this machine's own provider: type, credential "
                        "env names, state_map, timeouts and run cap; "
                        "machines may be on different clouds -- edit "
                        "per machine. Rotation uses the weakest cap.",
        }
        if args.platform == "generic_http":
            provider.update({
                "api_base_env": f"PLATFORM_{label}_API_BASE",
                "api_key_env": f"PLATFORM_{label}_API_KEY",
                "auth_header": "Authorization",
                "auth_prefix": "Bearer ",
                "paths": {"get_state": "/machines/{machine_id}",
                          "resume": "/machines/{machine_id}/resume",
                          "suspend": "/machines/{machine_id}/suspend",
                          "start": "/machines/{machine_id}/start"},
                "state_field": "status",
                "state_map": {"running": "running",
                              "suspended": "suspended",
                              "cooldown": "cooldown", "down": "down"},
            })
        else:
            provider.update({
                "api_base_env": f"ACCOUNT_{label}_API_BASE",
                "api_key_env": f"ACCOUNT_{label}_API_KEY",
            })
        machines.append({
            "id": f"machine-{label.lower()}", "role": "service",
            "account": label,
            "base_url": f"https://machine-{label.lower()}.example.com",
            "provider": provider,
        })
    if args.coordinator:
        # Optional heavy-work machine: never serves, not in rotation.
        machines.append({"id": "machine-coordinator", "role": "coordinator",
                         "account": "COORD",
                         "base_url": "https://coordinator.example.com",
                         "_comment": "coordinator: background work only, "
                                     "not a service/rotation machine"})
    cfg = {
        "_comment": "Replace placeholders. Secrets ONLY in .env, never here.",
        "platform": {"type": args.platform,
                     "_comment": "fleet-wide provider defaults; each "
                                 "machine's provider block overrides "
                                 "per key (mixed clouds: set type/env/"
                                 "state_map/timeouts per machine)"},
        "machines": machines,
        "shift_minutes": 180, "run_cap_minutes": 120,
        "idle_pause_minutes": 30, "cooldown_minutes": 60,
        "prewarm_minutes": 5,
        "handover": {"enabled": True, "drain_seconds": 30,
                     "entry_timeout_seconds": 120,
                     "fault_exclude_minutes": 60,
                     "startup_margin_seconds": 60,
                     "_comment": "persisted handover state machine; "
                                 "switch only when incoming is "
                                 "running AND /readyz-ready; failures "
                                 "keep the old machine serving"},
        "pad_skip": {"pad_minutes": 15, "guard_minutes": 45,
                     "_comment": "pad_minutes: hand over this long before "
                     "the run cap (PAD). guard_minutes: coordinator "
                     "heavy-work window guard, used by scheduler "
                     "coordinator_deploy_window, not by the keeper tick."},
        "rotation": {"anchor_epoch": int(time.time())},
        "keeper": {"fail_closed": True, "tick_seconds": 60,
                   "suspend_after_minutes": 5, "api_timeout_seconds": 10,
                   "max_consecutive_failures": 5,
                   "holder_id": "",
                   "_comment": "holder_id: unique per keeper process "
                   "(or --holder-id / KEEPER_HOLDER_ID). "
                   "api_timeout_seconds: default adapter API timeout."},
        "sentinel": {"enabled": False,
                     "base_url": "https://sentinel.example.com",
                     "token_env": "SENTINEL_TOKEN",
                     "_comment": "token (>=16 chars) only in .env; "
                     "heartbeat sends it as X-Sentinel-Token."},
        "entry": {"target_file": "", "webhook_url": "",
                  "token_env": "ENTRY_TOKEN", "file_mode": "0640",
                  "_comment": "optional entry-layer duty push; only "
                  "pushed once duty is confirmed running. token_env "
                  '"" = webhook needs no auth.'},
    }
    # Build BOTH files fully, then write them as one generated
    # set (full destination preflight -> stage -> atomic commit,
    # never through a symlink): a refused/failed --init leaves
    # neither a new config beside an unwritten .env nor a
    # clobbered secrets file.  Secrets file: --force (config)
    # must NEVER clobber filled-in secrets; only the separate,
    # explicit --force-env overwrites it.  An existing .env that
    # is kept is not a write destination and is not judged.
    keep_env = os.path.lexists(env_path) and not args.force_env
    # config.json is generated 0600, not 0644: once filled in
    # it carries real machine ids and resting-machine direct
    # links (base_url).  If the keeper runs as another user
    # (systemd/cron/Docker uid), chown it to that user -- do
    # not widen the mode to paper over an owner mismatch.
    items = [(config_path, json.dumps(cfg, indent=2) + "\n",
              0o600, bool(args.force))]
    if not keep_env:
        lines = ["# Secrets only. chmod 600 this file. Never commit it.",
                 "# Unique per keeper process/host:",
                 "KEEPER_HOLDER_ID=keeper-main-CHANGE-ME"]
        service = [m for m in machines if m["role"] == "service"]
        if args.platform == "generic_http":
            for m in service:
                lines += [f"PLATFORM_{m['account']}_API_BASE="
                          "https://api.example.com",
                          f"PLATFORM_{m['account']}_API_KEY=replace-me"]
        else:
            lines.append("INSTABOX_API_BASE=https://api.example.com")
            for m in service:
                lines += [f"ACCOUNT_{m['account']}_API_KEY=replace-me",
                          f"ACCOUNT_{m['account']}_MACHINE_ID={m['id']}"]
        lines += ["SENTINEL_TOKEN=replace-me", "ENTRY_TOKEN="]
        items.append((env_path, "\n".join(lines) + "\n",
                      0o600, bool(args.force_env)))
    try:
        _write_generated_files(items)
    except _GeneratedFileRefused as exc:
        if exc.exists:
            print(f"{config_path} exists; pass --force to overwrite "
                  "the config (the .env secrets file is never "
                  "overwritten by --force; see --force-env)")
            return 1
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except OSError as exc:
        print(f"error: cannot write generated files: "
              f"{type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    if keep_env:
        print(f"kept existing {env_path} untouched (secrets are never "
              "overwritten by --force; use --force-env only if you "
              "really mean to regenerate placeholders)")
    print(f"wrote {config_path} and {env_path}")
    print("next: 1) edit machine ids/base_urls in config  "
          "2) fill real keys + a unique KEEPER_HOLDER_ID in .env  "
          "3) python3 examples/keeper_main.py --check")
    print("note: config + .env are mode 0600 (config will hold "
          "real machine ids/direct links); if the keeper runs "
          "as another user, chown both files to that user "
          "instead of widening permissions")
    return 0


def cmd_generate_sentinel(args) -> int:
    out = Path(args.generate_sentinel)
    try:
        # allow_placeholders only so we can report precisely what is
        # still a placeholder; generation itself refuses placeholders.
        cfg = load_config(args.config, allow_placeholders=True)
    except (OSError, ValueError) as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 2
    machines = cfg.get("sentinel_machines") or []
    problems = []
    # The sentinel table itself caps at 64 machines
    # (machines_table_invalid past that): refuse HERE, at
    # generation time, instead of writing a wrangler.toml the
    # sentinel will reject whole.  load_config deliberately
    # still loads a larger fleet -- it may never use the
    # sentinel -- so this cap belongs to generation only.
    if len(machines) > 64:
        problems.append(
            f"{len(machines)} machines exceed the sentinel "
            "table cap of 64; refusing to generate a table "
            "the sentinel would reject")
    for m in machines:
        # Same id口径 load_config enforces (1-128 chars,
        # alphanumeric first, then [A-Za-z0-9._-], no ".."),
        # re-checked here so generation never emits a table
        # the sentinel/entry layer refuses even if the config
        # path loosens later.
        if not isinstance(m, dict) or not isinstance(m.get("id"), str) \
                or not re.fullmatch(
                    r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", m["id"]) \
                or ".." in m["id"]:
            problems.append(f"machine id {m.get('id')!r} is not a safe id")
            continue
        base = m.get("baseUrl") or ""
        if not _provider_valid_url(base):
            problems.append(
                f"machine {m['id']} base_url {base!r} is still a "
                "placeholder or not a clean https URL")
        if m.get("role") not in ("service", "coordinator"):
            problems.append(f"machine {m['id']} role must be "
                            "service/coordinator")
    if sum(1 for m in machines if isinstance(m, dict)
           and m.get("role") == "service") < 2:
        problems.append("need at least 2 service machines")
    if problems:
        print("error: refusing to generate sentinel config:"
              "\n  - " + "\n  - ".join(problems)
              + "\nfix the config (real machine ids/base_urls, "
              "at most 64 machines) first",
              file=sys.stderr)
        return 2
    alias_errors = _runtime_path_alias_errors(
        cfg, config_path=args.config, env_path=args.env_file,
        state_dir=args.state_dir,
        extra=(("sentinel output", str(out)),))
    if alias_errors:
        print("error: refusing to generate sentinel config:\n  - "
              + "\n  - ".join(alias_errors), file=sys.stderr)
        return 2
    machines_js = json.dumps(machines, indent=2)
    if "'''" in machines_js:  # TOML literal-string breakout guard
        print("error: machine table contains '''; refusing to embed",
              file=sys.stderr)
        return 2
    try:
        _atomic_write_text(out, (
            "# Generated from config.json -- regenerate after config changes\n"
            "# (keeper_main.py --generate-sentinel wrangler.toml --force).\n"
            "# Deploy: examples/deploy/deploy-sentinel.sh (probe_only default)\n"
            'name = "tribox-sentinel"\nmain = "sentinel/worker.js"\n'
            'compatibility_date = "2024-11-01"\n\n[triggers]\n'
            'crons = ["*/5 * * * *"]\n\n[vars]\nSENTINEL_MODE = "probe_only"\n'
            f"SENTINEL_MACHINES_JSON = '''{machines_js}'''\n\n"
            "[[kv_namespaces]]\nbinding = \"SENTINEL_KV\"\n"
            'id = "<your-kv-namespace-id>"\n'), 0o600,
            overwrite=bool(args.force))
    except _GeneratedFileRefused as exc:
        if exc.exists:
            print(f"error: {out} exists; pass --force to regenerate "
                  "it (your KV id / edits would be lost -- "
                  "re-check after)", file=sys.stderr)
            return 1
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except OSError as exc:
        print(f"error: cannot write {out}: "
              f"{type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    print(f"wrote {out} (mode 0600: it carries real machine "
          "ids/direct links; chown it to the deploy user if "
          "that is not you, do not widen the mode); set KV id, "
          "then: wrangler secret put SENTINEL_TOKEN"
          " && wrangler deploy (or examples/deploy/deploy-sentinel.sh)")
    return 0


def _resolve_holder_id(args, cfg: dict) -> tuple[str, bool]:
    """(holder_id, explicit?) -- flag > env > config > hostname.

    The highest-priority PRESENT value wins, but a placeholder
    value (same substring口径 as secrets, any case: the
    generated ``keeper-main-CHANGE-ME``, ``keeper-change-me-1``,
    ``placeholder-keeper``, ``your-holder`` ...) is NOT
    explicit -- it is an unfilled template, and silently
    falling through to a lower-priority source (or the
    hostname) would hide the operator's unfinished edit.
    Preflight refuses --execute on a non-explicit holder;
    runtime.KeeperRunner refuses a placeholder holder under
    execute too (defence in depth)."""
    keeper_cfg = cfg.get("keeper") if isinstance(cfg, dict) else None
    cfg_holder = keeper_cfg.get("holder_id") \
        if isinstance(keeper_cfg, dict) else None
    candidates = (
        args.holder_id,
        os.environ.get("KEEPER_HOLDER_ID", "").strip(),
        cfg_holder.strip() if isinstance(cfg_holder, str) else "",
    )
    for value in candidates:
        if value:
            return value, not is_placeholder_secret(value)
    host = re.sub(r"[^A-Za-z0-9._-]", "-", socket.gethostname()) or "host"
    return f"keeper-{host}", False

def _tick_exit_code(result, *, execute: bool) -> int:
    """--once exit code: a tick blocked by an unresolved
    pending intent (no new plan writes this tick) is not a
    success a cron/supervisor should sleep on, even though
    the tick itself did not raise.  The runtime discards a
    pending intent after its age cap, so this is a bounded
    block -- but each blocked one-shot must say so."""
    if execute and isinstance(result, dict) \
            and result.get("pending_blocked"):
        return 1
    return 0


def main(argv=None) -> int:
    # allow_abbrev=False: argparse prefix matching would silently
    # accept --exec for --execute and --force- for --force-env
    # (destroying filled-in .env secrets) -- dangerous switches
    # must be spelled in full.
    ap = argparse.ArgumentParser(
        description="tribox keeper (shadow default)",
        allow_abbrev=False)
    ap.add_argument("--config", default="config.json")
    ap.add_argument("--env-file", default=".env")
    ap.add_argument("--state-dir", default=".keeper-state")
    ap.add_argument("--init", action="store_true",
                    help="generate config+.env in the --platform shape "
                         "(generic platforms: --init --platform "
                         "generic_http; editing the platform section "
                         "afterwards does not switch machines that "
                         "already carry a provider block)")
    ap.add_argument("--machines", type=int, default=3,
                    help="service machines for --init (2-5, default 3)")
    ap.add_argument("--coordinator", action="store_true",
                    help="--init: add a non-serving coordinator "
                         "machine (not in the rotation)")
    ap.add_argument("--platform", choices=["instabox", "generic_http"],
                    default="instabox",
                    help="--init provider shape baked into EACH "
                         "machine's provider block (default "
                         "instabox); afterwards edit each "
                         "machines[].provider -- the platform "
                         "section is only overridden defaults")
    ap.add_argument("--force", action="store_true",
                    help="overwrite config (--init) or wrangler.toml "
                         "(--generate-sentinel); never overwrites .env")
    ap.add_argument("--force-env", action="store_true",
                    help="DANGER: regenerate .env placeholders, "
                         "destroying filled-in secrets")
    ap.add_argument("--check", action="store_true",
                    help="read-only adapter verification, exits after")
    ap.add_argument("--once", action="store_true", help="single tick")
    ap.add_argument("--execute", action="store_true",
                    help="actually resume/suspend; default shadow")
    ap.add_argument("--interval", type=float,
                    help="tick seconds (default config keeper.tick_seconds)")
    ap.add_argument("--holder-id",
                    help="unique keeper holder id (or KEEPER_HOLDER_ID "
                         "env / keeper.holder_id config)")
    ap.add_argument("--generate-sentinel", metavar="PATH",
                    help="write wrangler.toml derived from config")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    if args.interval is not None and (
            not math.isfinite(args.interval)
            or not 5 <= args.interval <= 3600):
        ap.error("--interval must be a number of seconds between 5 "
                 f"and 3600, got {args.interval}")
    if args.init:
        return cmd_init(args)
    if args.generate_sentinel:
        return cmd_generate_sentinel(args)
    alias_errors = _runtime_path_alias_errors(
        None, config_path=args.config, env_path=args.env_file,
        state_dir=args.state_dir)
    if alias_errors:
        print("error: runtime path alias:\n  - "
              + "\n  - ".join(alias_errors), file=sys.stderr)
        return 2
    try:
        _load_env_file(Path(args.env_file))
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        # A missing .env is fine (secrets may come from the real
        # environment); an UNREADABLE one (directory, permission,
        # invalid UTF-8), a duplicate key or malformed quoting
        # is a startup config
        # error -- clean exit 2 like a bad config, never a
        # traceback and never a guessed value.
        print(f"env file error: cannot read {args.env_file}: "
              f"{type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    try:
        cfg = load_config(args.config)
    except (OSError, ValueError) as exc:
        print(f"config error: {exc}\n"
              "run --init first, then replace every placeholder",
              file=sys.stderr)
        return 2
    # Startup safety checks BEFORE building any adapter: config /
    # credential placeholders / machine mapping / state maps /
    # feasibility (weakest node) / clock.  Errors refuse startup.
    holder_id, holder_explicit = _resolve_holder_id(args, cfg)
    pf_errors, pf_warnings = preflight(
        cfg, execute=args.execute, check=args.check,
        holder_explicit=holder_explicit, holder_id=holder_id,
        state_dir=args.state_dir, config_path=args.config,
        env_path=args.env_file)
    for warning in pf_warnings:
        print(f"WARNING {warning}", file=sys.stderr)
    if pf_errors:
        print("error: startup safety checks failed:\n  - "
              + "\n  - ".join(pf_errors)
              + "\nfix config/.env, then re-run --check",
              file=sys.stderr)
        return 2
    try:
        adapter = build_adapter(cfg)
    except Exception as exc:
        print(f"adapter config error: {exc}\ncheck .env secrets/base URL "
              "and that env machine mapping matches config.json",
              file=sys.stderr)
        return 2
    if args.check:
        result = check_adapter(cfg, adapter)
        print(json.dumps(result, indent=2, ensure_ascii=False))
        print("check OK (read-only)" if result["ok"] else
              "check FAILED: fix keys/ids/base URL; nothing was touched")
        return 0 if result["ok"] else 1
    interval = args.interval
    if interval is None:
        raw_tick = (cfg.get("keeper") or {}).get("tick_seconds", 60) \
            if isinstance(cfg.get("keeper"), dict) else 60
        try:
            interval = float(raw_tick)
        except (TypeError, ValueError):
            print(f"config error: keeper.tick_seconds must be a number, "
                  f"got {raw_tick!r}", file=sys.stderr)
            return 2
        if not math.isfinite(interval) \
                or not 5 <= interval <= 3600:
            print("config error: keeper.tick_seconds must be in "
                  f"[5, 3600], got {interval}", file=sys.stderr)
            return 2
    prewarm = cfg.get("prewarm_minutes", 5)
    if isinstance(prewarm, (int, float)) and prewarm > 0 \
            and interval > float(prewarm) * 60:
        msg = (f"tick interval {interval}s is longer than the prewarm "
               f"window ({prewarm} min); ticks can miss prewarm")
        if args.execute and not args.once:
            print(f"error: {msg}; shorten --interval or widen "
                  "prewarm_minutes", file=sys.stderr)
            return 2
        print(f"WARNING {msg}", file=sys.stderr)
    try:
        runner = KeeperRunner(cfg, adapter, state_dir=args.state_dir,
                              execute=args.execute, holder_id=holder_id)
    except Exception as exc:
        print(f"keeper startup error: {exc}\ncheck config timings, "
              "state-dir permissions and holder id", file=sys.stderr)
        if os.environ.get("KEEPER_DEBUG"):
            raise
        return 2
    print(f"keeper {'EXECUTE' if args.execute else 'SHADOW'} mode; "
          f"holder {holder_id}; duty now: {runner.slot().duty_id}")
    try:
        if args.once:
            result = runner.tick()
            print(json.dumps(result, indent=2, ensure_ascii=False,
                             default=str))
            return _tick_exit_code(result, execute=args.execute)
        runner.run(interval_seconds=interval)
    except KeyboardInterrupt:
        print("stopped")
        return 0
    except Exception as exc:
        print(f"keeper error: {exc}", file=sys.stderr)
        if os.environ.get("KEEPER_DEBUG"):
            raise
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
