// Generic external sentinel (Cloudflare Workers style).
//
// Purpose: an outside watchdog for the case where every machine is
// asleep at once and no keeper is running to wake one.  It is a last
// resort, not a scheduler:
//
//   * It only ever probes the current DUTY machine.  Resting and
//     coordinator machines are protected: probing them wakes them
//     ("fake sleep"), aligns run clocks, and causes the simultaneous
//     cooldown this kit exists to prevent.  Protection applies to
//     every role, not just service machines.
//   * It wakes at most ONE machine, only after the duty machine has
//     been unreachable past a cold-start tolerance window.
//   * If the platform API says the duty machine is down/suspended,
//     it still checks the health endpoint before waking a standby:
//     platform status can lag reality, and waking a second machine
//     while the first is actually serving aligns their clocks.
//   * Fencing tokens above MAX_FENCE are rejected, never adopted.
//   * Public endpoints are rate-limited; the shared token is accepted
//     ONLY via the X-Sentinel-Token request header, never in a URL
//     (URLs end up in logs).
//
// Configuration is all placeholders: replace the example.com hosts and
// machine ids, bind a KV namespace as SENTINEL_KV, and set the
// SENTINEL_TOKEN secret via your platform's secret store (never in
// code).  The wake call itself is provider-specific: implement
// wakeMachine() against your provider's API with a credential taken
// from an environment secret.
//
// ⚠️  EXAMPLE, NOT TURNKEY -- pick ONE of two deployment modes and
// set it explicitly with the SENTINEL_MODE env var / var binding:
//
//   Mode A (SENTINEL_MODE="wake"): implement wakeMachine() for your
//   provider and store provider credentials ONLY as Worker secrets,
//   never in code, wrangler.toml vars, or the repo.  With one
//   account per machine (the usual free-tier shape) a single
//   credential CANNOT wake the other accounts' machines, so bind
//   one secret per account -- PROVIDER_CREDENTIAL_A / _B / _C,
//   matching each machine's `account` label in MACHINES below
//   (PROVIDER_API_BASE may be shared, or per-account
//   PROVIDER_API_BASE_A / _B / _C).  A machine whose account has no
//   bound credential is never woken with another account's key.
//   Understand the risk you accept: whoever compromises this
//   Worker can wake/suspend ALL your machines.  Scope credentials
//   as narrowly as the provider allows.  The wake endpoint/header
//   in wakeMachine() is a generalised example, NOT verified
//   against any provider's real API -- adapt and read-only-verify
//   it first (see README).  For three-account setups Mode B is
//   strongly preferred: three platform keys in a third-party
//   Worker is a lot of blast radius for a last-resort watchdog.
//
//   Mode B (SENTINEL_MODE="probe_only", the safe default): no
//   provider credential at all.  The sentinel only probes the duty
//   machine and records state, including a needsWake flag (visible
//   via /status) when the duty machine stays unreachable past the
//   tolerance window.  It wakes nothing -- even if a stray
//   PROVIDER_CREDENTIAL happens to be bound, probe_only mode
//   refuses to use it.  Pair it with an external keeper/alert
//   channel that watches needsWake and does the waking.  This is
//   the safer default if you do not want platform credentials
//   living in a third-party Worker at all.
//
//   If SENTINEL_MODE is unset the sentinel defaults to
//   "probe_only" (least privilege): merely binding a credential
//   secret must never silently arm the wake path.  Waking requires
//   explicitly setting SENTINEL_MODE="wake".  Any other value
//   fails closed: nothing is woken.
//
// Either way the sentinel is a last resort, not the keeper: it cannot
// run the rotation schedule, and it must never probe resting machines.
//
// Positioning (pick this consciously): this sentinel handles ONE case
// -- the keeper is alive and heartbeating, but the duty machine it
// named is unreachable (wake mode: wake the named standby once;
// probe_only: raise needsWake for an alert channel).  If heartbeats
// STOP (keeper dead), the duty assignment is untrusted -- the named
// machine may now be resting -- so the sentinel probes NOTHING and
// wakes NOTHING; it only raises needsWake / heartbeat_stale.  It is
// therefore NOT a no-keeper fallback that resurrects a rotation by
// itself: pair it with an independent keeper-liveness alert (watch
// needsWake + heartbeat age via /status) whose job is to restart the
// keeper.  Waking a machine on a stale assignment is exactly how
// resting clocks get aligned.

const MACHINES = [
  { id: "machine-a", account: "A", role: "service", baseUrl: "https://machine-a.example.com" },
  { id: "machine-b", account: "B", role: "service", baseUrl: "https://machine-b.example.com" },
  { id: "machine-c", account: "C", role: "coordinator", baseUrl: "https://machine-c.example.com" },
];

const MAX_FENCE = 1_000_000_000;
const COLD_START_TOLERANCE_MS = 5 * 60 * 1000; // tolerate slow cold starts
const FAILURE_THRESHOLD = 3; // consecutive failed probes before waking
const RATE_LIMIT_PER_MINUTE = 30;
const STATE_KEY = "sentinel-state-v1";
const WAKE_RETRY_COOLDOWN_MS = 10 * 60 * 1000; // bound failed wake attempts
const HEARTBEAT_STALE_MS = 15 * 60 * 1000; // duty assignment older than this is untrusted
const MAX_FENCE_JUMP = 1000; // a heartbeat may not leap the fence further
const MAX_SEQ = 1_000_000_000; // absolute seq cap (cf. MAX_FENCE)
const MAX_SEQ_JUMP = 100_000; // seq leap cap, same value as keeper MAX_SEQ_JUMP
const ISSUED_AT_WINDOW_MS = 5 * 60 * 1000; // replay window for issuedAt
const FUTURE_SKEW_MS = 5 * 60 * 1000; // state timestamps may not exceed now+this
const MIN_TOKEN_LENGTH = 16;
// Placeholder-secret口径, identical in every layer
// (provider_registry/runtime/keeper_main/both adapters):
// unmistakable template words are SUBSTRING-matched, so a
// suffix glued onto placeholder/replace-me/changeme/your-/
// example cannot pass as a real credential/token merely by
// meeting a length floor; short words (xxx/todo/none...)
// stay exact or separator-prefix only (todo/xxx also glued
// prefix), so a real key merely containing them survives.
const _PLACEHOLDER_SECRETS = ["replace-me", "replace_me", "changeme",
  "change-me", "example", "placeholder", "todo", "tbd", "none",
  "null", "xxx", "your-token", "your-api-key"];
const _PLACEHOLDER_SUBSTRINGS = ["placeholder", "replace-me",
  "replace_me", "changeme", "change-me", "your-", "your_",
  "example"];
function _isPlaceholderSecret(value) {
  if (typeof value !== "string") return true;
  const s = value.trim().toLowerCase();
  if (!s || _PLACEHOLDER_SECRETS.includes(s)) return true;
  // Template wrapping, one口径 in every layer: <key>,
  // {key}, {{key}}, ${KEY} and half-wrapped spellings
  // (leading {, trailing }/>) are unfilled templates;
  // a brace inside a real key is not.
  if (s.startsWith("<") || s.startsWith("{") ||
      s.startsWith("${") || s.endsWith(">") ||
      s.endsWith("}")) return true;
  if (_PLACEHOLDER_SUBSTRINGS.some((w) => s.includes(w))) return true;
  if (_PLACEHOLDER_SECRETS.some((w) =>
      s.startsWith(w + "-") || s.startsWith(w + "_"))) return true;
  return s.startsWith("todo") || s.startsWith("xxx");
}
const MAX_REQUEST_BODY_BYTES = 16 * 1024;
const MAX_HEALTH_BODY_BYTES = 64 * 1024;
const MAX_WAKE_BODY_BYTES = 64 * 1024;
const PLATFORM_STATUSES = ["running", "suspended", "cooldown", "down", "unknown"];
const ACCOUNT_RE = /^[A-Z0-9]{1,16}$/;
const MAX_STATE_BYTES = 64 * 1024;

// Duplicate-key-safe JSON for EVERY input boundary of this
// worker (heartbeat body, SENTINEL_MACHINES_JSON, health and
// wake response bodies, KV/Cache state): JSON.parse alone is
// last-wins on a repeated key, so one text could name two
// duty machines / two next duties / ok:false then ok:true
// and be resolved by parser accident.  Same scan as the
// entry Worker's parseJsonNoDuplicates: parse for
// validity/value, then scan the (now known valid) text
// tracking each object's key set -- keys are compared after
// JSON string decoding, so an escaped spelling
// ("dutyId" vs "\\u0064utyId") still collides, at any
// nesting level.  Iterative, so deep nesting cannot exhaust
// a call stack here (JSON.parse itself refuses it first).
// Throws on any duplicate or on a non-string input; every
// caller fails closed, never a guessed value.
function parseJsonNoDuplicates(text) {
  if (typeof text !== "string")
    throw new Error("JSON input is not a string");
  const value = JSON.parse(text);
  const stack = [];
  let i = 0;
  while (i < text.length) {
    const c = text[i];
    if (c === '"') {
      let j = i + 1;
      while (j < text.length) {
        if (text[j] === "\\") j += 2;
        else if (text[j] === '"') break;
        else j++;
      }
      const frame = stack[stack.length - 1];
      if (frame && frame.keys && frame.expectingKey) {
        const key = JSON.parse(text.slice(i, j + 1));
        if (frame.keys.has(key))
          throw new Error("duplicate JSON key");
        frame.keys.add(key);
        frame.expectingKey = false;
      }
      i = j + 1;
      continue;
    }
    if (c === "{")
      stack.push({ keys: new Set(), expectingKey: true });
    else if (c === "[")
      stack.push({ keys: null, expectingKey: false });
    else if (c === "}" || c === "]") stack.pop();
    else if (c === ",") {
      const frame = stack[stack.length - 1];
      if (frame && frame.keys) frame.expectingKey = true;
    }
    i++;
  }
  return value;
}

// Env bindings are strings when configured correctly, but a
// misbound var/secret can arrive as a number/boolean/object.
// Every env read goes through this typeof guard: absent/null ->
// undefined, present-but-not-a-string -> null (a configuration
// error the caller fails closed on), string -> trimmed.  The
// old `(env.X || "").trim()` crashed on non-strings, turning a
// config mistake into a 500 instead of a configError.
function _envString(env, key) {
  if (!env || (typeof env !== "object" && typeof env !== "function"))
    return undefined;
  const value = env[key];
  if (value == null) return undefined;
  if (typeof value !== "string") return null;
  return value.trim();
}

// Explicit mode switch (see header).  Unknown values fail closed,
// non-string values included.
function sentinelMode(env) {
  const raw = _envString(env, "SENTINEL_MODE");
  if (raw === null) return "invalid";
  const mode = (raw || "").toLowerCase();
  if (mode === "probe_only" || mode === "wake") return mode;
  if (mode) return "invalid";
  return "probe_only"; // least privilege: waking must be opted into
}

// Per-account credential lookup.  A machine with an `account` label
// uses ONLY that account's secret -- never another account's, and
// never the legacy single PROVIDER_CREDENTIAL.  Machines without a
// label (single-account setups) use the legacy pair.  Returns
// { cred } or { error } so configError can tell "not bound"
// (provider_not_configured...) from "bound to a non-string"
// (provider_credential_invalid...) -- neither ever falls back to
// another account's key, and a non-string per-account API base
// never falls back to the shared base either.
function _credentialStatus(env, machine) {
  if (machine.account != null) {
    // A malformed account label must never fall back to the legacy
    // single credential or another account's secret.
    if (typeof machine.account !== "string" || !ACCOUNT_RE.test(machine.account))
      return { error: "machines_table_invalid_account" };
    const suffix = `_for_account_${machine.account}`;
    const credential = _envString(env, `PROVIDER_CREDENTIAL_${machine.account}`);
    const basePerAccount = _envString(env, `PROVIDER_API_BASE_${machine.account}`);
    const baseShared = _envString(env, "PROVIDER_API_BASE");
    if (credential === null || basePerAccount === null ||
        (!basePerAccount && baseShared === null))
      return { error: `provider_credential_invalid${suffix}` };
    const base = basePerAccount || baseShared || "";
    if (!credential || !base)
      return { error: `provider_not_configured${suffix}` };
    if (_isPlaceholderSecret(credential))
      return { error: `provider_credential_placeholder${suffix}` };
    return { cred: { base, credential } };
  }
  const base = _envString(env, "PROVIDER_API_BASE");
  const credential = _envString(env, "PROVIDER_CREDENTIAL");
  if (base === null || credential === null)
    return { error: "provider_credential_invalid" };
  if (!base || !credential) return { error: "provider_not_configured" };
  if (_isPlaceholderSecret(credential))
    return { error: "provider_credential_placeholder" };
  return { cred: { base, credential } };
}

function credentialFor(env, machine) {
  return _credentialStatus(env, machine).cred || null;
}

// Provider API base validation, shared by wakeMachine (at wake
// time) and configError (so /health exposes a broken wake setup
// before an incident, not during one).  Returns an error code
// or null.  Literally the same canonicaliser as the machine
// table's _validBaseUrl (see _canonicalBaseUrl): https, strict
// ASCII/punycode host, no userinfo/query/fragment (empty ?/#
// spellings included), no whitespace/control/backslash
// parser-disagreement spellings, port within 1..65535 (0 and
// empty included), placeholder hosts refused -- the credential
// must never be sent to any of those.
function _providerBaseError(base) {
  const checked = _canonicalBaseUrl(base);
  if (checked.url) return null;
  return checked.error === "placeholder"
    ? "provider_base_placeholder" : "provider_base_invalid";
}

// Isolate-local rate limiter.  It resets when the isolate recycles;
// that is acceptable for blunting casual abuse of public endpoints.
// Put a real rate-limiting rule in front for anything stronger.
const rateBuckets = new Map();

function rateLimited(request, bucket = "public") {
  const ip = request.headers.get("cf-connecting-ip") || "unknown";
  const minute = Math.floor(Date.now() / 60000);
  const key = `${bucket}:${ip}:${minute}`;
  // Heartbeats get their own bucket: a flood of public requests
  // must not starve the keeper, nor vice versa.
  const limit = bucket === "heartbeat" ? 120 : RATE_LIMIT_PER_MINUTE;
  const count = (rateBuckets.get(key) || 0) + 1;
  rateBuckets.set(key, count);
  if (rateBuckets.size > 10000) {
    // Evict expired minute buckets first -- clearing everything
    // would hand every abuser a fresh allowance at once.  If a
    // same-minute flood still exceeds the cap, evict oldest-inserted
    // buckets so the Map itself cannot grow without bound.
    for (const k of rateBuckets.keys()) {
      if (!k.endsWith(`:${minute}`)) rateBuckets.delete(k);
    }
    for (const k of rateBuckets.keys()) {
      if (rateBuckets.size <= 10000) break;
      if (k !== key) rateBuckets.delete(k);
    }
  }
  return count > limit;
}

async function tokenOk(request, env) {
  const presented = (request.headers.get("x-sentinel-token") || "").trim();
  // Non-string token binding: auth refuses (configError exposes
  // sentinel_token_invalid), never a .trim() crash.
  const expected = _envString(env, "SENTINEL_TOKEN") || "";
  if (!expected || expected.length < MIN_TOKEN_LENGTH ||
      _isPlaceholderSecret(expected)) return false;
  // Compare fixed-length SHA-256 digests so neither length nor
  // prefix leaks through timing.
  const enc = new TextEncoder();
  const [a, b] = await Promise.all([
    crypto.subtle.digest("SHA-256", enc.encode(presented)),
    crypto.subtle.digest("SHA-256", enc.encode(expected)),
  ]);
  const av = new Uint8Array(a), bv = new Uint8Array(b);
  let diff = 0;
  for (let i = 0; i < av.length; i++) diff |= av[i] ^ bv[i];
  return diff === 0;
}

// State is kept in both KV (durable) and the Cache API (fast).  Read
// both and take the newer by (fence, seq, updatedAt): either store can
// lag, and acting on a stale duty assignment means probing a resting
// machine.
function _tsOk(v, now) {
  return v == null || (Number.isFinite(v) && v >= 0 && v <= now + FUTURE_SKEW_MS);
}

function _normaliseState(s, now) {
  if (!s || typeof s !== "object" || Array.isArray(s)) return null;
  if (!Number.isSafeInteger(s.fence) || s.fence < 0 || s.fence > MAX_FENCE) return null;
  if (!Number.isSafeInteger(s.seq) || s.seq < 0 || s.seq > MAX_SEQ) return null;
  if (typeof s.dutyId !== "string" || !s.dutyId || s.dutyId.length > 128) return null;
  if (s.nextDutyId != null && (typeof s.nextDutyId !== "string" || s.nextDutyId.length > 128)) return null;
  if (s.platformStatus != null && !PLATFORM_STATUSES.includes(s.platformStatus)) return null;
  if (s.consecutiveFailures != null &&
      (!Number.isSafeInteger(s.consecutiveFailures) ||
       s.consecutiveFailures < 0 || s.consecutiveFailures > 1000000)) return null;
  // Every stored timestamp must be a plausible epoch-ms in
  // [0, now+5min]: a far-future lastHeartbeatAt would defeat
  // staleness, a far-future lastWakeAttemptAt would suppress wakes
  // for years, a far-future dutyResumedAt stretches cold-start.
  for (const f of ["updatedAt", "lastHeartbeatAt", "dutyResumedAt",
                   "lastWakeAttemptAt", "lastWakeAt", "lastIssuedAt"]) {
    if (!_tsOk(s[f], now)) return null;
  }
  if (s.lastWakeId != null && (typeof s.lastWakeId !== "string" || s.lastWakeId.length > 128)) return null;
  if (s.lastWakeReason != null && (typeof s.lastWakeReason !== "string" || s.lastWakeReason.length > 128)) return null;
  if (s.lastWakeClaimId != null && (typeof s.lastWakeClaimId !== "string" || s.lastWakeClaimId.length > 128)) return null;
  // Strip unknown fields: /status must not echo arbitrary stored blobs.
  return {
    dutyId: s.dutyId, nextDutyId: s.nextDutyId || null,
    fence: s.fence, seq: s.seq,
    platformStatus: s.platformStatus || "unknown",
    dutyResumedAt: s.dutyResumedAt || 0,
    consecutiveFailures: s.consecutiveFailures || 0,
    needsWake: Boolean(s.needsWake),
    lastWakeAttemptAt: s.lastWakeAttemptAt || 0,
    lastWakeId: s.lastWakeId || null,
    lastWakeReason: s.lastWakeReason || null,
    lastWakeClaimId: s.lastWakeClaimId || null,
    lastWakeAt: s.lastWakeAt || null,
    lastIssuedAt: s.lastIssuedAt || null,
    lastHeartbeatAt: s.lastHeartbeatAt || 0,
    updatedAt: s.updatedAt || 0,
  };
}

// A KV READ FAILURE is not "no state": conflating them let a
// heartbeat during a KV outage look like a first run, skip every
// fence/seq replay check, and (put still working) overwrite a
// newer assignment with an old packet.  readStateResult keeps
// the two apart -- { state, readError } -- and every writer /
// prober fails closed on readError: heartbeat 503 with NO write,
// tick probes/wakes/writes nothing.  The ONLY no-state case is
// a KV get that SUCCEEDS and returns null/undefined (plus no
// valid cache copy): the genuine first run.  Any value PRESENT
// in KV -- empty string, unparseable / duplicate-key /
// oversized text, or text that parses but does not normalise
// ("null", "{}", "[]", "123", fence/seq out of range, a
// far-future timestamp, ...) -- is stored corruption and a
// read FAILURE, never "no state": treating it as a first run
// would let a heartbeat overwrite it blind (skipping every
// replay check) and a tick probe a guessed duty.  A cache copy
// does not rescue a present-but-invalid KV value either: it
// may lag the KV assignment, and acting on it could probe a
// now-resting machine or accept a replay.  (The cache is only
// consulted when KV is genuinely absent, or to take the newer
// of two VALID copies; a bad cache copy is ignored, KV is
// authoritative.)
async function readStateResult(env) {
  const now = Date.now();
  let kvState = null;
  try {
    // Read KV as TEXT and parse it ourselves: the platform's
    // "json" mode is last-wins on duplicate keys, so a stored
    // text naming two duty machines would be silently
    // resolved to one of them.  (A non-string value can only
    // come from a test stub; real KV text mode always returns
    // string|null.  A stub object/array/number is held to the
    // same rule: present means it must normalise.)
    const kv = await env.SENTINEL_KV.get(STATE_KEY);
    if (kv != null) {
      let parsed;
      if (typeof kv === "string") {
        if (kv === "" || kv.length > MAX_STATE_BYTES)
          return { state: null, readError: true };
        parsed = parseJsonNoDuplicates(kv);
      } else if (typeof kv === "object") {
        parsed = kv;
      } else {
        return { state: null, readError: true };
      }
      kvState = _normaliseState(parsed, now);
      if (!kvState) return { state: null, readError: true };
    }
  } catch (_) {
    return { state: null, readError: true };
  }
  let cacheState = null;
  try {
    const hit = await caches.default.match(new Request("https://sentinel-state.example.com/" + STATE_KEY));
    if (hit) {
      // Same duplicate-key rule for the cache copy; a bad
      // cache copy is simply ignored (KV is authoritative),
      // never last-wins resolved into a duty assignment.
      const textBody = await _readCapped(hit, MAX_STATE_BYTES);
      if (textBody != null && textBody !== "")
        cacheState = _normaliseState(parseJsonNoDuplicates(textBody), now);
    }
  } catch (_) { /* KV copy is authoritative enough */ }
  if (kvState && cacheState) {
    // Either store can lag: take the newer by (fence, seq,
    // updatedAt) -- acting on a stale duty assignment means
    // probing a resting machine.
    const order = (a, b) =>
      (a.fence - b.fence) || ((a.seq || 0) - (b.seq || 0)) ||
      ((a.updatedAt || 0) - (b.updatedAt || 0));
    return { state: order(kvState, cacheState) >= 0 ? kvState : cacheState,
             readError: false };
  }
  return { state: kvState || cacheState || null, readError: false };
}

// Version string for optimistic-concurrency checks.  It MUST cover
// every field a tick mutates (failures, needsWake, wake bookkeeping,
// assignment): two concurrent ticks that both read version V must
// not both wake -- the first tick's claim write changes the version
// and the second tick's pre-wake re-read sees the mismatch.
// JSON.stringify of the field ARRAY, never a separator join:
// stored string fields (duty/next/claim/reason) may contain
// the separator, and a join would let two different states
// collide on one version ("x" + "y:z" vs "x:y" + "z"),
// silently defeating every version-checked write below.
function stateVersion(s) {
  if (!s) return null;
  return JSON.stringify([s.fence, s.seq || 0, s.lastHeartbeatAt || 0, s.dutyId,
    s.nextDutyId || "", s.platformStatus || "",
    s.consecutiveFailures || 0, s.needsWake ? 1 : 0,
    s.lastWakeAttemptAt || 0, s.lastWakeId || "", s.lastWakeAt || 0,
    s.lastWakeClaimId || "", s.lastWakeReason || "",
    s.lastIssuedAt || 0, s.updatedAt || 0,
    s.dutyResumedAt || 0]);
}

async function writeState(env, state) {
  if (!Number.isSafeInteger(state.fence) || state.fence < 0 || state.fence > MAX_FENCE) {
    throw new Error("fence out of range");
  }
  await env.SENTINEL_KV.put(STATE_KEY, JSON.stringify(state));
  try {
    await caches.default.put(
      new Request("https://sentinel-state.example.com/" + STATE_KEY),
      new Response(JSON.stringify(state), { headers: { "content-type": "application/json",
        // Internal virtual URL, never served externally: it MUST be
        // cacheable or the Cache API redundancy layer is a no-op.
        // (HTTP responses to clients keep NO_STORE, see below.)
        "cache-control": "public, max-age=3600" } })
    );
  } catch (_) { /* KV is the durable copy */ }
}

const _PLACEHOLDER_HOSTS = ["example.com", "example.org", "example.net"];
function _isPlaceholderHost(host) {
  const h = String(host || "").toLowerCase().replace(/\.+$/, "");
  if (!h) return true;
  if (_PLACEHOLDER_HOSTS.some((p) => h === p || h.endsWith("." + p))) return true;
  if (h.endsWith(".example") || h.endsWith(".invalid") ||
      h.endsWith(".test") || h.endsWith(".localhost")) return true;
  return h.includes("placeholder") || h.includes("replace-me") ||
    h.startsWith("your-") || h.startsWith("your_");
}

// Hostname口径 mirrored from load_config's _canonical_hostname
// and the entry layer's _valid_hostname: strict ASCII DNS
// labels (1-63 alnum/hyphen, no leading/trailing hyphen, no
// underscore or other punctuation) or a strict dotted quad;
// ONE trailing root dot is normalised away.  Non-ASCII hosts
// are refused -- IDN must be spelled in punycode (xn--...):
// the URL parser would punycode "faß" to xn--fa-hia while
// other consumers map it elsewhere, so the raw spelling must
// never name a different host than its punycode twin.
// Percent-encoded hosts, hex/numeric-TLD reinterpretations
// (0x7f.1, 0177.0.0.1, a.b.c.123) are likewise refused, and
// the dotted-quad test is ASCII digits only (Arabic-Indic
// digits are not an IPv4 literal).
function _canonicalHostname(hostRaw) {
  if (!hostRaw || hostRaw.includes("%") || /[^\x00-\x7f]/.test(hostRaw))
    return null;
  const host = hostRaw.endsWith(".") ? hostRaw.slice(0, -1) : hostRaw;
  if (!host || host.length > 253) return null;
  const labels = host.split(".");
  for (const label of labels)
    if (!/^[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?$/.test(label))
      return null;
  const last = labels[labels.length - 1];
  if (/^0[xX][0-9A-Fa-f]*$/.test(last)) return null;
  if (/^[0-9]+$/.test(last)) {
    if (labels.length !== 4 ||
        !labels.every((label) => /^[0-9]+$/.test(label)) ||
        labels.some((label) =>
          (label.length > 1 && label.startsWith("0")) || +label > 255))
      return null;
  }
  return host.toLowerCase();
}

// IP-literal policy, same口径 as the Python adapters /
// provider_registry: global unicast, loopback and inert
// documentation nets only.  Private/CGNAT/link-local (cloud
// metadata 169.254.169.254, fd00:ec2::254, 100.100.100.200),
// ULA, multicast, reserved and transition spellings
// (IPv4-mapped, NAT64, 6to4, Teredo) are refused -- the wake
// credential / health probe must never go to a metadata or
// private literal.  DNS names are not resolved here.
function _ipv4LiteralAllowed(host) {
  const parts = host.split(".").map(Number);
  if (parts.length !== 4 || parts.some((n) => !Number.isInteger(n)))
    return true; // DNS name
  const [a, b] = parts;
  if (a === 127) return true; // loopback
  if ((a === 192 && b === 0 && parts[2] === 2) ||
      (a === 198 && b === 51 && parts[2] === 100) ||
      (a === 203 && b === 0 && parts[2] === 113)) return true;
  if (a === 0 || a === 10 || a === 127 || a >= 224) return false;
  if (a === 100 && b >= 64 && b <= 127) return false; // CGNAT
  if (a === 169 && b === 254) return false; // link-local/metadata
  if (a === 172 && b >= 16 && b <= 31) return false;
  if (a === 192 && (b === 168 || (b === 0 && parts[2] <= 2) ||
      (b === 88 && parts[2] === 99))) return false;
  if (a === 198 && (b === 18 || b === 19)) return false;
  return true;
}
function _ipv6LiteralAllowed(hostRaw) {
  // Expand to 8 groups (embedded IPv4 already normalised to
  // hex groups by the URL parser, but accept it raw too).
  let text = hostRaw.toLowerCase();
  const v4 = text.match(/^(.*:)(\d+\.\d+\.\d+\.\d+)$/);
  if (v4) {
    const o = v4[2].split(".").map(Number);
    text = v4[1] + ((o[0] << 8) | o[1]).toString(16) + ":" +
      ((o[2] << 8) | o[3]).toString(16);
  }
  const halves = text.split("::");
  if (halves.length > 2) return false;
  const head = halves[0] ? halves[0].split(":") : [];
  const tail = halves.length === 2 && halves[1]
    ? halves[1].split(":") : [];
  if (halves.length === 1 && head.length !== 8) return false;
  const groups = [...head,
    ...Array(8 - head.length - tail.length).fill("0"), ...tail]
    .map((g) => parseInt(g || "0", 16));
  if (groups.length !== 8 || groups.some((g) => !(g >= 0 && g <= 65535)))
    return false;
  const is = (...prefix) => prefix.every((v, i) => groups[i] === v);
  if (is(0, 0, 0, 0, 0, 0, 0, 1)) return true; // ::1 loopback
  if (is(0x2001, 0xdb8)) return true; // documentation
  if (is(0, 0, 0, 0, 0, 0xffff)) return false; // v4-mapped
  if (is(0, 0, 0, 0, 0, 0)) return false; // v4-compatible / ::
  if (is(0x64, 0xff9b)) return false; // NAT64 (incl. local-use)
  if (groups[0] === 0x2002) return false; // 6to4
  if (groups[0] === 0x2001 && groups[1] <= 0x01ff) return false;
  // Global unicast 2000::/3 only (ULA/link-local/multicast/
  // discard/reserved all fall outside).
  return (groups[0] & 0xe000) === 0x2000;
}
function _ipLiteralAllowed(host) {
  return host.includes(":") ? _ipv6LiteralAllowed(host)
    : _ipv4LiteralAllowed(host);
}

const _UNRESERVED_CHARS =
  "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~";

// Canonical https base URL, same口径 as load_config's
// _validate_https_url -- the hand-written machine table must
// not accept (or compare) spellings the config path would
// canonicalise differently.  Returns { url } or
// { error: "placeholder" | "invalid" }.  Canonical form:
// lowercase scheme/host, trailing root dot and default :443
// dropped, IPv6 compressed, trailing path slashes stripped,
// percent-escapes of unreserved characters decoded (%70 -> p)
// and the rest uppercased -- so equivalent spellings of one
// base URL (host./host, /%70ath//path, :0443, case) compare
// EQUAL and the duplicate-baseUrl check in _validateMachines
// catches two ids naming one physical machine however they
// are spelled.  Refused, never guessed: non-https, userinfo
// (empty https://@host included), query/fragment (empty ?/#
// included), whitespace/control/backslash, empty/0/out-of-
// range port, non-ASCII or percent-encoded host, dot/empty
// path segments (each segment split on %2f/%5c FIRST, then
// each piece's own ";params" -- ";" or "%3b" -- stripped
// and %2e normalised before judging ./..: /a/..;x,
// /a/..%3bx, /a%2f.., /..%5cb and /a;b%2f.. -- params in
// an earlier piece do not shield a later piece -- refused
// in every position, while a%2fb, a bare /%2f and a dot
// inside its own piece's params (/a;..%2fb) stay legal),
// bad
// percent-encoding, placeholder hosts.
// The RAW spelling is checked before the URL parser can
// punycode/percent-decode/resolve it into something else.
function _canonicalBaseUrl(raw) {
  const invalid = { error: "invalid" };
  if (typeof raw !== "string" || !raw || raw.length > 512) return invalid;
  if (/[\s\x00-\x1f\x7f\\?#]/.test(raw)) return invalid;
  if (!/^https:\/\//i.test(raw)) return invalid;
  let u;
  try { u = new URL(raw); } catch (_) { return invalid; }
  if (u.protocol !== "https:" || !u.hostname || u.search || u.hash)
    return invalid;
  const rest = raw.slice("https://".length);
  const slash = rest.indexOf("/");
  const authority = slash === -1 ? rest : rest.slice(0, slash);
  const rawPath = slash === -1 ? "" : rest.slice(slash);
  if (!authority || authority.includes("@")) return invalid;
  let hostForUrl, portText = null;
  if (authority.startsWith("[")) {
    const end = authority.indexOf("]");
    if (end === -1) return invalid;
    const hostRaw = authority.slice(1, end);
    const tail = authority.slice(end + 1);
    if (hostRaw.includes("%")) return invalid; // no IPv6 zone ids
    if (tail) {
      if (!tail.startsWith(":")) return invalid;
      portText = tail.slice(1);
    }
    hostForUrl = u.hostname; // compressed, bracketed
    if (!hostForUrl.startsWith("[")) return invalid;
    if (!_ipLiteralAllowed(hostRaw)) return invalid;
  } else {
    if (authority.includes("[") || authority.includes("]") ||
        authority.split(":").length > 2)
      return invalid;
    const colon = authority.indexOf(":");
    const hostRaw = colon === -1 ? authority : authority.slice(0, colon);
    if (colon !== -1) portText = authority.slice(colon + 1);
    const host = _canonicalHostname(hostRaw);
    if (!host) return invalid;
    if (_isPlaceholderHost(host)) return { error: "placeholder" };
    if (!_ipLiteralAllowed(host)) return invalid;
    hostForUrl = host;
  }
  let port = null;
  if (portText !== null) {
    // From the raw text: the URL parser silently accepts an
    // empty port and drops :443/:0443, hiding the spelling.
    if (!/^[0-9]+$/.test(portText)) return invalid;
    const digits = portText.replace(/^0+/, "") || "0";
    if (digits.length > 5) return invalid;
    port = +digits;
    if (port < 1 || port > 65535) return invalid;
    if (port === 443) port = null; // default port: canonical
  }
  let path = "";
  if (rawPath) {
    if (!/^\/[A-Za-z0-9\-._~!$&'()*+,;=:@/%]*$/.test(rawPath) ||
        /%(?![0-9A-Fa-f]{2})/.test(rawPath))
      return invalid;
    path = rawPath.replace(/\/+$/, "");
    if (path.includes("//")) return invalid;
    // Split each segment on an encoded separator
    // ("%2f"/"%5c") FIRST, then judge EACH piece with its
    // own ";params" stripped (";" or "%3b", whichever
    // first) and "%2e" -> "." -- same rule as
    // load_config/entry.  Order matters: a consumer that
    // decodes the separator before stripping
    // params/resolving reads "/a;b%2f.." as "/a;b/.." ->
    // "/a/..", so params in an earlier piece must not
    // shield a later dot piece; "/a/..;x", "/%2e%2e;x",
    // "/a/..%3bx", "/a%2f..", "/..%5cb" refused too.
    // Near misses stay legal only where the dot is
    // inside its OWN piece's params ("/a;..%2fb",
    // "/a%2f;.."), "/;x", "/a/;..", "...;x", "..a;x"
    // (";..." is part of the path), "a%2fb" and a bare
    // "/%2f" (empty pieces).
    for (const segment of path.split("/")) {
      for (const piece of segment.split(/%2[fF]|%5[cC]/)) {
        const head = piece.split(/;|%3[bB]/)[0];
        if ([".", ".."].includes(
            head.toLowerCase().replaceAll("%2e", ".")))
          return invalid;
      }
    }
    path = path.replace(/%([0-9A-Fa-f]{2})/g, (m, hex) => {
      const ch = String.fromCharCode(parseInt(hex, 16));
      return _UNRESERVED_CHARS.includes(ch) ? ch : "%" + hex.toUpperCase();
    });
  }
  return { url: "https://" + hostForUrl +
                (port !== null ? ":" + port : "") + path };
}

// Conservative duplicate-comparison key for a canonical base
// URL (never fetched): loopback aliases unified and the path
// percent-decoded REPEATEDLY before empty/dot segments
// resolve (;params stays part of the path), so /a%2fb,
// /a%252fb and /a/b -- spellings
// some consumer decodes into one endpoint -- collide here
// even though their wire forms differ.  Same口径 as
// provider_registry._canonical_url_key.
function _baseUrlDedupKey(canonical) {
  const m = canonical.match(/^https:\/\/([^/]*)(\/.*)?$/);
  if (!m) return canonical;
  let authority = m[1];
  const portMatch = authority.match(/^(.*):(\d+)$/);
  let port = "";
  if (portMatch && !authority.endsWith("]")) {
    authority = portMatch[1]; port = ":" + portMatch[2];
  } else if (portMatch && authority.includes("]:")) {
    const idx = authority.lastIndexOf("]:");
    port = authority.slice(idx + 1); authority = authority.slice(0, idx + 1);
  }
  if (authority === "localhost" || authority === "[::1]" ||
      /^127\.\d+\.\d+\.\d+$/.test(authority))
    authority = "loopback";
  let path = m[2] || "";
  for (let i = 0; i < 5; i++) {
    const next = path.replace(/%([0-9A-Fa-f]{2})/g,
      (_, hex) => String.fromCharCode(parseInt(hex, 16)));
    if (next === path) break;
    path = next;
  }
  const segments = [];
  for (const segment of path.replaceAll("\\", "/").split("/")) {
    const head = segment;
    if (head === "" || head === ".") continue;
    if (head === "..") { segments.pop(); continue; }
    segments.push(head);
  }
  return "https://" + authority + port +
    (segments.length ? "/" + segments.join("/") : "");
}

function _validBaseUrl(raw) {
  return _canonicalBaseUrl(raw).url || null;
}

function _validateMachines(parsed) {
  if (!Array.isArray(parsed) || parsed.length < 2 || parsed.length > 64) {
    return { machines: [], error: "machines_table_invalid" };
  }
  const ids = new Set();
  const baseUrls = new Set();
  const machines = [];
  for (const m of parsed) {
    if (!m || typeof m !== "object" || Array.isArray(m)) {
      return { machines: [], error: "machines_table_invalid" };
    }
    const keys = Object.keys(m);
    if (keys.some((k) => !["id", "account", "role", "baseUrl"].includes(k))) {
      return { machines: [], error: "machines_table_invalid" };
    }
    if (typeof m.id !== "string" || !m.id || m.id.length > 128 ||
        m.id !== m.id.trim() || /[\s\x00-\x1f\x7f/\\%?#]/.test(m.id) ||
        m.id === "." || m.id === ".." || m.id.includes("..")) {
      return { machines: [], error: "machines_table_invalid" };
    }
    if (ids.has(m.id)) return { machines: [], error: "machines_table_duplicate_id" };
    ids.add(m.id);
    if (m.role !== "service" && m.role !== "coordinator") {
      return { machines: [], error: "machines_table_invalid" };
    }
    if (m.account != null &&
        (typeof m.account !== "string" || !ACCOUNT_RE.test(m.account))) {
      return { machines: [], error: "machines_table_invalid_account" };
    }
    const baseUrl = _validBaseUrl(m.baseUrl);
    if (!baseUrl) return { machines: [], error: "machines_table_invalid_base_url" };
    // Two machine ids sharing one baseUrl are one physical
    // machine wearing two names: probing/waking "the standby"
    // would touch the duty machine itself and align clocks.
    // Compared AFTER canonicalisation (see _canonicalBaseUrl),
    // so trailing-root-dot / %70-unreserved / :0443 / case /
    // trailing-slash spellings of one machine collide here
    // exactly as they do in load_config.
    const dedupKey = _baseUrlDedupKey(baseUrl);
    if (baseUrls.has(dedupKey)) return { machines: [], error: "machines_table_duplicate_base_url" };
    baseUrls.add(dedupKey);
    machines.push({ id: m.id, account: m.account || null, role: m.role, baseUrl });
  }
  if (machines.filter((m) => m.role === "service").length < 2) {
    return { machines: [], error: "machines_table_invalid" };
  }
  return { machines, error: null };
}

// Fail-closed machine table: if SENTINEL_MACHINES_JSON is set but
// unparseable/invalid, NO machines are known (heartbeat/tick refuse,
// /status + /health expose configError) -- never silently fall back
// to the placeholder table and probe example.com hosts.  With no env
// table, the built-in table is validated the same way, so the
// shipped placeholders are inert until replaced with real hosts.
function machinesConfig(env) {
  const raw = env && env.SENTINEL_MACHINES_JSON;
  if (raw != null && typeof raw !== "string") {
    // Misbound non-string table: configuration error, never
    // String()-coerced into a parse attempt.
    return { machines: [], error: "machines_env_parse_failed" };
  }
  if (raw != null && raw.trim() !== "") {
    let parsed;
    try { parsed = parseJsonNoDuplicates(raw); }
    catch (_) { return { machines: [], error: "machines_env_parse_failed" }; }
    return _validateMachines(parsed);
  }
  const checked = _validateMachines(MACHINES);
  return checked.error
    ? { machines: [], error: "machines_not_configured" }
    : checked;
}

function machinesFromEnv(env) {
  return machinesConfig(env).machines;
}

// KV binding shape: without a usable SENTINEL_KV the sentinel
// can neither record heartbeats nor remember wake claims, so
// /health must look broken instead of healthy-but-inert (the
// read/write paths already fail closed on it).
function _kvBindingError(env) {
  const kv = env && env.SENTINEL_KV;
  if (kv == null) return "sentinel_kv_missing";
  if ((typeof kv !== "object" && typeof kv !== "function") ||
      typeof kv.get !== "function" || typeof kv.put !== "function")
    return "sentinel_kv_invalid";
  return null;
}

function configError(env) {
  const mc = machinesConfig(env);
  if (mc.error) return mc.error;
  const mode = sentinelMode(env);
  if (mode === "invalid") return "invalid_sentinel_mode";
  const token = _envString(env, "SENTINEL_TOKEN");
  if (token === null) return "sentinel_token_invalid";
  if (!token) return "sentinel_token_missing";
  if (token.length < MIN_TOKEN_LENGTH) return "sentinel_token_too_short";
  if (_isPlaceholderSecret(token)) return "sentinel_token_placeholder";
  const kvError = _kvBindingError(env);
  if (kvError) return kvError;
  if (mode === "wake") {
    // Wake mode with a missing/invalid credential for some
    // service machine is a broken deployment: the standby it
    // would need to wake in an incident cannot be woken.
    // Expose it on /health NOW, not as a wake-time surprise.
    // Only service machines are checked -- the coordinator is
    // never woken, so its account needs no credential here.
    // probe_only checks nothing: it must stay credential-free.
    for (const machine of mc.machines) {
      if (machine.role !== "service") continue;
      const status = _credentialStatus(env, machine);
      if (status.error) return status.error;
      const baseError = _providerBaseError(status.cred.base);
      if (baseError) {
        return machine.account
          ? `${baseError}_for_account_${machine.account}` : baseError;
      }
    }
  }
  return null;
}

function machineById(id, env) {
  if (typeof id !== "string") return null;
  return machinesFromEnv(env).find((m) => m.id === id) || null;
}

// Race a promise against an ABSOLUTE deadline.  AbortSignal.timeout
// alone relies on the fetch implementation honouring the signal for
// the body stream too; a slow-drip body (each chunk inside any
// per-read timeout, total unbounded) must not pin the tick past its
// deadline regardless.
const _DEADLINE_EXCEEDED = Symbol("deadline-exceeded");
function _withDeadline(promise, deadlineMs) {
  if (deadlineMs == null) return promise;
  const remaining = deadlineMs - Date.now();
  if (remaining <= 0) return Promise.resolve(_DEADLINE_EXCEEDED);
  let timer;
  const timeout = new Promise((resolve) => {
    timer = setTimeout(() => resolve(_DEADLINE_EXCEEDED), remaining);
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

function _falseLike(v) {
  return v === false || v === null || v === 0 ||
    (typeof v === "string" && ["false", "0"].includes(v.trim().toLowerCase()));
}

// Recursive in-band failure scan: a 2xx body saying ok:false /
// success:"False" ANYWHERE (nested wrapper, list element) is a
// provider-reported failure, never a confirmed wake.  Iterative
// with a node cap so a hostile body cannot blow the stack.
function _payloadReportsFailure(root) {
  if (root === false) return true;
  if (typeof root === "string" && _falseLike(root)) return true;
  const stack = [root];
  let nodes = 0;
  while (stack.length) {
    const node = stack.pop();
    if (++nodes > 100000) return true; // un-auditable: fail closed
    if (Array.isArray(node)) { stack.push(...node); continue; }
    if (!node || typeof node !== "object") continue;
    for (const [k, v] of Object.entries(node)) {
      if ((k === "ok" || k === "success") && _falseLike(v)) return true;
      stack.push(v);
    }
  }
  return false;
}

// Read a response body with a hard byte cap AND an absolute
// deadline (slow/oversized bodies must not pin the tick).
// Returns null when over cap or past the deadline.
async function _readCapped(res, cap, deadlineMs = null) {
  const declared = Number(res.headers && res.headers.get("content-length"));
  if (Number.isFinite(declared) && declared > cap) {
    await res.body?.cancel().catch(() => {});
    return null;
  }
  if (!res.body || typeof res.body.getReader !== "function") {
    const t = await _withDeadline(
      res.text().catch(() => null), deadlineMs).catch(() => null);
    if (t === _DEADLINE_EXCEEDED) {
      await res.body?.cancel().catch(() => {});
      return null;
    }
    return t != null && t.length <= cap ? t : null;
  }
  const reader = res.body.getReader();
  const chunks = [];
  let total = 0;
  try {
    for (;;) {
      const step = await _withDeadline(reader.read(), deadlineMs);
      if (step === _DEADLINE_EXCEEDED) {
        await reader.cancel().catch(() => {});
        return null;
      }
      const { done, value } = step;
      if (done) break;
      total += value.byteLength;
      if (total > cap) { await reader.cancel().catch(() => {}); return null; }
      chunks.push(value);
    }
  } catch (_) { return null; }
  const buf = new Uint8Array(total);
  let off = 0;
  for (const c of chunks) { buf.set(c, off); off += c.byteLength; }
  return new TextDecoder().decode(buf);
}

// Probe ONLY the duty machine's health endpoint.  Never call this for
// resting/coordinator machines.
async function dutyHealthy(duty) {
  try {
    const deadlineMs = Date.now() + 8000;
    // redirect:"manual": a platform sleep/landing page answering
    // 302->200 must not count as the duty machine being healthy.
    const res = await _withDeadline(fetch(duty.baseUrl.replace(/\/+$/, "") + "/health", {
      redirect: "manual",
      signal: AbortSignal.timeout(8000),
    }), deadlineMs);
    if (res === _DEADLINE_EXCEEDED) return false;
    if (res.status < 200 || res.status >= 300) { await res.body?.cancel().catch(() => {}); return false; }
    // A parked/sleep page can still answer 200 with HTML.  Require
    // the machine's own health contract: JSON with ok === true
    // (adapt to your service's health payload / custom header).
    const textBody = await _readCapped(res, MAX_HEALTH_BODY_BYTES, deadlineMs);
    if (textBody == null) return false;
    let body = null;
    // Duplicate keys ({"ok":false,"ok":true}) are not health.
    try { body = parseJsonNoDuplicates(textBody); } catch (_) { return false; }
    return Boolean(body) && body.ok === true;
  } catch (_) {
    return false;
  }
}

// Provider-specific wake.  Placeholder shape only: the path and auth
// header below are a generalised example -- verify both against your
// provider's current API docs before use.  Call the resume/start API
// for exactly this one machine, with the credential read from env (a
// Worker secret binding), never hard-coded, never in a URL.  In
// probe_only mode (Mode B) this refuses to wake anything, even if a
// credential is bound; the caller records needsWake instead.
async function wakeMachine(env, machine, state) {
  const mode = sentinelMode(env);
  if (mode === "probe_only") return { ok: false, reason: "probe_only_mode" };
  if (mode !== "wake") return { ok: false, reason: "invalid_sentinel_mode" };
  const status = _credentialStatus(env, machine);
  if (status.error) return { ok: false, reason: status.error };
  const cred = status.cred;
  // Same validation configError applies on /health, so a base
  // that passes health cannot fail differently at wake time
  // (and the credential is never sent to a placeholder /
  // query-bearing / port-0 base).
  const baseError = _providerBaseError(cred.base);
  if (baseError) return { ok: false, reason: baseError };
  // Fetch the CANONICAL base (trailing root dot dropped,
  // unreserved percent-escapes decoded), the same spelling
  // configError validated -- never a raw equivalent spelling
  // some intermediary might resolve differently.
  const base = _validBaseUrl(cred.base);
  if (!base) return { ok: false, reason: "provider_base_invalid" };
  const deadlineMs = Date.now() + 10000;
  let res;
  try {
    // redirect:"manual" + 2xx-only: never let a redirect carry the
    // Bearer credential to another host.
    res = await _withDeadline(fetch(`${base}/machines/${encodeURIComponent(machine.id)}/resume`, {
      method: "POST",
      redirect: "manual",
      headers: {
        authorization: `Bearer ${cred.credential}`,
        "content-type": "application/json",
        // One key per wake attempt window; providers that honour it
        // dedupe a retried resume (see contract table in README).
        // Sequence + random suffix: unique per logical wake attempt
        // (a time-window key would collide across incidents and be
        // deduped away by the provider when a wake is truly needed).
        "idempotency-key": `sentinel-wake-${machine.id}-${state ? state.fence : 0}-${state ? state.seq : 0}-${crypto.randomUUID ? crypto.randomUUID() : Math.random().toString(36).slice(2)}`,
      },
      body: "{}",
      signal: AbortSignal.timeout(10000),
    }), deadlineMs);
  } catch (_) {
    return { ok: false, reason: "provider_fetch_error" };
  }
  if (res === _DEADLINE_EXCEEDED) {
    // Outcome unknown (the resume may still land): NOT confirmed,
    // so the caller must not record lastWakeAt / already-woken.
    return { ok: false, reason: "provider_fetch_timeout" };
  }
  if (res.status === 202) {
    // Accepted != applied.  Unconfirmed: never record lastWakeAt,
    // or the already-woken guard would suppress the retry that
    // actually covers the duty machine.  The attempt timestamp /
    // retry cooldown still bind.
    await res.body?.cancel().catch(() => {});
    return { ok: false, reason: "provider_status_202_unconfirmed" };
  }
  if (res.status < 200 || res.status >= 300) {
    await res.body?.cancel().catch(() => {});
    return { ok: false, reason: `provider_status_${res.status}` };
  }
  // 2xx is not enough: read the body (capped, absolute deadline)
  // and reject an in-band ok:false / success:false at ANY nesting
  // level.  An empty body on 2xx is a confirmed wake; a non-JSON,
  // duplicate-key ({"ok":false,"ok":true} is not a confirmation)
  // or oversized/dripping body is unconfirmed, not success.
  const textBody = await _readCapped(res, MAX_WAKE_BODY_BYTES, deadlineMs);
  if (textBody == null) return { ok: false, reason: "provider_body_unreadable" };
  if (textBody.trim() !== "") {
    let body;
    try { body = parseJsonNoDuplicates(textBody); }
    catch (e) {
      return { ok: false, reason: e && e.message === "duplicate JSON key"
        ? "provider_body_duplicate_keys" : "provider_body_not_json" };
    }
    if (_payloadReportsFailure(body)) {
      return { ok: false, reason: "provider_reported_failure" };
    }
  }
  return { ok: true, reason: `provider_status_${res.status}` };
}

// KV has no CAS: a heartbeat landing mid-tick must not be clobbered
// by the tick's stale copy (lost update could resurrect an old duty
// assignment).  Re-read before writing; if (fence, seq,
// lastHeartbeatAt) moved, abandon this tick's write -- the next
// cron tick re-evaluates from fresh state.  The fundamental fix is
// a single-writer store (e.g. Durable Objects); see README.
async function writeStateIfUnchanged(env, state, readVersion) {
  const { state: current, readError } = await readStateResult(env);
  // KV read failure: "unchanged" cannot be verified, so write
  // NOTHING -- a blind write could clobber a newer assignment
  // the failed read could not see.
  if (readError) return false;
  const version = stateVersion(current);
  if (version !== readVersion) return false;
  const { _readVersion, ...persisted } = state;
  persisted.updatedAt = Date.now();
  await writeState(env, persisted);
  return true;
}

// Persist a wake outcome WITHOUT clobbering a heartbeat that
// landed while the provider call was in flight.  The old code
// abandoned the write on any version change, losing lastWakeAt:
// the heartbeat had preserved the claim but not the outcome, so
// after the retry cooldown the already-woken guard saw no
// lastWakeAt and resumed the same standby a second time.
// Merge rule: re-read the LATEST state; if it is still the same
// assignment and still carries OUR claim id (a same-assignment
// heartbeat preserves it), write the outcome onto that latest
// state (newest seq/platformStatus/heartbeat kept -- those
// legitimately advance while the provider call is in flight).
// The assignment identity is (dutyId, nextDutyId, fence): if
// ANY of them changed (handover, a different standby named, a
// new fence term) or the claim was superseded, the latest
// state wins UNTOUCHED -- stamping the old standby's outcome
// onto the new assignment, or rolling its bookkeeping back,
// would be worse than dropping the outcome.  Within the same
// assignment the merge likewise never rolls back a recovery:
// a heartbeat that cleared needsWake/consecutiveFailures
// keeps them cleared, and lastWakeAttemptAt never moves
// backwards.
async function persistWakeOutcome(env, tickState, claimId, claimAt,
                                  standbyId, result, wakeAt) {
  for (let attempt = 0; attempt < 4; attempt++) {
    const { state: latest, readError } = await readStateResult(env);
    if (readError || !latest) return { persisted: false, needsWake: true };
    if (stateVersion(latest) === tickState._readVersion) {
      if (await writeStateIfUnchanged(env, tickState, tickState._readVersion)) {
        return { persisted: true, needsWake: true };
      }
      continue; // moved under us: re-read and merge below
    }
    if (latest.dutyId !== tickState.dutyId ||
        (latest.nextDutyId || null) !== (tickState.nextDutyId || null) ||
        latest.fence !== tickState.fence ||
        latest.lastWakeClaimId !== claimId) {
      return { persisted: false, needsWake: Boolean(latest.needsWake) };
    }
    // A heartbeat landed during the wake iff seq advanced past
    // the tick's copy; its consecutiveFailures is then
    // authoritative (preserved normally, CLEARED on recovery /
    // resume epoch -- max() would roll that clearing back).
    // With no heartbeat, a concurrent tick may have counted
    // more failures, so keep the max.
    const heartbeatLanded = (latest.seq || 0) !== (tickState.seq || 0);
    const merged = {
      ...latest,
      // Claim state had needsWake set and a same-assignment
      // heartbeat preserves it; false here means a recovery
      // cleared it -- do not roll that back.
      needsWake: Boolean(latest.needsWake),
      consecutiveFailures: heartbeatLanded
        ? (latest.consecutiveFailures || 0)
        : Math.max(latest.consecutiveFailures || 0,
                   tickState.consecutiveFailures || 0),
      lastWakeAttemptAt: Math.max(latest.lastWakeAttemptAt || 0, claimAt),
      lastWakeId: standbyId,
      lastWakeClaimId: claimId,
      lastWakeReason: result.reason,
      // Only a CONFIRMED wake sets lastWakeAt; an unconfirmed one
      // (202 / ok:false / timeout) preserves whatever was there.
      lastWakeAt: result.ok ? wakeAt : (latest.lastWakeAt || null),
    };
    if (await writeStateIfUnchanged(env, merged, stateVersion(latest))) {
      return { persisted: true, needsWake: merged.needsWake };
    }
  }
  return { persisted: false, needsWake: true };
}

async function scheduledTick(env) {
  const cfgErr = machinesConfig(env).error;
  if (cfgErr) return { action: "none", reason: "config_invalid", configError: cfgErr };
  const { state, readError } = await readStateResult(env);
  // KV read failure != no state: the assignment is unknown, so
  // probe nothing, wake nothing, write nothing (probing on a
  // guessed/stale assignment could wake a resting machine).
  if (readError) return { action: "none", reason: "state_read_failed", needsWake: true };
  if (!state || !state.dutyId) return { action: "none", reason: "no_state" };
  state._readVersion = stateVersion(state);
  const duty = machineById(state.dutyId, env);
  if (!duty) return { action: "none", reason: "unknown_duty" };
  // Re-check role at tick time: config may have changed since the
  // heartbeat; probing a coordinator/resting machine wakes it.
  if (duty.role !== "service") return { action: "none", reason: "duty_not_service" };
  // A stale heartbeat means the duty assignment may have rotated:
  // probing the named machine could wake a now-resting machine.
  // Fail closed -- probe nothing, wake nothing, flag needsWake.
  // Staleness is judged ONLY by lastHeartbeatAt (set solely by
  // POST /heartbeat).  updatedAt is refreshed by cron ticks
  // themselves; using it here would make stale never trigger and
  // the sentinel would probe a long-rotated duty assignment.
  if (Date.now() - (state.lastHeartbeatAt || 0) > HEARTBEAT_STALE_MS) {
    if (!state.needsWake || state.lastWakeReason !== "heartbeat_stale") {
      state.needsWake = true; state.lastWakeReason = "heartbeat_stale";
      await writeStateIfUnchanged(env, state, state._readVersion);
    }
    return { action: "none", reason: "heartbeat_stale", needsWake: true };
  }

  // Platform says down/suspended?  Verify against the health endpoint
  // before believing it -- status can lag, and a needless wake aligns
  // two run clocks.
  const platformSaysDown = state.platformStatus === "down" || state.platformStatus === "suspended";
  const healthy = await dutyHealthy(duty);
  if (healthy) {
    if (state.consecutiveFailures || state.needsWake || state.lastWakeId) {
      state.consecutiveFailures = 0;
      state.needsWake = false;
      // Incident over: reset wake bookkeeping so a FUTURE incident
      // may wake the same standby again (see already-woken guard).
      state.lastWakeId = null; state.lastWakeAt = null; state.lastWakeClaimId = null;
      state.lastWakeAttemptAt = 0;
      if (state.lastWakeReason === "heartbeat_stale") state.lastWakeReason = null;
      state.updatedAt = Date.now();
      await writeStateIfUnchanged(env, state, state._readVersion);
    }
    return { action: "none", reason: platformSaysDown ? "status_lag_health_ok" : "duty_healthy" };
  }

  // Cold-start tolerance: a duty machine that was resumed moments ago
  // is not dead, it is booting.  Wait out the tolerance window and
  // require consecutive failures before waking anyone.
  const sinceResume = Date.now() - (state.dutyResumedAt || 0);
  if (sinceResume < COLD_START_TOLERANCE_MS) {
    // Booting, not dead: do NOT accumulate failures during the
    // tolerance window, or the first probe after it expires
    // instantly crosses the threshold and wakes a standby.
    return { action: "wait", reason: "cold_start_tolerance",
             failures: state.consecutiveFailures || 0 };
  }
  state.consecutiveFailures = (state.consecutiveFailures || 0) + 1;
  state.updatedAt = Date.now();
  if (state.consecutiveFailures < FAILURE_THRESHOLD) {
    await writeStateIfUnchanged(env, state, state._readVersion);
    return { action: "wait", reason: "failure_threshold_wait", failures: state.consecutiveFailures };
  }

  // Wake at most one standby: the designated next duty, nothing else.
  const standby = machineById(state.nextDutyId, env);
  // Only a service machine may be woken as cover -- never the
  // coordinator (its clock must stay decoupled from service shifts).
  if (!standby || standby.id === duty.id || standby.role !== "service") {
    state.needsWake = true;
    state.lastWakeReason = "no_standby_configured";
    await writeStateIfUnchanged(env, state, state._readVersion);
    return { action: "none", reason: "no_standby_configured" };
  }
  // Bound failed wake attempts: a provider outage or rate limit must
  // not turn the cron into a hammer.  needsWake stays set meanwhile.
  const sinceAttempt = Date.now() - (state.lastWakeAttemptAt || 0);
  // Cooldown binds after EVERY attempt, success included: a wake
  // that "succeeded" but did not restore service must not be
  // re-resumed every cron minute.
  if (sinceAttempt < WAKE_RETRY_COOLDOWN_MS) {
    await writeStateIfUnchanged(env, state, state._readVersion);
    return { action: "wait", reason: "wake_retry_cooldown", needsWake: Boolean(state.needsWake) };
  }
  // Same standby already successfully woken in this incident:
  // resuming it again only aligns its clock.  needsWake stays set
  // until the DUTY machine itself is healthy again.
  if (state.lastWakeId === standby.id && state.lastWakeAt) {
    state.needsWake = true;
    state.lastWakeReason = "standby_already_woken";
    await writeStateIfUnchanged(env, state, state._readVersion);
    return { action: "none", reason: "standby_already_woken", needsWake: true };
  }
  // The health probe above can block ~8s; a handover heartbeat may
  // have landed meanwhile.  Waking on the stale assignment would
  // resume a now-resting machine with no lastWake record (the
  // version-checked write below would be abandoned).  Re-read and
  // re-validate assignment + heartbeat freshness BEFORE waking.
  const { state: latest, readError: latestReadError } =
    await readStateResult(env);
  if (latestReadError) {
    return { action: "none", reason: "state_read_failed", needsWake: true };
  }
  if (stateVersion(latest) !== state._readVersion) {
    return { action: "none", reason: "state_changed_before_wake" };
  }
  if (Date.now() - (latest.lastHeartbeatAt || 0) > HEARTBEAT_STALE_MS) {
    return { action: "none", reason: "heartbeat_stale", needsWake: true };
  }
  const latestDuty = machineById(latest.dutyId, env);
  const latestStandby = machineById(latest.nextDutyId, env);
  if (!latestDuty || latestDuty.role !== "service" ||
      !latestStandby || latestStandby.id !== standby.id ||
      latestStandby.role !== "service" || latestStandby.id === latestDuty.id) {
    return { action: "none", reason: "state_changed_before_wake" };
  }
  // Claim the wake BEFORE calling the provider: persist
  // lastWakeAttemptAt/lastWakeId first, then re-read and verify the
  // claim is ours.  A second concurrent tick either sees the new
  // version (and aborts) or its own claim overwrites ours (and our
  // re-read mismatch aborts us) -- either way at most one resume.
  // KV is eventually consistent, so this mitigates rather than
  // eliminates double-wake; the already-woken guard + cooldown are
  // the backstops.  (Durable Objects CAS is the fundamental fix.)
  const claimAt = Date.now();
  // Unique claim token: two ticks in the same millisecond would
  // otherwise produce identical (attemptAt, standby) claims and
  // both pass verification.
  const claimId = crypto.randomUUID ? crypto.randomUUID()
    : `${claimAt}-${Math.random().toString(36).slice(2)}`;
  state.lastWakeAttemptAt = claimAt;
  state.lastWakeId = standby.id;
  state.lastWakeClaimId = claimId;
  state.needsWake = true;
  const claimed = await writeStateIfUnchanged(env, state, state._readVersion);
  if (!claimed) return { action: "none", reason: "state_changed_before_wake" };
  const { state: verify, readError: verifyReadError } =
    await readStateResult(env);
  if (verifyReadError) {
    return { action: "none", reason: "state_read_failed", needsWake: true };
  }
  // Verify the COMPLETE claimed state, not just the claim
  // fields: a same-duty heartbeat landing between the claim
  // write and this re-read preserves lastWakeClaimId /
  // lastWakeAttemptAt / lastWakeId while changing the
  // assignment underneath (nextDutyId renamed, fence bumped,
  // seq/platformStatus/dutyResumedAt advanced) -- checking
  // only the claim fields would then wake a standby the
  // keeper no longer names, possibly a now-resting machine.
  // stateVersion covers every assignment + bookkeeping
  // field; updatedAt is the one field the claim write itself
  // restamps, so it is taken from the re-read.  ANY mismatch
  // aborts the wake (no provider call).  The claim is NOT
  // rolled back: undoing it could clobber the newer state
  // that caused the mismatch, and its attempt timestamp /
  // retry cooldown correctly bound the next attempt.
  if (!verify || verify.lastWakeAttemptAt !== claimAt ||
      verify.lastWakeClaimId !== claimId ||
      verify.lastWakeId !== standby.id ||
      stateVersion(verify) !==
        stateVersion({ ...state, updatedAt: verify.updatedAt }) ||
      Date.now() - (verify.lastHeartbeatAt || 0) > HEARTBEAT_STALE_MS) {
    return { action: "none", reason: "wake_claim_lost", needsWake: true };
  }
  state._readVersion = stateVersion(verify);
  let result;
  try {
    result = await wakeMachine(env, standby, state);
  } catch (_) {
    result = { ok: false, reason: "wake_exception" };
  }
  state.lastWakeAttemptAt = claimAt;
  state.lastWakeId = standby.id;
  state.lastWakeReason = result.reason;
  // needsWake is cleared ONLY by a healthy duty probe (or a duty
  // handover heartbeat), never by a wake attempt: a standby that
  // was resumed may still fail to serve, and the alert channel
  // must keep seeing the incident until duty health is proven.
  state.needsWake = true;
  const wakeAt = Date.now();
  if (result.ok) state.lastWakeAt = wakeAt;
  // Merge onto the latest state: a heartbeat during the wake call
  // must neither be clobbered nor lose this outcome (lastWakeAt).
  const outcome = await persistWakeOutcome(
    env, state, claimId, claimAt, standby.id, result, wakeAt);
  const attempted = result.ok || result.reason.startsWith("provider_status_")
    || result.reason.startsWith("provider_body_")
    || result.reason === "provider_reported_failure"
    || result.reason === "provider_fetch_error"
    || result.reason === "provider_fetch_timeout"
    || result.reason === "wake_exception";
  return { action: attempted ? "wake_one" : "none", machine: standby.id,
           needsWake: outcome.needsWake, ...result };
}

const NO_STORE = { "cache-control": "no-store" };
function text(body, status) { return new Response(body, { status, headers: NO_STORE }); }
function json(body, status = 200) {
  return Response.json(body, { status, headers: NO_STORE });
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    // Rate-limit BEFORE token checks so unauthenticated floods are
    // blunted before any crypto/KV work.  Heartbeats use their own
    // bucket so public floods cannot starve the keeper.
    const bucket = url.pathname === "/heartbeat" ? "heartbeat" : "public";
    if (rateLimited(request, bucket)) return text("rate limited", 429);

    if (url.pathname === "/health") {
      // Expose configuration validity (codes only, no secrets): a
      // sentinel with a broken machine table/mode/token, a
      // missing/invalid KV binding, or (in wake mode) a missing/
      // invalid provider credential for a service machine must
      // look broken to monitors, not healthy-but-inert.
      const cfgErr = configError(env);
      return json({ ok: !cfgErr, configError: cfgErr, mode: sentinelMode(env) },
                  cfgErr ? 503 : 200);
    }

    // Everything below requires the header token.  Tokens in the query
    // string are rejected outright so they never land in access logs.
    if (url.searchParams.has("token")) {
      return text("token must be sent via header", 400);
    }
    if (!(await tokenOk(request, env))) return text("unauthorized", 401);

    if (url.pathname === "/heartbeat" && request.method === "POST") {
      const cfgErr = machinesConfig(env).error;
      if (cfgErr) return json({ ok: false, configError: cfgErr }, 503);
      const declared = Number(request.headers.get("content-length"));
      if (Number.isFinite(declared) && declared > MAX_REQUEST_BODY_BYTES) {
        return text("body too large", 413);
      }
      const rawBody = await _readCapped(request, MAX_REQUEST_BODY_BYTES,
                                        Date.now() + 10000);
      if (rawBody == null) return text("body too large", 413);
      let body = null;
      // Duplicate keys at any level: bad heartbeat, never
      // last-wins (one packet must not name two duties).
      try { body = parseJsonNoDuplicates(rawBody); } catch (_) { body = null; }
      if (!body || typeof body !== "object" || Array.isArray(body)) {
        return text("bad heartbeat", 400);
      }
      const dutyMachine = body && machineById(body.dutyId, env);
      if (!dutyMachine || dutyMachine.role !== "service") {
        return text("bad heartbeat", 400);
      }
      if (body.nextDutyId != null) {
        const next = machineById(body.nextDutyId, env);
        if (!next || next.role !== "service" || next.id === body.dutyId) {
          return text("bad nextDutyId", 400);
        }
      }
      if (!Number.isSafeInteger(body.fence) || body.fence < 0 || body.fence > MAX_FENCE) {
        return text("fence out of range", 400);
      }
      // seq is the keeper's GLOBAL monotonic heartbeat sequence
      // (one counter for the whole rotation, not per machine).
      // Missing/null/float/string/negative seq must not bypass
      // replay protection by being coerced to 0.
      if (!Number.isSafeInteger(body.seq) || body.seq < 0 ||
          body.seq > MAX_SEQ) {
        return text("seq must be a non-negative integer within cap", 400);
      }
      // platformStatus contract: a single string enum for the DUTY
      // machine.  Legacy keepers sent a {machineId: status} dict;
      // accept it by extracting the duty machine's entry (every
      // entry must still be a valid enum).  Anything else: 400.
      let platformStatus = "unknown";
      if (body.platformStatus != null) {
        if (typeof body.platformStatus === "string") {
          if (!PLATFORM_STATUSES.includes(body.platformStatus)) {
            return text("bad platformStatus", 400);
          }
          platformStatus = body.platformStatus;
        } else if (typeof body.platformStatus === "object" &&
                   !Array.isArray(body.platformStatus)) {
          const entries = Object.entries(body.platformStatus);
          if (entries.length > 64 ||
              entries.some(([k, v]) => k.length > 128 ||
                typeof v !== "string" || !PLATFORM_STATUSES.includes(v))) {
            return text("bad platformStatus", 400);
          }
          platformStatus = body.platformStatus[body.dutyId] || "unknown";
        } else {
          return text("bad platformStatus", 400);
        }
      }
      // issuedAt (epoch seconds or ms) bounds replay: a captured
      // heartbeat replayed outside the window is rejected even if
      // its seq somehow still looks fresh (e.g. after state loss).
      let issuedAtMs = null;
      if (body.issuedAt != null) {
        if (!Number.isFinite(body.issuedAt) || body.issuedAt < 0) {
          return text("bad issuedAt", 400);
        }
        issuedAtMs = body.issuedAt < 1e11 ? body.issuedAt * 1000 : body.issuedAt;
        if (Math.abs(Date.now() - issuedAtMs) > ISSUED_AT_WINDOW_MS) {
          return text("issuedAt outside replay window", 409);
        }
      }
      // A duty change means the failure history belongs to the OLD
      // duty machine.  Carrying consecutiveFailures/needsWake across
      // a handover would let one slow cold-start probe of the new
      // duty machine trigger an immediate wake of the resting
      // standby -- exactly the clock alignment this kit prevents.
      // dutyResumedAt is epoch SECONDS on the wire (Python keeper
      // convention); values already in milliseconds are accepted,
      // absurd future values are rejected instead of stretching
      // the cold-start tolerance.
      let dutyResumedAtMs = null;
      if (body.dutyResumedAt != null) {
        if (!Number.isFinite(body.dutyResumedAt) || body.dutyResumedAt < 0) {
          return text("bad dutyResumedAt", 400);
        }
        dutyResumedAtMs = body.dutyResumedAt < 1e11
          ? body.dutyResumedAt * 1000 : body.dutyResumedAt;
        if (dutyResumedAtMs > Date.now() + 5 * 60 * 1000) {
          return text("dutyResumedAt too far in future", 400);
        }
        dutyResumedAtMs = Math.min(dutyResumedAtMs, Date.now());
      }
      // Merge-write loop: see the version-checked write at the
      // end.  Bounded; on exhaustion the keeper retries with
      // its next heartbeat (higher seq).
      for (let attempt = 0; attempt < 4; attempt++) {
        const { state: current, readError } = await readStateResult(env);
        if (readError) {
          // KV read failure is NOT a first run: without the
          // current state the fence/seq replay checks cannot
          // run, and writing would let this (possibly old)
          // heartbeat overwrite a newer assignment.  Fail
          // closed, write nothing; the keeper retries.
          return text("state read failed; retry heartbeat", 503);
        }
        if (current && body.fence < current.fence) {
          return text("stale fence", 409);
        }
        // Fence jump cap: one buggy/compromised heartbeat must not
        // leap the fence so far that every legitimate keeper (issuing
        // fence+1 per term) is locked out as "stale" forever.
        if (current && body.fence > current.fence + MAX_FENCE_JUMP) {
          return text("fence jump too large", 409);
        }
        // Seq jump cap (cf. fence jump): one buggy/compromised
        // heartbeat must not leap seq so far that every legitimate
        // keeper heartbeat is "stale" forever.  Applies across fence
        // changes too; a seq RESET is only allowed with a fence bump
        // (same-fence stale check below), never a leap.
        if (current && body.seq > (current.seq || 0) + MAX_SEQ_JUMP) {
          return text("seq jump too large", 409);
        }
        // Same fence, older/equal seq = replayed heartbeat; accepting it
        // would roll duty assignment backwards.
        // Same fence: seq must strictly advance GLOBALLY, whatever
        // dutyId the packet claims -- otherwise a replayed packet
        // naming a different duty machine rolls the assignment back.
        if (current && body.fence === current.fence &&
            body.seq <= (current.seq || 0)) {
          return text("stale seq", 409);
        }
        const dutyChanged = Boolean(current) && current.dutyId !== body.dutyId;
        const recoveredFromStale = Boolean(current)
          && current.lastWakeReason === "heartbeat_stale";
        // Same duty, but the platform says it was
        // suspended/down/cooldown and is now running again: the
        // duty machine was RE-RESUMED in place.  That is a fresh
        // cold start, not a continuation -- accept the new
        // dutyResumedAt (below) and clear the failure count, or
        // the earliest-resume rule would keep the ancient resume
        // time, the cold-start tolerance would already be
        // expired, and the first slow boot probe would count
        // toward waking a standby.  running -> running keeps
        // the earliest resume time (next comment).
        // unknown -> running counts too, but ONLY with a
        // strictly newer dutyResumedAt than the stored one:
        // the keeper may first report the platform status as
        // unknown and only then confirm running with the real
        // resume time, and that epoch must get its cold-start
        // tolerance.  The strictly-newer requirement is the
        // anti-flap guard: unknown/running oscillation
        // restamping the SAME resume time must not repeatedly
        // clear failures and renew the tolerance (a dead duty
        // machine would never be covered).  The same guard
        // applies to an explicit down -> running carrying a
        // dutyResumedAt that is not strictly newer: that is
        // the same epoch replayed, not a new resume.  (An
        // explicit suspended/down/cooldown -> running with NO
        // dutyResumedAt is still a resume epoch: the platform
        // transition itself is the evidence.)
        const prevResumedAt = current ? current.dutyResumedAt || 0 : 0;
        const strictlyNewerResume = dutyResumedAtMs != null
          && dutyResumedAtMs > 0 && dutyResumedAtMs > prevResumedAt;
        const resumeEpochClaim = Boolean(current) && !dutyChanged
          && platformStatus === "running"
          && ((["suspended", "down", "cooldown"]
                 .includes(current.platformStatus)
               && (dutyResumedAtMs == null || strictlyNewerResume))
              || (current.platformStatus === "unknown"
                  && strictlyNewerResume));
        // Boot-window rolling guard: a status flap
        // (running -> unknown/down -> running) that restamps
        // dutyResumedAt=now each time would otherwise renew
        // the cold-start tolerance and clear the failure
        // count forever, so a dead duty machine is never
        // covered.  A same-duty resume epoch is only honoured
        // when the previous epoch is at least one wake-retry
        // cooldown old; a genuine re-resume inside that
        // window keeps the earlier epoch (cover may come
        // sooner -- the Fail-Closed direction), while a
        // handover (dutyChanged) is unaffected.
        const sameDutyResumed = resumeEpochClaim &&
          (prevResumedAt <= 0 ||
           Date.now() - prevResumedAt >= WAKE_RETRY_COOLDOWN_MS);
        const state = {
          dutyId: body.dutyId,
          nextDutyId: body.nextDutyId || null,
          fence: body.fence,
          seq: body.seq,
          platformStatus,
          // Clamp to now: a keeper clock running ahead of the Worker
          // must not push dutyResumedAt into the future and stretch
          // the cold-start tolerance (delaying a needed wake).
          // Same duty, running -> running: keep the EARLIEST
          // resume time.  Keepers that stamp dutyResumedAt=now on
          // every heartbeat would otherwise perpetually restart
          // the cold-start tolerance and a dead duty machine
          // would never be covered.  A suspended/down/cooldown
          // -> running transition (sameDutyResumed) instead
          // accepts the NEW resume time: it really did restart.
          dutyResumedAt: (() => {
            const incoming = dutyResumedAtMs != null && dutyResumedAtMs > 0
              ? dutyResumedAtMs : null;
            if (dutyChanged || !current || sameDutyResumed)
              return incoming != null ? incoming : Date.now();
            const prev = current.dutyResumedAt || 0;
            // An incoming stamp OLDER than the stored epoch
            // is stale/conflicting evidence: keeping prev
            // stops it shortening the boot tolerance and
            // waking a standby over a still-booting duty.
            if (prev > 0 && incoming != null) return prev;
            return prev > 0 ? prev : (incoming != null ? incoming : Date.now());
          })(),
          consecutiveFailures: (dutyChanged || recoveredFromStale
              || sameDutyResumed)
            ? 0 : (current ? current.consecutiveFailures || 0 : 0),
          needsWake: (dutyChanged || recoveredFromStale)
            ? false : (current ? Boolean(current.needsWake) : false),
          // Wake bookkeeping belongs to the old duty's incident;
          // carrying it across a handover would suppress (or
          // misattribute) the new duty's first wake.  A same-duty
          // resume epoch resets the already-woken guard the same
          // way: the standby woken for the PREVIOUS epoch must
          // be wakeable again if this epoch dies, or the guard
          // would suppress cover forever.  lastWakeAttemptAt is
          // deliberately RETAINED across a resume epoch (only a
          // handover resets it): the wake-retry cooldown still
          // binds, so an epoch flap cannot turn the cron into a
          // resume hammer.  needsWake is retained too -- only a
          // healthy duty probe proves the incident over.
          lastWakeAttemptAt: dutyChanged ? 0 : (current ? current.lastWakeAttemptAt || 0 : 0),
          lastWakeId: (dutyChanged || sameDutyResumed) ? null : (current ? current.lastWakeId || null : null),
          lastWakeClaimId: (dutyChanged || sameDutyResumed) ? null : (current ? current.lastWakeClaimId || null : null),
          lastWakeReason: (dutyChanged || recoveredFromStale || sameDutyResumed)
            ? null : (current ? current.lastWakeReason || null : null),
          lastWakeAt: (dutyChanged || sameDutyResumed) ? null : (current ? current.lastWakeAt || null : null),
          lastIssuedAt: issuedAtMs,
          lastHeartbeatAt: Date.now(),
          updatedAt: Date.now(),
        };
        if (await writeStateIfUnchanged(env, state, stateVersion(current))) {
          return json({ ok: true });
        }
        // State moved under us (a tick claimed/wrote a wake outcome,
        // or another heartbeat landed): loop, re-read the LATEST
        // state and re-validate/merge against it -- blindly writing
        // our stale copy would clobber lastWakeAt/claim bookkeeping
        // and could re-wake an already-woken standby.
      }
      return text("state changed concurrently; retry heartbeat", 409);
    }

    if (url.pathname === "/status" && request.method === "GET") {
      const { state, readError } = await readStateResult(env);
      const cfgErr = configError(env);
      // A KV read failure must not look like a healthy empty
      // state to monitors: state is null AND stateReadError set.
      return json({ ok: !cfgErr && !readError, configError: cfgErr,
                    mode: sentinelMode(env), state,
                    stateReadError: readError });
    }

    return text("not found", 404);
  },

  async scheduled(event, env, ctx) {
    ctx.waitUntil(scheduledTick(env));
  },
};
