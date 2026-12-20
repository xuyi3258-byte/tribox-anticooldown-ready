// Node tests for sentinel/worker.js (no network: fetch/KV/Cache stubbed).
// Run: node --test tests/sentinel.test.mjs
// Fake hosts: the worker's own request URL is sentinel.example.test
// (RFC 2606 reserved, not placeholder-validated); machine/provider
// hosts that must be ACCEPTED use *.provider.internal instead --
// .internal is ICANN-reserved for private use and never delegated,
// while RFC 2606 example.*/.test hosts are rejected by the
// placeholder guards by design, so accepted-host fixtures cannot
// use them (placeholder cases below still do).
import test from "node:test";
import assert from "node:assert/strict";

// worker.js uses the Cache API global; stub it before importing.
globalThis.caches = {
  default: {
    async match() { return null; },
    async put() {},
  },
};

const worker = (await import("../sentinel/worker.js")).default;

function makeEnv(extra = {}) {
  const store = new Map();
  return {
    store,
    env: {
      SENTINEL_TOKEN: "test-token-not-real",
      SENTINEL_MACHINES_JSON: JSON.stringify([
        { id: "machine-a", account: "A", role: "service", baseUrl: "https://machine-a.provider.internal" },
        { id: "machine-b", account: "B", role: "service", baseUrl: "https://machine-b.provider.internal" },
        { id: "machine-c", account: "C", role: "coordinator", baseUrl: "https://machine-c.provider.internal" },
      ]),
      SENTINEL_KV: {
        async get(key) { return store.get(key) ?? null; },
        async put(key, value) { store.set(key, JSON.parse(value)); },
      },
      ...extra,
    },
  };
}

async function heartbeat(env, body) {
  const res = await worker.fetch(
    new Request("https://sentinel.example.test/heartbeat", {
      method: "POST",
      headers: { "x-sentinel-token": "test-token-not-real",
        "cf-connecting-ip": `192.0.2.${Math.floor(Math.random()*250)+1}-${Date.now()}-${Math.random()}` },
      body: JSON.stringify(body),
    }),
    env,
  );
  assert.equal(res.status, 200);
}

async function tick(env) {
  let pending;
  await worker.scheduled({}, env, { waitUntil(p) { pending = p; } });
  return pending;
}

function stubFetch(handler) {
  const calls = [];
  globalThis.fetch = async (url, opts = {}) => {
    calls.push({ url: String(url), opts });
    return handler(String(url), opts);
  };
  return calls;
}

test("duty change clears failure history and needsWake", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
  stubFetch(async () => new Response("down", { status: 503 }));
  await heartbeat(env, {
    dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 1, dutyResumedAt: 1,
  });
  await tick(env); await tick(env); await tick(env);
  let state = store.get("sentinel-state-v1");
  assert.equal(state.needsWake, true);
  assert.ok(state.consecutiveFailures >= 3);

  // Handover: new duty machine must not inherit the old one's failures.
  await heartbeat(env, {
    dutyId: "machine-b", nextDutyId: "machine-a", fence: 2, seq: 1,
  });
  state = store.get("sentinel-state-v1");
  assert.equal(state.consecutiveFailures, 0);
  assert.equal(state.needsWake, false);
});

test("probe_only never wakes, even with a credential bound", async () => {
  const { env, store } = makeEnv({
    SENTINEL_MODE: "probe_only",
    PROVIDER_API_BASE: "https://api.provider.internal",
    PROVIDER_CREDENTIAL_B: "key-b-not-real",
  });
  const calls = stubFetch(async () => new Response("down", { status: 503 }));
  await heartbeat(env, {
    dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 1, dutyResumedAt: 1,
  });
  await tick(env); await tick(env);
  const result = await tick(env);
  assert.equal(result.reason, "probe_only_mode");
  assert.equal(store.get("sentinel-state-v1").needsWake, true);
  assert.ok(calls.every((c) => c.url.endsWith("/health")));
});

test("unset SENTINEL_MODE defaults to probe_only even with credentials", async () => {
  const { env, store } = makeEnv({
    PROVIDER_API_BASE: "https://api.provider.internal",
    PROVIDER_CREDENTIAL_B: "key-b-not-real",
  });
  const calls = stubFetch(async () => new Response("down", { status: 503 }));
  await heartbeat(env, {
    dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 1, dutyResumedAt: 1,
  });
  await tick(env); await tick(env);
  const result = await tick(env);
  assert.equal(result.reason, "probe_only_mode");
  assert.equal(store.get("sentinel-state-v1").needsWake, true);
  assert.ok(calls.every((c) => c.url.endsWith("/health")));
});

test("wake mode uses only the standby machine's account credential", async () => {
  const { env, store } = makeEnv({
    SENTINEL_MODE: "wake",
    PROVIDER_API_BASE: "https://api.provider.internal",
    PROVIDER_CREDENTIAL_A: "key-a-not-real", // wrong account for machine-b
  });
  const calls = stubFetch(async (url) =>
    url.endsWith("/health")
      ? new Response("down", { status: 503 })
      : new Response("{}", { status: 200 }));
  await heartbeat(env, {
    dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 1, dutyResumedAt: 1,
  });
  await tick(env); await tick(env);
  let result = await tick(env);
  // No credential for account B: must NOT fall back to account A's key.
  assert.equal(result.reason, "provider_not_configured_for_account_B");
  assert.ok(calls.every((c) => c.url.endsWith("/health")));

  // Bind account B's credential, expire the retry cooldown, tick again.
  env.PROVIDER_CREDENTIAL_B = "key-b-not-real";
  const state = store.get("sentinel-state-v1");
  state.lastWakeAttemptAt = 1;
  store.set("sentinel-state-v1", state);
  result = await tick(env);
  assert.equal(result.ok, true);
  const wake = calls.find((c) => c.url.includes("/resume"));
  assert.ok(wake.url.includes("machine-b"));
  assert.equal(wake.opts.headers.authorization, "Bearer key-b-not-real");
  // needsWake persists until the duty machine itself is healthy.
  assert.equal(store.get("sentinel-state-v1").needsWake, true);
});

test("coordinator cannot be duty or next duty; stale seq rejected", async () => {
  const { env } = makeEnv({ SENTINEL_MODE: "probe_only" });
  const post = (body) => worker.fetch(new Request("https://sentinel.example.test/heartbeat", {
    method: "POST", headers: { "x-sentinel-token": "test-token-not-real" },
    body: JSON.stringify(body) }), env);
  assert.equal((await post({ dutyId: "machine-c", nextDutyId: "machine-a", fence: 1, seq: 1 })).status, 400);
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-c", fence: 1, seq: 1 })).status, 400);
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 5 });
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 5 })).status, 409);
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 3 })).status, 409);
});

test("stale heartbeat: sentinel probes nothing", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "wake",
    PROVIDER_API_BASE: "https://api.provider.internal", PROVIDER_CREDENTIAL_B: "key-b-not-real" });
  const calls = stubFetch(async () => new Response("down", { status: 503 }));
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: 1 });
  const state = store.get("sentinel-state-v1");
  state.lastHeartbeatAt = Date.now() - 20 * 60 * 1000;
  store.set("sentinel-state-v1", state);
  const result = await tick(env);
  assert.equal(result.reason, "heartbeat_stale");
  assert.equal(calls.length, 0);
  assert.equal(store.get("sentinel-state-v1").needsWake, true);
});

test("cron refresh of updatedAt does not mask stale heartbeat", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
  const calls = stubFetch(async () => new Response(JSON.stringify({ ok: true }), { status: 200 }));
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1 });
  const state = store.get("sentinel-state-v1");
  state.lastHeartbeatAt = Date.now() - 20 * 60 * 1000;
  state.updatedAt = Date.now(); // cron kept touching it
  store.set("sentinel-state-v1", state);
  const result = await tick(env);
  assert.equal(result.reason, "heartbeat_stale");
  assert.equal(calls.length, 0);
});

test("seq must be non-negative integer; replay across dutyId rejected", async () => {
  const { env } = makeEnv({ SENTINEL_MODE: "probe_only" });
  const post = (body) => worker.fetch(new Request("https://sentinel.example.test/heartbeat", {
    method: "POST", headers: { "x-sentinel-token": "test-token-not-real" },
    body: JSON.stringify(body) }), env);
  for (const seq of [undefined, null, 1.5, "2", -1]) {
    assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq })).status, 400, String(seq));
  }
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 5 });
  // Old packet naming the OTHER duty machine must not roll back.
  assert.equal((await post({ dutyId: "machine-b", nextDutyId: "machine-a", fence: 1, seq: 3 })).status, 409);
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 6, platformStatus: "bogus" })).status, 400);
});

test("successful wake still bound by retry cooldown; health needs ok body", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "wake",
    PROVIDER_API_BASE: "https://api.provider.internal", PROVIDER_CREDENTIAL_B: "key-b-not-real" });
  // 200 HTML sleep page is NOT healthy.
  const calls = stubFetch(async (url) => url.endsWith("/health")
    ? new Response("<html>sleeping</html>", { status: 200 })
    : new Response("{}", { status: 200 }));
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: 1 });
  await tick(env); await tick(env);
  let result = await tick(env);
  assert.equal(result.ok, true);
  const wakes = () => calls.filter((c) => c.url.includes("/resume")).length;
  assert.equal(wakes(), 1);
  result = await tick(env); // immediately again: cooldown binds despite success
  assert.equal(result.reason, "wake_retry_cooldown");
  assert.equal(wakes(), 1);
});

test("dutyResumedAt seconds, unsafe seq, future rejected; probe_only action none", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
  stubFetch(async () => new Response("down", { status: 503 }));
  const post = (body) => worker.fetch(new Request("https://sentinel.example.test/heartbeat", {
    method: "POST", headers: { "x-sentinel-token": "test-token-not-real" },
    body: JSON.stringify(body) }), env);
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1e20 })).status, 400);
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1,
    dutyResumedAt: Date.now() / 1000 + 3600 })).status, 400);
  const secs = Math.floor(Date.now() / 1000) - 3600;
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: secs });
  assert.ok(Math.abs(store.get("sentinel-state-v1").dutyResumedAt - secs * 1000) < 2000);
  await tick(env); await tick(env);
  const result = await tick(env);
  assert.equal(result.action, "none"); // probe_only must not claim wake_one
  assert.equal(result.needsWake, true);
});

test("heartbeat recovers heartbeat_stale; lastWakeAt preserved", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
  stubFetch(async () => new Response("down", { status: 503 }));
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: 1 });
  const st = store.get("sentinel-state-v1");
  st.lastHeartbeatAt = Date.now() - 20 * 60 * 1000; st.lastWakeAt = 12345;
  store.set("sentinel-state-v1", st);
  await tick(env);
  assert.equal(store.get("sentinel-state-v1").lastWakeReason, "heartbeat_stale");
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 2, dutyResumedAt: 1 });
  const after = store.get("sentinel-state-v1");
  assert.equal(after.needsWake, false);
  assert.equal(after.lastWakeReason, null);
  assert.equal(after.lastWakeAt, 12345);
});

test("cold-start tolerance does not accumulate failures", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
  stubFetch(async () => new Response("down", { status: 503 }));
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 1, dutyResumedAt: Math.floor(Date.now()/1000) });
  for (let i = 0; i < 5; i++) {
    const r = await tick(env);
    assert.equal(r.reason, "cold_start_tolerance");
  }
  assert.equal(store.get("sentinel-state-v1").consecutiveFailures, 0);
});

test("handover during health probe: no wake on stale assignment", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "wake",
    PROVIDER_API_BASE: "https://api.provider.internal", PROVIDER_CREDENTIAL_B: "key-b-not-real" });
  let handedOver = false;
  const calls = stubFetch(async (url) => {
    if (url.endsWith("/health")) {
      if (!handedOver) {
        handedOver = true;
        // Keeper completes A->B handover while probe is in flight.
        await heartbeat(env, { dutyId: "machine-b", nextDutyId: "machine-a",
          fence: 2, seq: 1, dutyResumedAt: 1 });
      }
      return new Response("down", { status: 503 });
    }
    return new Response("{}", { status: 200 });
  });
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 1, dutyResumedAt: 1 });
  const st = store.get("sentinel-state-v1");
  st.consecutiveFailures = 2; store.set("sentinel-state-v1", st);
  const result = await tick(env);
  assert.equal(result.reason, "state_changed_before_wake");
  assert.ok(calls.every((c) => !c.url.includes("/resume")));
});

test("stale recovery clears consecutiveFailures; invalid seq state is a read failure", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
  stubFetch(async () => new Response("down", { status: 503 }));
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 1, dutyResumedAt: 1 });
  await tick(env); await tick(env); await tick(env);
  let st = store.get("sentinel-state-v1");
  assert.ok(st.consecutiveFailures >= 3);
  st.lastHeartbeatAt = Date.now() - 20 * 60 * 1000;
  store.set("sentinel-state-v1", st);
  await tick(env); // marks heartbeat_stale
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 2, dutyResumedAt: 1 });
  st = store.get("sentinel-state-v1");
  assert.equal(st.consecutiveFailures, 0);
  // Corrupt stored seq must not shadow / be acted on -- and a
  // present-but-invalid KV value is a READ FAILURE, not
  // "no state" (a heartbeat must not overwrite it blind).
  st.seq = 1e30; store.set("sentinel-state-v1", st);
  const r = await tick(env);
  assert.equal(r.reason, "state_read_failed");
});

test("platformStatus string + legacy dict; down->running accepts new dutyResumedAt, running->running keeps earliest", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
  stubFetch(async () => new Response("down", { status: 503 }));
  const post = (body) => worker.fetch(new Request("https://sentinel.example.test/heartbeat", {
    method: "POST", headers: { "x-sentinel-token": "test-token-not-real" },
    body: JSON.stringify(body) }), env);
  const t0 = Math.floor(Date.now() / 1000) - 3600;
  // Legacy dict form: duty entry extracted.
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1,
    platformStatus: { "machine-a": "down", "machine-b": "running" }, dutyResumedAt: t0 });
  let st = store.get("sentinel-state-v1");
  assert.equal(st.platformStatus, "down");
  assert.equal(st.dutyResumedAt, t0 * 1000);
  // down -> running is a same-duty re-resume: the NEW
  // dutyResumedAt is accepted (fresh cold start), not the
  // ancient earliest.
  const t1 = Math.floor(Date.now() / 1000);
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 2,
    platformStatus: "running", dutyResumedAt: t1 });
  st = store.get("sentinel-state-v1");
  assert.equal(st.platformStatus, "running");
  assert.equal(st.dutyResumedAt, t1 * 1000);
  // running -> running: keeper restamping dutyResumedAt=now
  // every heartbeat must not restart cold-start tolerance;
  // earliest wins.
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 3,
    platformStatus: "running", dutyResumedAt: t1 + 60 });
  st = store.get("sentinel-state-v1");
  assert.equal(st.dutyResumedAt, t1 * 1000);
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 3,
    platformStatus: { "machine-a": "bogus" } })).status, 400);
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 3,
    platformStatus: ["running"] })).status, 400);
});

test("issuedAt replay window and fence jump cap", async () => {
  const { env } = makeEnv({ SENTINEL_MODE: "probe_only" });
  const post = (body) => worker.fetch(new Request("https://sentinel.example.test/heartbeat", {
    method: "POST", headers: { "x-sentinel-token": "test-token-not-real" },
    body: JSON.stringify(body) }), env);
  const nowS = Math.floor(Date.now() / 1000);
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 10, seq: 1, issuedAt: nowS });
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 10, seq: 2,
    issuedAt: nowS - 3600 })).status, 409); // replayed old packet
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 10, seq: 2,
    issuedAt: nowS + 3600 })).status, 409);
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 5000, seq: 1,
    issuedAt: nowS })).status, 409); // fence leap locks out legit keepers
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1010, seq: 1,
    issuedAt: Date.now() })).status, 200); // ms form, jump exactly 1000
});

test("concurrent double tick wakes at most one standby", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "wake",
    PROVIDER_API_BASE: "https://api.provider.internal", PROVIDER_CREDENTIAL_B: "key-b-not-real" });
  const calls = stubFetch(async (url) => url.endsWith("/health")
    ? new Response("down", { status: 503 }) : new Response("{}", { status: 200 }));
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: 1 });
  const st = store.get("sentinel-state-v1");
  st.consecutiveFailures = 2; store.set("sentinel-state-v1", st);
  const results = await Promise.all([tick(env), tick(env)]);
  assert.equal(calls.filter((c) => c.url.includes("/resume")).length, 1,
    JSON.stringify(results));
});

test("needsWake until duty healthy; same standby not re-resumed", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "wake",
    PROVIDER_API_BASE: "https://api.provider.internal", PROVIDER_CREDENTIAL_B: "key-b-not-real" });
  let healthy = false;
  const calls = stubFetch(async (url) => url.endsWith("/health")
    ? (healthy ? new Response(JSON.stringify({ ok: true }), { status: 200 })
               : new Response("down", { status: 503 }))
    : new Response("{}", { status: 200 }));
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: 1 });
  await tick(env); await tick(env);
  const r = await tick(env);
  assert.equal(r.ok, true);
  assert.equal(store.get("sentinel-state-v1").needsWake, true);
  // Idempotency key carries fence+seq+random.
  const wake = calls.find((c) => c.url.includes("/resume"));
  assert.match(wake.opts.headers["idempotency-key"], /^sentinel-wake-machine-b-1-1-.+/);
  // Cooldown expires but standby already woken this incident.
  const st = store.get("sentinel-state-v1");
  st.lastWakeAttemptAt = 1; store.set("sentinel-state-v1", st);
  const r2 = await tick(env);
  assert.equal(r2.reason, "standby_already_woken");
  assert.equal(calls.filter((c) => c.url.includes("/resume")).length, 1);
  assert.equal(store.get("sentinel-state-v1").needsWake, true);
  // Duty healthy again: incident clears, bookkeeping resets.
  healthy = true;
  await tick(env);
  const after = store.get("sentinel-state-v1");
  assert.equal(after.needsWake, false);
  assert.equal(after.lastWakeId, null);
});

test("far-future stored timestamps are a state read failure", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
  const calls = stubFetch(async () => new Response("down", { status: 503 }));
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: 1 });
  for (const field of ["lastHeartbeatAt", "lastWakeAttemptAt", "dutyResumedAt", "updatedAt"]) {
    const st = store.get("sentinel-state-v1");
    const orig = st[field];
    st[field] = Date.now() + 3600 * 1000;
    store.set("sentinel-state-v1", st);
    const r = await tick(env);
    assert.equal(r.reason, "state_read_failed", field);
    st[field] = orig; store.set("sentinel-state-v1", st);
  }
  assert.equal(calls.length, 0);
});

test("machine table env failures fail closed and are exposed", async () => {
  const badTables = [
    "{not json",
    JSON.stringify([{ id: "machine-a", role: "service", baseUrl: "https://a.provider.internal" },
                    { id: "machine-a", role: "service", baseUrl: "https://b.provider.internal" }]), // dup id
    JSON.stringify([{ id: "machine-a", role: "service", baseUrl: "https://machine-a.example.com" },
                    { id: "machine-b", role: "service", baseUrl: "https://b.provider.internal" }]), // placeholder
    JSON.stringify([{ id: "machine-a", role: "service", baseUrl: "http://a.provider.internal" },
                    { id: "machine-b", role: "service", baseUrl: "https://b.provider.internal" }]), // http
    JSON.stringify([{ id: "machine-a", role: "service", baseUrl: "https://u:p@a.provider.internal/?x=1" },
                    { id: "machine-b", role: "service", baseUrl: "https://b.provider.internal" }]), // userinfo/query
    JSON.stringify([{ id: "machine-a", account: "a", role: "service", baseUrl: "https://a.provider.internal" },
                    { id: "machine-b", account: "B", role: "service", baseUrl: "https://b.provider.internal" }]), // bad account
    JSON.stringify([{ id: "../machine-a", role: "service", baseUrl: "https://a.provider.internal" },
                    { id: "machine-b", role: "service", baseUrl: "https://b.provider.internal" }]), // traversal id
  ];
  for (const table of badTables) {
    const { env } = makeEnv({ SENTINEL_MODE: "probe_only", SENTINEL_MACHINES_JSON: table });
    const health = await worker.fetch(new Request("https://sentinel.example.test/health"), env);
    assert.equal(health.status, 503, table);
    assert.equal((await health.json()).ok, false);
    const hb = await worker.fetch(new Request("https://sentinel.example.test/heartbeat", {
      method: "POST", headers: { "x-sentinel-token": "test-token-not-real" },
      body: JSON.stringify({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1 }) }), env);
    assert.equal(hb.status, 503, table);
    const status = await worker.fetch(new Request("https://sentinel.example.test/status", {
      headers: { "x-sentinel-token": "test-token-not-real" } }), env);
    const body = await status.json();
    assert.equal(body.ok, false);
    assert.ok(body.configError, table);
    const r = await tick(env);
    assert.equal(r.reason, "config_invalid", table);
  }
  // No env table at all: shipped placeholders are inert, exposed.
  const { env } = makeEnv({ SENTINEL_MODE: "probe_only" });
  delete env.SENTINEL_MACHINES_JSON;
  const health = await worker.fetch(new Request("https://sentinel.example.test/health"), env);
  assert.equal(health.status, 503);
  assert.equal((await health.json()).configError, "machines_not_configured");
});

test("short token, oversized body, placeholder wake base, duty role recheck", async () => {
  { // token below minimum length: health exposes, auth refuses
    const { env } = makeEnv({ SENTINEL_MODE: "probe_only", SENTINEL_TOKEN: "short" });
    const health = await worker.fetch(new Request("https://sentinel.example.test/health"), env);
    assert.equal((await health.json()).configError, "sentinel_token_too_short");
    const hb = await worker.fetch(new Request("https://sentinel.example.test/heartbeat", {
      method: "POST", headers: { "x-sentinel-token": "short" },
      body: JSON.stringify({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1 }) }), env);
    assert.equal(hb.status, 401);
  }
  { // oversized heartbeat body
    const { env } = makeEnv({ SENTINEL_MODE: "probe_only" });
    const hb = await worker.fetch(new Request("https://sentinel.example.test/heartbeat", {
      method: "POST", headers: { "x-sentinel-token": "test-token-not-real" },
      body: JSON.stringify({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1,
        pad: "x".repeat(20000) }) }), env);
    assert.equal(hb.status, 413);
  }
  { // placeholder provider base never receives the credential
    const { env } = makeEnv({ SENTINEL_MODE: "wake",
      PROVIDER_API_BASE: "https://api.example.com", PROVIDER_CREDENTIAL_B: "key-b-not-real" });
    const calls = stubFetch(async () => new Response("down", { status: 503 }));
    await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: 1 });
    await tick(env); await tick(env);
    const r = await tick(env);
    assert.equal(r.reason, "provider_base_placeholder");
    assert.ok(calls.every((c) => c.url.endsWith("/health")));
  }
  { // duty role changed to coordinator in config: tick probes nothing
    const { env } = makeEnv({ SENTINEL_MODE: "probe_only" });
    const calls = stubFetch(async () => new Response("down", { status: 503 }));
    await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: 1 });
    env.SENTINEL_MACHINES_JSON = JSON.stringify([
      { id: "machine-a", account: "A", role: "coordinator", baseUrl: "https://machine-a.provider.internal" },
      { id: "machine-b", account: "B", role: "service", baseUrl: "https://machine-b.provider.internal" },
      { id: "machine-d", account: "D", role: "service", baseUrl: "https://machine-d.provider.internal" }]);
    const r = await tick(env);
    assert.equal(r.reason, "duty_not_service");
    assert.equal(calls.length, 0);
  }
});

test("heartbeat rate bucket separate from public; oversized health body unhealthy", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
  const ip = "198.51.100.77";
  let last;
  for (let i = 0; i < 35; i++) {
    last = await worker.fetch(new Request("https://sentinel.example.test/status", {
      headers: { "cf-connecting-ip": ip } }), env);
  }
  assert.equal(last.status, 429);
  // Same IP heartbeat still accepted (own bucket).
  const hb = await worker.fetch(new Request("https://sentinel.example.test/heartbeat", {
    method: "POST", headers: { "x-sentinel-token": "test-token-not-real", "cf-connecting-ip": ip },
    body: JSON.stringify({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: 1 }) }), env);
  assert.equal(hb.status, 200);
  // Health 200 with oversized body is not healthy.
  stubFetch(async () => new Response(JSON.stringify({ ok: true, pad: "x".repeat(100000) }), { status: 200 }));
  await tick(env);
  assert.equal(store.get("sentinel-state-v1").consecutiveFailures, 1);
});

test("wake reads body: nested ok/success false and 202 unconfirmed, no lastWakeAt", async () => {
  const bodies = [
    JSON.stringify({ ok: true, data: { success: false } }),
    JSON.stringify({ result: [{ ok: "False" }] }),
    JSON.stringify({ data: { data: { ok: 0 } } }),
    JSON.stringify({ success: " false " }),
    "not json",
  ];
  for (const body of bodies) {
    const { env, store } = makeEnv({ SENTINEL_MODE: "wake",
      PROVIDER_API_BASE: "https://api.provider.internal", PROVIDER_CREDENTIAL_B: "key-b-not-real" });
    stubFetch(async (url) => url.endsWith("/health")
      ? new Response("down", { status: 503 })
      : new Response(body, { status: 200 }));
    await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: 1 });
    const st = store.get("sentinel-state-v1");
    st.consecutiveFailures = 2; store.set("sentinel-state-v1", st);
    const r = await tick(env);
    assert.equal(r.ok, false, body);
    const after = store.get("sentinel-state-v1");
    assert.equal(after.lastWakeAt, null, body); // unconfirmed: not recorded
    assert.equal(after.needsWake, true, body);
    assert.ok(after.lastWakeAttemptAt > 1, body); // attempt/cooldown still bind
  }
  // 202: accepted != applied.  No lastWakeAt, so after the retry
  // cooldown the standby may be woken again (not already-woken).
  const { env, store } = makeEnv({ SENTINEL_MODE: "wake",
    PROVIDER_API_BASE: "https://api.provider.internal", PROVIDER_CREDENTIAL_B: "key-b-not-real" });
  let resumes = 0;
  stubFetch(async (url) => {
    if (url.endsWith("/health")) return new Response("down", { status: 503 });
    resumes++;
    return resumes === 1
      ? new Response(JSON.stringify({ ok: true }), { status: 202 })
      : new Response("", { status: 200 }); // empty 2xx body confirms
  });
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: 1 });
  let st = store.get("sentinel-state-v1");
  st.consecutiveFailures = 2; store.set("sentinel-state-v1", st);
  let r = await tick(env);
  assert.equal(r.ok, false);
  assert.equal(r.reason, "provider_status_202_unconfirmed");
  assert.equal(store.get("sentinel-state-v1").lastWakeAt, null);
  st = store.get("sentinel-state-v1");
  st.lastWakeAttemptAt = 1; store.set("sentinel-state-v1", st); // cooldown expires
  r = await tick(env);
  assert.equal(r.ok, true);
  assert.equal(resumes, 2);
  assert.ok(store.get("sentinel-state-v1").lastWakeAt > 1);
});

test("heartbeat during wake merges onto latest state, no duplicate wake", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "wake",
    PROVIDER_API_BASE: "https://api.provider.internal", PROVIDER_CREDENTIAL_B: "key-b-not-real" });
  let resumes = 0;
  stubFetch(async (url) => {
    if (url.endsWith("/health")) return new Response("down", { status: 503 });
    resumes++;
    // Two heartbeats land while the provider wake call is in flight.
    await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
      fence: 1, seq: 2, platformStatus: "running", dutyResumedAt: 1 });
    await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
      fence: 1, seq: 3, platformStatus: "down", dutyResumedAt: 1 });
    return new Response(JSON.stringify({ ok: true }), { status: 200 });
  });
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: 1 });
  const st = store.get("sentinel-state-v1");
  st.consecutiveFailures = 2; store.set("sentinel-state-v1", st);
  const r = await tick(env);
  assert.equal(r.ok, true);
  const after = store.get("sentinel-state-v1");
  assert.equal(after.seq, 3); // latest heartbeat not clobbered
  assert.equal(after.platformStatus, "down");
  assert.ok(after.lastWakeAt > 1); // wake outcome not lost
  assert.equal(after.lastWakeId, "machine-b");
  assert.equal(after.needsWake, true);
  // Cooldown expires: already-woken guard must see lastWakeAt.
  after.lastWakeAttemptAt = 1; store.set("sentinel-state-v1", after);
  const r2 = await tick(env);
  assert.equal(r2.reason, "standby_already_woken");
  assert.equal(resumes, 1);
});

test("handover heartbeat during wake is not clobbered by wake outcome", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "wake",
    PROVIDER_API_BASE: "https://api.provider.internal", PROVIDER_CREDENTIAL_B: "key-b-not-real" });
  let resumes = 0;
  stubFetch(async (url) => {
    if (url.endsWith("/health")) return new Response("down", { status: 503 });
    resumes++;
    await heartbeat(env, { dutyId: "machine-b", nextDutyId: "machine-a",
      fence: 2, seq: 1 });
    return new Response(JSON.stringify({ ok: true }), { status: 200 });
  });
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: 1 });
  const st = store.get("sentinel-state-v1");
  st.consecutiveFailures = 2; store.set("sentinel-state-v1", st);
  const r = await tick(env);
  assert.equal(r.ok, true);
  const after = store.get("sentinel-state-v1");
  assert.equal(after.dutyId, "machine-b"); // handover wins
  assert.equal(after.needsWake, false);
  const r2 = await tick(env); // new duty in cold-start tolerance
  assert.equal(r2.reason, "cold_start_tolerance");
  assert.equal(resumes, 1);
});

test("seq jump cap and absolute seq cap", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
  const post = (body) => worker.fetch(new Request("https://sentinel.example.test/heartbeat", {
    method: "POST",
    headers: { "x-sentinel-token": "test-token-not-real",
      "cf-connecting-ip": `192.0.2.${Math.floor(Math.random()*250)+1}-${Date.now()}-${Math.random()}` },
    body: JSON.stringify(body) }), env);
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1 });
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 100002 })).status, 409); // jump 100001 > cap
  assert.equal(store.get("sentinel-state-v1").seq, 1); // not poisoned
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 100001 })).status, 200); // jump exactly 100000
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 2, seq: 999999 })).status, 409); // leap across fence bump too
  const fresh = makeEnv({ SENTINEL_MODE: "probe_only" });
  const postFresh = (body) => worker.fetch(new Request("https://sentinel.example.test/heartbeat", {
    method: "POST",
    headers: { "x-sentinel-token": "test-token-not-real",
      "cf-connecting-ip": `192.0.2.${Math.floor(Math.random()*250)+1}-${Date.now()}-${Math.random()}` },
    body: JSON.stringify(body) }), fresh.env);
  assert.equal((await postFresh({ dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 1000000001 })).status, 400); // absolute cap
});

test("duplicate baseUrl across machine ids fails closed", async () => {
  // Same physical machine under two ids (trailing slash differs):
  // waking "the standby" would touch the duty machine itself.
  const table = JSON.stringify([
    { id: "machine-a", account: "A", role: "service", baseUrl: "https://same.provider.internal" },
    { id: "machine-b", account: "B", role: "service", baseUrl: "https://same.provider.internal/" },
    { id: "machine-c", account: "C", role: "coordinator", baseUrl: "https://machine-c.provider.internal" },
  ]);
  const { env } = makeEnv({ SENTINEL_MODE: "probe_only", SENTINEL_MACHINES_JSON: table });
  const health = await worker.fetch(new Request("https://sentinel.example.test/health"), env);
  assert.equal(health.status, 503);
  assert.equal((await health.json()).configError, "machines_table_duplicate_base_url");
  const hb = await worker.fetch(new Request("https://sentinel.example.test/heartbeat", {
    method: "POST", headers: { "x-sentinel-token": "test-token-not-real" },
    body: JSON.stringify({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1 }) }), env);
  assert.equal(hb.status, 503);
  const r = await tick(env);
  assert.equal(r.reason, "config_invalid");
});

test("semicolon path segment: duplicate/distinct pairs", async () => {
  // ";params" is part of the path in every position (the JS
  // side of the Python urlsplit fix): "/a;b" duplicates
  // "/a;b/" but is distinct from "/a"; same non-last segment.
  const cases = [
    ["https://same.provider.internal/a;b",
     "https://same.provider.internal/a;b/", true],
    ["https://same.provider.internal/a;b",
     "https://same.provider.internal/a", false],
    ["https://same.provider.internal/a;b/c",
     "https://same.provider.internal/a;b/c/", true],
    ["https://same.provider.internal/a;b/c",
     "https://same.provider.internal/a/c", false],
    ["https://same.provider.internal/;x",
     "https://same.provider.internal/", false],
  ];
  for (const [a, b, dup] of cases) {
    const table = JSON.stringify([
      { id: "machine-a", account: "A", role: "service", baseUrl: a },
      { id: "machine-b", account: "B", role: "service", baseUrl: b },
    ]);
    const { env } = makeEnv({ SENTINEL_MODE: "probe_only",
      SENTINEL_MACHINES_JSON: table });
    const health = await worker.fetch(
      new Request("https://sentinel.example.test/health"), env);
    const body = await health.json();
    assert.equal(
      body.configError === "machines_table_duplicate_base_url",
      dup, `${a} vs ${b}`);
    if (!dup) assert.equal(body.configError, null, `${a} vs ${b}`);
  }
});

test("semicolon params do not hide a dot segment", async () => {
  // Same table as load_config/entry (Python differential in
  // test_scheduler.py): split each segment on "%2f"/"%5c"
  // FIRST, then strip each piece's own ";params" (";" or
  // "%3b", whichever first) and "%2e" -> ".".
  // "/a/..;x" is a dot segment to a params-stripping
  // consumer in every position, and "/a;b%2f.." is
  // "/a;b/.." -> "/a/.." to one decoding the separator
  // first (params in an earlier piece do not shield a
  // later piece); near misses ("/;x", "/a/;..", "...;x",
  // "..a;x", a dot inside its own piece's params --
  // "/a;..%2fb", "/a;b%2f;..") stay legal.
  const badPaths = [
    "/a/..;x", "/a/.;x", "/a/..;", "/a/.;",
    "/..;x/b", "/a/..;x/b", "/.;x/b",
    "/a/..;x/", "/a/..;x;y",
    "/%2e%2e;x", "/%2E.;x", "/.%2e;x", "/%2e;x",
    "/a/..%3bx", "/a/..%3Bx", "/a/.%3bx",
    "/a/%2e%2e%3bx", "/a/%2e%3b%2e",
    "/..%3b/b", "/a/..%3b/b",
    // Params before the encoded separator: no shield.
    "/a;b%2f..", "/a;b%5c.", "/a%3bb%2f..",
    "/;a%2f..", "/a;b%2f%2e%2e", "/a;b%2f..;x",
  ];
  const goodPaths = [
    "/a;b", "/a;b/c", "/;x", "/a/;..", "/a/%3b..",
    "/a/...;x", "/a/..a;x", "/a/a..;x", "/a/.a;x",
    "/a/a.;x", "/a/b%3bc",
    "/a;..%2fb", "/a%3b..%2fb", "/a;b%2f;..",
    "/a;b%2f%3b..", "/a;b%2f...", "/a;b%2f..a",
  ];
  let n = 0;
  for (const [paths, error] of [
      [badPaths, "machines_table_invalid_base_url"],
      [goodPaths, null]]) {
    for (const path of paths) {
      const url = "https://a.provider.internal" + path;
      const table = JSON.stringify([
        { id: "machine-a", account: "A", role: "service",
          baseUrl: url },
        { id: "machine-b", account: "B", role: "service",
          baseUrl: "https://b.provider.internal" },
      ]);
      const { env } = makeEnv({ SENTINEL_MODE: "probe_only",
        SENTINEL_MACHINES_JSON: table });
      // Distinct client IP per spelling: /health is rate
      // limited per IP and the table outgrows one bucket.
      const health = await worker.fetch(
        new Request("https://sentinel.example.test/health", {
          headers: { "cf-connecting-ip": `192.0.2.${++n}` },
        }), env);
      assert.equal((await health.json()).configError, error, url);
    }
  }
});

test("KV get failure is not no-state: heartbeat fails closed, writes nothing", async () => {
  // Genuine first run (KV get succeeds, returns nothing) works.
  const fresh = makeEnv({ SENTINEL_MODE: "probe_only" });
  await heartbeat(fresh.env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 5 });
  assert.equal(fresh.store.get("sentinel-state-v1").seq, 5);

  // KV get throws from the start: NOT a first run.  Heartbeat
  // is refused 503 and put is never called.
  let puts = 0;
  const down = makeEnv({ SENTINEL_MODE: "probe_only" });
  down.env.SENTINEL_KV = {
    async get() { throw new Error("kv get down"); },
    async put() { puts++; },
  };
  const post = (env, body) => worker.fetch(new Request(
    "https://sentinel.example.test/heartbeat", {
      method: "POST",
      headers: { "x-sentinel-token": "test-token-not-real",
        "cf-connecting-ip": `192.0.2.${Math.floor(Math.random()*250)+1}-${Date.now()}-${Math.random()}` },
      body: JSON.stringify(body) }), env);
  assert.equal((await post(down.env,
    { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1 })).status, 503);
  assert.equal(puts, 0);
  assert.equal(down.store.has("sentinel-state-v1"), false);

  // Existing newer state + KV get failure: an OLD heartbeat
  // must not overwrite it (replay checks cannot run blind).
  const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
  await heartbeat(env, { dutyId: "machine-b", nextDutyId: "machine-a", fence: 2, seq: 5 });
  const before = JSON.stringify(store.get("sentinel-state-v1"));
  let puts2 = 0;
  env.SENTINEL_KV = {
    async get() { throw new Error("kv get down"); },
    async put(key, value) { puts2++; store.set(key, JSON.parse(value)); },
  };
  assert.equal((await post(env,
    { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1 })).status, 503);
  assert.equal((await post(env,
    { dutyId: "machine-a", nextDutyId: "machine-b", fence: 2, seq: 6 })).status, 503);
  assert.equal(puts2, 0);
  assert.equal(JSON.stringify(store.get("sentinel-state-v1")), before);
  // /status distinguishes read failure from empty state.
  const status = await worker.fetch(new Request(
    "https://sentinel.example.test/status", {
      headers: { "x-sentinel-token": "test-token-not-real" } }), env);
  const body = await status.json();
  assert.equal(body.ok, false);
  assert.equal(body.state, null);
  assert.equal(body.stateReadError, true);
});

test("KV get failure: tick probes nothing, wakes nothing, writes nothing", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "wake",
    PROVIDER_API_BASE: "https://api.provider.internal", PROVIDER_CREDENTIAL_B: "key-b-not-real" });
  const calls = stubFetch(async () => new Response("down", { status: 503 }));
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 1, dutyResumedAt: 1 });
  const before = JSON.stringify(store.get("sentinel-state-v1"));
  let puts = 0;
  env.SENTINEL_KV = {
    async get() { throw new Error("kv get down"); },
    async put(key, value) { puts++; store.set(key, JSON.parse(value)); },
  };
  const r = await tick(env);
  assert.equal(r.action, "none");
  assert.equal(r.reason, "state_read_failed");
  assert.equal(calls.length, 0); // no probe of a guessed duty
  assert.equal(puts, 0);
  assert.equal(JSON.stringify(store.get("sentinel-state-v1")), before);
});

test("same-duty suspended/down/cooldown -> running: new cold start, failures cleared", async () => {
  for (const from of ["suspended", "down", "cooldown"]) {
    const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
    stubFetch(async () => new Response("down", { status: 503 }));
    const t0 = Math.floor(Date.now() / 1000) - 3600;
    await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
      fence: 1, seq: 1, platformStatus: from, dutyResumedAt: t0 });
    // Ancient resume: cold-start tolerance long expired, so
    // failed probes accumulate toward the wake threshold.
    await tick(env); await tick(env);
    let st = store.get("sentinel-state-v1");
    assert.equal(st.consecutiveFailures, 2, from);
    // Same duty re-resumed in place: new dutyResumedAt accepted
    // and the failure count cleared.
    const t1 = Math.floor(Date.now() / 1000);
    await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
      fence: 1, seq: 2, platformStatus: "running", dutyResumedAt: t1 });
    st = store.get("sentinel-state-v1");
    assert.equal(st.dutyResumedAt, t1 * 1000, from);
    assert.equal(st.consecutiveFailures, 0, from);
    // Booting again: tick waits out cold-start tolerance and
    // does not accumulate failures.
    const r = await tick(env);
    assert.equal(r.action, "wait", from);
    assert.equal(r.reason, "cold_start_tolerance", from);
    assert.equal(store.get("sentinel-state-v1").consecutiveFailures, 0, from);
    // running -> running keeps the earliest resume time.
    await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
      fence: 1, seq: 3, platformStatus: "running", dutyResumedAt: t1 + 120 });
    assert.equal(store.get("sentinel-state-v1").dutyResumedAt, t1 * 1000, from);
  }
});

test("resume epoch resets already-woken guard, retains attempt cooldown", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "wake",
    PROVIDER_API_BASE: "https://api.provider.internal", PROVIDER_CREDENTIAL_B: "key-b-not-real" });
  let resumes = 0;
  stubFetch(async (url) => {
    if (url.endsWith("/health")) return new Response("down", { status: 503 });
    resumes++;
    return new Response(JSON.stringify({ ok: true }), { status: 200 });
  });
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 1, dutyResumedAt: 1 });
  await tick(env); await tick(env);
  const r = await tick(env);
  assert.equal(r.ok, true);
  assert.equal(resumes, 1);
  let st = store.get("sentinel-state-v1");
  assert.equal(st.lastWakeId, "machine-b");
  assert.ok(st.lastWakeAt > 1);
  const attemptAt = st.lastWakeAttemptAt;
  assert.ok(attemptAt > 1);
  // Same duty re-resumed in place (unknown -> running with a
  // strictly newer dutyResumedAt): new epoch.  The
  // already-woken ledger resets so the standby is wakeable
  // again if this epoch dies, but lastWakeAttemptAt (the
  // retry cooldown) is retained.
  const t1 = Math.floor(Date.now() / 1000);
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 2, platformStatus: "running", dutyResumedAt: t1 });
  st = store.get("sentinel-state-v1");
  assert.equal(st.dutyResumedAt, t1 * 1000);
  assert.equal(st.consecutiveFailures, 0);
  assert.equal(st.lastWakeId, null);
  assert.equal(st.lastWakeAt, null);
  assert.equal(st.lastWakeClaimId, null);
  assert.equal(st.lastWakeAttemptAt, attemptAt);
  // This epoch dies too: failures re-accumulate, but the
  // retained cooldown still binds before any second resume.
  st.dutyResumedAt = 1; st.consecutiveFailures = 2;
  store.set("sentinel-state-v1", st);
  const r2 = await tick(env);
  assert.equal(r2.reason, "wake_retry_cooldown");
  assert.equal(resumes, 1);
  // Cooldown expires: the reset guard lets the standby be
  // woken again for the new epoch (not standby_already_woken).
  st = store.get("sentinel-state-v1");
  st.lastWakeAttemptAt = 1; store.set("sentinel-state-v1", st);
  const r3 = await tick(env);
  assert.equal(r3.ok, true);
  assert.equal(resumes, 2);
  assert.equal(store.get("sentinel-state-v1").lastWakeId, "machine-b");
});

test("unknown->running needs strictly newer dutyResumedAt; flap does not renew", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
  stubFetch(async () => new Response("down", { status: 503 }));
  const t0 = Math.floor(Date.now() / 1000) - 3600;
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 1, platformStatus: "unknown", dutyResumedAt: t0 });
  await tick(env); await tick(env);
  let st = store.get("sentinel-state-v1");
  assert.equal(st.consecutiveFailures, 2);
  // unknown -> running restamping the SAME resume time is the
  // same epoch flapping: failures are NOT cleared and the
  // cold-start tolerance is NOT renewed.
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 2, platformStatus: "running", dutyResumedAt: t0 });
  st = store.get("sentinel-state-v1");
  assert.equal(st.consecutiveFailures, 2);
  assert.equal(st.dutyResumedAt, t0 * 1000);
  // Flap back to unknown and running again, same timestamp:
  // still no renewal.
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 3, platformStatus: "unknown", dutyResumedAt: t0 });
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 4, platformStatus: "running", dutyResumedAt: t0 });
  st = store.get("sentinel-state-v1");
  assert.equal(st.consecutiveFailures, 2);
  assert.equal(st.dutyResumedAt, t0 * 1000);
  // down -> running with a non-newer timestamp is likewise
  // the same epoch replayed, not a fresh cold start.
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 5, platformStatus: "down", dutyResumedAt: t0 });
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 6, platformStatus: "running", dutyResumedAt: t0 });
  st = store.get("sentinel-state-v1");
  assert.equal(st.consecutiveFailures, 2);
  assert.equal(st.dutyResumedAt, t0 * 1000);
  // unknown -> running with a strictly newer dutyResumedAt IS
  // a resume epoch: accepted, failures cleared, cold-start
  // tolerance applies.
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 7, platformStatus: "unknown", dutyResumedAt: t0 });
  const t1 = Math.floor(Date.now() / 1000);
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 8, platformStatus: "running", dutyResumedAt: t1 });
  st = store.get("sentinel-state-v1");
  assert.equal(st.dutyResumedAt, t1 * 1000);
  assert.equal(st.consecutiveFailures, 0);
  const r = await tick(env);
  assert.equal(r.reason, "cold_start_tolerance");
  assert.equal(store.get("sentinel-state-v1").consecutiveFailures, 0);
});

test("wake claim verify: any assignment field change aborts, claim not rolled back", async () => {
  // A same-duty heartbeat between the claim write and the
  // verify re-read preserves the claim fields while changing
  // the assignment underneath.  Verify must compare the
  // COMPLETE claimed state: every mutation below (claim id /
  // attempt / standby untouched) aborts with no provider call,
  // the newer state is left as-is, and the claim attempt
  // timestamp stays (retry cooldown binds, no rollback).
  const mutations = [
    ["nextDutyId", null],
    ["nextDutyId", "machine-a"],
    ["dutyId", "machine-b"],
    ["fence", 2],
    ["seq", 2],
    ["platformStatus", "running"],
    ["dutyResumedAt", 2000],
    ["lastHeartbeatAt", Date.now() - 1000],
    ["consecutiveFailures", 99],
    ["needsWake", false],
    ["lastWakeReason", "changed-under-claim"],
  ];
  for (const [field, value] of mutations) {
    const { env, store } = makeEnv({ SENTINEL_MODE: "wake",
      PROVIDER_API_BASE: "https://api.provider.internal",
      PROVIDER_CREDENTIAL_B: "key-b-not-real" });
    let resumes = 0;
    stubFetch(async (url) => {
      if (url.endsWith("/health")) return new Response("down", { status: 503 });
      resumes++;
      return new Response("{}", { status: 200 });
    });
    await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
      fence: 1, seq: 1, dutyResumedAt: 1 });
    const st = store.get("sentinel-state-v1");
    st.consecutiveFailures = 2; store.set("sentinel-state-v1", st);
    // Land the mutation right after the claim write, before
    // the verify re-read (claim fields preserved).
    const origPut = env.SENTINEL_KV.put.bind(env.SENTINEL_KV);
    let mutated = false;
    env.SENTINEL_KV.put = async (key, raw) => {
      await origPut(key, raw);
      if (!mutated && JSON.parse(raw).lastWakeClaimId) {
        mutated = true;
        const cur = store.get(key);
        cur[field] = value;
        store.set(key, cur);
      }
    };
    const r = await tick(env);
    assert.equal(mutated, true, field);
    assert.equal(r.action, "none", field);
    assert.equal(r.reason, "wake_claim_lost", field);
    assert.equal(resumes, 0, field); // no wake on a changed assignment
    const after = store.get("sentinel-state-v1");
    assert.deepEqual(after[field], value, field); // newer state not rolled back
    assert.ok(after.lastWakeAttemptAt > 1, field); // claim/cooldown retained
    assert.ok(after.lastWakeClaimId, field);
  }
});

test("wake outcome is not stamped onto a changed assignment (next/fence)", async () => {
  // seq/platformStatus advancing during the wake still merges
  // (covered above), but duty/next/fence define the
  // assignment: if nextDutyId is renamed or the fence bumps
  // while the provider call is in flight, the outcome must
  // not be stamped onto (or roll back) the new assignment.
  const machines = JSON.stringify([
    { id: "machine-a", account: "A", role: "service", baseUrl: "https://machine-a.provider.internal" },
    { id: "machine-b", account: "B", role: "service", baseUrl: "https://machine-b.provider.internal" },
    { id: "machine-d", account: "D", role: "service", baseUrl: "https://machine-d.provider.internal" },
    { id: "machine-c", account: "C", role: "coordinator", baseUrl: "https://machine-c.provider.internal" },
  ]);
  const changes = [
    { dutyId: "machine-a", nextDutyId: "machine-d", fence: 1, seq: 2, dutyResumedAt: 1 },
    { dutyId: "machine-a", nextDutyId: "machine-b", fence: 2, seq: 1, dutyResumedAt: 1 },
  ];
  for (const change of changes) {
    const { env, store } = makeEnv({ SENTINEL_MODE: "wake",
      SENTINEL_MACHINES_JSON: machines,
      PROVIDER_API_BASE: "https://api.provider.internal",
      PROVIDER_CREDENTIAL_B: "key-b-not-real",
      PROVIDER_CREDENTIAL_D: "key-d-not-real" });
    let resumes = 0;
    stubFetch(async (url) => {
      if (url.endsWith("/health")) return new Response("down", { status: 503 });
      resumes++;
      await heartbeat(env, change); // assignment changes mid-wake
      return new Response(JSON.stringify({ ok: true }), { status: 200 });
    });
    await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
      fence: 1, seq: 1, dutyResumedAt: 1 });
    const st = store.get("sentinel-state-v1");
    st.consecutiveFailures = 2; store.set("sentinel-state-v1", st);
    const r = await tick(env);
    assert.equal(r.ok, true); // the wake itself did happen
    assert.equal(resumes, 1);
    const after = store.get("sentinel-state-v1");
    assert.equal(after.nextDutyId, change.nextDutyId); // new assignment intact
    assert.equal(after.fence, change.fence);
    assert.equal(after.seq, change.seq);
    assert.equal(after.lastWakeAt, null); // outcome not stamped onto it
    assert.notEqual(after.lastWakeReason, "provider_status_200");
    assert.equal(after.needsWake, true); // latest state's flag preserved
    // The retained claim attempt still bounds a retry.
    const r2 = await tick(env);
    assert.equal(r2.reason, "wake_retry_cooldown");
    assert.equal(resumes, 1);
  }
});

test("duplicate JSON keys rejected at every sentinel boundary", async () => {
  const postRaw = (env, raw) => worker.fetch(new Request(
    "https://sentinel.example.test/heartbeat", {
      method: "POST",
      headers: { "x-sentinel-token": "test-token-not-real",
        "cf-connecting-ip": `192.0.2.${Math.floor(Math.random()*250)+1}-${Date.now()}-${Math.random()}` },
      body: raw }), env);
  { // Heartbeat: plain, escaped-spelling and nested duplicates.
    const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
    const dupBodies = [
      '{"dutyId":"machine-a","dutyId":"machine-b","nextDutyId":"machine-b","fence":1,"seq":1}',
      '{"dutyId":"machine-a","\\u0064utyId":"machine-b","nextDutyId":"machine-b","fence":1,"seq":1}',
      '{"dutyId":"machine-a","nextDutyId":"machine-b","fence":1,"seq":1,' +
        '"platformStatus":{"machine-a":"down","machine-a":"running"}}',
    ];
    for (const raw of dupBodies) {
      assert.equal((await postRaw(env, raw)).status, 400, raw);
    }
    assert.equal(store.has("sentinel-state-v1"), false); // nothing written
  }
  { // Machine table env: duplicate key inside one entry.
    const table = '[{"id":"machine-a","id":"machine-b","account":"A","role":"service",' +
      '"baseUrl":"https://machine-a.provider.internal"},' +
      '{"id":"machine-b","account":"B","role":"service",' +
      '"baseUrl":"https://machine-b.provider.internal"}]';
    const { env } = makeEnv({ SENTINEL_MODE: "probe_only",
      SENTINEL_MACHINES_JSON: table });
    const health = await worker.fetch(
      new Request("https://sentinel.example.test/health"), env);
    assert.equal(health.status, 503);
    assert.equal((await health.json()).configError, "machines_env_parse_failed");
    const r = await tick(env);
    assert.equal(r.reason, "config_invalid");
  }
  { // Health body: {"ok":false,"ok":true} is NOT healthy.
    const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
    stubFetch(async () => new Response('{"ok":false,"ok":true}', { status: 200 }));
    await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
      fence: 1, seq: 1, dutyResumedAt: 1 });
    const st = store.get("sentinel-state-v1");
    st.consecutiveFailures = 2; store.set("sentinel-state-v1", st);
    const r = await tick(env);
    assert.equal(r.reason, "probe_only_mode"); // unhealthy path taken
    assert.equal(store.get("sentinel-state-v1").consecutiveFailures, 3);
  }
  { // Wake body: duplicate ok keys are unconfirmed, no lastWakeAt.
    const { env, store } = makeEnv({ SENTINEL_MODE: "wake",
      PROVIDER_API_BASE: "https://api.provider.internal",
      PROVIDER_CREDENTIAL_B: "key-b-not-real" });
    stubFetch(async (url) => url.endsWith("/health")
      ? new Response("down", { status: 503 })
      : new Response('{"ok":false,"ok":true}', { status: 200 }));
    await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
      fence: 1, seq: 1, dutyResumedAt: 1 });
    const st = store.get("sentinel-state-v1");
    st.consecutiveFailures = 2; store.set("sentinel-state-v1", st);
    const r = await tick(env);
    assert.equal(r.ok, false);
    assert.equal(r.reason, "provider_body_duplicate_keys");
    assert.equal(store.get("sentinel-state-v1").lastWakeAt, null);
    assert.equal(store.get("sentinel-state-v1").needsWake, true);
  }
  { // KV state text with duplicate keys: read failure, fail
    // closed (tick probes nothing, heartbeat 503, no write).
    const { env, store } = makeEnv({ SENTINEL_MODE: "wake",
      PROVIDER_API_BASE: "https://api.provider.internal",
      PROVIDER_CREDENTIAL_B: "key-b-not-real" });
    const calls = stubFetch(async () => new Response("down", { status: 503 }));
    await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
      fence: 1, seq: 1, dutyResumedAt: 1 });
    const raw = '{"dutyId":"machine-a","dutyId":"machine-b",' +
      '"nextDutyId":"machine-b","fence":1,"seq":1,' +
      `"lastHeartbeatAt":${Date.now()}}`;
    store.set("sentinel-state-v1", raw);
    const r = await tick(env);
    assert.equal(r.reason, "state_read_failed");
    assert.equal(calls.length, 0);
    assert.equal((await postRaw(env, JSON.stringify(
      { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 2 }))).status, 503);
    assert.equal(store.get("sentinel-state-v1"), raw); // untouched
  }
  { // Cache copy with duplicate keys is ignored; KV copy wins.
    const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
    stubFetch(async () => new Response(JSON.stringify({ ok: true }), { status: 200 }));
    await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
      fence: 1, seq: 1, dutyResumedAt: 1 });
    const origMatch = globalThis.caches.default.match;
    globalThis.caches.default.match = async () => new Response(
      '{"dutyId":"machine-b","dutyId":"machine-a","nextDutyId":"machine-a",' +
      `"fence":9,"seq":9,"lastHeartbeatAt":${Date.now()}}`,
      { headers: { "content-type": "application/json" } });
    try {
      const r = await tick(env);
      assert.equal(r.reason, "duty_healthy"); // KV duty-a, not cache last-wins
      assert.equal(store.get("sentinel-state-v1").dutyId, "machine-a");
    } finally {
      globalThis.caches.default.match = origMatch;
    }
  }
});

test("stateVersion does not collide on separator-bearing fields", async () => {
  // Old join(":") version: claim "x" + reason "y:z" and
  // claim "x:y" + reason "z" produced the SAME version, so a
  // state change during the health probe was invisible to
  // the pre-wake version check.  JSON-array version differs.
  const { env, store } = makeEnv({ SENTINEL_MODE: "wake",
    PROVIDER_API_BASE: "https://api.provider.internal",
    PROVIDER_CREDENTIAL_B: "key-b-not-real" });
  let resumes = 0;
  stubFetch(async (url) => {
    if (url.endsWith("/health")) {
      const cur = store.get("sentinel-state-v1");
      cur.lastWakeClaimId = "x:y";
      cur.lastWakeReason = "z";
      store.set("sentinel-state-v1", cur);
      return new Response("down", { status: 503 });
    }
    resumes++;
    return new Response("{}", { status: 200 });
  });
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 1, dutyResumedAt: 1 });
  const st = store.get("sentinel-state-v1");
  st.consecutiveFailures = 2;
  st.lastWakeClaimId = "x";
  st.lastWakeReason = "y:z";
  store.set("sentinel-state-v1", st);
  const r = await tick(env);
  assert.equal(r.reason, "state_changed_before_wake");
  assert.equal(resumes, 0);
});

test("configError exposes missing/invalid KV binding", async () => {
  const healthOf = async (env) => {
    const res = await worker.fetch(
      new Request("https://sentinel.example.test/health",
        { headers: { "cf-connecting-ip":
            `192.0.2.${Math.floor(Math.random()*250)+1}-${Date.now()}-${Math.random()}` } }), env);
    return { status: res.status, body: await res.json() };
  };
  { // KV binding absent entirely: broken, not healthy-but-inert.
    const { env } = makeEnv({ SENTINEL_MODE: "probe_only" });
    delete env.SENTINEL_KV;
    const { status, body } = await healthOf(env);
    assert.equal(status, 503);
    assert.equal(body.ok, false);
    assert.equal(body.configError, "sentinel_kv_missing");
    // Heartbeat/tick still fail closed (read failure), no crash.
    const hb = await worker.fetch(new Request(
      "https://sentinel.example.test/heartbeat", {
        method: "POST",
        headers: { "x-sentinel-token": "test-token-not-real" },
        body: JSON.stringify({ dutyId: "machine-a",
          nextDutyId: "machine-b", fence: 1, seq: 1 }) }), env);
    assert.equal(hb.status, 503);
    const calls = stubFetch(async () =>
      new Response("down", { status: 503 }));
    const r = await tick(env);
    assert.equal(r.reason, "state_read_failed");
    assert.equal(calls.length, 0);
  }
  for (const kv of [{}, { get: async () => null },
                    { put: async () => {} },
                    { get: "x", put: async () => {} },
                    "kv", 42, true]) {
    const { env } = makeEnv({ SENTINEL_MODE: "probe_only" });
    env.SENTINEL_KV = kv;
    const { status, body } = await healthOf(env);
    assert.equal(status, 503, String(kv));
    assert.equal(body.configError, "sentinel_kv_invalid", String(kv));
  }
  { // /status carries the same code.
    const { env } = makeEnv({ SENTINEL_MODE: "probe_only" });
    delete env.SENTINEL_KV;
    const status = await worker.fetch(new Request(
      "https://sentinel.example.test/status", {
        headers: { "x-sentinel-token": "test-token-not-real" } }), env);
    const body = await status.json();
    assert.equal(body.ok, false);
    assert.equal(body.configError, "sentinel_kv_missing");
    assert.equal(body.stateReadError, true);
  }
});

test("configError checks wake credentials for service machines only", async () => {
  const healthOf = async (env) => {
    const res = await worker.fetch(
      new Request("https://sentinel.example.test/health",
        { headers: { "cf-connecting-ip":
            `192.0.2.${Math.floor(Math.random()*250)+1}-${Date.now()}-${Math.random()}` } }), env);
    return { status: res.status, body: await res.json() };
  };
  // Wake mode, no credentials at all: first service account named.
  {
    const { env } = makeEnv({ SENTINEL_MODE: "wake" });
    const { status, body } = await healthOf(env);
    assert.equal(status, 503);
    assert.equal(body.configError, "provider_not_configured_for_account_A");
  }
  // Only the standby's credential bound is not enough: either
  // service machine may be the standby that must be woken.
  {
    const { env } = makeEnv({ SENTINEL_MODE: "wake",
      PROVIDER_API_BASE: "https://api.provider.internal",
      PROVIDER_CREDENTIAL_B: "key-b-not-real" });
    assert.equal((await healthOf(env)).body.configError,
      "provider_not_configured_for_account_A");
  }
  // Both service accounts bound: healthy.  The coordinator
  // (account C) is never woken and needs no credential.
  {
    const { env } = makeEnv({ SENTINEL_MODE: "wake",
      PROVIDER_API_BASE: "https://api.provider.internal",
      PROVIDER_CREDENTIAL_A: "key-a-not-real",
      PROVIDER_CREDENTIAL_B: "key-b-not-real" });
    const { status, body } = await healthOf(env);
    assert.equal(status, 200);
    assert.equal(body.configError, null);
  }
  // Per-account API base overrides a placeholder shared base.
  {
    const { env } = makeEnv({ SENTINEL_MODE: "wake",
      PROVIDER_API_BASE: "https://api.example.com",
      PROVIDER_API_BASE_A: "https://api-a.provider.internal",
      PROVIDER_API_BASE_B: "https://api-b.provider.internal",
      PROVIDER_CREDENTIAL_A: "key-a-not-real",
      PROVIDER_CREDENTIAL_B: "key-b-not-real" });
    assert.equal((await healthOf(env)).status, 200);
  }
  // Placeholder / invalid provider bases are exposed per account.
  for (const [base, code] of [
      ["https://api.example.com", "provider_base_placeholder_for_account_A"],
      ["http://api.provider.internal", "provider_base_invalid_for_account_A"],
      ["https://api.provider.internal?x=1", "provider_base_invalid_for_account_A"],
      ["https://api.provider.internal:0", "provider_base_invalid_for_account_A"],
      ["https://api.provider.internal:/", "provider_base_invalid_for_account_A"],
      ["not a url", "provider_base_invalid_for_account_A"]]) {
    const { env } = makeEnv({ SENTINEL_MODE: "wake",
      PROVIDER_API_BASE: base,
      PROVIDER_CREDENTIAL_A: "key-a-not-real",
      PROVIDER_CREDENTIAL_B: "key-b-not-real" });
    const { status, body } = await healthOf(env);
    assert.equal(status, 503, base);
    assert.equal(body.configError, code, base);
  }
  // Non-string credential/base bindings: invalid, never a crash
  // and never a fallback to another account's key.
  for (const extra of [
      { PROVIDER_CREDENTIAL_A: 12345 },
      { PROVIDER_CREDENTIAL_A: { key: "x" } },
      { PROVIDER_API_BASE_A: 12345 },
      { PROVIDER_API_BASE: ["https://api.provider.internal"] }]) {
    const { env } = makeEnv({ SENTINEL_MODE: "wake",
      PROVIDER_API_BASE: "https://api.provider.internal",
      PROVIDER_CREDENTIAL_A: "key-a-not-real",
      PROVIDER_CREDENTIAL_B: "key-b-not-real", ...extra });
    const { status, body } = await healthOf(env);
    assert.equal(status, 503, JSON.stringify(extra));
    assert.equal(body.configError,
      "provider_credential_invalid_for_account_A", JSON.stringify(extra));
  }
  // probe_only stays credential-free: no wake check at all,
  // even with a stray placeholder credential bound.
  {
    const { env } = makeEnv({ SENTINEL_MODE: "probe_only",
      PROVIDER_API_BASE: "https://api.example.com",
      PROVIDER_CREDENTIAL_A: "key-a-not-real" });
    assert.equal((await healthOf(env)).status, 200);
  }
  // Legacy single-account table (no account labels): the
  // legacy pair is checked under the unsuffixed codes.
  {
    const table = JSON.stringify([
      { id: "machine-a", role: "service",
        baseUrl: "https://machine-a.provider.internal" },
      { id: "machine-b", role: "service",
        baseUrl: "https://machine-b.provider.internal" }]);
    const { env } = makeEnv({ SENTINEL_MODE: "wake",
      SENTINEL_MACHINES_JSON: table });
    assert.equal((await healthOf(env)).body.configError,
      "provider_not_configured");
    env.PROVIDER_API_BASE = "https://api.provider.internal";
    env.PROVIDER_CREDENTIAL = "key-not-real";
    assert.equal((await healthOf(env)).status, 200);
  }
});

test("non-string SENTINEL_MODE / SENTINEL_TOKEN fail closed, no crash", async () => {
  const healthOf = async (env) => {
    const res = await worker.fetch(
      new Request("https://sentinel.example.test/health",
        { headers: { "cf-connecting-ip":
            `192.0.2.${Math.floor(Math.random()*250)+1}-${Date.now()}-${Math.random()}` } }), env);
    return { status: res.status, body: await res.json() };
  };
  for (const mode of [123, true, {}, ["wake"]]) {
    const { env } = makeEnv({ SENTINEL_MODE: mode });
    const { status, body } = await healthOf(env);
    assert.equal(status, 503, String(mode));
    assert.equal(body.configError, "invalid_sentinel_mode");
    assert.equal(body.mode, "invalid");
    // Tick probes/wakes nothing under an invalid mode either:
    // heartbeat is accepted (machine table is fine) but the
    // wake path refuses; health is where the operator sees it.
    const calls = stubFetch(async () =>
      new Response("down", { status: 503 }));
    await heartbeat(env, { dutyId: "machine-a",
      nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: 1 });
    await tick(env); await tick(env);
    const r = await tick(env);
    assert.equal(r.reason, "invalid_sentinel_mode");
    assert.ok(calls.every((c) => c.url.endsWith("/health")));
  }
  for (const token of [1234567890123456, true, {}, ["test-token-not-real"]]) {
    const { env } = makeEnv({ SENTINEL_MODE: "probe_only",
      SENTINEL_TOKEN: token });
    const { status, body } = await healthOf(env);
    assert.equal(status, 503, String(token));
    assert.equal(body.configError, "sentinel_token_invalid");
    // Auth refuses every presented token, without crashing.
    const hb = await worker.fetch(new Request(
      "https://sentinel.example.test/heartbeat", {
        method: "POST",
        headers: { "x-sentinel-token": "test-token-not-real" },
        body: JSON.stringify({ dutyId: "machine-a",
          nextDutyId: "machine-b", fence: 1, seq: 1 }) }), env);
    assert.equal(hb.status, 401);
  }
  // Non-string machine table: config error, not String() coercion.
  {
    const { env } = makeEnv({ SENTINEL_MODE: "probe_only",
      SENTINEL_MACHINES_JSON: [{ id: "machine-a" }] });
    const { status, body } = await healthOf(env);
    assert.equal(status, 503);
    assert.equal(body.configError, "machines_env_parse_failed");
  }
});

test("KV empty string is a read failure, not a first run", async () => {
  let puts = 0;
  const { env } = makeEnv({ SENTINEL_MODE: "probe_only" });
  env.SENTINEL_KV = {
    async get() { return ""; },
    async put() { puts++; },
  };
  // Heartbeat refused 503, nothing written over the corruption.
  const hb = await worker.fetch(new Request(
    "https://sentinel.example.test/heartbeat", {
      method: "POST",
      headers: { "x-sentinel-token": "test-token-not-real" },
      body: JSON.stringify({ dutyId: "machine-a",
        nextDutyId: "machine-b", fence: 1, seq: 1 }) }), env);
  assert.equal(hb.status, 503);
  assert.equal(puts, 0);
  // Tick probes/wakes/writes nothing.
  const calls = stubFetch(async () => new Response("down", { status: 503 }));
  const r = await tick(env);
  assert.equal(r.action, "none");
  assert.equal(r.reason, "state_read_failed");
  assert.equal(calls.length, 0);
  assert.equal(puts, 0);
  // /status distinguishes it from a healthy empty state.
  const status = await worker.fetch(new Request(
    "https://sentinel.example.test/status", {
      headers: { "x-sentinel-token": "test-token-not-real" } }), env);
  const body = await status.json();
  assert.equal(body.ok, false);
  assert.equal(body.state, null);
  assert.equal(body.stateReadError, true);
  // A valid Cache copy does not rescue it either: the cache may
  // lag the KV assignment, so acting on it could probe a
  // now-resting machine.
  const origMatch = globalThis.caches.default.match;
  globalThis.caches.default.match = async () => new Response(
    JSON.stringify({ dutyId: "machine-a", nextDutyId: "machine-b",
      fence: 1, seq: 1, lastHeartbeatAt: Date.now(),
      updatedAt: Date.now() }),
    { headers: { "content-type": "application/json" } });
  try {
    const r2 = await tick(env);
    assert.equal(r2.reason, "state_read_failed");
    assert.equal(calls.length, 0);
  } finally {
    globalThis.caches.default.match = origMatch;
  }
});

test("KV present-but-invalid state is a read failure, cache does not rescue", async () => {
  // Only a KV get returning null/undefined is "no state".
  // Any value PRESENT must normalise: "null" / "{}" / "[]" /
  // "123" parse fine but are not a state, fence out of range
  // and far-future timestamps fail _normaliseState -- all are
  // stored corruption (state_read_failed: tick probes/wakes/
  // writes nothing, heartbeat 503, /status stateReadError),
  // never a first run a heartbeat may overwrite blind.  A
  // valid Cache copy does not rescue any of them.
  const now = Date.now();
  const invalid = [
    "null", "{}", "[]", "123", '"machine-a"', "true",
    JSON.stringify({ dutyId: "machine-a", nextDutyId: "machine-b",
      fence: 1000000001, seq: 1, lastHeartbeatAt: now }), // fence > MAX_FENCE
    JSON.stringify({ dutyId: "machine-a", nextDutyId: "machine-b",
      fence: -1, seq: 1, lastHeartbeatAt: now }),
    JSON.stringify({ dutyId: "machine-a", nextDutyId: "machine-b",
      fence: 1, seq: 1, lastHeartbeatAt: now + 3600 * 1000 }), // far future
    JSON.stringify({ dutyId: "machine-a", nextDutyId: "machine-b",
      fence: 1, seq: 1, lastWakeAttemptAt: now + 3600 * 1000,
      lastHeartbeatAt: now }),
  ];
  const origMatch = globalThis.caches.default.match;
  globalThis.caches.default.match = async () => new Response(
    JSON.stringify({ dutyId: "machine-a", nextDutyId: "machine-b",
      fence: 1, seq: 1, lastHeartbeatAt: Date.now(),
      updatedAt: Date.now() }),
    { headers: { "content-type": "application/json" } });
  try {
    for (const raw of invalid) {
      let puts = 0;
      const { env } = makeEnv({ SENTINEL_MODE: "probe_only" });
      env.SENTINEL_KV = {
        async get() { return raw; },
        async put() { puts++; },
      };
      const calls = stubFetch(async () =>
        new Response("down", { status: 503 }));
      const ip = `192.0.2.${Math.floor(Math.random() * 250) + 1}-${Date.now()}-${Math.random()}`;
      const r = await tick(env);
      assert.equal(r.action, "none", raw);
      assert.equal(r.reason, "state_read_failed", raw);
      const hb = await worker.fetch(new Request(
        "https://sentinel.example.test/heartbeat", {
          method: "POST",
          headers: { "x-sentinel-token": "test-token-not-real",
            "cf-connecting-ip": ip },
          body: JSON.stringify({ dutyId: "machine-a",
            nextDutyId: "machine-b", fence: 1, seq: 1 }) }), env);
      assert.equal(hb.status, 503, raw);
      const status = await worker.fetch(new Request(
        "https://sentinel.example.test/status", {
          headers: { "x-sentinel-token": "test-token-not-real",
            "cf-connecting-ip": ip } }), env);
      const body = await status.json();
      assert.equal(body.ok, false, raw);
      assert.equal(body.state, null, raw);
      assert.equal(body.stateReadError, true, raw);
      assert.equal(calls.length, 0, raw); // cache copy not probed
      assert.equal(puts, 0, raw); // corruption not overwritten
    }
  } finally {
    globalThis.caches.default.match = origMatch;
  }
  // Genuine absence (null AND undefined) is still the first
  // run: tick reports no_state, heartbeat is accepted.
  for (const absent of [null, undefined]) {
    const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
    const origGet = env.SENTINEL_KV.get.bind(env.SENTINEL_KV);
    env.SENTINEL_KV.get = async (key) =>
      store.has(key) ? origGet(key) : absent;
    assert.equal((await tick(env)).reason, "no_state");
    await heartbeat(env, { dutyId: "machine-a",
      nextDutyId: "machine-b", fence: 1, seq: 1 });
    assert.equal(store.get("sentinel-state-v1").dutyId, "machine-a");
  }
});

test("hand-written table: equivalent baseUrl spellings are duplicates", async () => {
  // The hand-written SENTINEL_MACHINES_JSON table canonicalises
  // baseUrl with the same口径 as load_config, so equivalent
  // spellings of one physical machine collide as duplicates
  // instead of passing as two machines (probing/waking "the
  // standby" would touch the duty machine and align clocks).
  const healthOf = async (table) => {
    const { env } = makeEnv({ SENTINEL_MODE: "probe_only",
      SENTINEL_MACHINES_JSON: JSON.stringify(table) });
    const res = await worker.fetch(new Request(
      "https://sentinel.example.test/health", {
        headers: { "cf-connecting-ip":
          `192.0.2.${Math.floor(Math.random() * 250) + 1}-${Date.now()}-${Math.random()}` } }), env);
    return { status: res.status, body: await res.json(), env };
  };
  const pair = (a, b) => [
    { id: "machine-a", account: "A", role: "service", baseUrl: a },
    { id: "machine-b", account: "B", role: "service", baseUrl: b },
  ];
  for (const [a, b] of [
    // Trailing root dot.
    ["https://same.provider.internal.", "https://same.provider.internal"],
    ["https://same.provider.internal./p", "https://same.provider.internal/p"],
    // Percent-escape of an unreserved character.
    ["https://same.provider.internal/%70", "https://same.provider.internal/p"],
    ["https://same.provider.internal/%7euser", "https://same.provider.internal/~user"],
    ["https://same.provider.internal/%41", "https://same.provider.internal/A"],
    // Reserved escape hex case.
    ["https://same.provider.internal/%2f", "https://same.provider.internal/%2F"],
    // Case + leading-zero default port + trailing slash.
    ["https://SAME.Provider.Internal.:0443/", "https://same.provider.internal"],
    // IPv6 compression + default port.
    ["https://[0:0:0:0:0:0:0:1]:443/", "https://[::1]"],
  ]) {
    const { status, body, env } = await healthOf(pair(a, b));
    assert.equal(status, 503, `${a} vs ${b}`);
    assert.equal(body.configError, "machines_table_duplicate_base_url",
      `${a} vs ${b}`);
    assert.equal((await tick(env)).reason, "config_invalid", `${a} vs ${b}`);
  }
  // Distinct paths on one host are distinct base URLs, and a
  // punycode host is accepted as spelled.
  for (const table of [
    pair("https://same.provider.internal/a", "https://same.provider.internal/b"),
    pair("https://xn--fa-hia.provider.internal", "https://b.provider.internal"),
    pair("https://same.provider.internal./a", "https://same.provider.internal/b"),
  ]) {
    const { status, body } = await healthOf(table);
    assert.equal(body.configError, null, JSON.stringify(table));
    assert.equal(status, 200, JSON.stringify(table));
  }
  // Non-canonical spellings load_config refuses are refused
  // here too, not silently resolved by the URL parser:
  // non-ASCII host (punycode required -- faß must not become
  // a second spelling beside its xn-- twin), underscore host,
  // percent-encoded host, empty port, empty ?/#, backslash,
  // dot/empty path segments, reinterpreted IPv4.
  for (const bad of [
    "https://faß.provider.internal",
    "https://ς.provider.internal",
    "https://a_b.provider.internal",
    "https://%61.provider.internal",
    "https://a.provider.internal:/",
    "https://a.provider.internal/?",
    "https://a.provider.internal/#",
    "https://a.provider.internal\\path",
    "https://a.provider.internal/a/../b",
    "https://a.provider.internal/%2e%2e/b",
    "https://a.provider.internal/a//b",
    "https://0177.0.0.1",
    "https://999.1.1.1",
  ]) {
    const { status, body } = await healthOf(
      pair(bad, "https://b.provider.internal"));
    assert.equal(status, 503, bad);
    assert.equal(body.configError, "machines_table_invalid_base_url", bad);
  }
});
