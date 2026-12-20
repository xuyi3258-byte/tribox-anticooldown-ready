# tribox-anticooldown-ready (turnkey edition)

> **Turnkey edition**: fill in config + keys and run (shadow mode by default). Framework/principles edition: [tribox-anticooldown-kit](https://github.com/xuyi3258-byte/tribox-anticooldown-kit).



[中文](README.md) · English (this file, abridged — the Chinese README is authoritative) · 📖 [User guide (Chinese, plain-language: who it's for / step-by-step / red lines / troubleshooting / FAQ)](docs/使用指引.md) · [Deployment checklist (Chinese)](docs/deployment.md)

Anti-cooldown rotation kit for free-tier hosts: rotate 2–5 machines that
"idle-pause, have a continuous-run cap, and enter forced cooldown past the
cap" so they **never cool down at the same time**.

> **Turnkey, but not zero-config.** `--init` generates the config and
> `.env` template; fill them in, verify read-only with `--check`, run in
> the default shadow mode, and only add `--execute` after shadow
> comparison passes. You still must provide three things: (1) your
> platform API keys (plus machine IDs / account mapping), (2) a resident
> home for the keeper, and (3) how ingress traffic switches to the duty
> machine. All machine IDs/domains here are placeholders; real keys go
> only in `.env`/secrets, never in the repo.

## 5-minute quick start (to shadow mode)

```bash
git clone https://github.com/xuyi3258-byte/tribox-anticooldown-ready.git
cd tribox-anticooldown-ready
# Generate config.json + .env. The two --init commands below are
# alternatives: pick ONE for your platform, run exactly one (not both):
# InstaBox-shaped (default, 3 service machines):
python3 examples/keeper_main.py --init
# Generic platforms (MUST pick the shape at init time):
python3 examples/keeper_main.py --init --platform generic_http
# --machines N sets service machines (2-5, default 3); add --coordinator
# for an extra non-serving coordinator machine, e.g.
#   --init --platform generic_http --machines 2 --coordinator
# Then fill in machine IDs / account mapping in config.json, API keys in
# .env, and edit EACH machine's `machines[].provider` block (type / API
# base+key env names / paths / auth / state mapping). The top-level
# `platform` section is only fleet-wide defaults, overridden per key by
# each machine's `provider` — editing `platform` alone where a machine
# already sets the same key silently does nothing (--check/startup now
# errors or warns loudly when platform.type disagrees with provider.type).
# No scheduler code changes needed for either shape.
python3 examples/keeper_main.py --check   # read-only: config + machine states
python3 examples/keeper_main.py           # default shadow loop (log only)
python3 examples/keeper_main.py --once    # …or a single shadow tick
python3 examples/keeper_main.py --execute # only after shadow passes (1–2 weeks advised)
```

> ⚠️ **The `--once` exit code does not mean the API is healthy**: a
> single shadow tick (or `--execute --once`) still exits **0** even
> when the provider API is fully down, every machine state is
> `null`, and Fail-Closed correctly issues no start/stop commands.
> The exit code only reports process-level errors: 2 for config /
> startup-check failures, 1 for uncaught exceptions (for `--check`:
> config/startup-check failure, including adapter construction,
> exits 2, while an adapter read-only verification failure
> (`check FAILED`) exits 1). So cron / CI / monitoring must **not** judge
> health by exit code alone — parse `api_ok` and `states` from the
> JSON `--once` prints (`api_ok: false` = at least one state is
> `null` / API failure; fully down means every entry in `states`
> is `null`, not the string `"unknown"`) and alert on repeated `api_ok: false`; in resident
> mode, watch heartbeat freshness instead. Note the first output
> line is the mode line (`keeper SHADOW mode; ...`); the JSON block
> follows it.

Run it resident via the Docker, systemd (`keeper.service`/`keeper.timer`),
or cron (`keeper.cron.example`, `flock`-guarded) templates in
`examples/deploy/` — shadow first, then add `--execute` in the same setup.
The external sentinel is optional: its one-click deploy script in
`examples/deploy/` defaults to `probe_only` (no platform credentials,
probes only the duty machine, records `needsWake`). `probe_only`
only records — wire it to an alert on `needsWake`/`heartbeat_stale`
or it is just an unread log. The keeper itself needs separate
liveness monitoring (supervisor auto-restart plus an external
dead-man alert when its heartbeat ages past 2–3 ticks); the sentinel
deliberately probes/wakes nothing once the heartbeat is stale.

"5 minutes" gets you to shadow mode, not to execution. The iron rules
stand: never probe resting machines, Fail-Closed on unknown state, and
shadow-compare before executing.

## Root cause: fake sleep aligns run clocks

The usual simultaneous-cooldown accident is not bad scheduling, it's
**probing**: a health-check script pings the resting machine every
minute, its idle timer keeps resetting, it never pauses, and its
continuous-run clock accumulates in lockstep with the duty machine —
both hit the cap together. Two iron rules follow:

- **Never probe resting machines** — no ping, no public-URL checks, no
  load-balancer health checks against all backends. The ingress layer
  only reads the keeper-pushed current target (+ fence); it never scans
  backends itself.
- **Fail-Closed** — unknown API state means touch nothing: no start, no
  resume, no suspend. A late handover beats a manufactured alignment.

## Mechanisms

- **Duty-start phase offset = one effective shift** per machine, so run clocks never line up.
- **Effective duty** = `min(shift, cap − PAD)`, PAD = Pre-emptive
  Avoidance Deadline (handover buffer, default **15 min**). Cap 120 +
  shift 180 → effective duty 105.
- **`may_touch` gate**: the single probing entry point, Fail-Closed.
- **Monotonic fencing token**: only the current holder may act; stale
  or over-ceiling tokens are rejected. Issue tokens from a strongly
  consistent single-writer store — eventually-consistent KV is a
  distribution cache, not an arbitration lock.
- **Pending deploy queue**: supersedes only the same target's
  **unclaimed or lease-expired** items; a **live-claimed item is
  never superseded** — the newer item queues behind it and becomes
  claimable only after it completes, preserving per-target order.
  Execution is **single-executor**: exactly one process/thread may
  claim-and-execute (producers may enqueue from several processes;
  the flock serialises them). The claim token/lease is a crash/race
  guard, **not a multi-executor licence and not exactly-once** —
  an executor that crashes after its side effect but before
  `mark_done`, or runs past its lease, leaves the item reclaimable,
  so execution must be idempotent and the lease must exceed the
  worst-case execution time (or be renewed via `renew_claim`);
  after lease expiry the item is reclaimed under a new token and
  the old token fails. `pending()` is **inspection only** (it
  excludes live-claimed items by default; `include_claimed=True`
  shows them) — never execute from a `pending()` snapshot;
  execution goes through `claim()`. The queue never truncates;
  writes are atomic. Each payload is capped: depth ≤ 64
  (`PENDING_QUEUE_MAX_PAYLOAD_DEPTH`) and expanded size ≤ 100_000
  (`PENDING_QUEUE_MAX_PAYLOAD_EXPANDED_SIZE`; shared
  sub-objects/strings/big integers count at every occurrence —
  strings by length, big integers by decimal digits, keys
  included) and one integer ≤ 4300 digits
  (`PENDING_QUEUE_MAX_PAYLOAD_INT_DIGITS`, sign excluded;
  over-cap integers are refused by the audit, never silently
  rewritten, and `enqueue` errors explicitly; an on-disk
  `claim_expires_at` over the digit cap instead counts as
  already expired — normalised to `0.0`, token retained,
  other items kept — rather than isolating the whole queue.
  The cap is a fixed queue rule, not this process's int limit:
  with the limit lowered, e.g. `PYTHONINTMAXSTRDIGITS=640`,
  integers up to the cap still parse/encode exactly, in
  chunks, without raising the process limit — but chunking
  covers only the queue's own parse/encode: caller code in
  a 640-limit process that itself runs `repr()`/`str()`/
  `json.dumps()`/log formatting over a payload holding a
  >640-digit integer still trips the process limit and
  raises `ValueError`, so truncate/redact big integers
  before printing e.g. a `pending()` snapshot, or store
  them as strings; `;params` likewise does not hide a dot
  segment in a base URL — each segment is split on
  `%2f`/`%5c` first, then each piece's own params are
  stripped and `%2e` normalised, so `/a/..;x`,
  `/a/..%3bx`, `/a%2f..` and `/a;b%2f..` (params before
  the encoded separator do not shield the dot piece
  after it) are refused in every position by
  `load_config`, the sentinel, and both entry forms,
  while a dot inside its own piece's params
  (`/a;..%2fb`) stays legal);
  cycles, non-JSON types and lone surrogates are also
  refused. `enqueue` refuses an over-cap payload before touching
  the queue file; a queue file already holding one is isolated
  whole and restarted empty on load/reload — clean over-cap
  payloads up before upgrading.
- **External sentinel** (optional): probes only the duty machine, wakes
  at most one machine after sustained loss of contact, defaults to
  credential-free `probe_only` mode (alert wiring required, see above).
  The sentinel heartbeat is sent automatically by the keeper's
  built-in runtime — no deployer-written glue: with
  `sentinel.enabled=true`, a real https `sentinel.base_url` and
  the secret named by `sentinel.token_env` configured, every
  `--execute` tick POSTs `/heartbeat` with `dutyId` set to the
  actual serving machine (cover included, not a down rotation
  duty); shadow mode sends no heartbeat.
- **Visitor entry included**: `examples/entry_proxy.py` is a
  runnable entry that reverse-proxies only to the keeper-pushed
  serving target, plus nginx/Caddy/Cloudflare Worker config
  generation — but you still deploy it yourself (fixed
  domain/DNS/TLS, where the entry runs, the allowlist and the
  target channel); this kit does not host the entry for you.
  Serving, `--check-target` and `--init` all refuse an empty
  allowlist (only the explicit `--dev-allow-empty-allowlist`
  local-dev switch trusts a payload `base_url`, loudly);
  `--host ::` binds dual-stack IPv6 (health server too, and
  the generated nginx template listens on both stacks);
  generated files are fully preflighted, staged and committed
  atomically, never through a symlink.  Unknown main-config
  keys are a startup error at every level (`_`-prefixed
  annotations allowed), and cross-cloud state reads are
  bounded-parallel (`min(8, N)`, order-preserving, a shared
  client object serialised).
  The entry itself is bounded (connection slots + a health
  reserve, total request-head deadline/size cap, body and
  response slow-read total deadline + minimum rate (SSE
  exempt), Worker uploads under the same budget + size cap,
  `Expect: 100-continue` answered manually only after
  framing/size validation — health short-circuits before
  any body read, never a 100 — one upstream
  connect+head+first-chunk total budget, Worker fetch-head
  (upload-progress aware) / KV/Cache read+write deadlines
  with late-write ordering and every background write chain
  tail registered with `ctx.waitUntil` (30-second shared
  residual), asynchronous target refresh so visitors/health
  never wait on the floor fsync, lingering-close drains
  (buffered bytes never offset the kernel cap; always-close
  replies judged by MSG_PEEK), 64 KiB bounded
  target/floor/config reads);
  `X-Forwarded-Proto` defaults to `http` and is `https` only
  via explicit `--forwarded-proto https` behind a TLS
  terminator. See `docs/访客访问层.md` (Chinese).
- **Liveness vs readiness** (`examples/health_server.py`): `/healthz`
  (legacy `/health`, what the sentinel probes) proves only that the
  process answers; `/readyz` checks process/DB/dependencies/version
  (configurable callbacks or env files) and gates cutover. Probe only
  the current duty machine, plus the one keeper-named candidate
  during its prewarm window. A shared-dependency outage makes every
  machine unready — waking a resting machine cannot fix it.
- **Data layer is a precondition, not an option**: cross-cloud
  "seamless" handover only holds for stateless/shared-state apps —
  independent DB, object storage for uploads, shared/stateless
  sessions. Per-machine local SQLite diverges at handover and must
  not be multi-writer synced; migrations must be forward-compatible
  (expand-contract) while old/new code coexists. See the Chinese
  README's data-layer section.
- **Feasibility formulas** (resting window > idle threshold + prewarm +
  margin; cooldown coverable by the others; PAD absorbs scheduler
  jitter) — checkable in code via `scheduler.rotation_feasibility`.
- **Cold recovery** after a long API outage: freeze one tick, reconcile
  against platform state, rebuild phases from reality, bump the fence,
  then resume rotation. Never replay the pre-outage timetable blindly.

## Self-checks and deployment

```bash
python3 -m unittest discover -s tests -v
node --test tests/sentinel.test.mjs
python3 sim/sim_n.py        # 30-day extreme/residual simulation, N=2..5
python3 sim/extreme.py      # 90-day run / keeper outage / e2e fault injection
```

Verify read-only (`--check`) against the real API, shadow-run 1–2 weeks
against the quantified acceptance table in the Chinese README, and only
then enable `--execute`. Deployment checklist:
[docs/deployment.md](docs/deployment.md) (Chinese). Security model:
[SECURITY.md](SECURITY.md). Changes: [CHANGELOG.md](CHANGELOG.md).

Simulation results (author's fault model, fixed seeds — conclusions
only within these simulated scenarios, not an SLA or a real-platform
measurement;
see `sim/RESULTS.md` and `sim/EXTREME_RESULTS.md`):

- 30-day extreme scenario: zero dual/all-cooldown at every N;
  unavailable minutes / availability N=2: 857 / 99.603%,
  N=3: 304 / 99.859%, N=4: 252 / 99.883%, N=5: 322 / 99.851%.
  Crawler-on-resting-link residual: N=2 has 1 dual + 1 all-cooldown
  (780 min, 99.639%); N=3/4/5 stay at zero (245/641/343 min) — the
  N=4-vs-N=3 gap is fault-phase noise, not a reason to add machines.
- 90-day run: zero dual/all-cooldown, availability 99.851%–99.926%.
- Keeper down 24 h (plus periodic API faults): 96.610%–96.725% —
  the physical cost of nobody handing over.
- End-to-end fault injection (14 days): 99.995% availability
  (1 unavailable minute; counted by the serving machine —
  entry target, cover included), zero dual-cooldown minutes,
  zero cooldown machine-minutes, 191 suspends, never more than
  one wake per tick. This run previously exposed a degraded
  cycle (5760 cooldown machine-minutes, only 104 suspends, the
  outgoing machine cooling down at its cap); after the
  serving-aware retire suspend (superseded machine actively
  suspended once the new serving machine is confirmed running
  — app-ready too in handover mode — entry has switched and
  drained; serving machine never suspended; just-suspended
  machines not immediately re-woken as cover), cooldown
  machine-minutes dropped to 0. Honest caveat in the same run:
  rotation duty not running for 9858 minutes and
  serving≠duty for 9872 minutes — after the faults the serving
  phase is offset from the rotation table and a cover/early
  -handover machine actually serves while the duty slot often
  points at a retired machine. That is not unavailability, but
  the rotation table alone is no longer the serving order. Do
  not quote the availability figure alone.

Physical limits no scheduler removes: a lone surviving machine
cools down at its cap with nobody to hand to (why N=2 lags); a
shared DB/dependency outage makes every machine unready; local
state (disk/SQLite/in-memory sessions) is lost or forks at
handover; a leaked resting-machine link kept hot by crawlers
aligns run clocks from outside. N=3 is the recommended tier;
N=2 works with the thinnest margin.

## License

MIT, see [LICENSE](LICENSE).
