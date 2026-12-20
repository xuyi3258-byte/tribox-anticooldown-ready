"""Extreme-condition simulation for N = 2, 3, 4, 5 service machines.

Minute-by-minute model of the platform rules this kit targets:

* a running machine that stays idle for ``idle_pause_minutes`` is
  paused by the platform (its continuous-run clock resets);
* a machine that runs continuously up to its run cap is forced into
  cooldown; after a cooldown the cap steps up the ladder
  120 -> 240 -> 480 minutes ("tier-up on cooldown");
* probing a resting machine wakes it and resets its idle timer
  ("fake sleep") -- the scheduler in this kit never does that, but
  random external wakes and, in the residual scenario, a crawler
  hitting a leaked resting-machine URL do.

Injected faults (both scenarios): random external wakes, one machine
down for 12 hours, and periodic 90-minute platform-API outages during
which the keeper is Fail-Closed (no resume / suspend / handover).

The crawler scenario is reported separately as a *residual* risk: one
resting machine's direct link has leaked and a crawler hits it every
10 minutes, so it can never idle-pause.  No scheduler can prevent
that from outside; the numbers show how much headroom each N has.

Fixed seed: results are reproducible.  Running this file prints the
table and writes sim/RESULTS.md next to it.

Assumptions are stated, not hidden: cooldown lasts 60 minutes;
prewarm is modelled explicitly (the incoming machine is resumed
``PREWARM_MINUTES`` before a planned handover, its run clock
accumulates from the prewarm resume, and it can serve at handover;
a prewarm missed during an API outage means the handover resume
takes ``RESUME_SERVE_DELAY`` minutes to serve, as does any unplanned
cover resume); the outgoing duty is suspended 5 minutes after a
handover (resetting its run clock); nominal shift is 180 minutes
shortened by PAD against the current cap.

Alignment with the shipped keeper (``Keeper.plan``): handover
triggers here are exactly plan's wake triggers -- duty known
down/cooldown/suspended (emergency cover), PAD deadline reached
(duty run >= cap - PAD), rotation shift end (prewarm/late-prewarm),
and the incoming-machine choice mirrors plan: next duty if known
suspended/running, otherwise the first known-suspended cover
candidate in rotation order (previous duty last), otherwise an
already-running machine as entry failover (no wake).  One deliberate
difference: the simulation designates the woken/running machine as
duty immediately, while the turnkey runtime's rotation clock
designates duty by wall-clock slot and relies on plan's cover/PAD
wakes plus the entry layer pointing at the serving machine.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from pathlib import Path

SEEDS = [42, 43, 44, 45, 46]  # fixed seed set: reproducible, less phase noise
DAYS = 30
SHIFT_MINUTES = 180
IDLE_PAUSE_MINUTES = 30
PAD_MINUTES = 15
PREWARM_MINUTES = 5
COOLDOWN_MINUTES = 60
CAP_LADDER = [120, 240, 480]
RESUME_SERVE_DELAY = 3
SUSPEND_AFTER_MINUTES = 5  # post-handover suspend delay
RANDOM_WAKE_P = 0.0002  # per resting machine per minute


@dataclass
class Machine:
    idx: int
    state: str = "suspended"  # running / suspended / cooldown / down
    run_continuous: int = 0
    idle: int = 0
    tier: int = 0
    cooldown_until: int = -1
    down_until: int = -1
    serve_ready_at: int = 0

    @property
    def cap(self) -> int:
        return CAP_LADDER[min(self.tier, len(CAP_LADDER) - 1)]


@dataclass
class Result:
    n: int
    scenario: str
    dual_cooldown_events: int = 0
    all_cooldown_events: int = 0
    unavailable_minutes: int = 0
    pad_triggers: int = 0
    # Explicit per-run length: total_minutes is derived from the
    # ``days`` argument of simulate(), never from a module global
    # frozen at class-definition time (that mismatch once made a
    # "90-day" run simulate 30 days over a 90-day denominator).
    days: int = DAYS
    total_minutes: int = DAYS * 24 * 60
    handovers: int = 0
    prewarm_resumes: int = 0

    @property
    def availability(self) -> float:
        return 100.0 * (1.0 - self.unavailable_minutes / self.total_minutes)


def api_down(t: int, offset: int = 0) -> bool:
    """90-minute API outage every 7 days, starting day 3 at 02:00.

    ``offset`` shifts the phase per seed so results are not an artefact
    of one lucky/unlucky alignment between faults and the shift table.
    """
    start = 3 * 24 * 60 + 120 + offset
    period = 7 * 24 * 60
    return t >= start and (t - start) % period < 90


def pick_next(machines: list[Machine], duty: int,
              prewarm_idx: int = -1) -> int | None:
    """Incoming-duty choice, mirroring ``Keeper.plan`` wake choice.

    Prewarmed running machine first; then the next duty if known
    suspended (plan resumes it) or running (no wake needed); then
    the first known-suspended cover candidate in rotation order
    (previous duty last); then any already-running machine (entry
    failover, no wake).  ``None`` when nobody can take over.
    """
    n = len(machines)
    if 0 <= prewarm_idx < n and prewarm_idx != duty \
            and machines[prewarm_idx].state == "running":
        return prewarm_idx
    nxt = (duty + 1) % n
    if machines[nxt].state == "suspended":
        return nxt
    if machines[nxt].state == "running":
        # Running but already at the PAD line (e.g. crawler-woken):
        # designating it duty means it cools down almost at once.
        # Prefer a known-suspended cover candidate when one exists
        # (Keeper.plan does the same given run_minutes).
        if machines[nxt].run_continuous >= machines[nxt].cap - PAD_MINUTES:
            for k in range(2, n):
                cand = machines[(duty + k) % n]
                if cand.state == "suspended":
                    return cand.idx
        return nxt
    for k in range(2, n):
        cand = machines[(duty + k) % n]
        if cand.state == "suspended":
            return cand.idx
    for k in range(2, n):
        cand = machines[(duty + k) % n]
        if cand.state == "running":
            return cand.idx
    return None


def simulate(n: int, crawler: bool, seed: int = SEEDS[0],
             days: int = DAYS, api_down_fn=None) -> Result:
    """Simulate ``days`` days minute-by-minute (explicit length)."""
    if isinstance(n, bool) or not isinstance(n, int) or n < 2:
        raise ValueError("n must be an integer >= 2")
    if isinstance(days, bool) or not isinstance(days, int) or days < 1:
        raise ValueError("days must be a positive integer")
    rng = random.Random(seed + n * 100)  # same seed both scenarios: comparable
    machines = [Machine(i) for i in range(n)]
    res = Result(n=n, scenario="residual_crawler" if crawler else "extreme",
                 days=days, total_minutes=days * 24 * 60)
    is_api_down = api_down_fn if api_down_fn is not None else api_down

    duty = 0
    machines[duty].state = "running"
    shift_elapsed = 0
    shift_target = min(SHIFT_MINUTES,
                       min(m.cap for m in machines) - PAD_MINUTES)
    if shift_target < SHIFT_MINUTES:
        res.pad_triggers += 1
    prev_cooldown_count = 0
    prev_all_cooldown = False

    down_machine = 0
    phase = (seed - SEEDS[0])
    api_offset = (phase * 53) % 180
    down_start = 10 * 24 * 60 + (phase * 211) % 720
    down_end = down_start + 12 * 60
    crawler_target = 1 % n  # one leaked resting-machine link

    prewarm_idx = -1  # machine resumed ahead of the next handover
    prev_idx = -1  # previous duty, post-handover suspend target
    last_handover_t = -10**9

    for t in range(res.total_minutes):
        api_ok = not is_api_down(t, api_offset)

        # --- fault injection: single machine down -------------------
        if t == down_start:
            m = machines[down_machine]
            m.state = "down"
            m.down_until = down_end
            if prewarm_idx == down_machine:
                prewarm_idx = -1
        for m in machines:
            if m.state == "down" and t >= m.down_until:
                m.state = "suspended"
                m.run_continuous = 0
                m.idle = 0

        # --- external wakes -----------------------------------------
        for m in machines:
            if m.idx == duty:
                continue
            draw = rng.random()
            wake = False
            if crawler and m.idx == crawler_target and t % 10 == 0:
                wake = True
            elif m.state == "suspended" and draw < RANDOM_WAKE_P:
                wake = True
            if wake and m.state in ("suspended", "running"):
                m.state = "running"
                m.idle = 0

        # --- cooldown expiry at minute start (exact 60 minutes) ----
        for m in machines:
            if m.state == "cooldown" and t >= m.cooldown_until:
                m.state = "suspended"
                m.run_continuous = 0
                m.idle = 0
                if prewarm_idx == m.idx:
                    prewarm_idx = -1
                m.tier = min(m.tier + 1, len(CAP_LADDER) - 1)  # tier-up

        # --- post-handover suspend (keeper action, retried) ---------
        # Keeper.plan re-issues this every tick while the previous
        # duty is known running, the current duty is running, and
        # the next prewarm window is not near -- so an external wake
        # of the previous duty does not defeat it permanently, and a
        # suspend missed during an API outage fires when API returns.
        # Once rotation moves on it is a resting machine and is
        # deliberately never touched again.
        if (api_ok and prev_idx != -1 and prev_idx != duty
                and prev_idx != prewarm_idx
                and machines[duty].state == "running"
                and machines[prev_idx].state == "running"
                and t - last_handover_t >= SUSPEND_AFTER_MINUTES
                and shift_target - shift_elapsed > PREWARM_MINUTES):
            m = machines[prev_idx]
            m.state = "suspended"
            m.run_continuous = 0
            m.idle = 0

        # --- prewarm (keeper action, explicit timing) ---------------
        # Inside the prewarm window before a planned handover, resume
        # the incoming machine (next duty, or a cover candidate when
        # the next duty is known unavailable -- Keeper.plan's
        # scheduled_prewarm / prewarm_cover_candidate).  Its run
        # clock accumulates from this resume; the keeper may probe
        # it in this window, so its idle timer does not run.
        duty_m = machines[duty]
        duty_dead = duty_m.state in ("cooldown", "down", "suspended")
        pad_due = (
            duty_m.state == "running"
            and duty_m.run_continuous >= duty_m.cap - PAD_MINUTES
        )
        shift_due = shift_elapsed >= shift_target
        minutes_until_handover = shift_target - shift_elapsed
        # Note: PAD deadline typically falls inside the prewarm
        # window (duty run = prewarm + elapsed); prewarm resume is
        # exactly the wake PAD asks for, so pad_due must not block it.
        if (api_ok and not duty_dead and not shift_due
                and 0 < minutes_until_handover <= PREWARM_MINUTES
                and prewarm_idx == -1):
            cand_idx = pick_next(machines, duty)
            if cand_idx is not None and cand_idx != duty:
                cand = machines[cand_idx]
                if cand.state == "suspended":
                    cand.state = "running"
                    cand.run_continuous = 0
                    cand.idle = 0
                    cand.serve_ready_at = t + minutes_until_handover
                    prewarm_idx = cand_idx
                    res.prewarm_resumes += 1
                elif cand.state == "running":
                    # Already up (external wake): designate it so the
                    # idle-pause model treats it as kept warm.
                    prewarm_idx = cand_idx

        # --- handover logic -----------------------------------------
        # PAD deadline = wake deadline (Keeper.plan pad_early_handover
        # only wakes a suspended incoming machine).  If the incoming
        # machine is already prewarmed/running, rotation handover at
        # shift end stands; the prewarm minutes consume part of the
        # PAD margin (duty run at handover = eff + prewarm).
        pad_candidate = pick_next(machines, duty, prewarm_idx) if pad_due else None
        pad_handover = bool(
            pad_due and pad_candidate is not None and pad_candidate != duty
            and machines[pad_candidate].state == "suspended")
        if api_ok and (duty_dead or pad_handover or shift_due):
            nxt = pick_next(machines, duty, prewarm_idx)
            if nxt is not None and nxt != duty:
                old = duty_m
                duty = nxt
                duty_m = machines[duty]
                res.handovers += 1
                if duty_m.state == "suspended":
                    # Resume at handover: prewarm was missed (API
                    # outage) or this is unplanned cover, so serving
                    # starts after the resume delay -- no free
                    # "planned handover has no gap" assumption.
                    duty_m.state = "running"
                    duty_m.run_continuous = 0
                    duty_m.serve_ready_at = t + RESUME_SERVE_DELAY
                else:
                    # Prewarmed / already running: serves immediately.
                    duty_m.serve_ready_at = t
                duty_m.idle = 0
                prewarm_idx = -1
                prev_idx, last_handover_t = old.idx, t
                shift_elapsed = 0
                # Rotation eff duty from the global lowest cap (phase
                # must not drift per-machine), matching the runtime
                # rotation clock.  A duty that started with a large
                # run clock (external wake) is handled by the PAD
                # wake deadline above, not by shortening the slot.
                shift_target = max(0, min(
                    SHIFT_MINUTES,
                    min(m.cap for m in machines) - PAD_MINUTES,
                ))
                if shift_target < SHIFT_MINUTES:
                    # PAD shortened this shift to beat the run cap.
                    res.pad_triggers += 1
            elif duty_dead and duty_m.state == "suspended":
                # Lone survivor: cooldown/down ended, duty itself is
                # suspended and pick_next found nobody else.  Resume
                # IT (Keeper.plan duty_suspended_cold_start); without
                # this it stays suspended until the down machine
                # returns -- hundreds of phantom minutes.
                duty_m.state = "running"
                duty_m.run_continuous = 0
                duty_m.idle = 0
                duty_m.serve_ready_at = t + RESUME_SERVE_DELAY
                prewarm_idx = -1
                shift_elapsed = 0
                shift_target = max(0, min(
                    SHIFT_MINUTES,
                    min(m.cap for m in machines) - PAD_MINUTES,
                ))
                if shift_target < SHIFT_MINUTES:
                    res.pad_triggers += 1
            elif duty_dead:
                # Nobody available to take over: stay "duty" on paper,
                # service is down until someone leaves cooldown/down.
                pass

        # --- advance clocks -----------------------------------------
        serving = (
            machines[duty].state == "running" and t >= machines[duty].serve_ready_at
        )
        if not serving:
            res.unavailable_minutes += 1

        for m in machines:
            if m.state != "running":
                continue
            m.run_continuous += 1
            # Keeper probes the incoming machine only inside the
            # prewarm window (may_touch); if an API outage delays
            # handover past the planned time, it idle-pauses like
            # any resting machine instead of accumulating to cap
            # alongside the duty machine.
            if m.idx == duty or (m.idx == prewarm_idx
                                 and shift_elapsed < shift_target):
                m.idle = 0
            else:
                m.idle += 1
                if m.idle >= IDLE_PAUSE_MINUTES:
                    m.state = "suspended"
                    m.run_continuous = 0
                    m.idle = 0
                    if prewarm_idx == m.idx:
                        prewarm_idx = -1
                    continue
            if m.run_continuous >= m.cap:
                m.state = "cooldown"
                # Expires at start of minute t+COOLDOWN+1: exactly
                # COOLDOWN unavailable minutes (t+1 .. t+COOLDOWN).
                m.cooldown_until = t + COOLDOWN_MINUTES + 1

        shift_elapsed += 1

        # --- cooldown overlap accounting (edge-triggered) -----------
        cooldown_count = sum(1 for m in machines if m.state == "cooldown")
        if cooldown_count >= 2 and prev_cooldown_count < 2:
            res.dual_cooldown_events += 1
        all_cooldown = cooldown_count == n
        if all_cooldown and not prev_all_cooldown:
            res.all_cooldown_events += 1
        prev_cooldown_count = cooldown_count
        prev_all_cooldown = all_cooldown

    return res


def _interpretation(results: list[Result]) -> list[str]:
    """Interpretation lines generated from the actual results, so
    the prose can never drift from the table above it."""
    lines = ["解读（由上表数字自动生成，如实，不挑好看的说）：", ""]
    extreme = {r.n: r for r in results if r.scenario == "extreme"}
    crawler = {r.n: r for r in results if r.scenario == "residual_crawler"}
    if extreme:
        bad = [n for n, r in sorted(extreme.items())
               if r.dual_cooldown_events or r.all_cooldown_events]
        if not bad:
            lines.append(
                "- 极端场景全档（N="
                + "/".join(str(n) for n in sorted(extreme))
                + "）双冷却/全冷却均为 0：相位错开 + 休息机禁探活 + "
                "PAD 提前交班 + prewarm 显式建模在模型内消除了撞冷却；"
                "剩余不可用主要来自 API 故障期 Fail-Closed 无法交班、"
                "值班机撞上限冷却后等 API 恢复、prewarm 被故障错过时"
                "交班 resume 的服务延迟。")
        else:
            lines.append(
                "- 极端场景出现双/全冷却的档位："
                + "、".join(
                    f"N={n}（双 {extreme[n].dual_cooldown_events} 次 / "
                    f"全 {extreme[n].all_cooldown_events} 次）" for n in bad)
                + "；其余档位为 0。")
        if 2 in extreme and len(extreme) > 1:
            others = [r.availability for n, r in extreme.items() if n != 2]
            lines.append(
                f"- 2 台档可用性 {extreme[2].availability:.3f}%，"
                f"其余档 {min(others):.3f}%–{max(others):.3f}%："
                "单机 down 12 小时期间只剩孤机，孤机每跑满上限就冷却"
                "60 分钟无人接班，这是物理极限不是调度 bug；且 2 台"
                "安全窗最紧（班长 180 分钟、两侧各避让 45 分钟只剩"
                "中间 90 分钟）。")
        pad_max = max(r.pad_triggers for r in extreme.values())
        lines.append(
            f"- PAD 触发最多 {pad_max} 次是预期行为：成功避开冷却就"
            "不会升档，上限停在 120 分钟，班次长期被 PAD 压短。"
            "本工具包不故意触发冷却去换升档——那等于主动制造一次"
            "不可用窗口，是否值得由使用者自己判断。")
    if crawler:
        desc = "；".join(
            f"N={n} 双冷却 {r.dual_cooldown_events} 次 / "
            f"全冷却 {r.all_cooldown_events} 次"
            for n, r in sorted(crawler.items()))
        lines.append(
            f"- 爬虫残余（休息机直链泄露、每 10 分钟被打）下：{desc}。"
            "这是调度器从外部无法阻止的物理残余；机器越多余量越大，"
            "但 4/5 台相对 3 台的可用性差异在本模型里属于故障相位"
            "噪声量级，收益递减、运维面变大，3 台是推荐档。")
    lines.append("")
    return lines


def render(results: list[Result]) -> str:
    days = results[0].days if results else DAYS
    lines = [
        "# 模拟结果 / Simulation results",
        "",
        f"固定种子集 seeds={SEEDS}，每档每种子 {days} 天逐分钟模拟后汇总（可用性按总分钟计）。"
        "上限阶梯 120→240→480 分钟，冷却 60 分钟后升档；"
        "注入随机外部唤醒、单机 down 12 小时、每 7 天一次 90 分钟 API 故障"
        "（期间 keeper Fail-Closed，不做任何 resume/suspend/交班）。"
        f"prewarm 显式建模：交班前 {PREWARM_MINUTES} 分钟 resume 接班机、"
        "其运行钟自 prewarm 起算，prewarm 被故障错过时交班 resume 有 "
        f"{RESUME_SERVE_DELAY} 分钟服务延迟。接班选择与 Keeper.plan 对齐"
        "（next 优先、next 已知不可用时选其他 suspended cover、PAD 到期提前交班）。",
        "",
        "## 极端场景（无爬虫）",
        "",
        "| 机器数 N | 双冷却次数 | 全冷却次数 | 不可用分钟 | 可用性 | PAD 触发 |",
        "|---|---|---|---|---|---|",
    ]
    for r in results:
        if r.scenario != "extreme":
            continue
        lines.append(
            f"| {r.n} | {r.dual_cooldown_events} | {r.all_cooldown_events} | "
            f"{r.unavailable_minutes} | {r.availability:.3f}% | {r.pad_triggers} |"
        )
    lines += [
        "",
        "## 残余场景：休息机直链被爬虫持续打（单独标注）",
        "",
        "一台休息机的直达链接泄露，爬虫每 10 分钟访问一次，它永远无法闲置暂停、"
        "运行钟持续累积。这是调度器从外部无法阻止的物理残余；下表看的是各档还剩多少余量。",
        "",
        "| 机器数 N | 双冷却次数 | 全冷却次数 | 不可用分钟 | 可用性 | PAD 触发 |",
        "|---|---|---|---|---|---|",
    ]
    for r in results:
        if r.scenario != "residual_crawler":
            continue
        lines.append(
            f"| {r.n} | {r.dual_cooldown_events} | {r.all_cooldown_events} | "
            f"{r.unavailable_minutes} | {r.availability:.3f}% | {r.pad_triggers} |"
        )
    lines += [""]
    lines += _interpretation(results)
    lines += [
        "复现：`python3 sim/sim_n.py`（种子固定，输出应与上表一致）。",
        "",
    ]
    return chr(10).join(lines)


def main() -> None:
    results: list[Result] = []
    for crawler in (False, True):
        for n in (2, 3, 4, 5):
            agg = Result(n=n, scenario="residual_crawler" if crawler else "extreme",
                         days=DAYS, total_minutes=0)
            for seed in SEEDS:
                r = simulate(n, crawler=crawler, seed=seed, days=DAYS)
                agg.dual_cooldown_events += r.dual_cooldown_events
                agg.all_cooldown_events += r.all_cooldown_events
                agg.unavailable_minutes += r.unavailable_minutes
                agg.pad_triggers += r.pad_triggers
                agg.handovers += r.handovers
                agg.prewarm_resumes += r.prewarm_resumes
                agg.total_minutes += r.total_minutes
            results.append(agg)
    text = render(results)
    print(text)
    out = Path(__file__).with_name("RESULTS.md")
    out.write_text(text, encoding="utf-8")
    print(f"written: {out}")


if __name__ == "__main__":
    main()
