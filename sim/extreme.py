"""Extreme simulation suite for the turnkey edition.

Runs, with fixed seeds (reproducible):
1. 90-day long run, N=2/3/4/5, extreme scenario (``days`` is passed
   explicitly to ``sim_n.simulate`` -- the simulated length and the
   availability denominator are the same number by construction).
2. Keeper-down 24h (modelled as a 24h API/keeper outage window in
   addition to the periodic 90-min outages): Fail-Closed throughout.
3. Turnkey entry end-to-end fault injection: KeeperRunner driving a
   fake platform minute-by-minute for 14 days with API outage,
   a machine down 12h, and keeper restart.  The fake platform models
   idle-pause (a running machine that is not serving pauses after
   30 idle minutes, resetting its run clock) and does not reset a
   running machine's run clock on a redundant resume.  Availability
   and the traffic/idle exemption follow the runtime's *serving*
   machine (the entry target, which may be a cover while the
   rotation duty is down/cooldown), not the rotation duty and not
   "any machine running".  Rotation-duty-not-running minutes,
   cover minutes and cooldown machine-minutes are reported
   alongside, so a high serving availability cannot hide a
   degraded cycle in which the outgoing machine cools down
   instead of being suspended.  Asserts: never two wakes in one
   tick, state reads only target duty/serving or a machine the
   plan explicitly wakes/suspends, suspends never target the
   serving machine (a superseded rotation duty may be retired
   only while a cover is serving instead).

Writes sim/EXTREME_RESULTS.md.  Numbers are model results, not SLA.
"""
from __future__ import annotations

import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import sim_n  # noqa: E402


def aggregate(n, crawler, days, seeds=sim_n.SEEDS, api_down_fn=None):
    """Aggregate ``len(seeds)`` runs of exactly ``days`` days each."""
    agg = sim_n.Result(n=n, scenario="x", days=days, total_minutes=0)
    for seed in seeds:
        r = sim_n.simulate(n, crawler=crawler, seed=seed, days=days,
                           api_down_fn=api_down_fn)
        assert r.total_minutes == days * 24 * 60, (r.total_minutes, days)
        agg.dual_cooldown_events += r.dual_cooldown_events
        agg.all_cooldown_events += r.all_cooldown_events
        agg.unavailable_minutes += r.unavailable_minutes
        agg.pad_triggers += r.pad_triggers
        agg.handovers += r.handovers
        agg.prewarm_resumes += r.prewarm_resumes
        agg.total_minutes += r.total_minutes
    return agg


def keeper_down_24h(n):
    """24h keeper outage on day 5 layered over periodic API outages."""
    def api_down(t, offset=0):
        return sim_n.api_down(t, offset) or (5 * 24 * 60 <= t < 6 * 24 * 60)

    return aggregate(n, False, 30, api_down_fn=api_down)


def e2e_fault_injection(days=14):
    from runtime import KeeperRunner
    cfg = {
        "machines": [{"id": f"machine-{c}", "role": "service",
                      "account": c.upper(),
                      "base_url": f"https://{c}.example.org"}
                     for c in "abc"],
        "shift_minutes": 180, "run_cap_minutes": 120,
        "idle_pause_minutes": 30, "cooldown_minutes": 60,
        "prewarm_minutes": 5,
        "pad_skip": {"pad_minutes": 15, "guard_minutes": 45},
        "rotation": {"anchor_epoch": 0},
        "keeper": {"fail_closed": True, "suspend_after_minutes": 5},
        "sentinel": {"enabled": False}, "entry": {},
    }
    idle_pause = cfg["idle_pause_minutes"]
    run_cap = cfg["run_cap_minutes"]

    class Fake:
        """Fake platform with idle-pause and honest run clocks.

        * resume/start of an already-running machine does NOT reset
          its continuous-run clock;
        * a running non-duty machine idle-pauses after
          ``idle_pause`` minutes (state suspended, run clock reset);
        * suspend resets the run clock; cooldown expiry resets it;
        * the serving machine (entry target, possibly a cover) is
          kept busy by traffic, so its idle timer never runs; a
          running non-serving machine idle-pauses.
        """

        def __init__(self):
            self.states = {m["id"]: "suspended" for m in cfg["machines"]}
            self.run_min = {m["id"]: 0 for m in cfg["machines"]}
            self.idle_min = {m["id"]: 0 for m in cfg["machines"]}
            self.cooldown_until = {}
            self.down_until = {}
            self.api_fail = False
            self.serving_id = None
            self.wakes_per_tick = []
            self.probe_targets = []    # (tick, machine) via get_state
            self.suspend_targets = []  # (tick, machine)
            self._tick_wakes = 0
            self._tick = -1

        def get_all_states(self):
            if self.api_fail:
                return {m: "unknown" for m in self.states}
            return dict(self.states)

        def get_state(self, mid):
            # Keeper.execute probes / write pre-checks land here.
            self.probe_targets.append((self._tick, mid))
            if self.api_fail:
                raise RuntimeError("api down")
            return self.states[mid]

        def resume(self, mid):
            self._tick_wakes += 1
            if self.states[mid] != "running":
                self.states[mid] = "running"
                self.run_min[mid] = 0
                self.idle_min[mid] = 0
            # Already running: run clock keeps accumulating.

        def start(self, mid):
            self.resume(mid)

        def suspend(self, mid):
            self.suspend_targets.append((self._tick, mid))
            self.states[mid] = "suspended"
            self.run_min[mid] = 0
            self.idle_min[mid] = 0

        def advance(self, t):
            for mid, st in list(self.states.items()):
                if t < self.down_until.get(mid, -1):
                    self.states[mid] = "down"
                elif t < self.cooldown_until.get(mid, -1):
                    self.states[mid] = "cooldown"
                elif st in ("down", "cooldown"):
                    self.states[mid] = "suspended"
                    self.run_min[mid] = 0
                    self.idle_min[mid] = 0
                elif st == "running":
                    self.run_min[mid] += 1
                    if self.run_min[mid] >= run_cap:
                        self.states[mid] = "cooldown"
                        self.cooldown_until[mid] = t + 60
                        self.run_min[mid] = 0
                        self.idle_min[mid] = 0
                    elif mid == self.serving_id:
                        self.idle_min[mid] = 0
                    else:
                        self.idle_min[mid] += 1
                        if self.idle_min[mid] >= idle_pause:
                            self.states[mid] = "suspended"
                            self.run_min[mid] = 0
                            self.idle_min[mid] = 0

    fake = Fake()
    unavailable = dual_cooldown_minutes = 0
    duty_unavailable = cover_minutes = cooldown_machine_minutes = 0
    duty_by_tick = {}
    serving_by_tick = {}
    allowed_reads_by_tick = {}
    with tempfile.TemporaryDirectory() as td:
        runner = KeeperRunner(cfg, fake, state_dir=td, execute=True,
                              holder_id="keeper-sim",
                              clock=lambda: 0.0)
        for t in range(days * 24 * 60):
            fake._tick = t
            fake.api_fail = (3 * 24 * 60 <= t < 3 * 24 * 60 + 90)  # API 90m
            if t == 7 * 24 * 60:  # machine-a down 12h
                fake.down_until["machine-a"] = t + 12 * 60
            if t == 10 * 24 * 60:  # keeper restart (new process, same state)
                runner = KeeperRunner(cfg, fake, state_dir=td, execute=True,
                                      holder_id="keeper-sim",
                                      clock=lambda: 0.0)
            fake._tick_wakes = 0
            result = runner.tick(now=t * 60.0)
            serving = result.get("serving") or result["duty"]
            duty_by_tick[t] = result["duty"]
            serving_by_tick[t] = serving
            allowed = {result["duty"], serving}
            for entry in result["plan"]:
                action, machine, _reason = entry.split(":", 2)
                if action == "probe":
                    assert machine == result["duty"], entry
                if action in ("probe", "resume", "start", "suspend"):
                    allowed.add(machine)
            allowed_reads_by_tick[t] = allowed
            fake.serving_id = serving
            fake.wakes_per_tick.append(fake._tick_wakes)
            fake.advance(t)
            # Availability by serving machine (the entry target,
            # cover included), not by rotation duty and not by
            # "any running": a resting machine being up does not
            # serve traffic, and a cover that is serving does.
            if fake.states[serving] != "running":
                unavailable += 1
            if fake.states[result["duty"]] != "running":
                duty_unavailable += 1
            if serving != result["duty"]:
                cover_minutes += 1
            cooldown_machine_minutes += sum(
                s == "cooldown" for s in fake.states.values())
            if sum(s == "cooldown" for s in fake.states.values()) >= 2:
                dual_cooldown_minutes += 1
    # Every execute() state read targeted the duty machine or a
    # machine this tick's plan explicitly wakes/suspends -- never a
    # resting machine (fake-sleep probe).
    assert all(mid in allowed_reads_by_tick[t]
               for t, mid in fake.probe_targets), \
        "state read targeted a resting machine"
    # Suspend never targets the serving machine; targeting the
    # rotation duty is the retire suspend of a superseded duty,
    # allowed only while a cover is actually serving instead.
    assert all(serving_by_tick[t] != mid
               and (duty_by_tick[t] != mid
                    or serving_by_tick[t] != duty_by_tick[t])
               for t, mid in fake.suspend_targets), \
        "suspend targeted the serving machine"
    return {
        "days": days, "unavailable_minutes": unavailable,
        "dual_cooldown_minutes": dual_cooldown_minutes,
        "max_wakes_one_tick": max(fake.wakes_per_tick),
        "availability": 100.0 * (1 - unavailable / (days * 24 * 60)),
        "probe_calls": len(fake.probe_targets),
        "suspend_calls": len(fake.suspend_targets),
        "duty_unavailable_minutes": duty_unavailable,
        "cover_minutes": cover_minutes,
        "cooldown_machine_minutes": cooldown_machine_minutes,
    }


def main():
    lines = ["# 极端模拟全套 / Extreme simulation suite", "",
             "固定种子集 5 个种子汇总、逐分钟模型；不可用分钟为 5 种子合计，"
             "可用性按总分钟计（模拟天数显式传参，分母与实际模拟长度一致）。"
             "是模型结果不是 SLA。复现："
             "`python3 sim/extreme.py`。", ""]
    sections = []
    for title, fn, days in [
        ("90 天长跑（极端场景，N=2/3/4/5）",
         lambda n: aggregate(n, False, 90), 90),
        ("keeper 宕机 24 小时（第 5 天，叠加周期 API 故障，30 天）",
         keeper_down_24h, 30),
    ]:
        rows = [(n, fn(n)) for n in (2, 3, 4, 5)]
        sections.append((title, days, rows))
        lines += [f"## {title}", "",
                  "| N | 双冷却 | 全冷却 | 不可用分钟 | 可用性 |",
                  "|---|---|---|---|---|"]
        for n, r in rows:
            assert r.total_minutes == days * 24 * 60 * len(sim_n.SEEDS)
            lines.append(f"| {n} | {r.dual_cooldown_events} | "
                         f"{r.all_cooldown_events} | "
                         f"{r.unavailable_minutes} | "
                         f"{r.availability:.3f}% |")
            print(title, n, r.dual_cooldown_events,
                  r.all_cooldown_events, r.unavailable_minutes,
                  f"{r.availability:.3f}%")
        lines.append("")
    # Interpretation generated from the numbers above.
    lines += ["解读（由上表数字自动生成）：", ""]
    for title, days, rows in sections:
        bad = [(n, r) for n, r in rows
               if r.dual_cooldown_events or r.all_cooldown_events]
        avail = "、".join(f"N={n} {r.availability:.3f}%" for n, r in rows)
        if bad:
            desc = "；".join(
                f"N={n} 双冷却 {r.dual_cooldown_events} 次 / "
                f"全冷却 {r.all_cooldown_events} 次" for n, r in bad)
            lines.append(f"- {title}：出现双/全冷却的档位 {desc}；"
                         f"可用性 {avail}。")
        else:
            lines.append(f"- {title}：全档双冷却/全冷却均为 0；"
                         f"可用性 {avail}。")
    lines.append("")
    e2e = e2e_fault_injection()
    lines += ["## 开箱入口端到端故障注入（KeeperRunner + 假平台，14 天）", "",
              "注入：API 故障 90 分钟、单机 down 12 小时、第 10 天 keeper "
              "重启（同状态目录）。假平台建模闲置暂停（非 serving 运行机 30 分钟"
              "闲置后暂停并重置运行钟）、重复 resume 不重置运行钟；可用性与流量"
              "闲置豁免按 runtime 的 serving 机（入口目标，含 cover）是否 running 计，"
              "不按轮班 duty、也不按「任一机器 running」计。轮班 duty 非 running "
              "分钟、cover 分钟与冷却机·分钟另行列出，避免 serving 可用性掩盖"
              "「旧机未被 suspend、靠冷却下班」的降级循环。", "",
              f"- 不可用分钟：{e2e['unavailable_minutes']}"
              f"（可用性 {e2e['availability']:.3f}%）",
              f"- 双冷却分钟：{e2e['dual_cooldown_minutes']}"
              + ("（假平台上限固定 120 且无升档，如实记录）"
                 if e2e["dual_cooldown_minutes"] else "（无双冷却）"),
              f"- 单 tick 最大唤醒数：{e2e['max_wakes_one_tick']}"
              "（断言 ≤1，永不双唤醒）",
              f"- execute 状态读取（probe/写前复检）{e2e['probe_calls']} 次、"
              f"suspend {e2e['suspend_calls']} 次"
              "（断言 suspend 从不指向当 tick 的 serving 机；指向轮班 duty 时必是 cover 已接管后的被取代旧机）",
              f"- 轮班 duty 非 running {e2e['duty_unavailable_minutes']} 分钟、"
              f"serving≠duty（cover/提前交班）{e2e['cover_minutes']} 分钟、"
              f"冷却机·分钟 {e2e['cooldown_machine_minutes']}"
              "（单机冷却也计；此数高说明故障后旧机多靠撞上限冷却下班、"
              "而非交班后主动 suspend，serving 可用性不掩盖这一降级；"
              "此数低则说明旧机以主动 suspend 下班为主）", ""]
    print("e2e", e2e)
    assert e2e["max_wakes_one_tick"] <= 1
    out = Path(__file__).with_name("EXTREME_RESULTS.md")
    out.write_text(chr(10).join(lines), encoding="utf-8")
    print("written:", out)


if __name__ == "__main__":
    main()
