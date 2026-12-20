import sys, tempfile, unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent / "src"))
from keeper import Heartbeat, Keeper, KeeperDecision, heartbeat_is_fresh
from scheduler import FencingArbiter, PendingQueue, RefreshEpoch

class FakeClient:
    """Stateful fake: execute() re-checks live state before writes,
    so resume only lands from suspended, start from down, suspend
    from running.  Unknown machines default to suspended."""
    def __init__(self, states=None):
        self.calls=[]; self.probes=[]
        self.states=dict(states or {})
    def get_state(self,m):
        self.probes.append(m); return self.states.get(m,"suspended")
    def resume(self,m):
        self.calls.append(("resume",m)); self.states[m]="running"
    def suspend(self,m):
        self.calls.append(("suspend",m)); self.states[m]="suspended"
    def start(self,m):
        self.calls.append(("start",m)); self.states[m]="running"

class KeeperTests(unittest.TestCase):
    def test_plan_dedupes_resume(self):
        k=Keeper(FakeClient())
        d=k.plan(api_ok=True,states={"a":"cooldown","b":"suspended"},duty_id="a",
                 next_duty_id="b",minutes_into_shift=170,eff_duty=180,
                 minutes_until_handover=3)
        self.assertEqual([x.action for x in d].count("resume"),1)
    def test_stale_fence_executes_nothing(self):
        arb=FencingArbiter(); t1=arb.issue("old"); arb.issue("new")
        c=FakeClient(); k=Keeper(c,holder_id="old",arbiter=arb,fence_token=t1)
        self.assertEqual(k.execute([KeeperDecision("resume","b","x")],api_ok=True),[])
        self.assertEqual(c.calls,[])
    def test_tick_idempotent_and_persistent(self):
        with tempfile.TemporaryDirectory() as td:
            path=str(Path(td)/"keeper.json"); c=FakeClient()
            k=Keeper(c,state_path=path)
            dec=[KeeperDecision("resume","b","x"),KeeperDecision("resume","b","y")]
            k.execute(dec,api_ok=True,tick_id="t1")
            k.execute(dec,api_ok=True,tick_id="t1")
            self.assertEqual(c.calls,[("resume","b")])
            c2=FakeClient(); k2=Keeper(c2,state_path=path)  # restart
            k2.execute(dec,api_ok=True,tick_id="t1")
            self.assertEqual(c2.calls,[])
    def test_heartbeat_replay_after_restart(self):
        with tempfile.TemporaryDirectory() as td:
            path=str(Path(td)/"keeper.json")
            hb=Heartbeat.new("a",fence_token=2)
            self.assertTrue(Keeper(FakeClient(),state_path=path).observe_heartbeat(hb))
            # same heartbeat replayed to restarted keeper: not fresh
            self.assertFalse(Keeper(FakeClient(),state_path=path).observe_heartbeat(hb))

class PersistenceTests(unittest.TestCase):
    def test_fence_survives_restart(self):
        with tempfile.TemporaryDirectory() as td:
            path=Path(td)/"fence.json"
            a=FencingArbiter(state_path=path); t=a.issue("h1")
            b=FencingArbiter(state_path=path)
            self.assertTrue(b.accept("h1",t))
            self.assertEqual(b.issue("h2"),t+1)
            self.assertFalse(a.accept("h1",t))  # reload sees newer token
            self.assertFalse(b.accept("h2",True))
    def test_epoch_survives_restart_and_prunes(self):
        with tempfile.TemporaryDirectory() as td:
            path=str(Path(td)/"epoch.json")
            e=RefreshEpoch(state_path=path); ep=e.begin_shift("a")
            self.assertTrue(e.mark_ran("a",ep,"job"))
            e2=RefreshEpoch(state_path=path)
            self.assertFalse(e2.mark_ran("a",ep,"job"))
            ep2=e2.begin_shift("b"); self.assertTrue(e2.mark_ran("b",ep2,"job"))
    def test_queue_two_instances_no_lost_update(self):
        with tempfile.TemporaryDirectory() as td:
            path=Path(td)/"pending.json"
            q1=PendingQueue(path); q2=PendingQueue(path)
            q1.enqueue("a",{"v":1}); q2.enqueue("b",{"v":2})
            self.assertEqual({i["target"] for i in q1.pending()},{"a","b"})
    def test_queue_done_pruned_pending_never(self):
        with tempfile.TemporaryDirectory() as td:
            q=PendingQueue(Path(td)/"p.json",keep_done=2)
            for i in range(5):
                item=q.enqueue(f"m{i}",{}); q.mark_done(item["id"])
            q.enqueue("keep",{})
            self.assertEqual(len(q.pending()),1)
            self.assertLessEqual(len(q),3)

    def test_execute_one_failure_does_not_abort_tick(self):
        # A failed wake skips the dependent suspend (never suspend
        # the outgoing machine when the incoming one did not come
        # up) but does not abort probes; a second wake in the same
        # tick is refused outright (single-wake contract).
        class Flaky(FakeClient):
            def resume(self,m):
                if m=="bad": raise RuntimeError("provider down")
                super().resume(m)
        c=Flaky({"a":"running","bad":"suspended","good":"suspended"})
        k=Keeper(c)
        out=k.execute([KeeperDecision("probe","a","p"),
                       KeeperDecision("resume","bad","x"),
                       KeeperDecision("resume","good","y"),
                       KeeperDecision("suspend","a","z")],
                      api_ok=True,tick_id="t9")
        self.assertIn("probe:a:running:p",out)
        self.assertIn("error:resume:bad:x",out)
        self.assertIn("skipped_extra_wake:resume:good:y",out)
        self.assertIn("skipped_suspend_after_wake_failure:a:z",out)
        self.assertEqual(c.calls,[])
        # tick ledger recorded despite the failure: no re-apply on retry
        self.assertEqual(k.execute([KeeperDecision("resume","good","y")],
                                   api_ok=True,tick_id="t9"),[])
    def test_heartbeat_forged_fence_rejected(self):
        k=Keeper(FakeClient())
        hb=Heartbeat.new("a",fence_token=10**12)
        self.assertFalse(k.observe_heartbeat(hb))
        self.assertTrue(k.observe_heartbeat(Heartbeat.new("a",fence_token=5)))

class ExecuteRecoveryTests(unittest.TestCase):
    def test_probe_result_reported_and_start_supported(self):
        c=FakeClient({"a":"running","b":"down"}); k=Keeper(c)
        out=k.execute([KeeperDecision("probe","a","x"),KeeperDecision("start","b","y")],api_ok=True)
        self.assertIn("probe:a:running:x",out); self.assertIn(("start","b"),c.calls)
    def test_crash_intent_recovery_rechecks_state(self):
        with tempfile.TemporaryDirectory() as td:
            path=str(Path(td)/"k.json")
            class Stateful(FakeClient):
                def __init__(self): super().__init__(); self.state="running"
                def get_state(self,m): return self.state
            c=Stateful(); k=Keeper(c,state_path=path)
            # Simulate crash after provider applied resume, before ledger:
            k._pending_intent={"tick_id":"t-crash","seq":1,"actions":[["resume","b","x"]],"at":0}
            k._persist()
            k2=Keeper(c,state_path=path)
            out=k2.execute([KeeperDecision("resume","b","x")],api_ok=True,tick_id="t-crash")
            self.assertEqual(out,["already:resume:b:x"])
            self.assertNotIn(("resume","b"),c.calls)


class Round6KeeperTests(unittest.TestCase):
    def _plan(self, states, duty, nxt, until):
        return Keeper(FakeClient()).plan(
            api_ok=True, states=states, duty_id=duty, next_duty_id=nxt,
            minutes_into_shift=10, eff_duty=105, minutes_until_handover=until)
    def test_plan_never_wakes_two_machines(self):
        # duty down + next suspended: cover only, no duty cold-start
        d=self._plan({"a":"down","b":"suspended","c":"suspended"},"a","b",90)
        wakes=[x for x in d if x.action in ("resume","start")]
        self.assertEqual([(x.action,x.machine_id) for x in wakes],[("resume","b")])
        # duty suspended inside prewarm: prewarm only
        d=self._plan({"a":"suspended","b":"suspended"},"a","b",3)
        wakes=[x for x in d if x.action in ("resume","start")]
        self.assertEqual([(x.action,x.machine_id) for x in wakes],[("resume","b")])
        # duty == next config guard: single cold start
        d=self._plan({"a":"suspended","b":"suspended"},"a","a",90)
        wakes=[x for x in d if x.action in ("resume","start")]
        self.assertEqual([(x.action,x.machine_id) for x in wakes],[("resume","a")])
    def test_cross_process_reload_no_reexecute(self):
        with tempfile.TemporaryDirectory() as td:
            path=str(Path(td)/"k.json"); c=FakeClient()
            k1=Keeper(c,state_path=path); k2=Keeper(c,state_path=path)
            dec=[KeeperDecision("resume","b","x")]
            k1.execute(dec,api_ok=True,tick_id="t1")
            # k2 was constructed before t1 ran; reload must see ledger
            self.assertEqual(k2.execute(dec,api_ok=True,tick_id="t1"),[])
            self.assertEqual(c.calls,[("resume","b")])
            hb=Heartbeat.new("a")
            self.assertTrue(k1.observe_heartbeat(hb))
            self.assertFalse(k2.observe_heartbeat(hb))  # replay via stale instance
    def test_future_fence_heartbeat_rejected_not_poisoning(self):
        arb=FencingArbiter(); tok=arb.issue("h")
        k=Keeper(FakeClient(),arbiter=arb)
        self.assertFalse(k.observe_heartbeat(
            Heartbeat.new("a", arb.max_fence - 1)))
        self.assertTrue(k.observe_heartbeat(Heartbeat.new("a", tok)))
    def test_empty_tick_and_unresolved_intent_and_recovery_failclosed(self):
        k=Keeper(FakeClient())
        with self.assertRaises(ValueError):
            k.execute([],api_ok=True,tick_id="")
        with tempfile.TemporaryDirectory() as td:
            path=str(Path(td)/"k.json")
            class Cooling(FakeClient):
                def get_state(self,m): return "cooldown"
            c=Cooling(); k=Keeper(c,state_path=path)
            k._pending_intent={"tick_id":"t-old","seq":1,
                               "actions":[["resume","b","x"]],"at":0}; k._persist()
            out=k.execute([KeeperDecision("resume","c","y")],api_ok=True,tick_id="t-new")
            self.assertEqual(out,["pending_intent_unresolved:t-old"])
            out=k.execute([KeeperDecision("resume","b","x")],api_ok=True,tick_id="t-old")
            self.assertEqual(out,["skip_recover:resume:b:cooldown:x"])
            self.assertNotIn(("resume","b"),c.calls)
    def test_heartbeat_cross_boot_wall_order_and_bool_seq(self):
        import time as _t
        old=Heartbeat("a","boot-old",0,1.0,_t.time()-100)
        new=Heartbeat("a","boot-new",0,1.0,_t.time())
        self.assertTrue(heartbeat_is_fresh(old,new))
        self.assertFalse(heartbeat_is_fresh(new,old.__class__(
            "a","boot-old",5,2.0,_t.time()-50)))
        bad=Heartbeat("a","boot-new",True,2.0,_t.time())
        self.assertFalse(heartbeat_is_fresh(new,bad))

class AuditFixKeeperTests(unittest.TestCase):
    def _plan(self, states, duty="a", nxt="b", until=90, into=10, **kw):
        return Keeper(FakeClient()).plan(
            api_ok=True, states=states, duty_id=duty, next_duty_id=nxt,
            minutes_into_shift=into, eff_duty=105,
            minutes_until_handover=until, **kw)
    def _wakes(self, d):
        return [(x.action,x.machine_id,x.reason) for x in d
                if x.action in ("resume","start")]

    def test_plan_cover_candidate_when_next_unavailable(self):
        # duty down, next cooldown: wake another suspended machine
        d=self._plan({"a":"down","b":"cooldown","c":"suspended","d":"suspended"},
                     prev_duty_id="d")
        self.assertEqual(self._wakes(d),
                         [("resume","c","duty_unavailable_cover_candidate")])
        # next unknown: fail-closed, no cover wake (it may be serving)
        d=self._plan({"a":"down","b":None,"c":"suspended"})
        self.assertEqual(self._wakes(d),[])
        # explicit candidate order respected
        d=self._plan({"a":"cooldown","b":"down","c":"suspended","d":"suspended"},
                     cover_candidate_ids=["d","c"])
        self.assertEqual(self._wakes(d)[0][1],"d")
        # prewarm window, next unavailable: prewarm the cover
        d=self._plan({"a":"running","b":"cooldown","c":"suspended"},
                     until=3, into=102)
        self.assertEqual(self._wakes(d),
                         [("resume","c","prewarm_cover_candidate")])

    def test_plan_pad_early_handover(self):
        base={"a":"running","b":"suspended","c":"suspended"}
        d=self._plan(base, run_minutes={"a":104}, run_cap_minutes=120)
        self.assertEqual(self._wakes(d),[])  # below cap-pad=105
        d=self._plan(base, run_minutes={"a":105}, run_cap_minutes=120)
        self.assertEqual(self._wakes(d),[("resume","b","pad_early_handover")])
        # next unavailable: PAD wakes cover candidate
        d=self._plan({"a":"running","b":"cooldown","c":"suspended"},
                     run_minutes={"a":110}, run_cap_minutes=120)
        self.assertEqual(self._wakes(d),
                         [("resume","c","pad_early_handover_cover_candidate")])
        # next running at PAD line + cover suspended: wake cover
        d=self._plan({"a":"running","b":"running","c":"suspended"},
                     run_minutes={"a":110,"b":108}, run_cap_minutes=120)
        self.assertEqual(self._wakes(d)[0][1],"c")
        # no run data: no PAD wake (fail-closed for PAD only)
        d=self._plan(base)
        self.assertEqual(self._wakes(d),[])

    def test_plan_fleet_completeness_and_ranges(self):
        states={"a":"running","b":"suspended","c":"suspended"}
        d=self._plan(states, fleet_ids=["a","b","c"])
        self.assertNotEqual(d[0].reason,"invalid_input_fail_closed")
        for kw in (dict(fleet_ids=["a","b","c","d"]),   # missing machine
                   dict(fleet_ids=["a","b"]),           # extra state
                   dict(fleet_ids=["a","a","b"]),       # duplicate
                   dict(cover_candidate_ids=["a"]),     # duty as cover
                   dict(run_minutes={"a":-1},run_cap_minutes=120),
                   dict(run_minutes={"a":10}),          # cap missing
                   dict(pad_minutes=-1)):
            d=self._plan(states, **kw)
            self.assertEqual([(x.action,x.reason) for x in d],
                             [("none","invalid_input_fail_closed")], kw)
        # legacy call without fleet_ids still works; duty missing fails
        d=Keeper(FakeClient()).plan(
            api_ok=True,states={"b":"suspended"},duty_id="a",
            next_duty_id="b",minutes_into_shift=0,eff_duty=105,
            minutes_until_handover=90)
        self.assertEqual(d[0].reason,"invalid_input_fail_closed")
        # bogus state value / negative into / zero eff fail closed
        for states2,kw in (({"a":"bogus","b":"suspended"},{}),
                           ({"a":"running","b":"suspended"},dict(into=-1))):
            d=self._plan(states2, **kw)
            self.assertEqual(d[0].reason,"invalid_input_fail_closed")
        # api_ok must be exactly True
        for bad in (1,"yes",None):
            d=Keeper(FakeClient()).plan(
                api_ok=bad,states=states,duty_id="a",next_duty_id="b",
                minutes_into_shift=0,eff_duty=105,minutes_until_handover=3)
            self.assertEqual(d[0].reason,"api_unknown_fail_closed")

    def test_execute_whitelist_precheck_single_wake(self):
        c=FakeClient({"a":"running","b":"cooldown","c":"suspended"})
        k=Keeper(c)
        out=k.execute([KeeperDecision("destroy","a","x"),
                       KeeperDecision("resume","b","y"),   # cooldown: skip
                       KeeperDecision("resume","c","z")],  # extra wake
                      api_ok=True)
        self.assertIn("invalid:destroy:a:x",out)
        self.assertIn("skip_precheck:resume:b:cooldown:y",out)
        self.assertIn("skipped_extra_wake:resume:c:z",out)
        self.assertEqual(c.calls,[])
        # api_ok truthy-but-not-True executes nothing
        self.assertEqual(k.execute(
            [KeeperDecision("resume","c","z")],api_ok=1),[])
        self.assertEqual(c.calls,[])
        # already at target is a no-op success, suspend may proceed
        c2=FakeClient({"a":"running","b":"running"})
        out=Keeper(c2).execute([KeeperDecision("resume","b","y"),
                                KeeperDecision("suspend","a","z")],
                               api_ok=True)
        self.assertIn("already:resume:b:y",out)
        self.assertIn("suspend:a:z",out)

    def test_recovery_unknown_keeps_intent_retryable(self):
        with tempfile.TemporaryDirectory() as td:
            path=str(Path(td)/"k.json")
            class UnknownThenOk(FakeClient):
                def __init__(self):
                    super().__init__({"b":"suspended"}); self.fail=True
                def get_state(self,m):
                    if self.fail: raise RuntimeError("api flake")
                    return super().get_state(m)
            c=UnknownThenOk(); k=Keeper(c,state_path=path)
            k._pending_intent={"tick_id":"t-crash","seq":1,
                               "actions":[["resume","b","x"]],"at":0}
            k._persist()
            out=k.execute([KeeperDecision("resume","b","x")],
                          api_ok=True,tick_id="t-crash")
            self.assertEqual(out,["recover_unknown:resume:b:x"])
            self.assertEqual(c.calls,[])
            # intent kept, tick not ledgered: retry same tick works
            c.fail=False
            k2=Keeper(c,state_path=path)
            out=k2.execute([KeeperDecision("resume","b","x")],
                           api_ok=True,tick_id="t-crash")
            self.assertEqual(out,["resume:b:x"])
            self.assertEqual(c.calls,[("resume","b")])
            # and now ledgered
            self.assertEqual(k2.execute(
                [KeeperDecision("resume","b","x")],
                api_ok=True,tick_id="t-crash"),[])

    def test_probe_tick_preserves_unresolved_intent(self):
        with tempfile.TemporaryDirectory() as td:
            path=str(Path(td)/"k.json")
            c=FakeClient({"a":"running","b":"suspended"})
            k=Keeper(c,state_path=path)
            k._pending_intent={"tick_id":"t-old","seq":1,
                               "actions":[["resume","b","x"]],"at":0}
            k._persist()
            out=k.execute([KeeperDecision("probe","a","p")],
                          api_ok=True,tick_id="t-probe")
            self.assertEqual(out,["probe:a:running:p"])
            # intent intact on disk for a fresh keeper
            k2=Keeper(c,state_path=path)
            self.assertEqual(k2._pending_intent["tick_id"],"t-old")
            out=k2.execute([KeeperDecision("resume","b","x")],
                           api_ok=True,tick_id="t-old")
            self.assertEqual(out,["resume:b:x"])

    def test_pending_intent_rebuilt_from_schema(self):
        # Unknown pending_intent / top-level keys, deeply nested
        # junk included, are stripped on load and never
        # re-persisted; the intent itself survives intact and
        # still recovers.
        import json as _json
        def deep(n):
            value={"leaf":1}
            for _ in range(n): value={"n":value}
            return value
        with tempfile.TemporaryDirectory() as td:
            path=Path(td)/"k.json"
            path.write_text(_json.dumps({
                "heartbeats":{}, "executed_ticks":{}, "tick_seq":1,
                "pending_intent":{"tick_id":"t-old","seq":1,
                                  "actions":[["resume","b","x"]],
                                  "at":0, "junk":deep(300)},
                "retired_boots":{}, "topjunk":deep(300)}))
            c=FakeClient({"a":"running","b":"suspended"})
            k=Keeper(c,state_path=str(path))
            self.assertEqual(k._pending_intent,
                             {"tick_id":"t-old","seq":1,
                              "actions":[["resume","b","x"]],
                              "at":0.0})
            k._persist()
            data=_json.loads(path.read_text())
            self.assertEqual(set(data), {"heartbeats","executed_ticks",
                                         "tick_seq","pending_intent",
                                         "retired_boots"})
            self.assertNotIn("junk", path.read_text())
            out=k.execute([KeeperDecision("resume","b","x")],
                          api_ok=True,tick_id="t-old")
            self.assertEqual(out,["resume:b:x"])

    def test_heartbeat_jump_caps(self):
        k=Keeper(FakeClient())
        # forged far-future fence on first sight (no arbiter)
        self.assertFalse(k.observe_heartbeat(
            Heartbeat.new("a",fence_token=10**6)))
        self.assertTrue(k.observe_heartbeat(
            Heartbeat.new("a",fence_token=5)))
        # seq jump poisoning rejected
        import time as _t
        prev=k._last_heartbeat["a"]
        forged=Heartbeat("a",prev.boot_id,10**9,
                         prev.monotonic_ts+1,_t.time(),fence_token=5)
        self.assertFalse(k.observe_heartbeat(forged))
        self.assertTrue(k.observe_heartbeat(prev.advance()))

    def test_keeper_state_field_validation(self):
        import json as _json
        with tempfile.TemporaryDirectory() as td:
            path=Path(td)/"k.json"
            Keeper(FakeClient(),state_path=str(path))  # creates file
            good=_json.loads(path.read_text())
            for mutate in (
                lambda d: d.update(executed_ticks={"t":"soon"}),
                lambda d: d.update(executed_ticks={"t":float("nan")}),
                lambda d: d.update(tick_seq=-1),
                lambda d: d.update(retired_boots={"a":"boot1"}),
                lambda d: d.update(pending_intent={
                    "tick_id":"t","seq":1,"at":0,
                    "actions":[["destroy","b","x"]]}),
                lambda d: d.update(heartbeats={"a":{
                    "machine_id":"b","boot_id":"x","seq":0,
                    "monotonic_ts":1,"wall_ts":1}}),
            ):
                import copy; d=copy.deepcopy(good); mutate(d)
                path.write_text(_json.dumps(d))
                with self.assertRaises(ValueError):
                    Keeper(FakeClient(),state_path=str(path))
            # state file disappearing after establishment raises
            path.write_text(_json.dumps(good))
            k=Keeper(FakeClient(),state_path=str(path))
            path.unlink()
            with self.assertRaises(RuntimeError):
                k.execute([KeeperDecision("probe","a","p")],api_ok=True)


class ServingSuspendTests(unittest.TestCase):
    """Regression: serving/cover-aware retire suspend.

    The degraded cycle: PAD woke the incoming machine but serving
    never switched and the outgoing machine was never suspended
    (suspend only anchored at the rotation boundary + prev duty,
    and its guard only recognised a running rotation duty), so
    every shift the old machine hit the run cap and cooled down.
    """
    def _plan(self, states, duty="a", nxt="b", prev="c", until=95,
              since=10, **kw):
        return Keeper(FakeClient()).plan(
            api_ok=True, states=states, duty_id=duty, next_duty_id=nxt,
            prev_duty_id=prev, minutes_into_shift=since, eff_duty=105,
            minutes_until_handover=until, minutes_since_handover=since,
            suspend_after_minutes=5, **kw)
    def _acts(self, d, action):
        return [(x.machine_id, x.reason) for x in d if x.action == action]

    def test_cover_serving_prev_retired_after_drain(self):
        # duty down, cover b serving confirmed, prev c still running:
        # c is retired once the serving switch has drained, even
        # though the rotation duty is not running.
        states = {"a": "down", "b": "running", "c": "running"}
        d = self._plan(states, serving_id="b", serving_confirmed=True,
                       minutes_since_serving_switch=6)
        self.assertEqual(self._acts(d, "suspend"),
                         [("c", "cover_serving_retire_suspend")])
        # Drain not elapsed / serving not confirmed (e.g. handover
        # app-ready gate not passed): never suspend the old machine.
        for kw in (dict(serving_id="b", serving_confirmed=True,
                        minutes_since_serving_switch=2),
                   dict(serving_id="b", serving_confirmed=False,
                        minutes_since_serving_switch=60),
                   dict(serving_id="b", serving_confirmed=True,
                        minutes_since_serving_switch=None)):
            d = self._plan(states, **kw)
            self.assertEqual(self._acts(d, "suspend"), [], kw)
        # Prev IS the serving cover: never suspend serving.
        d = self._plan({"a": "down", "b": "suspended", "c": "running"},
                       serving_id="c", serving_confirmed=True,
                       minutes_since_serving_switch=60)
        self.assertEqual(self._acts(d, "suspend"), [])

    def test_pad_superseded_duty_retired_after_drain(self):
        # PAD early handover already switched serving to next b;
        # the superseded rotation duty a is suspended after drain
        # instead of running into the cap while the boundary is far.
        states = {"a": "running", "b": "running", "c": "suspended"}
        d = self._plan(states, serving_id="b", serving_confirmed=True,
                       minutes_since_serving_switch=6,
                       run_minutes={"a": 110, "b": 10},
                       run_cap_minutes=120)
        self.assertEqual(self._acts(d, "suspend"),
                         [("a", "serving_switch_retire_suspend")])
        self.assertEqual(self._acts(d, "resume"), [])
        d = self._plan(states, serving_id="b", serving_confirmed=True,
                       minutes_since_serving_switch=2,
                       run_minutes={"a": 110, "b": 10},
                       run_cap_minutes=120)
        self.assertEqual(self._acts(d, "suspend"), [])

    def test_superseded_next_at_pad_retired_not_prewarm(self):
        # Cover c serving, duty a down, old serving b is now the
        # next duty at the PAD line: retire it after drain instead
        # of letting it cool down before its shift.  Inside the
        # prewarm window the incoming next duty is protected.
        states = {"a": "down", "b": "running", "c": "running"}
        kw = dict(serving_id="c", serving_confirmed=True,
                  minutes_since_serving_switch=6,
                  run_minutes={"b": 110, "c": 6}, run_cap_minutes=120)
        d = self._plan(states, prev="c", **kw)
        self.assertEqual(self._acts(d, "suspend"),
                         [("b", "serving_switch_retire_suspend")])
        d = self._plan(states, prev="c", until=3, **kw)
        self.assertEqual(self._acts(d, "suspend"), [])
        # Below the PAD line a running next duty is left alone.
        kw["run_minutes"] = {"b": 20, "c": 6}
        d = self._plan(states, prev="c", **kw)
        self.assertEqual(self._acts(d, "suspend"), [])

    def test_prev_serving_not_suspended_no_jitter(self):
        # PAD cover candidate prev c was woken and is now serving;
        # the next tick must not post-handover-suspend it (the old
        # wake/suspend alternation), nor wake anyone else.
        d = self._plan({"a": "running", "b": "down", "c": "running"},
                       serving_id="c", serving_confirmed=True,
                       minutes_since_serving_switch=1,
                       run_minutes={"a": 110, "c": 1},
                       run_cap_minutes=120)
        self.assertEqual(self._acts(d, "suspend"), [])
        self.assertEqual(self._acts(d, "resume"), [])

    def test_recently_suspended_prev_not_cover_candidate(self):
        # Hysteresis: prev c was just suspended; PAD cover wake must
        # not immediately re-wake it while duty a still serves.
        states = {"a": "running", "b": "down", "c": "suspended"}
        kw = dict(serving_id="a", serving_confirmed=True,
                  minutes_since_serving_switch=90,
                  run_minutes={"a": 110}, run_cap_minutes=120)
        d = self._plan(states, recently_suspended_ids=["c"], **kw)
        self.assertEqual(self._acts(d, "resume"), [])
        # Without the hysteresis record it is the PAD cover wake.
        d = self._plan(states, **kw)
        self.assertEqual(self._acts(d, "resume"),
                         [("c", "pad_early_handover_cover_candidate")])
        # Another candidate is preferred over the just-suspended prev.
        d = self._plan({"a": "running", "b": "down", "c": "suspended",
                        "d": "suspended"},
                       cover_candidate_ids=["c", "d"],
                       recently_suspended_ids=["c"], **kw)
        self.assertEqual(self._acts(d, "resume")[0][0], "d")
        # Nobody serving (duty down): recently-suspended prev is a
        # last-resort emergency cover, availability wins.
        d = self._plan({"a": "down", "b": "down", "c": "suspended"},
                       serving_id="a", serving_confirmed=False,
                       recently_suspended_ids=["c"])
        self.assertEqual(self._acts(d, "resume"),
                         [("c", "duty_unavailable_cover_candidate")])

    def test_serving_pad_relief_when_duty_suspended(self):
        # Cover b serving near its cap while rotation duty a is
        # suspended: relief wake (candidate c), not waiting for b
        # to cool down.  With c unavailable, wake the duty itself.
        d = self._plan({"a": "suspended", "b": "running",
                        "c": "suspended"},
                       serving_id="b", serving_confirmed=True,
                       minutes_since_serving_switch=100,
                       run_minutes={"b": 110}, run_cap_minutes=120)
        self.assertEqual(self._acts(d, "resume"),
                         [("c", "serving_pad_early_handover_cover_candidate")])
        d = self._plan({"a": "suspended", "b": "running", "c": "down"},
                       serving_id="b", serving_confirmed=True,
                       minutes_since_serving_switch=100,
                       run_minutes={"b": 110}, run_cap_minutes=120)
        self.assertEqual(self._acts(d, "resume"),
                         [("a", "serving_pad_early_handover")])
        # Serving below the PAD line: no relief wake.
        d = self._plan({"a": "suspended", "b": "running",
                        "c": "suspended"},
                       serving_id="b", serving_confirmed=True,
                       minutes_since_serving_switch=50,
                       run_minutes={"b": 50}, run_cap_minutes=120)
        self.assertEqual(self._acts(d, "resume"), [])

    def test_serving_input_validation_fail_closed(self):
        states = {"a": "running", "b": "suspended", "c": "suspended"}
        for kw in (dict(serving_id="zzz"),
                   dict(serving_id="a", serving_confirmed="yes"),
                   dict(serving_id="a", serving_confirmed=True,
                        minutes_since_serving_switch=-1),
                   dict(recently_suspended_ids=["a", "a"]),
                   dict(recently_suspended_ids="c")):
            d = self._plan(states, **kw)
            self.assertEqual([(x.action, x.reason) for x in d],
                             [("none", "invalid_input_fail_closed")], kw)




class HugeIntAndSeqCapTests(unittest.TestCase):
    """10**400 must Fail-Closed (False / invalid / ValueError),
    never OverflowError; seq counters above 1e9 are corrupt."""

    HUGE = 10 ** 400

    def test_heartbeat_fresh_huge_numbers_fail_closed(self):
        import time as _time
        hb = Heartbeat(machine_id="a", boot_id="boot", seq=1,
                       monotonic_ts=self.HUGE, wall_ts=_time.time(),
                       fence_token=0)
        self.assertFalse(heartbeat_is_fresh(None, hb))
        hb2 = Heartbeat(machine_id="a", boot_id="boot", seq=1,
                        monotonic_ts=1.0, wall_ts=self.HUGE,
                        fence_token=0)
        self.assertFalse(heartbeat_is_fresh(None, hb2))
        hb3 = Heartbeat.new("a")
        self.assertFalse(heartbeat_is_fresh(
            None, hb3, max_age_seconds=self.HUGE))
        self.assertFalse(heartbeat_is_fresh(
            None, hb3, now_wall=self.HUGE))

    def test_keeper_plan_and_prewarm_huge_fail_closed(self):
        with self.assertRaises(ValueError):
            Keeper(FakeClient(), prewarm_minutes=self.HUGE)
        k = Keeper(FakeClient())
        d = k.plan(api_ok=True,
                   states={"a": "running", "b": "suspended"},
                   duty_id="a", next_duty_id="b",
                   minutes_into_shift=self.HUGE, eff_duty=105,
                   minutes_until_handover=10)
        self.assertEqual([(x.action, x.reason) for x in d],
                         [("none", "invalid_input_fail_closed")])

    def _state_file(self, td, **over):
        import json as _json
        data = {"heartbeats": {}, "executed_ticks": {},
                "tick_seq": 0, "pending_intent": None,
                "retired_boots": {}}
        data.update(over)
        path = Path(td) / "keeper.json"
        path.write_text(_json.dumps(data))
        return str(path)

    def test_seq_counters_above_cap_corrupt(self):
        with tempfile.TemporaryDirectory() as td:
            path = self._state_file(td, tick_seq=1_000_000_001)
            with self.assertRaises(ValueError) as cm:
                Keeper(FakeClient(), state_path=path)
            self.assertIn("cap", str(cm.exception))
        with tempfile.TemporaryDirectory() as td:
            path = self._state_file(td, pending_intent={
                "tick_id": "t1", "seq": 1_000_000_001,
                "actions": [], "at": 0})
            with self.assertRaises(ValueError):
                Keeper(FakeClient(), state_path=path)
        with tempfile.TemporaryDirectory() as td:
            import time as _time
            path = self._state_file(td, heartbeats={"a": {
                "machine_id": "a", "boot_id": "boot",
                "seq": 1_000_000_001, "monotonic_ts": 1.0,
                "wall_ts": _time.time(), "fence_token": 0,
                "state": "running"}})
            with self.assertRaises(ValueError):
                Keeper(FakeClient(), state_path=path)
        # Huge heartbeat timestamps in state: corrupt, not crash.
        with tempfile.TemporaryDirectory() as td:
            path = self._state_file(td, heartbeats={"a": {
                "machine_id": "a", "boot_id": "boot", "seq": 1,
                "monotonic_ts": self.HUGE, "wall_ts": 0,
                "fence_token": 0, "state": "running"}})
            with self.assertRaises(ValueError):
                Keeper(FakeClient(), state_path=path)

    def test_tick_seq_at_cap_allocation_refused(self):
        with tempfile.TemporaryDirectory() as td:
            path = self._state_file(td, tick_seq=1_000_000_000)
            c = FakeClient({"b": "suspended"})
            k = Keeper(c, state_path=path)
            with self.assertRaises(ValueError) as cm:
                k.execute([KeeperDecision("resume", "b", "x")],
                          api_ok=True, tick_id="t-cap")
            self.assertIn("cap", str(cm.exception))
            self.assertEqual(c.calls, [])


class HeartbeatFenceCapTests(unittest.TestCase):
    """Persisted heartbeat fence above the cap (arbiter
    max_fence, else 1e9) is corrupt, and Keeper constructor
    parameters are capped the same way."""

    def _state_file(self, td, fence):
        import json as _json, time as _time
        data = {"heartbeats": {"a": {
                    "machine_id": "a", "boot_id": "boot", "seq": 1,
                    "monotonic_ts": 1.0, "wall_ts": _time.time(),
                    "fence_token": fence, "state": "running"}},
                "executed_ticks": {}, "tick_seq": 0,
                "pending_intent": None, "retired_boots": {}}
        path = Path(td) / "keeper.json"
        path.write_text(_json.dumps(data))
        return str(path)

    def test_loaded_heartbeat_fence_above_cap_corrupt(self):
        # No arbiter: cap is 1e9; at cap loads, above is corrupt.
        with tempfile.TemporaryDirectory() as td:
            k = Keeper(FakeClient(),
                       state_path=self._state_file(td, 1_000_000_000))
            self.assertEqual(
                k._last_heartbeat["a"].fence_token, 1_000_000_000)
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ValueError) as cm:
                Keeper(FakeClient(), state_path=self._state_file(
                    td, 1_000_000_001))
            self.assertIn("corrupt", str(cm.exception))
        # With an arbiter: its smaller max_fence is the cap.
        arb = FencingArbiter(max_fence=100)
        with tempfile.TemporaryDirectory() as td:
            Keeper(FakeClient(), arbiter=arb,
                   state_path=self._state_file(td, 100))
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ValueError) as cm:
                Keeper(FakeClient(), arbiter=arb,
                       state_path=self._state_file(td, 101))
            self.assertIn("corrupt", str(cm.exception))

    def test_constructor_params_capped(self):
        arb = FencingArbiter(max_fence=100)
        Keeper(FakeClient(), arbiter=arb, fence_token=100)
        with self.assertRaises(ValueError):
            Keeper(FakeClient(), arbiter=arb, fence_token=101)
        Keeper(FakeClient(), fence_token=1_000_000_000)
        with self.assertRaises(ValueError):
            Keeper(FakeClient(), fence_token=1_000_000_001)
        # An arbiter configured past the fence cap is refused at
        # Keeper construction, however it was built.
        with self.assertRaises(ValueError):
            Keeper(FakeClient(),
                   arbiter=FencingArbiter(max_fence=1_000_000_001))
        # Mutating max_fence afterwards cannot widen observe:
        # a fence above 1e9 is still rejected, not stored.
        arb2 = FencingArbiter(max_fence=100)
        k = Keeper(FakeClient(), arbiter=arb2)
        arb2.max_fence = 10 ** 12
        self.assertFalse(k.observe_heartbeat(
            Heartbeat.new("a", fence_token=1_000_000_001)))
        self.assertNotIn("a", k._last_heartbeat)


if __name__=="__main__": unittest.main()
