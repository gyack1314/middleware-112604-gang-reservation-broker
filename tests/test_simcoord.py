"""simcoord 规则测试：每条对应需求中的一条硬性协调规则。"""

import json
import tempfile
import unittest
from pathlib import Path

from simcoord import Coordinator, JobState, PostState
from simcoord.runner import replay_file, summarize_receipts
from simcoord.scenarios import build_demo
from simcoord.synthetic import Simulation, SyntheticAgent


def agent_record(agent_id, role, **kw):
    record = {
        "id": agent_id, "site": "lab", "roles": [role],
        "formats": ["v"], "slots": 1,
    }
    record.update(kw)
    return record


def job_record(job_id, roles, **kw):
    record = {
        "id": job_id, "roles": roles, "format": "v",
        "priority": 2, "latest": 100, "site": "lab", "can_pause": True,
    }
    record.update(kw)
    return record


class ReservationTests(unittest.TestCase):
    def setUp(self):
        self.co = Coordinator(live=False)
        self.co.handle(0, "agent", agent_record("A", "ref"))
        self.co.handle(0, "agent", agent_record("B", "test"))

    def test_launch_requires_one_common_confirmed_reservation(self):
        self.co.handle(1, "job", job_record("j", ["ref", "test"]))
        self.co.handle(2, "offer",
                       {"job": "j", "agent": "A", "role": "ref", "until": 20})
        blocked = self.co.handle(3, "launch", {"job": "j"})
        self.assertFalse(blocked.ok)
        self.co.handle(4, "offer",
                       {"job": "j", "agent": "B", "role": "test", "until": 20})
        ok = self.co.handle(5, "launch", {"job": "j"})
        self.assertTrue(ok.ok)
        self.assertEqual(self.co._job("j").state, JobState.LAUNCHED)

    def test_window_expiry_withdraws_only_unstarted_hold(self):
        self.co.handle(1, "job", job_record("j", ["ref", "test"]))
        self.co.handle(2, "offer",
                       {"job": "j", "agent": "A", "role": "ref", "until": 8})
        self.co.handle(2, "offer",
                       {"job": "j", "agent": "B", "role": "test", "until": 8})
        self.co.handle(3, "launch", {"job": "j"})
        self.co.handle(3, "launched", {"job": "j", "agent": "A"})
        # B 始终没回报启动；窗口到期
        self.co.handle(9, "inspect", {"job": "j"})
        post_b = self.co._job("j").posts["test"]
        post_a = self.co._job("j").posts["ref"]
        self.assertEqual(post_b.state, PostState.WAITING)
        self.assertIsNone(post_b.agent_id)
        # 已启动端点仍属于原作业，取消剩余角色不能释放它
        self.assertEqual(post_a.state, PostState.LAUNCHED)
        self.assertEqual(post_a.agent_id, "A")

    def test_single_post_job_keeps_running(self):
        self.co.handle(0, "agent", agent_record("S", "single"))
        self.co.handle(1, "job", job_record("pair", ["ref", "test"]))
        self.co.handle(2, "offer",
                       {"job": "pair", "agent": "A", "role": "ref",
                        "until": 8})
        self.co.handle(3, "job", job_record("solo", ["single"], priority=3))
        self.co.handle(4, "offer",
                       {"job": "solo", "agent": "S", "role": "single",
                        "until": 30})
        self.assertTrue(self.co.handle(5, "launch", {"job": "solo"}).ok)
        self.co.handle(6, "launched", {"job": "solo", "agent": "S"})
        self.assertEqual(self.co._job("solo").state, JobState.LAUNCHED)


class FairnessTests(unittest.TestCase):
    def test_single_job_cannot_take_last_slot_needed_by_group(self):
        co = Coordinator(live=False)
        co.handle(0, "agent",
                  agent_record("A", "ref"))
        co.handle(0, "agent", agent_record("B", "test"))
        # A 同时能顶 single，制造“最后空位”竞争
        co.handle(0, "agent", {
            "id": "A", "site": "lab", "roles": ["ref", "single"],
            "formats": ["v"], "slots": 1,
        })
        co.handle(1, "job", job_record("pair", ["ref", "test"]))
        co.handle(2, "job", job_record("solo", ["single"], priority=9))
        rejected = co.handle(
            3, "offer",
            {"job": "solo", "agent": "A", "role": "single", "until": 20},
        )
        self.assertFalse(rejected.ok)
        self.assertIn("pair", rejected.message)
        # 成组作业仍可拿到两个岗位
        self.assertTrue(co.handle(
            4, "offer",
            {"job": "pair", "agent": "A", "role": "ref", "until": 20}).ok)
        self.assertTrue(co.handle(
            4, "offer",
            {"job": "pair", "agent": "B", "role": "test", "until": 20}).ok)

    def test_aging_promotes_long_waiting_group_job(self):
        co = Coordinator(live=False, aging_step=5)
        co.handle(0, "agent", {
            "id": "A", "site": "lab", "roles": ["ref", "single"],
            "formats": ["v"], "slots": 1,
        })
        co.handle(0, "agent", agent_record("B", "test"))
        co.handle(1, "job", job_record("pair", ["ref", "test"], priority=1))
        co.handle(2, "job", job_record("solo", ["single"], priority=4))
        # 等待 20s 后，pair 的有效优先级反超 solo，仍受保护
        rejected = co.handle(
            20, "offer",
            {"job": "solo", "agent": "A", "role": "single", "until": 40},
        )
        self.assertFalse(rejected.ok)

    def test_infeasible_older_job_does_not_block_forever(self):
        co = Coordinator(live=False)
        co.handle(0, "agent", agent_record("S", "single"))
        # 成组作业所需 test 代理根本不存在，本就不可行
        co.handle(0, "agent", agent_record("A", "ref"))
        co.handle(1, "job", job_record("pair", ["ref", "test"]))
        co.handle(2, "job", job_record("solo", ["single"], priority=1))
        ok = co.handle(
            3, "offer",
            {"job": "solo", "agent": "S", "role": "single", "until": 20},
        )
        self.assertTrue(ok.ok)


class PreemptionTests(unittest.TestCase):
    def setUp(self):
        self.sim = Simulation(Coordinator(live=False))
        self.sim.add_agent(0, SyntheticAgent(
            id="A", site="lab", roles=["ref"], formats=["v"], slots=1))
        self.sim.add_agent(0, SyntheticAgent(
            id="B", site="lab", roles=["test"], formats=["v"], slots=1))
        self.sim.submit(1, job_record("low", ["ref", "test"]))
        self.sim.offer(2, {"job": "low", "agent": "A", "role": "ref",
                           "until": 50})
        self.sim.offer(2, {"job": "low", "agent": "B", "role": "test",
                           "until": 50})
        self.sim.launch(3, "low")
        self.sim.report_launched(3, "low", "A")
        self.sim.report_launched(3, "low", "B")

    def test_promised_pause_still_blocks_reassignment(self):
        self.sim.submit(4, job_record("urgent", ["ref", "test"], priority=5))
        self.sim.interrupt(5, "low")
        # 答应暂停但未实际停：新作业不能拿
        blocked = self.sim.launch(6, "urgent")
        self.assertFalse(blocked.ok)
        self.sim.confirm_paused(7, "low", "A", "c1")
        self.sim.confirm_paused(7, "low", "B", "c2")  # 单方不一致
        job = self.sim.co._job("low")
        self.assertIsNone(job.common_checkpoint)
        status = self.sim.co.preemption_status("low")
        self.assertTrue(status["decision_needed"])

    def test_hold_keeps_endpoints_unrecoverable(self):
        self.sim.interrupt(5, "low")
        self.sim.confirm_paused(6, "low", "A", "c1")
        self.sim.confirm_paused(6, "low", "B", None)
        self.sim.decide(7, "low", "hold")
        job = self.sim.co._job("low")
        self.assertEqual(job.state, JobState.HELD)
        self.assertEqual(
            self.sim.co._occupied_slots("A"), 1,
            "hold 决定下端点继续占用，新作业不可借用",
        )

    def test_restart_decision_frees_and_requeues(self):
        self.sim.interrupt(5, "low")
        self.sim.confirm_paused(6, "low", "A", "c1")
        self.sim.confirm_paused(6, "low", "B", "c2")
        self.sim.decide(7, "low", "restart")
        job = self.sim.co._job("low")
        self.assertEqual(job.state, JobState.QUEUED)
        self.assertEqual(self.sim.co._occupied_slots("A"), 0)
        self.assertIsNone(job.common_checkpoint)

    def test_non_pausable_job_rejects_interrupt(self):
        self.sim.submit(4, job_record("fixed", ["ref", "test"],
                                      can_pause=False, priority=5))
        receipt = self.sim.interrupt(5, "fixed")
        self.assertFalse(receipt.ok)

    def test_preemption_audit_lists_stoppable_posts(self):
        audit = self.sim.co.preemption_check("low")
        self.assertEqual({p["role"] for p in audit["stoppable"]},
                         {"ref", "test"})
        self.assertTrue(audit["can_pause"])


class ResumeTests(unittest.TestCase):
    def _paused_pair(self, same_checkpoint="c1"):
        sim = Simulation(Coordinator(live=False))
        sim.add_agent(0, SyntheticAgent(
            id="A", site="lab", roles=["ref"], formats=["v"], slots=1,
            can_read=["c1"]))
        sim.add_agent(0, SyntheticAgent(
            id="B", site="lab", roles=["test"], formats=["v"], slots=1,
            can_read=["c1"]))
        sim.submit(1, job_record("old", ["ref", "test"]))
        sim.offer(2, {"job": "old", "agent": "A", "role": "ref",
                      "until": 40})
        sim.offer(2, {"job": "old", "agent": "B", "role": "test",
                      "until": 40})
        sim.launch(3, "old")
        sim.report_launched(3, "old", "A")
        sim.report_launched(3, "old", "B")
        sim.interrupt(4, "old")
        sim.confirm_paused(5, "old", "A", same_checkpoint)
        sim.confirm_paused(5, "old", "B", same_checkpoint)
        return sim

    def test_resume_waits_when_agent_lacks_read_permission(self):
        sim = self._paused_pair()
        sim.add_agent(6, SyntheticAgent(
            id="C", site="lab", roles=["test"], formats=["v"], slots=1,
            can_read=[]))
        # B 退场，C 格式支持但无权读 c1
        sim.update_agent(6, "B", slots=0)
        receipt = sim.resume(7, "old", checkpoint="c1")
        self.assertFalse(receipt.ok)
        self.assertEqual(sim.co._job("old").state,
                         JobState.WAITING_RESUME)
        denied = sim.offer(8, {"job": "old", "agent": "C",
                               "role": "test", "until": 30})
        self.assertFalse(denied.ok)
        self.assertIn("无权读取", denied.message)

    def test_resume_succeeds_with_readable_agent_and_keeps_basis(self):
        sim = self._paused_pair()
        sim.add_agent(6, SyntheticAgent(
            id="D", site="lab", roles=["test"], formats=["v"], slots=1,
            can_read=["c1"]))
        sim.update_agent(6, "B", slots=0)
        receipt = sim.resume(7, "old", checkpoint="c1")
        self.assertTrue(receipt.ok)
        self.assertEqual(sim.co._job("old").resume_checkpoint, "c1")
        sim.offer(8, {"job": "old", "agent": "A", "role": "ref",
                      "until": 30})
        sim.offer(8, {"job": "old", "agent": "D", "role": "test",
                      "until": 30})
        launched = sim.launch(9, "old")
        self.assertTrue(launched.ok)
        basis = sim.co.resume_basis("old")
        self.assertEqual(basis["requested_checkpoint"], "c1")

    def test_wrong_checkpoint_version_rejected(self):
        sim = self._paused_pair()
        receipt = sim.resume(7, "old", checkpoint="other")
        self.assertFalse(receipt.ok)

    def test_fresh_resume_discards_progress(self):
        sim = self._paused_pair()
        receipt = sim.resume(7, "old", fresh=True)
        self.assertTrue(receipt.ok)
        job = sim.co._job("old")
        self.assertEqual(job.state, JobState.QUEUED)
        self.assertIsNone(job.common_checkpoint)
        self.assertTrue(all(p.state == PostState.WAITING
                            for p in job.posts.values()))


class FencingTests(unittest.TestCase):
    def test_stale_generation_notices_are_ignored(self):
        co = Coordinator(live=False)
        co.handle(0, "agent", agent_record("A", "ref", can_read=["c1"]))
        co.handle(0, "agent", agent_record("B", "test", can_read=["c1"]))
        co.handle(1, "job", job_record("j", ["ref", "test"]))
        co.handle(2, "offer", {"job": "j", "agent": "A", "role": "ref",
                               "until": 40})
        co.handle(2, "offer", {"job": "j", "agent": "B", "role": "test",
                               "until": 40})
        co.handle(3, "launch", {"job": "j"})
        co.handle(3, "launched", {"job": "j", "agent": "A"})
        co.handle(3, "launched", {"job": "j", "agent": "B"})
        old_epoch = co._job("j").posts["ref"].epoch
        co.handle(4, "interrupt", {"job": "j"})
        co.handle(5, "paused", {"job": "j", "agent": "A",
                                "checkpoint": "c1"})
        co.handle(5, "paused", {"job": "j", "agent": "B",
                                "checkpoint": "c1"})
        co.handle(6, "resume", {"job": "j", "checkpoint": "c1"})
        co.handle(7, "offer", {"job": "j", "agent": "A", "role": "ref",
                               "until": 50})
        co.handle(7, "offer", {"job": "j", "agent": "B", "role": "test",
                               "until": 50})
        co.handle(8, "launch", {"job": "j"})
        co.handle(8, "launched", {"job": "j", "agent": "A"})
        co.handle(8, "launched", {"job": "j", "agent": "B"})
        stale = co.handle(9, "completed",
                          {"job": "j", "agent": "A", "epoch": old_epoch})
        self.assertTrue(stale.stale)
        self.assertEqual(co._job("j").posts["ref"].state,
                         PostState.LAUNCHED)

    def test_restart_replay_reconstructs_state(self):
        co = Coordinator(live=False)
        co.handle(0, "agent", agent_record("A", "ref", can_read=["c1"]))
        co.handle(0, "agent", agent_record("B", "test", can_read=["c1"]))
        co.handle(1, "job", job_record("j", ["ref", "test"]))
        co.handle(2, "offer", {"job": "j", "agent": "A", "role": "ref",
                               "until": 40})
        co.handle(2, "offer", {"job": "j", "agent": "B", "role": "test",
                               "until": 40})
        co.handle(3, "launch", {"job": "j"})
        co.handle(3, "launched", {"job": "j", "agent": "A"})
        co.handle(3, "launched", {"job": "j", "agent": "B"})
        co.handle(4, "interrupt", {"job": "j"})
        co.handle(5, "paused", {"job": "j", "agent": "A",
                                "checkpoint": "c1"})
        co.handle(5, "paused", {"job": "j", "agent": "B",
                                "checkpoint": "c1"})
        before = co.inspect("j")
        co.handle(6, "restart", {})
        after = co.inspect("j")
        self.assertEqual(before["state"], after["state"])
        self.assertEqual(before["posts"], after["posts"])
        self.assertEqual(before["common_checkpoint"],
                         after["common_checkpoint"])


class ScenarioReplayTests(unittest.TestCase):
    def test_bundled_scenarios_match_contract(self):
        folder = Path(__file__).resolve().parent.parent / "examples"
        for path in sorted(folder.glob("*.jsonl")):
            with self.subTest(file=path.name):
                co, receipts = replay_file(path)
                summary = summarize_receipts(co, receipts)
                self.assertIn("jobs", summary)
                # 迟到/无效通知必须被标记，而不是污染资源归属
                for receipt in receipts:
                    if receipt.kind in {"paused", "launched", "completed"}:
                        self.assertTrue(receipt.ok or receipt.stale)

    def test_all_demo_stories_pass(self):
        for name, result in build_demo("all").items():
            with self.subTest(story=name):
                failed = [n for n, ok in result["checks"] if not ok]
                self.assertEqual(failed, [])


class QueryTests(unittest.TestCase):
    def test_operator_queries_explain_all_facets(self):
        co = Coordinator(live=False)
        co.handle(0, "agent", agent_record("A", "ref"))
        co.handle(1, "job", job_record("j", ["ref", "test"]))
        reasons = co.why_not_ready("j")
        self.assertTrue(any("test" in r.get("role", "") for r in reasons))
        reservation = co.reservation_status("j")
        self.assertEqual(reservation["status"], "none")
        preemption = co.preemption_status("j")
        self.assertEqual(preemption["phase"], "none")
        basis = co.resume_basis("j")
        self.assertIsNone(basis["common_checkpoint"])
        inspect = co.inspect("j")
        self.assertEqual(inspect["state"], JobState.QUEUED.value)

    def test_latest_deadline_cancels_unstarted_job(self):
        co = Coordinator(live=False)
        co.handle(0, "agent", agent_record("A", "ref"))
        co.handle(0, "agent", agent_record("B", "test"))
        co.handle(1, "job", job_record("j", ["ref", "test"], latest=5))
        co.handle(2, "offer", {"job": "j", "agent": "A", "role": "ref",
                               "until": 4})
        co.handle(6, "inspect", {"job": "j"})
        self.assertEqual(co._job("j").state, JobState.CANCELLED)

    def test_agent_shrink_cannot_steal_started_endpoint(self):
        co = Coordinator(live=False)
        co.handle(0, "agent", agent_record("A", "ref"))
        co.handle(1, "job", job_record("j", ["ref"]))
        co.handle(2, "offer", {"job": "j", "agent": "A", "role": "ref",
                               "until": 40})
        co.handle(3, "launch", {"job": "j"})
        co.handle(3, "launched", {"job": "j", "agent": "A"})
        rejected = co.handle(4, "agent",
                             agent_record("A", "ref", slots=0))
        self.assertFalse(rejected.ok)


if __name__ == "__main__":
    unittest.main()
