"""内置本地合成端剧情：每条都对应需求中的一条硬性规则。

剧情不联网，全部代理为 :class:`simcoord.synthetic.SyntheticAgent`。
返回结构：``{故事名: {narrative, verdict, checks}}``，checks 是规则断言。
"""

from __future__ import annotations

from typing import Any, Callable

from .coordinator import Coordinator, JobState, PostState
from .synthetic import Simulation, SyntheticAgent


def _agent(agent_id: str, role: str, *, can_read: list[str] | None = None,
           slots: int = 1, **kw: Any) -> SyntheticAgent:
    return SyntheticAgent(
        id=agent_id, site="lab", roles=[role], formats=["v"],
        slots=slots, can_read=can_read or [], **kw,
    )


def _trace_text(sim: Simulation) -> str:
    return "\n".join(f"t={at}  {line}" for at, line in sim.trace)


def story_reservation() -> dict[str, Any]:
    """参考端先确认、待测端超过窗口才接上：预留撤销，单岗作业继续。"""
    sim = Simulation(Coordinator(live=False))
    sim.add_agent(0, _agent("A", "ref"))
    sim.add_agent(0, _agent("B", "test"))
    sim.add_agent(0, _agent("S", "single"))
    sim.submit(1, {"id": "pair", "roles": ["ref", "test"], "format": "v",
                   "priority": 2, "latest": 12, "site": "lab",
                   "can_pause": True})
    # 只有参考岗确认，窗口 5 秒
    sim.offer(2, {"job": "pair", "agent": "A", "role": "ref", "until": 6})
    early = sim.launch(3, "pair")  # 未拿齐，拒绝
    # 一个只需 single 的其它作业照常运行
    sim.submit(3, {"id": "solo", "roles": ["single"], "format": "v",
                   "priority": 3, "latest": 20, "site": "lab",
                   "can_pause": False})
    sim.offer(4, {"job": "solo", "agent": "S", "role": "single", "until": 18})
    sim.launch(4, "solo")
    sim.run_until(5)
    # t=7 窗口到期后待测端才想接上
    late_offer_receipt = sim.offer(7, {
        "job": "pair", "agent": "B", "role": "test", "until": 15,
    })
    checks = [
        ("未拿齐时开工被拒绝", early.ok is False),
        ("单岗作业不受影响已开工",
         sim.co._job("solo").state == JobState.LAUNCHED),
        ("窗口到期后同角色的迟到预约可重新提交，但岗位此前已撤回",
         late_offer_receipt.ok is True),
    ]
    return {
        "narrative": _trace_text(sim),
        "checks": checks,
        "verdict": "通过" if all(ok for _, ok in checks) else "失败",
    }


def story_preemption() -> dict[str, Any]:
    """急作业抢占：答应暂停未停不得再分派；单方检查点须运营决定。"""
    sim = Simulation(Coordinator(live=True))
    sim.add_agent(0, _agent("A", "ref", pause_delay=1))
    sim.add_agent(0, _agent("B", "test", pause_delay=2))
    sim.submit(1, {"id": "low", "roles": ["ref", "test"], "format": "v",
                   "priority": 1, "latest": 30, "site": "lab",
                   "can_pause": True})
    sim.run_until(4)  # 合成端自动回 offer
    sim.launch(4, "low")
    sim.run_until(5)  # launched 回报到达
    sim.submit(6, {"id": "urgent", "roles": ["ref", "test"], "format": "v",
                   "priority": 4, "latest": 40, "site": "lab",
                   "can_pause": False})
    sim.interrupt(7, "low")
    too_early = sim.launch(8, "urgent")  # 两岗都还没实际停
    sim.run_until(9)  # A 在 8 停，B 在 9 停；检查点单方不一致
    low = sim.co._job("low")
    decision_needed = low.state == JobState.PAUSED and low.common_checkpoint is None
    decide = sim.decide(10, "low", "restart")  # 运营明确重新开始
    # 重新开始会释放端点，急作业自动预约后开工
    sim.run_until(13)
    urgent_launch = sim.launch(14, "urgent")
    sim.run_until(15)
    checks = [
        ("未实际停下前急作业不能拿端点", too_early.ok is False),
        ("单方检查点暂停后必须等运营决定", decision_needed),
        ("运营 restart 后端点释放", decide.ok is True
         and low.state == JobState.QUEUED),
        ("急作业随后可成组开工", urgent_launch.ok is True),
    ]
    return {
        "narrative": _trace_text(sim),
        "checks": checks,
        "verdict": "通过" if all(ok for _, ok in checks) else "失败",
    }


def story_resume() -> dict[str, Any]:
    """恢复必须读取所声明版本：格式相近但无权读取时保持等待。"""
    sim = Simulation(Coordinator(live=True))
    sim.add_agent(0, _agent("A", "ref", can_read=["same"]))
    sim.add_agent(0, _agent("B", "test", can_read=["same"]))
    sim.submit(1, {"id": "old", "roles": ["ref", "test"], "format": "v",
                   "priority": 2, "latest": 40, "site": "lab",
                   "can_pause": True})
    sim.run_until(3)
    sim.launch(3, "old")
    sim.run_until(4)
    sim.interrupt(5, "old")
    sim.agents["A"].checkpoint_plan[("old", "ref")] = "same"
    sim.agents["B"].checkpoint_plan[("old", "test")] = "same"
    sim.run_until(7)  # 两岗实际停下，槽位释放
    # B 缩容到 0；新代理 C 格式支持但无权读 same
    sim.update_agent(8, "B", slots=0)
    sim.add_agent(9, _agent("C", "test", can_read=[]))
    resume = sim.resume(10, "old", checkpoint="same")
    sim.run_until(12)
    waiting = sim.co._job("old").state == JobState.WAITING_RESUME
    denied_offer = sim.offer(13, {
        "job": "old", "agent": "C", "role": "test", "until": 25,
    })
    # 有权读取的新代理 D 入池
    sim.add_agent(14, _agent("D", "test", can_read=["same"]))
    sim.run_until(17)
    second_launch = sim.launch(18, "old")
    checks = [
        ("无权读取时恢复保持等待", resume.ok is False and waiting),
        ("格式相近但无权读取的 offer 被拒", denied_offer.ok is False),
        ("可读代理入池后同版本恢复可开工", second_launch.ok is True),
        ("恢复保留同一份共同检查点起点",
         sim.co._job("old").resume_checkpoint == "same"),
    ]
    return {
        "narrative": _trace_text(sim),
        "checks": checks,
        "verdict": "通过" if all(ok for _, ok in checks) else "失败",
    }


def story_fairness() -> dict[str, Any]:
    """单岗作业不能拿走一对组最后的空位；hold 保留的端点不可借用。"""
    sim = Simulation(Coordinator(live=False))
    sim.add_agent(0, _agent("A", "ref"))
    sim.add_agent(0, _agent("B", "test"))
    sim.add_agent(0, _agent("C", "single"))
    # 让 A 同时能顶 single，制造“最后空位”竞争；C 是单岗作业的独立退路
    sim.agents["A"].roles.append("single")
    sim.co._agents["A"].roles = frozenset({"ref", "single"})
    # 成组作业先排队
    sim.submit(1, {"id": "pair", "roles": ["ref", "test"], "format": "v",
                   "priority": 2, "latest": 30, "site": "lab",
                   "can_pause": True})
    sim.submit(2, {"id": "solo", "roles": ["single"], "format": "v",
                   "priority": 5, "latest": 30, "site": "lab",
                   "can_pause": False})
    # 单岗作业即使优先级更高，也不能先占 A 的最后空位
    greedy = sim.offer(3, {"job": "solo", "agent": "A",
                           "role": "single", "until": 20})
    # 成组作业拿到自己的两个岗位
    pair_a = sim.offer(4, {"job": "pair", "agent": "A",
                           "role": "ref", "until": 20})
    pair_b = sim.offer(4, {"job": "pair", "agent": "B",
                           "role": "test", "until": 20})
    pair_launch = sim.launch(5, "pair")
    sim.co.report_launched(5, "pair", "A")
    sim.co.report_launched(5, "pair", "B")
    # pair 暂停后运营选择 hold：端点继续属于原作业
    sim.interrupt(6, "pair")
    sim.co.confirm_paused(7, "pair", "A", "c-a")
    sim.co.confirm_paused(7, "pair", "B", "c-b")  # 单方不一致
    decide = sim.decide(8, "pair", "hold")
    held_blocks = sim.offer(9, {"job": "solo", "agent": "A",
                                "role": "single", "until": 25})
    # 改为 restart 明确重新开始，端点才释放；solo 改走独立代理 C
    sim.decide(10, "pair", "restart")
    freed = sim.offer(11, {"job": "solo", "agent": "C",
                           "role": "single", "until": 25})
    solo_launch = sim.launch(12, "solo")
    checks = [
        ("公平闸门拒绝抢空位的单岗预约", greedy.ok is False),
        ("受保护的成组作业预约成功", pair_a.ok and pair_b.ok),
        ("成组作业先开工", pair_launch.ok is True),
        ("hold 保留的端点不能被单岗作业借用",
         decide.ok and held_blocks.ok is False),
        ("运营 restart 后单岗作业经独立端点开工",
         freed.ok and solo_launch.ok is True),
    ]
    return {
        "narrative": _trace_text(sim),
        "checks": checks,
        "verdict": "通过" if all(ok for _, ok in checks) else "失败",
    }


def story_fencing() -> dict[str, Any]:
    """旧世代通知只归过去：不能取消新组已实际获得的资源。"""
    sim = Simulation(Coordinator(live=False))
    sim.add_agent(0, _agent("A", "ref", can_read=["c1"]))
    sim.add_agent(0, _agent("B", "test", can_read=["c1"]))
    sim.submit(1, {"id": "old", "roles": ["ref", "test"], "format": "v",
                   "priority": 2, "latest": 50, "site": "lab",
                   "can_pause": True})
    sim.offer(2, {"job": "old", "agent": "A", "role": "ref", "until": 20})
    sim.offer(2, {"job": "old", "agent": "B", "role": "test", "until": 20})
    sim.launch(3, "old")
    sim.report_launched(3, "old", "A")
    sim.report_launched(3, "old", "B")
    old_epoch = sim.co._job("old").posts["ref"].epoch
    sim.interrupt(4, "old")
    sim.agents["A"].checkpoint_plan[("old", "ref")] = "c1"
    sim.agents["B"].checkpoint_plan[("old", "test")] = "c1"
    sim.confirm_paused(5, "old", "A", "c1")
    # B 还没停时，旧世代的重复 launched 到达
    stale_launch = sim.co.report_launched(6, "old", "B", epoch=old_epoch - 1)
    sim.confirm_paused(6, "old", "B", "c1")
    sim.resume(7, "old", checkpoint="c1")
    sim.offer(8, {"job": "old", "agent": "A", "role": "ref", "until": 25})
    sim.offer(8, {"job": "old", "agent": "B", "role": "test", "until": 25})
    sim.launch(9, "old")
    sim.report_launched(9, "old", "A")
    sim.report_launched(9, "old", "B")
    # 旧世代的完成通知迟到
    stale_done = sim.co.report_completed(10, "old", "A", epoch=old_epoch)
    post_a = sim.co._job("old").posts["ref"]
    checks = [
        ("旧世代 launched 通知被围栏丢弃", stale_launch.stale is True),
        ("旧世代 completed 通知被围栏丢弃", stale_done.stale is True),
        ("新组资源归属不变，A 仍在运行", post_a.state == PostState.LAUNCHED),
        ("重启重放后状态一致", _restart_preserves(sim)),
    ]
    return {
        "narrative": _trace_text(sim),
        "checks": checks,
        "verdict": "通过" if all(ok for _, ok in checks) else "失败",
    }


def _restart_preserves(sim: Simulation) -> bool:
    before = sim.co.inspect("old")
    receipt = sim.restart(11)
    after = sim.co.inspect("old")
    # waited_seconds 等时钟派生字段允许随重启时刻变化，核心状态必须一致
    ignored = {"waited_seconds"}
    core_before = {k: v for k, v in before.items() if k not in ignored}
    core_after = {k: v for k, v in after.items() if k not in ignored}
    return (
        receipt.ok
        and core_before["state"] == core_after["state"]
        and core_before["posts"] == core_after["posts"]
        and core_before["common_checkpoint"] == core_after["common_checkpoint"]
    )


_STORIES: dict[str, Callable[[], dict[str, Any]]] = {
    "reservation": story_reservation,
    "preemption": story_preemption,
    "resume": story_resume,
    "fairness": story_fairness,
    "fencing": story_fencing,
}


def build_demo(name: str = "all") -> dict[str, dict[str, Any]]:
    if name == "all":
        return {key: story() for key, story in _STORIES.items()}
    if name not in _STORIES:
        raise KeyError(f"未知剧情 {name}")
    return {name: _STORIES[name]()}
