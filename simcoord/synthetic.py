"""本地合成执行端：不联网，只在进程内模拟代理的确认与执行行为。

每个 :class:`SyntheticAgent` 是一个带邮箱的状态机：

* 收到中间件的留槽请求后，在 ``reply_delay`` 秒内回 offer；
* 收到开工通知后在 ``start_delay`` 秒内回报 launched；
* 收到暂停通知后在 ``pause_delay`` 秒内回报 paused，并按配置给检查点；
* 检查点读取权限严格按公布的 ``can_read`` 判定，格式支持但无权读取时拒绝。

:class:`Simulation` 用整数虚拟时钟驱动，把中间件产生的 hold 请求路由给
合成端，并支持值班员按秒点编排脚本（submit/launch/interrupt/...）。
"""

from __future__ import annotations

import heapq
from dataclasses import dataclass, field
from typing import Any, Optional

from .coordinator import Coordinator, Receipt


@dataclass
class SyntheticAgent:
    """一个本地仿真代理的配置与运行时状态。"""

    id: str
    site: str
    roles: list[str]
    formats: list[str]
    slots: int
    can_read: list[str] = field(default_factory=list)
    reply_delay: int = 1
    start_delay: int = 0
    pause_delay: int = 1
    # 可被脚本覆盖：对特定 (job, role) 上报的检查点
    checkpoint_plan: dict[tuple[str, str], Optional[str]] = field(default_factory=dict)
    # 拒绝为指定 job 留槽（模拟端点临时不可用）
    refuse_jobs: set[str] = field(default_factory=set)
    mailbox: list[dict[str, Any]] = field(default_factory=list)
    running: dict[str, str] = field(default_factory=dict)  # job -> role
    promised: dict[str, str] = field(default_factory=dict)

    def profile(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "site": self.site,
            "roles": list(self.roles),
            "formats": list(self.formats),
            "slots": self.slots,
            "can_read": list(self.can_read),
        }


@dataclass(order=True)
class _TimedEvent:
    at: int
    seq: int
    payload: dict[str, Any] = field(compare=False)


class Simulation:
    """虚拟时钟驱动的本地仿真，全部执行端都是 :class:`SyntheticAgent`。"""

    def __init__(self, coordinator: Optional[Coordinator] = None,
                 **coord_kw: Any) -> None:
        self.co = coordinator or Coordinator(live=True, **coord_kw)
        self.agents: dict[str, SyntheticAgent] = {}
        self._heap: list[_TimedEvent] = []
        self._counter = 0
        self.receipts: list[Receipt] = []
        self.trace: list[tuple[int, str]] = []

    # ------------------------------------------------------------ 代理注册

    def add_agent(self, at: int, agent: SyntheticAgent) -> Receipt:
        if agent.id in self.agents:
            raise ValueError(f"代理 {agent.id} 已存在，请用 update_agent")
        self.agents[agent.id] = agent
        return self._send(at, "agent", agent.profile())

    def update_agent(self, at: int, agent_id: str, **changes: Any) -> Receipt:
        agent = self.agents[agent_id]
        for key, value in changes.items():
            setattr(agent, key, value)
        return self._send(at, "agent", agent.profile())

    # ------------------------------------------------------------ 脚本入口

    def submit(self, at: int, record: dict[str, Any]) -> Receipt:
        return self._send(at, "job", record)

    def launch(self, at: int, job_id: str) -> Receipt:
        return self._send(at, "launch", {"job": job_id})

    def interrupt(self, at: int, job_id: str) -> Receipt:
        return self._send(at, "interrupt", {"job": job_id})

    def resume(self, at: int, job_id: str, *,
               checkpoint: Optional[str] = None,
               fresh: bool = False) -> Receipt:
        return self._send(at, "resume", {
            "job": job_id, "checkpoint": checkpoint, "fresh": fresh,
        })

    def decide(self, at: int, job_id: str, action: str) -> Receipt:
        return self._send(at, "decide", {"job": job_id, "action": action})

    def offer(self, at: int, record: dict[str, Any]) -> Receipt:
        return self._send(at, "offer", record)

    def inspect(self, at: int, job_id: str) -> dict[str, Any]:
        receipt = self._send(at, "inspect", {"job": job_id})
        return receipt.data

    def report_launched(self, at: int, job_id: str, agent_id: str,
                        epoch: int | None = None) -> "Receipt":
        record: dict[str, Any] = {"job": job_id, "agent": agent_id}
        if epoch is not None:
            record["epoch"] = epoch
        return self._send(at, "launched", record)

    def confirm_paused(self, at: int, job_id: str, agent_id: str,
                       checkpoint: str | None,
                       epoch: int | None = None) -> "Receipt":
        record = {"job": job_id, "agent": agent_id,
                  "checkpoint": checkpoint}
        if epoch is not None:
            record["epoch"] = epoch
        return self._send(at, "paused", record)

    def report_completed(self, at: int, job_id: str, agent_id: str,
                         epoch: int | None = None) -> "Receipt":
        record: dict[str, Any] = {"job": job_id, "agent": agent_id}
        if epoch is not None:
            record["epoch"] = epoch
        return self._send(at, "completed", record)

    def restart(self, at: int) -> Receipt:
        return self._send(at, "restart", {})

    def run_until(self, at: int) -> list[Receipt]:
        """把虚拟时钟推进到 at，依次触发所有到期的合成端事件。"""
        done: list[Receipt] = []
        while self._heap and self._heap[0].at <= at:
            event = heapq.heappop(self._heap)
            record = event.payload["record"]
            if event.payload["kind"] == "paused":
                record = self._materialize_paused(event.at, dict(record))
            receipt = self._send(event.at, event.payload["kind"], record)
            done.append(receipt)
        return done

    # ------------------------------------------------------------ 内部机制

    def _schedule(self, at: int, kind: str, record: dict[str, Any],
                  delay: int) -> None:
        self._counter += 1
        heapq.heappush(
            self._heap,
            _TimedEvent(at + max(0, delay), self._counter,
                        {"kind": kind, "record": record}),
        )

    def _send(self, at: int, kind: str, record: dict[str, Any]) -> Receipt:
        receipt = self.co.handle(at, kind, record)
        self.receipts.append(receipt)
        self.trace.append((at, f"{kind} {record} -> "
                               f"{'OK' if receipt.ok else 'REJECT'} {receipt.message}"))
        # 合成端自身状态簿记
        if kind == "launched" and receipt.ok:
            agent = self.agents.get(record["agent"])
            job = self.co._job(record["job"])
            if agent is not None and job is not None:
                post = next(
                    (p for p in job.posts.values()
                     if p.agent_id == record["agent"]), None
                )
                agent.promised.pop(record["job"], None)
                if post is not None:
                    agent.running[record["job"]] = post.role
        if kind == "paused" and receipt.ok:
            agent = self.agents.get(record["agent"])
            if agent is not None:
                agent.running.pop(record["job"], None)
        if kind == "completed" and receipt.ok:
            agent = self.agents.get(record["agent"])
            if agent is not None:
                agent.running.pop(record["job"], None)
        # 把中间件的留槽请求路由给对应合成端
        for hold in receipt.holds:
            self._route_hold(at, hold)
        # 开工/抢占通知驱动执行端动作
        if kind == "launch" and receipt.ok:
            assignment = receipt.data.get("assignment", {})
            for role, agent_id in assignment.items():
                self._route_launch(at, record["job"], role, agent_id)
        if kind == "interrupt" and receipt.ok:
            self._route_interrupt(at, record["job"], receipt)
        return receipt

    def complete(self, at: int, job_id: str, agent_id: str) -> None:
        """脚本入口：让某个合成端在 at 上报完成。"""
        self._schedule(at, "completed",
                       {"job": job_id, "agent": agent_id}, 0)

    def _route_hold(self, at: int, hold: dict[str, Any]) -> None:
        agent = self.agents.get(hold["agent"])
        if agent is None or hold["job"] in agent.refuse_jobs:
            self.trace.append((at, f"agent {hold['agent']} 拒绝留槽 {hold}"))
            return
        agent.mailbox.append(hold)
        self._schedule(at, "offer", {
            "job": hold["job"],
            "agent": hold["agent"],
            "role": hold["role"],
            "until": hold["until"],
        }, agent.reply_delay)

    def _route_launch(self, at: int, job_id: str, role: str,
                      agent_id: str) -> None:
        agent = self.agents.get(agent_id)
        if agent is None:
            return
        agent.promised[job_id] = role
        self._schedule(at, "launched",
                       {"job": job_id, "agent": agent_id},
                       agent.start_delay)

    def _route_interrupt(self, at: int, job_id: str,
                         receipt: Receipt) -> None:
        # 暂停回报在事件触发时按当时的岗位状态动态计算，
        # 因为 interrupt 与实际停下之间岗位状态可能变化
        for agent_id, agent in list(self.agents.items()):
            if job_id in agent.promised or job_id in agent.running:
                self._schedule(at, "paused", {
                    "job": job_id,
                    "agent": agent_id,
                    "checkpoint": None,  # 触发时再查 checkpoint_plan
                }, agent.pause_delay)

    def _materialize_paused(self, at: int, record: dict[str, Any]) -> dict[str, Any]:
        agent = self.agents.get(record["agent"])
        if agent is not None:
            job = self.co._job(record["job"])
            post = next(
                (p for p in (job.posts.values() if job else [])
                 if p.agent_id == agent.id), None
            )
            if post is not None:
                record["checkpoint"] = agent.checkpoint_plan.get(
                    (record["job"], post.role)
                )
        return record

    # ------------------------------------------------------------ 便捷构造

    def script(self, lines: list[tuple[int, str, dict[str, Any]]]) -> None:
        """按 (at, kind, record) 列表排程，随后用 run_until 推进。"""
        for at, kind, record in lines:
            self._schedule(at, kind, record, 0)
