"""协调器：成组预留、窗口围栏、抢占审计与恢复门控。

时间模型：所有输入消息带整数秒点 ``at``，协调器自身不睡眠；每次处理消息前
先做到期扫描，处理后再跑一次实时调度（仅 live 模式会主动发出留槽请求）。

关键不变量：

1. 只有作业的每个岗位都持有效确认窗口（offer），:meth:`launch` 才批准。
2. 已回报 ``launched`` 的岗位在收到同世代的 ``paused``/``completed`` 前，
   槽位绝不释放给别的作业；迟到通知按世代围栏丢弃。
3. 外部送来的 offer 若会让队列中更早的成组作业变得不可行，一律拒收
   （单岗作业不能拿走一对组最后的空位）。
4. 暂停只释放“已实际停下”的岗位；答应暂停而未停（PAUSE_PENDING）仍占槽。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

from .model import (
    TERMINAL_JOB_STATES,
    Agent,
    Job,
    JobState,
    Offer,
    Post,
    PostState,
)

# 占用代理槽位的岗位状态
OCCUPYING = frozenset(
    {
        PostState.OFFERED,
        PostState.ASSIGNED,
        PostState.LAUNCHED,
        PostState.PAUSE_PENDING,
        PostState.HELD,
    }
)

# simcoord 扩展消息（演练资料的 10 类消息之外，仅本地合成端使用）
EXTENDED_KINDS = frozenset({"completed", "decide"})
SUPPORTED_KINDS = frozenset(
    {
        "agent",
        "inspect",
        "interrupt",
        "job",
        "launch",
        "launched",
        "offer",
        "paused",
        "restart",
        "resume",
    }
) | EXTENDED_KINDS


@dataclass
class Receipt:
    """一条输入消息的处理回执。"""

    at: int
    kind: str
    ok: bool
    message: str
    job: Optional[str] = None
    data: dict[str, Any] = field(default_factory=dict)
    # live 调度新产生的留槽请求（replay 时为空）
    holds: list[dict[str, Any]] = field(default_factory=list)
    stale: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "at": self.at,
            "kind": self.kind,
            "ok": self.ok,
            "stale": self.stale,
            "message": self.message,
            "job": self.job,
            "data": self.data,
            "holds": self.holds,
        }


class Coordinator:
    """纯逻辑中间件，可直接嵌入进程，也可由 CLI/合成端驱动。"""

    def __init__(
        self,
        *,
        hold_ttl: int = 300,
        aging_step: int = 10,
        live: bool = True,
    ) -> None:
        self._agents: dict[str, Agent] = {}
        self._jobs: dict[str, Job] = {}
        self._seq = 0
        self._now = 0
        self.live = live
        self.hold_ttl = hold_ttl
        self.aging_step = aging_step
        # 已发出的留槽请求：(job, role, agent) -> 到期秒点
        self._active_holds: dict[tuple[str, str, str], int] = {}
        # 输入日志，restart 时按序重放
        self._journal: list[tuple[int, int, str, dict[str, Any]]] = []
        # 世代围栏：agent/job 通告序列号
        self._agent_generation: dict[str, int] = {}
        self.event_log: list[Receipt] = []

    # ------------------------------------------------------------------ 基础

    @property
    def now(self) -> int:
        return self._now

    def _fail(self, at: int, kind: str, message: str, **kw: Any) -> Receipt:
        return Receipt(at=at, kind=kind, ok=False, message=message, **kw)

    def _agent(self, agent_id: str) -> Optional[Agent]:
        return self._agents.get(agent_id)

    def _job(self, job_id: str) -> Optional[Job]:
        return self._jobs.get(job_id)

    def _occupied_slots(self, agent_id: str) -> int:
        count = 0
        for job in self._jobs.values():
            for post in job.posts.values():
                if post.agent_id == agent_id and post.state in OCCUPYING:
                    count += 1
        return count

    def _queue_order(self) -> list[Job]:
        def key(job: Job) -> tuple[int, int, int, str]:
            wait = max(0, self._now - job.submitted_at)
            effective = job.priority + wait // self.aging_step
            return (-effective, job.submitted_at, job.seq, job.id)

        active = [
            j
            for j in self._jobs.values()
            if j.state in {JobState.QUEUED, JobState.RESERVED,
                           JobState.WAITING_RESUME, JobState.PAUSED}
        ]
        return sorted(active, key=key)

    # ------------------------------------------------------------- 事件入口

    def handle(self, at: int, kind: str, record: dict[str, Any]) -> Receipt:
        if kind not in SUPPORTED_KINDS:
            raise ValueError(f"未登记的消息名称：{kind}")
        if type(at) is not int or at < self._now:
            raise ValueError("到达秒点必须为非负整数且不能倒退")
        receipt: Receipt
        if kind == "restart":
            receipt = self._restart(at)
        else:
            self._expire(at)
            receipt = self._dispatch(at, kind, record)
        self._now = at
        self._seq += 1
        self._journal.append((at, self._seq, kind, record))
        self.event_log.append(receipt)
        return receipt

    def _dispatch(self, at: int, kind: str, record: dict[str, Any]) -> Receipt:
        if kind == "agent":
            return self.register_agent(at, record)
        if kind == "job":
            return self.submit_job(at, record)
        if kind == "offer":
            return self.add_offer(at, record)
        if kind == "launch":
            return self.launch(at, record["job"])
        if kind == "launched":
            return self.report_launched(
                at, record["job"], record["agent"], record.get("epoch")
            )
        if kind == "interrupt":
            return self.request_interrupt(at, record["job"])
        if kind == "paused":
            return self.confirm_paused(
                at,
                record["job"],
                record["agent"],
                record.get("checkpoint"),
                record.get("epoch"),
            )
        if kind == "resume":
            return self.resume(
                at,
                record["job"],
                checkpoint=record.get("checkpoint"),
                fresh=bool(record.get("fresh", False)),
            )
        if kind == "completed":
            return self.report_completed(
                at, record["job"], record["agent"], record.get("epoch")
            )
        if kind == "decide":
            return self.decide(at, record["job"], record["action"])
        if kind == "inspect":
            data = self.inspect(record["job"])
            return Receipt(
                at=at, kind="inspect", ok=True,
                message=f"作业 {record['job']} 当前快照",
                job=record["job"], data=data,
            )
        raise ValueError(f"未登记的消息名称：{kind}")

    # ----------------------------------------------------------- 代理池配置

    def register_agent(self, at: int, record: dict[str, Any]) -> Receipt:
        agent_id = str(record["id"])
        agent = Agent(
            id=agent_id,
            site=str(record["site"]),
            roles=frozenset(record["roles"]),
            formats=frozenset(record["formats"]),
            slots=int(record["slots"]),
            can_read=frozenset(record.get("can_read", ())),
        )
        generation = self._agent_generation.get(agent_id, 0) + 1
        self._agent_generation[agent_id] = generation
        agent.generation = generation
        previous = self._agents.get(agent_id)
        # 缩容不能超过仍占用的槽位：已启动端点仍属于原作业
        occupied = self._occupied_slots(agent_id) if previous else 0
        if agent.slots < occupied:
            return self._fail(
                at, "agent",
                f"代理 {agent_id} 缩容到 {agent.slots} 小于仍占用槽位 {occupied}，"
                "已启动端点不能被重新登记抢走",
            )
        self._agents[agent_id] = agent
        change = "更新" if previous else "登记"
        receipt = Receipt(
            at=at, kind="agent", ok=True,
            message=f"已{change}代理 {agent_id}：站点 {agent.site}，"
            f"角色 {sorted(agent.roles)}，并发 {agent.slots}，"
            f"可读检查点 {sorted(agent.can_read) or '无'}",
            data={"agent": agent_id, "generation": generation},
        )
        self._emit_holds(at, receipt)
        return receipt

    # ------------------------------------------------------------- 作业提交

    def submit_job(self, at: int, record: dict[str, Any]) -> Receipt:
        job_id = str(record["id"])
        if job_id in self._jobs:
            return self._fail(at, "job", f"作业 {job_id} 已存在")
        roles = tuple(record["roles"])
        if not roles or len(set(roles)) != len(roles):
            return self._fail(at, "job", "岗位列表为空或存在重复角色")
        site = str(record["site"])
        fmt = str(record["format"])
        job = Job(
            id=job_id,
            roles=roles,
            format=fmt,
            priority=int(record["priority"]),
            latest=int(record["latest"]),
            site=site,
            can_pause=bool(record.get("can_pause", False)),
            submitted_at=at,
            seq=self._seq,
            posts={role: Post(role=role) for role in roles},
        )
        self._jobs[job_id] = job
        missing = self.why_not_ready(job_id)
        receipt = Receipt(
            at=at, kind="job", ok=True,
            message=f"作业 {job_id} 已入队，需同时凑齐 {len(roles)} 个岗位",
            job=job_id,
            data={"missing": missing, "state": job.state.value},
        )
        self._emit_holds(at, receipt)
        return receipt

    # ------------------------------------------------- 可行性匹配与公平闸门

    def _free_agents_for(self, job: Job, role: str,
                         checkpoint: Optional[str] = None) -> list[Agent]:
        result = []
        post = job.posts.get(role)
        for agent in self._agents.values():
            if not agent.can_serve(role, job.format, job.site):
                continue
            if checkpoint is not None and checkpoint not in agent.can_read:
                continue
            # 恢复时该岗位自己的 PAUSED 代理槽位已释放，可重新承担同岗位
            own_paused = (
                post is not None and post.state == PostState.PAUSED
                and post.agent_id == agent.id
            )
            if not own_paused and self._occupied_slots(agent.id) >= agent.slots:
                continue
            result.append(agent)
        return sorted(result, key=lambda a: a.id)

    def _feasible(self, job: Job,
                  extra: Optional[dict[str, int]] = None) -> bool:
        """回溯匹配：每个未绑定岗位能否找到容量足够的不同代理承担。"""
        extra = dict(extra or {})
        roles: list[str] = []
        for role in job.roles:
            post = job.posts[role]
            # 恢复场景下 PAUSED 岗位已释放槽位，同样需要重新匹配
            if post.state in OCCUPYING and post.agent_id:
                continue
            roles.append(role)

        def candidates(role: str) -> list[Agent]:
            return self._free_agents_for(job, role, job.resume_checkpoint)

        roles.sort(key=lambda r: len(candidates(r)))

        def backtrack(index: int) -> bool:
            if index == len(roles):
                return True
            role = roles[index]
            for agent in candidates(role):
                if extra.get(agent.id, 0) >= (
                    agent.slots - self._occupied_slots(agent.id)
                ):
                    continue
                extra[agent.id] = extra.get(agent.id, 0) + 1
                if backtrack(index + 1):
                    return True
                extra[agent.id] -= 1
            return False

        return backtrack(0)

    def _fairness_gate(self, job: Job, agent_id: str
                       ) -> tuple[bool, Optional[str]]:
        """外部 offer 不得让更早、且本身仍可行的成组作业失去凑齐可能。

        若更早作业在当前池里本来就已经不可行（例如关键代理一直被占），
        它不能无限期阻塞所有后续作业；老化由队列排序负责。
        """
        agent = self._agents[agent_id]
        for other in self._queue_order():
            if other is job or other.state != JobState.QUEUED:
                continue
            # 闸门只保护多岗位的成组作业；单岗作业本身不会“凑不齐一对”
            if len(other.roles) < 2:
                continue
            # 该代理对更早作业毫无用处（角色/站点/格式不兼容），无需保护
            if not any(
                agent.can_serve(role, other.format, other.site)
                for role in other.roles
                if other.posts[role].state not in OCCUPYING
            ):
                continue
            if not self._feasible(other):
                continue
            if not self._feasible(other, {agent_id: 1}):
                return (
                    False,
                    f"为保护等待中的成组作业 {other.id}（优先级 {other.priority}，"
                    f"已等待 {self._now - other.submitted_at}s），"
                    f"代理 {agent_id} 的最后空位不能先给 {job.id}",
                )
        return True, None

    # --------------------------------------------------------------- 预约

    def add_offer(self, at: int, record: dict[str, Any]) -> Receipt:
        job = self._job(str(record["job"]))
        agent = self._agent(str(record["agent"]))
        role = str(record["role"])
        until = int(record["until"])
        if job is None:
            return self._fail(at, "offer", f"未知作业 {record['job']}")
        if agent is None:
            return self._fail(at, "offer", f"未知代理 {record['agent']}")
        if role not in job.posts:
            return self._fail(at, "offer", f"作业 {job.id} 不含岗位 {role}")
        if job.state not in {
            JobState.QUEUED, JobState.RESERVED,
            JobState.WAITING_RESUME, JobState.PAUSED,
        }:
            return self._fail(
                at, "offer",
                f"作业 {job.id} 处于 {job.state.value}，不再接受新预约",
                job=job.id,
            )
        # PAUSED 仅在已声明共同检查点恢复时才允许重新预约
        if job.state == JobState.PAUSED and job.resume_checkpoint is None:
            return self._fail(
                at, "offer",
                "作业处于单方检查点暂停状态，须先由运营 decide 或声明 resume",
                job=job.id,
            )
        if not agent.can_serve(role, job.format, job.site):
            return self._fail(
                at, "offer",
                f"代理 {agent.id} 不能在站点 {job.site} 以格式 {job.format} "
                f"承担 {role}",
                job=job.id,
            )
        if until < at:
            return self._fail(at, "offer", "窗口已过期", job=job.id)
        post = job.posts[role]
        checkpoint = job.resume_checkpoint
        if checkpoint is not None and checkpoint not in agent.can_read:
            return self._fail(
                at, "offer",
                f"代理 {agent.id} 虽支持格式 {job.format}，但无权读取检查点 "
                f"{checkpoint}，恢复保持等待",
                job=job.id,
            )
        if post.state == PostState.OFFERED:
            if post.agent_id != agent.id:
                return self._fail(
                    at, "offer",
                    f"岗位 {role} 已由代理 {post.agent_id} 确认窗口",
                    job=job.id,
                )
            post.offer.until = max(post.offer.until, until)  # type: ignore[union-attr]
            return Receipt(
                at=at, kind="offer", ok=True, job=job.id,
                message=f"代理 {agent.id} 延长 {job.id}/{role} 窗口至 {until}",
            )
        if post.state not in {PostState.WAITING, PostState.PAUSED}:
            return self._fail(
                at, "offer",
                f"岗位 {role} 当前 {post.state.value}，不能接受新窗口",
                job=job.id,
            )
        if self._occupied_slots(agent.id) >= agent.slots:
            return self._fail(
                at, "offer", f"代理 {agent.id} 没有空闲并发槽", job=job.id
            )
        allowed, reason = self._fairness_gate(job, agent.id)
        if not allowed:
            return self._fail(at, "offer", reason or "公平闸门拒绝", job=job.id)
        was_paused = post.state == PostState.PAUSED
        post.state = PostState.OFFERED
        post.agent_id = agent.id
        post.offer = Offer(agent_id=agent.id, role=role, until=until,
                           confirmed_at=at)
        self._active_holds.pop((job.id, role, agent.id), None)
        if was_paused:
            job.notes.append(
                f"{at}: 岗位 {role} 由代理 {agent.id} 确认同版本恢复窗口"
            )
        if job.all_posts(PostState.OFFERED):
            job.state = JobState.RESERVED
            job.waiting_reason = None
            message = f"作业 {job.id} 各岗位已确证同一次共同预约，可以开工"
        else:
            message = f"已确认 {job.id}/{role} 窗口，仍缺岗位的确认"
        receipt = Receipt(
            at=at, kind="offer", ok=True, job=job.id, message=message,
            data={"reservation": self.reservation_status(job.id)},
        )
        self._emit_holds(at, receipt)
        return receipt

    # --------------------------------------------------------------- 开工

    def launch(self, at: int, job_id: str) -> Receipt:
        job = self._job(job_id)
        if job is None:
            return self._fail(at, "launch", f"未知作业 {job_id}")
        if job.state in TERMINAL_JOB_STATES:
            return self._fail(
                at, "launch", f"作业 {job_id} 已终态（{job.state.value}）",
                job=job_id,
            )
        if job.state == JobState.LAUNCHED:
            return self._fail(
                at, "launch", f"作业 {job_id} 已经开工", job=job_id
            )
        if job.latest < at:
            return self._fail(
                at, "launch",
                f"已超过最迟开工秒点 {job.latest}，预留须撤销",
                job=job_id,
            )
        missing = self.why_not_ready(job_id)
        if missing:
            return self._fail(
                at, "launch",
                f"作业 {job_id} 未拿齐相容的一组执行机会，不能开工",
                job=job_id,
                data={"missing": missing},
            )
        # 全部岗位必须持同一次有效确认窗口
        for post in job.posts.values():
            if post.state != PostState.OFFERED or post.offer is None:
                return self._fail(
                    at, "launch",
                    f"岗位 {post.role} 没有有效预约", job=job_id,
                )
            if post.offer.until < at:
                return self._fail(
                    at, "launch",
                    f"岗位 {post.role} 的窗口已在 {post.offer.until} 到期",
                    job=job_id,
                )
        assignment: dict[str, str] = {}
        for post in job.posts.values():
            post.state = PostState.ASSIGNED
            assignment[post.role] = post.agent_id  # type: ignore[assignment]
        job.state = JobState.LAUNCHED
        job.reservation = {
            role: (post.agent_id, post.offer.until)  # type: ignore[union-attr]
            for role, post in job.posts.items()
        }
        job.notes.append(f"{at}: 批准开工，预约岗位 {assignment}")
        return Receipt(
            at=at, kind="launch", ok=True, job=job_id,
            message=f"作业 {job_id} 批准开工：{assignment}",
            data={"assignment": assignment},
        )

    def _find_post(self, job: Job, agent_id: str) -> Optional[Post]:
        for post in job.posts.values():
            if post.agent_id == agent_id:
                return post
        return None

    def report_launched(self, at: int, job_id: str, agent_id: str,
                        epoch: Optional[int] = None) -> Receipt:
        job = self._job(job_id)
        if job is None:
            return self._fail(
                at, "launched", f"未知作业 {job_id}，迟到通知忽略",
                stale=True,
            )
        post = self._find_post(job, agent_id)
        if post is None or epoch is not None and epoch != post.epoch:
            return self._fail(
                at, "launched",
                f"{agent_id} 对 {job_id} 的开工通知不属于当前世代，忽略",
                job=job_id, stale=True,
            )
        if post.state == PostState.LAUNCHED:
            return Receipt(
                at=at, kind="launched", ok=True, job=job_id,
                message=f"{agent_id} 已在运行（幂等回执）",
            )
        if post.state != PostState.ASSIGNED:
            return self._fail(
                at, "launched",
                f"{agent_id} 的岗位当前为 {post.state.value}，"
                "开工通知与岗位状态不符，按迟到通知忽略",
                job=job_id, stale=True,
            )
        post.state = PostState.LAUNCHED
        post.epoch += 1
        post.ever_launched = True
        return Receipt(
            at=at, kind="launched", ok=True, job=job_id,
            message=f"{agent_id} 已实际开始 {job_id}/{post.role}（世代 {post.epoch}）",
        )

    # --------------------------------------------------------------- 抢占

    def preemption_check(self, job_id: str) -> dict[str, Any]:
        """抢占前核对：哪些岗位确实可停、共同检查点是否成立。"""
        job = self._job(job_id)
        if job is None:
            return {"error": f"未知作业 {job_id}"}
        running, stoppable, promised, unstarted, held = [], [], [], [], []
        for post in job.posts.values():
            item = {"role": post.role, "agent": post.agent_id,
                    "state": post.state.value}
            if post.state == PostState.LAUNCHED:
                running.append(item)
                stoppable.append(item)
            elif post.state == PostState.PAUSE_PENDING:
                promised.append(item)
            elif post.state in {PostState.ASSIGNED, PostState.OFFERED}:
                unstarted.append(item)
            elif post.state == PostState.HELD:
                held.append(item)
        checkpoints = {
            p.role: p.checkpoint
            for p in job.posts.values()
            if p.ever_launched
        }
        versions = {cp for cp in checkpoints.values() if cp is not None}
        launched_count = sum(1 for p in job.posts.values() if p.ever_launched)
        common = (
            next(iter(versions))
            if len(versions) == 1 and len(versions) == launched_count
            else None
        )
        return {
            "job": job_id,
            "can_pause": job.can_pause,
            "running": running,
            "stoppable": stoppable,
            "promised_not_stopped": promised,
            "unstarted_holds": unstarted,
            "held": held,
            "checkpoints": checkpoints,
            "common_checkpoint": common,
            "decision_needed": job.state == JobState.PAUSED
            and job.common_checkpoint is None,
        }

    def request_interrupt(self, at: int, job_id: str) -> Receipt:
        job = self._job(job_id)
        if job is None:
            return self._fail(at, "interrupt", f"未知作业 {job_id}")
        if job.state == JobState.PAUSING:
            return Receipt(
                at=at, kind="interrupt", ok=True, job=job_id,
                message="抢占请求已在进行中",
                data=self.preemption_status(job_id),
            )
        if job.state != JobState.LAUNCHED:
            return self._fail(
                at, "interrupt",
                f"作业 {job_id} 状态为 {job.state.value}，无法抢占",
                job=job_id,
            )
        if not job.can_pause:
            return self._fail(
                at, "interrupt",
                f"作业 {job_id} 声明不可暂停，抢占被拒绝",
                job=job_id,
            )
        job.state = JobState.PAUSING
        job.interrupt_log.append((at, "运营提出抢占/暂停请求"))
        released: list[str] = []
        for post in job.posts.values():
            if post.state == PostState.LAUNCHED:
                post.state = PostState.PAUSE_PENDING
                job.interrupt_log.append(
                    (at, f"{post.agent_id} 答应暂停 {post.role}，等待实际停下")
                )
            elif post.state in {PostState.ASSIGNED, PostState.OFFERED}:
                # 从未实际启动的预留直接释放
                released.append(f"{post.role}@{post.agent_id}")
                post.state = PostState.WAITING
                post.agent_id = None
                post.offer = None
        job.interrupt_log.append(
            (at, f"未实际启动的预留释放：{released or '无'}")
        )
        self._finalize_pause_if_done(at, job)
        return Receipt(
            at=at, kind="interrupt", ok=True, job=job_id,
            message=(
                f"已请求暂停 {job_id}；"
                f"等待 {len(job.posts_in(PostState.PAUSE_PENDING))} 个岗位实际停下"
            ),
            data=self.preemption_status(job_id),
        )

    def confirm_paused(self, at: int, job_id: str, agent_id: str,
                       checkpoint: Optional[str],
                       epoch: Optional[int] = None) -> Receipt:
        job = self._job(job_id)
        if job is None:
            return self._fail(
                at, "paused", f"未知作业 {job_id}，迟到通知忽略", stale=True
            )
        post = self._find_post(job, agent_id)
        if post is None or (epoch is not None and epoch != post.epoch):
            return self._fail(
                at, "paused",
                f"{agent_id} 对 {job_id} 的暂停通知不属于当前世代，忽略",
                job=job_id, stale=True,
            )
        if post.state == PostState.PAUSED:
            return Receipt(
                at=at, kind="paused", ok=True, job=job_id,
                message=f"{agent_id} 的暂停确认已登记（幂等）",
            )
        if post.state != PostState.PAUSE_PENDING:
            return self._fail(
                at, "paused",
                f"{agent_id} 的岗位当前为 {post.state.value}，"
                "并未答应暂停，通知按迟到/无效处理",
                job=job_id, stale=True,
            )
        post.state = PostState.PAUSED
        post.checkpoint = checkpoint
        post.paused_at = at
        job.interrupt_log.append(
            (at, f"{agent_id} 实际停下 {post.role}，检查点={checkpoint!r}，槽位释放")
        )
        self._finalize_pause_if_done(at, job)
        receipt = Receipt(
            at=at, kind="paused", ok=True, job=job_id,
            message=f"{agent_id} 已实际暂停 {job_id}/{post.role}",
            data=self.preemption_status(job_id),
        )
        # 槽位释放后，等待中的其它作业（或本作业恢复）可能可以补预约
        self._emit_holds(at, receipt)
        return receipt

    def _finalize_pause_if_done(self, at: int, job: Job) -> None:
        if job.state != JobState.PAUSING:
            return
        if job.any_post(PostState.PAUSE_PENDING, PostState.LAUNCHED):
            return
        launched = [p for p in job.posts.values() if p.ever_launched]
        if not launched:
            # 没有任何端点真正启动过：作业回到队列，无需检查点处置
            for post in job.posts.values():
                post.state = PostState.WAITING
                post.agent_id = None
                post.offer = None
            job.state = JobState.QUEUED
            job.interrupt_log.append((at, "无实际启动端点，作业重新排队"))
            return
        # None 检查点不可接续：必须所有已启动岗位都上报了同一个非空版本
        versions = {p.checkpoint for p in launched}
        if (len(versions) == 1 and None not in versions):
            job.common_checkpoint = next(iter(versions))
            job.state = JobState.PAUSED
            job.interrupt_log.append(
                (at, f"各岗位检查点一致（{job.common_checkpoint}），可共同接续")
            )
        else:
            job.common_checkpoint = None
            job.state = JobState.PAUSED
            job.interrupt_log.append(
                (at, "仅保存单方状态或检查点缺失，等待运营明确处置："
                "restart（重新开始）或 hold（保留暂不可恢复）")
            )

    def decide(self, at: int, job_id: str, action: str) -> Receipt:
        """运营对单方检查点暂停作业的明确处置（simcoord 扩展入口）。"""
        job = self._job(job_id)
        if job is None:
            return self._fail(at, "decide", f"未知作业 {job_id}")
        if action not in {"restart", "hold", "abandon"}:
            return self._fail(
                at, "decide", "action 仅支持 restart / hold / abandon",
                job=job_id,
            )
        if job.state not in {JobState.PAUSED, JobState.HELD}:
            return self._fail(
                at, "decide",
                f"作业 {job_id} 状态为 {job.state.value}，无需处置决定",
                job=job_id,
            )
        if action == "hold":
            for post in job.posts_in(PostState.PAUSED):
                post.state = PostState.HELD
            job.state = JobState.HELD
            job.notes.append(f"{at}: 运营决定保留暂不可恢复，槽位继续占用")
            return Receipt(
                at=at, kind="decide", ok=True, job=job_id,
                message="作业保留为暂不可恢复；端点不释放，新作业不可借用",
            )
        if action in {"restart", "abandon"}:
            self._drop_holds_for(job_id)
        # restart / abandon：清空单方进度并释放端点
        for post in job.posts.values():
            post.state = PostState.WAITING
            post.agent_id = None
            post.offer = None
            post.checkpoint = None
            post.paused_at = None
        job.common_checkpoint = None
        if action == "abandon":
            job.state = JobState.ABANDONED
            job.notes.append(f"{at}: 运营放弃作业")
            message = "作业已放弃，端点全部释放"
        else:
            job.state = JobState.QUEUED
            job.notes.append(f"{at}: 运营决定重新开始（fresh），先前进度作废")
            message = "作业已重新排队，将从零开始；端点全部释放"
        receipt = Receipt(at=at, kind="decide", ok=True, job=job_id,
                          message=message)
        self._emit_holds(at, receipt)
        return receipt

    # ---------------------------------------------------------------- 恢复

    def resume(self, at: int, job_id: str, *,
               checkpoint: Optional[str] = None,
               fresh: bool = False) -> Receipt:
        job = self._job(job_id)
        if job is None:
            return self._fail(at, "resume", f"未知作业 {job_id}")
        # 新一轮恢复/重启都要允许重新发留槽请求
        self._drop_holds_for(job_id)
        if fresh:
            if job.state not in {JobState.PAUSED, JobState.HELD}:
                return self._fail(
                    at, "resume",
                    f"作业 {job_id} 状态为 {job.state.value}，不能 fresh 恢复",
                    job=job_id,
                )
            for post in job.posts.values():
                post.state = PostState.WAITING
                post.agent_id = None
                post.offer = None
                post.checkpoint = None
                post.paused_at = None
            job.common_checkpoint = None
            job.resume_checkpoint = None
            job.waiting_reason = None
            job.state = JobState.QUEUED
            job.notes.append(f"{at}: 明确 fresh 恢复，放弃先前进度")
            receipt = Receipt(
                at=at, kind="resume", ok=True, job=job_id,
                message="作业已重新排队，从零开始",
            )
            self._emit_holds(at, receipt)
            return receipt
        if job.state != JobState.PAUSED:
            return self._fail(
                at, "resume",
                f"作业 {job_id} 状态为 {job.state.value}，无法按检查点恢复",
                job=job_id,
            )
        if job.common_checkpoint is None:
            return self._fail(
                at, "resume",
                "只有单方检查点，不能声称共同接续；请先由运营 decide",
                job=job_id,
            )
        if checkpoint != job.common_checkpoint:
            return self._fail(
                at, "resume",
                f"声明检查点 {checkpoint!r} 与共同检查点 "
                f"{job.common_checkpoint!r} 不一致",
                job=job_id,
            )
        job.resume_checkpoint = checkpoint
        blockers = self._resume_blockers(job)
        if blockers:
            job.state = JobState.WAITING_RESUME
            job.waiting_reason = "；".join(blockers)
            receipt = Receipt(
                at=at, kind="resume", ok=False, job=job_id,
                message="恢复保持等待：相容且有权读取检查点的端点尚未凑齐",
                data={"blockers": blockers,
                      "basis": self.resume_basis(job_id)},
            )
            self._emit_holds(at, receipt)
            return receipt
        job.state = JobState.WAITING_RESUME
        job.waiting_reason = None
        receipt = Receipt(
            at=at, kind="resume", ok=True, job=job_id,
            message="恢复请求成立，等待各代理重新确认同版本窗口",
            data={"basis": self.resume_basis(job_id)},
        )
        self._emit_holds(at, receipt)
        return receipt

    def _resume_blockers(self, job: Job) -> list[str]:
        checkpoint = job.resume_checkpoint
        blockers: list[str] = []
        extra: dict[str, int] = {}
        for role in job.roles:
            options = [
                a for a in self._free_agents_for(job, role, checkpoint)
                if extra.get(a.id, 0) < a.slots - self._occupied_slots(a.id)
            ]
            if not options:
                readable = [
                    a.id for a in self._agents.values()
                    if a.can_serve(role, job.format, job.site)
                ]
                denied = [
                    a.id for a in self._agents.values()
                    if a.can_serve(role, job.format, job.site)
                    and checkpoint not in a.can_read
                ]
                if denied:
                    blockers.append(
                        f"岗位 {role}：代理 {denied} 格式相近但无权读取 "
                        f"检查点 {checkpoint}"
                    )
                elif readable:
                    blockers.append(f"岗位 {role}：相容代理均无空闲槽位")
                else:
                    blockers.append(f"岗位 {role}：池中没有相容代理")
            else:
                chosen = options[0]
                extra[chosen.id] = extra.get(chosen.id, 0) + 1
        return blockers

    # ---------------------------------------------------------- 完成与围栏

    def report_completed(self, at: int, job_id: str, agent_id: str,
                         epoch: Optional[int] = None) -> Receipt:
        job = self._job(job_id)
        if job is None:
            return self._fail(
                at, "completed", f"未知作业 {job_id}，迟到完成通知只归过去",
                stale=True,
            )
        post = self._find_post(job, agent_id)
        if post is None or (epoch is not None and epoch != post.epoch):
            return self._fail(
                at, "completed",
                f"{agent_id} 对 {job_id} 的完成通知属于旧世代，资源归属不变",
                job=job_id, stale=True,
            )
        if post.state != PostState.LAUNCHED:
            return self._fail(
                at, "completed",
                f"{agent_id} 的岗位当前为 {post.state.value}，完成通知无效",
                job=job_id, stale=True,
            )
        post.state = PostState.DONE
        if job.all_posts(PostState.DONE):
            job.state = JobState.COMPLETED
            return Receipt(
                at=at, kind="completed", ok=True, job=job_id,
                message=f"作业 {job_id} 全部岗位完成",
            )
        return Receipt(
            at=at, kind="completed", ok=True, job=job_id,
            message=f"{agent_id} 完成 {job_id}/{post.role}，等待其余岗位",
        )

    # ------------------------------------------------------------- 到期扫描

    def _emit_holds(self, at: int, receipt: Optional[Receipt] = None
                    ) -> list[dict[str, Any]]:
        if not self.live:
            return []
        holds = self._schedule(at)
        if receipt is not None:
            receipt.holds.extend(holds)
        return holds

    def _drop_holds_for(self, job_id: str) -> None:
        for key in [k for k in self._active_holds if k[0] == job_id]:
            self._active_holds.pop(key, None)

    def _expire(self, at: int) -> None:
        # 清理留槽请求缓存
        for key in [k for k, until in self._active_holds.items() if until < at]:
            self._active_holds.pop(key, None)

        for job in self._jobs.values():
            if job.state in TERMINAL_JOB_STATES:
                continue
            for post in list(job.posts.values()):
                # 已实际启动（及之后）的端点属于原作业，窗口到期不影响；
                # 已批准但从未回报启动的 ASSIGNED 岗位仍是未启动预留，到期撤回
                if post.state not in {PostState.OFFERED, PostState.ASSIGNED} \
                        or post.offer is None:
                    continue
                if post.offer.until >= at:
                    continue
                role, agent_id = post.role, post.agent_id
                post.agent_id = None
                post.offer = None
                post.state = PostState.WAITING
                job.notes.append(
                    f"{at}: 岗位 {role}@{agent_id} 窗口到期，未启动预留撤销"
                )
            if job.state == JobState.RESERVED and not job.all_posts(
                PostState.OFFERED
            ):
                job.state = JobState.QUEUED
                job.notes.append(f"{at}: 共同预约不再完整，预留撤回")
            if job.state in {JobState.QUEUED, JobState.RESERVED} \
                    and job.latest < at:
                for post in job.posts.values():
                    if post.state == PostState.OFFERED:
                        post.state = PostState.WAITING
                        post.agent_id = None
                        post.offer = None
                job.state = JobState.CANCELLED
                job.notes.append(f"{at}: 超过最迟开工秒点 {job.latest}，作业取消")

    # ------------------------------------------------------- live 实时调度

    def _schedule(self, at: int) -> list[dict[str, Any]]:
        """为队列中可行的作业向合成端发出留槽请求。"""
        if not self.live:
            return []
        emitted: list[dict[str, Any]] = []
        for job in self._queue_order():
            if job.state not in {
                JobState.QUEUED, JobState.WAITING_RESUME, JobState.PAUSED
            }:
                continue
            # 只有声明过共同检查点恢复的暂停作业才主动补预约
            if job.state == JobState.PAUSED and job.resume_checkpoint is None:
                continue
            checkpoint = job.resume_checkpoint
            for role in job.roles:
                post = job.posts[role]
                if post.state not in {PostState.WAITING, PostState.PAUSED}:
                    continue
                for agent in self._free_agents_for(job, role, checkpoint):
                    key = (job.id, role, agent.id)
                    if key in self._active_holds:
                        continue
                    # 发请求前同样过公平闸门
                    ok, _ = self._fairness_gate(job, agent.id)
                    if not ok:
                        continue
                    until = at + self.hold_ttl
                    self._active_holds[key] = until
                    emitted.append({
                        "job": job.id, "role": role,
                        "agent": agent.id, "until": until,
                    })
                    break
        return emitted

    # --------------------------------------------------------------- 查询

    def why_not_ready(self, job_id: str) -> list[dict[str, str]]:
        job = self._job(job_id)
        if job is None:
            return [{"problem": f"未知作业 {job_id}"}]
        reasons: list[dict[str, str]] = []
        checkpoint = job.resume_checkpoint
        for role in job.roles:
            post = job.posts[role]
            # PAUSED 岗位的槽位已释放，恢复时需要重新凑齐
            if post.state in OCCUPYING and post.agent_id:
                continue
            compatible = [
                a for a in self._agents.values()
                if a.can_serve(role, job.format, job.site)
            ]
            if not compatible:
                reasons.append({
                    "role": role,
                    "problem": "池中没有同试验域、同格式且支持该角色的代理",
                })
                continue
            denied = [
                a.id for a in compatible
                if checkpoint is not None and checkpoint not in a.can_read
            ]
            free = [
                a.id for a in compatible
                if self._occupied_slots(a.id) < a.slots
                and (checkpoint is None or checkpoint in a.can_read)
            ]
            if checkpoint is not None and not free:
                reasons.append({
                    "role": role,
                    "problem": f"相容代理 {[a.id for a in compatible]} 中，"
                    f"{denied} 无权读取检查点 {checkpoint}，其余无空槽",
                })
            elif not free:
                blockers = [
                    other.id for other in self._queue_order()
                    if other is not job and not self._feasible(
                        other, {compatible[0].id: 1}
                    )
                ]
                reasons.append({
                    "role": role,
                    "problem": "相容代理均无空闲槽位",
                    "protected_jobs": ",".join(blockers),
                })
            else:
                ok, reason = self._fairness_gate(job, free[0])
                if not ok:
                    reasons.append({"role": role, "problem": reason or "公平闸门"})
        if job.state in {JobState.QUEUED, JobState.RESERVED} and job.latest < self._now:
            reasons.append({"problem": f"已超过最迟开工秒点 {job.latest}"})
        return reasons

    def reservation_status(self, job_id: str) -> dict[str, Any]:
        job = self._job(job_id)
        if job is None:
            return {"error": f"未知作业 {job_id}"}
        windows = {}
        states = set()
        for role, post in job.posts.items():
            states.add(post.state.value)
            if post.offer is not None:
                windows[role] = {
                    "agent": post.agent_id,
                    "until": post.offer.until,
                    "seconds_left": max(0, post.offer.until - self._now),
                    "confirmed_at": post.offer.confirmed_at,
                }
        offered = len(job.posts_in(PostState.OFFERED))
        if job.state == JobState.RESERVED:
            status = "active"
        elif offered:
            status = "partial"
        elif job.state in TERMINAL_JOB_STATES:
            status = "closed"
        else:
            status = "none"
        same_window = (
            len({(w["agent"], w["until"]) for w in windows.values()}) <= 1
            and bool(windows)
        )
        return {
            "job": job_id,
            "status": status,
            "job_state": job.state.value,
            "confirmed_roles": offered,
            "total_roles": len(job.roles),
            "windows": windows,
            "post_states": sorted(states),
            "same_confirmed_window": same_window,
            "latest": job.latest,
            "notes": list(job.notes),
        }

    def preemption_status(self, job_id: str) -> dict[str, Any]:
        job = self._job(job_id)
        if job is None:
            return {"error": f"未知作业 {job_id}"}
        pending = [
            {"role": p.role, "agent": p.agent_id}
            for p in job.posts_in(PostState.PAUSE_PENDING)
        ]
        phase = {
            JobState.QUEUED: "none",
            JobState.RESERVED: "none",
            JobState.LAUNCHED: "running",
            JobState.PAUSING: "stopping",
            JobState.PAUSED: "paused",
            JobState.HELD: "held_unrecoverable",
            JobState.WAITING_RESUME: "resume_waiting",
            JobState.COMPLETED: "closed",
            JobState.CANCELLED: "closed",
            JobState.ABANDONED: "closed",
        }[job.state]
        return {
            "job": job_id,
            "phase": phase,
            "can_pause": job.can_pause,
            "promised_not_stopped": pending,
            "slots_still_occupied": [
                {"role": p.role, "agent": p.agent_id, "state": p.state.value}
                for p in job.posts.values() if p.state in OCCUPYING
            ],
            "common_checkpoint": job.common_checkpoint,
            "decision_needed": job.state == JobState.PAUSED
            and job.common_checkpoint is None,
            "log": list(job.interrupt_log),
        }

    def resume_basis(self, job_id: str) -> dict[str, Any]:
        job = self._job(job_id)
        if job is None:
            return {"error": f"未知作业 {job_id}"}
        per_post = {
            p.role: {
                "agent": p.agent_id,
                "checkpoint": p.checkpoint,
                "state": p.state.value,
            }
            for p in job.posts.values()
        }
        readable: dict[str, list[str]] = {}
        cp = job.common_checkpoint or job.resume_checkpoint
        if cp is not None:
            for role in job.roles:
                readable[role] = [
                    a.id for a in self._agents.values()
                    if a.can_serve(role, job.format, job.site)
                    and cp in a.can_read
                    and self._occupied_slots(a.id) < a.slots
                ]
        return {
            "job": job_id,
            "common_checkpoint": job.common_checkpoint,
            "requested_checkpoint": job.resume_checkpoint,
            "per_post_checkpoints": per_post,
            "readable_free_agents": readable,
            "fresh_allowed": job.state in {JobState.PAUSED, JobState.HELD},
            "waiting_reason": job.waiting_reason,
            "blockers": (
                self._resume_blockers(job)
                if job.state == JobState.WAITING_RESUME else []
            ),
        }

    def inspect(self, job_id: str) -> dict[str, Any]:
        job = self._job(job_id)
        if job is None:
            return {"error": f"未知作业 {job_id}"}
        return {
            "job": job_id,
            "state": job.state.value,
            "priority": job.priority,
            "waited_seconds": max(0, self._now - job.submitted_at),
            "latest": job.latest,
            "can_pause": job.can_pause,
            "posts": {
                role: {
                    "state": post.state.value,
                    "agent": post.agent_id,
                    "epoch": post.epoch,
                    "ever_launched": post.ever_launched,
                    "checkpoint": post.checkpoint,
                    "offer_until": post.offer.until if post.offer else None,
                }
                for role, post in job.posts.items()
            },
            "common_checkpoint": job.common_checkpoint,
            "waiting_reason": job.waiting_reason,
            "why_not_ready": self.why_not_ready(job_id),
            "reservation": self.reservation_status(job_id),
            "preemption": self.preemption_status(job_id),
            "resume_basis": self.resume_basis(job_id),
            "notes": list(job.notes),
        }

    def pool_snapshot(self) -> dict[str, Any]:
        return {
            agent.id: {
                "site": agent.site,
                "roles": sorted(agent.roles),
                "formats": sorted(agent.formats),
                "slots": agent.slots,
                "occupied": self._occupied_slots(agent.id),
                "can_read": sorted(agent.can_read),
                "generation": agent.generation,
            }
            for agent in self._agents.values()
        }

    # ----------------------------------------------------------- 重启重放

    def _restart(self, at: int) -> Receipt:
        journal = list(self._journal)
        fresh = Coordinator(
            hold_ttl=self.hold_ttl, aging_step=self.aging_step, live=False
        )
        for message_at, _seq, kind, record in journal:
            fresh.handle(message_at, kind, record)
        # 取回重放后的状态，切回 live 继续服务
        fresh.live = True
        fresh._now = max(at, fresh._now)
        self._agents = fresh._agents
        self._jobs = fresh._jobs
        self._active_holds = fresh._active_holds
        self._agent_generation = fresh._agent_generation
        self._journal = fresh._journal
        self._seq = fresh._seq
        self._now = fresh._now
        self.event_log.append(
            Receipt(at=at, kind="restart", ok=True,
                    message=f"重启完成，已重放 {len(journal)} 条输入消息")
        )
        return Receipt(
            at=at, kind="restart", ok=True,
            message=f"重启完成，已重放 {len(journal)} 条输入消息",
            data={"jobs": {jid: j.state.value for jid, j in self._jobs.items()}},
        )
