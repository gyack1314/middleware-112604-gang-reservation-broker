"""领域模型：代理（合成执行端）、岗位、预约、作业。

设计要点：

* 代理公布站点（试验域）、可担任角色、支持格式、可读取的检查点版本与并发槽。
* 每个作业由若干岗位组成；岗位在代理确认留出窗口后进入预约，开工后世代
  （epoch）加一，迟到的旧世代通知会被围栏（fencing）拒绝。
* 已暂停岗位释放槽位；若运营决定保留为暂不可恢复（hold），槽位重新被
  该作业占用，任何新作业都拿不到。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class PostState(str, Enum):
    """单个岗位的生命周期。"""

    WAITING = "waiting"            # 还没有代理确认留出窗口
    OFFERED = "offered"            # 代理已确认窗口（已预约，占用槽位）
    ASSIGNED = "assigned"          # 作业批准开工，但该岗尚未回报已实际开始
    LAUNCHED = "launched"          # 代理回报已实际开始，槽位锁定到暂停/终结
    PAUSE_PENDING = "pause_pending"  # 已答应暂停，尚未实际停（不得再分派）
    PAUSED = "paused"              # 已实际暂停并上报检查点，槽位已释放
    HELD = "held"                  # 运营决定保留暂不可恢复，槽位重新占用
    DONE = "done"                  # 代理报告完成


class JobState(str, Enum):
    """作业整体状态。"""

    QUEUED = "queued"                       # 等齐相容的一组执行机会
    RESERVED = "reserved"                   # 各岗位均有同一次有效确认窗口
    LAUNCHED = "launched"                   # 已批准开工（可能还有岗未回报）
    PAUSING = "pausing"                     # 抢占中，等待部分岗位实际停下
    PAUSED = "paused"                       # 可启动岗位全部停下，等待处置
    HELD = "held"                           # 运营保留：暂不可恢复
    WAITING_RESUME = "waiting_resume"       # 恢复请求挂起（例如无权读检查点）
    COMPLETED = "completed"
    CANCELLED = "cancelled"                 # 窗口到期撤预留 / 作业过期
    ABANDONED = "abandoned"                 # 运营明确放弃先前进度（fresh）


# 终态：终态作业不再参与调度
TERMINAL_JOB_STATES = frozenset(
    {JobState.COMPLETED, JobState.CANCELLED, JobState.ABANDONED}
)


@dataclass
class Agent:
    """一个本地合成执行端公布的能力。"""

    id: str
    site: str
    roles: frozenset[str]
    formats: frozenset[str]
    slots: int
    can_read: frozenset[str] = frozenset()
    # 重新登记时保留序列号，便于识别过期通告
    generation: int = 0

    def can_serve(self, role: str, fmt: str, site: str) -> bool:
        return (
            self.site == site
            and role in self.roles
            and fmt in self.formats
        )


@dataclass
class Offer:
    """代理实际上为某作业某岗位留出的窗口记录。"""

    agent_id: str
    role: str
    until: int
    confirmed_at: int


@dataclass
class Post:
    """作业中的一个岗位（role 在同一作业内唯一）。"""

    role: str
    state: PostState = PostState.WAITING
    agent_id: Optional[str] = None
    offer: Optional[Offer] = None
    # 该岗位最近一次“实际开始”所属的世代；每次开工 +1
    epoch: int = 0
    checkpoint: Optional[str] = None
    paused_at: Optional[int] = None
    # 曾经实际开工过：决定取消剩余角色时端点是否仍属于原作业
    ever_launched: bool = False
    note: Optional[str] = None


@dataclass
class Job:
    """一次需要同时拿到一组相容执行机会的作业。"""

    id: str
    roles: tuple[str, ...]
    format: str
    priority: int
    latest: int
    site: str
    can_pause: bool
    submitted_at: int
    state: JobState = JobState.QUEUED
    posts: dict[str, Post] = field(default_factory=dict)
    # 入队序列号，同优先级下保证 FIFO
    seq: int = 0
    # 共同检查点：所有已实际启动岗位上报的检查点版本完全一致时才有值
    common_checkpoint: Optional[str] = None
    # 恢复请求声明要接续的检查点版本
    resume_checkpoint: Optional[str] = None
    # 开工时锁定的预约：role -> (agent_id, until)
    reservation: dict[str, tuple[str, int]] = field(default_factory=dict)
    # 恢复请求挂起的原因（值班查询用）
    waiting_reason: Optional[str] = None
    # 抢占审计轨迹：(时间, 阶段说明)
    interrupt_log: list[tuple[int, str]] = field(default_factory=list)
    # 作业级备注（例如部分撤预留、保留决定）
    notes: list[str] = field(default_factory=list)

    def post(self, role: str) -> Post:
        return self.posts[role]

    def posts_in(self, *states: PostState) -> list[Post]:
        wanted = frozenset(states)
        return [p for p in self.posts.values() if p.state in wanted]

    def all_posts(self, *states: PostState) -> bool:
        wanted = frozenset(states)
        return all(p.state in wanted for p in self.posts.values())

    def any_post(self, *states: PostState) -> bool:
        wanted = frozenset(states)
        return any(p.state in wanted for p in self.posts.values())
