"""simcoord —— 结对仿真作业的成组预留、抢占与恢复中间件。

只依赖标准库，全部执行端均为本地合成对象（见 :mod:`simcoord.synthetic`）。

公开入口按运营动作分组：

* 配置代理池： :meth:`Coordinator.register_agent`
* 持续提交作业： :meth:`Coordinator.submit_job`
* 预约确认： :meth:`Coordinator.add_offer`
* 生效开工： :meth:`Coordinator.launch` / :meth:`Coordinator.report_launched`
* 抢占与暂停确认： :meth:`Coordinator.request_interrupt` /
  :meth:`Coordinator.confirm_paused` / :meth:`Coordinator.decide`
* 恢复： :meth:`Coordinator.resume`
* 值班查询： :meth:`Coordinator.inspect` / :meth:`Coordinator.why_not_ready` /
  :meth:`Coordinator.reservation_status` / :meth:`Coordinator.preemption_status` /
  :meth:`Coordinator.resume_basis`

也可以直接把演练记录里的消息字典交给 :meth:`Coordinator.handle`。
"""

from .coordinator import Coordinator, Receipt
from .model import JobState, PostState
from .synthetic import Simulation, SyntheticAgent

__all__ = [
    "Coordinator",
    "Receipt",
    "JobState",
    "PostState",
    "Simulation",
    "SyntheticAgent",
]
