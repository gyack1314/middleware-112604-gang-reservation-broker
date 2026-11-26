# 结对仿真作业的成组预留与检查点抢占

角色 ref、test、single 是软件仿真岗位。任意已有 checkpoint 仍需实际对应代理可读。

## 输入消息

每个 JSONL 文件是一段独立输入记录。每行包括整数秒点 at、消息名称 kind 与对象 record。at 代表中间件收到消息的时刻，同一秒内按行序提交。业务时间和对应回执引用写在 record 中。

- **agent**　id、site、roles、formats、slots 与 can_read。
- **job**　id、roles、format、priority、latest、site 和 can_pause。
- **offer**　代理实际上为 job/role 留出窗口，until 是保留到的秒点。
- **launch**　作业申请开始。只有全部岗位持同一次已确证的共同预约才可开工。报告过 launched 的岗位要等其真实暂停或终结才能重新分派。
- **interrupt**　运行方提出抢占或暂停 job。
- **paused**　agent 报按 job 的实际暂停，checkpoint 可空。
- **resume**　作业要求接着实际检查点继续，或指定 fresh 明确放弃先前进度。
- **inspect**　按 job 查询。
- **restart**　模拟中间件重启。
- **launched**　代理回报自己确实开始指定 job。

simcoord 额外支持两条仅用于本地合成端的消息：`completed`（代理报完成，可带 epoch）与
`decide`（运营对单方检查点作业给出 `restart`/`hold`/`abandon` 明确处置）。

## 示例

- partial-pause-and-urgent.jsonl
- resume-needs-access.jsonl

## 读取演练资料

运行环境为 Python 3.11，只使用标准库。在根目录运行以下命令可核对文件格式及读取接口。

    python3 scenario_reader.py examples
    python3 -m unittest discover -v

资料读取器会按文件统计各类参与方消息的数量。演练记录只描述各参与方交给系统的输入。

# simcoord 作业中间件

`simcoord/` 在上述输入契约上实现完整协调器，全部执行端均为本地合成对象，不联网。

## 交付的入口

| 运营动作 | 协调器方法（`simcoord.Coordinator`） | 消息/CLI |
| --- | --- | --- |
| 配置代理池（并发、角色、格式、可读检查点） | `register_agent` | `agent` |
| 持续提交作业 | `submit_job` | `job` |
| 预约确认（代理实际留出窗口） | `add_offer` | `offer` |
| 生效开工 / 代理回报实际开始 | `launch` / `report_launched` | `launch` / `launched` |
| 抢占申请与暂停确认 | `request_interrupt` / `confirm_paused` | `interrupt` / `paused` |
| 单方检查点的运营处置 | `decide(action="restart"/"hold"/"abandon")` | `decide`（扩展） |
| 按检查点恢复 / 放弃进度重来 | `resume(checkpoint=...)` / `resume(fresh=True)` | `resume` |
| 完成与重启 | `report_completed` / 内部重放 | `completed`（扩展）/ `restart` |
| 值班查询 | `why_not_ready`、`reservation_status`、`preemption_status`、`resume_basis`、`inspect`、`pool_snapshot` | `inspect` |

任意消息字典也可直接交给 `Coordinator.handle(at, kind, record)`，与 JSONL 重放走同一条代码路径。

## 规则如何落地

1. **成组相容才分配**：作业每个岗位都必须有同试验域（site）、同格式、支持该角色且有空槽的代理；
   `_feasible` 用回溯匹配保证多岗位不会被同一代理超卖。
2. **共同预约才能启动**：只有全部岗位进入 OFFERED 且窗口未到期，`launch` 才批准；缺任一岗位即拒绝并给出原因。
3. **窗口到期只撤未启动预留**：OFFERED/ASSIGNED 且未回报 launched 的岗位到期释放；已 launched 的端点仍属于原作业，
   取消剩余角色不会释放它。
4. **队列排序与公平闸门**：队列按 `优先级 + 等待时长/老化步长`、再按提交顺序排序。外部 offer 若会让更早的
   多岗位成组作业失去凑齐可能，一律拒收——单岗作业拿不走一对组最后的空位；本就不可行的陈旧作业不会无限阻塞别人。
5. **抢占审计**：`preemption_check` 列出确实可停的岗位、答应暂停而未停的岗位与共同检查点是否成立。
   PAUSE_PENDING 岗位继续占槽，新作业不能重复分派；只有 `paused` 真正到达才释放。
6. **共同检查点判定**：所有已实际启动岗位上报同一个非空检查点版本才可共同接续；仅单方状态（或缺失）时作业进入
   等待处置状态，由运营明确 `restart`（重新开始并释放端点）或 `hold`（保留暂不可恢复，槽位继续占用）。
7. **恢复门控**：新角色必须在 `can_read` 中声明能读所要求的检查点版本；格式支持但无权读取时保持
   WAITING_RESUME，对应 offer 也被拒绝，值班查询会列出阻塞岗位。
8. **世代围栏**：每次实际启动岗位 epoch 加一；旧世代的 launched/paused/completed 通知标记 `stale` 并丢弃，
   迟到的旧组完成通知不能取消新组已实际获得的资源。
9. **重启**：`restart` 重放输入日志重建全部状态，世代与岗位状态保持一致。

## 命令行

    # 重放仓库自带演练记录（10 类契约消息）
    python3 -m simcoord replay examples
    # 重放含 simcoord 扩展消息的完整生命周期场景
    python3 -m simcoord replay simcases
    # 按作业打印值班查询快照（为何没拿齐/预留/抢占/恢复起点）
    python3 -m simcoord inspect examples/resume-needs-access.jsonl old
    # 运行内置合成端剧情：reservation / preemption / resume / fairness / fencing
    python3 -m simcoord demo all

## 本地合成端编程接口

```python
from simcoord import Simulation, SyntheticAgent

sim = Simulation()
sim.add_agent(0, SyntheticAgent(id="A", site="lab", roles=["ref"],
                                formats=["v"], slots=1, can_read=["c1"]))
sim.add_agent(0, SyntheticAgent(id="B", site="lab", roles=["test"],
                                formats=["v"], slots=1, can_read=["c1"]))
sim.submit(1, {"id": "j", "roles": ["ref", "test"], "format": "v",
               "priority": 2, "latest": 60, "site": "lab",
               "can_pause": True})
sim.run_until(3)          # 合成端自动回 offer
sim.launch(3, "j")
sim.run_until(4)          # 合成端自动回报 launched
```

## 测试

    python3 -m unittest discover -v          # 含原有演练资料读取器测试
    python3 -m unittest discover -s tests -v # simcoord 22 条规则测试
