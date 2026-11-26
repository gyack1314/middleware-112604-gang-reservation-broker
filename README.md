# 结对仿真作业的成组预留与检查点抢占

角色 ref、test、single 是软件仿真岗位。任意已有 checkpoint 仍需实际对应代理可读。

## 输入消息

每个 JSONL 文件是一段独立输入记录。每行包括整数秒点 at、消息名称 kind 与对象 record。at 代表中间件收到消息的时刻，同一秒内按行序提交。业务时间和对应回执引用写在 record 中。

- **agent**　id、site、roles、formats、slots 与 can_read。
- **job**　id、roles、format、priority、latest、site 和 can_pause。
- **offer**　代理实际上为 job/role 留出窗口，until 是保留到的秒点。
- **launch**　作业申请开始。 只有全部岗位持同一次已确证的共同预约才可开工。报告过 launched 的岗位要等其真实暂停或终结才能重新分派。
- **interrupt**　运行方提出抢占或暂停 job。
- **paused**　agent 报按 job 的实际暂停，checkpoint 可空。
- **resume**　作业要求接着实际检查点继续，或指定 fresh 明确放弃先前进度。
- **inspect**　按 job 查询。
- **restart**　模拟中间件重启。
- **launched**　代理回报自己确实开始指定 job。

## 示例

- partial-pause-and-urgent.jsonl
- resume-needs-access.jsonl

## 读取演练资料

运行环境为 Python 3.11，只使用标准库。在根目录运行以下命令可核对文件格式及读取接口。

    python3 scenario_reader.py examples
    python3 -m unittest discover -v

资料读取器会按文件统计各类参与方消息的数量。演练记录只描述各参与方交给系统的输入。
