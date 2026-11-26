"""把演练记录（JSONL）按到达顺序交给协调器重放，并给出可读结论。

与仓库根目录的 ``scenario_reader.py`` 共用同一套消息校验：
``iter_messages`` 负责格式与顺序，本模块负责把每条消息驱动状态机。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Optional

from .coordinator import SUPPORTED_KINDS, Coordinator, Receipt


def replay_file(path: Path,
                coordinator: Optional[Coordinator] = None
                ) -> tuple[Coordinator, list[Receipt]]:
    """重放单个 JSONL 场景，返回协调器与全部回执。"""
    from scenario_reader import iter_messages

    co = coordinator or Coordinator(live=False)
    receipts: list[Receipt] = []
    for row in iter_messages(path, SUPPORTED_KINDS):
        receipts.append(co.handle(row["at"], row["kind"], row["record"]))
    return co, receipts


def summarize_receipts(co: Coordinator,
                       receipts: list[Receipt]) -> dict[str, Any]:
    """汇总重放结果，突出被拒绝/围栏/等待的决策点。"""
    rejected = [r for r in receipts if not r.ok]
    stale = [r for r in receipts if r.stale]
    jobs = {
        job_id: {
            "state": job.state.value,
            "posts": {
                role: post.state.value for role, post in job.posts.items()
            },
            "common_checkpoint": job.common_checkpoint,
            "waiting_reason": job.waiting_reason,
        }
        for job_id, job in co._jobs.items()
    }
    return {
        "messages": len(receipts),
        "rejected": [
            {"at": r.at, "kind": r.kind, "job": r.job, "message": r.message}
            for r in rejected
        ],
        "stale": [
            {"at": r.at, "kind": r.kind, "message": r.message} for r in stale
        ],
        "jobs": jobs,
        "pool": co.pool_snapshot(),
    }


def format_text(summary: dict[str, Any]) -> str:
    lines = [
        f"共处理 {summary['messages']} 条消息",
        "作业终态：",
    ]
    for job_id, info in summary["jobs"].items():
        posts = "，".join(f"{role}={state}" for role, state in info["posts"].items())
        lines.append(
            f"  - {job_id}: {info['state']}（{posts}）"
            + (f"，共同检查点={info['common_checkpoint']}"
               if info["common_checkpoint"] else "")
            + (f"，等待原因：{info['waiting_reason']}"
               if info["waiting_reason"] else "")
        )
    if summary["rejected"]:
        lines.append("被拒绝的请求：")
        for item in summary["rejected"]:
            lines.append(
                f"  - t={item['at']} {item['kind']} "
                f"{item['job'] or ''}: {item['message']}"
            )
    if summary["stale"]:
        lines.append("按围栏丢弃的迟到通知：")
        for item in summary["stale"]:
            lines.append(
                f"  - t={item['at']} {item['kind']}: {item['message']}"
            )
    lines.append("代理池占用：")
    for agent_id, info in summary["pool"].items():
        lines.append(
            f"  - {agent_id}: {info['occupied']}/{info['slots']} 槽，"
            f"角色 {info['roles']}，可读 {info['can_read']}"
        )
    return "\n".join(lines)


def run_directory(directory: Path, as_json: bool = False) -> str:
    paths = sorted(directory.glob("*.jsonl"))
    if not paths:
        raise ValueError(f"{directory} 下没有 JSONL 场景")
    blocks: list[str] = []
    for path in paths:
        co, receipts = replay_file(path)
        summary = summarize_receipts(co, receipts)
        if as_json:
            blocks.append(json.dumps(
                {"scenario": path.name, **summary},
                ensure_ascii=False, indent=2,
            ))
        else:
            blocks.append(f"== {path.name} ==\n{format_text(summary)}")
    return "\n\n".join(blocks)
