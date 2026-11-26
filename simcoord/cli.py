"""simcoord 命令行入口。

子命令：

* ``replay``   重放演练记录 JSONL/目录，输出每个作业的协调结论
* ``demo``     运行内置本地合成端剧情（预约/抢占/恢复/围栏），打印全过程
* ``inspect``  对单个场景重放后按作业打印值班查询快照
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .coordinator import Coordinator
from .runner import format_text, replay_file, run_directory, summarize_receipts
from .scenarios import build_demo


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m simcoord",
        description="结对仿真作业的成组预留、抢占与恢复中间件（本地合成端）",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    replay_p = sub.add_parser("replay", help="重放 JSONL 演练记录")
    replay_p.add_argument("path", type=Path, help="JSONL 文件或包含场景的目录")
    replay_p.add_argument("--json", action="store_true", help="输出 JSON")

    demo_p = sub.add_parser("demo", help="运行内置合成端剧情")
    demo_p.add_argument(
        "story",
        nargs="?",
        default="all",
        choices=["all", "reservation", "preemption", "resume",
                 "fairness", "fencing"],
    )
    demo_p.add_argument("--json", action="store_true", help="输出 JSON")

    inspect_p = sub.add_parser(
        "inspect", help="重放场景并按作业输出值班查询快照"
    )
    inspect_p.add_argument("file", type=Path)
    inspect_p.add_argument("job")

    args = parser.parse_args(argv)

    if args.command == "replay":
        target: Path = args.path
        if target.is_dir():
            print(run_directory(target, as_json=args.json))
        else:
            co, receipts = replay_file(target)
            summary = summarize_receipts(co, receipts)
            if args.json:
                print(json.dumps(summary, ensure_ascii=False, indent=2))
            else:
                print(format_text(summary))
        return 0

    if args.command == "demo":
        results = build_demo(args.story)
        if args.json:
            print(json.dumps(results, ensure_ascii=False, indent=2))
        else:
            for name, result in results.items():
                print(f"===== 剧情：{name} =====")
                print(result["narrative"])
                print(f"结论：{result['verdict']}\n")
        return 0

    if args.command == "inspect":
        co, _ = replay_file(args.file)
        print(json.dumps(co.inspect(args.job), ensure_ascii=False, indent=2))
        return 0

    parser.error("未知子命令")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
