"""Command line entry point: ``python -m partition_fsm.cli <scenario.json>``."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import List, Optional

from .engine import run_file
from .report import render_json, render_text


REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_EXAMPLE = REPO_ROOT / "examples" / "concurrent_ddl.json"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m partition_fsm.cli",
        description=(
            "离线分区 attach/detach 状态机与恢复器：回放场景事件，"
            "输出每个时间片的可查询分区集合、重复行、缺失分区和回滚顺序。"
            "不连接数据库。"
        ),
    )
    parser.add_argument(
        "scenario",
        nargs="?",
        help="场景 JSON 路径；缺省使用 examples/concurrent_ddl.json",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="输出机器可读 JSON（默认输出中文文本报告）",
    )
    parser.add_argument(
        "--list-examples",
        action="store_true",
        help="列出内置示例场景",
    )
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.list_examples:
        examples_dir = REPO_ROOT / "examples"
        if examples_dir.is_dir():
            for path in sorted(examples_dir.glob("*.json")):
                print(path)
        return 0

    scenario_path = Path(args.scenario) if args.scenario else DEFAULT_EXAMPLE
    if not scenario_path.exists():
        print("场景文件不存在: %s" % scenario_path, file=sys.stderr)
        return 2

    try:
        result = run_file(str(scenario_path))
    except (ValueError, KeyError, json.JSONDecodeError) as exc:
        print("场景解析失败: %s" % exc, file=sys.stderr)
        return 2

    if args.json:
        print(render_json(result))
    else:
        print(render_text(result))
    return 0 if not result.errors else 1


if __name__ == "__main__":
    sys.exit(main())
