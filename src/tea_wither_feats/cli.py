"""乌龙茶萎凋槽特征服务命令行工具。"""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from pathlib import Path
from typing import Sequence

from .pipeline import DEFAULT_CONTRACT_PATH, DEFAULT_CULTIVAR_SEED, TeaWitherFeaturePipeline


def create_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="tea-wither-feats",
        description="乌龙茶萎凋槽推荐特征版本兼容与温湿探头兜底 CLI",
    )
    parser.add_argument(
        "--db",
        default=os.environ.get(
            "WITHER_DB_PATH",
            str(Path(tempfile.gettempdir()) / "tea_wither_cli.sqlite"),
        ),
        help="SQLite 审计库文件路径",
    )
    parser.add_argument("--contract", default=str(DEFAULT_CONTRACT_PATH), help="特征契约配置路径")
    parser.add_argument("--seed", default=str(DEFAULT_CULTIVAR_SEED), help="茶青品种基线统计路径")

    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("demo", help="运行常规多版本萎凋特征流演示")
    sub.add_parser("degraded", help="运行探头断流兜底与未来时间防穿越演示")

    up = sub.add_parser("contract-upgrade", help="升版失水率特征契约并失效下游缓存")
    up.add_argument("spec_file", help="契约升版 JSON 文件")

    sub.add_parser("inspect", help="查看当前契约版本、阶段缓存与特征审计账本")

    ev = sub.add_parser("eval", help="运行特征漂移与防穿越评估")
    ev.add_argument("sample_file", nargs="?", default="wither_stream_mixed.json")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = create_cli_parser()
    args = parser.parse_args(argv)
    pipe = TeaWitherFeaturePipeline(
        db_file=args.db,
        contract_path=args.contract,
        seed_path=args.seed,
    )

    if args.action == "demo":
        print(json.dumps(pipe.run_sample_json("wither_stream_mixed.json"), ensure_ascii=False, indent=2))
        return 0

    if args.action == "degraded":
        print(json.dumps(pipe.run_sample_json("probe_outage_and_leak.json"), ensure_ascii=False, indent=2))
        return 0

    if args.action == "contract-upgrade":
        spec = json.loads(Path(args.spec_file).read_text(encoding="utf-8"))
        print(json.dumps(pipe.upgrade_contract(spec), ensure_ascii=False, indent=2))
        return 0

    if args.action == "inspect":
        print(json.dumps(pipe.inspect_audit(), ensure_ascii=False, indent=2))
        return 0

    if args.action == "eval":
        fpath = Path(args.sample_file)
        if not fpath.is_file():
            fpath = Path(__file__).resolve().parents[2] / "sample_data" / args.sample_file
        raw = json.loads(fpath.read_text(encoding="utf-8"))
        out = pipe.build_feature_frames(raw)
        print(json.dumps({"drift_eval": out["drift_eval"], "invariant_verified": out["invariant_verified"]}, ensure_ascii=False, indent=2))
        return 0

    parser.print_help()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
