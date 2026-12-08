"""乌龙茶萎凋槽特征服务命令行工具。"""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from pathlib import Path
from typing import Sequence

from .pipeline import DEFAULT_CONTRACT_PATH, DEFAULT_CULTIVAR_SEED, TeaWitherFeaturePipeline
from .wither_recovery_journal import (
    CheckpointCadence,
    CheckpointStore,
    WitherRecoveryJournalService,
)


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
    parser.add_argument(
        "--ckpt-dir",
        default=os.environ.get(
            "WITHER_CKPT_DIR",
            str(Path(tempfile.gettempdir()) / "tea_wither_ckpt"),
        ),
        help="断点续跑存档目录（原子滚动落盘）",
    )

    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("demo", help="运行常规多版本萎凋特征流演示")
    sub.add_parser("degraded", help="运行探头断流兜底与未来时间防穿越演示")

    up = sub.add_parser("contract-upgrade", help="升版失水率特征契约并失效下游缓存")
    up.add_argument("spec_file", help="契约升版 JSON 文件")

    sub.add_parser("inspect", help="查看当前契约版本、阶段缓存与特征审计账本")

    ev = sub.add_parser("eval", help="运行特征漂移与防穿越评估")
    ev.add_argument("sample_file", nargs="?", default="wither_stream_mixed.json")

    fr = sub.add_parser("fault-replay", help="注入夜间掉电并输出断点续跑可复查对齐单")
    fr.add_argument("sample_file", nargs="?", default="probe_outage_and_leak.json")
    fr.add_argument(
        "--crash-at",
        type=int,
        nargs="*",
        default=None,
        help="触发模拟掉电的已处理事件数（可多次掉电），默认在半程注入一次",
    )
    fr.add_argument("--interval", type=int, default=32, help="存档节奏：每 N 条事件落盘一次")
    fr.add_argument("--time-budget", type=float, default=3.0, help="单核恢复墙钟预算（秒）")
    fr.add_argument("--memory-budget", type=float, default=64.0, help="恢复内存峰值预算（MB）")
    fr.add_argument("--stream-id", default="wither-night-run", help="存档逻辑流标识")

    bench = sub.add_parser("bench", help="权衡多档存档节奏的恢复跨度、落盘开销与资源占用")
    bench.add_argument("sample_file", nargs="?", default="probe_outage_and_leak.json")
    bench.add_argument(
        "--intervals",
        type=int,
        nargs="*",
        default=[1, 8, 32, 128],
        help="待对比的存档间隔档位",
    )
    bench.add_argument("--stream-id", default="wither-night-bench", help="存档逻辑流标识")
    return parser


def _resolve_sample(sample_file: str) -> Path:
    fpath = Path(sample_file)
    if not fpath.is_file():
        fpath = Path(__file__).resolve().parents[2] / "sample_data" / sample_file
    return fpath


def _build_recovery_service(args: argparse.Namespace, interval: int) -> tuple[
    WitherRecoveryJournalService, Path
]:
    pipe = TeaWitherFeaturePipeline(
        db_file=args.db,
        contract_path=args.contract,
        seed_path=args.seed,
    )
    store = CheckpointStore(args.ckpt_dir)
    service = WitherRecoveryJournalService(
        pipeline=pipe,
        checkpoint_store=store,
        cadence=CheckpointCadence(event_interval=int(interval)),
    )
    return service, Path(args.ckpt_dir)


def main(argv: Sequence[str] | None = None) -> int:
    parser = create_cli_parser()
    args = parser.parse_args(argv)

    if args.action in ("fault-replay", "bench"):
        interval = args.interval if args.action == "fault-replay" else args.intervals[0]
        service, _ = _build_recovery_service(args, interval)
        raw = json.loads(_resolve_sample(args.sample_file).read_text(encoding="utf-8"))

        if args.action == "fault-replay":
            admitted = len(
                [r for r in raw.get("records", []) if isinstance(r, dict) and r.get("trough_id")]
            )
            crash_at = args.crash_at if args.crash_at else [max(1, admitted // 2)]
            report = service.replay_with_crashes(
                stream_id=args.stream_id,
                stream_payload=raw,
                crash_at_events=crash_at,
                time_budget_seconds=float(args.time_budget),
                memory_budget_mb=float(args.memory_budget),
            )
            print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
            return 0 if report.status_code == "RECOVERY_ALIGNED" else 2

        result = service.benchmark_cadence(
            stream_id=args.stream_id,
            stream_payload=raw,
            intervals=tuple(args.intervals),
        )
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0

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
        raw = json.loads(_resolve_sample(args.sample_file).read_text(encoding="utf-8"))
        out = pipe.build_feature_frames(raw)
        print(json.dumps({"drift_eval": out["drift_eval"], "invariant_verified": out["invariant_verified"]}, ensure_ascii=False, indent=2))
        return 0

    parser.print_help()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
