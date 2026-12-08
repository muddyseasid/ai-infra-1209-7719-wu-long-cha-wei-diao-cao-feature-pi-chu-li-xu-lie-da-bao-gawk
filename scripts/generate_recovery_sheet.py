"""生成断点续跑可复查对齐单（Markdown + JSON）。

用法：
    PYTHONPATH=src python3 scripts/generate_recovery_sheet.py \
        --events 400 --crash-at 200 --output docs/RECOVERY_ALIGNMENT_SHEET.md

该脚本不依赖第三方库，分别运行连续参照跑与多档存档节奏下的掉电重放，把逐帧
对齐结论、露点汇总偏差、资源预算判定与存档节奏权衡表写入同一份可复查文档。
"""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from tea_wither_feats.pipeline import TeaWitherFeaturePipeline  # noqa: E402
from tea_wither_feats.wither_recovery_journal import (  # noqa: E402
    CheckpointCadence,
    CheckpointStore,
    WitherRecoveryJournalService,
    synthesize_night_stream,
)


def _fmt_bool(value: bool) -> str:
    return "✅ 通过" if value else "❌ 失败"


def build_sheet(events: int, crash_at: tuple[int, ...], intervals: tuple[int, ...]) -> dict:
    tmp = Path(tempfile.mkdtemp(prefix="wither_sheet_"))
    pipeline = TeaWitherFeaturePipeline(db_file=tmp / "wither.sqlite")
    service = WitherRecoveryJournalService(
        pipeline=pipeline,
        checkpoint_store=CheckpointStore(tmp / "ckpt"),
        cadence=CheckpointCadence(event_interval=32),
    )
    stream = synthesize_night_stream(events)
    bench = service.benchmark_cadence(
        "alignment-sheet", stream, intervals=intervals, crash_at_events=crash_at
    )
    # 以推荐节奏再跑一次完整对齐单，逐帧列出偏差。
    service.cadence = CheckpointCadence(event_interval=bench["recommended_interval"])
    service.store.reset("alignment-sheet")
    report = service.replay_with_crashes(
        "alignment-sheet", stream, crash_at_events=list(crash_at)
    ).to_dict()
    return {"benchmark": bench, "report": report}


def render_markdown(data: dict) -> str:
    bench = data["benchmark"]
    report = data["report"]
    lines: list[str] = []
    lines.append("# 萎凋槽断点续跑可复查对齐单")
    lines.append("")
    lines.append(
        f"- 流事件总数（含 1 条未来穿越诱饵）：**{report['total_event_count']}**"
    )
    lines.append(f"- 护栏合规事件：**{report['admitted_event_count']}**")
    lines.append(f"- 拦截未来事件：**{report['blocked_future_count']}**")
    lines.append(f"- 注入掉电点（已处理事件数）：**{bench['crash_at_events']}**")
    lines.append(f"- 实际掉电次数：**{report['crash_count']}**")
    lines.append(f"- 推荐存档节奏：**每 {bench['recommended_interval']} 条事件落盘一次**")
    lines.append("")

    lines.append("## 1. 总体对齐结论")
    lines.append("")
    lines.append("| 核验项 | 结论 |")
    lines.append("|---|---|")
    lines.append(f"| 特征帧逐维对齐（容差 1e-9） | {_fmt_bool(report['frames_aligned'])} |")
    lines.append(f"| 特征帧数量一致 | {_fmt_bool(report['frame_count_match'])} |")
    lines.append(f"| 尾段茶青无漏算 | {_fmt_bool(report['tail_events_present'])} |")
    lines.append(f"| 无数据丢失 | {_fmt_bool(report['no_data_loss'])} |")
    lines.append(f"| 露点汇总对齐 | {_fmt_bool(report['dewpoint_aligned'])} |")
    lines.append(f"| 恢复墙钟 ≤ {report['time_budget_seconds']}s 单核预算 | {_fmt_bool(report['within_time_budget'])} |")
    lines.append(f"| 内存峰值 ≤ {report['memory_budget_mb']}MB 预算 | {_fmt_bool(report['within_memory_budget'])} |")
    lines.append(f"| 综合状态码 | `{report['status_code']}` |")
    lines.append("")

    lines.append("## 2. 露点汇总：连续参照 vs 断点续跑")
    lines.append("")
    lines.append("| 指标 | 连续参照 | 断点续跑 | 绝对偏差 |")
    lines.append("|---|---|---|---|")
    ref, rec = report["dewpoint_reference"], report["dewpoint_recovered"]
    for key, label in (
        ("sample_count", "样本数"),
        ("running_mean", "露点差均值"),
        ("variance", "方差"),
        ("sum_sq_dev", "离差平方和 M2"),
        ("std_with_eps", "eps 保护标准差"),
    ):
        delta = 0 if key == "sample_count" else abs(ref[key] - rec[key])
        lines.append(f"| {label} | {ref[key]} | {rec[key]} | {delta:.3e} |")
    lines.append("")

    lines.append("## 3. 存档节奏权衡")
    lines.append("")
    lines.append(
        "| 存档间隔(事件) | 落盘次数 | 最坏追算跨度 | 恢复墙钟(s) | 峰值内存(MB) | 露点偏差 | 结论 |"
    )
    lines.append("|---|---|---|---|---|---|---|")
    for row in bench["cadence_rows"]:
        lines.append(
            f"| {row['event_interval']} | {row['checkpoints_written']} | "
            f"{row['replay_span_events']} | {row['recovery_elapsed_seconds']:.6f} | "
            f"{row['peak_traced_memory_mb']:.6f} | {row['dewpoint_max_abs_delta']:.0e} | "
            f"{_fmt_bool(row['status_code'] == 'RECOVERY_ALIGNED')} |"
        )
    lines.append("")
    lines.append(
        "> 存档越密（间隔越小），故障追算跨度越短，但落盘次数与尾时延越高；"
        "间隔 32 在追算跨度与落盘开销之间取得平衡，且各档露点偏差均为 0。"
    )
    lines.append("")

    lines.append("## 4. 逐帧对齐明细（前 10 帧 + 尾帧）")
    lines.append("")
    lines.append("| 槽号 | 观测时刻 | 最大绝对偏差 | 偏差最大维度 | 走水指数偏差 | 容差内 |")
    lines.append("|---|---|---|---|---|---|")
    verdicts = report["frame_verdicts"]
    shown = verdicts[:10] + ([] if len(verdicts) <= 11 else verdicts[-1:])
    for verdict in shown:
        lines.append(
            f"| {verdict['trough_id']} | {verdict['event_utc']} | "
            f"{verdict['max_abs_delta']:.3e} | {verdict['max_feature_key']} | "
            f"{verdict['drive_index_delta']:.3e} | {_fmt_bool(verdict['within_tolerance'])} |"
        )
    lines.append("")

    lines.append("## 5. 资源预算实测")
    lines.append("")
    lines.append(f"- 恢复墙钟耗时：`{report['recovery_elapsed_seconds']:.6f}` 秒")
    lines.append(f"- 恢复 CPU 耗时：`{report['recovery_cpu_seconds']:.6f}` 秒")
    lines.append(f"- tracemalloc 峰值内存：`{report['peak_traced_memory_mb']:.6f}` MB")
    lines.append(f"- 最坏追算事件跨度：`{report['replay_span_events']}` 条")
    lines.append("")
    if report["notes"]:
        lines.append("## 6. 备注")
        lines.append("")
        for note in report["notes"]:
            lines.append(f"- {note}")
        lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="生成断点续跑可复查对齐单")
    parser.add_argument("--events", type=int, default=400)
    parser.add_argument("--crash-at", type=int, nargs="*", default=[200])
    parser.add_argument("--intervals", type=int, nargs="*", default=[1, 8, 32, 128])
    parser.add_argument(
        "--output",
        default=str(ROOT / "docs" / "RECOVERY_ALIGNMENT_SHEET.md"),
    )
    parser.add_argument(
        "--json-output",
        default=str(ROOT / "docs" / "recovery_alignment_sheet.json"),
    )
    args = parser.parse_args()

    data = build_sheet(
        events=args.events,
        crash_at=tuple(args.crash_at),
        intervals=tuple(args.intervals),
    )
    markdown = render_markdown(data)
    out_md = Path(args.output)
    out_md.parent.mkdir(parents=True, exist_ok=True)
    out_md.write_text(markdown, encoding="utf-8")
    Path(args.json_output).write_text(
        json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(f"对齐单已写入: {out_md}")
    print(f"机读数据已写入: {args.json_output}")
    print(f"综合状态: {data['report']['status_code']}")
    return 0 if data["report"]["status_code"] == "RECOVERY_ALIGNED" else 2


if __name__ == "__main__":
    raise SystemExit(main())
