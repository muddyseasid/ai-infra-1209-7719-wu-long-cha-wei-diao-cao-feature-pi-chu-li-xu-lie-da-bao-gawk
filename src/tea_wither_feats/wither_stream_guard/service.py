"""萎凋流时间截断与 Out-of-Fold 防穿越服务。"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Sequence

from .contracts import (
    FUTURE_LABEL_FIELDS,
    GuardedStreamResult,
    GuardedTroughEvent,
    StrippedFutureEvent,
)


class WitherStreamGuardService:
    """确保特征构帧仅消费 <= cutoff_ts 的历史传感数据并彻底屏蔽未来成茶标签。"""

    @staticmethod
    def parse_iso_epoch(ts_value: str) -> tuple[str, int]:
        raw = str(ts_value or "").strip()
        if not raw:
            raise ValueError("时间戳不能为空")
        normalized = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
        dt = datetime.fromisoformat(normalized)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        utc_dt = dt.astimezone(timezone.utc)
        return utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ"), int(utc_dt.timestamp())

    @staticmethod
    def verify_lineage_acyclic(edges: dict[str, Sequence[str]]) -> tuple[str, ...]:
        """校验流特征血缘图无环，返回拓扑排序。"""
        visited: dict[str, int] = {}
        stack: list[str] = []
        topo: list[str] = []

        def dfs(node: str) -> None:
            st = visited.get(node, 0)
            if st == 1:
                idx = stack.index(node)
                raise ValueError(f"流血缘图存在环路: {' -> '.join(stack[idx:] + [node])}")
            if st == 2:
                return
            visited[node] = 1
            stack.append(node)
            for dep in edges.get(node, ()):
                if dep == node:
                    raise ValueError(f"流血缘图存在自引用: {node} -> {node}")
                dfs(dep)
            stack.pop()
            visited[node] = 2
            topo.append(node)

        for key in sorted(edges.keys()):
            if visited.get(key, 0) == 0:
                dfs(key)
        return tuple(topo)

    def guard_stream(
        self,
        payload: dict[str, Any],
        feature_dag: dict[str, tuple[str, ...]] | None = None,
    ) -> GuardedStreamResult:
        batch_id = str(payload.get("batch_id", "wither-batch-default")).strip() or "wither-batch-default"
        cutoff_norm, cutoff_epoch = self.parse_iso_epoch(str(payload.get("cutoff_utc", "")))
        records = payload.get("records")
        if not isinstance(records, list):
            raise ValueError("records 必须为列表")

        dag_order: tuple[str, ...] = ()
        if feature_dag:
            dag_order = self.verify_lineage_acyclic(feature_dag)

        admitted: list[GuardedTroughEvent] = []
        blocked: list[StrippedFutureEvent] = []

        for row in records:
            if not isinstance(row, dict):
                continue
            tid = str(row.get("trough_id", "")).strip()
            if not tid:
                continue
            ev_norm, ev_epoch = self.parse_iso_epoch(str(row.get("event_utc", "")))
            if ev_epoch > cutoff_epoch:
                blocked.append(
                    StrippedFutureEvent(
                        trough_id=tid,
                        event_utc=ev_norm,
                        cutoff_utc=cutoff_norm,
                        reason_code="FUTURE_LEAK_STRIPPED",
                        detail=f"观测时间 {ev_norm} 晚于推理截断时刻 {cutoff_norm}",
                    )
                )
                continue

            stripped_cols: list[str] = []
            clean_fields: dict[str, Any] = {}
            for k, v in row.items():
                if k in FUTURE_LABEL_FIELDS:
                    stripped_cols.append(k)
                    continue
                clean_fields[k] = v

            admitted.append(
                GuardedTroughEvent(
                    trough_id=tid,
                    room_id=str(row.get("room_id", "ROOM-DEFAULT")).strip() or "ROOM-DEFAULT",
                    cultivar=str(row.get("cultivar", "tieguanyin")).strip().lower() or "tieguanyin",
                    schema_version=str(row.get("schema_version", "v2")).strip().lower() or "v2",
                    event_utc=ev_norm,
                    event_epoch=ev_epoch,
                    raw_fields=clean_fields,
                    quality_target=int(row.get("quality_target", 0)),
                    stripped_future_fields=tuple(sorted(stripped_cols)),
                )
            )

        return GuardedStreamResult(
            batch_id=batch_id,
            cutoff_utc=cutoff_norm,
            cutoff_epoch=cutoff_epoch,
            admitted=tuple(admitted),
            blocked_future=tuple(blocked),
            dag_order=dag_order,
        )

    @staticmethod
    def compute_oof_cultivar_target_rate(
        events: Sequence[GuardedTroughEvent],
        smoothing: float = 2.0,
        prior: float = 0.5,
    ) -> dict[str, float]:
        """对历史合法样本执行 Out-of-Fold 折外茶青良率编码，防目标泄露。"""
        if not events:
            return {}
        by_cultivar_sum: dict[str, int] = {}
        by_cultivar_cnt: dict[str, int] = {}
        for ev in events:
            c = ev.cultivar
            by_cultivar_sum[c] = by_cultivar_sum.get(c, 0) + (1 if ev.quality_target > 0 else 0)
            by_cultivar_cnt[c] = by_cultivar_cnt.get(c, 0) + 1

        oof_scores: dict[str, float] = {}
        for ev in events:
            c = ev.cultivar
            other_cnt = by_cultivar_cnt[c] - 1
            other_pos = by_cultivar_sum[c] - (1 if ev.quality_target > 0 else 0)
            if other_cnt <= 0:
                oof_scores[ev.trough_id] = prior
            else:
                oof_scores[ev.trough_id] = (float(other_pos) + smoothing * prior) / (
                    float(other_cnt) + smoothing
                )
        return oof_scores
