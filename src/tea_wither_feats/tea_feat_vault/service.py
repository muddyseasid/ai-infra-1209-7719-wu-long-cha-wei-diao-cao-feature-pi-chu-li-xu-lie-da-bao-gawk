"""乌龙茶失水率特征契约管理服务：拓扑环检、乐观锁升版与下游失效传播。"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from ..wither_journal_db import WitherJournalDB, canonical_contract_hash
from .contracts import (
    DOWNSTREAM_INVALIDATED_STAGES,
    ContractCycleError,
    ContractSpecError,
    WitherContractRevision,
    WitherFeatureContract,
)


class TeaFeatVaultService:
    """管理失水率分箱契约与探头阈值的拓扑校验、版本升版及缓存失效广播。"""

    def __init__(self, db: WitherJournalDB) -> None:
        self.db = db

    @staticmethod
    def topological_sort_feature_dag(dag: dict[str, list[str] | tuple[str, ...]]) -> tuple[str, ...]:
        """对特征派生依赖图执行三色 DFS，检出环路并输出显式环路径。"""
        state: dict[str, int] = {}  # 0=未访, 1=栈中, 2=已完成
        stack: list[str] = []
        order: list[str] = []

        def visit(node: str) -> None:
            st = state.get(node, 0)
            if st == 1:
                idx = stack.index(node)
                raise ContractCycleError(tuple(stack[idx:] + [node]))
            if st == 2:
                return
            state[node] = 1
            stack.append(node)
            for dep in dag.get(node, ()):
                if dep == node:
                    raise ContractCycleError((node, node))
                visit(dep)
            stack.pop()
            state[node] = 2
            order.append(node)

        for key in sorted(dag.keys()):
            if state.get(key, 0) == 0:
                visit(key)
        return tuple(order)

    @staticmethod
    def _validate_bounds(pair: Any, name: str) -> tuple[float, float]:
        if not isinstance(pair, (list, tuple)) or len(pair) != 2:
            raise ContractSpecError(f"{name} 必须为二元上下界")
        low, high = float(pair[0]), float(pair[1])
        if low >= high:
            raise ContractSpecError(f"{name} 下界必须严格小于上界: [{low}, {high}]")
        return low, high

    def validate_contract_dict(self, raw: dict[str, Any], revision: int = 1) -> WitherFeatureContract:
        contract_id = str(raw.get("contract_id", "")).strip()
        if not contract_id:
            raise ContractSpecError("contract_id 不能为空")

        schema_gen = str(raw.get("schema_generation", "v2")).strip()
        if schema_gen not in {"v1", "v2", "v3"}:
            raise ContractSpecError(f"不支持的契约代次: {schema_gen}")

        raw_bins = raw.get("moisture_loss_bins")
        if not isinstance(raw_bins, (list, tuple)) or len(raw_bins) < 2:
            raise ContractSpecError("moisture_loss_bins 至少包含两个递增边界点")
        bins = tuple(float(b) for b in raw_bins)
        for i in range(len(bins) - 1):
            if bins[i] >= bins[i + 1]:
                raise ContractSpecError(f"失水率分箱边界必须严格递增: {bins}")

        temp_bounds = self._validate_bounds(raw.get("temp_bounds_c"), "temp_bounds_c")
        hum_bounds = self._validate_bounds(raw.get("humidity_bounds_pct"), "humidity_bounds_pct")
        air_bounds = self._validate_bounds(raw.get("airflow_bounds_mps"), "airflow_bounds_mps")

        ood_limit = float(raw.get("probe_ood_z_limit", 3.5))
        if ood_limit <= 0.0:
            raise ContractSpecError("probe_ood_z_limit 必须大于 0")
        conf_temp = float(raw.get("probe_confidence_temp", 1.25))
        if conf_temp <= 0.0:
            raise ContractSpecError("probe_confidence_temp 必须大于 0")
        eps = float(raw.get("welford_eps", 1e-8))
        if eps <= 0.0:
            raise ContractSpecError("welford_eps 必须大于 0")

        raw_dag = raw.get("feature_dag") or {}
        if not isinstance(raw_dag, dict):
            raise ContractSpecError("feature_dag 必须为邻接字典")
        clean_dag: dict[str, tuple[str, ...]] = {
            str(k): tuple(str(d) for d in v) for k, v in raw_dag.items()
        }
        topo = self.topological_sort_feature_dag(clean_dag)

        return WitherFeatureContract(
            contract_id=contract_id,
            revision=revision,
            schema_generation=schema_gen,
            moisture_loss_bins=bins,
            temp_bounds_c=temp_bounds,
            humidity_bounds_pct=hum_bounds,
            airflow_bounds_mps=air_bounds,
            probe_ood_z_limit=ood_limit,
            probe_confidence_temp=conf_temp,
            welford_eps=eps,
            feature_dag=clean_dag,
            topo_order=topo,
        )

    def ensure_initialized(self, policy_file: str | Path) -> WitherContractRevision:
        raw = json.loads(Path(policy_file).read_text(encoding="utf-8"))
        cid = str(raw.get("contract_id", "oolong_wither_contract")).strip()
        existing = self.db.fetch_contract(cid)
        if existing is not None:
            contract = self.validate_contract_dict(existing["spec"], revision=existing["revision"])
            return WitherContractRevision(
                contract=contract,
                config_hash=existing["config_hash"],
                committed_at=existing["committed_at"],
                invalidated_stages=(),
            )
        return self.upgrade_contract(raw, expected_revision=0)

    def upgrade_contract(
        self,
        raw_spec: dict[str, Any],
        expected_revision: int | None = None,
    ) -> WitherContractRevision:
        cid = str(raw_spec.get("contract_id", "")).strip()
        if not cid:
            raise ContractSpecError("contract_id 不能为空")

        existing = self.db.fetch_contract(cid)
        if expected_revision is None:
            if "expected_revision" in raw_spec and raw_spec["expected_revision"] is not None:
                expected_revision = int(raw_spec["expected_revision"])
            else:
                expected_revision = 0 if existing is None else int(existing["revision"])

        next_rev = 1 if existing is None else existing["revision"] + 1
        validated = self.validate_contract_dict(raw_spec, revision=next_rev)
        saved = self.db.commit_contract_revision(
            contract_id=cid,
            spec=validated.to_dict(),
            expected_revision=expected_revision,
            invalidate_stages=DOWNSTREAM_INVALIDATED_STAGES,
        )
        rebuilt = self.validate_contract_dict(saved["spec"], revision=saved["revision"])
        return WitherContractRevision(
            contract=rebuilt,
            config_hash=saved["config_hash"],
            committed_at=saved["committed_at"],
            invalidated_stages=tuple(saved["invalidated_stages"]),
        )

    def get_current_contract(self, contract_id: str = "oolong_wither_contract") -> WitherContractRevision:
        existing = self.db.fetch_contract(contract_id)
        if existing is None:
            raise ContractSpecError(f"契约 {contract_id} 尚未初始化")
        contract = self.validate_contract_dict(existing["spec"], revision=existing["revision"])
        digest = canonical_contract_hash(contract.to_dict())
        return WitherContractRevision(
            contract=contract,
            config_hash=digest if existing["config_hash"] == digest else existing["config_hash"],
            committed_at=existing["committed_at"],
            invalidated_stages=(),
        )
