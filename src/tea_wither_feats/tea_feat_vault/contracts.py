"""乌龙茶萎凋契约定义与拓扑校验异常契约。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

DOWNSTREAM_INVALIDATED_STAGES: tuple[str, ...] = (
    "leaf_schema_bridge",
    "probe_outage_mux",
    "oolong_feat_audit",
)


class ContractSpecError(ValueError):
    """契约参数范围或分箱单调性校验失败。"""


class ContractCycleError(ContractSpecError):
    """特征派生依赖拓扑存在自引用或环路。"""

    def __init__(self, cycle_path: tuple[str, ...]) -> None:
        self.cycle_path = cycle_path
        super().__init__(f"特征依赖图存在环路(CYCLIC_FEATURE_DAG): {' -> '.join(cycle_path)}")


@dataclass(frozen=True)
class WitherFeatureContract:
    """萎凋槽特征契约参数、分箱区间、探头界限与特征拓扑图。"""

    contract_id: str
    revision: int
    schema_generation: str
    moisture_loss_bins: tuple[float, ...]
    temp_bounds_c: tuple[float, float]
    humidity_bounds_pct: tuple[float, float]
    airflow_bounds_mps: tuple[float, float]
    probe_ood_z_limit: float
    probe_confidence_temp: float
    welford_eps: float
    feature_dag: dict[str, tuple[str, ...]] = field(default_factory=dict)
    topo_order: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "contract_id": self.contract_id,
            "revision": self.revision,
            "schema_generation": self.schema_generation,
            "moisture_loss_bins": list(self.moisture_loss_bins),
            "temp_bounds_c": list(self.temp_bounds_c),
            "humidity_bounds_pct": list(self.humidity_bounds_pct),
            "airflow_bounds_mps": list(self.airflow_bounds_mps),
            "probe_ood_z_limit": self.probe_ood_z_limit,
            "probe_confidence_temp": self.probe_confidence_temp,
            "welford_eps": self.welford_eps,
            "feature_dag": {k: list(v) for k, v in sorted(self.feature_dag.items())},
        }


@dataclass(frozen=True)
class WitherContractRevision:
    """带全局 config_hash 与失效传播列表的契约快照。"""

    contract: WitherFeatureContract
    config_hash: str
    committed_at: str
    invalidated_stages: tuple[str, ...] = field(default_factory=tuple)
