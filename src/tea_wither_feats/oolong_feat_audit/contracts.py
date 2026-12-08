"""萎凋特征审计记录与原子导出结果契约。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class FeatureAuditEntry:
    """单次特征构帧审计条目。"""

    batch_id: str
    contract_id: str
    revision: int
    config_hash: str
    frame_count: int
    fallback_count: int
    future_blocked_count: int
    ood_alert_count: int
    stale_flag: bool
    storage_backend: str
    audit_codes: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "contract_id": self.contract_id,
            "revision": self.revision,
            "config_hash": self.config_hash,
            "frame_count": self.frame_count,
            "fallback_count": self.fallback_count,
            "future_blocked_count": self.future_blocked_count,
            "ood_alert_count": self.ood_alert_count,
            "stale_flag": self.stale_flag,
            "storage_backend": self.storage_backend,
            "audit_codes": list(self.audit_codes),
        }


@dataclass(frozen=True)
class AuditLedgerSnapshot:
    """跨阶段缓存健康度与特征审计账本全览。"""

    active_contract_id: str
    active_revision: int
    active_config_hash: str
    ledger_total: int
    stale_ledger_count: int
    stage_caches: tuple[dict[str, Any], ...]
    recent_entries: tuple[dict[str, Any], ...]


@dataclass(frozen=True)
class AuditExportOutcome:
    """审计账本导出状态，支持不可写父路径降级反馈。"""

    exported: bool
    path: str | None
    reason_code: str | None
    detail: str | None = None
