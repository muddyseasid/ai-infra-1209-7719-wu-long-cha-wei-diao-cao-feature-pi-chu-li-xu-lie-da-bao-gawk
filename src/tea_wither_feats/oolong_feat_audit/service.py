"""萎凋特征帧审计服务：跨契约版本失效追踪、多阶段缓存检查与原子化快照导出。"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from ..tea_feat_vault.contracts import WitherContractRevision
from ..trough_batch_pack.contracts import TroughFeatureBundle
from ..wither_journal_db import WitherJournalDB, canonical_contract_hash
from .contracts import (
    AuditExportOutcome,
    AuditLedgerSnapshot,
    FeatureAuditEntry,
)


class OolongFeatAuditService:
    """登记每次萎凋特征构帧的探头兜底分布、未来截断数量与契约指纹一致性。"""

    STAGE_CACHE_KEY = "oolong_feat_audit"

    def __init__(self, db: WitherJournalDB) -> None:
        self.db = db

    def record_feature_batch(
        self,
        bundle: TroughFeatureBundle,
        contract_rev: WitherContractRevision,
        future_blocked_count: int,
        outage_count: int,
        ood_alert_count: int,
    ) -> FeatureAuditEntry:
        contract = contract_rev.contract
        active_hash = contract_rev.config_hash
        audit_codes: list[str] = []

        if self.db.degraded_to_memory:
            audit_codes.append("STORAGE_MEMORY_FALLBACK")
        if bundle.config_hash != active_hash:
            audit_codes.append("CONTRACT_HASH_MISMATCH")
        if future_blocked_count > 0:
            audit_codes.append("FUTURE_LEAK_STRIPPED")
        if outage_count > 0:
            audit_codes.append("PROBE_FALLBACK_ACTIVE")
        if ood_alert_count > 0:
            audit_codes.append("OOD_PROBE_ALERT")

        summary_doc = {
            "batch_id": bundle.batch_id,
            "contract_id": contract.contract_id,
            "revision": contract.revision,
            "config_hash": active_hash,
            "future_blocked_count": future_blocked_count,
            "outage_count": outage_count,
            "ood_alert_count": ood_alert_count,
            "invariant_verified": bundle.invariant_verified,
            "frames": [frame.to_dict() for frame in bundle.frames],
            "audit_codes": audit_codes,
        }

        saved = self.db.append_frame_ledger(
            batch_id=bundle.batch_id,
            contract_id=contract.contract_id,
            revision=contract.revision,
            config_hash=active_hash,
            frame_count=len(bundle.frames),
            fallback_count=outage_count,
            summary_payload=summary_doc,
        )

        audit_digest = canonical_contract_hash(
            {"batch_id": bundle.batch_id, "hash": active_hash, "frames": len(bundle.frames)}
        )
        self.db.store_stage_cache(
            self.STAGE_CACHE_KEY,
            active_hash,
            {"last_batch": bundle.batch_id, "audit_digest": audit_digest},
        )

        return FeatureAuditEntry(
            batch_id=saved["batch_id"],
            contract_id=saved["contract_id"],
            revision=saved["revision"],
            config_hash=saved["config_hash"],
            frame_count=saved["frame_count"],
            fallback_count=saved["fallback_count"],
            future_blocked_count=future_blocked_count,
            ood_alert_count=ood_alert_count,
            stale_flag=saved["stale_flag"],
            storage_backend="memory" if self.db.degraded_to_memory else "sqlite_wal",
            audit_codes=tuple(audit_codes),
        )

    def is_audit_stage_fresh(self, expected_hash: str) -> bool:
        return self.db.fetch_fresh_stage_cache(self.STAGE_CACHE_KEY, expected_hash) is not None

    def build_ledger_snapshot(
        self,
        contract_rev: WitherContractRevision,
        limit: int = 25,
    ) -> AuditLedgerSnapshot:
        rows = self.db.query_frame_ledger(limit=limit)
        stale_cnt = sum(1 for r in rows if r["stale_flag"])
        caches = self.db.inspect_stage_caches()
        return AuditLedgerSnapshot(
            active_contract_id=contract_rev.contract.contract_id,
            active_revision=contract_rev.contract.revision,
            active_config_hash=contract_rev.config_hash,
            ledger_total=len(rows),
            stale_ledger_count=stale_cnt,
            stage_caches=tuple(caches),
            recent_entries=tuple(rows),
        )

    def export_audit_bundle(
        self,
        dest_file: str | Path,
        contract_rev: WitherContractRevision,
    ) -> AuditExportOutcome:
        snap = self.build_ledger_snapshot(contract_rev, limit=100)
        doc: dict[str, Any] = {
            "active_contract_id": snap.active_contract_id,
            "active_revision": snap.active_revision,
            "active_config_hash": snap.active_config_hash,
            "ledger_total": snap.ledger_total,
            "stale_ledger_count": snap.stale_ledger_count,
            "stage_caches": list(snap.stage_caches),
            "entries": list(snap.recent_entries),
        }
        outcome = self.db.write_atomic_snapshot(dest_file, doc)
        return AuditExportOutcome(
            exported=bool(outcome["exported"]),
            path=outcome.get("path"),
            reason_code=outcome.get("reason_code"),
            detail=outcome.get("detail"),
        )
