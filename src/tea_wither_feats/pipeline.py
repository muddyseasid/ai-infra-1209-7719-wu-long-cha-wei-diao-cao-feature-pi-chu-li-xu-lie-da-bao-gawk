"""乌龙茶萎凋槽特征版本兼容与探头兜底编排管线。"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from .dewpoint_welford_stat import DewpointWelfordStatService
from .leaf_schema_bridge import LeafSchemaBridgeService
from .oolong_feat_audit import OolongFeatAuditService
from .probe_outage_mux import ProbeOutageMuxService
from .tea_drift_eval import TeaDriftEvalService
from .tea_feat_vault import TeaFeatVaultService
from .trough_batch_pack import TroughBatchPackService
from .wither_journal_db import WitherJournalDB
from .wither_stream_guard import WitherStreamGuardService

ROOT_DIR = Path(__file__).resolve().parents[2]
DEFAULT_CONTRACT_PATH = ROOT_DIR / "configs" / "wither_policy.json"
DEFAULT_CULTIVAR_SEED = ROOT_DIR / "configs" / "wither_seed.json"


class TeaWitherFeaturePipeline:
    """串联 8 个萎凋特征子包完成防穿越截断、契约桥接、探头兜底与特征帧审计。"""

    def __init__(
        self,
        db_file: str | Path = "/tmp/tea_wither.sqlite",
        contract_path: str | Path | None = None,
        seed_path: str | Path | None = None,
    ) -> None:
        self.contract_path = Path(contract_path or os.environ.get("WITHER_POLICY_PATH", DEFAULT_CONTRACT_PATH))
        self.seed_path = Path(seed_path or os.environ.get("WITHER_SEED_PATH", DEFAULT_CULTIVAR_SEED))
        self.db = WitherJournalDB(db_file)

        self.vault = TeaFeatVaultService(self.db)
        self.stream_guard = WitherStreamGuardService()
        self.schema_bridge = LeafSchemaBridgeService(self.db)
        self.welford_stat = DewpointWelfordStatService()
        self.probe_mux = ProbeOutageMuxService(self.db)
        self.batch_pack = TroughBatchPackService(self.welford_stat)
        self.audit = OolongFeatAuditService(self.db)
        self.drift_eval = TeaDriftEvalService()

        self.cultivar_book = self.welford_stat.load_cultivar_book(self.seed_path)
        self.vault.ensure_initialized(self.contract_path)

    def build_feature_frames(
        self,
        stream_payload: dict[str, Any],
        contract_id: str = "oolong_wither_contract",
    ) -> dict[str, Any]:
        contract_rev = self.vault.get_current_contract(contract_id=contract_id)
        contract = contract_rev.contract

        guarded = self.stream_guard.guard_stream(
            stream_payload,
            feature_dag=contract.feature_dag,
        )
        bridged = self.schema_bridge.bridge_batch(
            guarded.admitted,
            contract=contract,
            config_hash=contract_rev.config_hash,
        )
        muxed = self.probe_mux.resolve_batch(
            bridged.records,
            contract=contract,
            baseline_book=self.cultivar_book,
            config_hash=contract_rev.config_hash,
        )
        packed = self.batch_pack.pack_batch(
            batch_id=guarded.batch_id,
            sensors=muxed.items,
            contract=contract,
            baseline_book=self.cultivar_book,
            config_hash=contract_rev.config_hash,
        )

        audit_entry = self.audit.record_feature_batch(
            bundle=packed,
            contract_rev=contract_rev,
            future_blocked_count=len(guarded.blocked_future),
            outage_count=muxed.outage_count,
            ood_alert_count=muxed.ood_alert_count,
        )
        drift_summary = self.drift_eval.evaluate_frames(
            packed.frames,
            num_moisture_bins=max(1, len(contract.moisture_loss_bins) - 1),
        )

        return {
            "audit": audit_entry.to_dict(),
            "contract_revision": contract.revision,
            "schema_generation": contract.schema_generation,
            "config_hash": contract_rev.config_hash,
            "invariant_verified": packed.invariant_verified,
            "frames": [frame.to_dict() for frame in packed.frames],
            "future_blocked": [
                {
                    "trough_id": b.trough_id,
                    "event_utc": b.event_utc,
                    "cutoff_utc": b.cutoff_utc,
                    "reason_code": b.reason_code,
                    "detail": b.detail,
                }
                for b in guarded.blocked_future
            ],
            "drift_eval": drift_summary.to_dict(),
            "stage_recomputed": {
                "leaf_schema_bridge": bridged.recomputed,
                "probe_outage_mux": muxed.recomputed,
            },
        }

    def upgrade_contract(self, spec_payload: dict[str, Any]) -> dict[str, Any]:
        rev = self.vault.upgrade_contract(spec_payload)
        return {
            "contract_id": rev.contract.contract_id,
            "revision": rev.contract.revision,
            "schema_generation": rev.contract.schema_generation,
            "config_hash": rev.config_hash,
            "committed_at": rev.committed_at,
            "invalidated_stages": list(rev.invalidated_stages),
        }

    def inspect_audit(self, contract_id: str = "oolong_wither_contract") -> dict[str, Any]:
        rev = self.vault.get_current_contract(contract_id=contract_id)
        snap = self.audit.build_ledger_snapshot(rev)
        return {
            "active_contract_id": snap.active_contract_id,
            "active_revision": snap.active_revision,
            "active_config_hash": snap.active_config_hash,
            "ledger_total": snap.ledger_total,
            "stale_ledger_count": snap.stale_ledger_count,
            "stage_caches": list(snap.stage_caches),
            "recent_entries": list(snap.recent_entries),
        }

    def run_sample_json(self, filename: str) -> dict[str, Any]:
        sample_file = ROOT_DIR / "sample_data" / filename
        payload = json.loads(sample_file.read_text(encoding="utf-8"))
        return self.build_feature_frames(payload)
