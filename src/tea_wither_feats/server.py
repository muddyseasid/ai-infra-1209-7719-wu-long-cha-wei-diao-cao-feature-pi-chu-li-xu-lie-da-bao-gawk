"""乌龙茶萎凋槽特征服务标准库 HTTP JSON API。"""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlparse

from .pipeline import DEFAULT_CONTRACT_PATH, DEFAULT_CULTIVAR_SEED, TeaWitherFeaturePipeline
from .tea_feat_vault import ContractCycleError, ContractSpecError
from .wither_journal_db import RevisionConflictError

API_CATALOG: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "服务健康检查"},
    {"method": "GET", "path": "/routes", "summary": "接口路由目录"},
    {"method": "POST", "path": "/api/contract/upgrade", "summary": "升版失水率特征契约并失效下游缓存"},
    {"method": "POST", "path": "/api/stream/guard", "summary": "执行时间截断并剥离未来成茶评分标签"},
    {"method": "POST", "path": "/api/schema/bridge", "summary": "v1/v2/v3 萎凋契约字段桥接与分箱"},
    {"method": "POST", "path": "/api/stats/welford", "summary": "计算单趟 Welford 温湿统计归约"},
    {"method": "POST", "path": "/api/probe/mux", "summary": "温湿探头断流与漂移三级兜底"},
    {"method": "POST", "path": "/api/features/pack", "summary": "生成全链路萎凋槽推荐特征帧并记录审计"},
    {"method": "GET", "path": "/api/audit/frames", "summary": "查看审计账本与阶段缓存失效状态"},
    {"method": "POST", "path": "/api/eval/drift", "summary": "计算特征 PSI 漂移指标与空集保护报告"},
)


def create_app(
    db_file: str | Path | None = None,
    contract_path: str | Path | None = None,
    seed_path: str | Path | None = None,
) -> Callable[[str, str, dict[str, Any] | None], tuple[int, dict[str, Any]]]:
    target_db = db_file or os.environ.get(
        "WITHER_DB_PATH",
        str(Path(tempfile.gettempdir()) / "tea_wither_http.sqlite"),
    )
    pipe = TeaWitherFeaturePipeline(
        db_file=target_db,
        contract_path=contract_path or DEFAULT_CONTRACT_PATH,
        seed_path=seed_path or DEFAULT_CULTIVAR_SEED,
    )

    def dispatch(
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
    ) -> tuple[int, dict[str, Any]]:
        endpoint = urlparse(path).path.rstrip("/") or "/"
        verb = method.upper()
        body = payload or {}

        try:
            if verb == "GET" and endpoint == "/healthz":
                rev = pipe.vault.get_current_contract()
                return 200, {
                    "status": "ok",
                    "service": "tea_wither_feats",
                    "contract_revision": rev.contract.revision,
                    "schema_generation": rev.contract.schema_generation,
                    "config_hash": rev.config_hash,
                    "storage_backend": "memory" if pipe.db.degraded_to_memory else "sqlite_wal",
                }

            if verb == "GET" and endpoint == "/routes":
                return 200, {"routes": list(API_CATALOG)}

            if verb == "GET" and endpoint == "/api/audit/frames":
                return 200, pipe.inspect_audit()

            if verb == "POST" and endpoint == "/api/contract/upgrade":
                return 200, pipe.upgrade_contract(body)

            if verb == "POST" and endpoint == "/api/stream/guard":
                rev = pipe.vault.get_current_contract()
                guarded = pipe.stream_guard.guard_stream(body, feature_dag=rev.contract.feature_dag)
                return 200, {
                    "batch_id": guarded.batch_id,
                    "cutoff_utc": guarded.cutoff_utc,
                    "admitted_ids": [e.trough_id for e in guarded.admitted],
                    "blocked_future": [
                        {"trough_id": b.trough_id, "reason_code": b.reason_code}
                        for b in guarded.blocked_future
                    ],
                }

            if verb == "POST" and endpoint == "/api/schema/bridge":
                rev = pipe.vault.get_current_contract()
                guarded = pipe.stream_guard.guard_stream(body, feature_dag=rev.contract.feature_dag)
                bridged = pipe.schema_bridge.bridge_batch(
                    guarded.admitted, contract=rev.contract, config_hash=rev.config_hash
                )
                return 200, {
                    "config_hash": bridged.config_hash,
                    "target_generation": bridged.target_generation,
                    "records": [r.to_dict() for r in bridged.records],
                }

            if verb == "POST" and endpoint == "/api/stats/welford":
                series = [float(x) for x in body.get("values", [])]
                fname = str(body.get("feature_key", "trough_temp_c"))
                stat = pipe.welford_stat.accumulate_series(fname, series)
                return 200, stat.to_dict()

            if verb == "POST" and endpoint == "/api/probe/mux":
                rev = pipe.vault.get_current_contract()
                guarded = pipe.stream_guard.guard_stream(body, feature_dag=rev.contract.feature_dag)
                bridged = pipe.schema_bridge.bridge_batch(
                    guarded.admitted, contract=rev.contract, config_hash=rev.config_hash
                )
                muxed = pipe.probe_mux.resolve_batch(
                    bridged.records,
                    contract=rev.contract,
                    baseline_book=pipe.cultivar_book,
                    config_hash=rev.config_hash,
                )
                return 200, {
                    "config_hash": muxed.config_hash,
                    "outage_count": muxed.outage_count,
                    "ood_alert_count": muxed.ood_alert_count,
                    "items": [it.to_dict() for it in muxed.items],
                }

            if verb == "POST" and endpoint == "/api/features/pack":
                return 200, pipe.build_feature_frames(body)

            if verb == "POST" and endpoint == "/api/eval/drift":
                out = pipe.build_feature_frames(body)
                return 200, out["drift_eval"]

            return 404, {"error": "ENDPOINT_NOT_FOUND", "path": endpoint, "method": verb}

        except RevisionConflictError as exc:
            return 409, {"error": "REVISION_CONFLICT", "detail": str(exc)}
        except ContractCycleError as exc:
            return 422, {"error": "CYCLIC_FEATURE_DAG", "cycle": list(exc.cycle_path), "detail": str(exc)}
        except (ContractSpecError, ValueError, KeyError) as exc:
            return 400, {"error": "BAD_FEATURE_REQUEST", "detail": str(exc)}

    return dispatch


def run_server(host: str = "0.0.0.0", port: int = 8000, db_file: str | Path | None = None) -> None:
    router = create_app(db_file=db_file)

    class WitherHTTPHandler(BaseHTTPRequestHandler):
        def _reply_json(self, status_code: int, payload: dict[str, Any]) -> None:
            encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:  # noqa: N802
            status, body = router("GET", self.path, None)
            self._reply_json(status, body)

        def do_POST(self) -> None:  # noqa: N802
            size = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(size) if size > 0 else b"{}"
            try:
                body = json.loads(raw.decode("utf-8")) if raw else {}
            except json.JSONDecodeError as exc:
                self._reply_json(400, {"error": "MALFORMED_JSON", "detail": str(exc)})
                return
            status, res = router("POST", self.path, body)
            self._reply_json(status, res)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    httpd = ThreadingHTTPServer((host, port), WitherHTTPHandler)
    try:
        httpd.serve_forever()
    finally:
        httpd.server_close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="乌龙茶萎凋槽特征服务 HTTP API")
    parser.add_argument("--host", default=os.environ.get("WITHER_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("WITHER_PORT", "8000")))
    parser.add_argument("--db", default=os.environ.get("WITHER_DB_PATH"))
    args = parser.parse_args(argv)
    run_server(host=args.host, port=args.port, db_file=args.db)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
