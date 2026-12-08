"""萎凋特征契约与探头审计 SQLite WAL 存储层（独立设计表结构与乐观锁）。"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


class RevisionConflictError(RuntimeError):
    """契约修订号乐观锁冲突。"""

    def __init__(self, contract_id: str, expected_rev: int, current_rev: int) -> None:
        self.contract_id = contract_id
        self.expected_rev = expected_rev
        self.current_rev = current_rev
        super().__init__(
            f"契约修订号冲突({contract_id}): expected_rev={expected_rev}, current_rev={current_rev}"
        )


class WitherDbIOError(OSError):
    """SQLite 数据库文件路径不可写异常。"""


def canonical_contract_hash(obj: dict[str, Any]) -> str:
    serialized = json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()[:16]


def iso_utc_stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class WitherJournalDB:
    """持久化特征契约修订、阶段缓存状态与萎凋特征构帧审计账本。"""

    def __init__(self, sqlite_file: str | Path) -> None:
        self.sqlite_file = Path(sqlite_file)
        self.degraded_to_memory = False
        self._in_mem_conn: sqlite3.Connection | None = None
        self._bootstrap_tables()

    def _check_parent_dir(self) -> None:
        parent = self.sqlite_file.parent
        if parent.exists() and not parent.is_dir():
            raise WitherDbIOError(f"父路径被普通文件阻塞: {parent}")
        try:
            parent.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise WitherDbIOError(f"创建数据库目录失败: {exc}") from exc
        if self.sqlite_file.exists() and self.sqlite_file.is_dir():
            raise WitherDbIOError(f"目标路径为目录: {self.sqlite_file}")

    def _connect(self) -> sqlite3.Connection:
        if self.degraded_to_memory:
            if self._in_mem_conn is None:
                self._in_mem_conn = sqlite3.connect(":memory:", check_same_thread=False)
                self._in_mem_conn.row_factory = sqlite3.Row
            return self._in_mem_conn
        self._check_parent_dir()
        try:
            conn = sqlite3.connect(str(self.sqlite_file), timeout=10.0)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            return conn
        except sqlite3.Error as exc:
            raise WitherDbIOError(f"SQLite 连接失败: {exc}") from exc

    @contextmanager
    def write_tx(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            if not self.degraded_to_memory:
                conn.close()

    def _bootstrap_tables(self) -> None:
        try:
            with self.write_tx() as conn:
                self._create_ddl(conn)
        except WitherDbIOError:
            self.degraded_to_memory = True
            with self.write_tx() as conn:
                self._create_ddl(conn)

    @staticmethod
    def _create_ddl(conn: sqlite3.Connection) -> None:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS feat_contracts (
                contract_id TEXT PRIMARY KEY,
                revision INTEGER NOT NULL,
                config_hash TEXT NOT NULL,
                spec_json TEXT NOT NULL,
                committed_at TEXT NOT NULL
            );
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS stage_cache_registry (
                stage_key TEXT PRIMARY KEY,
                contract_hash TEXT NOT NULL,
                is_fresh INTEGER NOT NULL,
                blob_json TEXT NOT NULL,
                refreshed_at TEXT NOT NULL
            );
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS feature_frame_ledger (
                batch_id TEXT PRIMARY KEY,
                contract_id TEXT NOT NULL,
                revision INTEGER NOT NULL,
                config_hash TEXT NOT NULL,
                frame_count INTEGER NOT NULL,
                fallback_count INTEGER NOT NULL,
                stale_flag INTEGER NOT NULL DEFAULT 0,
                frame_summary_json TEXT NOT NULL,
                recorded_at TEXT NOT NULL
            );
            """
        )

    def fetch_contract(self, contract_id: str) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT contract_id, revision, config_hash, spec_json, committed_at "
                "FROM feat_contracts WHERE contract_id = ?",
                (contract_id,),
            ).fetchone()
            if row is None:
                return None
            return {
                "contract_id": row["contract_id"],
                "revision": int(row["revision"]),
                "config_hash": row["config_hash"],
                "spec": json.loads(row["spec_json"]),
                "committed_at": row["committed_at"],
            }
        finally:
            if not self.degraded_to_memory:
                conn.close()

    def commit_contract_revision(
        self,
        contract_id: str,
        spec: dict[str, Any],
        expected_revision: int | None,
        invalidate_stages: tuple[str, ...],
    ) -> dict[str, Any]:
        stamp = iso_utc_stamp()
        with self.write_tx() as conn:
            row = conn.execute(
                "SELECT revision FROM feat_contracts WHERE contract_id = ?",
                (contract_id,),
            ).fetchone()
            if row is None:
                if expected_revision not in (None, 0):
                    raise RevisionConflictError(contract_id, int(expected_revision), 0)
                next_rev = 1
            else:
                cur_rev = int(row["revision"])
                if expected_revision is None or int(expected_revision) != cur_rev:
                    raise RevisionConflictError(
                        contract_id,
                        -1 if expected_revision is None else int(expected_revision),
                        cur_rev,
                    )
                next_rev = cur_rev + 1

            canon = dict(spec)
            canon["contract_id"] = contract_id
            canon["revision"] = next_rev
            cfg_hash = canonical_contract_hash(canon)
            spec_text = json.dumps(canon, ensure_ascii=False, sort_keys=True)
            conn.execute(
                """
                INSERT INTO feat_contracts (contract_id, revision, config_hash, spec_json, committed_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(contract_id) DO UPDATE SET
                    revision = excluded.revision,
                    config_hash = excluded.config_hash,
                    spec_json = excluded.spec_json,
                    committed_at = excluded.committed_at
                """,
                (contract_id, next_rev, cfg_hash, spec_text, stamp),
            )
            for stage in invalidate_stages:
                conn.execute(
                    """
                    INSERT INTO stage_cache_registry (stage_key, contract_hash, is_fresh, blob_json, refreshed_at)
                    VALUES (?, ?, 0, '{}', ?)
                    ON CONFLICT(stage_key) DO UPDATE SET
                        is_fresh = 0,
                        refreshed_at = excluded.refreshed_at
                    """,
                    (stage, cfg_hash, stamp),
                )
            conn.execute(
                "UPDATE feature_frame_ledger SET stale_flag = 1 WHERE contract_id = ? AND config_hash != ?",
                (contract_id, cfg_hash),
            )
            return {
                "contract_id": contract_id,
                "revision": next_rev,
                "config_hash": cfg_hash,
                "spec": canon,
                "committed_at": stamp,
                "invalidated_stages": list(invalidate_stages),
            }

    def fetch_fresh_stage_cache(self, stage_key: str, expected_hash: str) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT contract_hash, is_fresh, blob_json FROM stage_cache_registry WHERE stage_key = ?",
                (stage_key,),
            ).fetchone()
            if row is None:
                return None
            if int(row["is_fresh"]) != 1 or row["contract_hash"] != expected_hash:
                return None
            return json.loads(row["blob_json"])
        finally:
            if not self.degraded_to_memory:
                conn.close()

    def store_stage_cache(self, stage_key: str, contract_hash: str, blob: dict[str, Any]) -> None:
        stamp = iso_utc_stamp()
        serialized = json.dumps(blob, ensure_ascii=False, sort_keys=True)
        with self.write_tx() as conn:
            conn.execute(
                """
                INSERT INTO stage_cache_registry (stage_key, contract_hash, is_fresh, blob_json, refreshed_at)
                VALUES (?, ?, 1, ?, ?)
                ON CONFLICT(stage_key) DO UPDATE SET
                    contract_hash = excluded.contract_hash,
                    is_fresh = 1,
                    blob_json = excluded.blob_json,
                    refreshed_at = excluded.refreshed_at
                """,
                (stage_key, contract_hash, serialized, stamp),
            )

    def inspect_stage_caches(self) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT stage_key, contract_hash, is_fresh, refreshed_at FROM stage_cache_registry ORDER BY stage_key"
            ).fetchall()
            return [
                {
                    "stage_key": r["stage_key"],
                    "contract_hash": r["contract_hash"],
                    "is_fresh": bool(r["is_fresh"]),
                    "refreshed_at": r["refreshed_at"],
                }
                for r in rows
            ]
        finally:
            if not self.degraded_to_memory:
                conn.close()

    def append_frame_ledger(
        self,
        batch_id: str,
        contract_id: str,
        revision: int,
        config_hash: str,
        frame_count: int,
        fallback_count: int,
        summary_payload: dict[str, Any],
    ) -> dict[str, Any]:
        stamp = iso_utc_stamp()
        encoded = json.dumps(summary_payload, ensure_ascii=False, sort_keys=True)
        with self.write_tx() as conn:
            conn.execute(
                """
                INSERT INTO feature_frame_ledger (
                    batch_id, contract_id, revision, config_hash, frame_count, fallback_count, stale_flag, frame_summary_json, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?)
                ON CONFLICT(batch_id) DO UPDATE SET
                    contract_id = excluded.contract_id,
                    revision = excluded.revision,
                    config_hash = excluded.config_hash,
                    frame_count = excluded.frame_count,
                    fallback_count = excluded.fallback_count,
                    stale_flag = 0,
                    frame_summary_json = excluded.frame_summary_json,
                    recorded_at = excluded.recorded_at
                """,
                (batch_id, contract_id, revision, config_hash, frame_count, fallback_count, encoded, stamp),
            )
        return {
            "batch_id": batch_id,
            "contract_id": contract_id,
            "revision": revision,
            "config_hash": config_hash,
            "frame_count": frame_count,
            "fallback_count": fallback_count,
            "stale_flag": False,
            "recorded_at": stamp,
        }

    def query_frame_ledger(self, limit: int = 30) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT batch_id, contract_id, revision, config_hash, frame_count, fallback_count, stale_flag, frame_summary_json, recorded_at "
                "FROM feature_frame_ledger ORDER BY recorded_at DESC, batch_id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [
                {
                    "batch_id": r["batch_id"],
                    "contract_id": r["contract_id"],
                    "revision": int(r["revision"]),
                    "config_hash": r["config_hash"],
                    "frame_count": int(r["frame_count"]),
                    "fallback_count": int(r["fallback_count"]),
                    "stale_flag": bool(r["stale_flag"]),
                    "summary": json.loads(r["frame_summary_json"]),
                    "recorded_at": r["recorded_at"],
                }
                for r in rows
            ]
        finally:
            if not self.degraded_to_memory:
                conn.close()

    def write_atomic_snapshot(self, output_file: str | Path, document: dict[str, Any]) -> dict[str, Any]:
        dest = Path(output_file)
        parent = dest.parent
        if parent.exists() and not parent.is_dir():
            return {"exported": False, "reason_code": "STORAGE_MEMORY_FALLBACK", "detail": f"父路径非目录: {parent}"}
        try:
            parent.mkdir(parents=True, exist_ok=True)
            fd, tmp_path = tempfile.mkstemp(prefix=".wither_", suffix=".tmp", dir=str(parent))
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as fh:
                    json.dump(document, fh, ensure_ascii=False, indent=2)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(tmp_path, dest)
            except Exception:
                if os.path.exists(tmp_path):
                    os.unlink(tmp_path)
                raise
            return {"exported": True, "path": str(dest), "reason_code": None}
        except OSError as exc:
            return {"exported": False, "reason_code": "STORAGE_MEMORY_FALLBACK", "detail": str(exc)}
