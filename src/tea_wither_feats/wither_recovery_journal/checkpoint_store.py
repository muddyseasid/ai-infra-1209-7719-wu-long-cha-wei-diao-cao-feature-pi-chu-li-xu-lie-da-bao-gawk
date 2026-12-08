"""高频存档的原子落盘存储层。

每个 ``stream_id`` 对应一组滚动存档文件：

* 写入一律走 ``tempfile + fsync + os.replace``，掉电时要么是完整旧档、要么是完整新档；
* 读取时重算 SHA-256 自校验，半写/被篡改的存档抛 ``CheckpointCorruptionError``，
  恢复流程自动回退到上一序号存档，绝不带病续跑；
* 仅保留最近两版完整存档，控制存档目录占用，避免存档过密拖垮磁盘尾时延。
"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

from .contracts import CHECKPOINT_FORMAT_VERSION, CheckpointDocument


class CheckpointCorruptionError(RuntimeError):
    """存档文件缺失字段、版本不符或校验和失败。"""


class CheckpointStore:
    """以文件系统为介质的原子滚动存档仓库（纯标准库）。"""

    PREFIX = "wither_ckpt"
    SUFFIX = ".json"
    RETAIN_VERSIONS = 2

    def __init__(self, base_dir: str | Path) -> None:
        self.base_dir = Path(base_dir)
        self.base_dir.mkdir(parents=True, exist_ok=True)

    def _path_for(self, stream_id: str, sequence: int) -> Path:
        safe = "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in stream_id)
        return self.base_dir / f"{self.PREFIX}.{safe}.{sequence:08d}{self.SUFFIX}"

    def _glob_paths(self, stream_id: str) -> list[Path]:
        safe = "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in stream_id)
        return sorted(self.base_dir.glob(f"{self.PREFIX}.{safe}.*{self.SUFFIX}"))

    def persist(self, document: CheckpointDocument) -> Path:
        if document.format_version != CHECKPOINT_FORMAT_VERSION:
            raise CheckpointCorruptionError(
                f"拒绝写入未知存档版本: {document.format_version}"
            )
        target = self._path_for(document.stream_id, document.sequence)
        payload = document.to_dict()
        fd, tmp_path = tempfile.mkstemp(
            prefix=f".{self.PREFIX}.", suffix=".tmp", dir=str(self.base_dir)
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(payload, fh, ensure_ascii=False, sort_keys=True)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, target)
        except Exception:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            raise
        self._prune_old_versions(document.stream_id, keep=document.sequence)
        return target

    @staticmethod
    def _read_and_verify(path: Path) -> CheckpointDocument:
        try:
            raw = path.read_text(encoding="utf-8")
            doc = json.loads(raw)
        except (OSError, json.JSONDecodeError) as exc:
            raise CheckpointCorruptionError(f"存档无法解析: {path.name}: {exc}") from exc
        required = (
            "stream_id",
            "format_version",
            "sequence",
            "config_hash",
            "content_sha256",
            "segments",
            "processed_event_count",
        )
        missing = [key for key in required if key not in doc]
        if missing:
            raise CheckpointCorruptionError(f"存档缺少关键字段 {missing}: {path.name}")
        expected = str(doc["content_sha256"])
        body = {k: v for k, v in doc.items() if k != "content_sha256"}
        actual = CheckpointDocument.digest_payload(body)
        if actual != expected:
            raise CheckpointCorruptionError(
                f"存档校验和不一致: {path.name} expected={expected} actual={actual}"
            )
        try:
            return CheckpointDocument.from_dict(doc)
        except (KeyError, ValueError, TypeError) as exc:
            raise CheckpointCorruptionError(f"存档内容结构损坏: {path.name}: {exc}") from exc

    def load_latest(self, stream_id: str) -> CheckpointDocument | None:
        """读取最新可用存档；若最新档损坏则逐级回退，全部损坏返回 None。"""
        paths = list(reversed(self._glob_paths(stream_id)))
        for path in paths:
            try:
                return self._read_and_verify(path)
            except CheckpointCorruptionError:
                # 隔离坏档后继续尝试更早的完整存档
                continue
        return None

    def load_latest_strict(self, stream_id: str) -> CheckpointDocument:
        latest = self.load_latest(stream_id)
        if latest is None:
            raise CheckpointCorruptionError(f"流 {stream_id} 不存在可用存档")
        return latest

    def verify_newest(self, stream_id: str) -> CheckpointDocument:
        """严格校验最新存档本身（不做旧档回退），用于巡检与对抗测试。"""
        paths = self._glob_paths(stream_id)
        if not paths:
            raise CheckpointCorruptionError(f"流 {stream_id} 不存在存档文件")
        return self._read_and_verify(paths[-1])

    def _prune_old_versions(self, stream_id: str, keep: int) -> None:
        paths = self._glob_paths(stream_id)
        stale = paths[: max(0, len(paths) - self.RETAIN_VERSIONS)]
        for path in stale:
            try:
                path.unlink()
            except OSError:
                pass

    def list_sequences(self, stream_id: str) -> list[int]:
        seqs: list[int] = []
        for path in self._glob_paths(stream_id):
            token = path.stem.split(".")[-1]
            try:
                seqs.append(int(token))
            except ValueError:
                continue
        return sorted(seqs)

    def reset(self, stream_id: str) -> int:
        removed = 0
        for path in self._glob_paths(stream_id):
            try:
                path.unlink()
                removed += 1
            except OSError:
                pass
        return removed
