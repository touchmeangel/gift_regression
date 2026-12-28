from __future__ import annotations

import gzip
import json
import logging
import os
from datetime import UTC, datetime
from pathlib import Path
from tempfile import NamedTemporaryFile

from pydantic import JsonValue

from gifts_collect.s3 import S3Error, S3Store

log = logging.getLogger(__name__)
DATE_FOLDER_PREFIX = "date="


def date_folder(date: datetime) -> str:
    return f"{DATE_FOLDER_PREFIX}{date:%Y-%m-%d}"


class RawStore:
    def __init__(self, root: Path, source: str) -> None:
        self.root = root
        self.source = source

    def write(
        self, endpoint: str, payload: JsonValue, fetched_at: datetime | None = None
    ) -> Path:
        ts = fetched_at or datetime.now(UTC)
        stamp = f"{ts:%Y%m%dT%H%M%S_%f}Z"
        path = self.root / self.source / endpoint / date_folder(ts) / f"{stamp}.json.gz"
        path.parent.mkdir(parents=True, exist_ok=True)
        envelope = {
            "schema_version": 1,
            "source": self.source,
            "endpoint": endpoint,
            "fetched_at": ts.isoformat(),
            "payload": payload,
        }
        data = gzip.compress(
            json.dumps(envelope, ensure_ascii=False, separators=(",", ":")).encode(
                "utf-8"
            )
        )
        file = NamedTemporaryFile(dir=path.parent, delete=False)
        tmp = Path(file.name)
        try:
            with file:
                file.write(data)
                file.flush()
                os.fsync(file.fileno())
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)
        return path

    def sync_pending(self, uploader: S3Store, max_files: int = 500) -> tuple[int, int]:
        if max_files <= 0:
            return 0, 0
        uploaded = failed = 0
        for path in sorted(self.root.rglob("*.json.gz")):
            key = uploader.key_for(self.root, path)
            try:
                uploader.upload(path, key)
            except S3Error as e:
                failed += 1
                log.warning("%s", e)
                if failed >= 3:
                    break
                continue
            path.unlink()
            uploaded += 1
            if uploaded >= max_files:
                break
        return uploaded, failed
