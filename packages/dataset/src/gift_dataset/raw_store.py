from __future__ import annotations

import asyncio
import heapq
import json
import logging
import os
import zlib
from datetime import UTC, datetime

import aiofiles
import aiofiles.os
from aiofiles.pathlib import Path
from pydantic import JsonValue

from gift_dataset.atomic import atomic_output, private_opener
from gift_dataset.s3 import S3Error, S3Store

log = logging.getLogger(__name__)
DATE_FOLDER_PREFIX = "date="


def date_folder(date: datetime) -> str:
    return f"{DATE_FOLDER_PREFIX}{date:%Y-%m-%d}"


_fsync = aiofiles.os.wrap(os.fsync)


async def _pending_files(root: Path, limit: int) -> list[Path]:
    """Keep only the earliest paths, even when the upload backlog is large."""
    candidates: list[Path] = []
    async for path in root.rglob("*.json.gz"):
        candidates.append(path)
        if len(candidates) == 2 * limit:
            candidates = heapq.nsmallest(limit, candidates)
    return heapq.nsmallest(limit, candidates)


WBITS = 16 + zlib.MAX_WBITS
# The 15 (MAX_WBITS) sets the window to 2¹⁵ = 32 KiB
# and the +16 selects the gzip format


class RawStore:
    def __init__(self, root: Path, source: str) -> None:
        self.root = root
        self.source = source

    async def write(
        self, endpoint: str, payload: JsonValue, fetched_at: datetime | None = None
    ) -> Path:
        ts = fetched_at or datetime.now(UTC)
        stamp = f"{ts:%Y%m%dT%H%M%S_%f}Z"
        path = self.root / self.source / endpoint / date_folder(ts) / f"{stamp}.json.gz"
        envelope = {
            "schema_version": 1,
            "source": self.source,
            "endpoint": endpoint,
            "fetched_at": ts.isoformat(),
            "payload": payload,
        }
        data = json.dumps(envelope, ensure_ascii=False, separators=(",", ":")).encode(
            "utf-8"
        )
        compressor = zlib.compressobj(wbits=WBITS)
        async with atomic_output(path) as tmp:
            async with aiofiles.open(tmp, "wb", opener=private_opener) as file:
                chunk_size = 64 * 1024
                for start in range(0, len(data), chunk_size):
                    chunk = await asyncio.to_thread(
                        compressor.compress, data[start : start + chunk_size]
                    )
                    await file.write(chunk)
                await file.write(compressor.flush())
                await file.flush()
                await _fsync(file.fileno())
        return path

    async def sync_pending(
        self, uploader: S3Store, max_files: int = 500, max_fails: int = 3
    ) -> tuple[int, int]:
        if max_files <= 0 or max_fails <= 0:
            return 0, 0
        uploaded = failed = 0
        for path in await _pending_files(self.root, max_files + max_fails - 1):
            key = uploader.key_for(self.root, path)
            try:
                await uploader.upload(path, key)
            except S3Error as e:
                failed += 1
                log.warning("%s", e)
                if failed >= max_fails:
                    break
                continue
            await path.unlink()
            uploaded += 1
            if uploaded >= max_files:
                break
        return uploaded, failed
