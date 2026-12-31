from __future__ import annotations

import stat
from typing import TYPE_CHECKING, Self

import aioboto3
from aiobotocore.config import AioConfig
from aiofiles.pathlib import Path
from botocore.exceptions import BotoCoreError, ClientError

from gift_dataset.atomic import atomic_output

if TYPE_CHECKING:
    from types import TracebackType

    from types_aiobotocore_s3.client import S3Client
    from types_aiobotocore_s3.type_defs import ListObjectsV2RequestTypeDef


class S3Error(Exception):
    """A failed object-store operation. The original error is available as __cause__."""


class S3Store:
    def __init__(
        self,
        bucket: str,
        prefix: str,
        endpoint_url: str | None = None,
        access_key_id: str | None = None,
        secret_access_key: str | None = None,
        region: str | None = None,
    ) -> None:
        self.wrapped_client = aioboto3.Session().client(
            "s3",
            endpoint_url=endpoint_url,
            aws_access_key_id=access_key_id,
            aws_secret_access_key=secret_access_key,
            region_name=region,
            config=AioConfig(
                retries={"max_attempts": 5, "mode": "standard"},
                connect_timeout=10,
                read_timeout=60,
                request_checksum_calculation="when_required",
                response_checksum_validation="when_required",
            ),
        )
        self._client: S3Client | None = None
        self.bucket = bucket
        self.prefix = prefix.strip("/")

    @property
    def client(self) -> S3Client:
        if self._client is None:
            raise S3Error("You can't use s3 client outside the context window")

        return self._client

    async def __aenter__(self) -> Self:
        self._client = await self.wrapped_client.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.wrapped_client.__aexit__(exc_type, exc, tb)
        self._client = None

    def key_for(self, root: Path, path: Path) -> str:
        rel = path.relative_to(root).as_posix()
        return f"{self.prefix}/{rel}" if self.prefix else rel

    async def upload(self, path: Path, key: str) -> None:
        try:
            await self.client.upload_file(str(path), self.bucket, key)
        except (BotoCoreError, ClientError) as exc:
            raise S3Error(f"Upload failed for {key}: {exc}") from exc

    async def download_batch(
        self,
        source: Path,
        destination: Path,
        batch_size: int,
        checkpoint: str | None = None,
    ) -> str | None:
        if not 1 <= batch_size <= 1000:
            raise ValueError("batch_size must be between 1 and 1000")

        prefix = self._source_prefix(source)
        args: ListObjectsV2RequestTypeDef = {
            "Bucket": self.bucket,
            "Prefix": prefix,
            "MaxKeys": batch_size,
        }
        if checkpoint is not None:
            args["ContinuationToken"] = checkpoint

        try:
            page = await self.client.list_objects_v2(**args)
            if "IsTruncated" not in page:
                raise S3Error("S3 listing is missing IsTruncated")
            token = page.get("NextContinuationToken")
            if page["IsTruncated"] and (not token or token == checkpoint):
                raise S3Error(
                    "Truncated listing did not advance the continuation token"
                )

            for obj in page.get("Contents", []):
                key = obj.get("Key")
                if key is None:
                    raise S3Error("Missing snapshot key")
                if not key.endswith(".json.gz"):
                    continue
                size = obj.get("Size")
                if size is None:
                    raise S3Error(f"Missing size for {key}")
                await self._download_snapshot(key, prefix, destination, size)
        except (BotoCoreError, ClientError) as exc:
            raise S3Error(f"Download failed under {prefix}: {exc}") from exc

        return token if page["IsTruncated"] else None

    async def _download_snapshot(
        self, key: str, prefix: str, destination: Path, size: int
    ) -> None:
        if not key.startswith(prefix):
            raise ValueError(f"Key outside requested prefix: {key!r}")
        relative = key[len(prefix) :]
        if any(part in ("", ".", "..") for part in relative.split("/")):
            raise ValueError(f"Unsafe snapshot key: {key!r}")
        dest = destination / relative
        root = await destination.resolve()
        if not (await dest.resolve()).is_relative_to(root):
            raise ValueError(f"Snapshot escapes destination: {key!r}")
        try:
            info = await dest.stat()
        except FileNotFoundError:
            pass
        else:
            if stat.S_ISREG(info.st_mode) and info.st_size == size:
                return
        async with atomic_output(dest) as tmp:
            await self.client.download_file(self.bucket, key, str(tmp))

            if (await tmp.stat()).st_size != size:
                raise S3Error(f"Size mismatch for {key}")

    def _source_prefix(self, source: Path) -> str:
        if source.is_absolute() or ".." in source.parts:
            raise ValueError("source must be relative to the configured prefix")
        parts = [self.prefix, *source.parts]
        prefix = "/".join(part for part in parts if part)
        return f"{prefix}/" if prefix else ""
