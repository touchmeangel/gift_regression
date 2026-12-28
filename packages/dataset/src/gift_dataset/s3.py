from __future__ import annotations

from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

import boto3
from boto3.exceptions import Boto3Error
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

if TYPE_CHECKING:
    from mypy_boto3_s3.type_defs import ListObjectsV2RequestTypeDef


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
        self.bucket = bucket
        self.prefix = prefix.strip("/")
        self.client = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            aws_access_key_id=access_key_id,
            aws_secret_access_key=secret_access_key,
            region_name=region,
            config=Config(
                retries={"max_attempts": 5, "mode": "standard"},
                connect_timeout=10,
                read_timeout=60,
                request_checksum_calculation="when_required",
                response_checksum_validation="when_required",
            ),
        )

    def key_for(self, root: Path, path: Path) -> str:
        rel = path.relative_to(root).as_posix()
        return f"{self.prefix}/{rel}" if self.prefix else rel

    def upload(self, path: Path, key: str) -> None:
        try:
            self.client.upload_file(str(path), self.bucket, key)
        except (Boto3Error, BotoCoreError, ClientError) as exc:
            raise S3Error(f"Upload failed for {key}: {exc}") from exc

    def download_batch(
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
            page = self.client.list_objects_v2(**args)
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
                self._download_snapshot(key, prefix, destination, size)
        except (Boto3Error, BotoCoreError, ClientError) as exc:
            raise S3Error(f"Download failed under {prefix}: {exc}") from exc

        return token if page["IsTruncated"] else None

    def _download_snapshot(
        self, key: str, prefix: str, destination: Path, size: int
    ) -> None:
        if not key.startswith(prefix):
            raise ValueError(f"Key outside requested prefix: {key!r}")
        relative = key[len(prefix) :]
        if any(part in ("", ".", "..") for part in relative.split("/")):
            raise ValueError(f"Unsafe snapshot key: {key!r}")
        dest = destination / relative
        if not dest.resolve().is_relative_to(destination.resolve()):
            raise ValueError(f"Snapshot escapes destination: {key!r}")
        if dest.is_file() and dest.stat().st_size == size:
            return
        dest.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=dest.parent) as folder:
            tmp = Path(folder) / "snapshot"
            self.client.download_file(self.bucket, key, str(tmp))

            if tmp.stat().st_size != size:
                raise S3Error(f"Size mismatch for {key}")

            tmp.replace(dest)

    def _source_prefix(self, source: Path) -> str:
        if source.is_absolute() or ".." in source.parts:
            raise ValueError("source must be relative to the configured prefix")
        parts = [self.prefix, *source.parts]
        prefix = "/".join(part for part in parts if part)
        return f"{prefix}/" if prefix else ""
