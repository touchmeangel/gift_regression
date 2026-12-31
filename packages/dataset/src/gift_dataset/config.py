from __future__ import annotations

import os

import dotenv
from aiofiles.pathlib import Path

dotenv.load_dotenv()


def telegram_credentials() -> tuple[int, str]:
    api_id = os.getenv("GIFTS_COLLECT_API_ID")
    api_hash = os.getenv("GIFTS_COLLECT_API_HASH")
    if not api_id or not api_hash:
        raise RuntimeError(
            "GIFTS_COLLECT_API_ID and GIFTS_COLLECT_API_HASH are required for Telegram"
        )
    return int(api_id), api_hash


async def ensure_dirs() -> None:
    await DATA_DIR.mkdir(parents=True, exist_ok=True)
    await SESSION_DIR.mkdir(parents=True, exist_ok=True)


DEVICE_MODEL = "gift_dataset"
APP_VERSION = "0.1.0"
SYSTEM_VERSION = "android"

DATA_DIR: Path = Path(os.path.expanduser(os.getenv("GIFTS_COLLECT_DATA_DIR", "./data")))
SESSION_DIR: Path = Path(os.getenv("GIFTS_COLLECT_SESSION_DIR", "./sessions"))

SESSION_PATH: Path = SESSION_DIR / "session.string"
RAW_DIR: Path = DATA_DIR / "raw"
DOWNLOAD_BATCH_DIR: Path = DATA_DIR / "download_batch"

# S3 directory sources
SOURCE_PORTALS = "portals"


def optional_env(name: str) -> str | None:
    return os.getenv(name) or None


S3_BUCKET = optional_env("GIFTS_COLLECT_S3_BUCKET")
S3_ENDPOINT_URL = optional_env("GIFTS_COLLECT_S3_ENDPOINT_URL")
S3_PREFIX = (optional_env("GIFTS_COLLECT_S3_PREFIX") or "raw").strip("/")
S3_ACCESS_KEY_ID = optional_env("GIFTS_COLLECT_S3_ACCESS_KEY_ID")
S3_SECRET_ACCESS_KEY = optional_env("GIFTS_COLLECT_S3_SECRET_ACCESS_KEY")
S3_REGION = optional_env("GIFTS_COLLECT_S3_REGION")
