import os
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from aiofiles.pathlib import Path
from aiofiles.tempfile import TemporaryDirectory


def private_opener(path: str, flags: int) -> int:
    return os.open(path, flags, 0o600)  # owner only read-write


@asynccontextmanager
async def atomic_output(destination: Path) -> AsyncGenerator[Path]:
    """Publish the staged file only when the caller exits successfully."""
    await destination.parent.mkdir(parents=True, exist_ok=True)
    async with TemporaryDirectory(dir=destination.parent) as folder:
        staged = Path(folder) / "pending"
        yield staged
        await staged.replace(destination)
