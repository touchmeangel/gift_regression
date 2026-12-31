import json

from aiofiles.pathlib import Path

from gift_dataset import config
from gift_dataset.atomic import atomic_output
from gift_dataset.s3 import S3Store


async def parse(batch_size: int) -> None:
    if not config.S3_BUCKET:
        raise RuntimeError("GIFTS_COLLECT_S3_BUCKET is required for parsing")

    destination = config.DOWNLOAD_BATCH_DIR
    progress = destination / "checkpoint.json"
    checkpoint: str | None = None
    try:
        contents = await progress.read_text(encoding="utf-8")
    except FileNotFoundError:
        pass
    else:
        state: object = json.loads(contents)
        if (
            not isinstance(state, dict)
            or not isinstance(state.get("checkpoint"), str)
            or not state["checkpoint"]
        ):
            raise ValueError(f"Invalid checkpoint in {progress}")
        checkpoint = state["checkpoint"]

    async with S3Store(
        config.S3_BUCKET,
        config.S3_PREFIX,
        config.S3_ENDPOINT_URL,
        config.S3_ACCESS_KEY_ID,
        config.S3_SECRET_ACCESS_KEY,
        config.S3_REGION,
    ) as s3:
        checkpoint = await s3.download_batch(
            Path(config.SOURCE_PORTALS) / "actions",
            destination,
            batch_size,
            checkpoint=checkpoint,
        )
    if checkpoint is None:
        await progress.unlink(missing_ok=True)
        return

    async with atomic_output(progress) as tmp:
        await tmp.write_text(json.dumps({"checkpoint": checkpoint}), encoding="utf-8")
