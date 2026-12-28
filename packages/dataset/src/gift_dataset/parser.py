import json
from pathlib import Path
from tempfile import TemporaryDirectory

from gift_dataset import config
from gift_dataset.s3 import S3Store

SOURCE = Path("portals")


def parse() -> None:
    if not config.S3_BUCKET:
        raise RuntimeError("GIFTS_COLLECT_S3_BUCKET is required for parsing")

    destination = config.DOWNLOAD_BATCH_DIR
    destination.mkdir(parents=True, exist_ok=True)
    progress = destination / "checkpoint.json"
    checkpoint: str | None = None
    if progress.exists():
        state: object = json.loads(progress.read_text(encoding="utf-8"))
        if (
            not isinstance(state, dict)
            or not isinstance(state.get("checkpoint"), str)
            or not state["checkpoint"]
        ):
            raise ValueError(f"Invalid checkpoint in {progress}")
        checkpoint = state["checkpoint"]

    s3 = S3Store(
        config.S3_BUCKET,
        config.S3_PREFIX,
        config.S3_ENDPOINT_URL,
        config.S3_ACCESS_KEY_ID,
        config.S3_SECRET_ACCESS_KEY,
        config.S3_REGION,
    )
    checkpoint = s3.download_batch(
        SOURCE / "actions", destination, 50, checkpoint=checkpoint
    )
    if checkpoint is None:
        progress.unlink(missing_ok=True)
        return

    with TemporaryDirectory(dir=destination) as folder:
        tmp = Path(folder) / "checkpoint.json"
        tmp.write_text(json.dumps({"checkpoint": checkpoint}), encoding="utf-8")
        tmp.replace(progress)
