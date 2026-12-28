from gifts_collect.s3 import S3Store
from gifts_collect import config
import json
from pathlib import Path

SOURCE: Path = Path("portals")

def parse():
    config.ensure_dirs()
    config.DOWNLOAD_BATCH_DIR.mkdir(parents=True, exist_ok=True)
    progress = config.DOWNLOAD_BATCH_DIR / "checkpoint.json"
    
    checkpoint = None
    if progress.exists():
        p = json.loads(progress.read_text(encoding="utf-8"))        
        checkpoint = p["checkpoint"]

    if not config.S3_BUCKET:
        raise RuntimeError("S3_BUCKET is required for parsing")
    
    s3 = S3Store(
        config.S3_BUCKET,
        config.S3_PREFIX,
        config.S3_ENDPOINT_URL,
        config.S3_ACCESS_KEY_ID,
        config.S3_SECRET_ACCESS_KEY,
        config.S3_REGION,
    )
    checkpoint = s3.download_batch(SOURCE / "actions", config.DOWNLOAD_BATCH_DIR, 50, checkpoint=checkpoint)
    if checkpoint is None:
        progress.unlink(missing_ok=True)
        return
    
    progress.write_text(json.dumps({"checkpoint": checkpoint}), encoding="utf-8")