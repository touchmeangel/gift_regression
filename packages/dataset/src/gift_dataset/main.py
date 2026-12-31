import argparse
import asyncio
import logging
import os
import sys
import time

from aiofiles.pathlib import Path
from aiofiles.tempfile import NamedTemporaryFile

from gift_dataset.auth_ui import AuthCancelled, AuthError, ensure_session
from gift_dataset.collector import collect
from gift_dataset.config import DATA_DIR, SESSION_DIR
from gift_dataset.parser import parse
from gift_dataset.s3 import S3Error

log = logging.getLogger("gift_dataset")


def setup_logging() -> None:
    if sys.stderr.isatty():
        from rich.console import Console
        from rich.logging import RichHandler

        handler: logging.Handler = RichHandler(
            console=Console(stderr=True), show_path=False, rich_tracebacks=True
        )
        handler.setFormatter(logging.Formatter("%(message)s"))
    else:
        handler = logging.StreamHandler()
        fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
        fmt.converter = time.gmtime
        handler.setFormatter(fmt)
    logging.basicConfig(level=logging.INFO, handlers=[handler])
    logging.getLogger("pyrogram").setLevel(logging.WARNING)


async def check_writable(path: Path) -> None:
    try:
        await path.mkdir(parents=True, exist_ok=True)
        async with NamedTemporaryFile(dir=path):
            pass
    except OSError as e:
        uid = os.getuid() if hasattr(os, "getuid") else "?"
        raise RuntimeError(
            f"{path} is not writable by uid {uid}: {e}. Fix the volume ownership."
        ) from e


def main() -> None:
    parser = argparse.ArgumentParser(prog="gift-dataset")
    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("login", help="interactive Telegram login (run once)")
    p = sub.add_parser(
        "parse",
        help="download the next batch of up to 50 Portals action snapshots from S3",
    )
    p.add_argument("--batch", type=int, default=10, help="download batch size")
    r = sub.add_parser("collect", help="collect, save locally, upload")
    r.add_argument("--once", action="store_true", help="one cycle then exit")
    r.add_argument("--interval", type=int, default=900, help="seconds between cycles")
    args = parser.parse_args()
    setup_logging()
    try:
        asyncio.run(run(args))
    except AuthCancelled:
        sys.exit(130)
    except (AuthError, S3Error, RuntimeError, OSError, ValueError) as e:
        log.error("%s", e)
        sys.exit(1)
    except KeyboardInterrupt:
        sys.exit(130)


async def run(args: argparse.Namespace) -> None:
    if args.action == "parse":
        await parse(batch_size=args.batch)
        return

    await check_writable(DATA_DIR)
    await check_writable(SESSION_DIR)
    if args.action == "login":
        await ensure_session()
    elif args.action == "collect":
        result = await collect(once=args.once, interval=args.interval)
        if result:
            sys.exit(result)
