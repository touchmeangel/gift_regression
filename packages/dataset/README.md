# Gift dataset

Run from the workspace root with `uv run --package gift-dataset gift-dataset <command>`.

- `login` saves a Telegram session.
- `collect --once` collects one cycle. Use `collect --interval 900` for continuous collection.
- `parse` downloads one S3 page of up to 50 objects under `portals/actions/` and keeps the snapshots under `data/download_batch/`. Run it again to resume with `checkpoint.json`. The final page removes the checkpoint. A subsequent run starts a fresh listing.

The existing `GIFTS_COLLECT_*` settings still work. Parsing requires `GIFTS_COLLECT_S3_BUCKET` and S3 read access. Telegram credentials are needed for login and collection.
