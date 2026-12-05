"""Fetch all Parquet train shards for the specified public AG News dataset.

This resolves Parquet URLs through Hugging Face's dataset server instead of
assuming that a temporary CDN path or dataset shard name will stay fixed.
"""
from __future__ import annotations

import argparse
from pathlib import Path
import requests

API = "https://datasets-server.huggingface.co/parquet"


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--dataset", default="fancyzhx/ag_news")
    p.add_argument("--directory", required=True)
    args = p.parse_args()
    root = Path(args.directory)
    root.mkdir(parents=True, exist_ok=True)
    response = requests.get(API, params={"dataset": args.dataset}, timeout=30)
    response.raise_for_status()
    shards = [x for x in response.json()["parquet_files"] if x["split"] == "train"]
    if not shards:
        raise RuntimeError("Training Parquet shard list was empty")
    for i, shard in enumerate(shards):
        path = root / f"train-{i:04d}.parquet"
        print("Downloading:", shard["url"])
        with requests.get(shard["url"], timeout=90, stream=True) as res:
            res.raise_for_status()
            with path.open("wb") as f:
                for chunk in res.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        f.write(chunk)
        print("Saved", path, path.stat().st_size, "bytes")
    print("Use --agnews-train", root)


if __name__ == "__main__":
    main()
