"""Capture actual Elasticsearch top-10 entity counts at 15/30/45/60 minutes.

These PNGs supplement, but DO NOT replace, the required Kibana screenshots.
"""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
from pathlib import Path
import time
import requests


def top_ten(url: str, index: str) -> list[dict]:
    # One document per stable entity key, maintained through Logstash upsert.
    query = {"size": 10, "sort": [{"count": {"order": "desc"}}],
             "query": {"match_all": {}}, "_source": ["entity", "entity_type", "count", "updated_at"]}
    response = requests.post(f"{url.rstrip('/')}/{index}/_search", json=query, timeout=20)
    response.raise_for_status()
    return [hit["_source"] for hit in response.json()["hits"]["hits"]]


def draw_plot(rows: list[dict], filename: Path, minute: int) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    if not rows:
        print("No ES documents yet; chart not generated")
        return
    labels = [f"{r['entity']} ({r['entity_type']})" for r in reversed(rows)]
    values = [int(r["count"]) for r in reversed(rows)]
    fig, ax = plt.subplots(figsize=(10, 6))
    ax.barh(labels, values)
    ax.set_title(f"Top 10 named entities - elapsed {minute} min")
    ax.set_xlabel("Cumulative mention count")
    fig.tight_layout()
    fig.savefig(filename, dpi=180)
    plt.close(fig)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--elasticsearch-url", default="http://localhost:9200")
    p.add_argument("--index", default="cs4371-entities")
    p.add_argument("--output-dir", required=True)
    p.add_argument("--interval-minutes", type=float, default=15)
    p.add_argument("--snapshots", type=int, default=4)
    p.add_argument("--immediate", action="store_true", help="Take ONE snapshot NOW, not scheduled intervals")
    args = p.parse_args()
    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)
    total = 1 if args.immediate else args.snapshots
    for n in range(1, total + 1):
        if not args.immediate:
            time.sleep(args.interval_minutes * 60)
        elapsed = 0 if args.immediate else int(args.interval_minutes * n)
        try:
            rows = top_ten(args.elasticsearch_url, args.index)
        except requests.RequestException as exc:
            print(f"Snapshot at {elapsed} minutes failed: {exc}")
            continue
        csv_path = out / f"entities_{elapsed:02d}min.csv"
        with csv_path.open("w", encoding="utf-8", newline="") as f:
            w = csv.writer(f)
            w.writerow(["captured_at_utc", "elapsed_minutes", "entity", "entity_type", "count"])
            for r in rows:
                w.writerow([datetime.now(timezone.utc).isoformat(), elapsed,
                            r.get("entity"), r.get("entity_type"), r.get("count")])
        draw_plot(rows, out / f"entities_{elapsed:02d}min.png", elapsed)
        print("Saved", csv_path)


if __name__ == "__main__":
    main()
