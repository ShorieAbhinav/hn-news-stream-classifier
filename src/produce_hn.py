"""Poll new Hacker News item IDs and produce text JSON to Kafka topic1 + JSONL file.

The initial backfill covers recent IDs so that a class demonstration reaches 1,000
messages sooner. Subsequent items are polled live. The output is NOT simulated.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from src.common import hn_item_to_message

API_ROOT = "https://hacker-news.firebaseio.com/v0"


def api_session() -> requests.Session:
    s = requests.Session()
    adapter = HTTPAdapter(max_retries=Retry(total=3, backoff_factor=0.5,
                                            status_forcelist=[429, 500, 502, 503, 504]))
    s.mount("https://", adapter)
    s.headers["User-Agent"] = "CS4371-SarahParratt-class-project/1.0"
    return s


def fetch_json(s: requests.Session, endpoint: str, timeout: int) -> object:
    resp = s.get(f"{API_ROOT}/{endpoint}.json", timeout=timeout)
    resp.raise_for_status()
    return resp.json()


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bootstrap-servers", default="localhost:9092")
    p.add_argument("--topic", default="topic1")
    p.add_argument("--jsonl", required=True, help="User-chosen local file to save message stream")
    p.add_argument("--state-file", required=True, help="User-chosen cursor file")
    p.add_argument("--backfill-items", type=int, default=2500,
                   help="Number of recent item IDs to check on a first run; 0 = live-only")
    p.add_argument("--poll-seconds", type=float, default=3.0)
    p.add_argument("--timeout", type=int, default=10)
    p.add_argument("--max-messages", type=int, default=0,
                   help="0=run until Ctrl+C; positive number stops after this run's messages")
    p.add_argument("--max-items-per-cycle", type=int, default=250)
    return p.parse_args()


def main() -> None:
    args = parse_args()
    if args.backfill_items < 0 or args.max_items_per_cycle <= 0:
        raise ValueError("backfill-items must be >=0 and max-items-per-cycle >0")
    # Lazy import permits testing the HTML parser without a Kafka installation.
    from kafka import KafkaProducer
    session = api_session()
    highest = int(fetch_json(session, "maxitem", args.timeout))
    state_path = Path(args.state_file)
    state_path.parent.mkdir(parents=True, exist_ok=True)
    output_path = Path(args.jsonl)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    last_seen = (int(state_path.read_text().strip()) if state_path.exists()
                 else max(0, highest - args.backfill_items))
    producer = KafkaProducer(bootstrap_servers=args.bootstrap_servers.split(","),
                             value_serializer=lambda d: json.dumps(d, ensure_ascii=False).encode("utf-8"),
                             key_serializer=lambda k: k.encode("utf-8"),
                             acks="all", retries=5)
    total = 0
    print(f"Hacker News maximum ID={highest}; resuming after ID={last_seen}")
    try:
        with output_path.open("a", encoding="utf-8") as fh:
            while True:
                highest = int(fetch_json(session, "maxitem", args.timeout))
                end_id = min(highest, last_seen + args.max_items_per_cycle)
                for item_id in range(last_seen + 1, end_id + 1):
                    try:
                        item = fetch_json(session, f"item/{item_id}", args.timeout)
                    except requests.RequestException as exc:
                        # Avoid silently skipping an inaccessible ID: retry next cycle.
                        print(f"Item {item_id} error; will retry: {exc}")
                        break
                    record = hn_item_to_message(item)
                    if record:
                        record["collected_at"] = datetime.now(timezone.utc).isoformat()
                        producer.send(args.topic, key=record["message_id"], value=record).get(timeout=30)
                        fh.write(json.dumps(record, ensure_ascii=False) + "\n")
                        fh.flush()
                        total += 1
                    last_seen = item_id
                    state_path.write_text(str(last_seen), encoding="utf-8")
                    if total and total % 100 == 0:
                        print(f"Published {total} messages; last item ID {last_seen}")
                    if args.max_messages and total >= args.max_messages:
                        print(f"Stopped after {total} messages. Cursor saved in {state_path}")
                        return
                # If we still have an old-ID backlog, advance immediately without sleep.
                if last_seen >= highest:
                    time.sleep(args.poll_seconds)
    except KeyboardInterrupt:
        print(f"Interrupted after {total} messages; last item ID={last_seen}")
    finally:
        producer.flush(timeout=30)
        producer.close(timeout=30)


if __name__ == "__main__":
    main()
