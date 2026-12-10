#!/usr/bin/env python3
"""
Replay flight-status messages onto the Kafka topic the warehouse consumes.

The source file is the professor's KAFKA_messages_airport sheet, one JSON message per row:
    {"event_id": "FS-10301", "flight_id": "BA209", "flight_date": "2023-06-04",
     "status": "On Time", "delay_minutes": 0, "update_time": "2023-06-04T20:00:00Z"}

Accepted file formats:
  .csv   the sheet exported as CSV (File > Download > CSV): one message per row, first column
  .xlsx  the sheet downloaded as Excel: one message per row, first column of the first sheet
  .jsonl / .ndjson / .txt   one message per line
  .json  a JSON array of messages

Each message is sent exactly as it appears in the file (not re-serialised), keyed by its flight_id,
so every update for a flight lands on the same partition, in order. A row that isn't valid JSON is
still sent (with no key): Silver quarantines it, which is the point of a data-quality demo.

Connection settings come from the environment, or from --env-file (default: upload-app/.env.local):
  CONFLUENT_BOOTSTRAP_SERVERS   e.g. pkc-xxxxx.us-east-2.aws.confluent.cloud:9092
                                (defaults to the host of CONFLUENT_REST_ENDPOINT, port 9092)
  CONFLUENT_API_KEY / CONFLUENT_API_SECRET

Examples:
  python scripts/kafka/produce_flight_status.py KAFKA_messages_airport.csv --dry-run
  python scripts/kafka/produce_flight_status.py KAFKA_messages_airport.csv
  python scripts/kafka/produce_flight_status.py KAFKA_messages_airport.csv --rate 5 --limit 50   # live demo
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import time
from pathlib import Path
from urllib.parse import urlparse

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_ENV_FILE = REPO_ROOT / "upload-app" / ".env.local"
DEFAULT_TOPIC = "flight-status"


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------
def load_env_file(path: Path) -> dict[str, str]:
    """KEY=VALUE lines; comments and blank lines ignored. Values never printed."""
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def kafka_config(env_file: Path | None) -> dict[str, str]:
    file_values = load_env_file(env_file) if env_file else {}

    def get(name: str) -> str | None:
        return os.environ.get(name) or file_values.get(name) or None

    bootstrap = get("CONFLUENT_BOOTSTRAP_SERVERS")
    if not bootstrap and get("CONFLUENT_REST_ENDPOINT"):
        host = urlparse(get("CONFLUENT_REST_ENDPOINT")).hostname
        bootstrap = f"{host}:9092" if host else None
    key, secret = get("CONFLUENT_API_KEY"), get("CONFLUENT_API_SECRET")

    missing = [n for n, v in [("CONFLUENT_BOOTSTRAP_SERVERS (or CONFLUENT_REST_ENDPOINT)", bootstrap),
                              ("CONFLUENT_API_KEY", key), ("CONFLUENT_API_SECRET", secret)] if not v]
    if missing:
        sys.exit(f"Missing settings: {', '.join(missing)}. Set them in the environment or pass --env-file.")

    return {
        "bootstrap.servers": bootstrap,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": key,
        "sasl.password": secret,
        "client.id": "kmdw-flight-status-producer",
        "acks": "all",
        "enable.idempotence": True,   # no duplicates from producer retries
        "linger.ms": 20,
    }


# ---------------------------------------------------------------------------
# Reading the source file
# ---------------------------------------------------------------------------
def read_messages(path: Path) -> list[str]:
    suffix = path.suffix.lower()
    if suffix == ".csv":
        with path.open(newline="", encoding="utf-8-sig") as f:
            rows = [row[0] for row in csv.reader(f) if row and row[0].strip()]
    elif suffix == ".xlsx":
        try:
            from openpyxl import load_workbook
        except ImportError:
            sys.exit("Reading .xlsx needs openpyxl: pip install openpyxl (or export the sheet as CSV).")
        sheet = load_workbook(path, read_only=True).worksheets[0]
        rows = [str(r[0]) for r in sheet.iter_rows(values_only=True) if r and r[0] not in (None, "")]
    elif suffix == ".json":
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, list):
            sys.exit(".json input must be an array of messages")
        rows = [json.dumps(m) if not isinstance(m, str) else m for m in data]
    else:  # .jsonl, .ndjson, .txt
        rows = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]

    # A header row ("message", "value", ...) isn't a message.
    if rows and not rows[0].lstrip().startswith("{"):
        try:
            json.loads(rows[0])
        except ValueError:
            if len(rows[0]) < 40:
                rows = rows[1:]
    return [r.strip() for r in rows]


def message_key(raw: str) -> str | None:
    try:
        value = json.loads(raw)
    except ValueError:
        return None
    if isinstance(value, dict) and value.get("flight_id") not in (None, ""):
        return str(value["flight_id"]).strip().upper()
    return None


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("file", type=Path, help="messages file (.csv, .xlsx, .jsonl, .json)")
    parser.add_argument("--topic", default=os.environ.get("CONFLUENT_FLIGHT_STATUS_TOPIC", DEFAULT_TOPIC))
    parser.add_argument("--rate", type=float, default=0,
                        help="messages per second (default 0: as fast as possible)")
    parser.add_argument("--limit", type=int, default=0, help="send only the first N messages")
    parser.add_argument("--skip", type=int, default=0, help="skip the first N messages (resume a replay)")
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE,
                        help=f"file with CONFLUENT_* settings (default: {DEFAULT_ENV_FILE.relative_to(REPO_ROOT)})")
    parser.add_argument("--dry-run", action="store_true", help="read and check the file, send nothing")
    args = parser.parse_args()

    messages = read_messages(args.file)[args.skip:]
    if args.limit:
        messages = messages[: args.limit]
    keyed = [(message_key(m), m) for m in messages]
    unparseable = sum(1 for k, _ in keyed if k is None)
    print(f"{len(messages)} messages from {args.file.name} → topic {args.topic}"
          + (f" ({unparseable} without a flight_id: sent unkeyed, Silver will quarantine them)" if unparseable else ""))

    if args.dry_run:
        for key, raw in keyed[:3]:
            print(f"  key={key}  value={raw}")
        print("Dry run: nothing sent.")
        return

    try:
        from confluent_kafka import Producer
    except ImportError:
        sys.exit("Needs confluent-kafka: pip install -r scripts/kafka/requirements.txt")

    producer = Producer(kafka_config(args.env_file))
    delivered = failed = 0
    first_error: str | None = None

    def on_delivery(err, _msg) -> None:
        nonlocal delivered, failed, first_error
        if err is None:
            delivered += 1
        else:
            failed += 1
            first_error = first_error or str(err)

    interval = 1 / args.rate if args.rate > 0 else 0
    started = time.monotonic()
    for i, (key, raw) in enumerate(keyed, 1):
        while True:
            try:
                producer.produce(args.topic, value=raw.encode("utf-8"),
                                 key=key.encode("utf-8") if key else None,
                                 headers={"source": args.file.name}, on_delivery=on_delivery)
                break
            except BufferError:  # local queue full: let it drain
                producer.poll(0.5)
        producer.poll(0)
        if interval:
            producer.flush(10)
            print(f"  [{i}/{len(keyed)}] {key or '(no key)'}  {raw[:90]}")
            time.sleep(max(0.0, started + i * interval - time.monotonic()))
        elif i % 200 == 0:
            print(f"  {i}/{len(keyed)} queued")

    remaining = producer.flush(30)
    elapsed = time.monotonic() - started
    print(f"Delivered {delivered}, failed {failed + remaining} in {elapsed:.1f} s")
    if first_error:
        print(f"First error: {first_error}")
    if failed or remaining:
        sys.exit(1)


if __name__ == "__main__":
    main()
