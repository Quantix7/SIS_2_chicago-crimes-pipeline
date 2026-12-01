"""Stage 2a: Apache Kafka Producer for streaming Chicago crime records."""

import argparse
import json
import sys
from typing import Any, Dict, List, Optional

from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

from src.api_client import fetch_crime_records
from src.config import (
    DEFAULT_API_LIMIT,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    RAW_JSON_PATH,
)


def publish_records_to_kafka(
    records: List[Dict[str, Any]],
    bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
    topic: str = KAFKA_TOPIC,
) -> int:
    """Serialize records to JSON and publish them to an Apache Kafka topic."""
    print(f"[PRODUCER] Connecting to Kafka broker at {bootstrap_servers}...")
    try:
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: str(k).encode("utf-8") if k is not None else None,
            acks="all",
            retries=3,
            request_timeout_ms=15000,
        )
    except NoBrokersAvailable as exc:
        raise RuntimeError(
            f"Cannot connect to Apache Kafka at {bootstrap_servers}. "
            "Ensure Docker Kafka container is running (`docker compose up -d`)."
        ) from exc
    except KafkaError as exc:
        raise RuntimeError(f"Kafka producer initialization error: {exc}") from exc

    published_count = 0
    failed_count = 0

    try:
        for idx, record in enumerate(records):
            key = record.get("id", f"record-{idx}")
            try:
                future = producer.send(topic, key=key, value=record)
                future.get(timeout=10)
                published_count += 1
            except KafkaError as exc:
                failed_count += 1
                print(f"[PRODUCER WARN] Failed to publish record index {idx} (id={key}): {exc}")
            except (TypeError, ValueError) as exc:
                failed_count += 1
                print(f"[PRODUCER WARN] JSON serialization failed for index {idx}: {exc}")

        producer.flush()
    finally:
        producer.close()

    print(
        f"[PRODUCER] Finished publishing to topic '{topic}'. "
        f"Published: {published_count} | Failed: {failed_count}"
    )
    return published_count


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish Chicago Crimes records to Kafka.")
    parser.add_argument(
        "--bootstrap-servers",
        default=KAFKA_BOOTSTRAP_SERVERS,
        help="Kafka broker address (default: localhost:9092).",
    )
    parser.add_argument(
        "--topic",
        default=KAFKA_TOPIC,
        help="Target Kafka topic name (default: chicago_crimes).",
    )
    parser.add_argument(
        "--fetch",
        action="store_true",
        help="Fetch fresh records from the API before publishing.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=DEFAULT_API_LIMIT,
        help="API record limit if --fetch is enabled or raw_data.json is missing.",
    )
    args = parser.parse_args()

    try:
        records: Optional[List[Dict[str, Any]]] = None
        if args.fetch or not RAW_JSON_PATH.exists():
            records = fetch_crime_records(limit=args.limit)
        else:
            with open(RAW_JSON_PATH, "r", encoding="utf-8") as f:
                records = json.load(f)
            print(f"[PRODUCER] Loaded {len(records)} records from {RAW_JSON_PATH}")

        publish_records_to_kafka(
            records=records,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
        )
    except Exception as exc:
        print(f"[PRODUCER ERROR] {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
