"""Stage 2b: Apache Kafka Consumer for receiving and deserializing Chicago crime records."""

import argparse
import json
import sys
from typing import Any, Dict, List, Optional

from kafka import KafkaConsumer
from kafka.errors import KafkaError, NoBrokersAvailable

from src.config import (
    CONSUMED_JSON_PATH,
    DATA_DIR,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CONSUMER_GROUP,
    KAFKA_CONSUMER_TIMEOUT_MS,
    KAFKA_TOPIC,
)


def consume_records_from_kafka(
    bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
    topic: str = KAFKA_TOPIC,
    group_id: str = KAFKA_CONSUMER_GROUP,
    timeout_ms: int = KAFKA_CONSUMER_TIMEOUT_MS,
    max_messages: Optional[int] = None,
) -> List[Dict[str, Any]]:
    """Consume JSON messages from a Kafka topic with a defined termination condition.

    Termination conditions:
    1. Stops automatically once `timeout_ms` elapses without new messages.
    2. Stops immediately if `max_messages` is specified and reached.
    """
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    print(
        f"[CONSUMER] Connecting to Kafka broker at {bootstrap_servers} "
        f"(topic='{topic}', group_id='{group_id}')..."
    )

    try:
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            consumer_timeout_ms=timeout_ms,
        )
    except NoBrokersAvailable as exc:
        raise RuntimeError(
            f"Cannot connect to Apache Kafka at {bootstrap_servers}. "
            "Ensure Docker Kafka container is running (`docker compose up -d`)."
        ) from exc
    except KafkaError as exc:
        raise RuntimeError(f"Kafka consumer initialization error: {exc}") from exc

    consumed_records: List[Dict[str, Any]] = []
    deserialization_errors = 0

    try:
        for message in consumer:
            try:
                decoded = message.value.decode("utf-8")
                record = json.loads(decoded)
                if isinstance(record, dict):
                    consumed_records.append(record)
                else:
                    deserialization_errors += 1
                    print(
                        f"[CONSUMER WARN] Non-dict JSON payload at offset {message.offset}"
                    )
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                deserialization_errors += 1
                print(
                    f"[CONSUMER WARN] Failed to deserialize message at offset "
                    f"{message.offset}: {exc}"
                )

            if max_messages is not None and len(consumed_records) >= max_messages:
                break

        # Commit offsets explicitly so subsequent runs only consume newly published batches
        if consumed_records:
            consumer.commit()
    except KafkaError as exc:
        raise RuntimeError(f"Error while consuming from Kafka topic '{topic}': {exc}") from exc
    finally:
        consumer.close()

    with open(CONSUMED_JSON_PATH, "w", encoding="utf-8") as f:
        json.dump(consumed_records, f, indent=2)

    print(
        f"[CONSUMER] Consumed {len(consumed_records)} messages from topic '{topic}' "
        f"(deserialization errors: {deserialization_errors})."
    )
    print(f"[CONSUMER] Saved consumed batch to: {CONSUMED_JSON_PATH}")
    return consumed_records


def main() -> None:
    parser = argparse.ArgumentParser(description="Consume Chicago Crimes records from Kafka.")
    parser.add_argument("--bootstrap-servers", default=KAFKA_BOOTSTRAP_SERVERS)
    parser.add_argument("--topic", default=KAFKA_TOPIC)
    parser.add_argument("--group-id", default=KAFKA_CONSUMER_GROUP)
    parser.add_argument("--timeout-ms", type=int, default=KAFKA_CONSUMER_TIMEOUT_MS)
    parser.add_argument("--max-messages", type=int, default=None)
    args = parser.parse_args()

    try:
        consume_records_from_kafka(
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
            group_id=args.group_id,
            timeout_ms=args.timeout_ms,
            max_messages=args.max_messages,
        )
    except Exception as exc:
        print(f"[CONSUMER ERROR] {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
