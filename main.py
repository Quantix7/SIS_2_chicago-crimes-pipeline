"""End-to-End Orchestrator for the Chicago Crimes Data Streaming & Validation Pipeline."""

import argparse
import json
import sys

from src.analysis import run_eda_and_visualizations
from src.api_client import fetch_crime_records
from src.cleaner import clean_and_transform
from src.config import (
    DB_PATH,
    DEFAULT_API_LIMIT,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CONSUMER_GROUP,
    KAFKA_TOPIC,
    PIPELINE_SUMMARY_PATH,
)
from src.consumer import consume_records_from_kafka
from src.loader import run_idempotent_load_and_verify
from src.producer import publish_records_to_kafka
from src.validator import run_validation_test, validate_records


def run_pipeline(
    limit: int = DEFAULT_API_LIMIT,
    bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
    topic: str = KAFKA_TOPIC,
    group_id: str = KAFKA_CONSUMER_GROUP,
) -> None:
    print("\n" + "#" * 65)
    print("  CHICAGO CRIMES END-TO-END DATA PIPELINE (SIS2)")
    print("#" * 65 + "\n")

    # Stage 1: API Collection
    raw_records = fetch_crime_records(limit=limit)
    api_collected_count = len(raw_records)

    # Stage 2a: Apache Kafka Producer
    kafka_published_count = publish_records_to_kafka(
        records=raw_records,
        bootstrap_servers=bootstrap_servers,
        topic=topic,
    )

    # Stage 2b: Apache Kafka Consumer
    consumed_records = consume_records_from_kafka(
        bootstrap_servers=bootstrap_servers,
        topic=topic,
        group_id=group_id,
        max_messages=kafka_published_count,
    )
    kafka_consumed_count = len(consumed_records)

    if kafka_consumed_count == 0:
        raise RuntimeError(
            "Consumer received 0 messages from Kafka. Check broker status and consumer group offsets."
        )

    # Stage 3: Pandera Validation + Synthetic Invalid Records Test
    valid_df, invalid_df, failure_cases = validate_records(consumed_records)
    validation_test_results = run_validation_test(valid_df)

    # Stage 4: Data Cleaning & Transformation (pandas + NumPy)
    cleaned_df, cleaning_meta = clean_and_transform(valid_df)

    # Stage 5: SQLite3 Storage + Idempotency Test (Run 1 & Run 2)
    loader_results = run_idempotent_load_and_verify(cleaned_df, db_path=DB_PATH)

    # Stage 6: Exploratory Data Analysis & Visualizations
    eda_results = run_eda_and_visualizations(db_path=DB_PATH)

    # Stage 7: End-to-End Pipeline Verification Summary
    summary = {
        "api_collected": api_collected_count,
        "kafka_published": kafka_published_count,
        "kafka_consumed": kafka_consumed_count,
        "pandera_valid": len(valid_df),
        "pandera_invalid": len(invalid_df),
        "pandera_validation_test": validation_test_results,
        "after_cleaning": len(cleaned_df),
        "cleaning_duplicates_removed": cleaning_meta["duplicates_removed"],
        "sqlite_stored_run_1": loader_results["rows_after_run_1"],
        "sqlite_stored_run_2": loader_results["rows_after_run_2"],
        "idempotency_verified": loader_results["idempotency_passed"],
        "eda_rows_analyzed": eda_results["rows_analyzed"],
        "generated_figures": eda_results["generated_figures"],
    }

    with open(PIPELINE_SUMMARY_PATH, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)

    print("\n" + "=" * 65)
    print("  STAGE 7: FINAL PIPELINE VERIFICATION SUMMARY")
    print("=" * 65)
    print(f"  1. API Records Collected         : {summary['api_collected']}")
    print(f"  2. Kafka Messages Published      : {summary['kafka_published']}")
    print(f"  3. Kafka Messages Consumed       : {summary['kafka_consumed']}")
    print(f"  4. Pandera Valid Records         : {summary['pandera_valid']}")
    print(f"  5. Pandera Invalid Records       : {summary['pandera_invalid']}")
    print(
        f"  6. Synthetic Test Detection      : "
        f"{validation_test_results['detected_test_records']}/"
        f"{validation_test_results['injected_test_records']} caught & excluded"
    )
    print(f"  7. Records After Cleaning        : {summary['after_cleaning']}")
    print(f"  8. SQLite3 Stored (Load Run 1)   : {summary['sqlite_stored_run_1']}")
    print(f"  9. SQLite3 Stored (Load Run 2)   : {summary['sqlite_stored_run_2']}")
    print(f" 10. Idempotency Verified          : {summary['idempotency_verified']}")
    print(f" 11. Summary JSON Saved To         : {PIPELINE_SUMMARY_PATH}")
    print("=" * 65)

    diff_val = summary["kafka_consumed"] - summary["pandera_valid"]
    if diff_val > 0:
        print(
            f"  Note on count difference: {diff_val} record(s) failed Pandera validation "
            "(typically missing latitude/longitude or district in raw municipal data) "
            "and were quarantined in data/validation_errors.csv."
        )
    print("\nPipeline finished successfully!\n")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run the complete Chicago Crimes streaming & analytics pipeline."
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=DEFAULT_API_LIMIT,
        help="Number of records to collect from Chicago Crimes API (default: 500).",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=KAFKA_BOOTSTRAP_SERVERS,
        help="Apache Kafka broker address (default: localhost:9092).",
    )
    parser.add_argument(
        "--topic",
        default=KAFKA_TOPIC,
        help="Apache Kafka topic name (default: chicago_crimes).",
    )
    parser.add_argument(
        "--group-id",
        default=KAFKA_CONSUMER_GROUP,
        help="Kafka consumer group ID (default: chicago-crimes-consumer-group).",
    )
    args = parser.parse_args()

    try:
        run_pipeline(
            limit=args.limit,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
            group_id=args.group_id,
        )
    except Exception as exc:
        print(f"\n[PIPELINE ERROR] {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
