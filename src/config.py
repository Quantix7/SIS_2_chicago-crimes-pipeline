"""Centralized configuration for the Chicago Crimes data pipeline."""

import os
from pathlib import Path

# Project paths (always relative to repository root for portability)
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"
FIGURES_DIR = PROJECT_ROOT / "figures"
DOCS_DIR = PROJECT_ROOT / "docs"
SRC_DIR = PROJECT_ROOT / "src"

RAW_CSV_PATH = DATA_DIR / "raw_data.csv"
RAW_JSON_PATH = DATA_DIR / "raw_data.json"
CONSUMED_JSON_PATH = DATA_DIR / "consumed_data.json"
VALIDATION_ERRORS_PATH = DATA_DIR / "validation_errors.csv"
DB_PATH = DATA_DIR / "output.db"
EDA_SUMMARY_PATH = DATA_DIR / "eda_summary.txt"
PIPELINE_SUMMARY_PATH = DATA_DIR / "pipeline_summary.json"
SQL_QUERIES_PATH = SRC_DIR / "verify_queries.sql"

# Chicago Crimes Socrata Public API configuration
API_ENDPOINT = "https://data.cityofchicago.org/resource/ijzp-q8t2.json"
DEFAULT_API_LIMIT = int(os.getenv("CHICAGO_API_LIMIT", "500"))
API_TIMEOUT_SECONDS = 20

# Apache Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "chicago_crimes")
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "chicago-crimes-consumer-group")
KAFKA_CONSUMER_TIMEOUT_MS = int(os.getenv("KAFKA_CONSUMER_TIMEOUT_MS", "5000"))

# Downtown Chicago (The Loop) coordinates for NumPy Haversine distance
CHICAGO_LOOP_LAT = 41.8781
CHICAGO_LOOP_LON = -87.6298
