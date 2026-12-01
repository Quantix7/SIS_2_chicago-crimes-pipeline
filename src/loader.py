"""Stage 5: Relational Storage in SQLite3 with Idempotency Verification."""

import sqlite3
from pathlib import Path
from typing import Any, Dict

import pandas as pd

from src.config import DATA_DIR, DB_PATH

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS crimes (
    id TEXT PRIMARY KEY,
    case_number TEXT NOT NULL,
    incident_date TEXT NOT NULL,
    primary_type TEXT NOT NULL,
    description TEXT,
    location_description TEXT,
    block TEXT,
    fbi_code TEXT,
    arrest INTEGER NOT NULL CHECK (arrest IN (0, 1)),
    domestic INTEGER NOT NULL CHECK (domestic IN (0, 1)),
    district INTEGER NOT NULL,
    ward INTEGER,
    community_area INTEGER,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    hour INTEGER NOT NULL,
    day_of_week TEXT NOT NULL,
    time_of_day TEXT NOT NULL,
    latitude REAL NOT NULL,
    longitude REAL NOT NULL,
    distance_from_loop_km REAL NOT NULL
);
"""

INSERT_SQL = """
INSERT OR IGNORE INTO crimes (
    id, case_number, incident_date, primary_type, description,
    location_description, block, fbi_code, arrest, domestic,
    district, ward, community_area, year, month, hour,
    day_of_week, time_of_day, latitude, longitude, distance_from_loop_km
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
"""


def initialize_database(db_path: Path = DB_PATH) -> None:
    """Create SQLite3 database and `crimes` table with PRIMARY KEY constraint."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(db_path) as conn:
        conn.execute(CREATE_TABLE_SQL)
        conn.commit()


def load_records(cleaned_df: pd.DataFrame, db_path: Path = DB_PATH) -> int:
    """Insert cleaned records idempotently using INSERT OR IGNORE and return total rows."""
    initialize_database(db_path)

    rows = [
        (
            str(r.id),
            str(r.case_number),
            str(r.incident_date),
            str(r.primary_type),
            str(r.description),
            str(r.location_description),
            str(r.block),
            str(r.fbi_code),
            int(bool(r.arrest)),
            int(bool(r.domestic)),
            int(r.district),
            int(r.ward),
            int(r.community_area),
            int(r.year),
            int(r.month),
            int(r.hour),
            str(r.day_of_week),
            str(r.time_of_day),
            float(r.latitude),
            float(r.longitude),
            float(r.distance_from_loop_km),
        )
        for r in cleaned_df.itertuples(index=False)
    ]

    with sqlite3.connect(db_path) as conn:
        cursor = conn.cursor()
        cursor.executemany(INSERT_SQL, rows)
        conn.commit()
        total_stored = cursor.execute("SELECT COUNT(*) FROM crimes;").fetchone()[0]

    return int(total_stored)


def run_idempotent_load_and_verify(
    cleaned_df: pd.DataFrame, db_path: Path = DB_PATH
) -> Dict[str, Any]:
    """Load cleaned dataset TWICE to prove idempotency, then run verification SQL queries."""
    # First load execution
    rows_after_run_1 = load_records(cleaned_df, db_path=db_path)

    # Second (repeated) load execution with the exact same dataset
    rows_after_run_2 = load_records(cleaned_df, db_path=db_path)

    idempotency_passed = rows_after_run_1 == rows_after_run_2

    print("=" * 60)
    print("[LOADER] SQLite3 Storage & Idempotency Verification")
    print(f"  Database Path             : {db_path}")
    print(f"  Cleaned Records Provided  : {len(cleaned_df)}")
    print(f"  Stored Rows After Run 1   : {rows_after_run_1}")
    print(f"  Stored Rows After Run 2   : {rows_after_run_2}")
    print(f"  Idempotency Check Passed  : {idempotency_passed}")

    if not idempotency_passed:
        raise RuntimeError(
            f"Idempotency check failed! Run 1={rows_after_run_1}, Run 2={rows_after_run_2}"
        )

    # Execute SQL verification queries
    with sqlite3.connect(db_path) as conn:
        q1 = pd.read_sql_query(
            "SELECT COUNT(*) AS total_rows, COUNT(DISTINCT id) AS unique_ids FROM crimes;",
            conn,
        )
        q2 = pd.read_sql_query(
            """
            SELECT primary_type, COUNT(*) AS incident_count,
                   ROUND(AVG(arrest) * 100.0, 2) AS arrest_rate_pct
            FROM crimes
            GROUP BY primary_type
            ORDER BY incident_count DESC
            LIMIT 10;
            """,
            conn,
        )
        q3 = pd.read_sql_query(
            """
            SELECT time_of_day, COUNT(*) AS incident_count,
                   ROUND(AVG(arrest) * 100.0, 2) AS arrest_rate_pct
            FROM crimes
            GROUP BY time_of_day
            ORDER BY incident_count DESC;
            """,
            conn,
        )
        q4 = pd.read_sql_query(
            """
            SELECT
                SUM(CASE WHEN id IS NULL THEN 1 ELSE 0 END) AS null_ids,
                SUM(CASE WHEN incident_date IS NULL THEN 1 ELSE 0 END) AS null_dates,
                SUM(CASE WHEN primary_type IS NULL THEN 1 ELSE 0 END) AS null_types
            FROM crimes;
            """,
            conn,
        )

    print("\n  SQL Verification Query 1 (Row & Unique ID Count):")
    print(q1.to_string(index=False))
    print("\n  SQL Verification Query 2 (Top 10 Crime Types):")
    print(q2.to_string(index=False))
    print("\n  SQL Verification Query 3 (Incidents by Time of Day):")
    print(q3.to_string(index=False))
    print("\n  SQL Verification Query 4 (Null Check on Critical Fields):")
    print(q4.to_string(index=False))
    print("=" * 60)

    return {
        "db_path": str(db_path),
        "processed_records": len(cleaned_df),
        "rows_after_run_1": rows_after_run_1,
        "rows_after_run_2": rows_after_run_2,
        "idempotency_passed": idempotency_passed,
    }
