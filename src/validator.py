"""Stage 3: Data Validation with Pandera (Schema + Synthetic Error Testing)."""

import json
import sys
from typing import Any, Dict, List, Tuple

import pandas as pd

try:
    import pandera.pandas as pa
except ImportError:
    import pandera as pa

from src.config import CONSUMED_JSON_PATH, DATA_DIR, VALIDATION_ERRORS_PATH

REQUIRED_COLUMNS = [
    "id",
    "case_number",
    "date",
    "primary_type",
    "description",
    "location_description",
    "arrest",
    "domestic",
    "district",
    "ward",
    "community_area",
    "year",
    "latitude",
    "longitude",
    "block",
    "fbi_code",
    "updated_on",
]


def _check_valid_chicago_date(series: pd.Series) -> pd.Series:
    """Custom Pandera rule: date must parse cleanly and fall within 2001-2026."""
    parsed = pd.to_datetime(series, errors="coerce")
    return parsed.notna() & (parsed >= pd.Timestamp("2001-01-01")) & (
        parsed <= pd.Timestamp("2026-12-31 23:59:59")
    )


def _check_boolean_flag(series: pd.Series) -> pd.Series:
    """Custom Pandera rule: arrest/domestic must represent valid boolean values."""
    allowed = {"true", "false", "1", "0"}
    return series.notna() & series.astype(str).str.strip().str.lower().isin(allowed)


def _check_numeric_range(series: pd.Series, min_val: float, max_val: float) -> pd.Series:
    """Custom Pandera rule: value must convert to numeric and fall in [min_val, max_val]."""
    numeric = pd.to_numeric(series, errors="coerce")
    return numeric.notna() & (numeric >= min_val) & (numeric <= max_val)


def build_crime_schema() -> pa.DataFrameSchema:
    """Build Pandera validation schema with 7 meaningful data quality rules."""
    return pa.DataFrameSchema(
        columns={
            # Rule 1: Unique, required numeric ID
            "id": pa.Column(
                object,
                nullable=False,
                unique=True,
                checks=[
                    pa.Check(
                        lambda s: pd.to_numeric(s, errors="coerce").notna()
                        & (pd.to_numeric(s, errors="coerce") > 0),
                        name="positive_numeric_id",
                    )
                ],
            ),
            # Rule 2: Required case_number matching alphanumeric Chicago PD format
            "case_number": pa.Column(
                object,
                nullable=False,
                checks=[
                    pa.Check(
                        lambda s: s.astype(str).str.strip().str.match(r"^[A-Za-z0-9]{6,12}$"),
                        name="valid_case_number_format",
                    )
                ],
            ),
            # Rule 3: Valid incident date/time between 2001 and 2026
            "date": pa.Column(
                object,
                nullable=False,
                checks=[pa.Check(_check_valid_chicago_date, name="valid_date_2001_2026")],
            ),
            # Rule 4: Non-empty categorical primary_type
            "primary_type": pa.Column(
                object,
                nullable=False,
                checks=[
                    pa.Check(
                        lambda s: s.astype(str).str.strip().str.len() >= 2,
                        name="non_empty_primary_type",
                    )
                ],
            ),
            # Rule 5: Valid boolean flags for arrest and domestic
            "arrest": pa.Column(
                object,
                nullable=False,
                checks=[pa.Check(_check_boolean_flag, name="valid_boolean_arrest")],
            ),
            "domestic": pa.Column(
                object,
                nullable=False,
                checks=[pa.Check(_check_boolean_flag, name="valid_boolean_domestic")],
            ),
            # Rule 6: Valid Chicago police district range (1..25)
            "district": pa.Column(
                object,
                nullable=False,
                checks=[
                    pa.Check(
                        lambda s: _check_numeric_range(s, 1, 25),
                        name="chicago_district_range_1_25",
                    )
                ],
            ),
            # Rule 7: Geospatial bounding box of Chicago for latitude & longitude
            "latitude": pa.Column(
                object,
                nullable=False,
                checks=[
                    pa.Check(
                        lambda s: _check_numeric_range(s, 41.60, 42.05),
                        name="chicago_latitude_bounds",
                    )
                ],
            ),
            "longitude": pa.Column(
                object,
                nullable=False,
                checks=[
                    pa.Check(
                        lambda s: _check_numeric_range(s, -87.95, -87.50),
                        name="chicago_longitude_bounds",
                    )
                ],
            ),
        },
        strict=False,
        coerce=False,
    )


def _prepare_dataframe(records: List[Dict[str, Any]]) -> pd.DataFrame:
    """Convert raw record dicts into a DataFrame ensuring expected columns exist."""
    df = pd.DataFrame(records)
    for col in REQUIRED_COLUMNS:
        if col not in df.columns:
            df[col] = None
    return df.reset_index(drop=True)


def validate_records(
    records: List[Dict[str, Any]],
) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Validate incoming Kafka records using Pandera (lazy=True).

    Handling strategy: Quarantine invalid records into `invalid_df` and log all
    failure cases to `data/validation_errors.csv`; pass only `valid_df` downstream.
    """
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    df = _prepare_dataframe(records)
    schema = build_crime_schema()

    try:
        schema.validate(df, lazy=True)
        valid_df = df.copy()
        invalid_df = df.iloc[0:0].copy()
        failure_cases = pd.DataFrame(columns=["column", "check", "index", "failure_case"])
    except pa.errors.SchemaErrors as err:
        failure_cases = err.failure_cases.copy()
        invalid_indices = sorted(
            {
                int(idx)
                for idx in failure_cases["index"].dropna().tolist()
                if isinstance(idx, (int, float)) or str(idx).isdigit()
            }
        )
        invalid_df = df.loc[df.index.isin(invalid_indices)].copy()
        valid_df = df.loc[~df.index.isin(invalid_indices)].copy()

    failure_cases.to_csv(VALIDATION_ERRORS_PATH, index=False)

    print("=" * 60)
    print("[VALIDATOR] Pandera Validation Results (Real Dataset)")
    print(f"  Total Records Checked : {len(df)}")
    print(f"  Valid Records         : {len(valid_df)}")
    print(f"  Invalid Records       : {len(invalid_df)}")
    if not failure_cases.empty:
        print("  Error Breakdown by Column & Rule:")
        summary = (
            failure_cases.groupby(["column", "check"], dropna=False)
            .size()
            .reset_index(name="error_count")
        )
        print(summary.to_string(index=False))
        print(f"  Full error log saved to: {VALIDATION_ERRORS_PATH}")
    else:
        print("  All real records passed every validation rule.")
    print("=" * 60)

    return valid_df.reset_index(drop=True), invalid_df.reset_index(drop=True), failure_cases


def run_validation_test(valid_sample_df: pd.DataFrame) -> Dict[str, Any]:
    """Create 3 deliberately invalid synthetic test records and prove Pandera catches them.

    Test records are explicitly tagged and excluded from the final production dataset.
    """
    existing_id = str(valid_sample_df["id"].iloc[0]) if not valid_sample_df.empty else "10000001"

    test_records = [
        {
            # Invalid Test Record 1: Negative ID, bad case number, empty primary_type
            "id": "-999",
            "case_number": "BAD!",
            "date": "2025-05-10T14:30:00.000",
            "primary_type": "",
            "description": "SYNTHETIC TEST RECORD 1",
            "location_description": "STREET",
            "arrest": "true",
            "domestic": "false",
            "district": "012",
            "latitude": "41.8818",
            "longitude": "-87.6231",
            "is_test_record": True,
        },
        {
            # Invalid Test Record 2: Impossible GPS coordinates & out-of-range district
            "id": "999999991",
            "case_number": "TEST0002",
            "date": "2025-05-11T09:00:00.000",
            "primary_type": "THEFT",
            "description": "SYNTHETIC TEST RECORD 2",
            "location_description": "RESIDENCE",
            "arrest": "false",
            "domestic": "false",
            "district": "99",
            "latitude": "999.0",
            "longitude": "0.0",
            "is_test_record": True,
        },
        {
            # Invalid Test Record 3: Duplicate ID, invalid date string, invalid boolean
            "id": existing_id,
            "case_number": "TEST0003",
            "date": "not-a-valid-date",
            "primary_type": "BATTERY",
            "description": "SYNTHETIC TEST RECORD 3",
            "location_description": "APARTMENT",
            "arrest": "MAYBE",
            "domestic": "UNKNOWN",
            "district": "005",
            "latitude": "41.8500",
            "longitude": "-87.6500",
            "is_test_record": True,
        },
    ]

    # Combine 1 valid reference row + 3 synthetic invalid rows (to test duplicate ID too)
    ref_row = valid_sample_df.iloc[[0]].copy() if not valid_sample_df.empty else pd.DataFrame()
    if not ref_row.empty:
        ref_row["is_test_record"] = False
    test_df = pd.concat([ref_row, pd.DataFrame(test_records)], ignore_index=True)

    schema = build_crime_schema()
    detected_test_indices = set()
    test_failures = pd.DataFrame()

    try:
        schema.validate(test_df, lazy=True)
    except pa.errors.SchemaErrors as err:
        test_failures = err.failure_cases.copy()
        for idx in test_failures["index"].dropna().tolist():
            if isinstance(idx, (int, float)) or str(idx).isdigit():
                idx_int = int(idx)
                if test_df.loc[idx_int, "is_test_record"]:
                    detected_test_indices.add(idx_int)

    print("=" * 60)
    print("[VALIDATOR TEST] Synthetic Invalid Records Verification")
    print(f"  Injected Invalid Test Records : {len(test_records)}")
    print(f"  Detected by Pandera Schema    : {len(detected_test_indices)} / {len(test_records)}")
    if not test_failures.empty:
        cols = [c for c in ["index", "column", "check", "failure_case"] if c in test_failures.columns]
        print(test_failures[cols].to_string(index=False))
    print("  Action: All synthetic test records have been EXCLUDED from production data.")
    print("=" * 60)

    return {
        "injected_test_records": len(test_records),
        "detected_test_records": len(detected_test_indices),
        "total_test_rule_violations": len(test_failures),
    }


def main() -> None:
    if not CONSUMED_JSON_PATH.exists():
        print(f"[VALIDATOR ERROR] Missing {CONSUMED_JSON_PATH}. Run consumer first.", file=sys.stderr)
        sys.exit(1)
    with open(CONSUMED_JSON_PATH, "r", encoding="utf-8") as f:
        records = json.load(f)
    valid_df, _, _ = validate_records(records)
    run_validation_test(valid_df)


if __name__ == "__main__":
    main()
