"""Stage 1: Data Collection from the City of Chicago Crimes Public API."""

import argparse
import json
import sys
from typing import Any, Dict, List

import pandas as pd
import requests

from src.config import (
    API_ENDPOINT,
    API_TIMEOUT_SECONDS,
    DATA_DIR,
    DEFAULT_API_LIMIT,
    RAW_CSV_PATH,
    RAW_JSON_PATH,
)


def fetch_crime_records(limit: int = DEFAULT_API_LIMIT) -> List[Dict[str, Any]]:
    """Fetch reported crime records from the Chicago Open Data Socrata API.

    Preserves raw data in CSV and JSON formats before any validation or cleaning.
    """
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    params = {
        "$limit": limit,
        "$order": "date DESC",
    }

    print(f"[API] Requesting {limit} records from: {API_ENDPOINT}")
    print(f"[API] Query parameters: {params}")

    try:
        response = requests.get(
            API_ENDPOINT,
            params=params,
            timeout=API_TIMEOUT_SECONDS,
            headers={"Accept": "application/json"},
        )
        response.raise_for_status()
    except requests.exceptions.Timeout as exc:
        raise RuntimeError(f"API request timed out after {API_TIMEOUT_SECONDS}s: {exc}") from exc
    except requests.exceptions.ConnectionError as exc:
        raise RuntimeError(f"Failed to connect to Chicago Crimes API: {exc}") from exc
    except requests.exceptions.HTTPError as exc:
        raise RuntimeError(
            f"HTTP error {response.status_code} from Chicago Crimes API: {exc}"
        ) from exc
    except requests.exceptions.RequestException as exc:
        raise RuntimeError(f"Unexpected API request error: {exc}") from exc

    try:
        records = response.json()
    except ValueError as exc:
        raise RuntimeError(f"API returned invalid JSON payload: {exc}") from exc

    if not isinstance(records, list) or len(records) == 0:
        raise RuntimeError("API returned an empty or unexpected payload.")

    # Preserve raw JSON records faithfully
    with open(RAW_JSON_PATH, "w", encoding="utf-8") as f:
        json.dump(records, f, indent=2)

    # Preserve raw tabular snapshot in CSV before any cleaning/transformation
    raw_df = pd.DataFrame(records)
    raw_df.to_csv(RAW_CSV_PATH, index=False)

    print(f"[API] Successfully collected {len(records)} raw records.")
    print(f"[API] Raw CSV saved to:  {RAW_CSV_PATH}")
    print(f"[API] Raw JSON saved to: {RAW_JSON_PATH}")
    return records


def main() -> None:
    parser = argparse.ArgumentParser(description="Collect raw data from Chicago Crimes API.")
    parser.add_argument(
        "--limit",
        type=int,
        default=DEFAULT_API_LIMIT,
        help="Number of records to request from the API (default: 500).",
    )
    args = parser.parse_args()
    try:
        fetch_crime_records(limit=args.limit)
    except Exception as exc:
        print(f"[API ERROR] {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
