"""Stage 4: Data Cleaning and Transformation using pandas and NumPy."""

from typing import Any, Dict, Tuple

import numpy as np
import pandas as pd

from src.config import CHICAGO_LOOP_LAT, CHICAGO_LOOP_LON


def _haversine_km(
    lat1: np.ndarray, lon1: np.ndarray, lat2: float, lon2: float
) -> np.ndarray:
    """Vectorized NumPy Haversine distance (km) from incident coordinates to downtown Chicago."""
    earth_radius_km = 6371.0
    lat1_rad = np.radians(lat1)
    lon1_rad = np.radians(lon1)
    lat2_rad = np.radians(lat2)
    lon2_rad = np.radians(lon2)

    dlat = lat2_rad - lat1_rad
    dlon = lon2_rad - lon1_rad

    a = (
        np.sin(dlat / 2.0) ** 2
        + np.cos(lat1_rad) * np.cos(lat2_rad) * np.sin(dlon / 2.0) ** 2
    )
    c = 2.0 * np.arcsin(np.sqrt(np.clip(a, 0.0, 1.0)))
    return np.round(earth_radius_km * c, 3)


def _to_bool(series: pd.Series) -> pd.Series:
    return series.astype(str).str.strip().str.lower().isin({"true", "1", "yes"})


def clean_and_transform(
    valid_df: pd.DataFrame,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """Clean validated Chicago crime records and compute NumPy, GroupBy, and pivot transformations."""
    df = valid_df.copy()
    initial_count = len(df)

    # 1. Missing values inspection (before)
    missing_before = df.isna().sum().to_dict()

    # Handle missing values with domain-appropriate strategies
    df["location_description"] = df["location_description"].fillna("UNKNOWN")
    df["description"] = df["description"].fillna("NOT SPECIFIED")
    df["block"] = df["block"].fillna("UNKNOWN BLOCK")
    df["fbi_code"] = df["fbi_code"].fillna("UNKNOWN")
    df["ward"] = pd.to_numeric(df["ward"], errors="coerce").fillna(-1).astype(int)
    df["community_area"] = (
        pd.to_numeric(df["community_area"], errors="coerce").fillna(-1).astype(int)
    )

    # 2. Identify and remove duplicate records based on unique crime ID
    df["id"] = df["id"].astype(str).str.strip()
    duplicates_removed = int(df.duplicated(subset=["id"]).sum())
    df = df.drop_duplicates(subset=["id"], keep="first").reset_index(drop=True)

    # 3. Convert columns to appropriate data types
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    df["updated_on"] = pd.to_datetime(df["updated_on"], errors="coerce")
    df["latitude"] = pd.to_numeric(df["latitude"], errors="coerce").astype(float)
    df["longitude"] = pd.to_numeric(df["longitude"], errors="coerce").astype(float)
    df["district"] = pd.to_numeric(df["district"], errors="coerce").astype(int)
    df["year"] = df["date"].dt.year.astype(int)
    df["arrest"] = _to_bool(df["arrest"])
    df["domestic"] = _to_bool(df["domestic"])

    # Drop any row whose essential date/coordinate conversion failed
    df = df.dropna(subset=["date", "latitude", "longitude"]).reset_index(drop=True)

    # Extract date/time features
    df["incident_date"] = df["date"].dt.strftime("%Y-%m-%d %H:%M:%S")
    df["hour"] = df["date"].dt.hour.astype(int)
    df["day_of_week"] = df["date"].dt.day_name()
    df["month"] = df["date"].dt.month.astype(int)

    # 4. Standardize and normalize text columns
    text_columns = [
        "case_number",
        "primary_type",
        "description",
        "location_description",
        "block",
        "fbi_code",
    ]
    for col in text_columns:
        df[col] = (
            df[col]
            .astype(str)
            .str.strip()
            .str.replace(r"\s+", " ", regex=True)
            .str.upper()
        )

    # 5. Numerical operations using NumPy
    df["distance_from_loop_km"] = _haversine_km(
        df["latitude"].to_numpy(dtype=float),
        df["longitude"].to_numpy(dtype=float),
        CHICAGO_LOOP_LAT,
        CHICAGO_LOOP_LON,
    )

    hours_arr = df["hour"].to_numpy(dtype=int)
    conditions = [
        (hours_arr >= 0) & (hours_arr < 6),
        (hours_arr >= 6) & (hours_arr < 12),
        (hours_arr >= 12) & (hours_arr < 18),
        (hours_arr >= 18) & (hours_arr <= 23),
    ]
    choices = ["Night", "Morning", "Afternoon", "Evening"]
    df["time_of_day"] = np.select(conditions, choices, default="Unknown")

    dist_values = df["distance_from_loop_km"].to_numpy(dtype=float)
    numpy_stats = {
        "mean_distance_km": float(np.round(np.mean(dist_values), 3)) if len(dist_values) else 0.0,
        "median_distance_km": float(np.round(np.median(dist_values), 3)) if len(dist_values) else 0.0,
        "std_distance_km": float(np.round(np.std(dist_values), 3)) if len(dist_values) else 0.0,
        "p90_distance_km": float(np.round(np.percentile(dist_values, 90), 3)) if len(dist_values) else 0.0,
    }

    # 6. Multi-condition filtering (nighttime incidents within 5 km of downtown with arrest)
    filtered_df = df[
        (df["arrest"] == True)  # noqa: E712
        & (df["time_of_day"].isin(["Night", "Evening"]))
        & (df["distance_from_loop_km"] <= 5.0)
    ]

    # 7. GroupBy with multiple aggregation functions
    grouped_by_type = (
        df.groupby("primary_type", as_index=False)
        .agg(
            incident_count=("id", "count"),
            arrest_rate=("arrest", "mean"),
            domestic_rate=("domestic", "mean"),
            avg_distance_km=("distance_from_loop_km", "mean"),
        )
        .sort_values("incident_count", ascending=False)
    )
    grouped_by_type["arrest_rate"] = (grouped_by_type["arrest_rate"] * 100).round(2)
    grouped_by_type["domestic_rate"] = (grouped_by_type["domestic_rate"] * 100).round(2)
    grouped_by_type["avg_distance_km"] = grouped_by_type["avg_distance_km"].round(2)

    # 8. Reshaping operation using pivot_table()
    crime_time_pivot = pd.pivot_table(
        df,
        index="primary_type",
        columns="time_of_day",
        values="id",
        aggfunc="count",
        fill_value=0,
    )
    ordered_cols = [c for c in ["Morning", "Afternoon", "Evening", "Night"] if c in crime_time_pivot.columns]
    crime_time_pivot = crime_time_pivot[ordered_cols]

    # Select clean, ordered output columns for SQLite3 storage
    final_columns = [
        "id",
        "case_number",
        "incident_date",
        "primary_type",
        "description",
        "location_description",
        "block",
        "fbi_code",
        "arrest",
        "domestic",
        "district",
        "ward",
        "community_area",
        "year",
        "month",
        "hour",
        "day_of_week",
        "time_of_day",
        "latitude",
        "longitude",
        "distance_from_loop_km",
    ]
    cleaned_df = df[final_columns].copy()
    missing_after = cleaned_df.isna().sum().to_dict()

    metadata = {
        "records_before_cleaning": initial_count,
        "duplicates_removed": duplicates_removed,
        "records_after_cleaning": len(cleaned_df),
        "missing_before_count": int(sum(missing_before.values())),
        "missing_after_count": int(sum(missing_after.values())),
        "numpy_distance_stats": numpy_stats,
        "filtered_downtown_evening_night_arrests": len(filtered_df),
        "grouped_by_type": grouped_by_type,
        "crime_time_pivot": crime_time_pivot,
    }

    print("=" * 60)
    print("[CLEANER] Cleaning & Transformation Summary")
    print(f"  Records In              : {initial_count}")
    print(f"  Duplicates Removed      : {duplicates_removed}")
    print(f"  Records Out             : {len(cleaned_df)}")
    print(f"  Missing Values (Before) : {metadata['missing_before_count']}")
    print(f"  Missing Values (After)  : {metadata['missing_after_count']}")
    print(f"  NumPy Distance Stats    : {numpy_stats}")
    print(
        f"  Filtered Subset (Arrest + Evening/Night + <=5km Loop): {len(filtered_df)} records"
    )
    print("\n  Top 5 Crime Types (GroupBy Aggregation):")
    print(grouped_by_type.head(5).to_string(index=False))
    print("\n  Reshaped Pivot Table (Top 5 Crime Types x Time of Day):")
    top5_types = grouped_by_type["primary_type"].head(5).tolist()
    print(crime_time_pivot.loc[crime_time_pivot.index.isin(top5_types)].to_string())
    print("=" * 60)

    return cleaned_df, metadata
