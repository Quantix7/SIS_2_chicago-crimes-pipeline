"""Stage 6: Exploratory Data Analysis (EDA) and Visualizations from SQLite3."""

import sqlite3
import sys
from pathlib import Path
from typing import Dict, List

import matplotlib
matplotlib.use("Agg")  # Headless backend for reliable PNG saving on any OS
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns

from src.config import (
    CHICAGO_LOOP_LAT,
    CHICAGO_LOOP_LON,
    DB_PATH,
    EDA_SUMMARY_PATH,
    FIGURES_DIR,
)


def run_eda_and_visualizations(
    db_path: Path = DB_PATH, figures_dir: Path = FIGURES_DIR
) -> Dict[str, object]:
    """Load processed data from SQLite3, compute EDA stats, and save 4 figures."""
    if not db_path.exists():
        raise FileNotFoundError(
            f"Database not found at {db_path}. Run the pipeline loader first."
        )

    figures_dir.mkdir(parents=True, exist_ok=True)
    sns.set_theme(style="whitegrid")

    with sqlite3.connect(db_path) as conn:
        df = pd.read_sql_query("SELECT * FROM crimes;", conn)

    if df.empty:
        raise RuntimeError("No records found in SQLite3 `crimes` table.")

    # Convert SQLite integer flags back to readable labels for EDA
    df["arrest_label"] = df["arrest"].map({1: "Arrest Made", 0: "No Arrest"})
    df["domestic_label"] = df["domestic"].map({1: "Domestic", 0: "Non-Domestic"})

    # Compute descriptive & grouped statistics
    numeric_cols = ["district", "hour", "latitude", "longitude", "distance_from_loop_km"]
    numeric_summary = df[numeric_cols].describe().round(3)

    top_crimes = df["primary_type"].value_counts().head(10)
    top_locations = df["location_description"].value_counts().head(10)
    arrest_rate_overall = df["arrest"].mean() * 100.0
    domestic_rate_overall = df["domestic"].mean() * 100.0

    grouped_district = (
        df.groupby("district")
        .agg(
            incidents=("id", "count"),
            arrest_rate_pct=("arrest", lambda s: round(s.mean() * 100.0, 2)),
            avg_distance_km=("distance_from_loop_km", lambda s: round(s.mean(), 2)),
        )
        .sort_values("incidents", ascending=False)
        .head(10)
    )

    summary_lines = [
        "CHICAGO CRIMES PIPELINE - EXPLORATORY DATA ANALYSIS SUMMARY",
        "=" * 65,
        f"Dataset Dimensions     : {df.shape[0]} rows x {df.shape[1]} columns",
        f"Date Range             : {df['incident_date'].min()} to {df['incident_date'].max()}",
        f"Unique Crime Types     : {df['primary_type'].nunique()}",
        f"Overall Arrest Rate    : {arrest_rate_overall:.2f}%",
        f"Domestic Incident Rate : {domestic_rate_overall:.2f}%",
        "",
        "DATA TYPES:",
        df.dtypes.to_string(),
        "",
        "NUMERICAL DESCRIPTIVE STATISTICS:",
        numeric_summary.to_string(),
        "",
        "TOP 10 CRIME TYPES:",
        top_crimes.to_string(),
        "",
        "TOP 10 INCIDENT LOCATIONS:",
        top_locations.to_string(),
        "",
        "TOP 10 POLICE DISTRICTS (GROUPED ANALYSIS):",
        grouped_district.to_string(),
        "",
    ]
    summary_text = "\n".join(summary_lines)
    EDA_SUMMARY_PATH.write_text(summary_text, encoding="utf-8")

    generated_files: List[str] = []

    # ------------------------------------------------------------------
    # Figure 1: Top 10 Reported Crime Types (Horizontal Bar Chart)
    # ------------------------------------------------------------------
    fig, ax = plt.subplots(figsize=(10, 6))
    top10_df = top_crimes.reset_index()
    top10_df.columns = ["primary_type", "count"]
    colors = plt.cm.viridis(np.linspace(0.2, 0.85, len(top10_df)))
    bars = ax.barh(top10_df["primary_type"], top10_df["count"], color=colors)
    ax.invert_yaxis()
    ax.set_title("Top 10 Reported Crime Types in Chicago", fontsize=14, fontweight="bold", pad=12)
    ax.set_xlabel("Number of Reported Incidents", fontsize=11)
    ax.set_ylabel("Primary Crime Type", fontsize=11)
    for container in ax.containers:
        ax.bar_label(container, padding=4, fontsize=9)
    plt.tight_layout()
    fig1_path = figures_dir / "01_top_crime_types.png"
    fig.savefig(fig1_path, dpi=300)
    plt.close(fig)
    generated_files.append(str(fig1_path))

    # ------------------------------------------------------------------
    # Figure 2: Crime Incidents by Hour of Day and Arrest Status
    # ------------------------------------------------------------------
    fig, ax = plt.subplots(figsize=(11, 5.5))
    hourly = (
        df.groupby(["hour", "arrest_label"])
        .size()
        .unstack(fill_value=0)
        .reindex(range(24), fill_value=0)
    )
    for col in ["No Arrest", "Arrest Made"]:
        if col not in hourly.columns:
            hourly[col] = 0
    hourly = hourly[["No Arrest", "Arrest Made"]]
    hourly.plot(kind="bar", stacked=True, color=["#4C72B0", "#DD8452"], ax=ax)
    ax.set_title(
        "Reported Crime Incidents by Hour of Day and Arrest Status",
        fontsize=14,
        fontweight="bold",
        pad=12,
    )
    ax.set_xlabel("Hour of Day (0 = Midnight, 23 = 11 PM)", fontsize=11)
    ax.set_ylabel("Number of Incidents", fontsize=11)
    ax.legend(title="Outcome")
    ax.set_xticklabels([str(h) for h in range(24)], rotation=0)
    plt.tight_layout()
    fig2_path = figures_dir / "02_crimes_by_hour_and_arrest.png"
    fig.savefig(fig2_path, dpi=300)
    plt.close(fig)
    generated_files.append(str(fig2_path))

    # ------------------------------------------------------------------
    # Figure 3: Heatmap of Top 10 Crime Types x Time of Day (Pivot Table)
    # ------------------------------------------------------------------
    top10_names = top_crimes.index.tolist()
    pivot_df = pd.pivot_table(
        df[df["primary_type"].isin(top10_names)],
        index="primary_type",
        columns="time_of_day",
        values="id",
        aggfunc="count",
        fill_value=0,
    )
    time_order = [t for t in ["Morning", "Afternoon", "Evening", "Night"] if t in pivot_df.columns]
    pivot_df = pivot_df.reindex(index=top10_names, columns=time_order, fill_value=0)

    fig, ax = plt.subplots(figsize=(9, 6.5))
    sns.heatmap(
        pivot_df,
        annot=True,
        fmt="d",
        cmap="YlOrRd",
        linewidths=0.5,
        cbar_kws={"label": "Incident Count"},
        ax=ax,
    )
    ax.set_title(
        "Crime Frequency Heatmap: Top 10 Crime Types by Time of Day",
        fontsize=13,
        fontweight="bold",
        pad=12,
    )
    ax.set_xlabel("Time of Day", fontsize=11)
    ax.set_ylabel("Primary Crime Type", fontsize=11)
    plt.tight_layout()
    fig3_path = figures_dir / "03_crime_time_heatmap.png"
    fig.savefig(fig3_path, dpi=300)
    plt.close(fig)
    generated_files.append(str(fig3_path))

    # ------------------------------------------------------------------
    # Figure 4: Geospatial Distribution of Reported Crimes in Chicago
    # ------------------------------------------------------------------
    fig, ax = plt.subplots(figsize=(8.5, 8))
    sns.scatterplot(
        data=df,
        x="longitude",
        y="latitude",
        hue="arrest_label",
        palette={"No Arrest": "#3b75af", "Arrest Made": "#d62728"},
        alpha=0.7,
        s=45,
        ax=ax,
    )
    ax.scatter(
        [CHICAGO_LOOP_LON],
        [CHICAGO_LOOP_LAT],
        color="black",
        marker="*",
        s=220,
        zorder=5,
        label="Downtown (The Loop)",
    )
    ax.set_title(
        "Geospatial Distribution of Reported Crime Incidents in Chicago",
        fontsize=13,
        fontweight="bold",
        pad=12,
    )
    ax.set_xlabel("Longitude", fontsize=11)
    ax.set_ylabel("Latitude", fontsize=11)
    ax.legend(title="Incident Status / Reference")
    plt.tight_layout()
    fig4_path = figures_dir / "04_chicago_crime_map.png"
    fig.savefig(fig4_path, dpi=300)
    plt.close(fig)
    generated_files.append(str(fig4_path))

    print("=" * 60)
    print("[EDA] Exploratory Data Analysis Complete")
    print(f"  Rows Analyzed          : {len(df)}")
    print(f"  Overall Arrest Rate    : {arrest_rate_overall:.2f}%")
    print(f"  Domestic Incident Rate : {domestic_rate_overall:.2f}%")
    print(f"  Summary Saved To       : {EDA_SUMMARY_PATH}")
    print("  Generated Visualizations:")
    for path in generated_files:
        print(f"    - {path}")
    print("=" * 60)

    return {
        "rows_analyzed": len(df),
        "arrest_rate_pct": round(arrest_rate_overall, 2),
        "domestic_rate_pct": round(domestic_rate_overall, 2),
        "generated_figures": generated_files,
        "summary_file": str(EDA_SUMMARY_PATH),
    }


def main() -> None:
    try:
        run_eda_and_visualizations()
    except Exception as exc:
        print(f"[EDA ERROR] {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
