# Analysis of Reported Crime Incidents in Chicago — End-to-End Streaming & Validation Pipeline (SIS2)

## 1. Project Overview
This project implements a complete end-to-end data engineering pipeline for the **Data Collection & Preparation** course (SIS2). It collects real-world crime incident data from the **City of Chicago Open Data Public API**, streams records through a real **Apache Kafka** broker (KRaft mode via Docker), validates incoming data using **Pandera**, cleans and transforms records with **pandas** and **NumPy**, loads them idempotently into **SQLite3**, and generates **Exploratory Data Analysis (EDA)** statistics and visualizations.

**Data Source:** City of Chicago — *Crimes - 2001 to Present*  
**API Endpoint:** `https://data.cityofchicago.org/resource/ijzp-q8t2.json` (no API key required)

---

## 2. Repository Structure
```text
chicago-crimes-pipeline/
├── docker-compose.yml        # Real Apache Kafka broker (KRaft mode)
├── requirements.txt          # Python dependencies
├── main.py                   # Full pipeline orchestrator
├── README.md                 # Setup and execution instructions
├── src/
│   ├── config.py             # Paths, API, and Kafka configuration
│   ├── api_client.py         # Stage 1: API data collection & raw saving
│   ├── producer.py           # Stage 2a: Kafka Producer (JSON serialization)
│   ├── consumer.py           # Stage 2b: Kafka Consumer (JSON deserialization)
│   ├── validator.py          # Stage 3: Pandera schema + 3 synthetic invalid tests
│   ├── cleaner.py            # Stage 4: pandas & NumPy cleaning, GroupBy, pivot_table
│   ├── loader.py             # Stage 5: SQLite3 storage & double-load idempotency
│   ├── verify_queries.sql    # Verification SQL queries
│   └── analysis.py           # Stage 6: EDA summary & 4 Matplotlib/Seaborn figures
├── data/
│   ├── raw_data.csv          # Preserved raw API records (generated at runtime)
│   ├── output.db             # SQLite3 relational database (generated at runtime)
│   └── ...
├── figures/                  # Generated PNG visualizations (300 DPI)
├── docs/
│   └── data_dictionary.md    # Complete field definitions and validation rules
└── report/
    ├── REPORT_TEMPLATE.md    # Structured 13-section report draft
    └── project_report.pdf    # Final PDF report
```

---

## 3. Software & Python Requirements
- **Python 3.10+** (tested on Python 3.10–3.12)
- **Docker Desktop** (for running the real Apache Kafka broker)
- **Git** (optional, for cloning/pushing to GitHub)

---

## 4. Installation & Environment Setup

1. Clone the repository and enter the project directory:
   ```bash
   git clone <your-repo-url>
   cd chicago-crimes-pipeline
   ```

2. Create and activate a Python virtual environment:
   - **Windows (PowerShell):**
     ```powershell
     python -m venv venv
     .\venv\Scripts\Activate.ps1
     ```
   - **macOS / Linux:**
     ```bash
     python3 -m venv venv
     source venv/bin/activate
     ```

3. Install required Python packages:
   ```bash
   pip install -r requirements.txt
   ```

---

## 5. Apache Kafka Broker Setup & Topic Configuration

1. Make sure **Docker Desktop** is running, then start the Kafka broker:
   ```bash
   docker compose up -d
   ```

2. Wait ~10–15 seconds for Kafka to initialize, then verify the container is running:
   ```bash
   docker ps
   ```

3. Explicitly create the `chicago_crimes` Kafka topic:
   ```bash
   docker exec -it chicago-kafka /opt/kafka/bin/kafka-topics.sh \
     --create --if-not-exists \
     --topic chicago_crimes \
     --bootstrap-server localhost:9092 \
     --partitions 1 --replication-factor 1
   ```

4. Verify the topic exists:
   ```bash
   docker exec -it chicago-kafka /opt/kafka/bin/kafka-topics.sh \
     --list --bootstrap-server localhost:9092
   ```

---

## 6. Executing the Pipeline

### Option A: Run the Complete End-to-End Pipeline (Recommended)
```bash
python main.py --limit 500
```
*(You can change `--limit` to any number >= 200, e.g., `--limit 300` during the oral defense.)*

### Option B: Run Producer and Consumer Separately (Step-by-Step Demonstration)
```bash
# 1. Collect raw data from the Chicago Crimes API
python -m src.api_client --limit 500

# 2. Publish collected records to Apache Kafka
python -m src.producer --topic chicago_crimes

# 3. Consume messages from Apache Kafka (stops automatically after 5s idle timeout)
python -m src.consumer --topic chicago_crimes

# 4. Run Pandera validation and synthetic error testing
python -m src.validator

# 5. Run EDA & generate figures from SQLite3 (after main.py has loaded output.db)
python -m src.analysis
```

---

## 7. Database Verification & Expected Outputs

After running `python main.py`, verify the following generated artifacts:
- `data/raw_data.csv` & `data/raw_data.json` — Raw untouched API records.
- `data/consumed_data.json` — Records received from Apache Kafka.
- `data/validation_errors.csv` — Detailed Pandera validation error log.
- `data/output.db` — SQLite3 database containing the `crimes` table.
- `data/pipeline_summary.json` — Record count reconciliation across all pipeline stages.
- `data/eda_summary.txt` — Complete descriptive and grouped statistics.
- `figures/01_top_crime_types.png` — Top 10 reported crime categories.
- `figures/02_crimes_by_hour_and_arrest.png` — Hourly crime distribution by arrest outcome.
- `figures/03_crime_time_heatmap.png` — Pivot table heatmap (Crime Type × Time of Day).
- `figures/04_chicago_crime_map.png` — Geospatial scatter plot of Chicago incidents.

To manually run SQL verification queries against `data/output.db`:
```bash
python -c "import sqlite3, pathlib; conn=sqlite3.connect('data/output.db'); print(conn.execute('SELECT COUNT(*), COUNT(DISTINCT id) FROM crimes').fetchall())"
```

---

## 8. Stopping Kafka
When finished, stop and remove the Kafka container:
```bash
docker compose down
```
