-- SQL Verification Queries for Chicago Crimes SQLite3 Database (data/output.db)

-- 1. Total record count and Primary Key uniqueness verification
SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT id) AS unique_ids
FROM crimes;

-- 2. Top 10 crime categories with arrest rate (%)
SELECT
    primary_type,
    COUNT(*) AS incident_count,
    ROUND(AVG(arrest) * 100.0, 2) AS arrest_rate_pct,
    ROUND(AVG(distance_from_loop_km), 2) AS avg_distance_km
FROM crimes
GROUP BY primary_type
ORDER BY incident_count DESC
LIMIT 10;

-- 3. Distribution of incidents by time of day
SELECT
    time_of_day,
    COUNT(*) AS incident_count,
    ROUND(AVG(arrest) * 100.0, 2) AS arrest_rate_pct
FROM crimes
GROUP BY time_of_day
ORDER BY incident_count DESC;

-- 4. Top 5 Police Districts by reported crime volume
SELECT
    district,
    COUNT(*) AS incident_count,
    ROUND(AVG(distance_from_loop_km), 2) AS avg_distance_km
FROM crimes
GROUP BY district
ORDER BY incident_count DESC
LIMIT 5;

-- 5. Data integrity check: verify zero NULLs in critical fields
SELECT
    SUM(CASE WHEN id IS NULL THEN 1 ELSE 0 END) AS null_ids,
    SUM(CASE WHEN incident_date IS NULL THEN 1 ELSE 0 END) AS null_dates,
    SUM(CASE WHEN primary_type IS NULL THEN 1 ELSE 0 END) AS null_types,
    SUM(CASE WHEN latitude IS NULL OR longitude IS NULL THEN 1 ELSE 0 END) AS null_coords
FROM crimes;
