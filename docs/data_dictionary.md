# Data Dictionary — Chicago Crimes Pipeline

**Source API:** Chicago Data Portal — *Crimes - 2001 to Present* (`https://data.cityofchicago.org/resource/ijzp-q8t2.json`)  
**Target Relational Table:** `crimes` in `data/output.db` (SQLite3)

| Column Name | Raw API Type | SQLite3 Type | Category | Description | Validation / Cleaning Rule |
|---|---|---|---|---|---|
| `id` | String (numeric) | `TEXT PRIMARY KEY` | Identifier / Numerical | Unique incident identifier assigned by Chicago PD | Required, unique, positive numeric (`Pandera Rule 1`); PK prevents duplicates |
| `case_number` | String | `TEXT NOT NULL` | Categorical / ID | Chicago PD Records Division (RD) case number | Required, alphanumeric 6–12 chars (`Pandera Rule 2`), uppercased |
| `incident_date` (`date`) | ISO 8601 String | `TEXT NOT NULL` | Date/Time | Timestamp when the crime incident occurred | Valid datetime 2001–2026 (`Pandera Rule 3`), formatted `YYYY-MM-DD HH:MM:SS` |
| `primary_type` | String | `TEXT NOT NULL` | Categorical | Primary IUCR crime classification (e.g., THEFT, BATTERY) | Required, length >= 2 (`Pandera Rule 4`), trimmed & uppercased |
| `description` | String | `TEXT` | Categorical | Secondary subcategory of the primary crime type | Missing filled with `"NOT SPECIFIED"`, trimmed & uppercased |
| `location_description` | String | `TEXT` | Categorical | Description of location where incident occurred (e.g., STREET) | Missing filled with `"UNKNOWN"`, trimmed & uppercased |
| `block` | String | `TEXT` | Categorical | Partially redacted street block address | Missing filled with `"UNKNOWN BLOCK"`, normalized whitespace |
| `fbi_code` | String | `TEXT` | Categorical | FBI National Incident-Based Reporting System code | Missing filled with `"UNKNOWN"`, trimmed & uppercased |
| `arrest` | Boolean / String | `INTEGER NOT NULL` | Categorical (Boolean) | Whether an arrest was made (`1` = True, `0` = False) | Valid boolean (`Pandera Rule 5`), stored as `0`/`1` with `CHECK` constraint |
| `domestic` | Boolean / String | `INTEGER NOT NULL` | Categorical (Boolean) | Whether the incident was domestic-related (`1` = True, `0` = False) | Valid boolean (`Pandera Rule 5`), stored as `0`/`1` with `CHECK` constraint |
| `district` | String (numeric) | `INTEGER NOT NULL` | Numerical | Chicago Police District number | Required integer in range `1..25` (`Pandera Rule 6`) |
| `ward` | String (numeric) | `INTEGER` | Numerical | City Council Ward number | Missing filled with `-1`, cast to `int` |
| `community_area` | String (numeric) | `INTEGER` | Numerical | Chicago Community Area code (`1..77`) | Missing filled with `-1`, cast to `int` |
| `year` | Derived from `date` | `INTEGER NOT NULL` | Numerical / Date | Calendar year of the incident | Extracted from parsed `date` |
| `month` | Derived from `date` | `INTEGER NOT NULL` | Numerical / Date | Calendar month (`1..12`) | Extracted from parsed `date` |
| `hour` | Derived from `date` | `INTEGER NOT NULL` | Numerical / Date | Hour of day (`0..23`) | Extracted from parsed `date` |
| `day_of_week` | Derived from `date` | `TEXT NOT NULL` | Categorical / Date | Day name (Monday–Sunday) | Extracted from parsed `date` |
| `time_of_day` | Derived (NumPy) | `TEXT NOT NULL` | Categorical | Period of day (`Night`, `Morning`, `Afternoon`, `Evening`) | Engineered via `np.select` from `hour` |
| `latitude` | String (float) | `REAL NOT NULL` | Numerical (Geo) | Latitude coordinate of the incident | Required float within `[41.60, 42.05]` (`Pandera Rule 7`) |
| `longitude` | String (float) | `REAL NOT NULL` | Numerical (Geo) | Longitude coordinate of the incident | Required float within `[-87.95, -87.50]` (`Pandera Rule 7`) |
| `distance_from_loop_km` | Derived (NumPy) | `REAL NOT NULL` | Numerical | Great-circle distance (km) from downtown Chicago (The Loop) | Computed via vectorized NumPy Haversine formula |
