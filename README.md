# Global climate analysis with NOAA GSOD (Spark RDD, Java)

## Data setup

Create a `data/` folder in the repository root (it is git-ignored).

- Download the **2022, 2023 and 2024** archives from [NOAA GSOD](https://www.ncei.noaa.gov/data/global-summary-of-the-day/archive/) and extract each year into `data/2022/`, `data/2023/` and `data/2024/` (one CSV per station).
- Save [country-list.txt](https://www.ncei.noaa.gov/pub/data/noaa/country-list.txt) as `data/country-list.txt`.

```bash
mkdir -p data && cd data
curl -LO https://www.ncei.noaa.gov/pub/data/noaa/country-list.txt
for y in 2022 2023 2024; do
  curl -L -o $y.tar.gz https://www.ncei.noaa.gov/data/global-summary-of-the-day/archive/$y.tar.gz
  mkdir -p $y && tar -xzf $y.tar.gz -C $y && rm $y.tar.gz
done
```

## Build and run

JDK 17, Maven, Spark 3.4.x (`spark-submit` on the PATH).

```bash
mvn clean package -DskipTests
JAR=target/wordcount-spark-1.0-SNAPSHOT-jar-with-dependencies.jar

# development: one year
spark-submit --master 'local[*]' --driver-memory 8g --class org.example.Main $JAR \
  'data/2022/*.csv' data/country-list.txt output-2022

# final results: three years; --wait keeps the Spark UI (http://localhost:4040) open at the end
spark-submit --master 'local[*]' --driver-memory 8g --class org.example.Main $JAR \
  'data/202[234]/*.csv' data/country-list.txt output --wait
```

Arguments: `<input csv> <country-list.txt> [output dir] [--no-cache] [--wait]`.
In IntelliJ, run `org.example.Main` with the VM option `-Dspark.master=local[*]`.

## Code: one class per task, in the order of the subject

`Main` only calls the steps in order:

| Step | Class | What it does |
|---|---|---|
| Task 1 | `Task1LoadAndClean` | quote-aware CSV parsing (OpenCSV), header / malformed lines removed, missing codes per field, F→C, inch→mm, knot→km/h, accumulators per reason |
| Task 2 | `Task2Enrich` | year, month, season (swapped for latitude < 0), FRSHTT → 6 flags, FIPS code → country name with a broadcast map, list of unmapped codes |
| (cache) | `Main` | the enriched RDD is persisted with `MEMORY_AND_DISK` and reused by every analysis |
| Task 3.A | `Task3ATemperature` | monthly / yearly averages per station and country, trend, top 10 warming / cooling, warmest year, top 10 daily maximum |
| Task 3.B | `Task3BPrecipitation` | seasonal average daily precipitation per country, wettest country |
| Task 3.C | `Task3CExtremes` | extreme-event days per country and year, highest gust |
| Task 4 | `Task4SaveResults` | writes every result as one CSV with header and units, and `summary.txt` |
| Validation | `Validation` | ranges, min ≤ avg ≤ max, coverage, hemisphere, Lisbon / Oslo, mapping spot-check |
| E1 | `ExperimentE1`, `scripts/run_e1.sh` | scalability runs (local[1]/[2]/[4], then 1/2/3 years) |
| E2 | `ExperimentE2` | groupByKey vs reduceByKey, broadcast vs RDD join |

Data types: `Observation` (after Task 1), `WeatherDay` (after Task 2), `SumCount` (sum, count) for every average,
`Station`, `CountryYear` as keys. Every wide transformation is marked `// SHUFFLE -> new stage` in the code,
and every job has a `setJobDescription` so it can be found in the Spark UI.

## Outputs (in the output directory)

| File | Columns |
|---|---|
| `cleaning_report.csv` | reason, count (accumulators of Task 1) |
| `unmapped_codes.csv` | fips_code, n_records |
| `temp_monthly.csv` | country_name, station_id, station_name, year, month, avg_temp_c, n_days |
| `temp_monthly_country.csv` | country_name, year, month, avg_temp_c, n_station_days |
| `temp_yearly_station.csv` / `temp_yearly_country.csv` | yearly averages |
| `temp_yearly_trend.csv` | country_name, n_years, n_stations, trend_c_per_year |
| `temp_yearly_trend_station.csv` | country_name, station_id, station_name, n_years, trend_c_per_year |
| `temp_trend_top10.csv` | direction (warming / cooling), rank, country_name, n_stations, trend_c_per_year |
| `temp_yearly_consistent_stations.csv` | year, avg_temp_c, n_stations, n_station_days |
| `top_max_temp_stations.csv` | rank, station_id, station_name, country_name, date, temp_max_c |
| `precip_seasonal.csv` | country_name, season, avg_daily_precip_mm, n_days |
| `extremes_by_country.csv` | country_name, year, n_station_days, heat / wind / heavy-rain / thunder / snow-ice / hail / tornado days |
| `summary.txt` | warmest year, wettest country, highest gust |
| `validation.txt` | results of the validation checks |

## Rules and thresholds

Cleaning (Task 1)
- Missing codes: TEMP / MAX / MIN `9999.9`, PRCP `99.99` or `PRCP_ATTRIBUTES = I`, GUST `999.9`. A missing value only removes that field, not the day.
- The missing code is checked before the conversion. A converted temperature outside [-90, 60] °C is treated as invalid.
- Country code = last word of NAME (`"LISBOA GEOFISICA, PO"` → PO, `"..., AL US"` → US). Codes are FIPS, not ISO.

Temperature (Task 3.A)
- A station-month is shown with ≥ 20 valid days; a station-year is valid with ≥ 300 valid days.
- Country averages pool the station-days: sum / count over all stations, not an average of station averages.
- Trend: least-squares slope of the yearly means (°C per year). With three years it is a tendency, not a climate trend.
- Trend and warmest year use a consistent set: the stations valid (≥ 300 days) in every year of the input.
  Countries are ranked (top 10) only with ≥ 3 such stations.

Precipitation (Task 3.B)
- Only reported days count: a missing report is removed from the sum and the count; a reported 0 is counted.
- Seasonal table: pools the years; stations without a valid latitude have no season and are left out.
- Wettest country: total / reported station-days over all reported days (also without latitude),
  only countries with ≥ 365 reported station-days; ties ordered by name.

Extreme events (Task 3.C), counted in station-days per country and year
- heat day: MAX ≥ 40 °C; high-wind day: GUST ≥ 34 kn (63 km/h); heavy-rain day: PRCP ≥ 50 mm;
  thunder, snow/ice, hail, tornado days from FRSHTT.
