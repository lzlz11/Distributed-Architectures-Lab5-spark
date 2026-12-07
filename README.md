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

JDK 17, Maven, Spark 4.3.0 built for Scala 2.13 (`spark-submit` on the PATH). The Spark version of `pom.xml`
(`spark.version`, artifact `spark-core_2.13`) must match the installed Spark: check with `spark-submit --version`.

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

Arguments: `<input csv> <country-list.txt> [output dir] [options]`.

| Option | Effect |
|---|---|
| `--partitions=N` | number of partitions after loading (default 48). `--partitions=0` keeps one partition per file |
| `--no-cache` | do not persist the cleaned RDD (cache comparison) |
| `--raw-codes` | use the country code written in each record, without the station reference (see "Country codes") |
| `--wait` | keep the application and the Spark UI open at the end |

In IntelliJ, run `org.example.Main` with the VM option `-Dspark.master=local[*]`.

## Partitions: why `coalesce(48)` after loading

GSOD is made of small files: one CSV of about 75 KB per station and per year, 12 319 files for 2022 and
36 789 for 2022–2024. `textFile` creates one partition per file, and a shuffle keeps the number of
partitions of its parent by default. Without `coalesce`:

| | 1 year | 3 years |
|---|---|---|
| partitions = tasks per stage | 12 319 | 36 789 |
| shuffle index files, per shuffle (map tasks × reduce partitions × 8 bytes) | about 1.2 GB | about 10.8 GB |
| time per job (measured, 12 cores) | about 25 s | 7 to 12 min |

The cost grows with the square of the number of files, and the time is spent scheduling tiny tasks,
not computing. `Task1LoadAndClean` therefore calls `coalesce(48)` right after `textFile`: it is a narrow
transformation (no shuffle), each task reads several files one after the other, and every later stage has
48 tasks. `--partitions=0` disables it; `scripts/run_e1.sh` uses it once, on one year, to measure the difference.

## Country codes: FIPS, but some ISO codes in 2024

NAME "normally" ends with a FIPS code. In the 2024 files, about 250 stations were renamed with ISO codes,
and the same two letters can mean another country in `country-list.txt` (FIPS):

| Station | 2022–2023 | 2024 | 2024 code read as FIPS |
|---|---|---|---|
| Concordia and 13 other Antarctic stations | `AY` Antarctica | `AQ` | American Samoa |
| 139 Swiss stations | `SZ` Switzerland | `CH` | China |
| 6 Chinese stations | `CH` China | `CN` | Comoros |
| Turkey, Japan, Russia… | `TU`, `JA`, `RS` | `TR`, `JP`, `RU` | unmapped |

A translation table ISO → FIPS cannot repair this: in 2024 `CH` is written on Chinese stations (FIPS) and
on Swiss stations (ISO). `Task2Enrich` uses the history of each station instead:

1. `stationReferences`: for each station, the code and name of its earliest record (`reduceByKey`, about
   12 000 entries, collected and broadcast).
2. `enrich`: every record of the station gets the country of that reference code. The code written in the
   record is kept in `rawCountryCode`.
3. `country_code_changes.csv` lists the stations whose code differs from their reference code, and
   `validation.txt` (V7) counts the stations first seen in the last year, whose code cannot be checked.

The raw CSV files are never modified. `--raw-codes` disables the correction, to show its effect:
without the correction, American Samoa is below 0 °C in 2024.

## Code: one class per task, in the order of the subject

`Main` only calls the steps in order:

| Step | Class | What it does |
|---|---|---|
| Task 1 | `Task1LoadAndClean` | `textFile` + `coalesce(48)`, quote-aware CSV parsing (OpenCSV), header / malformed lines removed, missing codes per field, F→C, inch→mm, knot→km/h, accumulators per reason |
| (cache) | `Main` | the cleaned RDD is persisted with `MEMORY_AND_DISK` and reused by every job; Task 2 is a cheap narrow map on top of it |
| Task 2 | `Task2Enrich` | reference country code of each station, year, month, season (swapped for latitude < 0), FRSHTT → 6 flags, FIPS code → country name with a broadcast map, list of unmapped codes |
| Task 3.A | `Task3ATemperature` | monthly / yearly averages per station and country, trend, top 10 warming / cooling, warmest year, top 10 daily maximum |
| Task 3.B | `Task3BPrecipitation` | seasonal average daily precipitation per country, wettest country |
| Task 3.C | `Task3CExtremes` | extreme-event days per country and year, highest gust |
| Task 4 | `Task4SaveResults` | writes every result as one CSV with header and units, and `summary.txt` |
| Validation | `Validation` | ranges, min ≤ avg ≤ max, coverage, hemisphere, Lisbon / Oslo, mapping spot-check |
| E1 | `ExperimentE1`, `scripts/run_e1.sh` | scalability runs (local[1]/[2]/[4], then 1/2/3 years), plus one run with one partition per file |
| E2 | `ExperimentE2` | groupByKey vs reduceByKey, broadcast vs RDD join |

Data types: `Observation` (after Task 1), `WeatherDay` (after Task 2), `SumCount` (sum, count) for every average,
`Station`, `CountryYear` as keys. Every wide transformation is marked `// SHUFFLE -> new stage` in the code,
and every job has a `setJobDescription` so it can be found in the Spark UI.

## Outputs (in the output directory)

The files produced by the full run on 2022-2024 (Spark 4.3.0, local[*]) are in the output/ folder.

| File | Columns |
|---|---|
| `cleaning_report.csv` | reason, count (accumulators of Task 1) |
| `country_code_changes.csv` | station_id, station_name, reference_code, reference_country, other_code, other_code_in_country_list, first_date, n_records |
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

Country (Task 2)
- The country of a station is the country of its reference code: the code of its earliest record.
  The station name is taken from the same record, so a station has one name in every year.

Temperature (Task 3.A)
- A station-month is shown with ≥ 20 valid days; a station-year is valid with ≥ 300 valid days.
- A country-month is shown with ≥ 20 station-days, a country-year with ≥ 300 station-days.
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
