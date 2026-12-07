# Data Setup

Create a `data/` folder inside `wordcount-spark/`.

- Download the **2022, 2023, and 2024** weather data and extract each year into `data/2022/`, `data/2023/`, and `data/2024/`, respectively. [NOAA GSOD](https://www.ncei.noaa.gov/data/global-summary-of-the-day/)
- Save the country code list as `data/country-list.txt`. [country-list.txt](https://www.ncei.noaa.gov/pub/data/noaa/country-list.txt)

## Precipitation analysis

Run `org.example.ClimateSession1` with JDK 17. With `wordcount-spark` as the working directory, use these program arguments for development:

```text
data/2022/*.csv data/country-list.txt output-2022
```

For the full analysis, use `data/202[234]/*.csv data/country-list.txt output`. The output directory is optional and defaults to `output`. Each run writes `precip_seasonal.csv` and `summary.txt` to the driver's local output directory, replacing previous copies there.

- One observation is one station on one date. Blank, invalid, or missing precipitation amounts (`99.99` inches or `PRCP_ATTRIBUTES=I`) are excluded from both the total and the count. A reported zero is counted. Reported numeric amounts are used as supplied by GSOD, without requiring full 24-hour accumulation.
- The seasonal table pools years and divides each country's seasonal precipitation total by its number of reported station-days. Seasons are reversed for stations south of the equator. Records without a valid latitude are omitted from this table.
- The wettest country is the one with the highest total precipitation divided by the number of reported station-days across the selected input. Reports without a valid latitude still count for this ranking. Countries tied on this average are ordered by name.
