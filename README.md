# NOAA GHCN-Daily Weather Pipeline

An ELT pipeline that loads 30 years (1997-2026) of daily weather data from
NOAA, applies quality checks, and writes versioned Delta tables. It processes
856 million rows on a laptop, without Spark or a server.

The next stage will calculate growing degree days (GDD), a measure of
accumulated heat used to predict crop growth stages.

## Architecture

```mermaid
flowchart LR
    A[NOAA GHCN-Daily<br/>S3 Parquet] -->|ingest.py| B[(DuckDB<br/>one table per year)]
    B -->|transform.py| C[Delta: cleaned]
    B -->|transform.py| D[Delta: rejected]
    C -.->|planned| E[GDD models]
```

## Results

| | Rows |
|---|---|
| Raw | 855,822,007 |
| Cleaned | 853,891,795 |
| Rejected | 1,930,212 (0.23%) |

For every year, cleaned + rejected equals the raw row count.

The rejection rate falls from 0.3-0.4% in the early years to about 0.1% from
2016 onward.

## Data

- **Source:** `s3://noaa-ghcn-pds` (public, no AWS account needed)
- **Elements:** TMAX, TMIN, PRCP, SNOW, SNWD
- **Grain:** one row per station, date and element

## Cleaning rules

A row is rejected, with a reason, if:

1. It failed a NOAA quality check (`Q_FLAG` is not blank)
2. Its value is null
3. It duplicates another row's station, date and element

Rejected rows go to their own table, so nothing is dropped silently.

## Design decisions

- **DuckDB, not Spark.** The cleaning query takes under 4 seconds per year
  (about 28 million rows) in the two years I profiled. Spark would make sense
  if the data no longer fit on one machine.
- **Delta for cleaned data.** NOAA can revise past data. Delta lets me replace
  one year atomically and keeps version history.
- **Partitioned by year.** This matches how data is loaded. Rerunning a year
  replaces only that year.

## How to run

Requires Docker.

```bash
docker compose build

# Ingest, then transform
docker compose up

# One stage only
docker compose run --rm ingest
docker compose run --rm --no-deps transform
```

Output is written to `./data`.

## Limitations and next steps

- [ ] Convert `DATE` to a date type and values to standard units (temperature
      and precipitation are stored in tenths)
- [ ] Add a stations table and filter to the US Corn Belt
- [ ] Build GDD models: current season and historical normal
- [ ] Automate the row count checks
- [ ] Add orchestration

2026 is a partial year.