# NOAA GHCN-Daily Weather Pipeline

An ELT pipeline that loads 30 years (1997-2026) of daily weather data from
NOAA, applies quality checks, and writes versioned Delta tables. It processes
856 million rows on a laptop, without Spark or a server. Runs are incremental:
only years whose source files changed are reloaded and reprocessed.

The next stage will calculate growing degree days (GDD), a measure of
accumulated heat used to predict crop growth stages.

## Architecture

```mermaid
flowchart LR
    A[NOAA GHCN-Daily<br/>S3 Parquet] -->|ingest.py| B[(DuckDB<br/>one table per year)]
    A -.->|file listing| M[(manifest)]
    M -->|changed years| T{transform.py}
    B --> T
    T --> C[Delta: cleaned]
    T --> D[Delta: rejected]
    T --> L[(transform_log)]
    C -.->|planned| E[GDD models]
```

`manifest` and `transform_log` are tables in the same DuckDB file as the
yearly data.

## Results

| | Rows |
|---|---|
| Ingested (5 elements) | 855,822,007 |
| Cleaned | 853,891,795 |
| Rejected | 1,930,212 (0.23%) |

For every year, cleaned + rejected equals the ingested row count. The
difference is recorded per year in `transform_log` (`rowcount_delta`).

The rejection rate falls from 0.3-0.4% in the early years to about 0.1% from
2016 onward.

## Data

- **Source:** `s3://noaa-ghcn-pds` (public, no AWS account needed)
- **Elements:** TMAX, TMIN, PRCP, SNOW, SNWD. Ingest keeps only these five, so
  "ingested" counts are after that filter.
- **Grain:** one row per station, date and element

## Cleaning rules

A row is rejected, with a reason, if:

1. It failed a NOAA quality check (`Q_FLAG` is not blank)
2. Its value is null
3. It duplicates another row's station, date and element

Duplicates are found among rows that passed the first two checks. Of a set of
duplicates, the row kept is the one with the earliest `OBS_TIME`, then
`S_FLAG`, then `DATA_VALUE`. If a row has both a quality flag and a null value,
its reason is recorded as `Null DATA_VALUE`.

Rejected rows go to their own table, so nothing is dropped silently.

## Incremental loading

NOAA updates these files daily, so the pipeline tracks what it has loaded.

**Ingest.** For each year, ingest lists the year's Parquet files and takes the
latest last-modified time. If it is newer than the value in the year's most
recent `manifest` row, or the year has never been loaded, the year is reloaded
and a new manifest row is added. Otherwise the year is skipped. Each manifest
row records the run timestamp, year, total file size, latest last-modified
time and rows loaded.

**Transform.** A year is transformed only if its latest manifest row has no
matching row in `transform_log`. Each log row records the ingest run it
processed, the input, cleaned and rejected counts, and their difference. A
year is logged only after both Delta writes finish, so a failed year is
retried on the next run.

**Forcing a rerun.** Delete