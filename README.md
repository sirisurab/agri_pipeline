# NOAA GHCN-Daily Weather Pipeline

An ELT pipeline that loads 30 years (1997-2026) of daily weather data from
NOAA, applies quality checks, and writes versioned Delta tables. It processes
856 million rows on a laptop, without Spark or a server. Runs are incremental:
only years whose source files changed are reloaded and reprocessed.

The next stage calculates growing degree days (GDD), a measure of accumulated heat used to predict crop growth stages. The dbt staging models are in place and the GDD models are in progress.

## Architecture

```mermaid
flowchart LR
    A[NOAA GHCN-Daily<br/>S3 Parquet + stations file] -->|ingest.py| B[(DuckDB<br/>one table per year + stations)]
    A -.->|file listing| M[(manifest)]
    M -->|changed datasets| T{transform.py}
    B --> T
    T --> C[Delta: cleaned]
    T --> D[Delta: rejected]
    T --> S[Delta: stations]
    T --> L[(transform_log)]
    C -->|delta_scan| E[dbt models<br/>GDD in progress]
    S -->|delta_scan| E
```

`manifest` and `transform_log` are tables in the same DuckDB file as the
yearly data.

## Quick start

Requires Docker. Data is written to `./data` on your machine.

```
docker compose run --rm ingest
docker compose run --rm --no-deps transform
```

Run ingest first, then transform. `--no-deps` stops transform from starting
ingest again. Ingest defaults to 1997-2026 and accepts `--start-year` and
`--end-year`.

## Results

| | Rows |
|---|---|
| Ingested (5 elements) | 855,822,007 |
| Cleaned | 853,891,795 |
| Rejected | 1,930,212 (0.23%) |

For every year, cleaned + rejected equals the ingested row count. The difference is recorded per year in `transform_log` (`rowcount_delta`). It is recorded, not enforced (see Limitations).

The rejection rate falls from 0.3-0.4% in the early years to about 0.1% from
2016 onward.

## Data

- **Source:** `s3://noaa-ghcn-pds` (public, no AWS account needed)
- **Elements:** TMAX, TMIN, PRCP, SNOW, SNWD. Ingest keeps only these five, so "ingested" counts are after that filter.
- **Grain:** one row per station, date and element
- **Stations:** the `ghcnd-stations.txt` file is loaded as its own table and
  is refreshed when the source file changes.

## Output

| Path | Contents |
|---|---|
| `data/noaa_ghcn.duckdb` | Yearly staging tables, stations, `manifest`, `transform_log` |
| `data/noaa_ghcn_cleaned` | Delta table of cleaned rows, partitioned by year |
| `data/noaa_ghcn_rejected` | Delta table of rejected rows, with a reason for each |
| `data/noaa_stations` | Delta table of stations |
| `data/profiles` | DuckDB query profiles for each transform step |

## Cleaning rules

A row is rejected, with a reason, if:

1. Its value is null
2. It failed a NOAA quality check (`Q_FLAG` is not blank)
3. It duplicates another row's station, date and element

Duplicates are found among rows that passed the first two checks. Of a set of
duplicates, the row kept is the one with the earliest `OBS_TIME`, then `S_FLAG`, then `DATA_VALUE`. If a row has both a quality flag and a null value, its reason is recorded as `Null DATA_VALUE`.

Rejected rows go to their own table, so nothing is dropped silently.

## Standardization

Cleaned rows are standardized in the transform step, before any modeling:

- **Dates:** the `DATE` text (`YYYYMMDD`) becomes a real date.
- **Units:** NOAA stores TMAX, TMIN and PRCP in tenths. `DATA_ADJSTD` divides them by 10, giving degrees C and mm. SNOW and SNWD are already in mm. `UNIT` says which unit applies to each row. The original `DATA_VALUE` is kept.
- **Stations:** the missing-value marker for elevation becomes null, blank state, flag and WMO ID values become null, and the GSN flag becomes a true/false colum(`is_gsn`).

## Incremental loading

NOAA updates these files daily, so the pipeline tracks what it has loaded.

**Ingest.** For each year, ingest lists the year's Parquet files and takes the latest last-modified time. If it is newer than the value in the year's most recent `manifest` row, or the year has never been loaded, the year is reloaded and a new manifest row is added. Otherwise the year is skipped. Each manifest row records the run timestamp, dataset (`ghcn_daily` or `stations`), year, total file size, latest last-modified time and rows loaded. The stations file is checked the same way.

**Transform.** A year (or the stations table) is transformed only if its latest manifest row has no matching row in `transform_log`. Each log row records the ingest run it processed, the input, cleaned and rejected counts, and their difference. A year is logged only after both Delta writes finish, so a failed year is retried on the next run.

**Forcing a rerun.** To reprocess a year without reloading it, delete that year's rows from `transform_log`. To reload it from the source, delete that year's rows from `manifest`, then run ingest and transform again.

## dbt

The `noaa_dbt` project reads the cleaned and stations Delta tables with `delta_scan` and builds staging models in DuckDB. The growing degree day models build on these.

## Limitations

- `rowcount_delta` is recorded for every year but a non-zero value does not stop the run.
- Change detection uses the latest last-modified time only. If NOAA removes a file and the latest time goes down, the change is not detected.
- The pipeline detects changes but keeps no raw copy of the source. Delta table history is not an archive.
- The transform step is the slow part. Most of the time goes to the staging SQL that classifies rows.
