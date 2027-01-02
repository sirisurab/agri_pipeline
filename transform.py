import duckdb
from deltalake import write_deltalake, DeltaTable
from tqdm import tqdm
from pathlib import Path
from datetime import datetime, timezone

def main():
    conn = duckdb.connect("data/noaa_ghcn.duckdb")
    conn.execute("SET enable_profiling = 'json'")
    conn.execute("SET profiling_mode = 'detailed'")
    Path("data/profiles").mkdir(parents=True, exist_ok=True)
    Path("data/noaa_ghcn_cleaned").mkdir(parents=True, exist_ok=True)
    Path("data/noaa_ghcn_rejected").mkdir(parents=True, exist_ok=True)
    Path("data/noaa_stations").mkdir(parents=True, exist_ok=True)

    # create transform_log table if it does not exist
    conn.execute("""
                    CREATE TABLE IF NOT EXISTS transform_log (
                        transform_timestamp timestamptz,
                        ingest_timestamp timestamptz,
                        total_rows integer,
                        cleaned_rows integer,
                        rejected_rows integer,
                        rowcount_delta integer,
                        partition_value varchar,
                        dataset varchar,
                        PRIMARY KEY (transform_timestamp, dataset, partition_value));
                """)
    files_to_transform = conn.sql("""
            WITH unfiltered AS (
                SELECT i.partition_value AS partition_value, 
                i.dataset AS dataset,
                argmax(i.total_rows, i.run_timestamp) AS total_rows,
                max(i.run_timestamp) AS max_run_timestamp
                FROM manifest i
                GROUP BY i.dataset, i.partition_value
            )
            SELECT *
            FROM unfiltered u
            WHERE NOT EXISTS (
                SELECT 1 
                FROM transform_log t
                WHERE t.partition_value = u.partition_value 
                AND t.dataset = u.dataset
                AND t.ingest_timestamp = u.max_run_timestamp
            )        
    """).fetchall()
    transform_timestamp = datetime.now(timezone.utc)
    year_rows = filter(lambda row: row[1] == 'ghcn_daily', files_to_transform)
    non_ghcn_files_to_trnsfm = filter(lambda row: row[1] != 'ghcn_daily', files_to_transform)

    for row in tqdm(year_rows, desc="transforming ghcn_daily data"):
        year = int(row[0])
        total_rows = row[2]
        ingest_timestamp = row[3]
        table = f"year_{year}"
        # filter out records with non-blank q_flag
        # dedup rows based on unique id, date and element combination
        conn.execute(f"SET profiling_output = 'data/profiles/{year}_staging.json'")
        conn.execute(f"""
                CREATE OR REPLACE TEMP TABLE staged AS
                WITH selected_not_dedup AS (
                    SELECT *
                    FROM {table}
                    WHERE COALESCE(Q_FLAG,'') = ''
                    AND DATA_VALUE IS NOT NULL
                ),
                selected_unq_flagged AS (
                    SELECT *,
                            (ROW_NUMBER() OVER (PARTITION BY
                                            ID, DATE, ELEMENT
                                            ORDER BY 
                                            OBS_TIME, S_FLAG, DATA_VALUE) = 1) AS is_unique
                    FROM selected_not_dedup
                ),
                rejected AS (
                    SELECT *
                    FROM selected_unq_flagged
                    WHERE NOT is_unique

                    UNION ALL

                    (SELECT *, TRUE AS is_unique
                    FROM {table}
                    WHERE COALESCE(Q_FLAG,'') != ''
                    OR DATA_VALUE IS NULL)
                ),
                selected AS (
                    SELECT *
                    FROM selected_unq_flagged
                    WHERE is_unique
                )
                SELECT * EXCLUDE (is_unique, DATE),
                     strptime(DATE, '%Y%m%d')::DATE AS DATE,
                     (CASE 
                        WHEN ELEMENT IN ('PRCP', 'TMAX','TMIN')
                            THEN DATA_VALUE/10
                        ELSE DATA_VALUE
                      END) AS DATA_ADJSTD,
                      (CASE 
                        WHEN ELEMENT IN ('PRCP', 'SNOW', 'SNWD')
                            THEN 'mm'
                        WHEN ELEMENT IN ('TMAX', 'TMIN')
                            THEN 'degrees C'
                        ELSE NULL
                      END) AS UNIT,
                      '' AS reject_reason
                  FROM selected

                UNION ALL

                SELECT * EXCLUDE (is_unique, DATE),
                     strptime(DATE, '%Y%m%d')::DATE AS DATE,
                     NULL AS DATA_ADJSTD,
                     NULL AS UNIT,
                     (CASE
                        WHEN NOT is_unique THEN 'Duplicate'
                        WHEN DATA_VALUE IS NULL THEN 'Null DATA_VALUE'
                        ELSE Q_FLAG
                      END) AS reject_reason
                  FROM rejected
                """)

        # clean rows
        conn.execute(f"SET profiling_output = 'data/profiles/{year}_clean.json'")
        res = conn.sql("""
            SELECT * EXCLUDE reject_reason
            FROM staged
            WHERE reject_reason = ''
        """)

        with res.to_arrow_reader(batch_size=1000000) as reader:
            write_deltalake(
                table_or_uri="data/noaa_ghcn_cleaned",
                data=reader,
                partition_by=["YEAR"],
                mode="overwrite",
                predicate=f"YEAR = {year}"
            )
        cleaned_dt = DeltaTable("data/noaa_ghcn_cleaned")
        cleaned_latest_commit = next(cleaned_dt.history(1))
        cleaned_rows = int(cleaned_latest_commit.get("operationMetrics",{}).get("num_added_rows"))

        # rejected rows
        conn.execute(f"SET profiling_output = 'data/profiles/{year}_rejected.json'")
        res = conn.sql("""
            SELECT * EXCLUDE (DATA_ADJSTD, UNIT)
            FROM staged
            WHERE reject_reason != ''
        """)

        with res.to_arrow_reader(batch_size=1000000) as reader:
            write_deltalake(
                table_or_uri="data/noaa_ghcn_rejected",
                data=reader,
                partition_by=["YEAR"],
                mode="overwrite",
                predicate=f"YEAR = {year}"
            )
        rejected_dt = DeltaTable("data/noaa_ghcn_rejected")
        rejected_latest_commit = next(rejected_dt.history(1))
        rejected_rows = int(rejected_latest_commit.get("operationMetrics",{}).get("num_added_rows"))

        # update transform_log
        rowcount_delta = total_rows - (cleaned_rows + rejected_rows)
        conn.execute("""
            INSERT INTO transform_log (transform_timestamp, ingest_timestamp,
                                       total_rows, cleaned_rows, rejected_rows,
                                       rowcount_delta, partition_value, dataset)
            VALUES(?, ?, ?, ?, ?, ?, ?, ?)
            """, [transform_timestamp, ingest_timestamp, 
                  total_rows, cleaned_rows, rejected_rows, 
                  rowcount_delta, str(year), 'ghcn_daily'])

    for row in tqdm(non_ghcn_files_to_trnsfm, desc="transforming non ghcn data"):
        dataset = row[1]
        total_rows = row[2]
        ingest_timestamp = row[3]

        if dataset == 'stations':
            # clean rows
            conn.execute(f"SET profiling_output = 'data/profiles/{dataset}_clean.json'")
            res = conn.sql("""
                        SELECT * EXCLUDE (elevation, state, gsn_flag, hcn_crn_flag, wmo_id),
                        NULLIF(elevation, -999.9) AS elevation,
                        NULLIF(state, '') AS state,
                        IF(gsn_flag = '', FALSE, TRUE) AS is_gsn,
                        NULLIF(hcn_crn_flag, '') AS hcn_crn_flag,
                        NULLIF(wmo_id, '') AS wmo_id
                        FROM stations
                    """)

            with res.to_arrow_reader(batch_size=1000000) as reader:
                write_deltalake(
                    table_or_uri=f"data/noaa_{dataset}",
                    data=reader,
                    mode="overwrite"
                )
            cleaned_dt = DeltaTable(f"data/noaa_{dataset}")
            cleaned_latest_commit = next(cleaned_dt.history(1))
            cleaned_rows = int(cleaned_latest_commit.get("operationMetrics",{}).get("num_added_rows"))

            # update transform_log
            rowcount_delta = total_rows - cleaned_rows
            conn.execute("""
                INSERT INTO transform_log (transform_timestamp, ingest_timestamp,
                                            total_rows, cleaned_rows, rejected_rows,
                                            rowcount_delta, partition_value, dataset)
                VALUES(?, ?, ?, ?, ?, ?, ?, ?)
                """, [transform_timestamp, ingest_timestamp, 
                        total_rows, cleaned_rows, 0, 
                        rowcount_delta, 'all', dataset])


if __name__ == "__main__":
    main()