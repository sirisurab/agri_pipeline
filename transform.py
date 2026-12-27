import duckdb
from deltalake import write_deltalake
from tqdm import tqdm
from pathlib import Path

def main():
    conn = duckdb.connect("data/noaa_ghcn.duckdb")
    conn.execute("SET enable_profiling = 'json'")
    conn.execute("SET profiling_mode = 'detailed'")
    Path("data/profiles").mkdir(parents=True, exist_ok=True)
    for row in tqdm(conn.sql("SHOW TABLES").fetchall(), desc="transforming"):
        table = row[0]
        year = table.split("_")[1]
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
                SELECT * EXCLUDE (is_unique),
                      '' AS reject_reason
                  FROM selected

                UNION ALL

                SELECT * EXCLUDE (is_unique),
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

        # rejected rows
        conn.execute(f"SET profiling_output = 'data/profiles/{year}_rejected.json'")
        res = conn.sql("""
            SELECT *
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

if __name__ == "__main__":
    main()