import duckdb
import click
from tqdm import tqdm
import s3fs
from datetime import datetime, timezone
from functools import reduce
import pyarrow as pa

element_codes = ["PRCP","SNOW","SNWD","TMAX","TMIN"]
element_codes_list_str = ",".join([f"'{x}'" for x in element_codes])

def compute_per_year_aggregates(accumulator, current):
    accumulator["size_bytes"] = accumulator.get("size_bytes") + current.get("Size")
    accumulator["latest_last_modified"] = max(current.get("LastModified"),accumulator.get("latest_last_modified"))
    return accumulator

@click.command()
@click.option("--start-year", default=1997)
@click.option("--end-year", default=2026)
def main(start_year, end_year):
    run_timestamp = datetime.now(timezone.utc)
    conn = duckdb.connect("data/noaa_ghcn.duckdb")
    fs = s3fs.S3FileSystem(anon=True)
    # create manifest table if it does not exist
    conn.execute("""
                    CREATE TABLE IF NOT EXISTS manifest (
                        run_timestamp timestamptz,
                        size_bytes bigint,
                        latest_last_modified timestamptz,
                        total_rows integer,
                        partition_value varchar,
                        dataset varchar,
                        PRIMARY KEY (run_timestamp, dataset, partition_value));
                """)
    
    stations_info = fs.info("s3://noaa-ghcn-pds/ghcnd-stations.txt")

    stations_size_bytes = stations_info["size"]
    stations_last_modified = stations_info["LastModified"]

    stations_manifest_rows = conn.sql(f"""
                SELECT * FROM manifest
                WHERE dataset = 'stations'
                ORDER BY run_timestamp DESC
                LIMIT 1
            """).fetchall()
    
    ingest_stations = True
    # incremental load - ingest only if data has been modified since last load
    if len(stations_manifest_rows) > 0:
        last_modified = stations_manifest_rows[0][2]
        if not (stations_last_modified > last_modified):
            ingest_stations = False

    if ingest_stations:
        
        # stations table
        stations = []
        with fs.open("s3://noaa-ghcn-pds/ghcnd-stations.txt", "r") as stations_file:
            for line in stations_file:
                station = dict()
                station["id"] = line[:11].strip()
                station["latitude"] = float(line[12:20].strip())
                station["longitude"] = float(line[21:30].strip())
                station["elevation"] = float(line[31:37].strip())
                station["state"] = line[38:40].strip()
                station["name"] = line[41:71].strip()
                station["gsn_flag"] = line[72:75].strip()
                station["hcn_crn_flag"] = line[76:79].strip()
                station["wmo_id"] = line[80:85].strip()
                stations.append(station)

        stations_total_rows = len(stations)

        stations_schema = pa.schema([
                            ("id", pa.string()),
                            ("latitude", pa.float64()),
                            ("longitude", pa.float64()),
                            ("elevation", pa.float64()),
                            ("state", pa.string()),
                            ("name", pa.string()),
                            ("gsn_flag", pa.string()),
                            ("hcn_crn_flag", pa.string()),
                            ("wmo_id", pa.string())
                        ])
        stations_arr_tbl = pa.Table.from_pylist(stations, schema=stations_schema)
                            
        conn.execute("""
                        CREATE OR REPLACE TABLE stations AS
                        SELECT * FROM stations_arr_tbl
                    """)
        conn.execute("""
                        INSERT INTO manifest (run_timestamp, size_bytes, latest_last_modified, 
                                            total_rows, partition_value, dataset)
                        VALUES(?, ?, ?, ?, ?, ?)
                        """, [run_timestamp, stations_size_bytes,
                            stations_last_modified, stations_total_rows, 
                            'all', 'stations'])
    
    for year in tqdm(range(start_year, end_year+1), desc="loading"):
        s3_url = f"s3://noaa-ghcn-pds/parquet/by_year/YEAR={year}/**/*.parquet"
        object_details = fs.glob(s3_url, detail=True)
        accumulator = {"size_bytes": 0, "latest_last_modified": datetime.min.replace(tzinfo=timezone.utc)}
        obj_details_agg = reduce(compute_per_year_aggregates, object_details.values(), accumulator)
        obj_details_agg["year"] = year
        obj_details_agg["run_timestamp"] = run_timestamp

        # query manifest for last run id for the year
        manifest_rows = conn.sql(f"""
            SELECT * FROM manifest
            WHERE dataset = 'ghcn_daily'
            AND partition_value = '{year}'
            ORDER BY run_timestamp DESC
            LIMIT 1
        """).fetchall()

        ingest_year = True
        # incremental load - ingest only if data has been modified since last load
        if len(manifest_rows) > 0:
            latest_last_modified = manifest_rows[0][2]
            if not (obj_details_agg["latest_last_modified"] > latest_last_modified):
                ingest_year = False

        if ingest_year:
            conn.execute(f"""
                CREATE OR REPLACE TABLE year_{year} AS 
                SELECT * FROM read_parquet('{s3_url}', hive_partitioning=true)
                WHERE ELEMENT IN ({element_codes_list_str});
                """)

            total_rows_res = conn.execute(f"SELECT count(*) FROM year_{year}").fetchone()
            total_rows = total_rows_res[0]

            conn.execute("""
                INSERT INTO manifest (run_timestamp, size_bytes, latest_last_modified, 
                                      total_rows, partition_value, dataset)
                VALUES(?, ?, ?, ?, ?, ?)
                """, [obj_details_agg["run_timestamp"], obj_details_agg["size_bytes"],
                    obj_details_agg["latest_last_modified"], total_rows, 
                    str(obj_details_agg["year"]), 'ghcn_daily'])
        else:
            print(f"skipping year {year} as data hasn't changed")

if __name__ == "__main__":
    main()