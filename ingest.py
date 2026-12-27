import duckdb
import click
from tqdm import tqdm

element_codes = ["PRCP","SNOW","SNWD","TMAX","TMIN"]
element_codes_list_str = ",".join([f"'{x}'" for x in element_codes])

@click.command()
@click.option("--start-year", default=1997)
@click.option("--end-year", default=2026)
def main(start_year, end_year):
    conn = duckdb.connect("data/noaa_ghcn.duckdb")
    for year in tqdm(range(start_year, end_year+1), desc="loading"):
        s3_url = f"s3://noaa-ghcn-pds/parquet/by_year/YEAR={year}/**/*.parquet"
        conn.execute(f"""
            CREATE OR REPLACE TABLE year_{year} AS 
            SELECT * FROM read_parquet('{s3_url}', hive_partitioning=true)
            WHERE ELEMENT IN ({element_codes_list_str})
            """)

if __name__ == "__main__":
    main()