{{config(materialized = 'view')}}
WITH initial AS (
    SELECT State AS state, 
    Harvested_1K_acres AS hrvstd_1K_acres,
    string_split(planting_start, ' ') AS plant_start_parts,
    string_split(planting_end, ' ') AS plant_end_parts,
    string_split(harvest_start, ' ') AS harvest_start_parts,
    string_split(harvest_end, ' ') AS harvest_end_parts
    FROM
    {{ref('corn_planting_dates')}}
)
SELECT state, hrvstd_1K_acres, 
plant_start_parts[1] AS plant_start_month,
plant_start_parts[2] AS plant_start_date,
plant_end_parts[1] AS plant_end_month,
plant_end_parts[2] AS plant_end_date,
harvest_start_parts[1] AS harvest_start_month,
harvest_start_parts[2] AS harvest_start_date,
harvest_end_parts[1] AS harvest_end_month,
harvest_end_parts[2] AS harvest_end_date
FROM initial
