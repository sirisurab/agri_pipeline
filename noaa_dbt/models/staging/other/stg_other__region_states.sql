{{config(materialized = 'view')}}

SELECT Region AS region, 
State AS state
FROM
{{ref('region_states')}}