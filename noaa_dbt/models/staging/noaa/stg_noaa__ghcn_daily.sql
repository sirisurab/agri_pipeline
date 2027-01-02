{{config(materialized = 'view')}}

SELECT * FROM
{{ source('noaa_deltalake', 'ghcn_daily') }}