{{config(materialized = 'view')}}

SELECT *
FROM
{{ref('crops')}}