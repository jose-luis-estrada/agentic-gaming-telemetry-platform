{{ config(materialized='incremental', file_format='delta', incremental_strategy='merge', unique_key='id') }}
select id, v from delta.`s3a://lake/spike/t`
