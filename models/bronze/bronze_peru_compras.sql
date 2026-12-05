{{ config(materialized='table') }}

SELECT
    *,
    current_timestamp AS fecha_auditoria,
    filename AS archivo_origen
FROM read_csv(
    'Raw_data/*.csv',
    delim = ';',
    header = true,
    encoding = 'latin-1',
    all_varchar = true,
    filename = true
)
