{{ config(materialized='table') }}

SELECT
    orden_electronica,
    ruc_entidad,
    entidad,
    ruc_proveedor,
    proveedor,
    sub_total,
    igv,
    total,
    fecha_formalizacion,
    fecha_ultimo_estado,
    reglas_incumplidas,
    fecha_auditoria,
    archivo_origen
FROM {{ ref('int_ordenes_validadas') }}
WHERE len(reglas_incumplidas) > 0
