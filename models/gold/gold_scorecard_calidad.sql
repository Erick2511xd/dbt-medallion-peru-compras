{{ config(materialized='table') }}

WITH resumen_general AS (
    SELECT
        'TOTAL_EVALUADOS' AS categoria,
        'Registros totales auditados' AS detalle,
        COUNT(*) AS cantidad_registros
    FROM {{ ref('int_ordenes_validadas') }}
),
resumen_silver AS (
    SELECT
        'APROBADOS_SILVER' AS categoria,
        'Órdenes válidas (100% reglas cumplidas)' AS detalle,
        COUNT(*) AS cantidad_registros
    FROM {{ ref('silver_peru_compras') }}
),
desglose_errores AS (
    SELECT
        'RECHAZADOS_QUARANTINE' AS categoria,
        UNNEST(reglas_incumplidas) AS detalle,
        COUNT(*) AS cantidad_registros
    FROM {{ ref('quarantine_peru_compras') }}
    GROUP BY 2
)

SELECT
    categoria,
    detalle,
    cantidad_registros,
    ROUND(cantidad_registros * 100.0 / (SELECT cantidad_registros FROM resumen_general), 2) AS porcentaje_del_total
FROM (
    SELECT * FROM resumen_general
    UNION ALL
    SELECT * FROM resumen_silver
    UNION ALL
    SELECT * FROM desglose_errores
)
