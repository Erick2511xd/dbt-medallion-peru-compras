{{ config(materialized='ephemeral') }}

WITH base_limpia AS (
    SELECT
        TRIM("ORDEN_ELECTRÓNICA") AS orden_electronica,
        TRIM("RUC_ENTIDAD") AS ruc_entidad,
        TRIM("ENTIDAD") AS entidad,
        TRIM("RUC_PROVEEDOR") AS ruc_proveedor,
        TRIM("PROVEEDOR") AS proveedor,
        TRY_CAST(REPLACE("SUB_TOTAL", ',', '.') AS DOUBLE) AS sub_total,
        TRY_CAST(REPLACE("IGV", ',', '.') AS DOUBLE) AS igv,
        TRY_CAST(REPLACE("TOTAL", ',', '.') AS DOUBLE) AS total,
        COALESCE(
            TRY_STRPTIME(LEFT(TRIM("FECHA_FORMALIZACIÓN"), 10), '%d/%m/%Y')::DATE,
            TRY_STRPTIME(LEFT(TRIM("FECHA_FORMALIZACIÓN"), 10), '%Y-%m-%d')::DATE
        ) AS fecha_formalizacion,
        COALESCE(
            TRY_STRPTIME(LEFT(TRIM("FECHA_ÚLTIMO_ESTADO"), 10), '%d/%m/%Y')::DATE,
            TRY_STRPTIME(LEFT(TRIM("FECHA_ÚLTIMO_ESTADO"), 10), '%Y-%m-%d')::DATE
        ) AS fecha_ultimo_estado,
        fecha_auditoria,
        archivo_origen,
        COUNT(*) OVER (PARTITION BY TRIM("ORDEN_ELECTRÓNICA")) AS conteo_orden
    FROM {{ ref('bronze_peru_compras') }}
),

reglas_evaluadas AS (
    SELECT
        *,
        list_filter([
            CASE WHEN orden_electronica IS NULL OR orden_electronica = '' OR conteo_orden > 1 
                 THEN 'Unicidad: Orden nula o duplicada' END,
            CASE WHEN NOT regexp_matches(COALESCE(ruc_proveedor, ''), '^(10|20)[0-9]{9}$') 
                   OR NOT regexp_matches(COALESCE(ruc_entidad, ''), '^20[0-9]{9}$') 
                 THEN 'Validez: Formato de RUC inválido' END,
            CASE WHEN sub_total IS NULL OR igv IS NULL OR total IS NULL 
                   OR total <= 0 
                   OR ABS((sub_total + igv) - total) > 0.10 
                 THEN 'Consistencia: Descuadre financiero o monto <= 0' END,
            CASE WHEN fecha_formalizacion IS NULL OR fecha_ultimo_estado IS NULL 
                   OR fecha_ultimo_estado < fecha_formalizacion 
                 THEN 'Integridad Temporal: Fecha último estado anterior a formalización' END
        ], lambda x: x IS NOT NULL) AS reglas_incumplidas
    FROM base_limpia
)

SELECT * FROM reglas_evaluadas
