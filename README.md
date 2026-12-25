# 🛡️ Pipeline ELT Medallion, Calidad de Datos y CI/CD en dbt: PERÚ COMPRAS

**Stack Tecnológico:** `dbt Core 1.12.8` • `dbt-duckdb 1.11.1` • `DuckDB 2.0.1` • `Apache Airflow 3.x` • `Docker` • `SQL` • `GitHub Actions (CI/CD)` • `Marco DAMA-DMBOK`

Este proyecto implementa un pipeline moderno de **Analytics & Data Engineering** sobre **17,623 órdenes de compra electrónicas reales** de **PERÚ COMPRAS**. Evoluciona una arquitectura (https://github.com/Erick2511xd/auditoria-calidad-datos-peru-compras) (donde se validó el motor de cuarentena detectando el 100% de 759 anomalías inyectadas) hacia un flujo modular en **dbt Core + DuckDB**, incorporando pruebas automatizadas (*Quality Gate*), linaje, **CI/CD** con **GitHub Actions**, orquestación con **Apache Airflow** y empaquetado en **Docker**.

---

## 🏗️ Arquitectura Medallion y Linaje de Datos

El flujo transforma los archivos crudos (`ISO-8859-1`, delimitador `;`) a través de capas desacopladas con trazabilidad completa:

* **Capa Bronze (`bronze_peru_compras`):** Ingesta cruda preservando tipos originales como texto (`all_varchar=true`) para evitar pérdida silenciosa de registros corruptos, añadiendo metadatos de auditoría (`fecha_auditoria`, `archivo_origen`).
* **Capa Intermedia de Validación (`int_ordenes_validadas`):** Modelo efímero (`materialized='ephemeral'`) que normaliza encabezados, castea tipos de datos de forma segura (`TRY_CAST`, `TRY_STRPTIME`) y evalúa las 4 reglas de negocio bajo el marco **DAMA-DMBOK** mediante listas dinámicas en DuckDB (`list_filter`):
  1. **Unicidad:** Identificación de órdenes nulas, vacías o duplicadas (`ORDEN_ELECTRÓNICA`) mediante funciones de ventana (`COUNT(*) OVER (PARTITION BY ...)`).
  2. **Validez:** Verificación estructural mediante expresiones regulares (`regexp_matches`) de RUC de proveedor (`^(10|20)[0-9]{9}$`) y RUC de entidad pública (`^20[0-9]{9}$`).
  3. **Consistencia Financiera:** Validación de importes no nulos, mayores a cero (`total > 0`) y cuadre aritmético `SUB_TOTAL + IGV = TOTAL` con tolerancia de redondeo de `± S/ 0.10`.
  4. **Integridad Temporal:** Coherencia cronológica asegurando fechas válidas y que `FECHA_ÚLTIMO_ESTADO >= FECHA_FORMALIZACIÓN`.
* **Capa Silver y Cuarentena (`silver_peru_compras` / `quarantine_peru_compras`):** Enrutamiento automático que separa los registros 100% válidos (`reglas_incumplidas` vacía) hacia consumo analítico y aísla cualquier anomalía con su arreglo explícito de reglas incumplidas.
* **Capa Gold (`gold_scorecard_calidad`):** Scorecard ejecutivo con indicadores porcentuales de aprobación y desglose de incidencias.

![Grafo de Linaje Medallion](assets/03_linaje_medallion_dbt.png)

---

## 🗂️ Estructura del Repositorio

```text
dbt-medallion-peru-compras/
├── .github/                       # Workflows de CI/CD en GitHub Actions
├── Raw_data/                      # Archivos fuente crudos de PERÚ COMPRAS (CSV)
├── analyses/                      # Consultas analíticas ad-hoc
├── assets/                        # Evidencias visuales de linaje, scorecard y ejecuciones
├── dags/
│   └── dag_peru_compras.py        # DAG de Airflow (dbt_run -> dbt_test)
├── macros/                        # Macros reutilizables de dbt
├── models/
│   ├── bronze/                    # Ingesta cruda (bronze_peru_compras)
│   ├── intermediate/
│   │   └── int_ordenes_validadas.sql  # Modelo efímero con reglas DAMA-DMBOK
│   ├── silver/                    # Registros validados (silver_peru_compras) y cuarentena
│   ├── gold/                      # Scorecard ejecutivo (gold_scorecard_calidad)
│   └── schema.yml                 # Contratos de datos y tests (unique, not_null)
├── seeds/                         # Datos estáticos de referencia
├── snapshots/                     # Capturas históricas (SCD Tipo 2)
├── tests/                         # Tests singulares personalizados de dbt
├── .dockerignore                  # Exclusiones para construcción de imagen Docker
├── .gitattributes                 # Configuración de finales de línea en Git
├── .gitignore                     # Exclusiones del control de versiones
├── Dockerfile                     # Imagen reproducible del proyecto dbt
├── README.md                      # Documentación principal del repositorio
├── dbt_project.yml                # Configuración central de dbt Core
├── profiles.yml                   # Perfil de conexión local hacia DuckDB
└── requirements.txt               # Dependencias Python (dbt-core, dbt-duckdb, etc.)
```

---

## 📐 Decisiones de Diseño Técnico

### 1. Granularidad del Modelo
* **Nivel de grano:** **1 fila = 1 Orden de Compra Electrónica única** (`orden_electronica`) a nivel de cabecera consolidada.
* **Justificación técnica:** Los reportes mensuales públicos evaluados reportan importes totales (`SUB_TOTAL`, `IGV`, `TOTAL`), fechas de formalización y estado final por orden electrónica. Definir el grano a nivel de cabecera garantiza que las métricas agregadas en la capa Gold no sufran inflación por duplicidad y permite aplicar controles estrictos de unicidad sobre el identificador oficial de la orden.

### 2. Lógica del Quality Gate (Doble Barrera de Control)
El pipeline implementa una arquitectura de **defensa en profundidad** dividida en dos etapas secuenciales:
1. **Enrutamiento Preventivo (Nivel de Fila):** Antes de materializar la capa Silver, `int_ordenes_validadas` evalúa cada registro contra las 4 reglas DAMA-DMBOK. Los registros defectuosos no detienen la ingesta; son desviados automáticamente a `quarantine_peru_compras` conservando el detalle exacto del fallo.
2. **Compuerta de Bloqueo (Nivel de Tabla / `schema.yml`):** Una vez construida `silver_peru_compras`, `dbt test` ejecuta contratos de datos (`unique` y `not_null` sobre `orden_electronica`, `not_null` sobre `ruc_proveedor` y `total`). Si una falla en la lógica de enrutamiento permitiera el paso de datos corruptos a Silver, el *Quality Gate* falla y **bloquea la promoción hacia `gold_scorecard_calidad`** tanto en Airflow como en GitHub Actions.

### 3. Cambios Destacados vs. Arquitectura Previa (Databricks)
* **Portabilidad y Cero Costo de Cómputo:** Migración del motor de procesamiento distribuido (PySpark/Databricks) a un motor analítico embebido (**DuckDB**), manteniendo la misma lógica de cuarentena con una fracción del tiempo de arranque.
* **Materialización Efímera (`ephemeral`):** La capa intermedia `int_ordenes_validadas` se compila como CTE en tiempo de ejecución sin persistir tablas intermedias innecesarias en disco, optimizando el almacenamiento.
* **Parseo Resiliente de Formatos Locales:** Implementación de `TRY_CAST(REPLACE(..., ',', '.') AS DOUBLE)` y doble patrón de fecha (`%d/%m/%Y` y `%Y-%m-%d`) para absorber inconsistencias de exportación regional sin abortar la consulta.

---

## 📊 Resultados de Auditoría y Pruebas Automatizadas

### 1. Scorecard Ejecutivo (Capa Gold)
Tras auditar los **17,623 registros reales** correspondientes a los reportes mensuales de PERÚ COMPRAS, el **100%** superó exitosamente los controles de integridad, validez y consistencia financiera, confirmando la estabilidad estructural de la fuente oficial. Para garantizar la efectividad de la tabla de cuarentena, la lógica de las 4 reglas fue validada en el proyecto de Databricks con 759 registros sintéticos corruptos (duplicados, RUC inválidos, descuadres financieros y fechas incoherentes), donde el motor detectó el 100%.

![Scorecard Gold](assets/01_scorecard_gold.png)

### 2. Ejecución Integral y Tests de Calidad (`dbt build`)
El proyecto integra pruebas nativas en `schema.yml` (`unique`, `not_null`) que bloquean el avance hacia la capa Gold si se detecta corrupción en los datos:

![Ejecución dbt build](assets/02_dbt_build_pass.png)

### 3. Integración Continua en la Nube (GitHub Actions CI/CD)
Cada `push` o `pull_request` a la rama `main` dispara un entorno Linux automatizado que instala dependencias, reconstruye las capas Medallion y ejecuta 4 tests de calidad (8 pasos en total: 4 modelos + 4 tests) sin intervención manual:

![CI/CD GitHub Actions](assets/04_github_actions_cicd.png)

### 4. Orquestación con Airflow
Un DAG de Airflow (`peru_compras_dbt`, definido en `dags/dag_peru_compras.py`) ejecuta el pipeline en dos tareas encadenadas: `dbt_run` (construye Bronze, cuarentena, Silver y Gold) y luego `dbt_test` (ejecuta los 4 tests de calidad). Si `dbt_run` falla, `dbt_test` no se ejecuta.

![DAG de Airflow](assets/05_airflow_dag_grafo.png)

![Log de dbt_test en Airflow](assets/06_airflow_dbt_test_pass.png)

> Esta ejecución se hizo de forma local en WSL (Ubuntu); las rutas del DAG corresponden a ese entorno.

---

## ⚠️ Limitaciones Honestas y Trade-offs

1. **Validación Sintáctica vs. Existencia Fiscal Real:** La regla de validez verifica el prefijo (`10` o `20`) y la longitud de 11 dígitos del RUC mediante expresiones regulares, pero **no consulta el padrón activo de SUNAT** (no detecta RUCs dados de baja o suspendidos) ni valida el dígito verificador módulo 11.
2. **Alcance a Nivel de Cabecera:** El modelo audita totales consolidados por orden electrónica (`SUB_TOTAL`, `IGV`, `TOTAL`) y no desciende al detalle unitario por ítem/ficha-producto, por lo que no detecta anomalías de precios unitarios dentro de una misma orden.
3. **Escalabilidad en Nodo Único:** DuckDB ofrece rendimiento óptimo para volúmenes medianos (decenas de miles a millones de filas), pero al operar en memoria/disco local dentro de un contenedor, requeriría volver a un motor distribuido (Spark/Databricks) si el volumen histórico escalara a cientos de gigabytes.
4. **Dependencia de Esquema Fuente:** La ingesta asume que los archivos CSV de origen mantienen los nombres de columnas esperados (`ORDEN_ELECTRÓNICA`, `RUC_ENTIDAD`, `SUB_TOTAL`, etc.); un cambio de nomenclatura en el portal de datos abiertos requiere actualizar el mapeo en `int_ordenes_validadas.sql`.

---

## 🚀 Cómo ejecutar este proyecto localmente

1. Clonar el repositorio
git clone https://github.com/Erick2511xd/auditoria-calidad-datos-peru-compras
cd dbt-medallion-peru-compras

2. Crear y activar entorno virtual (Python 3.12)
python -m venv venv

 - Windows (PowerShell):
   .\venv\Scripts\Activate.ps1

 - Linux / WSL (Ubuntu):
    source venv/bin/activate

3. Instalar dependencias
pip install -r requirements.txt

4. Construir modelos y ejecutar pruebas de calidad
dbt build --profiles-dir .

5. Generar y visualizar el catálogo y grafo de linaje
dbt docs generate --profiles-dir .
dbt docs serve --profiles-dir .

6. Ejecutar con Docker (opcional, sin instalar dependencias locales)
docker build -t dbt-peru-compras .
docker run --rm dbt-peru-compras

