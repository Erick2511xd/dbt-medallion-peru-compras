# 🛡️ Pipeline ELT Medallion, Calidad de Datos y CI/CD en dbt: PERÚ COMPRAS

**Stack Tecnológico:** `dbt Core 1.12.8` • `dbt-duckdb 1.11.1` • `DuckDB 2.0.1` • `Apache Airflow 3.x` • `SQL` • `GitHub Actions (CI/CD)` • `Marco DAMA-DMBOK`

Este proyecto implementa un pipeline moderno de **Analytics & Data Engineering** sobre **17,623 órdenes de compra electrónicas reales** de **PERÚ COMPRAS**. Evoluciona una [arquitectura previa desarrollada en PySpark/Databricks](https://github.com/Erick2511xd/auditoria-calidad-datos-peru-compras) (donde se validó el motor de cuarentena detectando el 100% de 759 anomalías inyectadas) hacia un flujo modular en **dbt Core + DuckDB**, incorporando pruebas automatizadas, linaje, **CI/CD** con **GitHub Actions**, orquestación con **Apache Airflow** y empaquetado en **Docker**.

---

## 🏗️ Arquitectura Medallion y Linaje de Datos

El flujo transforma los archivos crudos (`ISO-8859-1`, delimitador `;`) a través de capas desacopladas con trazabilidad completa:

* **Capa Bronze (`bronze_peru_compras`):** Ingesta cruda preservando tipos originales como texto (`all_varchar=true`) para evitar pérdida de registros corruptos, añadiendo metadatos de auditoría (`fecha_auditoria`, `archivo_origen`).
* **Capa Intermedia de Validación (`int_ordenes_validadas`):** Modelo efímero que normaliza encabezados, castea tipos de datos de forma segura (`TRY_CAST`, `TRY_STRPTIME`) y evalúa las 4 reglas de negocio bajo el marco **DAMA-DMBOK**:
  1. **Unicidad:** Identificación de órdenes nulas o duplicadas (`ORDEN_ELECTRÓNICA`).
  2. **Validez:** Verificación estructural de RUC de proveedor (`10`/`20` + 9 dígitos) y entidad (`20` + 9 dígitos).
  3. **Consistencia Financiera:** Validación de importes mayores a cero y cuadre `SUB_TOTAL + IGV = TOTAL` (tolerancia de S/ 0.10).
  4. **Integridad Temporal:** Coherencia cronológica (`FECHA_ÚLTIMO_ESTADO >= FECHA_FORMALIZACIÓN`).
* **Capa Silver y Cuarentena (`silver_peru_compras` / `quarantine_peru_compras`):** Enrutamiento automático que separa los registros 100% válidos hacia consumo analítico y aísla cualquier anomalía con su lista explícita de reglas incumplidas.
* **Capa Gold (`gold_scorecard_calidad`):** Scorecard ejecutivo con indicadores porcentuales de aprobación y desglose de incidencias.

![Grafo de Linaje Medallion](assets/03_linaje_medallion_dbt.png)

---

## 📊 Resultados de Auditoría y Pruebas Automatizadas

### 1. Scorecard Ejecutivo (Capa Gold)
Tras auditar los **17,623 registros reales** correspondientes a los reportes mensuales de PERÚ COMPRAS, el **100%** superó exitosamente los controles de integridad, validez y consistencia financiera, confirmando la estabilidad estructural de la fuente oficial. Para garantizar la efectividad de la tabla de cuarentena (`quarantine_peru_compras`), la lógica de enrutamiento y captura de reglas incumplidas fue validada previamente mediante **pruebas con registros sintéticos corruptos** (duplicados, RUC inválidos, descuadres financieros y fechas incoherentes).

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

## 🚀 Cómo ejecutar este proyecto localmente

```bash
# 1. Clonar el repositorio
git clone https://github.com/Erick2511xd/dbt-medallion-peru-compras.git

cd dbt-medallion-peru-compras

# 2. Crear y activar entorno virtual (Python 3.12)
python -m venv venv
# Windows (PowerShell):
.\venv\Scripts\Activate.ps1
# Linux / WSL (Ubuntu):
source venv/bin/activate

# 3. Instalar dependencias
pip install -r requirements.txt

# 4. Construir modelos y ejecutar pruebas de calidad
dbt build --profiles-dir .

# 5. Generar y visualizar el catálogo y grafo de linaje
dbt docs generate --profiles-dir .
dbt docs serve --profiles-dir .

# 6. Ejecutar con Docker (opcional, sin instalar dependencias locales)
docker build -t dbt-peru-compras .
docker run --rm dbt-peru-compras
```