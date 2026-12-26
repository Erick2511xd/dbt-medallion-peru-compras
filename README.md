# 🛡️ Pipeline ELT Medallion, Calidad de Datos y CI/CD en dbt: PERÚ COMPRAS

**Stack Tecnológico:** `dbt Core 1.12.8` • `dbt-duckdb 1.11.1` • `DuckDB 2.0.1` • `Apache Airflow 3.x (probado en local)` • `Docker` • `SQL` • `GitHub Actions (CI)` • `Dimensiones de calidad DAMA-DMBOK`

Este proyecto implementa un pipeline moderno de **Analytics & Data Engineering** sobre **17,623 órdenes de compra electrónicas reales** de **PERÚ COMPRAS**. Es la evolución de dos proyectos previos sobre los mismos datos: una [arquitectura en PySpark/Databricks](https://github.com/Erick2511xd/auditoria-calidad-datos-peru-compras) (donde probé las reglas con 759 anomalías inyectadas, detectadas al 100%) y un [pipeline ETL en Python](https://github.com/Erick2511xd/ingesta-peru-compras-python) con pandas, DuckDB y pytest. Aquí reconstruyo el flujo de forma modular con **dbt Core + DuckDB**, con pruebas automatizadas, linaje, **CI** con **GitHub Actions**, orquestación con **Apache Airflow** (probada en local) y empaquetado en **Docker**.

---

## 🏗️ Arquitectura Medallion y Linaje de Datos

El flujo transforma los archivos crudos (`ISO-8859-1`, delimitador `;`) a través de capas desacopladas con trazabilidad:

* **Capa Bronze (`bronze_peru_compras`):** ingesta cruda preservando los tipos originales como texto (`all_varchar=true`) para no perder registros corruptos, con metadatos de auditoría (`fecha_auditoria`, `archivo_origen`).
* **Capa intermedia de validación (`int_ordenes_validadas`):** modelo efímero que normaliza encabezados, convierte tipos de forma segura (`TRY_CAST`, `TRY_STRPTIME`) y evalúa 4 reglas de calidad basadas en dimensiones de **DAMA-DMBOK**:
  1. **Unicidad:** órdenes nulas o duplicadas (`ORDEN_ELECTRÓNICA`).
  2. **Validez (formato de RUC):** proveedor (`10`/`20` + 9 dígitos) y entidad (`20` + 9 dígitos).
  3. **Consistencia financiera:** importes presentes, `TOTAL` mayor a cero y `SUB_TOTAL + IGV = TOTAL` con tolerancia de S/ 0.10.
  4. **Integridad temporal:** `FECHA_ÚLTIMO_ESTADO >= FECHA_FORMALIZACIÓN`.
* **Capa Silver y Cuarentena (`silver_peru_compras` / `quarantine_peru_compras`):** separa los registros que cumplen las 4 reglas de los que incumplen alguna, y aísla estos últimos con la lista de reglas incumplidas.
* **Capa Gold (`gold_scorecard_calidad`):** scorecard con el porcentaje de aprobación y el desglose de incidencias.

![Grafo de Linaje Medallion](assets/03_linaje_medallion_dbt.png)

---

## 📌 Fuente de datos y granularidad

* **Portal:** Plataforma Nacional de Datos Abiertos del Perú, conjunto [Órdenes de compra realizadas a través de los Catálogos Electrónicos — Central de Compras](https://www.datosabiertos.gob.pe/dataset/%C3%B3rdenes-de-compra-realizadas-trav%C3%A9s-de-los-cat%C3%A1logos-electr%C3%B3nicos-central-de-compras).
* **Período:** agosto a octubre de 2026 (tres archivos mensuales), 17,623 registros.
* **Granularidad (verificada):** una fila por orden electrónica; hay 17,623 filas y 17,623 órdenes distintas.

---

## 📊 Resultados de Auditoría y Pruebas Automatizadas

### 1. Scorecard (Capa Gold)
Sobre los **17,623 registros reales**, el **100%** cumplió las 4 reglas: 0 registros en cuarentena. Esto indica que la fuente no incumple estas reglas; no garantiza que esté libre de otros tipos de error.

Las reglas de este proyecto son equivalentes a las del proyecto de Databricks, donde las probé con 759 anomalías que inyecté a propósito (RUC inválidos, montos negativos y fechas incoherentes) y todas fueron detectadas. En esa prueba no inyecté órdenes duplicadas, por lo que la regla de unicidad no se probó con casos negativos.

![Scorecard Gold](assets/01_scorecard_gold.png)

### 2. Ejecución integral y tests de calidad (`dbt build`)
El proyecto declara pruebas nativas en `schema.yml` sobre `silver_peru_compras` (`unique` y `not_null` en `orden_electronica`; `not_null` en `ruc_proveedor` y `total`). Con `dbt build`, si una prueba falla, los modelos que dependen de Silver (Gold) no se construyen.

![Ejecución dbt build](assets/02_dbt_build_pass.png)

### 3. Integración continua (GitHub Actions)
Cada `push` o `pull_request` a la rama `main` levanta un entorno Linux que instala dependencias, reconstruye las capas Medallion y ejecuta los 4 tests de calidad (8 pasos en total: 4 modelos + 4 tests).

![CI GitHub Actions](assets/04_github_actions_cicd.png)

### 4. Orquestación con Airflow
Un DAG de Airflow (`peru_compras_dbt`, en `dags/dag_peru_compras.py`) ejecuta el pipeline en dos tareas encadenadas: `dbt_run` (construye Bronze, cuarentena, Silver y Gold) y luego `dbt_test` (ejecuta los 4 tests). Si `dbt_run` falla, `dbt_test` no se ejecuta.

![DAG de Airflow](assets/05_airflow_dag_grafo.png)

![Log de dbt_test en Airflow](assets/06_airflow_dbt_test_pass.png)

> Esta ejecución se hizo de forma local en WSL (Ubuntu); las rutas del DAG corresponden a ese entorno.

---

## ⚠️ Decisiones y limitaciones

* **Validación sintáctica de RUC:** valida longitud y prefijos (`10`/`20`) con expresión regular; no calcula el dígito verificador ni consulta el padrón de SUNAT.
* **Tolerancia de redondeo (S/ 0.10):** en los datos reales la mayor diferencia `|SUB_TOTAL + IGV − TOTAL|` fue 9.3 × 10⁻¹⁰ (ruido de coma flotante). Mantengo S/ 0.10 como margen conservador.
* **Las pruebas de `schema.yml` verifican el contrato de Silver:** como las reglas ya filtran los registros inválidos hacia cuarentena, estas pruebas confirman que el filtrado funciona; no miden por sí solas la calidad de la fuente.
* **Reconstrucción completa:** cada `dbt run` vuelve a construir las capas desde los archivos de origen; no hay carga incremental.
* **Airflow solo en local:** el DAG se ejecutó en WSL; no hay un despliegue de Airflow en la nube.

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
> Probado en WSL (Ubuntu) con Docker Desktop: `docker build` y `docker run` completan con `PASS=8 ERROR=0`.

![Ejecución en Docker](assets/07_docker_run_pass.png)
