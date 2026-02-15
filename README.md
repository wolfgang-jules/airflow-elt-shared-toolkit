# Airflow ELT Shared Toolkit

Este repositorio centraliza utilidades reutilizables para DAGs de Airflow y
evita codigo repetitivo en pipelines ELT.

## Objetivo

El paquete `.shared` encapsula piezas comunes para que cada DAG de ingestion
se limite a declarar configuracion de negocio.

## Estructura del paquete

```text
.shared/
├── __init__.py
├── generic_functions.py
├── constants/
│   └── big_query.py
└── ingestion_tool/
    ├── ingestion_tool.py
    └── ingestion_tool_postgres.py
```

## Que hace cada archivo

### `.shared/__init__.py`

Marca `.shared` como paquete Python. Actualmente no contiene inicializacion
adicional.

### `.shared/generic_functions.py`

Funciones utilitarias de apoyo:

- `is_oclock_hour()`: valida si la ejecucion esta entre minuto `00` y `15`.
- `is_midday_or_midnight()`: valida la ventana `00-15` para horas `00` y `12`.
- `print_variables_log(**kwargs)`: logging estandarizado de variables.

### `.shared/constants/big_query.py`

Constantes para opciones de carga en BigQuery:

- `create_disposition`
- `write_disposition`
- `schema_update_options`

Evita hardcodear literales en operadores y mejora la legibilidad.

### `.shared/ingestion_tool/ingestion_tool.py`

Utilidades base de ingestion:

- `load_interval` (`daily`, `hourly`, `minutely`)
- `load_type` (`full`, `delta`)
- `print_ingestion_variables_log(...)`
- `get_schema_fields_json(path, file_name)`
- `get_row_count_bigquery(...)`
- `compare_rows_count(...)`

### `.shared/ingestion_tool/ingestion_tool_postgres.py`

Clase principal `ingestion_tool_postgres` para orquestar ELT Postgres a GCS y
luego a BigQuery. Encapsula creacion de tareas Airflow y devuelve el flujo
completo con `get_tasks_flow(...)`.

## Flujo ELT generado

`get_tasks_flow(...)` construye esta cadena:

1. `print_variables_log_<tabla>`
2. `extraction_postgres_to_storage_<tabla>` (`PostgresToGCSOperator`)
3. `load_storage_to_bigquery_<tabla>` (`GCSToBigQueryOperator`)
4. `rows_count_source_<tabla>`
5. `rows_count_destination_<tabla>`
6. `compare_rows_count_<tabla>`

En resumen, extrae desde Postgres a GCS, carga a BigQuery y valida integridad
por conteo de registros.

## Convenciones requeridas

- Query SQL por tabla:
  ruta esperada en runtime `/queries/<source_table>.sql`.
- Parametros SQL esperados:
  `from_date` y `to_date`.
- Esquema JSON por tabla:
  `<dag_path>/schemas/<source_table>.json`.
- Estructura en GCS:
  `<source_table>/<load_interval>/year=YYYY/month=MM`.
- Nombre de archivo en GCS:
  `<source_database>_<source_table>_<load_type>_<YYYY_MM_DD>.<file_format>`.

## Ejemplo de uso en un DAG

```python
from datetime import datetime, timedelta
from airflow import DAG
from dags.common.ingestion_tool.ingestion_tool import load_interval, load_type
from dags.common.ingestion_tool.ingestion_tool_postgres import ingestion_tool_postgres

with DAG(
    dag_id="elt_customers_postgres_to_bq",
    start_date=datetime(2025, 1, 1),
    schedule="0 2 * * *",
    catchup=False,
) as dag:
    tool = ingestion_tool_postgres(
        dag=dag,
        dag_path="/opt/airflow/dags/my_pipeline",
        airflow_bucket="my-airflow-bucket",
        load_interval=load_interval.DAILY,
        postgres_conn_id="postgres_default",
        source_database="erp",
        gcp_conn_id="google_cloud_default",
        bucket_name="my-staging-bucket",
        file_format="csv",
        field_delimiter=",",
        destination_dataset="raw",
        dataset_location="US",
        from_date=datetime.now() - timedelta(days=1),
        to_date=datetime.now(),
    )

    flow = tool.get_tasks_flow(
        load_type=load_type.DELTA,
        source_table="customers",
        destination_table="customers",
        filter_flag_field="updated_at",
        cluster_fields_list=["country_code"],
        partition_config={"type": "DAY", "field": "updated_at"},
    )
```

## Dependencias principales

- Apache Airflow
- `apache-airflow-providers-google`
- `apache-airflow-providers-postgres`

## Hallazgos tecnicos

1. `filter_flag_field` es opcional en tipado, pero el SQL siempre construye
   `WHERE <filter_flag_field> BETWEEN ...`.
2. La ruta SQL esta hardcodeada como absoluta:
   `/queries/<tabla>.sql`.
3. `get_schema_fields_json(...)` abre archivos sin usar `with`.
4. Hay imports no usados, por ejemplo `Optional` de `pyparsing`.

## Recomendaciones de evolucion

1. Soportar `load_type.FULL` sin `WHERE`.
2. Parametrizar ruta SQL con `dag_path` o variable de entorno.
3. Reemplazar clases de constantes por `Enum`.
4. Agregar pruebas unitarias para rutas, nombres de archivo y SQL.

En sintesis, `.shared` funciona como capa comun de ingestion para Airflow y
centraliza componentes reutilizables para mejorar mantenimiento.
