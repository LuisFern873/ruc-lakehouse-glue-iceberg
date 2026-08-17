# Implementation Plan: ruc-lakehouse-glue-iceberg

## Overview

Implementar el lakehouse de dos capas (Bronze → Silver) sobre AWS Glue + Apache Iceberg para los datos del Padrón Reducido del RUC de SUNAT. El plan sigue el orden natural de dependencias: estructura del proyecto → CDK stack → Bronze Job → Silver Job (hashes + MERGEs) → tests de propiedades.

---

## Tasks

- [x] 1. Establecer estructura del proyecto y dependencias
  - Crear directorios `cdk/`, `glue_jobs/`, `tests/`
  - Crear `cdk/requirements.txt` con `aws-cdk-lib`, `constructs` y versiones exactas
  - Crear `tests/requirements.txt` con `hypothesis`, `pytest`, `pyspark` y versiones exactas
  - Crear archivos `__init__.py` vacíos en `cdk/`, `glue_jobs/`, `tests/`
  - Crear `cdk/app.py` con el punto de entrada CDK mínimo que instancie `LakehouseStack`
  - _Requirements: 1.1, 1.2, 1.3, 1.4, 1.5_

- [x] 2. Implementar el CDK Stack (`LakehouseStack`)
  - [x] 2.1 Implementar el S3 Bucket y los prefijos lógicos
    - Crear `cdk/lakehouse_stack.py` con la clase `LakehouseStack(Stack)`
    - Definir el bucket S3 con `versioned=True` y `removal_policy=DESTROY` para dev
    - Añadir cinco objetos marcadores de prefijo (`raw/`, `bronze/`, `silver/`, `scripts/`, `athena-results/`) como `s3deploy.BucketDeployment` con archivos `.keep`
    - _Requirements: 1.1_

  - [x] 2.2 Implementar las Glue Databases y el IAM Role
    - Crear `glue.CfnDatabase` para `db_bronze` y `db_silver`
    - Crear `iam.Role` con `assumed_by=ServicePrincipal("glue.amazonaws.com")`
    - Adjuntar política inline con `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket` restringidas al ARN del bucket; `glue:*`; `lakeformation:GetDataAccess`
    - _Requirements: 1.2, 1.3_

  - [x] 2.3 Implementar los Glue Jobs y el Athena Workgroup
    - Crear `glue.Job` para `bronze_job` y `silver_job` con:
      - `--datalake-formats iceberg`
      - `spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions`
      - `spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog`
    - Subir `glue_jobs/bronze_job.py` y `glue_jobs/silver_job.py` como `s3deploy.BucketDeployment` al prefijo `scripts/`
    - Crear `athena.CfnWorkGroup` con `result_configuration.output_location = s3://<bucket>/athena-results/`
    - _Requirements: 1.4, 1.5_

- [x] 3. Checkpoint — CDK sintetiza sin errores
  - Ejecutar `cdk synth` desde el directorio `cdk/` y verificar que no hay errores de síntesis. Preguntar al usuario si tiene dudas antes de continuar.

- [x] 4. Implementar `glue_jobs/bronze_job.py`
  - [x] 4.1 Implementar inicialización de SparkSession con Iceberg y Glue Catalog
    - Escribir función `init_spark_with_iceberg_glue_catalog()` que configure:
      - `spark.sql.extensions = IcebergSparkSessionExtensions`
      - `spark.sql.catalog.glue_catalog = org.apache.iceberg.spark.SparkCatalog`
      - `spark.sql.catalog.glue_catalog.catalog-impl = org.apache.iceberg.aws.glue.GlueCatalog`
    - Incluir parseo de argumentos del job con `getResolvedOptions` para los parámetros `s3_input_path`, `s3_output_path`, `database_name`, `table_name`, `load_date` y el opcional `encoding`
    - _Requirements: 2.1, 2.5, 11.4, 11.5_

  - [x] 4.2 Implementar lectura, renombrado de columnas y validación de RUC
    - Leer el CSV con `delimiter="|"`, `header=True`, `inferSchema=False` y encoding configurable (UTF-8 por defecto, Latin-1 si `--encoding latin1`)
    - Renombrar las 15 columnas originales al snake_case normalizado según el mapa de la especificación
    - Filtrar filas donde `trim(ruc)` sea nulo, vacío o `len != 11`; acumular `discarded_count`
    - Registrar `"discarded_count=<N>"` y `"rows_written=<N>"` en el log; validar que `rows_written + rows_discarded == total_rows`
    - _Requirements: 2.2, 2.3, 2.4, 2.6, 11.1_

  - [x] 4.3 Implementar escritura de la tabla Iceberg Bronze
    - Añadir columnas `load_date` (del parámetro, nunca del archivo) y `load_timestamp` (`current_timestamp()`)
    - Implementar `create_iceberg_table()` que crea la tabla con el schema de 17 columnas y particionado por `load_date` si no existe
    - Escribir en modo `append` sobre `db_bronze.contribuyente_raw` preservando los valores `"-"` sin conversión a NULL
    - _Requirements: 3.1, 3.2, 3.3, 3.4, 3.5, 3.6_

  - [x] 4.4 Escribir test de propiedad para conservación de filas en Bronze
    - **Property 1: Row conservation** — `rows_written + rows_discarded == total_rows_in_file - 1 (header)`
    - **Validates: Requirements 2.6**
    - Usar `hypothesis` para generar DataFrames sintéticos con mezcla de RUC válidos e inválidos y verificar la invariante de conservación
    - Crear `tests/test_bronze_properties.py`

  - [x] 4.5 Escribir test de propiedad para RUC válido en Bronze
    - **Property 2: Valid RUC in output** — toda fila escrita tiene `len(trim(ruc)) == 11`
    - **Validates: Requirements 2.3, 3.3**

  - [x] 4.6 Escribir test de propiedad para preservación de valores dash
    - **Property 4: Dash preservation** — campos con `"-"` en la fuente se almacenan como `"-"`, nunca como `NULL`
    - **Validates: Requirements 3.5**

  - [x] 4.7 Escribir test de propiedad para uniformidad de load_date
    - **Property 3: load_date uniformity** — todas las filas escritas comparten el mismo `load_date` igual al parámetro del job
    - **Validates: Requirements 3.1**

- [x] 5. Checkpoint — Bronze Job listo
  - Asegurar que todos los tests de `tests/test_bronze_properties.py` pasen. Preguntar al usuario si tiene dudas.

- [x] 6. Implementar función de hash keys en `glue_jobs/silver_job.py`
  - [x] 6.1 Implementar `compute_hash_key()` y funciones de hash derivadas
    - Crear `glue_jobs/silver_job.py` con la función `compute_hash_key(value: str) -> str`:
      - `normalized = trim(upper(value))` → `MD5(normalized.encode("utf-8")).hexdigest()`
    - Implementar en Spark las expresiones de columna:
      - `hub_contribuyente_hk = MD5(upper(trim(ruc)))`
      - `hub_ubigeo_hk = MD5(upper(trim(ubigeo)))`
      - `link_hk = MD5(concat(hub_contribuyente_hk, hub_ubigeo_hk))`
      - `hash_diff = MD5(concat_ws('|', upper(trim(nombre_razon_social)), upper(trim(estado_contribuyente)), upper(trim(condicion_domicilio))))` con NULL → `''`
    - _Requirements: 4.1, 4.2, 4.3, 4.4, 4.5, 4.6_

  - [ ]* 6.2 Escribir test de propiedad para determinismo del hash key
    - **Property 7: Hash key determinism** — `compute_hash_key(v) == compute_hash_key(v)` para todo valor; resultado siempre tiene 32 caracteres hexadecimales en minúsculas
    - **Validates: Requirements 4.5, 4.6**
    - Crear `tests/test_silver_properties.py`

- [x] 7. Implementar creación de tablas Silver y MERGEs de Hubs
  - [x] 7.1 Implementar función `create_silver_tables_if_not_exist()`
    - Para cada una de las cinco tablas Silver, verificar existencia en Glue Catalog y crear la tabla Iceberg con el schema exacto del diseño si no existe
    - Garantizar idempotencia: no modificar tablas que ya existen
    - _Requirements: 5.5, 6.5, 7.5, 8.4, 9.6, 11.2_

  - [x] 7.2 Implementar MERGE de Hub_Contribuyente (insert-only)
    - Preparar `source_df` deduplicado por `hub_contribuyente_hk` con campos `hub_contribuyente_hk`, `ruc`, `load_date`, `record_source="SUNAT_PADRON_RUC"`
    - Ejecutar MERGE con única cláusula `WHEN NOT MATCHED THEN INSERT` (sin UPDATE ni DELETE)
    - Excluir filas con `hub_contribuyente_hk` nulo o vacío sin lanzar excepción
    - _Requirements: 5.1, 5.2, 5.3, 5.4, 5.6_

  - [x] 7.3 Implementar MERGE de Hub_Ubigeo (insert-only)
    - Preparar `source_df` deduplicado por `hub_ubigeo_hk`; excluir filas con `ubigeo` nulo, vacío o `"-"`; registrar `excluded_ubigeo_count` en log
    - Ejecutar MERGE con única cláusula `WHEN NOT MATCHED THEN INSERT`
    - _Requirements: 6.1, 6.2, 6.3, 6.4, 6.6_

  - [ ]* 7.4 Escribir test de propiedad para inmutabilidad de Hubs
    - **Property 6: Hub immutability** — ejecutar el MERGE de Hub dos veces con el mismo dataset no cambia `load_date` ni `record_source` de filas existentes
    - **Validates: Requirements 5.2, 6.2**

  - [ ]* 7.5 Escribir test de propiedad para cobertura de RUC en Hub_Contribuyente
    - **Property 5: Hub covers all Bronze RUCs** — todo `ruc` válido del batch de Bronze aparece exactamente una vez en Hub_Contribuyente
    - **Validates: Requirements 5.1, 5.3**

- [x] 8. Implementar MERGE SCD2 de Sat_Contribuyente
  - [x] 8.1 Implementar `merge_sat_contribuyente_scd2()`
    - Paso 1 MERGE: cerrar filas activas cuyo `hash_diff` difiere (`WHEN MATCHED AND is_current=True AND hash_diff != source.hash_diff THEN UPDATE SET is_current=False, row_end_date=load_date`)
    - Paso 2 MERGE: insertar nuevas filas donde `NOT EXISTS` fila activa (`is_current=True`) tras el Paso 1
    - Crear tabla Iceberg si no existe con el schema completo (incluyendo `sat_contribuyente_hk`, `row_effective_date`, `row_end_date`, `is_current`)
    - Excluir filas con `hub_contribuyente_hk` nulo o vacío
    - _Requirements: 7.1, 7.2, 7.3, 7.4, 7.5, 7.6_

  - [ ]* 8.2 Escribir test de propiedad para una sola fila activa por contribuyente (SCD2)
    - **Property 8: Single active row invariant** — para todo `hub_contribuyente_hk`, exactamente una fila tiene `is_current=True` después de cualquier MERGE
    - **Validates: Requirements 7.1, 7.2, 7.3, 7.4**
    - Usar `hypothesis` para generar secuencias de batches con cambios de atributos y verificar el invariante

  - [ ]* 8.3 Escribir test de propiedad para consistencia de fechas en SCD2
    - **Property 9: Date consistency** — filas con `is_current=False` tienen `row_end_date` NOT NULL; filas con `is_current=True` tienen `row_end_date` NULL
    - **Validates: Requirements 7.1, 7.2**

  - [ ]* 8.4 Escribir test de propiedad para intervalos contiguos en SCD2
    - **Property 10: Contiguous non-overlapping intervals** — para cada `hub_contribuyente_hk`, los intervalos `[row_effective_date, row_end_date)` no se solapan y son contiguos
    - **Validates: Requirements 7.1, 7.2, 7.3**

- [x] 9. Implementar MERGEs SCD1 (Sat_Domicilio y Link)
  - [x] 9.1 Implementar `merge_sat_scd1()` para Sat_Domicilio
    - Preparar `source_df` con `sat_domicilio_hk = MD5(hub_contribuyente_hk)` y todos los campos de dirección
    - Ejecutar MERGE: `WHEN MATCHED THEN UPDATE SET *` (todos los campos de dirección + `load_date`), `WHEN NOT MATCHED THEN INSERT *`
    - Clave de coincidencia: `hub_contribuyente_hk` (garantiza unicidad por contribuyente)
    - _Requirements: 8.1, 8.2, 8.3, 8.4_

  - [x] 9.2 Implementar MERGE SCD1 de Link_Contribuyente_Ubigeo
    - Preparar `source_df` con `link_hk`, `hub_contribuyente_hk`, `hub_ubigeo_hk`, `load_date`, `record_source`
    - Aplicar filtros de integridad referencial: excluir filas cuyo `hub_contribuyente_hk` no esté en Hub_Contribuyente o cuyo `hub_ubigeo_hk` no esté en Hub_Ubigeo; registrar conteos de advertencias en log
    - Ejecutar MERGE: `WHEN MATCHED THEN UPDATE SET hub_ubigeo_hk, link_hk, load_date`; `WHEN NOT MATCHED THEN INSERT *`
    - Clave de coincidencia: `hub_contribuyente_hk`
    - _Requirements: 9.1, 9.2, 9.3, 9.4, 9.5, 9.6, 9.7_

  - [ ]* 9.3 Escribir test de propiedad para unicidad en Sat_Domicilio
    - **Property 11: Sat_Domicilio uniqueness** — como máximo una fila por `hub_contribuyente_hk` en Sat_Domicilio
    - **Validates: Requirements 8.3**

  - [ ]* 9.4 Escribir test de propiedad para unicidad en Link_Contribuyente_Ubigeo
    - **Property 15: Link uniqueness** — como máximo una fila por `hub_contribuyente_hk` en Link_Contribuyente_Ubigeo
    - **Validates: Requirements 9.3**

  - [ ]* 9.5 Escribir test de propiedad para integridad referencial del Link hacia Hub_Contribuyente
    - **Property 13: Link → Hub_Contribuyente referential integrity** — todo `hub_contribuyente_hk` en Link existe en Hub_Contribuyente
    - **Validates: Requirements 9.4**

  - [ ]* 9.6 Escribir test de propiedad para integridad referencial del Link hacia Hub_Ubigeo
    - **Property 14: Link → Hub_Ubigeo referential integrity** — todo `hub_ubigeo_hk` en Link existe en Hub_Ubigeo
    - **Validates: Requirements 9.5**

- [x] 10. Implementar función principal y orquestación del Silver Job
  - [x] 10.1 Implementar `main()` en `silver_job.py` que orquesta el flujo completo
    - Parsear parámetros del job: `s3_bronze_path`, `s3_silver_path`, `bronze_db`, `silver_db`, `load_date`
    - Leer `bronze_db.contribuyente_raw` filtrado por `load_date`
    - Llamar en orden: `create_silver_tables_if_not_exist()`, hash computations, `merge_hub_contribuyente()`, `merge_hub_ubigeo()`, `merge_link()`, `merge_sat_contribuyente_scd2()`, `merge_sat_scd1()`
    - Registrar en log el conteo de filas procesadas por tabla
    - _Requirements: 5.1, 6.1, 7.1, 8.1, 9.1, 10.1, 10.2, 11.2, 11.3_

  - [ ]* 10.2 Escribir test de propiedad para reflejo del último batch en Sat_Domicilio
    - **Property 12: Sat_Domicilio reflects latest load_date** — los valores de domicilio en Sat_Domicilio coinciden con el batch más reciente para cada contribuyente
    - **Validates: Requirements 8.1, 8.2**

- [ ] 11. Checkpoint final — Todos los tests pasan
  - Ejecutar `pytest tests/` y verificar que todos los tests (propiedades y unitarios) pasan sin errores. Preguntar al usuario si tiene dudas antes de considerar el desarrollo completo.

---

## Notes

- Las tareas marcadas con `*` son opcionales y pueden omitirse para una entrega MVP más rápida
- El orden de los MERGEs en Silver es importante: Hubs primero, luego Link (depende de ambos Hubs), luego Satellites
- Los tests de propiedades usan DataFrames locales de PySpark (sin Glue runtime) para ejecutarse en CI sin infraestructura AWS
- Las funciones `create_iceberg_table()` y el MERGE real sobre Iceberg requieren Glue runtime; en los tests de propiedades se deben mockear o simular con DataFrames in-memory
- Property 8 (SCD2 single active row) es la más crítica y debe probarse con secuencias de al menos 3 batches consecutivos con cambios de atributos

---

## Task Dependency Graph

```json
{
  "waves": [
    { "id": 0, "tasks": ["1.1"] },
    { "id": 1, "tasks": ["2.1"] },
    { "id": 2, "tasks": ["2.2"] },
    { "id": 3, "tasks": ["2.3"] },
    { "id": 4, "tasks": ["4.1"] },
    { "id": 5, "tasks": ["4.2"] },
    { "id": 6, "tasks": ["4.3"] },
    { "id": 7, "tasks": ["4.4", "4.5", "4.6", "4.7", "6.1"] },
    { "id": 8, "tasks": ["6.2", "7.1"] },
    { "id": 9, "tasks": ["7.2", "7.3"] },
    { "id": 10, "tasks": ["7.4", "7.5", "8.1"] },
    { "id": 11, "tasks": ["8.2", "8.3", "8.4", "9.1", "9.2"] },
    { "id": 12, "tasks": ["9.3", "9.4", "9.5", "9.6", "10.1"] },
    { "id": 13, "tasks": ["10.2"] }
  ]
}
```
