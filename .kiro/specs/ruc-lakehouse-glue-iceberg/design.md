# Design Document: ruc-lakehouse-glue-iceberg

## Overview

Implementación de un lakehouse de dos capas (Bronze → Silver) sobre AWS, que ingesta el Padrón Reducido del RUC de SUNAT y lo transforma en un modelo Data Vault 2.0 (Hub / Satellite / Link) almacenado como tablas Apache Iceberg en S3. Toda la infraestructura se provisiona con AWS CDK en Python; los Glue Jobs Spark se ejecutan manualmente desde la consola.

El archivo fuente (`padron_reducido_ruc.txt`) es pipe-delimited, tiene encabezado, encoding UTF-8/Latin-1 y contiene entre 300 000 y 800 000 registros con 15 columnas que representan identidad del contribuyente, estado tributario y domicilio fiscal.

---

## Architecture

```mermaid
graph TD
    subgraph Source
        TXT[padron_reducido_ruc.txt<br/>S3 raw prefix]
    end

    subgraph CDK Stack
        BUCKET[S3 Bucket<br/>bronze/ · silver/ · scripts/ · raw/]
        GLUE_DB_B[Glue Database<br/>db_bronze]
        GLUE_DB_S[Glue Database<br/>db_silver]
        IAM[IAM Role<br/>GlueJobRole]
        JOB_B[Glue Job<br/>bronze_job]
        JOB_S[Glue Job<br/>silver_job]
        WG[Athena Workgroup<br/>ruc-lakehouse]
    end

    subgraph Bronze Layer
        TB[Iceberg Table<br/>bronze.contribuyente_raw<br/>partitioned by load_date]
    end

    subgraph Silver Layer - Data Vault 2.0
        HUB_C[Hub_Contribuyente<br/>BK: RUC]
        HUB_U[Hub_Ubigeo<br/>BK: ubigeo_code]
        SAT_C[Sat_Contribuyente<br/>SCD2 — nombre, estado, condicion]
        SAT_D[Sat_Domicilio<br/>SCD1 — campos domicilio fiscal]
        LNK[Link_Contribuyente_Ubigeo<br/>SCD1 — relacion actual]
    end

    TXT -->|upload manual| BUCKET
    BUCKET --> JOB_B
    JOB_B -->|escribe Iceberg| TB
    TB --> JOB_S
    JOB_S -->|MERGE Iceberg| HUB_C
    JOB_S -->|MERGE Iceberg| HUB_U
    JOB_S -->|MERGE + SCD2| SAT_C
    JOB_S -->|MERGE + SCD1| SAT_D
    JOB_S -->|MERGE + SCD1| LNK
    TB -.->|Athena query| WG
    HUB_C -.->|Athena query| WG
```

---

## Sequence Diagrams

### Bronze Load Flow

```mermaid
sequenceDiagram
    participant Ops as Operator (Console)
    participant GlueB as Glue Job: bronze_job
    participant S3 as S3 Bucket
    participant Cat as Glue Data Catalog

    Ops->>GlueB: Run job manually (pass s3_input_path param)
    GlueB->>S3: Read padron_reducido_ruc.txt (raw/ prefix)
    GlueB->>GlueB: Apply schema (15 cols, StringType)<br/>Add load_date metadata col
    GlueB->>GlueB: Filter rows where ruc IS NULL or empty<br/>Log discarded_count
    GlueB->>S3: Write Iceberg table (bronze/contribuyente_raw)<br/>partitioned by load_date
    GlueB->>Cat: Register/update table bronze.contribuyente_raw
    GlueB-->>Ops: Job succeeded — N rows written, M discarded
```

### Silver Load Flow (Data Vault MERGE)

```mermaid
sequenceDiagram
    participant Ops as Operator (Console)
    participant GlueS as Glue Job: silver_job
    participant S3 as S3 Bucket
    participant Cat as Glue Data Catalog

    Ops->>GlueS: Run job manually (pass load_date param)
    GlueS->>S3: Read bronze.contribuyente_raw (filtered by load_date)
    GlueS->>GlueS: Compute MD5 hashes for BKs
    GlueS->>GlueS: MERGE → Hub_Contribuyente (insert-only on new RUC)
    GlueS->>GlueS: MERGE → Hub_Ubigeo (insert-only on new ubigeo)
    GlueS->>GlueS: MERGE → Link_Contribuyente_Ubigeo (SCD1 upsert)
    GlueS->>GlueS: MERGE → Sat_Contribuyente (SCD2:<br/>close old row + insert new row if attrs changed)
    GlueS->>GlueS: MERGE → Sat_Domicilio (SCD1 upsert)
    GlueS->>S3: Write all Silver Iceberg tables
    GlueS->>Cat: Register/update Silver tables
    GlueS-->>Ops: Job succeeded
```

---

## Components and Interfaces

### Component 1: CDK Stack — `LakehouseStack`

**Purpose**: Provisionar toda la infraestructura AWS con un único `cdk deploy`.

**Interface** (recursos que expone como propiedades):
```python
class LakehouseStack(Stack):
    bucket: s3.Bucket          # bucket principal con versionado habilitado
    glue_role: iam.Role        # role compartido por ambos Glue Jobs
    bronze_db: glue.Database   # Glue DB "db_bronze"
    silver_db: glue.Database   # Glue DB "db_silver"
    bronze_job: glue.Job       # Glue Spark Job para capa Bronze
    silver_job: glue.Job       # Glue Spark Job para capa Silver
    athena_wg: athena.CfnWorkGroup  # workgroup con output en S3
```

**Responsabilidades**:
- Crear S3 bucket con prefijos lógicos: `raw/`, `bronze/`, `silver/`, `scripts/`, `athena-results/`
- Crear las dos Glue Databases en el Data Catalog
- Crear IAM Role con políticas mínimas: `s3:*` sobre el bucket, `glue:*`, `lakeformation:GetDataAccess`
- Subir scripts de Glue Jobs como S3 Assets
- Crear los Glue Jobs con configuración Spark: `--enable-glue-catalog-encryption`, `--datalake-formats iceberg`, `--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions`
- Crear Athena Workgroup con output path en `s3://<bucket>/athena-results/`

### Component 2: Glue Job — `bronze_job.py`

**Purpose**: Leer el archivo fuente, aplicar tipado básico, escribir tabla Iceberg Bronze append-only.

**Interface** (parámetros de job):
```python
# Job parameters (--key value en consola Glue)
JOB_PARAMS = {
    "--s3_input_path":  "s3://<bucket>/raw/padron_reducido_ruc.txt",
    "--s3_output_path": "s3://<bucket>/bronze/",
    "--database_name":  "db_bronze",
    "--table_name":     "contribuyente_raw",
    "--load_date":      "2025-01-01",  # formato YYYY-MM-DD
}
```

**Responsabilidades**:
- Inicializar SparkSession con extensiones Iceberg y Glue Catalog
- Leer CSV pipe-delimited con encabezado, inferir encoding (UTF-8 con fallback Latin-1)
- Renombrar columnas al snake_case normalizado
- Aplicar esquema explícito (todos StringType, RUC validado como 11 chars)
- Filtrar y contar filas con `ruc` nulo/vacío
- Añadir columna `load_date` (partición) y `load_timestamp`
- Escribir en modo `append` como tabla Iceberg registrada en Glue Catalog
- Particionado por `load_date`

### Component 3: Glue Job — `silver_job.py`

**Purpose**: Leer Bronze, calcular hashes MD5, aplicar modelo Data Vault 2.0 con MERGE real sobre tablas Iceberg Silver.

**Interface** (parámetros de job):
```python
JOB_PARAMS = {
    "--s3_bronze_path": "s3://<bucket>/bronze/",
    "--s3_silver_path": "s3://<bucket>/silver/",
    "--bronze_db":      "db_bronze",
    "--silver_db":      "db_silver",
    "--load_date":      "2025-01-01",
}
```

**Responsabilidades**:
- Leer `bronze.contribuyente_raw` filtrado por `load_date`
- Calcular `hub_contribuyente_hk = MD5(trim(ruc))`
- Calcular `hub_ubigeo_hk = MD5(trim(ubigeo))`
- Calcular `link_hk = MD5(hub_contribuyente_hk || hub_ubigeo_hk)`
- Crear/inicializar tablas Silver como Iceberg si no existen
- Ejecutar MERGE para cada tabla (Hub insert-only, Sat SCD1/SCD2, Link SCD1)
- Log de filas procesadas por tabla

---

## Data Models

### Bronze: `db_bronze.contribuyente_raw`

```python
BRONZE_SCHEMA = StructType([
    StructField("ruc",                      StringType(), nullable=True),
    StructField("nombre_razon_social",      StringType(), nullable=True),
    StructField("estado_contribuyente",     StringType(), nullable=True),
    StructField("condicion_domicilio",      StringType(), nullable=True),
    StructField("ubigeo",                   StringType(), nullable=True),
    StructField("tipo_via",                 StringType(), nullable=True),
    StructField("nombre_via",               StringType(), nullable=True),
    StructField("codigo_zona",              StringType(), nullable=True),
    StructField("tipo_zona",                StringType(), nullable=True),
    StructField("numero",                   StringType(), nullable=True),
    StructField("interior",                 StringType(), nullable=True),
    StructField("lote",                     StringType(), nullable=True),
    StructField("departamento",             StringType(), nullable=True),
    StructField("manzana",                  StringType(), nullable=True),
    StructField("kilometro",                StringType(), nullable=True),
    StructField("load_date",                StringType(), nullable=False),  # partición
    StructField("load_timestamp",           TimestampType(), nullable=False),
])
```

**Reglas de validación**:
- `ruc` debe tener exactamente 11 caracteres numéricos; filas que no cumplan se descartan y se contabilizan
- Todos los campos de domicilio pueden contener `-` (valor nulo semántico del archivo fuente, se preserva tal cual en Bronze)
- `load_date` se inyecta como parámetro del job (no se deriva del archivo)

### Silver: `db_silver.hub_contribuyente`

```python
HUB_CONTRIBUYENTE_SCHEMA = StructType([
    StructField("hub_contribuyente_hk",  StringType(),    nullable=False),  # PK: MD5(ruc)
    StructField("ruc",                   StringType(),    nullable=False),   # Business Key
    StructField("load_date",             StringType(),    nullable=False),
    StructField("record_source",         StringType(),    nullable=False),   # "SUNAT_PADRON_RUC"
])
```

**Comportamiento MERGE**: INSERT cuando `hub_contribuyente_hk` no existe (nunca UPDATE — los Hubs son inmutables).

### Silver: `db_silver.hub_ubigeo`

```python
HUB_UBIGEO_SCHEMA = StructType([
    StructField("hub_ubigeo_hk",   StringType(),    nullable=False),  # PK: MD5(ubigeo)
    StructField("ubigeo",          StringType(),    nullable=False),   # Business Key
    StructField("load_date",       StringType(),    nullable=False),
    StructField("record_source",   StringType(),    nullable=False),
])
```

**Decisión de diseño**: Ubigeo se modela como Hub separado (no como atributo en Sat_Contribuyente) porque es un código estándar INEI que identifica unívocamente un distrito y puede unirse con tablas de geografía externas. Esta decisión permite enriquecer el modelo Silver añadiendo un Sat_Ubigeo con nombre de provincia/departamento sin modificar la estructura de Sat_Contribuyente.

**Comportamiento MERGE**: INSERT-only cuando `hub_ubigeo_hk` no existe.

### Silver: `db_silver.link_contribuyente_ubigeo` (SCD1)

```python
LINK_CONTRIBUYENTE_UBIGEO_SCHEMA = StructType([
    StructField("link_hk",               StringType(),    nullable=False),  # PK: MD5(hub_c_hk||hub_u_hk)
    StructField("hub_contribuyente_hk",  StringType(),    nullable=False),  # FK → Hub_Contribuyente
    StructField("hub_ubigeo_hk",         StringType(),    nullable=False),  # FK → Hub_Ubigeo
    StructField("load_date",             StringType(),    nullable=False),
    StructField("record_source",         StringType(),    nullable=False),
])
```

**SCD1**: Se registra el ubigeo actual del contribuyente. Si cambia de ubigeo, se actualiza el registro existente (MERGE UPDATE). No se conserva historial de cambios de ubicación.

### Silver: `db_silver.sat_contribuyente` (SCD2)

```python
SAT_CONTRIBUYENTE_SCHEMA = StructType([
    StructField("sat_contribuyente_hk",  StringType(),    nullable=False),  # PK: MD5(hub_c_hk||load_date)
    StructField("hub_contribuyente_hk",  StringType(),    nullable=False),  # FK → Hub_Contribuyente
    StructField("nombre_razon_social",   StringType(),    nullable=True),
    StructField("estado_contribuyente",  StringType(),    nullable=True),
    StructField("condicion_domicilio",   StringType(),    nullable=True),
    StructField("hash_diff",             StringType(),    nullable=False),  # MD5 de atributos → detectar cambios
    StructField("row_effective_date",    StringType(),    nullable=False),
    StructField("row_end_date",          StringType(),    nullable=True),   # NULL = fila activa
    StructField("is_current",            BooleanType(),   nullable=False),
    StructField("load_date",             StringType(),    nullable=False),
    StructField("record_source",         StringType(),    nullable=False),
])
```

**SCD2**: Se conserva historia completa de cambios. Cuando `hash_diff` cambia respecto al registro `is_current=True`:
1. Se cierra la fila activa: `row_end_date = load_date`, `is_current = False`
2. Se inserta nueva fila: `row_effective_date = load_date`, `row_end_date = NULL`, `is_current = True`

### Silver: `db_silver.sat_domicilio` (SCD1)

```python
SAT_DOMICILIO_SCHEMA = StructType([
    StructField("sat_domicilio_hk",      StringType(),    nullable=False),  # PK: MD5(hub_c_hk)
    StructField("hub_contribuyente_hk",  StringType(),    nullable=False),  # FK → Hub_Contribuyente
    StructField("tipo_via",              StringType(),    nullable=True),
    StructField("nombre_via",            StringType(),    nullable=True),
    StructField("codigo_zona",           StringType(),    nullable=True),
    StructField("tipo_zona",             StringType(),    nullable=True),
    StructField("numero",                StringType(),    nullable=True),
    StructField("interior",              StringType(),    nullable=True),
    StructField("lote",                  StringType(),    nullable=True),
    StructField("departamento_dir",      StringType(),    nullable=True),
    StructField("manzana",               StringType(),    nullable=True),
    StructField("kilometro",             StringType(),    nullable=True),
    StructField("load_date",             StringType(),    nullable=False),
    StructField("record_source",         StringType(),    nullable=False),
])
```

**SCD1**: Se registra el domicilio fiscal actual. Si cambia, se hace UPSERT (UPDATE de todos los campos de dirección). No se conserva historial de domicilios anteriores, ya que la dirección fiscal es información operacional que no se analiza en serie temporal.

---

## Algorithmic Pseudocode

### Algorithm 1: Bronze Ingestion

```pascal
ALGORITHM bronze_ingest(s3_input_path, s3_output_path, database_name, table_name, load_date)
INPUT:  s3_input_path    -- URI S3 del archivo fuente
        s3_output_path   -- prefijo S3 destino Iceberg
        database_name    -- nombre Glue DB destino
        table_name       -- nombre tabla Iceberg destino
        load_date        -- fecha de carga YYYY-MM-DD
OUTPUT: (rows_written, rows_discarded)

PRECONDITIONS:
  - s3_input_path apunta a un archivo .txt pipe-delimited con encabezado
  - database_name existe en Glue Data Catalog
  - IAM Role tiene permisos S3 + Glue

POSTCONDITIONS:
  - Tabla Iceberg database_name.table_name actualizada con filas válidas
  - rows_written + rows_discarded = total_rows_in_file - 1 (header)
  - Partición load_date añadida al catálogo

BEGIN
  spark ← init_spark_with_iceberg_glue_catalog()

  // Lectura tolerante al encoding
  raw_df ← spark.read
               .option("delimiter", "|")
               .option("header", "true")
               .option("encoding", "UTF-8")
               .csv(s3_input_path)

  total_rows ← raw_df.count()

  // Normalizar nombres de columnas
  raw_df ← rename_columns(raw_df, COLUMN_MAP)

  // Aplicar schema explícito (cast a StringType, trim)
  typed_df ← apply_schema(raw_df, BRONZE_SCHEMA)

  // Filtrar filas inválidas
  valid_df   ← typed_df WHERE ruc IS NOT NULL
                           AND trim(ruc) != ""
                           AND length(trim(ruc)) = 11
  invalid_df ← typed_df MINUS valid_df
  rows_discarded ← invalid_df.count()

  // Añadir metadatos de carga
  valid_df ← valid_df
    .withColumn("load_date",      lit(load_date))
    .withColumn("load_timestamp", current_timestamp())

  rows_written ← valid_df.count()

  // Crear tabla Iceberg si no existe
  IF NOT table_exists(spark, database_name, table_name) THEN
    create_iceberg_table(spark, database_name, table_name,
                         schema=BRONZE_SCHEMA,
                         location=s3_output_path,
                         partition_by=["load_date"])
  END IF

  // Escribir en modo append (Bronze es append-only)
  valid_df.writeTo(f"{database_name}.{table_name}").append()

  RETURN (rows_written, rows_discarded)
END

INVARIANTS:
  - Ninguna transformación de negocio se aplica — los valores del archivo se preservan tal cual
  - El campo "-" del archivo fuente se almacena como la cadena "-", no como NULL
  - load_date es siempre el parámetro del job, nunca derivado del contenido del archivo
```

### Algorithm 2: Hash Key Computation

```pascal
ALGORITHM compute_hash_key(value)
INPUT:  value -- string (Business Key o concatenación de BKs)
OUTPUT: hk    -- string hexadecimal de 32 chars (MD5)

PRECONDITIONS:
  - value no es NULL (llamar solo con valores validados)

POSTCONDITIONS:
  - Mismos inputs producen siempre el mismo output (determinismo)
  - hk tiene exactamente 32 caracteres hexadecimales en minúsculas

BEGIN
  normalized ← trim(upper(value))  // normalización antes del hash para consistencia
  hk ← md5(normalized.encode("utf-8")).hexdigest()
  RETURN hk
END
```

### Algorithm 3: Silver — Hub MERGE (insert-only)

```pascal
ALGORITHM merge_hub(spark, hub_table_fqn, source_df, hk_col, bk_col, load_date)
INPUT:  hub_table_fqn -- nombre completo "db_silver.hub_X"
        source_df     -- DataFrame con hk_col, bk_col, load_date, record_source
        hk_col        -- nombre columna hash key
        bk_col        -- nombre columna business key
        load_date     -- fecha de carga

PRECONDITIONS:
  - hub_table_fqn existe como tabla Iceberg en Glue Catalog
  - source_df no contiene duplicados en hk_col

POSTCONDITIONS:
  - Todos los hk_col de source_df presentes en hub_table_fqn
  - Filas existentes NO se modifican (Hubs son inmutables)
  - Solo se insertan hk_col nuevos

BEGIN
  source_df.createOrReplaceTempView("hub_source")

  spark.sql(f"""
    MERGE INTO {hub_table_fqn} AS target
    USING hub_source AS source
    ON target.{hk_col} = source.{hk_col}
    WHEN NOT MATCHED THEN
      INSERT (
        {hk_col}, {bk_col}, load_date, record_source
      )
      VALUES (
        source.{hk_col}, source.{bk_col},
        source.load_date, source.record_source
      )
  """)
END
```

### Algorithm 4: Silver — Sat_Contribuyente SCD2 MERGE

```pascal
ALGORITHM merge_sat_contribuyente_scd2(spark, sat_table_fqn, source_df, load_date)
INPUT:  sat_table_fqn -- "db_silver.sat_contribuyente"
        source_df     -- DataFrame con hub_contribuyente_hk, atributos, hash_diff
        load_date     -- fecha de carga actual

PRECONDITIONS:
  - sat_table_fqn existe como tabla Iceberg
  - source_df contiene exactamente un registro por hub_contribuyente_hk
  - hash_diff calculado como MD5(nombre_razon_social || estado || condicion_domicilio)

POSTCONDITIONS:
  - Para hk sin registro previo: se inserta fila nueva (is_current=True, row_end_date=NULL)
  - Para hk con registro activo y hash_diff IGUAL: no se hace nada
  - Para hk con registro activo y hash_diff DIFERENTE:
      * La fila activa pasa a is_current=False, row_end_date=load_date
      * Se inserta nueva fila activa
  - En todo momento, exactamente una fila por hub_contribuyente_hk tiene is_current=True

BEGIN
  source_df.createOrReplaceTempView("sat_source")

  // Paso 1: Cerrar filas activas cuyo hash_diff cambió
  spark.sql(f"""
    MERGE INTO {sat_table_fqn} AS target
    USING sat_source AS source
    ON  target.hub_contribuyente_hk = source.hub_contribuyente_hk
    AND target.is_current = true
    AND target.hash_diff != source.hash_diff
    WHEN MATCHED THEN
      UPDATE SET
        target.is_current    = false,
        target.row_end_date  = source.load_date
  """)

  // Paso 2: Insertar nuevas filas donde no existe registro activo actual
  // (nuevos contribuyentes O contribuyentes cuyo hash cambió — la fila activa
  //  ya fue cerrada en el paso anterior, así que NOT EXISTS captura ambos casos)
  spark.sql(f"""
    MERGE INTO {sat_table_fqn} AS target
    USING (
      SELECT s.*
      FROM sat_source s
      WHERE NOT EXISTS (
        SELECT 1 FROM {sat_table_fqn} t
        WHERE t.hub_contribuyente_hk = s.hub_contribuyente_hk
          AND t.is_current = true
      )
    ) AS new_rows
    ON target.sat_contribuyente_hk = new_rows.sat_contribuyente_hk
    WHEN NOT MATCHED THEN
      INSERT *
  """)
END

LOOP INVARIANT (Paso 2 subquery):
  - En cada evaluación del NOT EXISTS, la tabla ya refleja el estado post-Paso 1
  - El conjunto de filas is_current=True no crece dentro de esta operación
    (solo el INSERT final puede añadir filas is_current=True)
```

### Algorithm 5: Silver — Sat_Domicilio SCD1 MERGE

```pascal
ALGORITHM merge_sat_scd1(spark, sat_table_fqn, source_df, pk_col)
INPUT:  sat_table_fqn -- "db_silver.sat_domicilio"
        source_df     -- DataFrame con todos los campos del satellite
        pk_col        -- columna PK del satellite (e.g. "sat_domicilio_hk")

PRECONDITIONS:
  - sat_table_fqn existe como tabla Iceberg
  - source_df tiene exactamente un registro por pk_col

POSTCONDITIONS:
  - Para pk_col nuevo: se inserta la fila completa
  - Para pk_col existente: todos los campos se actualizan con los valores de source_df
  - No hay filas duplicadas por pk_col

BEGIN
  source_df.createOrReplaceTempView("sat_scd1_source")

  spark.sql(f"""
    MERGE INTO {sat_table_fqn} AS target
    USING sat_scd1_source AS source
    ON target.{pk_col} = source.{pk_col}
    WHEN MATCHED THEN
      UPDATE SET *
    WHEN NOT MATCHED THEN
      INSERT *
  """)
END
```

---

## Key Functions with Formal Specifications

### `init_spark_with_iceberg_glue_catalog() → SparkSession`

**Preconditions**:
- Glue Job runtime expone variables de entorno `GLUE_CATALOG_ID` y región AWS
- Iceberg connector (`--datalake-formats iceberg`) configurado en el job CDK

**Postconditions**:
- SparkSession con `spark.sql.extensions = IcebergSparkSessionExtensions`
- Catalog `glue_catalog` configurado con `warehouse` apuntando a S3
- `spark.sql.catalog.glue_catalog.catalog-impl = org.apache.iceberg.aws.glue.GlueCatalog`

### `apply_schema(df, schema) → DataFrame`

**Preconditions**:
- `df` contiene exactamente las columnas definidas en `schema` (post-rename)
- `schema` describe todos los campos como StringType (Bronze) o tipos específicos (Silver)

**Postconditions**:
- Cada columna tiene exactamente el tipo declarado en `schema`
- Valores que no pueden castearse resultan en `null` (no excepción)
- El número de filas del DataFrame no cambia

### `create_iceberg_table(spark, db, table, schema, location, partition_by)`

**Preconditions**:
- `db` existe en Glue Data Catalog
- `location` es un prefijo S3 accesible por el IAM Role del job
- `partition_by` es una lista de columnas presentes en `schema`

**Postconditions**:
- `db.table` existe en Glue Data Catalog como tabla Iceberg
- Metadatos Iceberg (`metadata/`) creados en `location`
- La tabla está vacía (cero filas)

**Loop Invariants**: N/A (función sin loops)

---

## Example Usage

### CDK Deploy

```bash
# Desde la raíz del proyecto
cd cdk
pip install -r requirements.txt
cdk bootstrap aws://ACCOUNT_ID/REGION
cdk deploy --require-approval never
```

### Ejecutar Bronze Job (consola Glue o CLI)

```bash
aws glue start-job-run \
  --job-name "ruc-lakehouse-bronze-job" \
  --arguments '{
    "--s3_input_path":  "s3://ruc-lakehouse-bucket/raw/padron_reducido_ruc.txt",
    "--s3_output_path": "s3://ruc-lakehouse-bucket/bronze/",
    "--database_name":  "db_bronze",
    "--table_name":     "contribuyente_raw",
    "--load_date":      "2025-01-15"
  }'
```

### Ejecutar Silver Job

```bash
aws glue start-job-run \
  --job-name "ruc-lakehouse-silver-job" \
  --arguments '{
    "--s3_bronze_path": "s3://ruc-lakehouse-bucket/bronze/",
    "--s3_silver_path": "s3://ruc-lakehouse-bucket/silver/",
    "--bronze_db":      "db_bronze",
    "--silver_db":      "db_silver",
    "--load_date":      "2025-01-15"
  }'
```

### Consultar resultados en Athena

```sql
-- Ver contribuyentes activos con su ubigeo actual
SELECT
    hc.ruc,
    sc.nombre_razon_social,
    sc.estado_contribuyente,
    sc.condicion_domicilio,
    hu.ubigeo,
    sd.tipo_via,
    sd.nombre_via
FROM db_silver.hub_contribuyente hc
JOIN db_silver.sat_contribuyente sc
    ON hc.hub_contribuyente_hk = sc.hub_contribuyente_hk
    AND sc.is_current = true
JOIN db_silver.link_contribuyente_ubigeo lcu
    ON hc.hub_contribuyente_hk = lcu.hub_contribuyente_hk
JOIN db_silver.hub_ubigeo hu
    ON lcu.hub_ubigeo_hk = hu.hub_ubigeo_hk
LEFT JOIN db_silver.sat_domicilio sd
    ON hc.hub_contribuyente_hk = sd.hub_contribuyente_hk
WHERE sc.estado_contribuyente = 'ACTIVO'
LIMIT 100;
```

---

## Correctness Properties

*Una propiedad es una característica o comportamiento que debe cumplirse en todas las ejecuciones válidas del sistema — esencialmente, una afirmación formal sobre lo que el sistema debe hacer. Las propiedades sirven como puente entre las especificaciones legibles por humanos y las garantías de corrección verificables automáticamente.*

### Property 1: Conservación de filas en Bronze

*Para todo* archivo fuente con N filas (excluido encabezado), el número de filas escritas más el número de filas descartadas es igual a N.

**Validates: Requirements 2.6**

---

### Property 2: RUC válido en Bronze

*Para toda* fila escrita en Bronze, el campo `ruc` tiene exactamente 11 caracteres y no contiene espacios.

**Validates: Requirements 2.3, 3.3**

---

### Property 3: Uniformidad de load_date por ejecución

*Para toda* ejecución del Bronze_Job, todas las filas escritas comparten el mismo valor de `load_date`, que es igual al parámetro del job (nunca derivado del contenido del archivo).

**Validates: Requirements 3.1**

---

### Property 4: Preservación de valores dash en Bronze

*Para toda* fila escrita en Bronze cuyos campos de domicilio contienen `"-"` en el archivo fuente, esos campos se almacenan como la cadena `"-"`, nunca como `NULL`.

**Validates: Requirements 3.5**

---

### Property 5: Hub_Contribuyente contiene todos los RUC de Bronze

*Para todo* valor de `ruc` presente en Bronze, existe exactamente un registro en Hub_Contribuyente con ese RUC como Business Key y un `hub_contribuyente_hk` correspondiente.

**Validates: Requirements 5.1, 5.3**

---

### Property 6: Inmutabilidad de los Hubs

*Para todo* registro en Hub_Contribuyente o Hub_Ubigeo, los campos `load_date` y `record_source` no cambian después de la primera inserción, independientemente de cuántas ejecuciones adicionales ocurran.

**Validates: Requirements 5.2, 6.2**

---

### Property 7: Determinismo del hash key

*Para todo* valor de llave de negocio (ruc, ubigeo), aplicar la función de hash key dos veces produce el mismo resultado hexadecimal de 32 caracteres en minúsculas.

**Validates: Requirements 4.5**

---

### Property 8: Una sola fila activa por contribuyente en Sat_Contribuyente (SCD2)

*Para todo* valor de `hub_contribuyente_hk` en Sat_Contribuyente, existe exactamente una fila con `is_current = True`.

**Validates: Requirements 7.1, 7.2, 7.3, 7.4**

---

### Property 9: Consistencia de fechas en Sat_Contribuyente (SCD2)

*Para toda* fila en Sat_Contribuyente con `is_current = False`, el campo `row_end_date` no es `NULL`. *Para toda* fila con `is_current = True`, el campo `row_end_date` es `NULL`.

**Validates: Requirements 7.1, 7.2**

---

### Property 10: Intervalos de vigencia contiguos y sin solapamiento en Sat_Contribuyente

*Para todo* conjunto de filas del mismo `hub_contribuyente_hk` en Sat_Contribuyente, ordenadas por `row_effective_date`, los intervalos `[row_effective_date, row_end_date)` son contiguos y no se solapan.

**Validates: Requirements 7.1, 7.2, 7.3**

---

### Property 11: Unicidad en Sat_Domicilio

*Para todo* valor de `hub_contribuyente_hk`, existe como máximo un registro en Sat_Domicilio.

**Validates: Requirements 8.3**

---

### Property 12: Sat_Domicilio refleja el último load_date

*Para todo* contribuyente presente en el último batch procesado, los valores de domicilio en Sat_Domicilio coinciden con los valores del batch más reciente.

**Validates: Requirements 8.1, 8.2**

---

### Property 13: Integridad referencial del Link hacia Hub_Contribuyente

*Para todo* registro en Link_Contribuyente_Ubigeo, el `hub_contribuyente_hk` existe como clave primaria en Hub_Contribuyente.

**Validates: Requirements 9.4**

---

### Property 14: Integridad referencial del Link hacia Hub_Ubigeo

*Para todo* registro en Link_Contribuyente_Ubigeo, el `hub_ubigeo_hk` existe como clave primaria en Hub_Ubigeo.

**Validates: Requirements 9.5**

---

### Property 15: Unicidad en Link_Contribuyente_Ubigeo (SCD1)

*Para todo* valor de `hub_contribuyente_hk`, existe como máximo un registro en Link_Contribuyente_Ubigeo.

**Validates: Requirements 9.3**

---

## Error Handling

### Error Scenario 1: Filas con RUC nulo o vacío

**Condición**: El archivo fuente contiene filas donde la columna `ruc` es vacía, `NULL`, o tiene longitud distinta a 11.
**Respuesta**: Las filas se filtran antes de cualquier transformación. Se registra `discarded_count` en el log del job.
**Recuperación**: El job continúa y termina con `SUCCEEDED`. Las filas descartadas no bloquean la carga.

### Error Scenario 2: Archivo con encoding inesperado

**Condición**: El archivo no puede leerse con UTF-8 (algunos registros del Padrón SUNAT están en Latin-1).
**Respuesta**: Se intenta lectura con `encoding=UTF-8` primero; si falla en lectura de Spark (columnas corruptas `_corrupt_record`), el job debe reintentarse con `encoding=latin1` como parámetro alternativo.
**Recuperación**: Parámetro de job `--encoding` con valor `"UTF-8"` por defecto, sobreescribible a `"latin1"`.

### Error Scenario 3: Tabla Silver no existe en primera ejecución

**Condición**: El Silver Job se ejecuta por primera vez y las tablas Iceberg no existen.
**Respuesta**: El job detecta la ausencia con `spark.catalog.tableExists()` y ejecuta `CREATE TABLE IF NOT EXISTS` con el schema definido antes del MERGE.
**Recuperación**: El job crea las tablas y procede normalmente. Segunda ejecución ya encuentra las tablas.

### Error Scenario 4: MERGE sobre tabla Iceberg vacía (primer run)

**Condición**: MERGE contra tabla vacía puede comportarse de forma diferente en algunos conectores.
**Respuesta**: El MERGE con `WHEN NOT MATCHED THEN INSERT` funciona correctamente sobre tablas Iceberg vacías en Glue Spark (Iceberg 1.x).
**Recuperación**: No requiere manejo especial; el primer MERGE equivale a un INSERT masivo.

---

## Testing Strategy

### Unit Testing Approach

Dado que el scope de esta prueba no incluye tests, se documenta la estrategia para referencia:
- Probar `compute_hash_key` con valores conocidos (mismo input → mismo MD5)
- Probar `apply_schema` con DataFrames sintéticos: columnas con valores mixtos, nulls, strings con espacios
- Probar lógica de filtrado de RUC inválidos con ejemplos tabulados

### Property-Based Testing Approach

**Property Test Library**: `hypothesis` (Python)

Propiedades a verificar:
- `∀ ruc válido: len(compute_hash_key(ruc)) = 32`
- `∀ ruc válido: compute_hash_key(ruc) = compute_hash_key(ruc)` (determinismo)
- `∀ DataFrame Bronze → MERGE Hub: count(hub) ≤ count(distinct(ruc) in bronze)`
- `∀ estado post-SCD2: count(is_current=True per hub_hk) = 1`

### Integration Testing Approach

Ejecutar Bronze Job y Silver Job sobre un subconjunto de 1 000 filas sintéticas con:
- RUCs duplicados (verificar que Hub no duplica)
- Cambios de estado entre cargas (verificar SCD2 abre/cierra filas)
- RUCs con ubigeos distintos en dos cargas (verificar SCD1 en Link)

---

## Performance Considerations

- **Volumen**: 300k–800k filas caben en memoria de 2 workers G.1X (7.5 GB RAM c/u); no requiere particionado agresivo
- **Particionado Bronze**: por `load_date` — evita full-scan en Silver Job al leer solo la partición del día
- **MERGE Iceberg**: el MERGE en Iceberg 1.x genera nuevos archivos Parquet; para este volumen no se requiere compactación manual
- **Hashes MD5**: calcular todos los hashes en un solo `.withColumn()` encadenado evita múltiples passes sobre el DataFrame
- **Tipo de Worker**: G.1X (4 vCPU, 16 GB) con 2 workers es suficiente; G.2X solo si el MERGE Silver agota memoria

---

## Security Considerations

- **IAM Role mínimo**: el role de Glue tiene permisos `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket` solo sobre el bucket del proyecto; no `s3:*` global
- **Bucket policy**: bloquear acceso público (`BlockPublicAccess = True`)
- **Glue Catalog encryption**: habilitar `--enable-glue-catalog-encryption` en los jobs para cifrar metadata en tránsito
- **Athena results**: el Workgroup almacena resultados en un prefijo dedicado `athena-results/` del mismo bucket
- **Sin datos PII en logs**: los logs de Glue Cloud Watch no deben incluir valores de RUC o nombres (usar solo conteos)

---

## Dependencies

| Dependencia | Versión | Uso |
|---|---|---|
| `aws-cdk-lib` | `>=2.100.0` | CDK constructs (S3, Glue, IAM, Athena) |
| `constructs` | `>=10.0.0` | Base class CDK |
| `boto3` | `>=1.28.0` | AWS SDK Python (scripts auxiliares) |
| Apache Iceberg | `1.4.x` (incluido en Glue 4.0) | Formato de tabla |
| Apache Spark | `3.3.x` (Glue 4.0 runtime) | Motor de cómputo |
| Glue Runtime | `4.0` | Soporte nativo Iceberg + Python 3.10 |
| `pyspark` | `3.3.x` (Glue runtime) | SparkSession, DataFrame API |

**Glue Job Configuration CDK**:
```python
glue.Job(self, "BronzeJob",
    executable=glue.JobExecutable.python_spark(
        glue_version=glue.GlueVersion.V4_0,
        python_version=glue.PythonVersion.THREE,
        script=glue.Code.from_asset("../glue_jobs/bronze_job.py"),
    ),
    default_arguments={
        "--datalake-formats": "iceberg",
        "--conf": (
            "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
            " --conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog"
            " --conf spark.sql.catalog.glue_catalog.warehouse=s3://<bucket>/"
            " --conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog"
            " --conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO"
        ),
        "--enable-glue-catalog-encryption": "true",
    },
    worker_type=glue.WorkerType.G_1_X,
    worker_count=2,
)
```
