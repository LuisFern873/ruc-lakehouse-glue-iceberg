# Requirements Document

## Introduction

Este documento formaliza los requisitos derivados del diseño técnico del lakehouse de dos capas (Bronze → Silver) para la ingesta del Padrón Reducido del RUC de SUNAT sobre AWS.

El sistema ingesta un archivo pipe-delimited de entre 300 000 y 800 000 registros con 15 columnas, lo almacena como tabla Apache Iceberg en la capa Bronze, y lo transforma en un modelo Data Vault 2.0 (Hub / Satellite / Link) en la capa Silver mediante operaciones MERGE/upsert reales sobre Iceberg. Toda la infraestructura se provisiona con AWS CDK (Python) y los Glue Jobs Spark se ejecutan manualmente desde la consola de AWS.

---

## Glossary

- **Bronze_Job**: AWS Glue Spark Job responsable de leer el archivo fuente y escribir la tabla Iceberg de capa Bronze.
- **Silver_Job**: AWS Glue Spark Job responsable de leer la capa Bronze y escribir las tablas Data Vault 2.0 de capa Silver.
- **Bronze_Table**: Tabla Iceberg `db_bronze.contribuyente_raw` que almacena la ingesta cruda del archivo fuente.
- **Hub_Contribuyente**: Tabla Iceberg `db_silver.hub_contribuyente` que contiene la llave de negocio (RUC) de cada contribuyente.
- **Hub_Ubigeo**: Tabla Iceberg `db_silver.hub_ubigeo` que contiene la llave de negocio (código de ubigeo) de cada ubicación.
- **Sat_Contribuyente**: Tabla Iceberg `db_silver.sat_contribuyente` con atributos descriptivos del contribuyente (SCD2 — historia completa).
- **Sat_Domicilio**: Tabla Iceberg `db_silver.sat_domicilio` con los campos del domicilio fiscal del contribuyente (SCD1 — valor actual).
- **Link_Contribuyente_Ubigeo**: Tabla Iceberg `db_silver.link_contribuyente_ubigeo` que relaciona contribuyente con ubigeo (SCD1).
- **Hash_Key (HK)**: Valor hexadecimal de 32 caracteres resultante de aplicar MD5 a la llave de negocio normalizada (upper + trim).
- **hash_diff**: MD5 de la concatenación de atributos descriptivos de un Satellite; se usa para detectar cambios sin comparar campo a campo.
- **is_current**: Indicador booleano en Sat_Contribuyente que identifica la fila activa (SCD2) del contribuyente.
- **SCD1**: Slowly Changing Dimension tipo 1 — solo se conserva el valor más reciente (upsert sin historial).
- **SCD2**: Slowly Changing Dimension tipo 2 — se conserva historial completo mediante fechas de vigencia y cierre de filas.
- **load_date**: Fecha de carga en formato YYYY-MM-DD inyectada como parámetro del job; identifica el batch de ejecución.
- **LakehouseStack**: AWS CDK Stack que provisiona todos los recursos de infraestructura del lakehouse.
- **Glue_Catalog**: AWS Glue Data Catalog usado como metastore de tablas Iceberg.
- **Athena_Workgroup**: AWS Athena Workgroup `ruc-lakehouse` configurado para consultar las tablas Iceberg.
- **record_source**: Cadena literal `"SUNAT_PADRON_RUC"` que identifica el origen de cada fila en las tablas Silver.

---

## Requirements

### Requirement 1: Infraestructura como Código

**User Story:** Como operador del sistema, quiero provisionar toda la infraestructura AWS con un único comando, para que el entorno sea reproducible y no dependa de configuración manual.

#### Acceptance Criteria

1. THE LakehouseStack SHALL crear un bucket S3 con versionado habilitado y los cinco prefijos lógicos `raw/`, `bronze/`, `silver/`, `scripts/` y `athena-results/` representados como objetos marcadores de S3 key.
2. THE LakehouseStack SHALL crear dos bases de datos en Glue_Catalog: `db_bronze` y `db_silver`.
3. THE LakehouseStack SHALL crear un IAM Role con las acciones S3 mínimas necesarias (`s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket`) restringidas al ARN del bucket del lakehouse, más `glue:*` y `lakeformation:GetDataAccess`.
4. THE LakehouseStack SHALL crear Bronze_Job y Silver_Job como Glue Spark Jobs con `--datalake-formats iceberg`, `spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions` y `spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog` configurados como argumentos del job.
5. THE LakehouseStack SHALL crear Athena_Workgroup con el path de resultados apuntando al prefijo `athena-results/` del bucket S3.
6. WHEN se ejecuta `cdk deploy`, THE LakehouseStack SHALL completar el despliegue con código de salida 0 y sin solicitar confirmaciones manuales adicionales, dejando todos los recursos del criterio 1–5 accesibles en la cuenta AWS.

---

### Requirement 2: Ingesta Bronze — Lectura y Validación del Archivo Fuente

**User Story:** Como ingeniero de datos, quiero que el Bronze_Job lea el archivo fuente y filtre filas con RUC inválido, para que la capa Bronze contenga únicamente registros procesables y se conozca el volumen descartado.

#### Acceptance Criteria

1. WHEN Bronze_Job recibe el parámetro `--s3_input_path`, THE Bronze_Job SHALL leer el archivo como CSV pipe-delimited (`|`) con encabezado en la primera fila, sin inferir el esquema automáticamente.
2. WHEN Bronze_Job lee el archivo fuente, THE Bronze_Job SHALL renombrar las 15 columnas originales al esquema snake_case normalizado: `ruc`, `nombre_razon_social`, `estado_contribuyente`, `condicion_domicilio`, `ubigeo`, `tipo_via`, `nombre_via`, `codigo_zona`, `tipo_zona`, `numero`, `interior`, `lote`, `departamento`, `manzana`, `kilometro`.
3. WHEN Bronze_Job procesa las filas, THE Bronze_Job SHALL descartar toda fila cuyo campo `ruc` sea nulo, vacío o tenga una longitud distinta a 11 caracteres tras aplicar `trim()`.
4. WHEN Bronze_Job descarta filas inválidas, THE Bronze_Job SHALL registrar en el log del job el conteo `discarded_count` de filas descartadas con el formato `"discarded_count=<N>"`.
5. IF el parámetro `--encoding` del job tiene el valor `latin1`, THEN THE Bronze_Job SHALL leer el archivo fuente con ese encoding en lugar del encoding UTF-8 por defecto.
6. WHEN Bronze_Job finaliza, THE Bronze_Job SHALL registrar en el log `rows_written=<N>` y `rows_discarded=<M>` tal que `N + M` sea igual al número total de filas del archivo excluyendo el encabezado.

---

### Requirement 3: Ingesta Bronze — Escritura de la Tabla Iceberg

**User Story:** Como ingeniero de datos, quiero que el Bronze_Job escriba una tabla Iceberg append-only particionada por fecha de carga, para que los datos crudos queden disponibles en el catálogo y consultables desde Athena.

#### Acceptance Criteria

1. WHEN Bronze_Job escribe filas válidas, THE Bronze_Job SHALL añadir la columna `load_date` con el valor exacto del parámetro `--load_date` del job en formato `YYYY-MM-DD`, sin derivarlo del contenido del archivo.
2. WHEN Bronze_Job escribe filas válidas, THE Bronze_Job SHALL añadir la columna `load_timestamp` con el timestamp UTC del momento de ejecución del job (`current_timestamp()`).
3. WHEN Bronze_Job escribe la tabla, THE Bronze_Job SHALL usar el modo `append` (no `overwrite`) sobre la tabla Iceberg `db_bronze.contribuyente_raw`, particionada por `load_date`, de forma que ejecuciones anteriores no sean eliminadas.
4. IF la tabla `db_bronze.contribuyente_raw` no existe al inicio de la ejecución, THEN THE Bronze_Job SHALL crearla como tabla Iceberg con las 17 columnas del schema definido (15 campos fuente + `load_date` + `load_timestamp`) y particionado por `load_date` antes de escribir datos.
5. THE Bronze_Job SHALL preservar los valores `"-"` del archivo fuente como la cadena `"-"` en todas las columnas de Bronze, sin convertirlos a `NULL` ni a ningún otro valor centinela.
6. WHEN la Bronze_Table es escrita exitosamente, THE Glue_Catalog SHALL registrar o actualizar la tabla `db_bronze.contribuyente_raw` de modo que una consulta `SELECT COUNT(*) FROM db_bronze.contribuyente_raw` en Athena_Workgroup retorne un resultado sin error.

---

### Requirement 4: Cálculo de Hash Keys

**User Story:** Como ingeniero de datos, quiero que todas las llaves de negocio en Silver se calculen con un algoritmo MD5 determinista y normalizado, para que los hashes sean consistentes entre ejecuciones y entre tablas.

#### Acceptance Criteria

1. WHEN Silver_Job calcula el hash key de un contribuyente, THE Silver_Job SHALL calcular `hub_contribuyente_hk = MD5(upper(trim(ruc)))` codificado como hexadecimal de 32 caracteres en minúsculas.
2. WHEN Silver_Job calcula el hash key de un ubigeo, THE Silver_Job SHALL calcular `hub_ubigeo_hk = MD5(upper(trim(ubigeo)))` codificado como hexadecimal de 32 caracteres en minúsculas.
3. WHEN Silver_Job calcula el hash key del link, THE Silver_Job SHALL calcular `link_hk = MD5(hub_contribuyente_hk || hub_ubigeo_hk)` (concatenación directa de los dos HKs ya calculados, sin separador adicional).
4. WHEN Silver_Job calcula el `hash_diff` de Sat_Contribuyente, THE Silver_Job SHALL calcular `hash_diff = MD5(upper(trim(nombre_razon_social)) || '|' || upper(trim(estado_contribuyente)) || '|' || upper(trim(condicion_domicilio)))` usando `'|'` como separador para evitar colisiones por concatenación de campos adyacentes.
5. IF algún campo de entrada para el cálculo de `hash_diff` es `NULL`, THEN THE Silver_Job SHALL sustituirlo por la cadena vacía `''` antes de la normalización y el hash, garantizando que el resultado sea siempre un hexadecimal de 32 caracteres.
6. THE Silver_Job SHALL producir el mismo valor de hash key para valores de llave de negocio que resulten idénticos tras aplicar `upper(trim(...))` y la sustitución de NULL por `''`, en cualquier ejecución (determinismo).

---

### Requirement 5: Silver — Hub_Contribuyente (Insert-Only)

**User Story:** Como analista de datos, quiero que Hub_Contribuyente registre cada RUC único exactamente una vez de forma inmutable, para que sirva como ancla estable de identidad del contribuyente en el modelo Data Vault.

#### Acceptance Criteria

1. WHEN Silver_Job procesa la capa Bronze, THE Silver_Job SHALL ejecutar un MERGE sobre Hub_Contribuyente que inserte únicamente las filas cuyo `hub_contribuyente_hk` no existe aún en la tabla, con los campos `hub_contribuyente_hk`, `ruc`, `load_date` y `record_source`.
2. THE Silver_Job SHALL NOT emitir ninguna cláusula `WHEN MATCHED THEN UPDATE` ni `WHEN MATCHED THEN DELETE` en el MERGE de Hub_Contribuyente (los Hubs son inmutables).
3. IF el `hub_contribuyente_hk` de una fila de Bronze ya existe en Hub_Contribuyente, THEN THE Silver_Job SHALL omitir esa fila del MERGE sin lanzar excepción ni registrar error.
4. THE Hub_Contribuyente SHALL contener el campo `record_source` con el valor literal `"SUNAT_PADRON_RUC"` en todas sus filas, incluyendo las insertadas en la ejecución actual.
5. IF la tabla Hub_Contribuyente no existe al inicio de la ejecución, THEN THE Silver_Job SHALL crearla como tabla Iceberg con las columnas `hub_contribuyente_hk STRING NOT NULL`, `ruc STRING NOT NULL`, `load_date STRING NOT NULL`, `record_source STRING NOT NULL` antes de ejecutar el MERGE.
6. IF una fila de Bronze tiene `ruc` nulo o vacío tras el filtrado del Bronze_Job, THEN THE Silver_Job SHALL excluirla del cálculo de hash key y del MERGE de Hub_Contribuyente sin lanzar excepción.

---

### Requirement 6: Silver — Hub_Ubigeo (Insert-Only)

**User Story:** Como analista de datos, quiero que Hub_Ubigeo registre cada código de ubigeo único exactamente una vez, para que los códigos de ubicación INEI sean reutilizables como entidad independiente en el modelo Data Vault.

#### Acceptance Criteria

1. WHEN Silver_Job procesa la capa Bronze, THE Silver_Job SHALL ejecutar un MERGE sobre Hub_Ubigeo que inserte únicamente las filas cuyo `hub_ubigeo_hk` no existe aún en la tabla, con los campos `hub_ubigeo_hk`, `ubigeo`, `load_date` y `record_source`.
2. THE Silver_Job SHALL NOT emitir ninguna cláusula `WHEN MATCHED THEN UPDATE` ni `WHEN MATCHED THEN DELETE` en el MERGE de Hub_Ubigeo (los Hubs son inmutables).
3. IF el `hub_ubigeo_hk` de una fila de Bronze ya existe en Hub_Ubigeo, THEN THE Silver_Job SHALL omitir esa fila del MERGE sin lanzar excepción.
4. THE Hub_Ubigeo SHALL contener el campo `record_source` con el valor literal `"SUNAT_PADRON_RUC"` en todas sus filas.
5. IF la tabla Hub_Ubigeo no existe al inicio de la ejecución, THEN THE Silver_Job SHALL crearla como tabla Iceberg con las columnas `hub_ubigeo_hk STRING NOT NULL`, `ubigeo STRING NOT NULL`, `load_date STRING NOT NULL`, `record_source STRING NOT NULL` antes de ejecutar el MERGE.
6. IF una fila de Bronze tiene el campo `ubigeo` nulo, vacío o igual a `"-"`, THEN THE Silver_Job SHALL excluir esa fila del MERGE de Hub_Ubigeo sin lanzar excepción y registrar el conteo de ubigeos excluidos en el log.

---

### Requirement 7: Silver — Sat_Contribuyente (SCD2)

**User Story:** Como analista de datos, quiero que Sat_Contribuyente conserve el historial completo de cambios en nombre, estado y condición de domicilio del contribuyente, para que sea posible analizar la evolución temporal del padrón.

#### Acceptance Criteria

1. WHEN Silver_Job ejecuta el MERGE sobre Sat_Contribuyente y el `hash_diff` de la fila entrante difiere del `hash_diff` de la fila con `is_current = True` para el mismo `hub_contribuyente_hk`, THE Silver_Job SHALL actualizar esa fila activa estableciendo `is_current = False` y `row_end_date = load_date` (donde `load_date` es el parámetro de ejecución del Silver_Job en formato `YYYY-MM-DD`).
2. WHEN Silver_Job cierra una fila activa en Sat_Contribuyente (criterio 1 satisfecho), THE Silver_Job SHALL insertar una nueva fila con `is_current = True`, `row_effective_date = load_date`, `row_end_date = NULL` y los valores de atributos (`nombre_razon_social`, `estado_contribuyente`, `condicion_domicilio`, `hash_diff`) de la fila entrante.
3. WHEN Silver_Job encuentra un `hub_contribuyente_hk` sin ningún registro previo en Sat_Contribuyente, THE Silver_Job SHALL insertar una fila nueva con `is_current = True`, `row_effective_date = load_date` y `row_end_date = NULL`.
4. WHEN el `hash_diff` de la fila entrante es igual al de la fila con `is_current = True` para ese `hub_contribuyente_hk`, THE Silver_Job SHALL NOT modificar ninguna fila existente de Sat_Contribuyente para ese contribuyente.
5. IF la tabla Sat_Contribuyente no existe al inicio de la ejecución, THEN THE Silver_Job SHALL crearla como tabla Iceberg con las columnas `sat_contribuyente_hk STRING NOT NULL`, `hub_contribuyente_hk STRING NOT NULL`, `nombre_razon_social STRING`, `estado_contribuyente STRING`, `condicion_domicilio STRING`, `hash_diff STRING NOT NULL`, `row_effective_date STRING NOT NULL`, `row_end_date STRING`, `is_current BOOLEAN NOT NULL`, `load_date STRING NOT NULL`, `record_source STRING NOT NULL` antes de ejecutar el MERGE.
6. IF una fila entrante tiene `hub_contribuyente_hk` nulo o vacío, THEN THE Silver_Job SHALL excluirla del MERGE de Sat_Contribuyente sin lanzar excepción.

---

### Requirement 8: Silver — Sat_Domicilio (SCD1)

**User Story:** Como analista de datos, quiero que Sat_Domicilio almacene el domicilio fiscal actual de cada contribuyente con upsert real, para que siempre refleje la dirección vigente sin conservar historial de domicilios anteriores.

#### Acceptance Criteria

1. WHEN Silver_Job ejecuta el MERGE sobre Sat_Domicilio y el `hub_contribuyente_hk` ya existe como clave de la fila, THE Silver_Job SHALL actualizar los campos `tipo_via`, `nombre_via`, `codigo_zona`, `tipo_zona`, `numero`, `interior`, `lote`, `departamento_dir`, `manzana`, `kilometro` y `load_date` con los valores del batch actual, preservando `hub_contribuyente_hk` y `sat_domicilio_hk` sin modificación.
2. WHEN Silver_Job ejecuta el MERGE sobre Sat_Domicilio y el `hub_contribuyente_hk` no existe en la tabla, THE Silver_Job SHALL insertar la fila completa con todos los campos: `sat_domicilio_hk`, `hub_contribuyente_hk`, `tipo_via`, `nombre_via`, `codigo_zona`, `tipo_zona`, `numero`, `interior`, `lote`, `departamento_dir`, `manzana`, `kilometro`, `load_date` y `record_source`.
3. THE Sat_Domicilio SHALL NOT contener más de una fila por `hub_contribuyente_hk` en ningún momento; el MERGE debe usar `hub_contribuyente_hk` como clave de coincidencia para garantizar esta unicidad.
4. IF la tabla Sat_Domicilio no existe al inicio de la ejecución, THEN THE Silver_Job SHALL crearla como tabla Iceberg con las columnas `sat_domicilio_hk STRING NOT NULL`, `hub_contribuyente_hk STRING NOT NULL`, `tipo_via STRING`, `nombre_via STRING`, `codigo_zona STRING`, `tipo_zona STRING`, `numero STRING`, `interior STRING`, `lote STRING`, `departamento_dir STRING`, `manzana STRING`, `kilometro STRING`, `load_date STRING NOT NULL`, `record_source STRING NOT NULL` antes de ejecutar el MERGE.

---

### Requirement 9: Silver — Link_Contribuyente_Ubigeo (SCD1)

**User Story:** Como analista de datos, quiero que Link_Contribuyente_Ubigeo registre la relación actual entre contribuyente y ubigeo con upsert real, para que el ubigeo vigente del contribuyente siempre esté disponible para cruce con tablas de geografía.

#### Acceptance Criteria

1. WHEN Silver_Job ejecuta el MERGE sobre Link_Contribuyente_Ubigeo y el `hub_contribuyente_hk` ya existe en el Link, THE Silver_Job SHALL actualizar `hub_ubigeo_hk`, `link_hk` y `load_date` con los valores del batch actual.
2. WHEN Silver_Job ejecuta el MERGE sobre Link_Contribuyente_Ubigeo y el `hub_contribuyente_hk` no existe en el Link, THE Silver_Job SHALL insertar la fila completa con los campos `link_hk`, `hub_contribuyente_hk`, `hub_ubigeo_hk`, `load_date` y `record_source`.
3. THE Link_Contribuyente_Ubigeo SHALL NOT contener más de una fila por `hub_contribuyente_hk`; el MERGE debe usar `hub_contribuyente_hk` como clave de coincidencia.
4. IF una fila entrante tiene `hub_contribuyente_hk` que no existe en Hub_Contribuyente, THEN THE Silver_Job SHALL registrar una advertencia en el log con el conteo de filas afectadas y excluirlas del MERGE del Link sin abortar el job.
5. IF una fila entrante tiene `hub_ubigeo_hk` que no existe en Hub_Ubigeo, THEN THE Silver_Job SHALL registrar una advertencia en el log con el conteo de filas afectadas y excluirlas del MERGE del Link sin abortar el job.
6. IF la tabla Link_Contribuyente_Ubigeo no existe al inicio de la ejecución, THEN THE Silver_Job SHALL crearla como tabla Iceberg con las columnas `link_hk STRING NOT NULL`, `hub_contribuyente_hk STRING NOT NULL`, `hub_ubigeo_hk STRING NOT NULL`, `load_date STRING NOT NULL`, `record_source STRING NOT NULL` antes de ejecutar el MERGE.
7. IF una fila de Bronze tiene `hub_contribuyente_hk` o `hub_ubigeo_hk` nulo o vacío, THEN THE Silver_Job SHALL excluirla del MERGE del Link sin lanzar excepción.

---

### Requirement 10: Consultabilidad desde Athena

**User Story:** Como analista de datos, quiero consultar todas las tablas Bronze y Silver desde Athena sin configuración adicional, para poder validar los datos y construir análisis sobre el padrón.

#### Acceptance Criteria

1. WHEN Bronze_Job finaliza exitosamente, THE Glue_Catalog SHALL exponer la tabla `db_bronze.contribuyente_raw` de modo que una consulta `SELECT COUNT(*) FROM db_bronze.contribuyente_raw` en Athena_Workgroup complete sin error y retorne el número de filas escritas.
2. WHEN Silver_Job finaliza exitosamente, THE Glue_Catalog SHALL exponer las tablas `db_silver.hub_contribuyente`, `db_silver.hub_ubigeo`, `db_silver.sat_contribuyente`, `db_silver.sat_domicilio` y `db_silver.link_contribuyente_ubigeo` de modo que consultas `SELECT COUNT(*)` sobre cada una completen sin error en Athena_Workgroup.
3. WHEN un analista ejecuta una consulta SQL en Athena_Workgroup cuyo estado final es `SUCCEEDED`, THE Athena_Workgroup SHALL haber almacenado los archivos de resultado en el bucket S3 designado como destino del workgroup, y esos archivos SHALL ser legibles.
4. IF el bucket S3 de resultados de Athena_Workgroup no es accesible al momento de ejecutar una consulta, THEN THE Athena_Workgroup SHALL rechazar la consulta con un error y no modificar los datos de las tablas consultadas.

---

### Requirement 11: Manejo de Errores y Resiliencia Mínima

**User Story:** Como operador del sistema, quiero que los Glue Jobs finalicen con estado `SUCCEEDED` incluso cuando existan filas inválidas o condiciones de primera ejecución, para que un subconjunto de datos problemáticos no bloquee la carga completa.

#### Acceptance Criteria

1. WHEN Bronze_Job encuentra filas con `ruc` nulo, vacío o de longitud distinta a 11 tras aplicar `trim()`, THE Bronze_Job SHALL descartar esas filas, continuar la ejecución sin lanzar excepción y registrar el conteo de filas descartadas en el log con el formato `"discarded_count=<N>"`.
2. WHEN Silver_Job se ejecuta y detecta que alguna de las tablas Silver del conjunto definido (`hub_contribuyente`, `hub_ubigeo`, `sat_contribuyente`, `sat_domicilio`, `link_contribuyente_ubigeo`) no existe, THE Silver_Job SHALL crear únicamente las tablas ausentes sin modificar las que ya existan, antes de ejecutar los MERGEs.
3. WHEN Silver_Job ejecuta un MERGE sobre una tabla Iceberg que existe pero está vacía (primer run o tabla recién creada), THE Silver_Job SHALL insertar todas las filas del batch sin error, tratando el MERGE como un INSERT masivo.
4. IF Bronze_Job recibe el parámetro `--encoding` con el valor `latin1`, THEN THE Bronze_Job SHALL usar Latin-1 como encoding de lectura del archivo fuente en lugar del UTF-8 por defecto.
5. IF Bronze_Job recibe el parámetro `--encoding` con un valor distinto a `utf-8` y `latin1`, THEN THE Bronze_Job SHALL registrar un error en el log indicando el valor inválido y terminar con estado `FAILED`.
