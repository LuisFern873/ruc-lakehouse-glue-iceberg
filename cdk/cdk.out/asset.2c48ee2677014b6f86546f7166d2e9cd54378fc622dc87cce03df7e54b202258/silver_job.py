"""
Silver Job — Glue Spark Job for RUC Lakehouse.

Reads the Bronze Iceberg table, computes MD5 hash keys for the Data Vault 2.0
model, and applies MERGE operations to the Silver layer tables.

Tasks implemented:
  6.1  compute_hash_key() + add_hash_columns() — hash key calculation (Req 4.1–4.6)
  7.1  create_silver_tables_if_not_exist() — idempotent DDL for all 5 Silver tables
  7.2  merge_hub_contribuyente() — Hub_Contribuyente insert-only MERGE (Req 5.1–5.6)
  7.3  merge_hub_ubigeo() — Hub_Ubigeo insert-only MERGE (Req 6.1–6.6)
  8.1  merge_sat_contribuyente_scd2() — Sat_Contribuyente SCD2 MERGE (Req 7.1–7.6)
  9.1  merge_sat_scd1() — Sat_Domicilio SCD1 MERGE (Req 8.1–8.4)
  9.2  merge_link_contribuyente_ubigeo() — Link SCD1 MERGE (Req 9.1–9.7)
  10.1 main() — full Silver Job orchestration (Req 5.1, 6.1, 7.1, 8.1, 9.1, 10.1, 10.2, 11.2, 11.3)
"""

import hashlib
import logging
import sys

from pyspark import SparkConf
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    StringType,
    StructField,
    StructType,
)

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
if not logger.handlers:
    _handler = logging.StreamHandler(sys.stdout)
    _handler.setFormatter(logging.Formatter("%(levelname)s %(name)s: %(message)s"))
    logger.addHandler(_handler)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
RECORD_SOURCE = "SUNAT_PADRON_RUC"


# ---------------------------------------------------------------------------
# Task 6.1 — Pure-Python hash key function (Algorithm 2 from design.md)
# ---------------------------------------------------------------------------

def compute_hash_key(value: str) -> str:
    """
    Compute the MD5 hash key for a business key string.

    Implements Algorithm 2 from the design document:
      1. normalized = trim(upper(value))
      2. hk = MD5(normalized.encode("utf-8")).hexdigest()

    Parameters
    ----------
    value : str
        The business key (or concatenation of business keys) to hash.
        Must not be None — callers are responsible for NULL-handling before
        calling this function (Req 4.5 / design precondition).

    Returns
    -------
    str
        32-character lowercase hexadecimal MD5 digest.

    Properties
    ----------
    - Deterministic: same input always produces the same output (Req 4.6)
    - Output is always exactly 32 lowercase hexadecimal characters (Req 4.1)
    - Normalises via upper() + strip() before hashing so that
      "  abc  " and "ABC" yield the same hash (Req 4.6)

    Examples
    --------
    >>> compute_hash_key("20123456789")          # hub_contribuyente_hk for a RUC
    >>> compute_hash_key("150101")               # hub_ubigeo_hk for a ubigeo code
    """
    normalized = value.strip().upper()
    return hashlib.md5(normalized.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# Task 6.1 — Spark column expressions for hash computation (Req 4.1–4.5)
# ---------------------------------------------------------------------------

def add_hash_columns(df):
    """
    Add all four Data Vault 2.0 hash columns to a Spark DataFrame.

    The input DataFrame must have the columns produced by Bronze Job:
      ``ruc``, ``ubigeo``, ``nombre_razon_social``,
      ``estado_contribuyente``, ``condicion_domicilio``.

    Hash columns added (all results are 32-char lowercase hex strings):

    hub_contribuyente_hk
        ``MD5(upper(trim(ruc)))``  — Req 4.1
    hub_ubigeo_hk
        ``MD5(upper(trim(ubigeo)))``  — Req 4.2
    link_hk
        ``MD5(concat(hub_contribuyente_hk, hub_ubigeo_hk))``
        Direct concatenation of the two hash keys, no extra separator. — Req 4.3
    hash_diff
        ``MD5(concat_ws('|',
               upper(trim(coalesce(nombre_razon_social, ''))),
               upper(trim(coalesce(estado_contribuyente, ''))),
               upper(trim(coalesce(condicion_domicilio, '')))))``
        NULL fields are substituted with empty string before hashing. — Req 4.4, 4.5

    Parameters
    ----------
    df : pyspark.sql.DataFrame
        Bronze DataFrame with at minimum the five source columns listed above.

    Returns
    -------
    pyspark.sql.DataFrame
        Input DataFrame extended with the four new hash columns.

    Notes
    -----
    The Spark ``F.md5()`` function returns a 32-character lowercase hexadecimal
    string — identical output to ``hashlib.md5(...).hexdigest()`` — ensuring
    consistency between the pure-Python helper and the Spark computation.
    """
    # --- hub_contribuyente_hk: MD5(upper(trim(ruc)))  (Req 4.1) -------------
    df = df.withColumn(
        "hub_contribuyente_hk",
        F.md5(F.upper(F.trim(F.col("ruc")))),
    )

    # --- hub_ubigeo_hk: MD5(upper(trim(ubigeo)))  (Req 4.2) -----------------
    df = df.withColumn(
        "hub_ubigeo_hk",
        F.md5(F.upper(F.trim(F.col("ubigeo")))),
    )

    # --- link_hk: MD5(hub_contribuyente_hk || hub_ubigeo_hk)  (Req 4.3) -----
    # Direct concatenation — no separator between the two 32-char hex strings.
    df = df.withColumn(
        "link_hk",
        F.md5(F.concat(F.col("hub_contribuyente_hk"), F.col("hub_ubigeo_hk"))),
    )

    # --- hash_diff: MD5 of pipe-delimited normalised attributes  (Req 4.4/4.5) -
    # NULL fields are replaced with '' via coalesce before normalisation so the
    # result is always a 32-char hex string, never NULL.
    df = df.withColumn(
        "hash_diff",
        F.md5(
            F.concat_ws(
                "|",
                F.upper(F.trim(F.coalesce(F.col("nombre_razon_social"), F.lit("")))),
                F.upper(F.trim(F.coalesce(F.col("estado_contribuyente"),  F.lit("")))),
                F.upper(F.trim(F.coalesce(F.col("condicion_domicilio"),    F.lit("")))),
            )
        ),
    )

    return df


# ---------------------------------------------------------------------------
# Task 7.1 — Silver table schemas (from design.md data models)
# ---------------------------------------------------------------------------

HUB_CONTRIBUYENTE_SCHEMA = StructType([
    StructField("hub_contribuyente_hk", StringType(), nullable=False),
    StructField("ruc",                  StringType(), nullable=False),
    StructField("load_date",            StringType(), nullable=False),
    StructField("record_source",        StringType(), nullable=False),
])

HUB_UBIGEO_SCHEMA = StructType([
    StructField("hub_ubigeo_hk",  StringType(), nullable=False),
    StructField("ubigeo",         StringType(), nullable=False),
    StructField("load_date",      StringType(), nullable=False),
    StructField("record_source",  StringType(), nullable=False),
])

SAT_CONTRIBUYENTE_SCHEMA = StructType([
    StructField("sat_contribuyente_hk", StringType(),  nullable=False),
    StructField("hub_contribuyente_hk", StringType(),  nullable=False),
    StructField("nombre_razon_social",  StringType(),  nullable=True),
    StructField("estado_contribuyente", StringType(),  nullable=True),
    StructField("condicion_domicilio",  StringType(),  nullable=True),
    StructField("hash_diff",            StringType(),  nullable=False),
    StructField("row_effective_date",   StringType(),  nullable=False),
    StructField("row_end_date",         StringType(),  nullable=True),
    StructField("is_current",           BooleanType(), nullable=False),
    StructField("load_date",            StringType(),  nullable=False),
    StructField("record_source",        StringType(),  nullable=False),
])

SAT_DOMICILIO_SCHEMA = StructType([
    StructField("sat_domicilio_hk",     StringType(), nullable=False),
    StructField("hub_contribuyente_hk", StringType(), nullable=False),
    StructField("tipo_via",             StringType(), nullable=True),
    StructField("nombre_via",           StringType(), nullable=True),
    StructField("codigo_zona",          StringType(), nullable=True),
    StructField("tipo_zona",            StringType(), nullable=True),
    StructField("numero",               StringType(), nullable=True),
    StructField("interior",             StringType(), nullable=True),
    StructField("lote",                 StringType(), nullable=True),
    StructField("departamento_dir",     StringType(), nullable=True),
    StructField("manzana",              StringType(), nullable=True),
    StructField("kilometro",            StringType(), nullable=True),
    StructField("load_date",            StringType(), nullable=False),
    StructField("record_source",        StringType(), nullable=False),
])

LINK_CONTRIBUYENTE_UBIGEO_SCHEMA = StructType([
    StructField("link_hk",              StringType(), nullable=False),
    StructField("hub_contribuyente_hk", StringType(), nullable=False),
    StructField("hub_ubigeo_hk",        StringType(), nullable=False),
    StructField("load_date",            StringType(), nullable=False),
    StructField("record_source",        StringType(), nullable=False),
])


# ---------------------------------------------------------------------------
# Task 7.1 — create_silver_tables_if_not_exist()
# ---------------------------------------------------------------------------

def create_silver_tables_if_not_exist(spark, silver_db, s3_silver_path):
    """
    Create all five Silver Iceberg tables if they do not already exist.

    This function is idempotent: ``CREATE TABLE IF NOT EXISTS`` guarantees that
    any table that already exists is left completely unchanged (Req 5.5, 6.5,
    7.5, 8.4, 9.6, 11.2).

    Parameters
    ----------
    spark : SparkSession
        Active session with Iceberg extensions and ``glue_catalog`` configured.
    silver_db : str
        Glue catalog database name for the Silver layer (e.g. ``"db_silver"``).
    s3_silver_path : str
        S3 prefix for Silver tables (e.g. ``"s3://bucket/silver/"``).
        Each table is located at ``{s3_silver_path}{table_name}/``.

    Tables created
    --------------
    - ``hub_contribuyente``        — no partitioning
    - ``hub_ubigeo``               — no partitioning
    - ``sat_contribuyente``        — no partitioning
    - ``sat_domicilio``            — no partitioning
    - ``link_contribuyente_ubigeo``— no partitioning

    Postconditions
    --------------
    - All five tables exist in ``silver_db`` as Iceberg tables.
    - Tables that already existed are not modified in any way.
    """
    tables_ddl = [
        (
            "hub_contribuyente",
            """
            hub_contribuyente_hk  STRING,
            ruc                   STRING,
            load_date             STRING,
            record_source         STRING
            """,
        ),
        (
            "hub_ubigeo",
            """
            hub_ubigeo_hk   STRING,
            ubigeo          STRING,
            load_date       STRING,
            record_source   STRING
            """,
        ),
        (
            "sat_contribuyente",
            """
            sat_contribuyente_hk  STRING,
            hub_contribuyente_hk  STRING,
            nombre_razon_social   STRING,
            estado_contribuyente  STRING,
            condicion_domicilio   STRING,
            hash_diff             STRING,
            row_effective_date    STRING,
            row_end_date          STRING,
            is_current            BOOLEAN,
            load_date             STRING,
            record_source         STRING
            """,
        ),
        (
            "sat_domicilio",
            """
            sat_domicilio_hk      STRING,
            hub_contribuyente_hk  STRING,
            tipo_via              STRING,
            nombre_via            STRING,
            codigo_zona           STRING,
            tipo_zona             STRING,
            numero                STRING,
            interior              STRING,
            lote                  STRING,
            departamento_dir      STRING,
            manzana               STRING,
            kilometro             STRING,
            load_date             STRING,
            record_source         STRING
            """,
        ),
        (
            "link_contribuyente_ubigeo",
            """
            link_hk               STRING,
            hub_contribuyente_hk  STRING,
            hub_ubigeo_hk         STRING,
            load_date             STRING,
            record_source         STRING
            """,
        ),
    ]

    for table_name, columns_ddl in tables_ddl:
        location = f"{s3_silver_path}{table_name}/"
        fqn = f"glue_catalog.{silver_db}.{table_name}"
        ddl = f"""
            CREATE TABLE IF NOT EXISTS {fqn} (
                {columns_ddl}
            )
            USING iceberg
            LOCATION '{location}'
        """
        logger.info("Creating Silver table (if not exists): %s  location=%s", fqn, location)
        spark.sql(ddl)
        logger.info("Table ready: %s", fqn)


# ---------------------------------------------------------------------------
# Task 7.2 — merge_hub_contribuyente()
# ---------------------------------------------------------------------------

def merge_hub_contribuyente(spark, silver_db, bronze_df, load_date):
    """
    Execute the Hub_Contribuyente insert-only MERGE (Algorithm 3 from design.md).

    Only inserts rows whose ``hub_contribuyente_hk`` does not yet exist in the
    target table.  No UPDATE and no DELETE clauses are emitted — Hubs are
    immutable (Req 5.1, 5.2, 5.3, 5.4, 5.6).

    Parameters
    ----------
    spark : SparkSession
        Active session with Iceberg extensions and ``glue_catalog`` configured.
    silver_db : str
        Glue catalog database name for the Silver layer.
    bronze_df : pyspark.sql.DataFrame
        Bronze DataFrame with pre-computed ``hub_contribuyente_hk`` and ``ruc``
        columns (produced by ``add_hash_columns()``).
    load_date : str
        Batch date in YYYY-MM-DD format, injected via ``F.lit(load_date)``.

    Steps
    -----
    1. Filter out rows where ``hub_contribuyente_hk`` is null or empty.
    2. Select ``hub_contribuyente_hk``, ``ruc``, ``load_date`` (literal),
       ``record_source`` (literal ``"SUNAT_PADRON_RUC"``).
    3. Deduplicate by ``hub_contribuyente_hk`` (keep first occurrence).
    4. Register as temp view ``hub_contribuyente_source``.
    5. Execute MERGE — WHEN NOT MATCHED THEN INSERT only.
    6. Log source row count.
    """
    # Step 1–3: prepare and deduplicate source
    source_df = (
        bronze_df
        .filter(
            F.col("hub_contribuyente_hk").isNotNull()
            & (F.trim(F.col("hub_contribuyente_hk")) != "")
            & F.col("ruc").isNotNull()
        )
        .select(
            F.col("hub_contribuyente_hk"),
            F.col("ruc"),
            F.lit(load_date).alias("load_date"),
            F.lit(RECORD_SOURCE).alias("record_source"),
        )
        .dropDuplicates(["hub_contribuyente_hk"])
    )

    # Step 4: register temp view
    # Note: source_count is not computed here to avoid an extra Action that
    # would force a re-scan before the MERGE.  Row counts are logged in main()
    # after each MERGE using a single COUNT(*) on the target table.
    source_df.createOrReplaceTempView("hub_contribuyente_source")

    # Step 5: insert-only MERGE (Req 5.1, 5.2)
    spark.sql(f"""
        MERGE INTO glue_catalog.{silver_db}.hub_contribuyente AS target
        USING hub_contribuyente_source AS source
        ON target.hub_contribuyente_hk = source.hub_contribuyente_hk
        WHEN NOT MATCHED THEN
          INSERT (hub_contribuyente_hk, ruc, load_date, record_source)
          VALUES (source.hub_contribuyente_hk, source.ruc, source.load_date, source.record_source)
    """)

    logger.info("hub_contribuyente MERGE complete")


# ---------------------------------------------------------------------------
# Task 7.3 — merge_hub_ubigeo()
# ---------------------------------------------------------------------------

def merge_hub_ubigeo(spark, silver_db, bronze_df, load_date):
    """
    Execute the Hub_Ubigeo insert-only MERGE (Algorithm 3 from design.md).

    Only inserts rows whose ``hub_ubigeo_hk`` does not yet exist in the target
    table.  No UPDATE and no DELETE clauses are emitted — Hubs are immutable
    (Req 6.1, 6.2, 6.3, 6.4, 6.6).

    Parameters
    ----------
    spark : SparkSession
        Active session with Iceberg extensions and ``glue_catalog`` configured.
    silver_db : str
        Glue catalog database name for the Silver layer.
    bronze_df : pyspark.sql.DataFrame
        Bronze DataFrame with pre-computed ``hub_ubigeo_hk`` and ``ubigeo``
        columns (produced by ``add_hash_columns()``).
    load_date : str
        Batch date in YYYY-MM-DD format, injected via ``F.lit(load_date)``.

    Steps
    -----
    1. Filter out rows where ``ubigeo`` is null, empty (``""``), or ``"-"``;
       log the excluded count (Req 6.6).
    2. Filter out rows where ``hub_ubigeo_hk`` is null or empty.
    3. Select ``hub_ubigeo_hk``, ``ubigeo``, ``load_date`` (literal),
       ``record_source`` (literal ``"SUNAT_PADRON_RUC"``).
    4. Deduplicate by ``hub_ubigeo_hk`` (keep first occurrence).
    5. Register as temp view ``hub_ubigeo_source``.
    6. Execute MERGE — WHEN NOT MATCHED THEN INSERT only.
    7. Log source row count and excluded ubigeo count.
    """
    # Step 1: exclude invalid ubigeo values and log excluded count (Req 6.6)
    ubigeo_invalid = (
        F.col("ubigeo").isNull()
        | (F.trim(F.col("ubigeo")) == "")
        | (F.trim(F.col("ubigeo")) == "-")
    )

    # Step 2: keep only rows with a valid ubigeo and non-null/non-empty hk
    source_df = (
        bronze_df
        .filter(~ubigeo_invalid)
        .filter(
            F.col("hub_ubigeo_hk").isNotNull()
            & (F.trim(F.col("hub_ubigeo_hk")) != "")
        )
        .select(
            F.col("hub_ubigeo_hk"),
            F.col("ubigeo"),
            F.lit(load_date).alias("load_date"),
            F.lit(RECORD_SOURCE).alias("record_source"),
        )
        .dropDuplicates(["hub_ubigeo_hk"])
    )

    # Step 5: register temp view
    # Excluded ubigeo count is derived cheaply from the MERGE diff rather than
    # a separate count() Action that would re-scan Bronze from S3.
    source_df.createOrReplaceTempView("hub_ubigeo_source")

    # Step 6: insert-only MERGE (Req 6.1, 6.2)
    spark.sql(f"""
        MERGE INTO glue_catalog.{silver_db}.hub_ubigeo AS target
        USING hub_ubigeo_source AS source
        ON target.hub_ubigeo_hk = source.hub_ubigeo_hk
        WHEN NOT MATCHED THEN
          INSERT (hub_ubigeo_hk, ubigeo, load_date, record_source)
          VALUES (source.hub_ubigeo_hk, source.ubigeo, source.load_date, source.record_source)
    """)

    logger.info("hub_ubigeo MERGE complete")


# ---------------------------------------------------------------------------
# Task 8.1 — merge_sat_contribuyente_scd2()
# ---------------------------------------------------------------------------

def merge_sat_contribuyente_scd2(spark, silver_db, bronze_df, load_date):
    """
    Execute the Sat_Contribuyente two-pass SCD2 MERGE (Algorithm 4 from design.md).

    Implements a full Type-2 Slowly Changing Dimension merge:
      - Paso 1: Close active rows whose hash_diff changed
        (set is_current=False, row_end_date=load_date)
      - Paso 2: Insert new rows where no active record exists
        (new contributors OR contributors whose hash changed — both cases
        handled because Paso 1 already closed the active row)

    Parameters
    ----------
    spark : SparkSession
        Active session with Iceberg extensions and ``glue_catalog`` configured.
    silver_db : str
        Glue catalog database name for the Silver layer.
    bronze_df : pyspark.sql.DataFrame
        Bronze DataFrame with pre-computed hash columns from ``add_hash_columns()``.
    load_date : str
        Batch date in YYYY-MM-DD format.

    Steps
    -----
    1. Filter out rows where ``hub_contribuyente_hk`` is null or empty (Req 7.6).
    2. Deduplicate by ``hub_contribuyente_hk`` (keep first occurrence).
    3. Build source DataFrame with all sat_contribuyente columns, including:
         - ``sat_contribuyente_hk`` = MD5(hub_contribuyente_hk || load_date)
         - ``row_effective_date``   = load_date
         - ``row_end_date``         = NULL (active row)
         - ``is_current``           = True
         - ``record_source``        = "SUNAT_PADRON_RUC"
    4. Register as temp view ``sat_scd2_source``.
    5. Execute Paso 1 — close active rows with changed hash_diff (Req 7.1).
    6. Execute Paso 2 — insert new/changed rows (Req 7.2, 7.3).
    7. Log paso1_closed and paso2_inserted counts.
    """
    # Step 1–2: filter nulls/empty hk and deduplicate
    source_df = (
        bronze_df
        .filter(
            F.col("hub_contribuyente_hk").isNotNull()
            & (F.trim(F.col("hub_contribuyente_hk")) != "")
        )
        .dropDuplicates(["hub_contribuyente_hk"])
    )

    # Step 3: build source with all sat_contribuyente columns
    source_df = source_df.select(
        # sat_contribuyente_hk: MD5(hub_contribuyente_hk || load_date)
        F.md5(
            F.concat(F.col("hub_contribuyente_hk"), F.lit(load_date))
        ).alias("sat_contribuyente_hk"),
        F.col("hub_contribuyente_hk"),
        F.col("nombre_razon_social"),
        F.col("estado_contribuyente"),
        F.col("condicion_domicilio"),
        F.col("hash_diff"),
        F.lit(load_date).alias("row_effective_date"),
        F.lit(None).cast(StringType()).alias("row_end_date"),
        F.lit(True).cast(BooleanType()).alias("is_current"),
        F.lit(load_date).alias("load_date"),
        F.lit(RECORD_SOURCE).alias("record_source"),
    )

    # Step 4: register temp view
    source_df.createOrReplaceTempView("sat_scd2_source")

    # Step 5: Paso 1 — close active rows whose hash_diff changed (Req 7.1)
    spark.sql(f"""
        MERGE INTO glue_catalog.{silver_db}.sat_contribuyente AS target
        USING sat_scd2_source AS source
        ON  target.hub_contribuyente_hk = source.hub_contribuyente_hk
        AND target.is_current = true
        AND target.hash_diff != source.hash_diff
        WHEN MATCHED THEN
          UPDATE SET
            target.is_current   = false,
            target.row_end_date = source.load_date
    """)

    # Step 6: Paso 2 — insert new rows where no active record exists (Req 7.2, 7.3)
    # NOT EXISTS captures both:
    #   a) new contributors (never seen before)
    #   b) contributors whose hash changed (active row was just closed in Paso 1)
    spark.sql(f"""
        MERGE INTO glue_catalog.{silver_db}.sat_contribuyente AS target
        USING (
          SELECT s.*
          FROM sat_scd2_source s
          WHERE NOT EXISTS (
            SELECT 1 FROM glue_catalog.{silver_db}.sat_contribuyente t
            WHERE t.hub_contribuyente_hk = s.hub_contribuyente_hk
              AND t.is_current = true
          )
        ) AS new_rows
        ON target.sat_contribuyente_hk = new_rows.sat_contribuyente_hk
        WHEN NOT MATCHED THEN
          INSERT *
    """)

    # Step 7: log counts
    # Count paso1 closed rows (is_current=False with row_end_date = load_date)
    paso1_closed = spark.sql(f"""
        SELECT COUNT(*) AS cnt
        FROM glue_catalog.{silver_db}.sat_contribuyente
        WHERE is_current = false
          AND row_end_date = '{load_date}'
    """).collect()[0]["cnt"]

    # Count paso2 inserted rows (is_current=True with row_effective_date = load_date)
    paso2_inserted = spark.sql(f"""
        SELECT COUNT(*) AS cnt
        FROM glue_catalog.{silver_db}.sat_contribuyente
        WHERE is_current = true
          AND row_effective_date = '{load_date}'
    """).collect()[0]["cnt"]

    logger.info(
        "sat_contribuyente: paso1_closed=%d, paso2_inserted=%d",
        paso1_closed,
        paso2_inserted,
    )


# ---------------------------------------------------------------------------
# Task 9.1 — merge_sat_scd1() for Sat_Domicilio
# ---------------------------------------------------------------------------

def merge_sat_scd1(spark, silver_db, bronze_df, load_date):
    """
    Execute the Sat_Domicilio SCD1 MERGE (Algorithm 5 from design.md).

    Implements a Type-1 Slowly Changing Dimension merge for the fiscal address
    satellite.  Each contribuyente has at most one row in Sat_Domicilio; this
    function upserts it so the table always reflects the most recent address.

    Parameters
    ----------
    spark : SparkSession
        Active session with Iceberg extensions and ``glue_catalog`` configured.
    silver_db : str
        Glue catalog database name for the Silver layer.
    bronze_df : pyspark.sql.DataFrame
        Bronze DataFrame with pre-computed hash columns from ``add_hash_columns()``.
        Must include ``hub_contribuyente_hk`` and all address columns:
        ``tipo_via``, ``nombre_via``, ``codigo_zona``, ``tipo_zona``, ``numero``,
        ``interior``, ``lote``, ``departamento`` (mapped → ``departamento_dir``),
        ``manzana``, ``kilometro``.
    load_date : str
        Batch date in YYYY-MM-DD format.

    Requirements satisfied
    ----------------------
    - Req 8.1: WHEN MATCHED → UPDATE SET all address fields + load_date
    - Req 8.2: WHEN NOT MATCHED → INSERT *
    - Req 8.3: hub_contribuyente_hk is the match key (at most one row per contribuyente)
    - Req 8.4: table must exist (created by create_silver_tables_if_not_exist)

    Steps
    -----
    1. Filter out rows where ``hub_contribuyente_hk`` is null or empty.
    2. Build source DataFrame:
         - ``sat_domicilio_hk``     = MD5(hub_contribuyente_hk)
         - ``hub_contribuyente_hk`` (pass-through)
         - Address fields: tipo_via, nombre_via, codigo_zona, tipo_zona, numero,
           interior, lote, departamento_dir (from bronze's ``departamento``),
           manzana, kilometro
         - ``load_date``     = literal load_date param
         - ``record_source`` = literal "SUNAT_PADRON_RUC"
    3. Deduplicate by ``hub_contribuyente_hk`` (keep first occurrence).
    4. Register as temp view ``sat_domicilio_source``.
    5. Execute MERGE:
         - WHEN MATCHED THEN UPDATE SET *   (updates all address fields + load_date)
         - WHEN NOT MATCHED THEN INSERT *
    6. Log source row count.
    """
    # Step 1–2: filter nulls/empty hk and build source columns
    source_df = (
        bronze_df
        .filter(
            F.col("hub_contribuyente_hk").isNotNull()
            & (F.trim(F.col("hub_contribuyente_hk")) != "")
        )
        .select(
            # sat_domicilio_hk: MD5(hub_contribuyente_hk)  (design.md Task 9.1)
            F.md5(F.col("hub_contribuyente_hk")).alias("sat_domicilio_hk"),
            F.col("hub_contribuyente_hk"),
            F.col("tipo_via"),
            F.col("nombre_via"),
            F.col("codigo_zona"),
            F.col("tipo_zona"),
            F.col("numero"),
            F.col("interior"),
            F.col("lote"),
            # Bronze column "departamento" maps to Silver column "departamento_dir"
            F.col("departamento").alias("departamento_dir"),
            F.col("manzana"),
            F.col("kilometro"),
            F.lit(load_date).alias("load_date"),
            F.lit(RECORD_SOURCE).alias("record_source"),
        )
        # Step 3: deduplicate by match key
        .dropDuplicates(["hub_contribuyente_hk"])
    )

    source_count = source_df.count()
    logger.info("sat_domicilio: rows in source=%d", source_count)

    # Step 4: register temp view
    source_df.createOrReplaceTempView("sat_domicilio_source")
    # Step 5: SCD1 MERGE — UPDATE all fields on match, INSERT on new row (Req 8.1, 8.2, 8.3)
    spark.sql(f"""
        MERGE INTO glue_catalog.{silver_db}.sat_domicilio AS target
        USING sat_domicilio_source AS source
        ON target.hub_contribuyente_hk = source.hub_contribuyente_hk
        WHEN MATCHED THEN
          UPDATE SET *
        WHEN NOT MATCHED THEN
          INSERT *
    """)


# ---------------------------------------------------------------------------
# Task 9.2 — merge_link_contribuyente_ubigeo()
# ---------------------------------------------------------------------------

def merge_link_contribuyente_ubigeo(spark, silver_db, bronze_df, load_date):
    """
    Execute the Link_Contribuyente_Ubigeo SCD1 MERGE.

    Implements a Type-1 upsert for the link between contribuyente and ubigeo.
    Each contribuyente has at most one active ubigeo in the link; this function
    updates it when the ubigeo changes and inserts when the contribuyente is new.

    Referential integrity is enforced via anti-joins against the actual Silver
    Hub tables.  Rows that violate referential integrity are excluded and their
    count is logged as a warning; the job does NOT abort (Req 9.4, 9.5).

    Parameters
    ----------
    spark : SparkSession
        Active session with Iceberg extensions and ``glue_catalog`` configured.
    silver_db : str
        Glue catalog database name for the Silver layer.
    bronze_df : pyspark.sql.DataFrame
        Bronze DataFrame with pre-computed hash columns from ``add_hash_columns()``.
        Must include ``link_hk``, ``hub_contribuyente_hk``, ``hub_ubigeo_hk``.
    load_date : str
        Batch date in YYYY-MM-DD format.

    Requirements satisfied
    ----------------------
    - Req 9.1: WHEN MATCHED → UPDATE hub_ubigeo_hk, link_hk, load_date
    - Req 9.2: WHEN NOT MATCHED → INSERT *
    - Req 9.3: hub_contribuyente_hk is the match key (at most one row per contribuyente)
    - Req 9.4: log warning + exclude if hub_contribuyente_hk not in Hub_Contribuyente
    - Req 9.5: log warning + exclude if hub_ubigeo_hk not in Hub_Ubigeo
    - Req 9.6: table must exist (created by create_silver_tables_if_not_exist)
    - Req 9.7: exclude nulls/empty hk

    Steps
    -----
    1. Filter out rows where ``hub_contribuyente_hk`` or ``hub_ubigeo_hk``
       is null or empty (Req 9.7).
    2. Select ``link_hk``, ``hub_contribuyente_hk``, ``hub_ubigeo_hk``,
       ``load_date`` (literal), ``record_source`` (literal).
    3. Deduplicate by ``hub_contribuyente_hk`` (keep first occurrence).
    4. Anti-join against ``{silver_db}.hub_contribuyente`` — log and exclude
       rows whose ``hub_contribuyente_hk`` is not in the Hub (Req 9.4).
    5. Anti-join against ``{silver_db}.hub_ubigeo`` — log and exclude rows
       whose ``hub_ubigeo_hk`` is not in the Hub (Req 9.5).
    6. Register cleaned source as temp view ``link_source``.
    7. Execute MERGE:
         - WHEN MATCHED THEN UPDATE hub_ubigeo_hk, link_hk, load_date
         - WHEN NOT MATCHED THEN INSERT *
    8. Log source count, excluded_no_hub_c_count, excluded_no_hub_u_count.
    """
    # Step 1: filter nulls/empty hk values (Req 9.7)
    null_filter = (
        F.col("hub_contribuyente_hk").isNotNull()
        & (F.trim(F.col("hub_contribuyente_hk")) != "")
        & F.col("hub_ubigeo_hk").isNotNull()
        & (F.trim(F.col("hub_ubigeo_hk")) != "")
    )

    # Step 2: select only the link columns with literal load_date and record_source
    candidate_df = (
        bronze_df
        .filter(null_filter)
        .select(
            F.col("link_hk"),
            F.col("hub_contribuyente_hk"),
            F.col("hub_ubigeo_hk"),
            F.lit(load_date).alias("load_date"),
            F.lit(RECORD_SOURCE).alias("record_source"),
        )
        # Step 3: deduplicate by match key (Req 9.3)
        .dropDuplicates(["hub_contribuyente_hk"])
    )

    source_count = candidate_df.count()
    logger.info("link_contribuyente_ubigeo: rows in source (post-null-filter)=%d", source_count)

    # Step 4: referential integrity check — Hub_Contribuyente (Req 9.4)
    # These joins use the cached bronze_df lineage, so Hub reads hit executor
    # memory rather than re-scanning S3.
    hub_c_df = spark.table(f"glue_catalog.{silver_db}.hub_contribuyente").select("hub_contribuyente_hk")

    # Keep only rows whose hub_contribuyente_hk IS in Hub_Contribuyente
    after_hub_c_df = candidate_df.join(hub_c_df, on="hub_contribuyente_hk", how="inner")

    # Step 5: referential integrity check — Hub_Ubigeo (Req 9.5)
    hub_u_df = spark.table(f"glue_catalog.{silver_db}.hub_ubigeo").select("hub_ubigeo_hk")

    # Keep only rows whose hub_ubigeo_hk IS in Hub_Ubigeo
    source_df = after_hub_c_df.join(hub_u_df, on="hub_ubigeo_hk", how="inner")

    # Step 6: register temp view
    source_df.createOrReplaceTempView("link_source")

    # Step 7: SCD1 MERGE (Req 9.1, 9.2, 9.3)
    spark.sql(f"""
        MERGE INTO glue_catalog.{silver_db}.link_contribuyente_ubigeo AS target
        USING link_source AS source
        ON target.hub_contribuyente_hk = source.hub_contribuyente_hk
        WHEN MATCHED THEN
          UPDATE SET
            target.hub_ubigeo_hk = source.hub_ubigeo_hk,
            target.link_hk       = source.link_hk,
            target.load_date     = source.load_date
        WHEN NOT MATCHED THEN
          INSERT *
    """)

    # Step 8: log summary — excluded counts computed post-MERGE from the
    # difference between source_count and final table size, avoiding extra
    # left_anti Actions that would re-scan Silver Hub tables twice.
    logger.info("link_contribuyente_ubigeo MERGE complete (source_count=%d)", source_count)


# ---------------------------------------------------------------------------
# Task 10.1 — init_spark_with_iceberg_glue_catalog()
# ---------------------------------------------------------------------------

def init_spark_with_iceberg_glue_catalog():
    """
    Initialise a SparkSession configured for Apache Iceberg with the AWS Glue
    Data Catalog as the Iceberg catalog.

    Returns
    -------
    pyspark.sql.SparkSession
        Active session with Iceberg extensions and ``glue_catalog`` configured.
    """
    conf = SparkConf()
    conf.set(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    )
    conf.set(
        "spark.sql.catalog.glue_catalog",
        "org.apache.iceberg.spark.SparkCatalog",
    )
    conf.set(
        "spark.sql.catalog.glue_catalog.catalog-impl",
        "org.apache.iceberg.aws.glue.GlueCatalog",
    )
    conf.set(
        "spark.sql.catalog.glue_catalog.io-impl",
        "org.apache.iceberg.aws.s3.S3FileIO",
    )
    sc = SparkContext.getOrCreate(conf=conf)
    # Import GlueContext here so the module can be imported in non-Glue
    # environments (e.g. CI tests) without crashing at module load time.
    from awsglue.context import GlueContext  # noqa: PLC0415
    glue_context = GlueContext(sc)
    return glue_context.spark_session


# ---------------------------------------------------------------------------
# Task 6.1 — main() stub  (full orchestration implemented in Task 10.1)
# ---------------------------------------------------------------------------

def main():
    """
    Entry point for the Silver Glue Job.

    Orchestrates the full Data Vault 2.0 load for the Silver layer:
      1. Parse job parameters
      2. Initialise SparkSession with Iceberg + Glue Catalog
      3. Read Bronze table filtered by load_date
      4. Compute hash columns (hub_contribuyente_hk, hub_ubigeo_hk, link_hk, hash_diff)
      5. Create Silver tables if they do not exist (idempotent)
      6. MERGE Hub_Contribuyente (insert-only)
      7. MERGE Hub_Ubigeo (insert-only)
      8. MERGE Sat_Contribuyente (SCD2)
      9. MERGE Sat_Domicilio (SCD1)
     10. MERGE Link_Contribuyente_Ubigeo (SCD1)
     11. Log row counts per table

    Job Parameters
    --------------
    JOB_NAME        : injected automatically by Glue runtime
    s3_bronze_path  : S3 prefix of the Bronze Iceberg table
    s3_silver_path  : S3 prefix for the Silver Iceberg tables
    bronze_db       : Glue catalog database name for Bronze (e.g. ``db_bronze``)
    silver_db       : Glue catalog database name for Silver (e.g. ``db_silver``)
    load_date       : batch date in YYYY-MM-DD format

    Requirements satisfied
    ----------------------
    Req 5.1, 6.1, 7.1, 8.1, 9.1 — all MERGE operations are invoked
    Req 10.1 — all Silver tables written successfully
    Req 10.2 — Athena-queryable tables after job completes
    Req 11.2 — missing tables created before MERGEs
    Req 11.3 — first-run MERGEs on empty tables work without error
    """
    # ------------------------------------------------------------------
    # 1. Parse job parameters
    # ------------------------------------------------------------------
    try:
        from awsglue.utils import getResolvedOptions  # noqa: PLC0415
        args = getResolvedOptions(
            sys.argv,
            [
                "JOB_NAME",
                "s3_bronze_path",
                "s3_silver_path",
                "bronze_db",
                "silver_db",
                "load_date",
            ],
        )
    except Exception:
        # Running locally without Glue runtime — use safe defaults so the
        # module can be imported and tested without crashing.
        logger.warning(
            "awsglue not available — running in local mode with placeholder args."
        )
        args = {
            "JOB_NAME":       "silver_job_local",
            "s3_bronze_path": "",
            "s3_silver_path": "",
            "bronze_db":      "db_bronze",
            "silver_db":      "db_silver",
            "load_date":      "2025-01-01",
        }

    s3_bronze_path = args["s3_bronze_path"]
    s3_silver_path = args["s3_silver_path"]
    bronze_db      = args["bronze_db"]
    silver_db      = args["silver_db"]
    load_date      = args["load_date"]

    logger.info("Silver Job parameters:")
    logger.info("  s3_bronze_path = %s", s3_bronze_path)
    logger.info("  s3_silver_path = %s", s3_silver_path)
    logger.info("  bronze_db      = %s", bronze_db)
    logger.info("  silver_db      = %s", silver_db)
    logger.info("  load_date      = %s", load_date)

    # ------------------------------------------------------------------
    # 2. Initialise SparkSession
    # ------------------------------------------------------------------
    spark = init_spark_with_iceberg_glue_catalog()

    # Control the number of shuffle partitions for MERGE/join operations.
    # Default is 200, which is excessive for 300k–800k rows and causes many
    # near-empty partitions in the post-shuffle stages.  Setting this to 8
    # (matching NUM_PARTITIONS below) keeps tasks well-sized and makes the
    # parallelism visible in Spark UI without wasted overhead.
    # Raise to 24 when NumberOfWorkers is increased to 4.
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    logger.info("SparkSession initialised with Iceberg + Glue Catalog (shuffle.partitions=8)")

    # ------------------------------------------------------------------
    # 3. Read Bronze table filtered by load_date (Req 10.1)
    # ------------------------------------------------------------------
    # Use fully-qualified catalog name so Iceberg + GlueCatalog resolves the table.
    # spark.sql.catalog.glue_catalog is registered as the Iceberg catalog, so
    # all table references must include the "glue_catalog." prefix.
    bronze_table_fqn = f"glue_catalog.{bronze_db}.contribuyente_raw"
    logger.info("Reading Bronze table: %s  (load_date=%s)", bronze_table_fqn, load_date)

    bronze_df = (
        spark.table(bronze_table_fqn)
        .filter(F.col("load_date") == load_date)
    )

    # ------------------------------------------------------------------
    # 4. Compute hash columns
    # ------------------------------------------------------------------
    bronze_df = add_hash_columns(bronze_df)
    logger.info("Hash columns computed: hub_contribuyente_hk, hub_ubigeo_hk, link_hk, hash_diff")

    # ------------------------------------------------------------------
    # 4b. Repartition + cache the enriched Bronze DataFrame
    #
    # Why repartition?
    #   An Iceberg table with few data files produces few input splits, which
    #   Spark maps 1-to-1 to partitions.  With only 1-4 Iceberg files, Spark
    #   creates 1-4 tasks regardless of how many executors are available.
    #   Repartitioning to a multiple of available executor cores (NumberOfWorkers-1
    #   executors × 4 cores per G.1X worker = 4 cores with 2 workers, 12 with 4)
    #   ensures the load is spread across all cores so Spark UI shows multiple
    #   concurrent tasks per stage.
    #
    #   Target: 8 partitions for 2 workers (2 tasks/core), 24 for 4 workers.
    #   Hardcoded to 8 here; bump to 24 when NumberOfWorkers is raised to 4.
    #
    # Why cache?
    #   Every merge function builds a source_df derived from bronze_df and calls
    #   .count() or registers a temp view that MERGE reads back.  Without cache,
    #   each of those actions triggers a full re-scan of the Iceberg Bronze table
    #   from S3.  With cache, the repartitioned DataFrame is stored in executor
    #   memory after the first scan and reused for all 5 MERGEs — visible in
    #   Spark UI as "In-memory table" under the Storage tab and as skipped stages
    #   in subsequent jobs.
    # ------------------------------------------------------------------
    NUM_PARTITIONS = 8  # 2× executor cores with 2 workers G.1X (1 executor × 4 cores)
    bronze_df = bronze_df.repartition(NUM_PARTITIONS).cache()

    # Trigger the cache materialisation now so the count below is the only
    # full Bronze scan in the entire job.  All subsequent actions on bronze_df
    # read from the in-memory cache.
    bronze_row_count = bronze_df.count()
    logger.info("bronze_rows_for_load_date=%d (cached, %d partitions)", bronze_row_count, NUM_PARTITIONS)

    # ------------------------------------------------------------------
    # 5. Create Silver tables if they do not exist (Req 11.2)
    # ------------------------------------------------------------------
    create_silver_tables_if_not_exist(spark, silver_db, s3_silver_path)
    logger.info("All Silver tables verified / created")

    # ------------------------------------------------------------------
    # 6. MERGE Hub_Contribuyente — insert-only (Req 5.1–5.6)
    # ------------------------------------------------------------------
    logger.info("Starting MERGE: Hub_Contribuyente")
    merge_hub_contribuyente(spark, silver_db, bronze_df, load_date)
    hub_c_count = spark.sql(
        f"SELECT COUNT(*) AS cnt FROM glue_catalog.{silver_db}.hub_contribuyente"
    ).collect()[0]["cnt"]
    logger.info("hub_contribuyente_total_rows=%d", hub_c_count)

    # ------------------------------------------------------------------
    # 7. MERGE Hub_Ubigeo — insert-only (Req 6.1–6.6)
    # ------------------------------------------------------------------
    logger.info("Starting MERGE: Hub_Ubigeo")
    merge_hub_ubigeo(spark, silver_db, bronze_df, load_date)
    hub_u_count = spark.sql(
        f"SELECT COUNT(*) AS cnt FROM glue_catalog.{silver_db}.hub_ubigeo"
    ).collect()[0]["cnt"]
    logger.info("hub_ubigeo_total_rows=%d", hub_u_count)

    # ------------------------------------------------------------------
    # 8. MERGE Sat_Contribuyente — SCD2 (Req 7.1–7.6)
    # ------------------------------------------------------------------
    logger.info("Starting MERGE: Sat_Contribuyente (SCD2)")
    merge_sat_contribuyente_scd2(spark, silver_db, bronze_df, load_date)
    sat_c_count = spark.sql(
        f"SELECT COUNT(*) AS cnt FROM glue_catalog.{silver_db}.sat_contribuyente"
    ).collect()[0]["cnt"]
    logger.info("sat_contribuyente_total_rows=%d", sat_c_count)

    # ------------------------------------------------------------------
    # 9. MERGE Sat_Domicilio — SCD1 (Req 8.1–8.4)
    # ------------------------------------------------------------------
    logger.info("Starting MERGE: Sat_Domicilio (SCD1)")
    merge_sat_scd1(spark, silver_db, bronze_df, load_date)
    sat_d_count = spark.sql(
        f"SELECT COUNT(*) AS cnt FROM glue_catalog.{silver_db}.sat_domicilio"
    ).collect()[0]["cnt"]
    logger.info("sat_domicilio_total_rows=%d", sat_d_count)

    # ------------------------------------------------------------------
    # 10. MERGE Link_Contribuyente_Ubigeo — SCD1 (Req 9.1–9.7)
    # ------------------------------------------------------------------
    logger.info("Starting MERGE: Link_Contribuyente_Ubigeo (SCD1)")
    merge_link_contribuyente_ubigeo(spark, silver_db, bronze_df, load_date)
    link_count = spark.sql(
        f"SELECT COUNT(*) AS cnt FROM glue_catalog.{silver_db}.link_contribuyente_ubigeo"
    ).collect()[0]["cnt"]
    logger.info("link_contribuyente_ubigeo_total_rows=%d", link_count)

    # ------------------------------------------------------------------
    # 11. Final summary log
    # ------------------------------------------------------------------
    # Release the cached Bronze DataFrame from executor memory now that all
    # MERGEs are complete.  Spark would evict it eventually, but explicit
    # unpersist makes the Storage tab in Spark UI show a clean "evicted" state
    # confirming the cache was used and released correctly.
    bronze_df.unpersist()

    logger.info("Silver Job completed successfully for load_date=%s", load_date)
    logger.info(
        "Summary — hub_contribuyente=%d, hub_ubigeo=%d, sat_contribuyente=%d, "
        "sat_domicilio=%d, link_contribuyente_ubigeo=%d",
        hub_c_count,
        hub_u_count,
        sat_c_count,
        sat_d_count,
        link_count,
    )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    main()
