"""
Bronze Job — Glue Spark Job for RUC Lakehouse.

Reads the pipe-delimited SUNAT RUC source file from S3, validates and filters
rows, then writes an Iceberg append-only table to the Bronze layer.

Tasks implemented:
  4.1  SparkSession / GlueContext initialisation + job argument parsing
  4.2  CSV reading, schema rename, RUC filtering
  4.3  Iceberg table creation and append write
"""

import logging
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark import SparkConf
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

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
VALID_ENCODINGS = {"utf-8", "latin1"}
DEFAULT_ENCODING = "utf-8"

# ---------------------------------------------------------------------------
# Column map: source header names → normalised snake_case names (Req 2.2)
# Source file header (pipe-delimited, UTF-8 / Latin-1):
#   RUC | NOMBRE O RAZÓN SOCIAL | ESTADO DEL CONTRIBUYENTE |
#   CONDICIÓN DE DOMICILIO | UBIGEO | TIPO DE VÍA | NOMBRE DE VÍA |
#   CÓDIGO DE ZONA | TIPO DE ZONA | NÚMERO | INTERIOR | LOTE |
#   DEPARTAMENTO | MANZANA | KILÓMETRO
# ---------------------------------------------------------------------------
COLUMN_MAP = {
    "RUC":                        "ruc",
    "NOMBRE O RAZÓN SOCIAL":      "nombre_razon_social",
    "ESTADO DEL CONTRIBUYENTE":   "estado_contribuyente",
    "CONDICIÓN DE DOMICILIO":     "condicion_domicilio",
    "UBIGEO":                     "ubigeo",
    "TIPO DE VÍA":                "tipo_via",
    "NOMBRE DE VÍA":              "nombre_via",
    "CÓDIGO DE ZONA":             "codigo_zona",
    "TIPO DE ZONA":               "tipo_zona",
    "NÚMERO":                     "numero",
    "INTERIOR":                   "interior",
    "LOTE":                       "lote",
    "DEPARTAMENTO":               "departamento",
    "MANZANA":                    "manzana",
    "KILÓMETRO":                  "kilometro",
}

# ---------------------------------------------------------------------------
# Task 4.3 — Bronze schema (17 columns) used by create_iceberg_table
# 15 source fields (StringType) + load_date (StringType) + load_timestamp
# (TimestampType).  All source columns are StringType so that "-" values from
# the file are preserved as the literal string "-" and never converted to NULL
# (Req 3.5).
# ---------------------------------------------------------------------------
BRONZE_SCHEMA = StructType([
    StructField("ruc",                  StringType(),    nullable=True),
    StructField("nombre_razon_social",  StringType(),    nullable=True),
    StructField("estado_contribuyente", StringType(),    nullable=True),
    StructField("condicion_domicilio",  StringType(),    nullable=True),
    StructField("ubigeo",               StringType(),    nullable=True),
    StructField("tipo_via",             StringType(),    nullable=True),
    StructField("nombre_via",           StringType(),    nullable=True),
    StructField("codigo_zona",          StringType(),    nullable=True),
    StructField("tipo_zona",            StringType(),    nullable=True),
    StructField("numero",               StringType(),    nullable=True),
    StructField("interior",             StringType(),    nullable=True),
    StructField("lote",                 StringType(),    nullable=True),
    StructField("departamento",         StringType(),    nullable=True),
    StructField("manzana",              StringType(),    nullable=True),
    StructField("kilometro",            StringType(),    nullable=True),
    StructField("load_date",            StringType(),    nullable=False),  # partition
    StructField("load_timestamp",       TimestampType(), nullable=False),
])


# ---------------------------------------------------------------------------
# Task 4.3 — Iceberg table helpers
# ---------------------------------------------------------------------------

def table_exists(spark, database_name, table_name):
    """
    Return True if ``database_name.table_name`` exists in the Glue catalog,
    False otherwise.

    Uses ``spark.catalog.tableExists`` with the fully-qualified catalog path
    ``glue_catalog.<database_name>.<table_name>``.

    Parameters
    ----------
    spark : SparkSession
    database_name : str
    table_name : str

    Returns
    -------
    bool
    """
    fqn = f"glue_catalog.{database_name}.{table_name}"
    try:
        return spark.catalog.tableExists(fqn)
    except Exception:
        # If the catalog lookup itself fails (e.g. DB doesn't exist yet),
        # treat as non-existent so CREATE TABLE IF NOT EXISTS handles it.
        return False


def create_iceberg_table(spark, database_name, table_name, s3_output_path):
    """
    Create the Bronze Iceberg table in the Glue catalog if it does not already
    exist (Req 3.4 / IF NOT EXISTS guarantees idempotence).

    The table is created with the 17-column ``BRONZE_SCHEMA``, stored as
    Iceberg format, located at ``s3_output_path``, and partitioned by
    ``load_date``.

    Parameters
    ----------
    spark : SparkSession
        Active session with Iceberg extensions and ``glue_catalog`` configured.
    database_name : str
        Glue database name (e.g. ``"db_bronze"``).
    table_name : str
        Iceberg table name (e.g. ``"contribuyente_raw"``).
    s3_output_path : str
        S3 prefix used as the Iceberg table LOCATION
        (e.g. ``"s3://bucket/bronze/"``).

    Postconditions
    --------------
    - ``glue_catalog.<database_name>.<table_name>`` exists as an Iceberg table.
    - Iceberg metadata is initialised at ``s3_output_path``.
    - The table is empty (zero rows) when first created.
    """
    fqn = f"glue_catalog.{database_name}.{table_name}"
    logger.info("Creating Iceberg table (if not exists): %s  location=%s", fqn, s3_output_path)

    ddl = f"""
        CREATE TABLE IF NOT EXISTS {fqn} (
            ruc                 STRING,
            nombre_razon_social STRING,
            estado_contribuyente STRING,
            condicion_domicilio  STRING,
            ubigeo              STRING,
            tipo_via            STRING,
            nombre_via          STRING,
            codigo_zona         STRING,
            tipo_zona           STRING,
            numero              STRING,
            interior            STRING,
            lote                STRING,
            departamento        STRING,
            manzana             STRING,
            kilometro           STRING,
            load_date           STRING  NOT NULL,
            load_timestamp      TIMESTAMP NOT NULL
        )
        USING iceberg
        LOCATION '{s3_output_path}'
        PARTITIONED BY (load_date)
    """
    spark.sql(ddl)
    logger.info("Table ready: %s", fqn)


# ---------------------------------------------------------------------------
# Task 4.2 — CSV reading, column renaming, and RUC validation
# ---------------------------------------------------------------------------

def read_and_validate(spark, s3_input_path, encoding):
    """
    Read the pipe-delimited SUNAT source file, rename columns to snake_case,
    and filter out rows with an invalid RUC.

    Parameters
    ----------
    spark : SparkSession
        Active SparkSession with Iceberg/Glue catalog configuration.
    s3_input_path : str
        S3 URI of the source pipe-delimited text file.
    encoding : str
        File encoding — ``"utf-8"`` or ``"latin1"`` (Req 2.5).

    Returns
    -------
    tuple[DataFrame, int, int]
        ``(valid_df, total_rows, discarded_count)`` where:
        - ``valid_df``        — 15-column DataFrame of rows with valid RUC
        - ``total_rows``      — total row count excluding the header
        - ``discarded_count`` — number of rows dropped due to invalid RUC

    Behaviour
    ---------
    - Reads with ``delimiter="|"``, ``header=True``, ``inferSchema=False``
      (Req 2.1).
    - Renames the 15 source header columns to normalised snake_case names
      via ``COLUMN_MAP`` (Req 2.2).
    - Discards rows where ``trim(ruc)`` is null, empty, or has length ≠ 11
      (Req 2.3 / 11.1).
    - Logs ``discarded_count=<N>`` (Req 2.4 / 11.1).
    - Logs ``rows_written=<N>`` (Req 2.6).
    - Validates the invariant ``rows_written + discarded_count == total_rows``
      and logs a warning if it fails — does NOT raise an exception (Req 11.1).

    Notes
    -----
    ``load_date`` and ``load_timestamp`` columns are NOT added here; that is
    handled in task 4.3.
    """
    logger.info("Reading source file: %s  (encoding=%s)", s3_input_path, encoding)

    # --- Read CSV (Req 2.1 / 2.5) ------------------------------------------
    raw_df = (
        spark.read
        .option("delimiter", "|")
        .option("header", "true")
        .option("inferSchema", "false")
        .option("encoding", encoding)
        .csv(s3_input_path)
    )

    # --- Rename columns (Req 2.2) -------------------------------------------
    for source_col, target_col in COLUMN_MAP.items():
        if source_col in raw_df.columns:
            raw_df = raw_df.withColumnRenamed(source_col, target_col)
        else:
            logger.warning(
                "Expected source column '%s' not found in file; skipping rename.",
                source_col,
            )

    # Keep only the 15 expected snake_case columns (drop any extra/trailing
    # columns that Spark may create from a trailing delimiter on each row).
    expected_cols = list(COLUMN_MAP.values())
    available = [c for c in expected_cols if c in raw_df.columns]
    raw_df = raw_df.select(available)

    # --- Count total rows ---------------------------------------------------
    total_rows = raw_df.count()
    logger.info("total_rows=%d", total_rows)

    # --- Filter valid RUC rows (Req 2.3 / 11.1) ----------------------------
    ruc_trimmed = F.trim(F.col("ruc"))
    valid_df = raw_df.filter(
        ruc_trimmed.isNotNull()
        & (ruc_trimmed != "")
        & (F.length(ruc_trimmed) == 11)
    )

    rows_written = valid_df.count()
    discarded_count = total_rows - rows_written

    # --- Logging (Req 2.4 / 2.6 / 11.1) ------------------------------------
    logger.info("discarded_count=%d", discarded_count)
    logger.info("rows_written=%d", rows_written)
    logger.info("rows_discarded=%d", discarded_count)

    # --- Invariant check (Req 2.6 / 11.1) -----------------------------------
    if rows_written + discarded_count != total_rows:
        logger.warning(
            "INVARIANT VIOLATED: rows_written(%d) + discarded_count(%d) = %d != total_rows(%d)",
            rows_written,
            discarded_count,
            rows_written + discarded_count,
            total_rows,
        )
    else:
        logger.info(
            "Invariant OK: rows_written(%d) + discarded_count(%d) == total_rows(%d)",
            rows_written,
            discarded_count,
            total_rows,
        )

    return valid_df, total_rows, discarded_count


# ---------------------------------------------------------------------------
# Task 4.1 — SparkSession initialisation
# ---------------------------------------------------------------------------

def init_spark_with_iceberg_glue_catalog():
    """
    Initialise a SparkContext / GlueContext configured for Apache Iceberg with
    the AWS Glue Data Catalog as the Iceberg catalog.

    The Iceberg connector and Spark extensions are activated via SparkConf so
    that the settings are in place before the SparkContext is created.

    Returns
    -------
    tuple[GlueContext, Job]
        The GlueContext wrapping the configured SparkSession and the Glue Job
        object used to commit checkpoints.

    Postconditions (per design spec):
    - ``spark.sql.extensions`` is set to IcebergSparkSessionExtensions
    - Catalog ``glue_catalog`` is configured with:
        - ``catalog-impl = org.apache.iceberg.aws.glue.GlueCatalog``
        - ``spark.sql.catalog.glue_catalog = org.apache.iceberg.spark.SparkCatalog``
    """
    conf = SparkConf()

    # Iceberg Spark extensions
    conf.set(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    )

    # Glue Catalog as Iceberg catalog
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
    glue_context = GlueContext(sc)
    return glue_context


# ---------------------------------------------------------------------------
# Task 4.1 — Job argument parsing
# ---------------------------------------------------------------------------

def parse_job_args():
    """
    Parse Glue job arguments using ``getResolvedOptions``.

    Required parameters
    -------------------
    JOB_NAME        : injected automatically by Glue runtime
    s3_input_path   : S3 URI of the source pipe-delimited file
    s3_output_path  : S3 prefix for the Bronze Iceberg table
    database_name   : Glue catalog database name (e.g. ``db_bronze``)
    table_name      : Iceberg table name (e.g. ``contribuyente_raw``)
    load_date       : batch date in YYYY-MM-DD format

    Optional parameters
    -------------------
    encoding        : file encoding — ``utf-8`` (default) or ``latin1``.
                      Any other value causes the job to fail immediately.

    Returns
    -------
    dict
        Resolved argument values with key ``encoding`` always present.

    Raises
    ------
    SystemExit
        If ``--encoding`` is present but contains an unsupported value
        (Requirements 11.5 / 2.5).
    """
    required_params = [
        "JOB_NAME",
        "s3_input_path",
        "s3_output_path",
        "database_name",
        "table_name",
        "load_date",
    ]

    args = getResolvedOptions(sys.argv, required_params)

    # --encoding is optional; default to utf-8 if not supplied
    try:
        optional = getResolvedOptions(sys.argv, ["encoding"])
        encoding = optional["encoding"].lower().strip()
    except Exception:
        encoding = DEFAULT_ENCODING

    # Validate encoding — Req 11.5 / 2.5
    if encoding not in VALID_ENCODINGS:
        logger.error(
            "Invalid encoding value '%s'. Accepted values: %s. Terminating with FAILED.",
            encoding,
            ", ".join(sorted(VALID_ENCODINGS)),
        )
        sys.exit(1)

    args["encoding"] = encoding
    return args


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    # --- Parse arguments ---------------------------------------------------
    args = parse_job_args()

    s3_input_path = args["s3_input_path"]
    s3_output_path = args["s3_output_path"]
    database_name = args["database_name"]
    table_name = args["table_name"]
    load_date = args["load_date"]
    encoding = args["encoding"]

    logger.info("Starting Bronze Job with parameters:")
    logger.info("  s3_input_path  = %s", s3_input_path)
    logger.info("  s3_output_path = %s", s3_output_path)
    logger.info("  database_name  = %s", database_name)
    logger.info("  table_name     = %s", table_name)
    logger.info("  load_date      = %s", load_date)
    logger.info("  encoding       = %s", encoding)

    # --- Initialise Spark / Glue -------------------------------------------
    glue_context = init_spark_with_iceberg_glue_catalog()
    spark = glue_context.spark_session

    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    # --- Read, rename columns, and validate RUC (Task 4.2) -----------------
    valid_df, total_rows, discarded_count = read_and_validate(
        spark, s3_input_path, encoding
    )

    # --- Task 4.3 — Add metadata columns (Req 3.1, 3.2) -------------------
    # load_date is always the job parameter — never derived from file content.
    # load_timestamp is the UTC execution timestamp.
    # Neither transformation casts or replaces any source value, so "-" strings
    # are preserved as-is in all 15 source columns (Req 3.5).
    valid_df = (
        valid_df
        .withColumn("load_date",      F.lit(load_date))
        .withColumn("load_timestamp", F.current_timestamp())
    )

    rows_written = valid_df.count()
    logger.info("rows_written=%d (after metadata columns added)", rows_written)

    # --- Task 4.3 — Create Iceberg table if needed (Req 3.4) ---------------
    # IF NOT EXISTS in the DDL makes this idempotent on subsequent runs.
    create_iceberg_table(spark, database_name, table_name, s3_output_path)

    # --- Task 4.3 — Append write (Req 3.3, 3.6) ----------------------------
    # Use DataFrameWriterV2 (.writeTo().append()) — NOT .write.format().save().
    # The fully-qualified name must include the catalog prefix ("glue_catalog")
    # because the SparkSession is configured with glue_catalog as the catalog.
    fqn = f"glue_catalog.{database_name}.{table_name}"
    logger.info("Writing %d rows to %s (append mode)", rows_written, fqn)
    valid_df.writeTo(fqn).append()
    logger.info("Write complete — rows_written=%d", rows_written)

    job.commit()
