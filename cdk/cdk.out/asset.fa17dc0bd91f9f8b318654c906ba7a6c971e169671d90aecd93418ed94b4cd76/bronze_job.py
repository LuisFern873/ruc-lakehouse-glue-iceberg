"""
Bronze Job — Glue Spark Job for RUC Lakehouse.

Reads the pipe-delimited SUNAT RUC source file from S3, validates and filters
rows, then writes an Iceberg append-only table to the Bronze layer.

Tasks implemented:
  4.1  SparkSession / GlueContext initialisation + job argument parsing
  4.2  CSV reading, schema rename, RUC filtering
  4.3  Iceberg table creation and append write     (to be added)
"""

import logging
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark import SparkConf
from pyspark.context import SparkContext
from pyspark.sql import functions as F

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

    # --- Task 4.3 (Iceberg table creation and append write) will be added here ---

    job.commit()
