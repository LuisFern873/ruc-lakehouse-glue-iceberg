from aws_cdk import (
    Stack,
    RemovalPolicy,
    aws_athena as athena,
    aws_s3 as s3,
    aws_s3_deployment as s3deploy,
    aws_glue as glue,
    aws_iam as iam,
)
from constructs import Construct


class LakehouseStack(Stack):
    """
    CDK Stack principal del lakehouse RUC.

    Atributos expuestos:
        bucket    -- S3 bucket con versionado habilitado (Requirement 1.1)
        glue_role -- IAM Role compartido por los Glue Jobs   (Task 2.2)
        bronze_db -- Glue Database "db_bronze"               (Task 2.2)
        silver_db -- Glue Database "db_silver"               (Task 2.2)
        bronze_job -- Glue Spark Job para capa Bronze        (Task 2.3)
        silver_job -- Glue Spark Job para capa Silver        (Task 2.3)
        athena_wg  -- Athena Workgroup "ruc-lakehouse"       (Task 2.3)
    """

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # ------------------------------------------------------------------ #
        # Requirement 1.1 — S3 Bucket con versionado y prefijos lógicos      #
        # ------------------------------------------------------------------ #
        self.bucket = s3.Bucket(
            self,
            "LakehouseBucket",
            versioned=True,
            removal_policy=RemovalPolicy.DESTROY,
            auto_delete_objects=True,
        )

        # Cinco prefijos lógicos representados como objetos marcadores (.keep)
        # Cada BucketDeployment sube un archivo vacío que materializa el prefijo
        # en el listado de S3, facilitando la navegación y las políticas IAM.
        prefixes = ["raw", "bronze", "silver", "scripts", "athena-results", "spark-logs"]

        for prefix in prefixes:
            s3deploy.BucketDeployment(
                self,
                f"Marker{prefix.replace('-', '')}",
                sources=[
                    s3deploy.Source.data(f"{prefix}/.keep", ""),
                ],
                destination_bucket=self.bucket,
                destination_key_prefix="",   # rutas absolutas desde la raíz
                prune=False,                 # no borrar otros objetos del bucket
            )

        # ------------------------------------------------------------------ #
        # Requirements 1.2, 1.3 — Glue Databases e IAM Role                 #
        # ------------------------------------------------------------------ #
        self.bronze_db = glue.CfnDatabase(
            self,
            "BronzeDB",
            catalog_id=self.account,
            database_input=glue.CfnDatabase.DatabaseInputProperty(name="db_bronze"),
        )

        self.silver_db = glue.CfnDatabase(
            self,
            "SilverDB",
            catalog_id=self.account,
            database_input=glue.CfnDatabase.DatabaseInputProperty(name="db_silver"),
        )

        self.glue_role = iam.Role(
            self,
            "GlueJobRole",
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSGlueServiceRole"
                )
            ],
        )

        # Inline policy: S3 actions restricted to the lakehouse bucket + glue:* + lakeformation
        self.glue_role.add_to_policy(
            iam.PolicyStatement(
                actions=["s3:ListBucket"],
                resources=[self.bucket.bucket_arn],
            )
        )
        self.glue_role.add_to_policy(
            iam.PolicyStatement(
                actions=["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
                resources=[f"{self.bucket.bucket_arn}/*"],
            )
        )
        self.glue_role.add_to_policy(
            iam.PolicyStatement(
                actions=["glue:*"],
                resources=["*"],
            )
        )
        self.glue_role.add_to_policy(
            iam.PolicyStatement(
                actions=["lakeformation:GetDataAccess"],
                resources=["*"],
            )
        )

        # ------------------------------------------------------------------ #
        # Requirements 1.4, 1.5 — Glue Jobs, script upload, Athena WG      #
        # ------------------------------------------------------------------ #

        # Upload Glue job scripts to s3://<bucket>/scripts/
        s3deploy.BucketDeployment(
            self, "GlueScripts",
            sources=[s3deploy.Source.asset("../glue_jobs")],
            destination_bucket=self.bucket,
            destination_key_prefix="scripts",
            prune=False,
        )

        _iceberg_conf = (
            "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
            " --conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog"
            " --conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog"
        )

        # Spark UI event logs are written to S3 every ~30 seconds during job
        # execution.  With Glue 4.0 + Standard format, the Glue console shows
        # the Serverless Spark UI directly — no History Server needed.
        # Access: Glue console → Jobs → <job run> → "Spark UI" tab.
        _spark_ui_logs = f"s3://{self.bucket.bucket_name}/spark-logs/"

        self.bronze_job = glue.CfnJob(
            self, "BronzeJob",
            name="ruc-lakehouse-bronze-job",
            role=self.glue_role.role_arn,
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                python_version="3",
                script_location=f"s3://{self.bucket.bucket_name}/scripts/bronze_job.py",
            ),
            glue_version="4.0",
            worker_type="G.1X",
            number_of_workers=2,   # 1 driver + 1 executor — sufficient for Bronze (append-only)
            default_arguments={
                "--datalake-formats": "iceberg",
                "--conf": _iceberg_conf,
                "--enable-glue-catalog-encryption": "true",
                # Spark UI — Glue 4.0 Serverless Spark UI (no History Server required)
                "--enable-spark-ui": "true",
                "--spark-event-logs-path": _spark_ui_logs,
            },
        )

        self.silver_job = glue.CfnJob(
            self, "SilverJob",
            name="ruc-lakehouse-silver-job",
            role=self.glue_role.role_arn,
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                python_version="3",
                script_location=f"s3://{self.bucket.bucket_name}/scripts/silver_job.py",
            ),
            glue_version="4.0",
            worker_type="G.1X",
            # 4 workers = 1 driver + 3 executors x 4 vCPU each = 12 executor cores.
            # Combined with repartition(8) and shuffle.partitions=8 in silver_job.py,
            # this distributes tasks across 3 executors and makes parallelism
            # observable in Spark UI (multiple active tasks per stage).
            # Previously 2 workers = 1 executor = all tasks ran on a single JVM.
            number_of_workers=4,
            default_arguments={
                "--datalake-formats": "iceberg",
                "--conf": _iceberg_conf,
                "--enable-glue-catalog-encryption": "true",
                # Spark UI — Glue 4.0 Serverless Spark UI (no History Server required)
                "--enable-spark-ui": "true",
                "--spark-event-logs-path": _spark_ui_logs,
            },
        )

        self.athena_wg = athena.CfnWorkGroup(
            self, "AthenaWorkgroup",
            name="ruc-lakehouse",
            work_group_configuration=athena.CfnWorkGroup.WorkGroupConfigurationProperty(
                result_configuration=athena.CfnWorkGroup.ResultConfigurationProperty(
                    output_location=f"s3://{self.bucket.bucket_name}/athena-results/",
                )
            ),
        )
