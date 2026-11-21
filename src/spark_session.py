"""One place to build a Spark session that speaks Delta Lake and MinIO (S3 API)."""
import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

LAKE = os.environ.get("LAKE_ROOT", "s3a://lakehouse")
BRONZE = f"{LAKE}/bronze/trades"
SILVER = f"{LAKE}/silver/trades"
QUARANTINE = f"{LAKE}/silver/trades_quarantine"
GOLD = f"{LAKE}/gold/daily_trade_summary"


def get_spark(app="lakehouse"):
    builder = (
        SparkSession.builder.appName(app)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")  # small data; default 200 is wasteful
        # MinIO = S3-compatible storage running locally
        .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("S3_ENDPOINT", "http://minio:9000"))
        .config("spark.hadoop.fs.s3a.access.key", os.environ.get("S3_ACCESS_KEY", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("S3_SECRET_KEY", "minioadmin"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    # hadoop-aws must match Spark 3.5's bundled Hadoop (3.3.4); it pulls the AWS SDK with it
    spark = configure_spark_with_delta_pip(
        builder, extra_packages=["org.apache.hadoop:hadoop-aws:3.3.4"]
    ).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
