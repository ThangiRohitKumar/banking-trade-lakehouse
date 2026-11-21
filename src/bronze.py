"""BRONZE: land the raw CSVs as-is into Delta. No cleaning, no type casting.

Every column stays a STRING, so a bad value upstream can never make ingestion fail.
We only add lineage columns: which region, which file, when we loaded it.
"""
import os

from pyspark.sql import functions as F

from spark_session import BRONZE, get_spark

LANDING = os.environ.get("LANDING_DIR", "/app/data/landing")
SEPARATORS = {"us": ",", "eu": ";", "apac": ","}  # EU uses ';' because of comma decimals


def run(spark):
    frames = []
    for region, sep in SEPARATORS.items():
        df = (
            spark.read.option("header", True).option("sep", sep)
            .option("inferSchema", False)  # raw = strings only
            .csv(f"file://{LANDING}/trades_{region}.csv")
            .withColumn("region", F.lit(region.upper()))
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingested_at", F.current_timestamp())
        )
        frames.append(df)

    bronze = frames[0].unionByName(frames[1]).unionByName(frames[2])
    # shortcut: full overwrite each run keeps reruns idempotent; switch to append + batch_id for incremental loads
    bronze.write.format("delta").mode("overwrite").partitionBy("region").save(BRONZE)
    n = spark.read.format("delta").load(BRONZE).count()
    print(f"[bronze] {n} raw rows -> {BRONZE}")
    return n


if __name__ == "__main__":
    run(get_spark("bronze"))
