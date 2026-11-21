"""GOLD: business-ready daily aggregates, one row per day x region x asset class."""
from pyspark.sql import functions as F

from spark_session import GOLD, SILVER, get_spark


def run(spark):
    silver = spark.read.format("delta").load(SILVER)

    gold = (
        silver.groupBy("trade_date", "region", "asset_class")
        .agg(
            F.count("*").alias("trade_count"),
            F.sum("quantity").alias("total_quantity"),
            F.sum("notional_usd").alias("total_notional_usd"),
            F.sum(F.when(F.col("side") == "BUY", F.col("notional_usd")).otherwise(0)).alias("buy_notional_usd"),
            F.sum(F.when(F.col("side") == "SELL", F.col("notional_usd")).otherwise(0)).alias("sell_notional_usd"),
            F.round(F.avg("notional_usd"), 2).alias("avg_trade_size_usd"),
            F.countDistinct("trader_id").alias("active_traders"),
            F.countDistinct("account_id").alias("active_accounts"),
        )
        .withColumn("net_flow_usd", F.col("buy_notional_usd") - F.col("sell_notional_usd"))
        .orderBy("trade_date", "region", "asset_class")
    )

    gold.write.format("delta").mode("overwrite").option("overwriteSchema", True).save(GOLD)
    n = spark.read.format("delta").load(GOLD).count()
    print(f"[gold] {n} daily summary rows -> {GOLD}")
    return n


if __name__ == "__main__":
    run(get_spark("gold"))
