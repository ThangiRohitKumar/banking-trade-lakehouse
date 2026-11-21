"""SILVER: clean, type-cast, de-duplicate and standardise Bronze trades.

Steps (each one is a classic data-engineering move):
  1. Standardise text      -> trim / upper-case side, symbol, currency
  2. Type casting          -> region-specific timestamp formats, comma decimals, string -> int/decimal
  3. Validate              -> bad rows go to a quarantine table instead of being silently dropped
  4. dropDuplicates()      -> remove exact duplicate lines that upstream resent
  5. row_number()          -> for amended trades (same trade_id), keep only the latest version
  6. Enrich                -> convert every trade into USD notional
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from spark_session import BRONZE, QUARANTINE, SILVER, get_spark

TS_FORMAT = {"US": "MM/dd/yyyy HH:mm:ss", "EU": "dd/MM/yyyy HH:mm:ss", "APAC": "yyyy-MM-dd HH:mm:ss"}
# shortcut: static FX rates; join a daily FX table here for real reporting
FX_TO_USD = {"USD": 1.0, "EUR": 1.08, "GBP": 1.27, "JPY": 0.0067, "SGD": 0.74, "HKD": 0.128}

BUSINESS_COLS = ["trade_id", "account_id", "trader_id", "symbol", "asset_class", "side",
                 "quantity", "price", "currency", "trade_ts", "updated_at", "region"]


def parse_ts(col):
    """Pick the right timestamp pattern based on the row's region."""
    expr = None
    for region, fmt in TS_FORMAT.items():
        branch = F.to_timestamp(col, fmt)
        expr = F.when(F.col("region") == region, branch) if expr is None else expr.when(F.col("region") == region, branch)
    return expr


def run(spark):
    raw = spark.read.format("delta").load(BRONZE)

    fx = spark.createDataFrame(list(FX_TO_USD.items()), ["currency", "fx_to_usd"])

    typed = (
        raw.select(*BUSINESS_COLS)
        # 1. standardise text
        .withColumn("trade_id", F.nullif(F.trim("trade_id"), F.lit("")))
        .withColumn("side", F.upper(F.trim("side")))
        .withColumn("symbol", F.upper(F.trim("symbol")))
        .withColumn("currency", F.upper(F.trim("currency")))
        # 2. type casting (try_cast-style: bad values become NULL instead of crashing the job)
        .withColumn("quantity", F.expr("try_cast(quantity AS INT)"))
        .withColumn("price", F.expr("try_cast(replace(price, ',', '.') AS DECIMAL(18,4))"))
        .withColumn("trade_ts", parse_ts(F.col("trade_ts")))
        .withColumn("updated_at", parse_ts(F.col("updated_at")))
    )

    # 3. validate: anything that failed parsing or breaks a business rule is quarantined
    is_valid = (
        F.col("trade_id").isNotNull() & F.col("quantity").isNotNull() & (F.col("quantity") > 0)
        & F.col("price").isNotNull() & (F.col("price") > 0) & F.col("trade_ts").isNotNull()
        & F.col("side").isin("BUY", "SELL") & F.col("currency").isin(*FX_TO_USD)
    )
    typed = typed.withColumn("_is_valid", F.coalesce(is_valid, F.lit(False)))
    bad = typed.filter(~F.col("_is_valid")).drop("_is_valid")
    good = typed.filter(F.col("_is_valid")).drop("_is_valid")

    # 4. exact duplicates: identical in every column -> keep one
    deduped = good.dropDuplicates()

    # 5. amended trades: same trade_id, newer updated_at wins
    latest_first = Window.partitionBy("trade_id").orderBy(F.col("updated_at").desc())
    latest = (
        deduped.withColumn("rn", F.row_number().over(latest_first))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    # 6. enrich: USD notional + a date column for daily aggregation / partitioning
    silver = (
        latest.join(F.broadcast(fx), "currency", "left")
        .withColumn("notional_local", F.col("quantity") * F.col("price"))
        .withColumn("notional_usd", F.round(F.col("notional_local") * F.col("fx_to_usd"), 2).cast("decimal(20,2)"))
        .withColumn("trade_date", F.to_date("trade_ts"))
        .select("trade_id", "trade_date", "trade_ts", "updated_at", "region", "account_id", "trader_id",
                "symbol", "asset_class", "side", "quantity", "price", "currency", "fx_to_usd",
                "notional_local", "notional_usd")
    )

    silver.write.format("delta").mode("overwrite").option("overwriteSchema", True) \
        .partitionBy("trade_date").save(SILVER)
    bad.withColumn("_quarantined_at", F.current_timestamp()) \
        .write.format("delta").mode("overwrite").option("overwriteSchema", True).save(QUARANTINE)

    stats = {
        "bronze": raw.count(),
        "quarantined": bad.count(),
        "exact_dupes_removed": good.count() - deduped.count(),
        "old_versions_removed": deduped.count() - latest.count(),
        "silver": spark.read.format("delta").load(SILVER).count(),
    }
    print(f"[silver] {stats}")
    return stats


if __name__ == "__main__":
    run(get_spark("silver"))
