"""CHANGES: what is different between two pipeline runs? Answered with Delta Lake time travel.

Every pipeline run overwrites Silver and Gold, but Delta never throws the old data away:
each write becomes a new numbered VERSION of the table. So "run 1 vs run 2" is just
"version N-1 vs version N" of the same table.

  python compare_runs.py            # previous run vs latest run
  python compare_runs.py 0 4        # any two versions (same numbers for Silver and Gold)
"""
import sys

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from spark_session import GOLD, SILVER, get_spark

GOLD_KEY = ["trade_date", "region", "asset_class"]


def show_history(spark, path, name):
    print(f"\n--- {name}: version history (newest first) ---")
    (DeltaTable.forPath(spark, path).history(6)
     .select("version", "timestamp", "operation",
             F.col("operationMetrics.numOutputRows").alias("rows_written"))
     .show(truncate=False))


def latest_version(spark, path):
    return DeltaTable.forPath(spark, path).history(1).first()["version"]


def version(spark, path, v):
    return spark.read.format("delta").option("versionAsOf", v).load(path)


def silver_changes(spark, old, new):
    """Trade-level view: which trades are new, corrected or gone."""
    cols = ["trade_id", "trade_date", "quantity", "notional_usd", "updated_at"]
    a = version(spark, SILVER, old).select([F.col(c).alias(f"old_{c}") if c != "trade_id" else c for c in cols])
    b = version(spark, SILVER, new).select([F.col(c).alias(f"new_{c}") if c != "trade_id" else c for c in cols])
    j = a.join(b, "trade_id", "full_outer").withColumn(
        "change",
        F.when(F.col("old_quantity").isNull(), "NEW")
         .when(F.col("new_quantity").isNull(), "REMOVED")
         .when(F.col("old_updated_at") != F.col("new_updated_at"), "CORRECTED")
         .otherwise("SAME"))
    counts = {r["change"]: r["count"] for r in j.groupBy("change").count().collect()}
    print(f"\n--- SILVER trades: version {old} -> {new} ---")
    for k in ("NEW", "CORRECTED", "REMOVED", "SAME"):
        print(f"  {k:<10}{counts.get(k, 0):>8,}")
    print("\n  Example corrections (same trade_id, newer version won via row_number):")
    (j.filter("change = 'CORRECTED'")
     .select("trade_id", F.col("old_trade_date").alias("trade_date"), "old_quantity", "new_quantity",
             "old_notional_usd", "new_notional_usd", F.col("new_updated_at").alias("corrected_at"))
     .orderBy("trade_id").show(5, truncate=False))
    return counts


def gold_changes(spark, old, new):
    """Report-level view: which daily totals are new, moved, or unchanged."""
    a = version(spark, GOLD, old).select(*GOLD_KEY, F.col("trade_count").alias("old_trades"),
                                         F.col("total_notional_usd").alias("old_usd"))
    b = version(spark, GOLD, new).select(*GOLD_KEY, F.col("trade_count").alias("new_trades"),
                                         F.col("total_notional_usd").alias("new_usd"))
    j = (a.join(b, GOLD_KEY, "full_outer")
         .withColumn("change",
                     F.when(F.col("old_usd").isNull(), "NEW")
                      .when(F.col("new_usd").isNull(), "REMOVED")
                      .when((F.col("old_usd") != F.col("new_usd")) | (F.col("old_trades") != F.col("new_trades")), "CHANGED")
                      .otherwise("SAME"))
         .withColumn("delta_usd", F.coalesce("new_usd", F.lit(0)) - F.coalesce("old_usd", F.lit(0))))
    counts = {r["change"]: r["count"] for r in j.groupBy("change").count().collect()}
    old_total = a.agg(F.sum("old_usd")).first()[0] or 0
    new_total = b.agg(F.sum("new_usd")).first()[0] or 0
    assert j.agg(F.sum("delta_usd")).first()[0] == new_total - old_total, "row deltas must add up to the total delta"

    print(f"\n--- GOLD daily summary: version {old} -> {new} ---")
    for k in ("NEW", "CHANGED", "REMOVED", "SAME"):
        print(f"  {k:<10}{counts.get(k, 0):>8,} rows")
    print(f"  Total notional: {old_total:,.2f} -> {new_total:,.2f} USD  (delta {new_total - old_total:+,.2f})")
    print("\n  Biggest CHANGED rows (old days restated by late corrections):")
    (j.filter("change = 'CHANGED'").orderBy(F.abs("delta_usd").desc())
     .select(*GOLD_KEY, "old_trades", "new_trades", "old_usd", "new_usd", "delta_usd").show(8, truncate=False))
    print("  NEW rows (days that did not exist before):")
    (j.filter("change = 'NEW'").groupBy("trade_date").agg(F.count("*").alias("rows"), F.sum("new_usd").alias("notional_usd"))
     .orderBy("trade_date").show(truncate=False))
    return counts


def run(spark, old=None, new=None):
    new = latest_version(spark, GOLD) if new is None else new
    old = new - 1 if old is None else old
    if old < 0:
        print("[changes] first version of the tables - nothing to compare yet")
        return
    show_history(spark, GOLD, "GOLD")
    # every pipeline run writes Silver and Gold once each, so their version numbers line up
    silver_changes(spark, old, new)
    gold_changes(spark, old, new)


if __name__ == "__main__":
    args = [int(a) for a in sys.argv[1:3]]
    spark = get_spark("compare-runs")
    run(spark, *args)
    spark.stop()
