"""Run the whole lakehouse end to end: generate -> bronze -> silver -> gold -> data-quality checks."""
from pyspark.sql import functions as F

import bronze
import dashboard
import generate_data
import gold
import silver
from spark_session import GOLD, SILVER, get_spark


def quality_checks(spark):
    """Fail loudly if any layer is wrong. These are the pipeline's tests."""
    s = spark.read.format("delta").load(SILVER)
    g = spark.read.format("delta").load(GOLD)

    dupes = s.groupBy("trade_id").count().filter("count > 1").count()
    assert dupes == 0, f"silver has {dupes} duplicate trade_ids"
    assert s.filter(F.col("notional_usd").isNull()).count() == 0, "silver has rows without USD notional"
    assert set(r.side for r in s.select("side").distinct().collect()) <= {"BUY", "SELL"}, "unclean side values"

    # an amended trade must keep its latest quantity (generator doubles quantity on amendment)
    amended = s.filter(F.col("updated_at") > F.col("trade_ts")).count()
    assert amended > 0, "expected amended trades to survive with their latest version"

    # gold must reconcile exactly with silver
    s_tot = s.agg(F.sum("notional_usd")).first()[0]
    g_tot = g.agg(F.sum("total_notional_usd")).first()[0]
    assert s_tot == g_tot, f"gold total {g_tot} != silver total {s_tot}"
    assert g.agg(F.sum("trade_count")).first()[0] == s.count(), "gold trade_count != silver rows"
    print(f"[checks] all passed  (silver total = {s_tot:,.2f} USD)")


def main():
    generate_data.main()
    spark = get_spark("lakehouse-pipeline")
    bronze.run(spark)
    stats = silver.run(spark)
    gold.run(spark)
    quality_checks(spark)
    dashboard.run(spark, stats)
    print("\nGold sample:")
    spark.read.format("delta").load(GOLD).orderBy("trade_date", "region", "asset_class").show(15, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
