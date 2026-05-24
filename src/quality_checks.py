"""
QUALITY CHECKS
--------------
Validates data quality at each medallion layer.
Runs row-count checks, null audits, uniqueness,
business rules, and cross-layer reconciliation.
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F


_passed = 0
_failed = 0


def _check(name: str, condition: bool, detail: str = "") -> None:
    global _passed, _failed
    status = "✅ PASS" if condition else "❌ FAIL"
    suffix = f"  ({detail})" if detail else ""
    print(f"  {status}  {name}{suffix}")
    if condition:
        _passed += 1
    else:
        _failed += 1


def run_quality_checks(spark: SparkSession,
                       bronze_path: str = "data/bronze",
                       silver_path: str = "data/silver",
                       gold_path:   str = "data/gold") -> None:
    global _passed, _failed
    _passed = _failed = 0

    print("=" * 55)
    print("QUALITY CHECKS — Medallion Pipeline")
    print("=" * 55)

    # ── Read layers ────────────────────────────────────
    b_orders = spark.read.parquet(f"{bronze_path}/orders")
    s_orders = spark.read.parquet(f"{silver_path}/orders_enriched")
    s_custs  = spark.read.parquet(f"{silver_path}/customers")
    g_rev    = spark.read.parquet(f"{gold_path}/revenue_by_category")
    g_trend  = spark.read.parquet(f"{gold_path}/monthly_trend")

    b_count = b_orders.count()
    s_count = s_orders.count()

    # ── Bronze Checks ──────────────────────────────────
    print("\n[Bronze] Completeness & Metadata")
    _check("Bronze orders loaded",        b_count > 0, f"{b_count:,} rows")
    _check("_ingested_at column present", "_ingested_at" in b_orders.columns)
    _check("_layer column present",       "_layer"       in b_orders.columns)
    _check("_source_file column present", "_source_file" in b_orders.columns)

    # ── Silver Checks ──────────────────────────────────
    print("\n[Silver] Deduplication & Cleanliness")
    _check("Silver has fewer rows than Bronze (deduped)",
           s_count < b_count, f"{b_count:,} → {s_count:,}")

    null_order_ids = s_orders.filter(F.col("order_id").isNull()).count()
    _check("No null order_id in Silver",    null_order_ids == 0, f"{null_order_ids} nulls")

    null_cust_ids  = s_orders.filter(F.col("customer_id").isNull()).count()
    _check("No null customer_id in Silver", null_cust_ids == 0,  f"{null_cust_ids} nulls")

    null_ts = s_orders.filter(F.col("order_ts").isNull()).count()
    _check("No null order_ts in Silver",    null_ts == 0,         f"{null_ts} nulls")

    dup_orders = s_orders.groupBy("order_id").count().filter(F.col("count") > 1).count()
    _check("No duplicate order_ids in Silver", dup_orders == 0,  f"{dup_orders} dupes")

    invalid_price = s_orders.filter(F.col("unit_price") <= 0).count()
    _check("All unit_price > 0",           invalid_price == 0, f"{invalid_price} invalid")

    invalid_qty = s_orders.filter(F.col("quantity") <= 0).count()
    _check("All quantity > 0",             invalid_qty == 0,   f"{invalid_qty} invalid")

    bad_discount = s_orders.filter(
        (F.col("discount") < 0) | (F.col("discount") > 1)
    ).count()
    _check("Discount in [0, 1]",           bad_discount == 0,  f"{bad_discount} out of range")

    bad_status = s_orders.filter(
        ~F.col("status").isin(["completed", "returned", "cancelled"])
    ).count()
    _check("All statuses valid",           bad_status == 0,    f"{bad_status} invalid")

    neg_revenue = s_orders.filter(F.col("net_revenue") < 0).count()
    _check("No negative net_revenue",      neg_revenue == 0,   f"{neg_revenue} negative")

    # Derived column: net_revenue formula check
    tolerance = s_orders.withColumn(
        "_diff",
        F.abs(
            F.col("net_revenue") -
            F.round(F.col("unit_price") * F.col("quantity") * (1 - F.col("discount")), 2)
        )
    ).filter(F.col("_diff") > 0.01).count()
    _check("net_revenue matches formula",  tolerance == 0, f"{tolerance} mismatches")

    _check("Derived column: order_year present",    "order_year"    in s_orders.columns)
    _check("Derived column: order_quarter present", "order_quarter" in s_orders.columns)
    _check("Derived column: day_of_week present",   "day_of_week"   in s_orders.columns)

    # Customer join check
    unjoined_custs = s_orders.filter(F.col("full_name").isNull()).count()
    _check("All orders have customer name (join success)",
           unjoined_custs == 0, f"{unjoined_custs} unjoined")

    # ── Gold Checks ────────────────────────────────────
    print("\n[Gold] Aggregation Validity")
    _check("Revenue by category has rows",  g_rev.count()   > 0)
    _check("Monthly trend has rows",        g_trend.count() > 0)

    gold_revenue = g_rev.agg(F.sum("net_revenue")).collect()[0][0]
    silver_revenue = s_orders.filter(
        F.col("status") == "completed"
    ).agg(F.round(F.sum("net_revenue"), 0)).collect()[0][0]
    rev_match = abs(float(gold_revenue) - float(silver_revenue)) < 1.0
    _check("Gold total revenue matches Silver",
           rev_match, f"gold={gold_revenue:,.0f}  silver={silver_revenue:,.0f}")

    neg_gold_revenue = g_rev.filter(F.col("net_revenue") < 0).count()
    _check("No negative revenue in Gold",   neg_gold_revenue == 0)

    # ── Summary ────────────────────────────────────────
    total = _passed + _failed
    print(f"\n{'=' * 55}")
    print(f"  Total : {total}   ✅ Passed : {_passed}   ❌ Failed : {_failed}")
    print(f"{'=' * 55}")


if __name__ == "__main__":
    import sys; sys.path.insert(0, ".")
    from src.spark_session import get_spark
    spark = get_spark()
    run_quality_checks(spark)
    spark.stop()
