"""
GOLD LAYER
----------
Produces business-ready aggregated tables from Silver:

  gold_revenue_by_category   — Revenue KPIs per product category
  gold_monthly_trend         — Monthly revenue + order trends
  gold_customer_segments     — Customer lifetime value + RFM segments
  gold_product_performance   — Top products by revenue and volume
  gold_channel_analysis      — Channel breakdown with AOV and discount stats
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import Window
from pathlib import Path


def _write_gold(df: DataFrame, path: str, name: str) -> None:
    df.write.mode("overwrite").parquet(path)
    print(f"  ✓ {name:<35} {df.count():>5} rows  →  {path}")


def build_gold(spark: SparkSession,
               silver_path: str = "data/silver",
               gold_path:   str = "data/gold") -> dict[str, DataFrame]:
    print("=" * 55)
    print("GOLD LAYER — Business Aggregations")
    print("=" * 55)

    Path(gold_path).mkdir(parents=True, exist_ok=True)

    # Load silver (completed orders only for revenue metrics)
    orders = (
        spark.read.parquet(f"{silver_path}/orders_enriched")
        .filter(F.col("status") == "completed")
    )
    all_orders = spark.read.parquet(f"{silver_path}/orders_enriched")

    print(f"\n  Completed orders loaded : {orders.count():,}")
    print(f"  All orders loaded       : {all_orders.count():,}\n")

    # ── 1. Revenue by Category ─────────────────────────
    rev_category = (
        orders
        .groupBy("category")
        .agg(
            F.count("order_id")                          .alias("total_orders"),
            F.sum("quantity")                            .alias("total_units_sold"),
            F.round(F.sum("gross_revenue"),    2)        .alias("gross_revenue"),
            F.round(F.sum("net_revenue"),      2)        .alias("net_revenue"),
            F.round(F.sum("discount_amount"),  2)        .alias("total_discounts"),
            F.round(F.avg("net_revenue"),      2)        .alias("avg_order_value"),
            F.round(F.avg("discount") * 100,   1)        .alias("avg_discount_pct"),
        )
        .withColumn(
            "revenue_share_pct",
            F.round(
                F.col("net_revenue") /
                F.sum("net_revenue").over(Window.partitionBy()) * 100, 1
            )
        )
        .orderBy(F.desc("net_revenue"))
    )

    # ── 2. Monthly Revenue Trend ───────────────────────
    monthly_trend = (
        orders
        .groupBy("order_year", "order_month")
        .agg(
            F.count("order_id")                          .alias("orders"),
            F.sum("quantity")                            .alias("units_sold"),
            F.round(F.sum("net_revenue"),      2)        .alias("net_revenue"),
            F.round(F.avg("net_revenue"),      2)        .alias("avg_order_value"),
            F.countDistinct("customer_id")               .alias("unique_customers"),
        )
        .withColumn(
            "month_label",
            F.concat(F.col("order_year"), F.lit("-"),
                     F.lpad(F.col("order_month").cast("string"), 2, "0"))
        )
        .orderBy("order_year", "order_month")
    )

    # ── 3. Customer Segments (RFM-lite) ────────────────
    # Recency: days since last order  |  Frequency: # orders  |  Monetary: total spend
    max_date = orders.agg(F.max("order_date")).collect()[0][0]

    rfm = (
        orders
        .groupBy("customer_id", "full_name", "city", "tier")
        .agg(
            F.datediff(F.lit(max_date), F.max("order_date")).alias("recency_days"),
            F.count("order_id")                            .alias("frequency"),
            F.round(F.sum("net_revenue"), 2)               .alias("monetary"),
            F.round(F.avg("net_revenue"), 2)               .alias("avg_order_value"),
            F.max("order_date")                            .alias("last_order_date"),
        )
    )

    # Score each dimension 1–3, combine into segment label
    rfm = (
        rfm
        .withColumn("r_score",
            F.when(F.col("recency_days")  <= 30,  3)
             .when(F.col("recency_days")  <= 90,  2)
             .otherwise(1))
        .withColumn("f_score",
            F.when(F.col("frequency") >= 70, 3)
             .when(F.col("frequency") >= 40, 2)
             .otherwise(1))
        .withColumn("m_score",
            F.when(F.col("monetary") >= 50000, 3)
             .when(F.col("monetary") >= 20000, 2)
             .otherwise(1))
        .withColumn("rfm_total",
            F.col("r_score") + F.col("f_score") + F.col("m_score"))
        .withColumn("segment",
            F.when(F.col("rfm_total") >= 8, "Champions")
             .when(F.col("rfm_total") >= 6, "Loyal Customers")
             .when(F.col("rfm_total") >= 4, "At Risk")
             .otherwise("Needs Attention"))
        .orderBy(F.desc("monetary"))
    )

    # ── 4. Product Performance ─────────────────────────
    product_perf = (
        orders
        .groupBy("product_id", "product_name", "category", "supplier")
        .agg(
            F.count("order_id")                      .alias("total_orders"),
            F.sum("quantity")                        .alias("total_units_sold"),
            F.round(F.sum("net_revenue"),   2)       .alias("net_revenue"),
            F.round(F.avg("unit_price"),    2)       .alias("avg_unit_price"),
            F.round(F.avg("discount")*100,  1)       .alias("avg_discount_pct"),
            F.countDistinct("customer_id")           .alias("unique_buyers"),
        )
        .withColumn(
            "rank_by_revenue",
            F.dense_rank().over(Window.orderBy(F.desc("net_revenue")))
        )
        .orderBy("rank_by_revenue")
    )

    # ── 5. Channel Analysis ────────────────────────────
    channel = (
        all_orders
        .groupBy("channel", "status")
        .agg(
            F.count("order_id")                      .alias("orders"),
            F.round(F.sum("net_revenue"),   2)       .alias("net_revenue"),
            F.round(F.avg("net_revenue"),   2)       .alias("avg_order_value"),
            F.round(F.avg("discount")*100,  1)       .alias("avg_discount_pct"),
        )
        .orderBy("channel", "status")
    )

    # ── Write Gold ─────────────────────────────────────
    print("💾 Writing Gold tables:")
    _write_gold(rev_category,  f"{gold_path}/revenue_by_category",  "revenue_by_category")
    _write_gold(monthly_trend, f"{gold_path}/monthly_trend",         "monthly_trend")
    _write_gold(rfm,           f"{gold_path}/customer_segments",     "customer_segments")
    _write_gold(product_perf,  f"{gold_path}/product_performance",   "product_performance")
    _write_gold(channel,       f"{gold_path}/channel_analysis",      "channel_analysis")

    return {
        "revenue_by_category": rev_category,
        "monthly_trend":       monthly_trend,
        "customer_segments":   rfm,
        "product_performance": product_perf,
        "channel_analysis":    channel,
    }


if __name__ == "__main__":
    import sys; sys.path.insert(0, ".")
    from src.spark_session import get_spark
    spark = get_spark()
    build_gold(spark)
    spark.stop()
    print("\n✅ Gold complete.")
