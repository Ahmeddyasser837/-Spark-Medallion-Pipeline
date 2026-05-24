"""
SPARK MEDALLION PIPELINE — MAIN RUNNER
---------------------------------------
Orchestrates: Landing → Bronze → Silver → Gold → Quality Checks

Usage:
  python pipeline.py
  python pipeline.py --layer bronze
  python pipeline.py --layer silver
  python pipeline.py --layer gold
  python pipeline.py --skip-checks
"""

import sys
import time
import argparse
from datetime import datetime

sys.path.insert(0, ".")

from src.spark_session  import get_spark
from src.bronze         import ingest_bronze
from src.silver         import transform_silver
from src.gold           import build_gold
from src.quality_checks import run_quality_checks


def run(layer: str = "all", skip_checks: bool = False) -> None:
    total_start = time.time()

    print("\n" + "⚡ " * 18)
    print("  SPARK MEDALLION PIPELINE — Starting")
    print(f"  {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("⚡ " * 18 + "\n")

    spark = get_spark("MedallionPipeline")

    try:
        if layer in ("all", "bronze"):
            t = time.time()
            ingest_bronze(spark)
            print(f"\n⏱  Bronze : {time.time() - t:.1f}s\n")

        if layer in ("all", "silver"):
            t = time.time()
            transform_silver(spark)
            print(f"\n⏱  Silver : {time.time() - t:.1f}s\n")

        if layer in ("all", "gold"):
            t = time.time()
            build_gold(spark)
            print(f"\n⏱  Gold   : {time.time() - t:.1f}s\n")

        if not skip_checks and layer == "all":
            t = time.time()
            run_quality_checks(spark)
            print(f"\n⏱  Checks : {time.time() - t:.1f}s\n")

        # ── Gold Summary ───────────────────────────────
        if layer in ("all", "gold"):
            print("\n" + "=" * 55)
            print("📊 GOLD LAYER PREVIEW")
            print("=" * 55)

            print("\n🏷️  Revenue by Category:")
            spark.read.parquet("data/gold/revenue_by_category").show(truncate=False)

            print("📈 Monthly Trend (first 6 months):")
            spark.read.parquet("data/gold/monthly_trend") \
                .select("month_label", "orders", "net_revenue", "avg_order_value") \
                .orderBy("order_year", "order_month").show(6, truncate=False)

            print("🏆 Top 5 Products by Revenue:")
            spark.read.parquet("data/gold/product_performance") \
                .select("rank_by_revenue", "product_name", "category",
                        "total_orders", "net_revenue") \
                .orderBy("rank_by_revenue").show(5, truncate=False)

            print("👥 Customer Segments:")
            spark.read.parquet("data/gold/customer_segments") \
                .select("full_name", "tier", "frequency", "monetary", "segment") \
                .orderBy("segment").show(truncate=False)

            print("📡 Channel Analysis (completed orders):")
            spark.read.parquet("data/gold/channel_analysis") \
                .filter("status = 'completed'") \
                .select("channel", "orders", "net_revenue", "avg_order_value") \
                .orderBy("channel").show(truncate=False)

    finally:
        spark.stop()

    elapsed = time.time() - total_start
    print(f"{'=' * 55}")
    print(f"  ✅  PIPELINE COMPLETE — {elapsed:.1f}s total")
    print(f"{'=' * 55}\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Spark Medallion Pipeline")
    parser.add_argument("--layer",        default="all",
                        choices=["all", "bronze", "silver", "gold"],
                        help="Run a specific layer only")
    parser.add_argument("--skip-checks",  action="store_true",
                        help="Skip quality checks")
    args = parser.parse_args()
    run(layer=args.layer, skip_checks=args.skip_checks)
