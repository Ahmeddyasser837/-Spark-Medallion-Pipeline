"""
SILVER LAYER
------------
Cleans and conforms Bronze data:
- Deduplicates orders (upstream double-sends)
- Parses & validates timestamps
- Drops / imputes nulls
- Enforces business rules (price > 0, valid status, etc.)
- Standardises string fields
- Adds derived columns (revenue, year/month/quarter)
- Joins orders with customers and products (conformed dataset)
- Writes partitioned Parquet by year + month
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import Window
from pathlib import Path

VALID_STATUSES  = ["completed", "returned", "cancelled"]
VALID_CHANNELS  = ["mobile_app", "web", "in_store", "phone"]
VALID_PAYMENTS  = ["credit_card", "debit_card", "cash", "digital_wallet"]


def _clean_orders(df: DataFrame) -> DataFrame:
    """Clean raw orders DataFrame."""

    # Parse timestamp
    df = df.withColumn(
        "order_ts",
        F.to_timestamp(F.col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss")
    )

    # Drop rows with nulls in critical fields
    df = df.dropna(subset=["order_id", "customer_id", "product_id", "order_ts"])

    # Deduplicate — keep first occurrence per order_id
    w = Window.partitionBy("order_id").orderBy("order_ts")
    df = (
        df.withColumn("_rn", F.row_number().over(w))
          .filter(F.col("_rn") == 1)
          .drop("_rn")
    )

    # Impute missing quantity with 1
    df = df.withColumn(
        "quantity",
        F.when(F.col("quantity").isNull(), 1).otherwise(F.col("quantity"))
    )

    # Clip discount to [0, 1]
    df = df.withColumn("discount", F.col("discount").cast("double"))
    df = df.withColumn(
        "discount",
        F.when(F.col("discount") < 0, 0.0)
         .when(F.col("discount") > 1, 1.0)
         .otherwise(F.col("discount"))
    )

    # Filter invalid business rules
    df = df.filter(F.col("unit_price") > 0)
    df = df.filter(F.col("quantity")   > 0)
    df = df.filter(F.col("status").isin(VALID_STATUSES))

    # Standardise strings
    df = df.withColumn("channel",        F.lower(F.trim(F.col("channel"))))
    df = df.withColumn("status",         F.lower(F.trim(F.col("status"))))
    df = df.withColumn("payment_method", F.lower(F.trim(F.col("payment_method"))))

    # Derived columns
    df = df.withColumn(
        "gross_revenue",
        F.round(F.col("unit_price") * F.col("quantity"), 2)
    )
    df = df.withColumn(
        "net_revenue",
        F.round(F.col("unit_price") * F.col("quantity") * (1 - F.col("discount")), 2)
    )
    df = df.withColumn(
        "discount_amount",
        F.round(F.col("gross_revenue") - F.col("net_revenue"), 2)
    )
    df = df.withColumn("order_year",    F.year("order_ts"))
    df = df.withColumn("order_month",   F.month("order_ts"))
    df = df.withColumn("order_quarter", F.quarter("order_ts"))
    df = df.withColumn("order_date",    F.to_date("order_ts"))
    df = df.withColumn("day_of_week",   F.date_format("order_ts", "EEEE"))
    df = df.withColumn("hour_of_day",   F.hour("order_ts"))

    # Drop raw metadata cols before silver
    return df.drop("timestamp", "_layer", "_source_file", "_ingested_at")


def transform_silver(spark: SparkSession,
                     bronze_path: str = "data/bronze",
                     silver_path: str = "data/silver") -> dict[str, DataFrame]:
    print("=" * 55)
    print("SILVER LAYER — Clean & Conform")
    print("=" * 55)

    Path(silver_path).mkdir(parents=True, exist_ok=True)

    # ── Read Bronze ────────────────────────────────────
    orders_b    = spark.read.parquet(f"{bronze_path}/orders")
    customers_b = spark.read.parquet(f"{bronze_path}/customers")
    products_b  = spark.read.parquet(f"{bronze_path}/products")

    raw_count = orders_b.count()
    print(f"\n  Bronze orders loaded : {raw_count:,}")

    # ── Clean Orders ───────────────────────────────────
    print("\n🧹 Cleaning orders...")
    orders_clean = _clean_orders(orders_b)
    clean_count  = orders_clean.count()
    dropped      = raw_count - clean_count
    print(f"  ✓ Deduplication + validation complete")
    print(f"  ✓ Rows before : {raw_count:,}  →  after : {clean_count:,}  (dropped {dropped})")

    # ── Clean Customers ────────────────────────────────
    print("\n🧹 Cleaning customers...")
    customers_clean = (
        customers_b
        .withColumn("full_name",   F.initcap(F.trim(F.col("full_name"))))
        .withColumn("city",        F.initcap(F.trim(F.col("city"))))
        .withColumn("tier",        F.lower(F.trim(F.col("tier"))))
        .withColumn("signup_date", F.to_date(F.col("signup_date"), "yyyy-MM-dd"))
        .drop("_layer", "_source_file", "_ingested_at")
    )

    # ── Clean Products ─────────────────────────────────
    print("\n🧹 Cleaning products...")
    products_clean = (
        products_b
        .withColumn("product_name", F.initcap(F.trim(F.col("product_name"))))
        .withColumn("category",     F.initcap(F.trim(F.col("category"))))
        .drop("_layer", "_source_file", "_ingested_at")
    )

    # ── Enriched Orders (join customers + products) ────
    print("\n🔗 Enriching orders with customer and product data...")
    orders_enriched = (
        orders_clean
        .join(
            customers_clean.select(
                "customer_id", "full_name", "city", "country_code", "age", "tier"
            ),
            on="customer_id", how="left"
        )
        .join(
            products_clean.select(
                "product_id", "product_name", "category", "stock_qty", "supplier"
            ),
            on="product_id", how="left"
        )
    )

    # ── Write Silver ───────────────────────────────────
    print("\n💾 Writing Silver Parquet (partitioned by year/month)...")

    (orders_enriched
     .write
     .mode("overwrite")
     .partitionBy("order_year", "order_month")
     .parquet(f"{silver_path}/orders_enriched"))
    print(f"  ✓ orders_enriched  →  {silver_path}/orders_enriched/")

    customers_clean.write.mode("overwrite").parquet(f"{silver_path}/customers")
    print(f"  ✓ customers        →  {silver_path}/customers/")

    products_clean.write.mode("overwrite").parquet(f"{silver_path}/products")
    print(f"  ✓ products         →  {silver_path}/products/")

    # ── Silver Stats ───────────────────────────────────
    print("\n📊 Silver Orders — Quick Stats:")
    orders_enriched.select(
        F.count("order_id").alias("total_orders"),
        F.round(F.sum("net_revenue"), 2).alias("total_revenue"),
        F.round(F.avg("net_revenue"), 2).alias("avg_order_value"),
        F.round(F.avg("discount") * 100, 1).alias("avg_discount_pct"),
    ).show(truncate=False)

    return {
        "orders":    orders_enriched,
        "customers": customers_clean,
        "products":  products_clean,
    }


if __name__ == "__main__":
    import sys; sys.path.insert(0, ".")
    from src.spark_session import get_spark
    spark = get_spark()
    transform_silver(spark)
    spark.stop()
    print("✅ Silver complete.")
