"""
BRONZE LAYER
------------
Raw ingestion from the landing zone.
- Reads newline-delimited JSON orders + CSV reference files
- Enforces explicit schema (no schema inference)
- Adds pipeline metadata columns (_ingested_at, _source_file, _layer)
- Writes as Parquet — no cleaning yet, preserves raw fidelity
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, IntegerType, TimestampType
)
from datetime import datetime
from pathlib import Path


# ── Explicit Schemas ───────────────────────────────────
ORDERS_SCHEMA = StructType([
    StructField("order_id",       StringType(),    True),
    StructField("timestamp",      StringType(),    True),
    StructField("customer_id",    StringType(),    True),
    StructField("product_id",     StringType(),    True),
    StructField("quantity",       IntegerType(),   True),
    StructField("unit_price",     DoubleType(),    True),
    StructField("discount",       DoubleType(),    True),
    StructField("channel",        StringType(),    True),
    StructField("status",         StringType(),    True),
    StructField("payment_method", StringType(),    True),
    StructField("session_id",     StringType(),    True),
])

CUSTOMERS_SCHEMA = StructType([
    StructField("customer_id",   StringType(),  True),
    StructField("full_name",     StringType(),  True),
    StructField("city",          StringType(),  True),
    StructField("country_code",  StringType(),  True),
    StructField("age",           IntegerType(), True),
    StructField("signup_date",   StringType(),  True),
    StructField("tier",          StringType(),  True),
])

PRODUCTS_SCHEMA = StructType([
    StructField("product_id",   StringType(),  True),
    StructField("product_name", StringType(),  True),
    StructField("category",     StringType(),  True),
    StructField("unit_price",   DoubleType(),  True),
    StructField("stock_qty",    IntegerType(), True),
    StructField("supplier",     StringType(),  True),
])


def _add_metadata(df: DataFrame, source: str, layer: str = "bronze") -> DataFrame:
    return (
        df
        .withColumn("_layer",        F.lit(layer))
        .withColumn("_source_file",  F.lit(source))
        .withColumn("_ingested_at",  F.lit(datetime.utcnow().isoformat()))
    )


def ingest_bronze(spark: SparkSession,
                  landing_path: str = "data/landing",
                  bronze_path:  str = "data/bronze") -> dict[str, DataFrame]:
    print("=" * 55)
    print("BRONZE LAYER — Raw Ingestion")
    print("=" * 55)

    Path(bronze_path).mkdir(parents=True, exist_ok=True)

    # ── Orders (newline-delimited JSON) ────────────────
    print("\n📥 Ingesting orders_raw.json ...")
    orders_raw = (
        spark.read
        .schema(ORDERS_SCHEMA)
        .json(f"{landing_path}/orders_raw.json")
    )
    orders_bronze = _add_metadata(orders_raw, "orders_raw.json")
    orders_bronze.write.mode("overwrite").parquet(f"{bronze_path}/orders")
    count = orders_bronze.count()
    print(f"  ✓ {count:,} records  →  {bronze_path}/orders/")
    print(f"  ✓ Schema: {len(orders_bronze.columns)} columns")

    # ── Customers (CSV) ────────────────────────────────
    print("\n📥 Ingesting customers.csv ...")
    customers_raw = (
        spark.read
        .schema(CUSTOMERS_SCHEMA)
        .option("header", "true")
        .csv(f"{landing_path}/customers.csv")
    )
    customers_bronze = _add_metadata(customers_raw, "customers.csv")
    customers_bronze.write.mode("overwrite").parquet(f"{bronze_path}/customers")
    print(f"  ✓ {customers_bronze.count()} records  →  {bronze_path}/customers/")

    # ── Products (CSV) ─────────────────────────────────
    print("\n📥 Ingesting products.csv ...")
    products_raw = (
        spark.read
        .schema(PRODUCTS_SCHEMA)
        .option("header", "true")
        .csv(f"{landing_path}/products.csv")
    )
    products_bronze = _add_metadata(products_raw, "products.csv")
    products_bronze.write.mode("overwrite").parquet(f"{bronze_path}/products")
    print(f"  ✓ {products_bronze.count()} records  →  {bronze_path}/products/")

    # ── Bronze Summary ─────────────────────────────────
    print("\n📊 Bronze Orders — Null Audit:")
    null_counts = orders_bronze.select(
        [F.count(F.when(F.col(c).isNull(), c)).alias(c)
         for c in ORDERS_SCHEMA.fieldNames()]
    )
    null_row = null_counts.collect()[0].asDict()
    for col, cnt in null_row.items():
        if cnt > 0:
            pct = cnt / count * 100
            print(f"  {col:<20} {cnt} nulls  ({pct:.1f}%)")

    return {
        "orders":    orders_bronze,
        "customers": customers_bronze,
        "products":  products_bronze,
    }


if __name__ == "__main__":
    import sys; sys.path.insert(0, ".")
    from src.spark_session import get_spark
    spark = get_spark()
    ingest_bronze(spark)
    spark.stop()
    print("\n✅ Bronze complete.")
