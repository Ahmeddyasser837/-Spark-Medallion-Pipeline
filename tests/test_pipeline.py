"""
Unit Tests — Spark Medallion Pipeline
Run with: pytest tests/test_pipeline.py -v
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, IntegerType
)
import sys
sys.path.insert(0, ".")
from src.silver import _clean_orders


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder
         .appName("MedallionTests")
         .master("local[2]")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "2")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


SCHEMA = StructType([
    StructField("order_id",       StringType(),  True),
    StructField("timestamp",      StringType(),  True),
    StructField("customer_id",    StringType(),  True),
    StructField("product_id",     StringType(),  True),
    StructField("quantity",       IntegerType(), True),
    StructField("unit_price",     DoubleType(),  True),
    StructField("discount",       DoubleType(),  True),
    StructField("channel",        StringType(),  True),
    StructField("status",         StringType(),  True),
    StructField("payment_method", StringType(),  True),
    StructField("session_id",     StringType(),  True),
])


def make_df(spark, rows):
    return spark.createDataFrame(rows, schema=SCHEMA)


def base_rows():
    return [
        ("ORD001", "2024-01-10T10:00:00", "C001", "P001", 2,  999.99, 0.10, "web",      "completed", "credit_card", "S001"),
        ("ORD002", "2024-02-15T14:30:00", "C002", "P002", 1,   29.99, 0.00, "mobile_app","completed", "cash",        "S002"),
        ("ORD003", "2024-03-20T09:15:00", "C003", "P003", 3,   49.99, 0.05, "in_store",  "returned",  "debit_card",  "S003"),
    ]


class TestCleanOrders:

    def test_returns_dataframe(self, spark):
        df = make_df(spark, base_rows())
        result = _clean_orders(df)
        assert result is not None
        assert result.count() == 3

    def test_timestamp_parsed(self, spark):
        df = make_df(spark, base_rows())
        result = _clean_orders(df)
        assert "order_ts" in result.columns
        assert result.filter(F.col("order_ts").isNull()).count() == 0

    def test_derived_columns_exist(self, spark):
        df = make_df(spark, base_rows())
        result = _clean_orders(df)
        for col in ["net_revenue", "gross_revenue", "discount_amount",
                    "order_year", "order_month", "order_quarter",
                    "day_of_week", "hour_of_day"]:
            assert col in result.columns, f"Missing: {col}"

    def test_net_revenue_formula(self, spark):
        df = make_df(spark, base_rows())
        result = _clean_orders(df)
        mismatch = result.withColumn(
            "_diff",
            F.abs(
                F.col("net_revenue") -
                F.round(F.col("unit_price") * F.col("quantity") * (1 - F.col("discount")), 2)
            )
        ).filter(F.col("_diff") > 0.01).count()
        assert mismatch == 0

    def test_deduplication(self, spark):
        rows = base_rows()
        # Add exact duplicate of ORD001
        rows.append(rows[0])
        df = make_df(spark, rows)
        result = _clean_orders(df)
        assert result.filter(F.col("order_id") == "ORD001").count() == 1

    def test_drops_null_order_id(self, spark):
        rows = base_rows()
        rows.append((None, "2024-01-01T00:00:00", "C001", "P001", 1, 10.0, 0.0, "web", "completed", "cash", "S999"))
        df = make_df(spark, rows)
        result = _clean_orders(df)
        assert result.filter(F.col("order_id").isNull()).count() == 0

    def test_drops_null_customer_id(self, spark):
        rows = base_rows()
        rows.append(("ORD999", "2024-01-01T00:00:00", None, "P001", 1, 10.0, 0.0, "web", "completed", "cash", "S999"))
        df = make_df(spark, rows)
        result = _clean_orders(df)
        assert result.filter(F.col("customer_id").isNull()).count() == 0

    def test_null_quantity_imputed_to_1(self, spark):
        rows = base_rows()
        rows.append(("ORD888", "2024-01-01T00:00:00", "C001", "P001", None, 99.99, 0.0, "web", "completed", "cash", "S888"))
        df = make_df(spark, rows)
        result = _clean_orders(df)
        row = result.filter(F.col("order_id") == "ORD888").collect()
        assert len(row) == 1
        assert row[0]["quantity"] == 1

    def test_discount_clipped(self, spark):
        rows = [
            ("ORD101", "2024-01-01T00:00:00", "C001", "P001", 1, 100.0, 1.5,  "web", "completed", "cash", "S001"),
            ("ORD102", "2024-01-01T00:00:00", "C001", "P001", 1, 100.0, -0.2, "web", "completed", "cash", "S002"),
        ]
        df = make_df(spark, rows)
        result = _clean_orders(df)
        bad = result.filter((F.col("discount") < 0) | (F.col("discount") > 1)).count()
        assert bad == 0

    def test_invalid_status_dropped(self, spark):
        rows = base_rows()
        rows.append(("ORD777", "2024-01-01T00:00:00", "C001", "P001", 1, 50.0, 0.0, "web", "INVALID_STATUS", "cash", "S777"))
        df = make_df(spark, rows)
        result = _clean_orders(df)
        assert result.filter(F.col("order_id") == "ORD777").count() == 0

    def test_no_negative_revenue(self, spark):
        df = make_df(spark, base_rows())
        result = _clean_orders(df)
        assert result.filter(F.col("net_revenue") < 0).count() == 0

    def test_channel_lowercased(self, spark):
        rows = [
            ("ORD201", "2024-01-01T00:00:00", "C001", "P001", 1, 50.0, 0.0, "WEB",       "completed", "cash", "S001"),
            ("ORD202", "2024-01-01T00:00:00", "C001", "P001", 1, 50.0, 0.0, " Mobile_App","completed", "cash", "S002"),
        ]
        df = make_df(spark, rows)
        result = _clean_orders(df)
        for row in result.collect():
            assert row["channel"] == row["channel"].lower()
