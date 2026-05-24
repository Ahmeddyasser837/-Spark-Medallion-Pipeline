# ⚡ Spark Medallion Pipeline — PySpark Data Engineering Project

A production-style **Medallion Architecture** (Bronze → Silver → Gold) data pipeline built with PySpark. Ingests raw e-commerce events from a landing zone, progressively cleans and enriches the data across three layers, builds business-ready aggregated Gold tables, and runs 23 automated quality checks.

---

## 🏗️ Architecture

```
Landing Zone          Bronze              Silver               Gold
─────────────    ──────────────    ─────────────────    ──────────────────
orders.json   →  Raw Parquet    →  Cleaned & Enriched →  Revenue by Category
customers.csv →  + metadata     →  Partitioned by      →  Monthly Trend
products.csv  →  No transforms  →  year/month          →  Customer Segments (RFM)
                                                        →  Product Performance
                                                        →  Channel Analysis
```

### Layer Responsibilities

| Layer | Purpose | Key Operations |
|-------|---------|----------------|
| **Bronze** | Raw ingest, preserve fidelity | Schema enforcement, metadata columns, Parquet write |
| **Silver** | Clean & conform | Dedup, null handling, type casting, joins, derived columns, partitioning |
| **Gold** | Business aggregations | Group-by aggregations, Window functions, RFM scoring, rankings |

---

## 📂 Project Structure

```
spark_medallion/
├── pipeline.py              # Main orchestrator (run this)
├── generate_data.py         # Generates landing zone data (JSON + CSV)
├── requirements.txt
├── src/
│   ├── spark_session.py     # Shared SparkSession factory
│   ├── bronze.py            # Bronze ingestion layer
│   ├── silver.py            # Silver cleaning & enrichment
│   ├── gold.py              # Gold aggregation tables
│   └── quality_checks.py   # 23 cross-layer quality checks
├── data/
│   ├── landing/             # Raw input files (JSON + CSV)
│   ├── bronze/              # Bronze Parquet (raw + metadata)
│   ├── silver/              # Silver Parquet (partitioned by year/month)
│   └── gold/                # Gold Parquet (business tables)
└── tests/
    └── test_pipeline.py     # 12 unit tests (pytest + PySpark)
```

---

## 🚀 Getting Started

```bash
git clone https://github.com/Ahmeddyasser837/spark-medallion-pipeline.git
cd spark-medallion-pipeline

pip install -r requirements.txt

# Step 1 — Generate raw landing zone data
python generate_data.py

# Step 2 — Run the full pipeline
python pipeline.py

# Run a single layer
python pipeline.py --layer bronze
python pipeline.py --layer silver
python pipeline.py --layer gold

# Run tests
pytest tests/test_pipeline.py -v
```

---

## 🔧 Pipeline Details

### Bronze Layer
- Reads newline-delimited JSON orders (610 rows with ~4% injected nulls + duplicates)
- Reads customers and products CSV reference files
- Enforces **explicit schemas** — no inference
- Adds metadata: `_layer`, `_source_file`, `_ingested_at`
- Writes raw Parquet with zero transformations (preserves original fidelity)

### Silver Layer
- **Deduplication**: removes upstream double-sends using `row_number()` Window function
- **Null handling**: drops rows with missing order/customer IDs; imputes missing quantity = 1
- **Type casting**: parses ISO timestamps, clips discounts to [0, 1]
- **Business rules**: filters invalid statuses, prices ≤ 0
- **Standardisation**: lowercase channels/statuses, title-case names
- **Derived columns**: `net_revenue`, `gross_revenue`, `discount_amount`, `order_year`, `order_month`, `order_quarter`, `day_of_week`, `hour_of_day`
- **Joins**: enriches orders with customer and product data
- **Partitioning**: writes by `order_year` / `order_month` for query efficiency

### Gold Layer
| Table | Description |
|-------|-------------|
| `revenue_by_category` | Revenue, units, discounts, market share % per category |
| `monthly_trend` | Orders, revenue, AOV per month with trend |
| `customer_segments` | RFM scoring → Champions / Loyal / At Risk / Needs Attention |
| `product_performance` | Revenue ranking, units sold, unique buyers per product |
| `channel_analysis` | Online vs in-store vs phone breakdown with AOV + discounts |

### Quality Checks (23 checks)
- Bronze: row counts, metadata columns present
- Silver: deduplication, nulls, uniqueness, validity, formula consistency, join success
- Gold: row counts, revenue reconciliation between Silver and Gold

---

## 💡 Key Concepts Demonstrated

- Medallion Architecture (Bronze / Silver / Gold)
- PySpark DataFrame API and transformations
- Window functions (`row_number`, `dense_rank`, `sum().over()`)
- Parquet format with partition pruning
- Schema enforcement and data type casting
- Multi-dataset joins in Spark
- RFM customer segmentation
- Cross-layer data quality validation
- Modular, testable pipeline design with pytest

---

## 👨‍💻 Author

**Ahmed Yasser Abdelhady**
- GitHub: [@Ahmeddyasser837](https://github.com/Ahmeddyasser837)
- LinkedIn: [ahmed-yasser-930093252](https://www.linkedin.com/in/ahmed-yasser-930093252)
