# medallion-lakehouse-etl

Production-style **Bronze -> Silver -> Gold Medallion Lakehouse** ETL pipeline built with **Python, PySpark, Spark SQL, and Parquet/Delta-compatible storage**. Designed for local reproducibility and seamless deployment to **Azure Databricks + ADLS Gen2 (`abfss://`)** without changing business logic.

> **Live Observability Dashboard**: [https://yashsudheerdixit.github.io/medallion-lakehouse-etl/](https://yashsudheerdixit.github.io/medallion-lakehouse-etl/) *(static dashboard exported from `gold/` and `quarantine/` Parquet outputs via `python -m src.export_dashboard_data`)*

---

## Architecture

```mermaid
flowchart LR
    subgraph Raw["Raw Landing Zone (data/raw/)"]
        R1["orders.jsonl"]
        R2["customers.csv"]
        R3["products.csv"]
    end

    subgraph Bronze["Bronze Layer (data/bronze/)"]
        B1["orders (Parquet)<br/>+ _ingested_at, _source_file, _batch_date"]
        B2["customers (Parquet)<br/>+ audit metadata"]
        B3["products (Parquet)<br/>+ audit metadata"]
    end

    subgraph Silver["Silver Layer (data/silver/)"]
        S1["orders<br/>Explicit schema, standardized,<br/>ROW_NUMBER() dedup, FK verified"]
        S2["customers<br/>Explicit schema, normalized text,<br/>ROW_NUMBER() dedup"]
        S3["products<br/>Explicit schema, currency cleaned,<br/>ROW_NUMBER() dedup"]
    end

    subgraph Quarantine["Quarantine Zone (data/quarantine/)"]
        Q1["Invalid / Orphaned Records<br/>+ explicit error_reason"]
    end

    subgraph Gold["Gold Layer (data/gold/)"]
        G1["dim_customers (SCD Type 2)<br/>customer_sk, effective_from/to, is_current"]
        G2["dim_products (Type 1)<br/>product_sk"]
        G3["fact_orders<br/>Point-in-time SK joins"]
        M1["mart_daily_revenue"]
        M2["mart_data_quality_summary"]
    end

    R1 --> B1
    R2 --> B2
    R3 --> B3

    B1 --> S1
    B2 --> S2
    B3 --> S3

    B1 -.->|"Null PK, <=0 price,<br/>bad date, orphan FK"| Q1
    B2 -.->|"Null PK, bad email/date"| Q1
    B3 -.->|"Null PK, <=0 price/date"| Q1

    S2 --> G1
    S3 --> G2
    S1 --> G3
    G1 --> G3
    G2 --> G3
    G3 --> M1
    B1 & S1 & Q1 --> M2
```

---

## Key Engineering Highlights

- **Pluggable Storage (`src/config.py`)**: Switches cleanly between local filesystem (`data/`) and Azure Data Lake Storage Gen2 (`abfss://container@account.dfs.core.windows.net/...`) via environment variables (`.env.example`), plus `parquet` or `delta` table format support.
- **Schema Drift Resilience (`src/pipeline/bronze.py`)**: Ingests raw JSONL with `primitivesAsString=true` and `PERMISSIVE` mode, preserving unexpected upstream drift columns (e.g., `debug_trace_id`, `legacy_crm_segment`) in Bronze Parquet with audit metadata (`_ingested_at`, `_source_file`, `_batch_date`).
- **Explicit Contracts & Quarantine Routing (`src/pipeline/silver.py`)**: Enforces explicit PySpark `StructType` schemas, normalizes timestamps/currency/country/segment values, deduplicates using Spark SQL `ROW_NUMBER()` (`sql/deduplicate_orders.sql`), checks referential integrity against Silver dimensions, and routes invalid records to `data/quarantine/` with explicit `error_reason` values rather than silently dropping data.
- **SCD Type 2 & Point-in-Time Fact Linking (`src/pipeline/gold.py`, `sql/dim_customers_scd2.sql`)**: Tracks customer attribute changes over time (`record_hash`, `LAG()`, `LEAD()`, `effective_from`, `effective_to`, `is_current`) and links `fact_orders` to the customer surrogate key (`customer_sk`) active at `order_timestamp`.
- **Idempotent Batch Re-runs**: Uses `spark.sql.sources.partitionOverwriteMode=dynamic` on partitioned tables (`_batch_date` / `batch_date`) and deterministic Gold rebuilds so re-running any batch date produces identical row counts with zero duplicates.
- **Engineering Rigor**: Structured JSON logging with stage timings, `pytest` suite using a local `SparkSession` fixture, `ruff` linting, `Makefile` targets, and GitHub Actions CI (`.github/workflows/ci.yml`).

---

## Project Structure

```text
medallion-lakehouse-etl/
├── .github/workflows/ci.yml
├── sql/
│   ├── deduplicate_orders.sql
│   ├── dim_customers_scd2.sql
│   ├── mart_daily_revenue.sql
│   └── mart_data_quality_summary.sql
├── src/
│   ├── config.py
│   ├── generate_data.py
│   ├── logging_utils.py
│   └── pipeline/
│       ├── spark_session.py
│       ├── bronze.py
│       ├── silver.py
│       ├── gold.py
│       └── run_pipeline.py
├── tests/
│   ├── conftest.py
│   ├── test_bronze.py
│   ├── test_silver.py
│   ├── test_gold.py
│   └── test_pipeline_e2e.py
├── .env.example
├── Makefile
├── pyproject.toml
└── README.md
```

---

## Quickstart (Local)

Prerequisites: **Python 3.10–3.13** and **Java 17** (required for local PySpark).

```bash
# 1. Create and activate a virtual environment
python -m venv .venv
# Linux / macOS:
source .venv/bin/activate
# Windows PowerShell:
# .\.venv\Scripts\Activate.ps1

# 2. Install package and dev tools (pytest, ruff)
make install

# 3. Generate synthetic messy multi-day dataset (10,000+ rows across 3 batch dates)
make generate

# 4. Run the full Bronze -> Silver -> Gold pipeline across all batches
make run-all
# Or run a single batch date:
python -m src.pipeline.run_pipeline --batch-date 2026-12-01

# 5. Run linting and unit/integration tests
make lint
make test
```

---

## Deploying to Azure Databricks & ADLS Gen2

1. Copy `.env.example` or configure Databricks cluster environment variables / Secrets:
   ```env
   STORAGE_BACKEND=adls
   TABLE_FORMAT=delta
   ADLS_ACCOUNT_NAME=yourstorageaccount
   ADLS_CONTAINER_NAME=lakehouse
   ADLS_BASE_PATH=medallion
   DATABRICKS_MANAGED_IDENTITY=true
   ```
   *(For Service Principal OAuth outside Unity Catalog / Managed Identity, set `DATABRICKS_MANAGED_IDENTITY=false` and provide `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, and `AZURE_CLIENT_SECRET`.)*
2. Upload raw files to `abfss://lakehouse@yourstorageaccount.dfs.core.windows.net/medallion/raw/YYYY-MM-DD/`.
3. Trigger `python -m src.pipeline.run_pipeline --batch-date <YYYY-MM-DD>` as a Databricks Python Wheel or Job task — the exact same Spark codebase executes against ADLS Gen2 without business-logic changes.

---

## Sample Data Quality Metrics Output (`mart_data_quality_summary`)

Running `make generate` followed by `make run-all` across `2026-12-01` .. `2026-12-03` (14,015 total raw records) produces the following `gold/mart_data_quality_summary` output:

```text
+----------+---------+-----------+-----------+---------------+-------------------+-------------+-------------------+-------------------+
|batch_date|entity   |bronze_rows|silver_rows|quarantine_rows|dedup_filtered_rows|pass_rate_pct|quarantine_rate_pct|top_error_reason   |
+----------+---------+-----------+-----------+---------------+-------------------+-------------+-------------------+-------------------+
|2026-12-01|customers|1620       |1500       |60             |60                 |92.59        |3.70               |INVALID_TIMESTAMP  |
|2026-12-01|orders   |3469       |3245       |179            |45                 |93.54        |5.16               |INVALID_TIMESTAMP  |
|2026-12-01|products |371        |350        |21             |0                  |94.34        |5.66               |INVALID_TIMESTAMP  |
|2026-12-02|customers|540        |475        |20             |45                 |87.96        |3.70               |INVALID_TIMESTAMP  |
|2026-12-02|orders   |3577       |3346       |185            |46                 |93.54        |5.17               |MISSING_PRIMARY_KEY|
|2026-12-02|products |106        |100        |6              |0                  |94.34        |5.66               |INVALID_TIMESTAMP  |
|2026-12-03|customers|540        |491        |20             |29                 |90.93        |3.70               |INVALID_TIMESTAMP  |
|2026-12-03|orders   |3686       |3448       |190            |48                 |93.54        |5.15               |INVALID_UNIT_PRICE |
|2026-12-03|products |106        |100        |6              |0                  |94.34        |5.66               |INVALID_TIMESTAMP  |
+----------+---------+-----------+-----------+---------------+-------------------+-------------+-------------------+-------------------+
```

### Cumulative Layer Row Counts

| Layer | Table | Row Count |
| :--- | :--- | ---: |
| **Bronze** | `customers` | 2,700 |
| **Bronze** | `products` | 583 |
| **Bronze** | `orders` | 10,732 |
| **Silver** | `customers` | 2,466 |
| **Silver** | `products` | 550 |
| **Silver** | `orders` | 10,039 |
| **Quarantine** | `customers` | 100 |
| **Quarantine** | `products` | 33 |
| **Quarantine** | `orders` | 554 |
| **Gold** | `dim_customers` (SCD2) | 2,466 |
| **Gold** | `dim_products` | 550 |
| **Gold** | `fact_orders` | 10,039 |
| **Gold** | `mart_daily_revenue` | 48 |
| **Gold** | `mart_data_quality_summary` | 9 |

