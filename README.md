# End-to-End E-Commerce Data Pipeline (Medallion Architecture)

An end-to-end Data Engineering pipeline built on **Databricks** that processes raw e-commerce data into analytics-ready Data Marts. The codebase is structured using **Object-Oriented Programming (OOP)**, **Config-Driven** principles, and **reusable table/maintenance utilities** to ensure modularity, query performance, and ease of maintenance.

## Architecture & Data Flow

The pipeline follows the **Medallion Architecture** across three distinct layers, supported by centralized table initialization and maintenance workflows running on Databricks Serverless Compute:

```text
[Landing Zone (Volumes)] 
       │
       ▼  (Auto Loader / Streaming)
[Bronze Layer]  ──► Ingests raw data with audit metadata (_file_name, _processing_time)
       │
       ▼  (Incremental Load, Data Cleaning, Validation & Quarantine)
[Silver Layer]  ──► Processes only new Bronze records (watermark on _processing_time),
       │            performs data quality checks (Nulls/Duplicates), routes invalid records to Quarantine,
       │            upserts clean data into a Star Schema (Fact & Dimension tables),
       │            and applies Delta optimization features (Liquid Clustering & Deletion Vectors)
       ▼  (Business Logic, Join & Aggregation)
[Gold Layer]    ──► Builds business-level Data Marts ready for BI and analytical reporting
       │
       ▼  (Scheduled / On-Demand Maintenance)
[Maintenance]   ──► Runs OPTIMIZE (compaction & clustering layout) and VACUUM on Silver tables
```

## Tech Stack & Tools

- **Platform:** Databricks (Unity Catalog, Volumes, Lakeflow Jobs)
- **Processing Engine:** Apache Spark (PySpark, Structured Streaming / Auto Loader)
- **Storage Format:** Delta Lake (MERGE, Liquid Clustering, Deletion Vectors, Compaction, Vacuum)
- **Language & Design:** Python (`@dataclass`, OOP, Modular Scripts & Shared Utilities), SQL
- **Deployment & Testing:** Databricks Asset Bundles (`databricks.yml`), pytest, GitHub Actions

## Key Highlights

- **Metadata & Config-Driven Framework:** Decouples table configurations (schemas, primary keys, file paths) from core transformation logic in a central `config_table`, making it easy to onboard new tables without duplicating code. Silver and Gold tables are both initialized from the schemas registered there, and Gold outputs are selected and cast to their registered schema before loading.
- **Modular & OOP Design:** Encapsulates layer-specific logic into dedicated Python classes (`bronzeLayer`, `silverLayer`, `goldLayer`) alongside shared table/maintenance utilities in `src/`, separated from execution notebooks for cleaner code organization.
- **Incremental Silver Processing:** Tracks the last processed Bronze `_processing_time` per table in a `silver_watermark` table, so each run only validates and upserts newly ingested records. Each bad record is quarantined once, and corrected records arriving in later loads are applied as updates through `MERGE`.
- **Delta Lake Optimization (`Liquid Clustering` & `Deletion Vectors`):** Applies `CLUSTER BY` on the fact tables' foreign keys used in Gold joins (`fact_sales.product_id`, `fact_orders.customer_id`) to improve join performance and data skipping without rigid partitioning or Z-order overhead, paired with `delta.enableDeletionVectors` to handle row-level updates from `MERGE` cleanly before compaction.
- **Dedicated Table Maintenance Workflow:** Separates periodic `OPTIMIZE` and `VACUUM` operations into a dedicated maintenance notebook (`delta_maintenance_nb`) targeting the Silver tables, which receive incremental `MERGE` upserts, to balance read/join performance, storage cleanup, and compute cost.
- **Automated Data Quality & Quarantine:** Implements validation rules in the Silver layer to catch null keys and duplicate records, isolating bad data with its failure reasons into a dedicated `quarantine_layer` schema before loading clean data.
- **On-Demand Data Loading:** Optimizes resource usage in the Gold layer by loading only the specific Silver tables required for each individual Data Mart transformation.
- **Orchestration & CI:** Defines the Bronze → Silver → Gold job as code with Databricks Asset Bundles, and runs PySpark unit tests for the Silver data quality logic on pushes and pull requests to `main` through GitHub Actions.

## Data Models

### 1. Silver Layer (Star Schema)
- **Dimensions:** `dim_customers`, `dim_products`
- **Facts:** `fact_orders`, `fact_sales`

### 2. Gold Layer (Data Marts)
- **`sales_item` (Wide Table):** Granular, item-level sales records joined with product, customer, and sales channel attributes for detailed revenue, discount, and profit analysis.
- **`product_performance` (Wide Table):** Item-level sales enriched with product attributes (unit price, cost, rating, supplier), ready for product-level performance analysis.
- **`monthly_summary` (Aggregated Summary):** Monthly customer purchasing behavior tracking total orders, item quantities, net spend, and total profit per customer.

## Future Improvements

- Extend the Silver data quality rules with type validation (`try_cast`) and Auto Loader `_rescued_data` checks so malformed values are quarantined instead of cast to null.
- Carry source lineage (`_file_name`, detection time) into the quarantine tables.
- Schedule the maintenance notebook as its own job in the bundle.
