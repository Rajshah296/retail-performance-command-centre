# Lakeflow Data Engineering Solution: Standards & Naming Conventions

This document defines the strict naming conventions, directory structures, and data engineering standards for the Retail Proof of Concept (PoC) project deployed via **Databricks Asset Bundles (DAB)** and built on **Databricks Lakeflow Pipelines**.

---

## 1. General Principles

* **Casing:** All identifiers (catalogs, schemas, tables, columns, volumes, files, DAB resources) **MUST** use lowercase snake_case (`lower_snake_case`). No uppercase letters, mixed case, spaces, or hyphens (`-`) are permitted.
* **Explicitness:** Avoid non-standard or ambiguous abbreviations. Use `customer` instead of `cust`, `quantity` instead of `qty`, and `discount` instead of `disc`.
* **Reserved Words:** Avoid SQL reserved keywords (e.g., `select`, `date`, `order`, `group`, `user`, `where`) as table or column names.
* **Immutability & Idempotency:** Pipeline runs must produce identical results when re-executed over the same target window.

---

## 2. Unity Catalog Hierarchy & Object Naming

Databricks Unity Catalog follows a three-level namespace: `catalog.schema.table`.

### 2.1 Catalogs
Catalog names reflect the execution environment and project scope:
* **Pattern:** `{environment}_{project_code}_catalog`
* **Examples:**
  * `dev_retail_catalog`
  * `qa_retail_catalog`
  * `prod_retail_catalog`

### 2.2 Schemas (Databases)
Schemas correspond directly to the Medallion Architecture layers and system configurations:
* **`landing_layer`**: Unity Catalog External Volumes pointing to raw landing zones.
* **`bronze_layer`**: Raw ingest tables retaining source structure and metadata.
* **`silver_layer`**: Cleaned, conformed, validated, and normalized tables.
* **`gold_layer`**: Aggregated dimensional models (Star Schema: Facts & Dimensions).
* **`system_layer`**: Operational logs, audit tables, and Lakeflow pipeline metrics.

### 2.3 Tables and Views
Every table must be prefixed with its corresponding medallion layer name and the source name:

| Medallion Layer | source name | Prefix | Schema Name | Example Table Name |
| :--- | :--- | :--- | :--- | :--- |
| **Landing** | `kaggle_ecom` | `landing_` | `landing_layer` | *(Volume path / files)* |
| **Bronze** | `kaggle_ecom` | `bronze_kaggle_ecom_` | `bronze_layer` | `bronze_kaggle_ecom_customers` |
| **Silver** | `kaggle_ecom` | `silver_` | `silver_layer` | `silver_orders` |
| **Gold (Fact)** | `kaggle_ecom` | `gold_fact_` | `gold_layer` | `gold_fact_order_items` |
| **Gold (Dimension)** | `kaggle_ecom` | `gold_dim_` | `gold_layer` | `gold_dim_customers` |
| **Gold (Aggregate/Mart)** | `kaggle_ecom` | `gold_agg_` | `gold_layer` | `gold_agg_daily_sales_by_region` |

### 2.4 Multi-Source Handling Rules
* **Bronze Tables:** MUST include the source system abbreviation to avoid landing collisions.
  * Pattern: `bronze_{source_system}_{entity_name}`
  * Example: `bronze_pos_orders`, `bronze_shopify_orders`
* **Silver & Gold Tables:** MUST NOT include source system names in table identifiers. 
  * Source harmonization occurs during Silver transformation.
  * Lineage must be maintained via a standard column named `source_system` (string) within Silver tables.
  
---

## 3. Detailed Medallion Table Specifications

### 3.1 Bronze Layer Guidelines (`bronze_*`)
* **Purpose:** Append-only landing layer capturing raw source state.
* **Schema Enforcement:** Schema evolution allowed; schema changes must strictly preserve incoming data without dropping columns.
* **Mandatory Metadata Columns:** Every Bronze table must append the following pipeline metadata columns:
  * `_ingested_at` *(timestamp)*: UTC timestamp when the record entered the pipeline.
  * `_source_file_name` *(string)*: Name/path of the raw ingestion file.
  * `_pipeline_run_id` *(string)*: Unique Lakeflow/DAB execution run identifier.

### 3.2 Silver Layer Guidelines (`silver_*`)
* **Purpose:** Cleaned, deduplicated, and type-casted operational data.
* **Schema Enforcement:** Strict schema enforcement; null checks and data type casting applied.
* **Mandatory Metadata Columns:**
  * `_updated_at` *(timestamp)*: UTC timestamp when the record was last processed/updated in Silver.
  * `_is_deleted` *(boolean)*: Soft delete flag (defaults to `false`).

### 3.3 Gold Layer Guidelines (`gold_*`)
* **Purpose:** Business-level star schema (facts and dimensions) optimized for analytics dashboards.
* **Keys:**
  * **Surrogate Key:** `{entity_name}_sk` (e.g., `customer_sk`, `product_sk`) generated via hash or sequence.
  * **Business/Natural Key:** `{entity_name}_id` (e.g., `customer_id`, `product_id`).

---

## 4. Column Naming Conventions

* **Primary Keys:** `{entity}_id` (e.g., `order_id`, `campaign_id`).
* **Foreign Keys:** `{referenced_entity}_id` (e.g., `customer_id` inside `orders`).
* **Booleans:** Prefix with `is_`, `has_`, or `should_` (e.g., `is_active`, `has_discount`, `is_verified`).
* **Dates & Timestamps:**
  * Dates (YYYY-MM-DD): Suffixed with `_date` (e.g., `order_date`, `signup_date`).
  * Timestamps: Suffixed with `_at` or `_timestamp` (e.g., `created_at`, `dispatched_at`).
* **Monetary Values:** Standardized naming without currency symbols (e.g., `unit_price`, `subtotal_amount`, `tax_amount`, `refund_amount`).
* **Quantities & Metrics:** Clear metric terms (e.g., `quantity`, `discount_percentage`, `impression_count`, `click_count`).

---

## 5. Unity Catalog Volumes & Storage Paths

Raw files landed into cloud storage (S3/ADLS Gen2) mapped via Unity Catalog Volumes follow this structure:

**Example Volume Path:**
`/Volumes/dev_retail_catalog/landing_layer/pos_system/order_items/year=2026/month=08/day=20/`

---

## 6. Databricks Asset Bundles (DAB) Project Structure

To maintain a standard repository layout for DAB deployments, strictly adhere to the following directory hierarchy:

```text
retail_data_pipeline/
├── databricks.yml                  # Root DAB config file
├── README.md
├── .gitignore
├── bundle_configs/                 # Environment configs
│   ├── dev.yml
│   ├── qa.yml
│   └── prod.yml
├── resources/                      # DAB Job and Lakeflow pipeline definitions
│   ├── lakeflow_pipeline.yml
│   └── maintenance_jobs.yml
├── src/                            # Pipeline transformation source code
│   ├── __init__.py
│   ├── bronze/
│   │   ├── ingest_customers.py
│   │   └── ingest_orders.py
│   ├── silver/
│   │   ├── transform_customers.py
│   │   └── transform_orders.py
│   ├── gold/
│   │   ├── dim_customers.py
│   │   └── fact_orders.py
│   └── utils/
│       ├── common.py
│       └── data_quality.py
└── tests/                          # Unit and integration tests
    ├── unit/
    └── integration/