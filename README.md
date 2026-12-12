# Fashion Retail Supply Chain — Databricks Data Engineering

## Project objective
Build an end-to-end medallion data pipeline for a fashion retailer using Databricks,
PySpark, Delta Lake and Databricks SQL. The pipeline combines purchase orders,
inventory snapshots, product master data and supplier master data into curated
analytics tables for supply-chain decision-making.

## Source data
Four Excel worksheets supplied for this project:

| Source | Rows | Purpose |
|---|---:|---|
| Orders | 160 | Purchase orders and delivery outcomes |
| Inventory | 50 | Stock by product and distribution centre |
| Products | 25 | Product attributes and pricing |
| Suppliers | 12 | Supplier attributes and lead times |

The source has 17 null Actual Delivery Date values in Orders. These are retained:
a missing actual delivery date is not automatically treated as an error because
open orders may not yet have been delivered. The source has no exact duplicate rows.
The Orders sheet references 24 of the 25 products; the unreferenced product is
not deleted from the product dimension.

## Architecture
- **Bronze**: source CSV ingestion with explicit schemas and ingestion metadata.
- **Silver**: standardised and deduplicated Delta tables, operational derivations,
  and data-quality checks.
- **Gold**: business-facing analytics tables for supplier performance, inventory
  health, category purchasing and order-level analytics.

## Repository
- `data/raw/`: source sheets exported to CSV.
- `notebooks/supply_chain_medallion_pipeline.py`: Databricks notebook source.
- `sql/gold_analytics.sql`: example Databricks SQL queries.
- `databricks.yml`: starter Databricks Asset Bundle job definition.
- `docs/data_dictionary.md`: source and output definitions.

## Run in Databricks
1. Create or select a Unity Catalog catalog/schema and a cluster or SQL compute.
2. Upload the four CSVs in `data/raw/` to a Unity Catalog Volume.
3. Update `RAW_PATH` in the notebook to that Volume directory.
4. Import `notebooks/supply_chain_medallion_pipeline.py` into Workspace.
5. Run the notebook from top to bottom.
6. Review the Silver data-quality results and query the Gold tables.
7. Configure a scheduled Job after validating the pipeline in your workspace.

CSV headers are normalised to snake_case to match the explicit Spark schemas.
The sample `databricks.yml` uses an existing cluster variable as a starter.
Workspace paths, catalog permissions, compute policy and job configuration must
be adapted to the target workspace.

## Data engineering decisions
- Explicit Spark schemas are used instead of schema inference.
- Source records are retained in Bronze.
- Null actual delivery dates are preserved; lateness is only calculated for
  records with an actual delivery date.
- Referential-integrity issues are surfaced as quality checks, not silently dropped.
- Gold tables are designed for downstream Power BI / Databricks SQL consumption.

