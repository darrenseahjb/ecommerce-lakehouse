# Olist E-Commerce Data Platform

End-to-end PySpark pipeline on the [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) — ~100k orders across 9 CSV files. Raw data lands as Delta tables, gets cleaned and joined, then aggregates into three analytical outputs:

- **seller_performance** — 3,095 sellers ranked by revenue, with avg review score and late delivery rate
- **order_funnel** — order counts by status; 97.6% of orders reach `delivered`
- **delivery_sla** — avg delivery days and late % by customer state × product category

A Structured Streaming pipeline processes 500 order events through 1-hour windows with watermark. Notebook 05 runs Delta Lake operations on the live tables: full transaction history, time travel, file compaction with ZORDER, incremental upserts via MERGE, and VACUUM.

---

## Architecture

<div align="center">

<img src="docs/architecture.svg" alt="Pipeline: Raw CSVs → Bronze → Silver → Gold, with Streaming and Delta Advanced running on Silver/Gold" width="640"/>

</div>

- **Raw → Bronze**: 9 CSVs loaded into Delta as-is. Null-rate check + blocking assertions on primary key columns.
- **Bronze → Silver**: timestamps recast with `try_to_timestamp` (tolerates dirty data), dimension joins, `delivery_days` and `is_late` derived.
- **Silver → Gold**: window-ranked seller revenue, funnel share by status, late delivery % by state and category.
- **Streaming**: 500-event JSON feed → `withWatermark` → 1-hour window aggregation → Delta sink.
- **Delta Advanced**: `DESCRIBE HISTORY`, time travel by version and timestamp, `OPTIMISE`+`ZORDER`, `mergeSchema` evolution, MERGE upsert, VACUUM dry run.

---

## Notebooks

File | What it does |
|---|---|
| `00_setup.ipynb` | Install dependencies, mount Google Drive, verify CSVs |
| `01_bronze.ipynb` | Ingest 9 CSVs → Delta; null-rate QC + blocking primary key assertions |
| `02_silver.ipynb` | Timestamp casting, dimension joins, `delivery_days` / `is_late` |
| `03_gold.ipynb` | `seller_performance` (window rank), `order_funnel`, `delivery_sla` |
| `04_streaming.ipynb` | 500-event JSON feed → watermark → 1-hour windows → Delta sink |
| `05_delta_advanced.ipynb` | Transaction log, time travel, OPTIMISE+ZORDER, MERGE, schema evolution, VACUUM |

---

## Stack

| Component | Tool |
|---|---|
| Processing | PySpark 4.0.0 |
| Storage | Delta Lake 4.0.0 |
| Platform | Google Colab + Google Drive |


---

## Dataset

| Table | Rows |
|---|---|
| olist_orders_dataset | 99,441 |
| olist_order_items_dataset | 112,650 |
| olist_order_payments_dataset | 103,886 |
| olist_order_reviews_dataset | 104,162 |
| olist_customers_dataset | 99,441 |
| olist_products_dataset | 32,951 |
| olist_sellers_dataset | 3,095 |
| olist_geolocation_dataset | 1,000,163 |
| product_category_name_translation | 71 |

---

## Running

1. Download the Olist CSVs from Kaggle and upload to `MyDrive/olist/raw/` in Google Drive
2. Open each notebook in [Google Colab](https://colab.research.google.com)
3. Run in order: `00` → `01` → `02` → `03` → `04` → `05`