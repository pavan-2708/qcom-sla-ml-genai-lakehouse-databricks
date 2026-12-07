# Quick-Commerce 10-Min Delivery SLA, MLflow & GenAI Lakehouse (Databricks)

An end-to-end **Streaming Data Engineering, Machine Learning, and Generative AI** project built 100% on **Databricks Free Edition (Serverless)** using **PySpark Structured Streaming**, **Auto Loader (`cloudFiles`)**, **Delta Lake**, **Unity Catalog**, **MLflow**, **Databricks SQL AI Functions**, **Lakeflow Jobs**, and **AI/BI Dashboards**.

---

## Architecture Overview

```text
Unity Catalog Volumes (/Volumes/workspace/qcom_landing/raw_events/)
   ├── orders/*.json       (Nested item arrays + dirty records)
   ├── rider_pings/*.json  (Milestone events + late/duplicate pings)
   ├── inventory/*.json    (Dark-store SKU snapshots + stockouts)
   └── feedback/*.json     (Unstructured customer delivery feedback)
          │
          ▼  Auto Loader (cloudFiles) + trigger(availableNow=True)
   Bronze Layer (workspace.qcom_lakehouse.bronze_*)
          │
          ▼  PySpark Structured Streaming (explode, withWatermark, foreachBatch MERGE)
   Silver Layer (workspace.qcom_lakehouse.silver_*)
   ├── silver_orders & silver_order_items (exploded nested JSON carts)
   ├── silver_orders_quarantine           (dead-letter quality log)
   ├── silver_rider_pings                 (15-min watermark deduplication)
   ├── silver_inventory_latest            (upsert latest SKU stock)
   └── silver_customer_feedback
          │
          ▼  Spark SQL Tumbling Windows + MLflow + GenAI SQL Functions
   Gold & AI Layer (workspace.qcom_lakehouse.gold_*)
   ├── gold_order_fulfillment_sla         (Liquid Clustered + Change Data Feed)
   ├── gold_darkstore_15m_sla             (15-min WINDOW() SLA breach metrics)
   ├── gold_inventory_stockouts           (OUT_OF_STOCK / LOW_STOCK alerts)
   ├── gold_eta_predictions               (MLflow RandomForest ETA scoring)
   └── gold_feedback_ai_enriched          (ai_classify + ai_summarize)
          │
          ▼
   AI/BI Control Tower Dashboard + SQL Stockout Alerts + Genie Agent
```

---

## Key Engineering Highlights
- **Nested Semi-Structured Ingestion:** Auto Loader (`cloudFiles`) infers nested `items` arrays and isolates bad records (`negative totals`, `missing store_id`, `invalid distances`, `_rescued_data`) into `silver_orders_quarantine`.
- **Late & Duplicate Event Handling:** Structured Streaming applies `.withWatermark("event_ts", "15 minutes").dropDuplicates(["ping_id"])` on rider pings and joins late `DELIVERED` milestones seamlessly via idempotent `MERGE INTO` and Gold SQL pivots.
- **Windowed Streaming Analytics:** Computes 15-minute dark-store SLA breach rates (`total_delivery_mins > 12`) across Indian cities (`Bengaluru`, `Mumbai`, `Delhi-NCR`) using Spark SQL `WINDOW(placed_ts, '15 minutes')`.
- **MLflow + Unity Catalog Registry:** Trains a `RandomForestRegressor` (`n_estimators=100`, `max_depth=6`) in `04_mlflow_eta_prediction.py` (`test_mae_mins: 5.501`), logs parameters/metrics/signature to MLflow, and registers `workspace.qcom_lakehouse.qcom_eta_predictor` in Unity Catalog.
- **Built-In GenAI Enrichment:** Classifies unstructured customer delivery reviews into `LATE_DELIVERY`, `DAMAGED_ITEM`, `MISSING_ITEM`, or `POSITIVE` and generates concise manager summaries using `ai_classify()` and `ai_summarize()`.
- **Automated Orchestration:** Chained into a 5-task Serverless **Lakeflow Job** (`qcom_streaming_lakehouse_job`).

---

## Visuals

### AI/BI Control Tower Dashboard
![AI/BI Control Tower Dashboard](assets/dashboard.png)

### Lakeflow Job Orchestration DAG (`qcom_streaming_lakehouse_job`)
![Lakeflow Job DAG](assets/job_dag.png)

### MLflow Experiment & Unity Catalog Model (`qcom_eta_predictor`)
![MLflow Run](assets/mlflow_run.png)

---

## Repository Structure

```text
qcom-sla-ml-genai-lakehouse-databricks/
├── README.md
├── assets/
│   ├── dashboard.png
│   ├── job_dag.png
│   └── mlflow_run.png
├── dashboards/
│   └── qcom_ops_dashboard.lvdash.json
└── notebooks/
    ├── 00_setup_qcom_uc.sql
    ├── 01_generate_qcom_events.py
    ├── 02_streaming_bronze_silver.py
    ├── 03_gold_sla_and_windows.sql
    ├── 04_mlflow_eta_prediction.py
    └── 05_genai_feedback_enrichment.sql
```

---

## How to Run (Databricks Free Edition)
1. Run `notebooks/00_setup_qcom_uc.sql` to create schemas, Volumes, and Silver target tables.
2. Run `notebooks/01_generate_qcom_events.py` with widget `batch_num = 1`, followed by `02_streaming_bronze_silver.py` and `03_gold_sla_and_windows.sql`.
3. Create a **Lakeflow Job** (`qcom_streaming_lakehouse_job`) chaining:
   - `01_generate_qcom_events.py` (`batch_num = 2`) → `02_streaming_bronze_silver.py` → `03_gold_sla_and_windows.sql` → `04_mlflow_eta_prediction.py` → `05_genai_feedback_enrichment.sql`.
4. Import `dashboards/qcom_ops_dashboard.lvdash.json` under **Dashboards** and publish.