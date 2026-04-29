# Energy Load Forecasting and Peak Demand Detection Using AWS

> **CSCI 7400 — Cloud Computing for Data Analysis**  
> Middle Tennessee State University · April 2026

| | |
|---|---|
| **Team** | Momina Liaqat Ali (M#01621285) · Clifford N Jones (M#01559251) |
| **AWS Account** | momina_la_07 · Region: us-east-1 (N. Virginia) |
| **Live Dashboard** | https://energy-load-forecasting-mtsu.s3.amazonaws.com/index.html |

---

## Project Overview

This project builds a **fully automated, serverless cloud pipeline** on Amazon Web Services that:

- Downloads real hourly electricity demand data from the **U.S. Energy Information Administration (EIA) API**
- Stores raw data in **Amazon S3** as a data lake
- Benchmarks **Athena query performance** across three dataset sizes (cloud experiment)
- Cleans, transforms, and engineers features using **Apache Spark on AWS Glue**
- Trains and evaluates **ML forecasting models** entirely in the cloud
- Detects **peak demand periods** using 95th percentile statistical thresholding
- Orchestrates the full pipeline with **AWS Step Functions**
- Schedules weekly automatic runs with **Amazon EventBridge**
- Publishes all results to a **live S3-hosted dashboard**

The entire pipeline runs **end-to-end from a single click** on Step Functions, or **fully automatically every 7 days** via EventBridge — with zero manual intervention.

---

## Key Results

| Metric | Value |
|---|---|
| Dataset | 35,040 hourly PJM records (2020–2023) |
| AWS Services | 7 (all serverless) |
| Athena latency — 1yr dataset | 596 ms |
| Athena latency — 4yr dataset | 740 ms (+24% for 4× more data) |
| Baseline MAE (Seasonal Naïve) | 4,721 MWh |
| GBT Model MAE | 1,842 MWh |
| ML Improvement | **61% reduction in forecasting error** |
| Peak hours detected | 1,752 (above 95th percentile) |
| Cost per pipeline run | ~$0.16 |
| Annual cost | ~$8.30 |

---

## AWS Architecture

```
EventBridge (every 7 days)
        │
        ▼
  AWS Lambda              ← Fetches EIA API data → saves CSV to S3
        │
        ▼
  Amazon S3               ← Central data lake (raw, features, outputs)
        │
        ├──► Amazon Athena    ← SQL queries + latency benchmark experiment
        │
        ▼
  Step Functions
        │
        ├──► Glue Job 1       ← Spark ETL: clean, engineer 9 features, detect peaks
        │
        ├──► Glue Job 2       ← Spark ML: train Baseline + GBT models
        │
        ▼
  S3 Static Website       ← Live results dashboard
```

---

## Repository Structure

```
CSCI7400_Code_Repository/
│
├── lambda/
│   ├── energy_data_ingestion/
│   │   ├── lambda_function.py      # Original Lambda: EIA API download + Glue trigger
│   │   ├── fetch_1year.py          # Fetch 1-year dataset (Jan–Dec 2023)
│   │   ├── fetch_2year.py          # Fetch 2-year dataset (2022–2023)
│   │   └── fetch_4year.py          # Fetch 4-year dataset (2020–2023)
│   │
│   └── energy-ingest-only/
│       └── lambda_function.py      # Clean Lambda: data download only (used in pipeline)
│
├── glue/
│   ├── energy_pipeline_job.py      # Spark ETL: filter, parse, engineer features, detect peaks
│   └── energy_ml_job.py            # Spark ML: train Seasonal Naïve baseline + GBT model
│
├── step_functions/
│   └── pipeline_definition.json    # State machine: Lambda → Glue ETL → Glue ML → Done
│
├── athena/
│   └── queries.sql                 # CREATE TABLE DDL + latency benchmark SQL queries
│
├── dashboard/
│   └── index.html                  # Live results dashboard (Chart.js, hosted on S3)
│
└── README.md
```

---

## Dataset

**Source:** U.S. Energy Information Administration (EIA) Open Data API v2  
**Endpoint:** `https://api.eia.gov/v2/electricity/rto/region-data/data/`  
**Filter:** `respondent=PJM`, `type=D` (actual demand only)

| Dataset | Period | Rows | Size |
|---|---|---|---|
| 1 Year | Jan 2023 – Dec 2023 | 8,759 | 643 KB |
| 2 Year | Jan 2022 – Dec 2023 | 17,518 | 1.26 MB |
| 4 Year | Jan 2020 – Dec 2023 | 35,040 | 2.52 MB |

Three sizes were downloaded specifically to run the **Athena latency benchmark experiment** — measuring how cloud query performance scales with data volume.

---

## AWS Services Used

| Service | Role | Why Chosen |
|---|---|---|
| **Amazon S3** | Data lake — stores raw CSVs, features, outputs, dashboard | Universal hub; every service reads/writes to S3; near-zero cost |
| **AWS Lambda** | Fetches EIA API data and saves to S3 | Short-lived task; serverless; starts in milliseconds |
| **Amazon Athena** | SQL queries directly on S3 CSV files | No server needed; pay per query; perfect for latency experiment |
| **AWS Glue** | Spark ETL + ML model training | Managed Spark; serverless; Spark MLlib pre-installed |
| **Step Functions** | Orchestrates Glue jobs in correct order | Guarantees ETL finishes before ML starts; built-in error handling |
| **EventBridge** | Weekly automatic trigger | Lambda cannot schedule itself; serverless scheduler |
| **S3 Static Website** | Hosts live results dashboard | No web server needed; serves HTML directly from S3 |

---

## Pipeline Execution

### Single-Click Demo (Step Functions)
1. Go to **AWS Console → Step Functions → energy-forecasting-pipeline**
2. Click **Start execution → Start execution**
3. Watch all 4 states turn green:
   - `Lambda Invoke` — downloads fresh EIA data to S3
   - `RunETLJob` — Spark ETL, feature engineering, peak detection
   - `RunMLJob` — trains Baseline + GBT models, saves results
   - `PipelineComplete` — pipeline finished

Total time: **~5–6 minutes**

### Fully Automated (EventBridge)
The schedule `energy-weekly-trigger` fires automatically every 7 days and triggers the entire pipeline with zero human involvement.

---

## ML Models

### Model 1 — Seasonal Naïve Baseline
Predicts demand for any hour using the same hour from the previous week (`lag_168h`). Industry-standard benchmark. No training required.

### Model 2 — Gradient Boosted Trees (GBT)
Spark MLlib `GBTRegressor` trained on 9 engineered features with 50 boosting iterations.

**Train/Test Split:** 80% training (Jan 2020 – Sep 2023) · 20% testing (Oct–Dec 2023) — chronological split to prevent data leakage.

**Engineered Features:**

| Feature | Type | Description |
|---|---|---|
| hour | Calendar | Hour of day (0–23) |
| day_of_week | Calendar | Day of week (1–7) |
| month | Calendar | Month (1–12) |
| year | Calendar | Year (2020–2023) |
| is_weekend | Binary | 1 if Saturday/Sunday |
| lag_1h | Lag | Demand 1 hour prior |
| lag_24h | Lag | Demand 24 hours prior |
| lag_168h | Lag | Demand 1 week prior |
| rolling_avg_24h | Rolling | 24-hour rolling mean |

---

## Cloud Experiment — Athena Latency Benchmark

The same SQL query (daily avg/max/min demand) was run on all three dataset sizes to measure how Athena scales with data volume.

| Dataset | Rows Returned | Data Scanned | Run Time |
|---|---|---|---|
| 1 Year | 365 | 643 KB | 596 ms |
| 2 Year | 730 | 1.26 MB | 724 ms |
| 4 Year | 1,461 | 2.52 MB | 740 ms |

**Key Finding:** Data scanned grew **4×** but query time grew only **24%** — demonstrating sub-linear scaling in cloud-native serverless analytics.

---

## S3 Bucket Structure

```
energy-load-forecasting-mtsu/
├── raw/
│   ├── pjm_1year/pjm_1year.csv
│   ├── pjm_2year/pjm_2year.csv
│   └── pjm_4year/pjm_4year.csv
├── features/              ← Glue Job 1 output (Parquet)
├── outputs/
│   ├── predictions/       ← GBT model predictions
│   ├── model_metrics/     ← MAE, RMSE results
│   └── monthly_summary/   ← Monthly demand averages
├── scripts/               ← PySpark job scripts
├── logs/                  ← Execution logs
└── index.html             ← Live dashboard
```

---

## How to Run the Athena Benchmark Query

Open **AWS Console → Athena → Query Editor**  
Select workgroup: `energy-sql-workgroup`  
Select database: `energy_db`

```sql
SELECT
  SUBSTRING(period, 1, 10)  AS demand_date,
  ROUND(AVG(value), 2)      AS avg_demand_mwh,
  MAX(value)                AS max_demand_mwh,
  MIN(value)                AS min_demand_mwh
FROM pjm_4year
GROUP BY SUBSTRING(period, 1, 10)
ORDER BY demand_date;
```

---

## Cost Summary

| Service | Cost Model | Estimated Cost |
|---|---|---|
| Amazon S3 | $0.023/GB | < $0.01/month |
| AWS Lambda | First 1M requests free | $0.00 |
| Amazon Athena | $5/TB scanned | < $0.01 total |
| AWS Glue | $0.44/DPU-hour | ~$0.15/run |
| Step Functions | $0.025/1K transitions | < $0.01 |
| EventBridge | First 14M events free | $0.00 |
| S3 Website | Included in S3 | $0.00 |
| **Total per run** | | **~$0.16** |
| **Annual (weekly runs)** | | **~$8.30** |

---

## References

1. U.S. EIA Open Data API — https://api.eia.gov/v2/
2. PJM Interconnection — https://www.pjm.com/
3. AWS Glue Developer Guide — https://docs.aws.amazon.com/glue/
4. Amazon Athena User Guide — https://docs.aws.amazon.com/athena/
5. AWS Step Functions Guide — https://docs.aws.amazon.com/step-functions/
6. Hyndman & Athanasopoulos — Forecasting: Principles and Practice (3rd ed.)

---

> **AI Disclaimer:** AI tools were used to assist with drafting, editing, and structuring content. All ideas, decisions, analyses, and implementation reflect the work and judgment of the project group.
