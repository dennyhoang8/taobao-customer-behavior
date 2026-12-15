# Taobao Customer Behavior and Purchase Conversion

SEIS 745 â€” Denny Hoang

## Overview
Analyze 100 million historical shopping events to measure conversion and identify category opportunities.

## Architecture
Kaggle API â†’ Python â†’ S3 raw CSV â†’ EMR / PySpark â†’ partitioned Parquet â†’ Spark SQL â†’ Power BI.

## Dataset
- Original: https://tianchi.aliyun.com/dataset/649
- Mirror: https://www.kaggle.com/datasets/marwa80/userbehavior
- November 25â€“December 3, 2017; China local time.
- Raw CSV: 3,672,347,465 bytes. Raw data is not distributed in this repository.

## Results
| Metric | Value |
|---|---:|
| Raw records | 100,150,807 |
| Invalid records | 55,576 |
| Exact duplicates removed | 49 |
| Clean records | 100,095,182 |
| Eligible view pairs | 52,221,509 |
| 24-hour conversion | 1.2142% |
| 48-hour conversion | 1.3538% |

Peak activity: 21:00 (8,369,711 events). Peak hourly conversion: 10:00 (1.6567%). December 2 had 13,777,862 events. Category 4756105 had 2,498,214 eligible view pairs and 0.5138% conversion.

## Reproduction
Configure Kaggle API credentials and AWS CLI credentials locally. Use Python 3, Kaggle and boto3 (`py -m pip install kaggle boto3`). From the repository root:

```powershell
py collection/download_data.py
py collection/upload_to_s3.py
```

Create the dedicated S3 bucket before uploading (`taobao-dle-<AWS account ID>`). Create an EMR Spark cluster with appropriate IAM roles and network settings. The original run used EMR 7.5.0 and three m5.xlarge instances in us-east-1. Upload `preparation/clean_data.py` and `analysis/customer_analysis.py` to the bucket's `scripts/` prefix. Submit each as a Spark step in cluster deploy mode, passing the bucket name as the script argument. Run preparation before analysis. Download `analytics/results/` CSV outputs and open the Power BI project or report. Refresh embedded data as needed; external CSV synchronization is not configured.

## Project files
- `collection/`: download and upload scripts
- `preparation/`: Spark cleaning script
- `analysis/`: Spark SQL analysis script
- `Taobao_PowerBI_Final/`: Power BI project and dashboard PDF
- `visualizations/results/`: Analytical CSV results
- `Taobao_Project_Report.docx`: Final project paper
- `documentation/`: Quality metrics, execution evidence and screenshots

## Method and limitations
Conversion is measured for the first eligible action per user-product-behavior combination, using a strictly later purchase and a common complete 48-hour follow-up window. Category analyses require at least 1,000 eligible pairs. Non-conversion is not permanent abandonment. Category names, revenue and demographics are unavailable. NiFi was considered but not tested. The mirror was validated by size, not by checksum against the original. The dashboard uses separately aggregated data and has no universal filters.

## Cleanup
Terminate the dedicated EMR cluster after verification. Delete dedicated S3 storage only after preserving required evidence and results. Never commit credentials or raw data.


## NIST Architecture Mapping

```mermaid
flowchart TD
    A[Taobao Dataset] --> B[Python Collection]
    B --> C[Amazon S3 Raw CSV]
    C --> D[EMR PySpark Preparation]
    D --> E[S3 Curated Parquet]
    E --> F[Spark SQL Analysis]
    F --> G[Aggregated CSV Results]
    G --> H[Power BI Dashboard]
```

The dataset serves as the data provider. Python, PySpark,
Spark SQL and Power BI implement the data application stages.
Amazon S3 and EMR provide storage and processing infrastructure.

## Dashboard

[View the completed Power BI dashboard](Taobao_PowerBI_Final/Taobao.pdf)

## Collection Design

Python was selected for authenticated Kaggle downloads
and automated S3 uploads. File-size validation and
existing-file checks support repeatable ingestion.

NiFi was considered but not tested. The final cart
category analysis focuses on 48-hour purchase outcomes.

