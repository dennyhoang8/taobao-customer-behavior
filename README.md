# Taobao Customer Behavior and Purchase Conversion

SEIS 745
Denny Hoang

## Overview
Analyze 100 million historical shopping events to measure conversion and identify category opportunities.

## Architecture
Kaggle API → Python → S3 raw CSV → EMR / PySpark → partitioned Parquet → Spark SQL → Power BI.

## Dataset
- Original: https://tianchi.aliyun.com/dataset/649
- Mirror: https://www.kaggle.com/datasets/marwa80/userbehavior
- November 25–December 3, 2017; China local time.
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

The cart comparison covers 516 eligible categories. Category 4756105 had 151,040 eligible cart pairs, with 3,713 converted within 24 hours and 5,060 within 48 hours. Abandonment fell from 97.5417% to 96.6499%, with 1,347 additional conversions.

## Reproduction
Configure Kaggle API and AWS CLI credentials locally. Install Python dependencies (`py -m pip install kaggle boto3`). Ensure the EMR IAM roles and a suitable subnet are available. From the repository root, run:

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File ".\run_pipeline.ps1" -SubnetId "<your-subnet-id>"
py tests/test_results.py
```

The pipeline validates or downloads the dataset, creates the dedicated S3 bucket, uploads data and scripts, runs preparation and analysis on EMR 7.5.0 with three m5.xlarge instances, downloads seven CSV results and quality metrics, and terminates the cluster. The automated rerun succeeded; all eight output consistency tests passed. Open the Power BI project separately. Its embedded data does not automatically synchronize with the CSV outputs.

## Project files
- `collection/`: download and upload scripts and exported NiFi flow
- `run_pipeline.ps1`: automated AWS pipeline
- `tests/`: eight output consistency tests
- `preparation/`: Spark cleaning script
- `analysis/`: Spark SQL analysis script
- `Taobao_PowerBI_Final/`: Power BI project and dashboard PDF
- `visualizations/results/`: Analytical CSV results
- `Taobao_Project_Report.docx`: Final project paper
- `documentation/`: Quality metrics, execution evidence and screenshots

## Method and limitations
Conversion is measured for the first eligible action per user-product-behavior combination, using a strictly later purchase and a common complete 48-hour follow-up window. Category analyses require at least 1,000 eligible pairs. Non-conversion is not permanent abandonment. Category names, revenue and demographics are unavailable. NiFi successfully invoked the Python collection script using an existing valid dataset; a fresh download through NiFi was not tested. The mirror was validated by size, not by checksum against the original. The dashboard uses separately aggregated data and has no universal filters.

## Cleanup
Terminate the dedicated EMR cluster after verification. Delete dedicated S3 storage only after preserving required evidence and results. Never commit credentials or raw data. The final EMR cluster and dedicated S3 bucket were removed after verification.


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

Three pages contain nine charts, including the new 24-hour and 48-hour cart comparison.

[View the completed Power BI dashboard](Taobao_PowerBI_Final/Taobao Project Powerbi PDF.pdf)

## Collection Design

Python was selected for authenticated Kaggle downloads
and automated S3 uploads. File-size validation and
existing-file checks support repeatable ingestion.

NiFi was tested twice using GenerateFlowFile, ExecuteStreamCommand and success/failure logging. Both executions validated the existing dataset successfully. The exported flow requires local path configuration. Fresh downloads and S3 uploads through NiFi were not tested. The final cart category analysis compares both 24-hour and 48-hour purchase outcomes.

