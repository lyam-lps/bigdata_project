# Big Data project: when did each country face its strongest COVID-19 wave?

**Authors:** LAPOUS Lyam, CAMUS Alexandre (Gr01, ING4 Data & AI, ECE Paris)

## Prerequisites
- Onyxia account (Adaltas platform) with its S3 bucket and the **admin** role on the service (`kubectl auth can-i create jobs` → `yes`).
- `vscode-pyspark` service, image `inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1`, limits `cpu 2000m` / `memory 2500Mi`. It provides `kubectl`, `aws`, `spark-submit` (with `hadoop-aws`) and `uv`.
- Fresh S3 credentials: Onyxia → *My account* → *Connect to storage* → paste the script in the terminal (valid ~12 h).

## Dataset
- **Name:** JHU CSSE COVID-19 Data Repository: global time series of confirmed cases and deaths, and the UID/ISO/FIPS lookup table (population).
- **URL:** https://github.com/CSSEGISandData/COVID-19, pinned at commit `4360e50239b4eb6b22f3a1759323748f36752177`.
- **License:** CC BY 4.0, © Johns Hopkins University CSSE.
- **Download date:** 2026-12-09 14:23:37 UTC (exact time and SHA-256 of each file in `raw/MANIFEST.txt`).
- **Size:** 3,491,572 bytes (3.49 MB): confirmed 1,819,904 B, deaths 1,255,258 B, lookup 416,410 B.

## Problem statement
For each country, when did the strongest COVID-19 wave happen and how high was it (peak of the 7-day average of new cases per 100,000 inhabitants), and what was the apparent case fatality rate when JHU stopped reporting on 2023-03-09? The raw data is cumulative, has one column per day and contains retroactive corrections and non-country entities, which must be cleaned before the peak can be trusted. The result is checked by recomputing it from the raw files with a second engine.

## S3 paths
Bucket: `user-l-lapous-ece` (namespace of the member who ran the pipeline). The same pipeline was also run from scratch in `user-a-camus-ece` and gave the same 196 countries (logs in `evidence/logs/reproduction_user-a-camus-ece/`).
- Raw: `s3://user-l-lapous-ece/project/raw/` (the 3 CSV files unchanged + `MANIFEST.txt`)
- Processed, silver: `s3://user-l-lapous-ece/project/silver/covid_daily_country/` and `.../silver/quarantine/` (Parquet)
- Processed, gold (final dataset): `s3://user-l-lapous-ece/project/gold/country_waves/` (Parquet) and `.../gold/country_waves_csv/`
- Run reports (quality counts, timings): `s3://user-l-lapous-ece/project/reports/run_id=<UTC time>/`

## Reproduction
In the terminal of the `vscode-pyspark` service, after pasting the Onyxia credentials script:
```bash
git clone https://github.com/lyam-lps/bigdata_project.git && cd bigdata_project
bash src/ingest/run_ingest.sh            # 1. Kubernetes Job: GitHub -> raw/ on S3
bash src/spark/run_pipeline.sh local[2]  # 2. Spark: raw -> silver -> gold + report (a few minutes)
bash src/verify/run_verify.sh            # 3. DuckDB: recomputation from raw + CSV/Parquet benchmark
bash src/common/show_s3.sh               # 4. content of the bucket
```
Each step saves its output in `evidence/logs/`; screenshots are in `evidence/`.

**Restart.** Each step can be re-run on its own: the Job is deleted and recreated, Spark and DuckDB overwrite their outputs. On `ExpiredToken`, `403` or `InvalidAccessKeyId`, paste the Onyxia credentials script again and re-run the step (for DuckDB, recreate the `s3_onyxia_connection` secret as in the DuckDB lab, or restart the service). If the cluster cannot reach GitHub, download the 3 files from the URLs in `k8s/job-ingest-raw.yaml` and copy them with `aws s3 cp <file> s3://<bucket>/project/raw/`. Cleanup: `kubectl delete -f k8s/job-ingest-raw.yaml && kubectl delete configmap s3-config && kubectl delete secret s3-credentials`.
