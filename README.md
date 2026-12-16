# Transaction Anomaly Feature Pipeline

[![Python](https://img.shields.io/badge/Python-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![PySpark](https://img.shields.io/badge/PySpark-4.2-E25A1C?style=flat-square&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Feast](https://img.shields.io/badge/Feast-0.65-007FFF?style=flat-square)](https://feast.dev/)
[![DVC](https://img.shields.io/badge/DVC-3.67-945DD6?style=flat-square&logo=dvc&logoColor=white)](https://dvc.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green?style=flat-square)](LICENSE)

Data-centric anomaly detection pipeline built around point-in-time PySpark feature engineering, Feast offline/online feature consistency, DVC dataset versioning, and Isolation Forest scoring.

![Architecture Diagram](assets/architecture.png)

## Overview

Training-serving skew occurs when offline feature logic diverges from online inference lookups. This repository computes rolling-window transaction aggregates in PySpark, registers the feature definitions once in Feast (`feature_repo/definitions.py`), and reads from the same `FeatureView` during both historical training and online anomaly scoring.

For reproducible local execution without cloud credentials, `feature_repo/feature_store.yaml` defaults to local Parquet (offline store) and SQLite (online store). Production AWS infrastructure (S3, Glue, Redshift, ElastiCache Redis) is defined separately in `infrastructure/main.tf`.

## Features

- **Synthetic Transaction Generator (`src/generate_data.py`):** Produces deterministic credit-card-style purchase streams with injected amount spikes, off-hours activity, and unusual merchant categories.
- **Point-in-Time Feature Engineering (`src/feature_engineering.py`):** Uses PySpark time-range windows (`rangeBetween(-7 * 86400, -1)` and `-30 * 86400`) excluding the current row (`-1`) to prevent future leakage, plus a `8760.0`-hour cold-start sentinel (`COLD_START_HOURS_SENTINEL`) so new users are not misread as rapid-repeat transactions.
- **Unified Feature Store (`feature_repo/`):** Uses Feast `get_historical_features` for training and `get_online_features` for low-latency scoring.
- **Dataset Lineage (`dvc_reproducibility_demo.sh`):** Tracks `data/transactions.csv` with DVC and validates MD5-exact checkout across dataset versions.
- **Automated Leakage & Parity Tests (`tests/`):** Verifies PySpark feature logic, SQL queries, and Feast offline/online consistency.

## Tech Stack

| Component | Local Default | Production Target (`infrastructure/main.tf`) |
| :--- | :--- | :--- |
| **Compute** | PySpark (local) | AWS Glue |
| **Offline Store** | Local Parquet (`file`) | AWS S3 / Redshift |
| **Online Store** | SQLite (`data/online_store.db`) | Amazon ElastiCache (Redis) |
| **Data Versioning** | DVC (local remote) | DVC + AWS S3 |
| **Model** | Scikit-learn `IsolationForest` | Same |

## Setup & Installation

```bash
git clone https://github.com/Raghunath2604/txn-feature-pipeline.git
cd txn-feature-pipeline

python -m venv .venv
source .venv/bin/activate   # Windows PowerShell: .venv\Scripts\Activate.ps1

pip install -r requirements-dev.txt
```

## Usage

### 1. Generate Data & Compute PySpark Features

```bash
python src/generate_data.py --n-users 2000 --days 90
python -m src.feature_engineering --input data/transactions.csv --output data/features.parquet
```

### 2. Apply & Materialize Feast Feature Store

```bash
cd feature_repo
feast apply
feast materialize 2026-06-01T00:00:00 2026-07-08T00:00:00
cd ..
```

### 3. Train & Test Online Scoring

```bash
python -m src.train_anomaly_model
```

### 4. Verify Data Reproducibility & Run Tests

```bash
bash dvc_reproducibility_demo.sh
pytest tests/ -v
```

## Cloud Provisioning (Optional)

Terraform definitions for S3, Glue, Redshift, and Redis live under `infrastructure/`. Configure AWS credentials locally before running:

```bash
cd infrastructure
terraform init
terraform plan
```

## License

MIT — see [LICENSE](LICENSE).
