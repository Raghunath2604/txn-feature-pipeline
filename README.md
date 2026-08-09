<div align="center">
  
# 🚀 Transaction Anomaly Detection & Feature Store Pipeline

[![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apache-spark&logoColor=white)](https://spark.apache.org/)
[![Feast](https://img.shields.io/badge/Feast-007FFF?style=for-the-badge&logo=feast&logoColor=white)](https://feast.dev/)
[![DVC](https://img.shields.io/badge/DVC-13AAB?style=for-the-badge&logo=dvc&logoColor=white)](https://dvc.org/)
[![Redis](https://img.shields.io/badge/Redis-DC382D?style=for-the-badge&logo=redis&logoColor=white)](https://redis.io/)
[![AWS](https://img.shields.io/badge/AWS-232F3E?style=for-the-badge&logo=amazon-aws&logoColor=white)](https://aws.amazon.com/)

*A production-grade, data-centric MLOps pipeline demonstrating point-in-time correct feature engineering and zero training-serving skew.*

</div>

---

## 🏗️ Architecture

The pipeline spans the entire machine learning lifecycle: from data ingestion and versioning, through distributed feature engineering, to model training and sub-millisecond real-time serving.

<div align="center">
  <img src="assets/architecture.png" alt="Architecture Diagram" width="800"/>
</div>

### Core Pipeline Flow:
1. **Data Ingestion:** Synthetic transaction data is version-controlled via **DVC** against an **S3 Bucket**.
2. **Feature Engineering:** **PySpark** calculates complex rolling-window metrics across billions of rows, enforcing strict point-in-time correctness to prevent target leakage.
3. **Feature Store (Feast):**
   - **Offline Store (Data Warehouse):** Used for querying massive historical feature sets for model training.
   - **Online Store (Redis):** Features are materialized into a highly-available cache for real-time inference.
4. **Model Training:** An **Isolation Forest** anomaly detector is trained on historical features and deployed for real-time fraud scoring.

---

## 🛠️ Technology Stack

| Component | Technology | Purpose |
| :--- | :--- | :--- |
| **Data Versioning** | DVC + AWS S3 | Hash-verified dataset lineage and reproducibility |
| **Compute Engine** | PySpark (AWS Glue) | Distributed calculation of point-in-time metrics |
| **Feature Store** | Feast | Eliminating training/serving feature skew |
| **Online Cache** | Redis (ElastiCache) | Sub-millisecond latency for live model scoring |
| **Data Warehouse** | PostgreSQL / Redshift | Offline historical feature storage |
| **Orchestration** | GitHub Actions | Automated CI/CD and daily pipeline triggers |

---

## 🚀 Quickstart (Local Sandbox)

The repository defaults to a local testing mode (using SQLite and local Parquet) so you can run the entire pipeline end-to-end on your laptop without incurring AWS costs.

### 1. Environment Setup
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt

# Start your local Redis container (Required for Online Store)
docker run -d --name feast-redis -p 6379:6379 redis:alpine
```

### 2. Generate Data & Run PySpark
```bash
# Generate high-frequency synthetic transaction data
python src/generate_data.py --n-users 2000 --days 90

# Run the distributed PySpark feature engineering pipeline
python -m src.feature_engineering --input data/transactions.csv --output data/features.parquet
```

### 3. Deploy the Feature Store (Feast)
```bash
cd feature_repo
feast apply

# Materialize fresh features from Parquet into Redis for live serving
feast materialize 2026-06-01T00:00:00 2026-07-08T00:00:00
```

### 4. Train & Evaluate the Model
```bash
# Train the Isolation Forest and test the live Redis scoring path
python -m src.train_anomaly_model
```

---

## ☁️ Production Deployment (AWS)

To deploy the enterprise architecture illustrated in the diagram, navigate to the `infrastructure/` directory.

1. Configure your AWS credentials (`aws configure`).
2. Run `terraform init` and `terraform apply` to provision the AWS Glue, Redshift, and ElastiCache clusters.
3. The `.github/workflows/daily_pipeline.yml` Action will automatically handle daily scheduling.

---

## 🧪 Testing

The repository contains a robust testing suite specifically designed to catch feature leakage and offline/online consistency bugs.

```bash
pytest tests/ -v
ruff check src/ tests/ feature_repo/
```

> **Note:** The test suite automatically connects to your local Redis instance to guarantee that the online serving layer matches the offline Spark calculations exactly.
