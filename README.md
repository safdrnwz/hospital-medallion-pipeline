# Hospital PySpark Medallion Pipeline

Industry-scale Hospital Data Engineering Pipeline using:

- PySpark
- Apache Airflow
- Docker
- CSV Medallion Architecture

---

# Architecture

```text
Raw CSV
   ↓
Bronze Layer
   ↓
Silver Layer
   ↓
Gold KPI Layer
```

---

# Features

- Dockerized Airflow
- PySpark ETL Pipeline
- Bronze / Silver / Gold architecture
- Logging support
- Data cleaning
- KPI generation
- CSV-based processing
- Production-ready structure

---

# Run Project

## Build Containers

```bash
docker compose build
```

## Initialize Airflow

```bash
docker compose up airflow-init
```

## Start Airflow

```bash
docker compose up -d airflow-webserver airflow-scheduler
```

---

# Airflow Login

```text
URL: http://localhost:8080
username: admin
password: admin
```

---

# Trigger DAG

```text
hospital_medallion_pipeline
```

---

# Run Without Airflow

```bash
python src/main.py
```

---

# Output Directories

```text
data/bronze/
data/silver/
data/gold/
```

---

# Show Gold Tables

```bash
python src/show_gold.py