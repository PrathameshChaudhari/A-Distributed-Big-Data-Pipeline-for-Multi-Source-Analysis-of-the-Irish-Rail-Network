# 🚆 Ireland Rail Big Data Pipeline

**Author:** Prathamesh Yeshwant Chaudhari

A fully containerized, distributed Big Data pipeline that ingests, processes, and analyzes four heterogeneous datasets of Irish transport data. The system utilizes a scalable, reproducible local technology stack to evaluate national network resiliency, modal splits, and spatial demand patterns.

---

## 🛠️ Technology Stack
* **Batch Processing:** Apache Spark 3.5.1
* **Real-Time Streaming:** Apache Kafka
* **Storage / Ingestion:** Azure Blob Storage (Azurite local emulator)
* **Analytical Persistence:** MongoDB
* **Data Visualization:** Power BI & Jupyter Notebooks
* **Infrastructure:** Docker & Docker Compose

---

## 📋 Prerequisites
Before running the pipeline, ensure your system meets the following requirements:
- **Docker Desktop** (>= 24.0) with Docker Compose V2
- **Memory:** Minimum 8 GB RAM allocated to Docker
- **Storage:** 10 GB free disk space
- **Shell Environment:** Bash (Linux / macOS / WSL2 on Windows)

---

## 🚀 Quick Start Guide

### Step 1: Place Raw Data Files
Copy the four source datasets into the `data/raw/` directory by executing the setup script:

```bash
bash scripts/setup_data.sh \
  /path/to/GTFS_Realtime__1_.zip \
  /path/to/Rail_Network_OSi_250k.csv \
  /path/to/TCA02_20260413205135.csv \
  /path/to/showdata.json
```

**Expected files in `data/raw/`:**
* `GTFS_Realtime.zip`
* `rail_network.csv`
* `rail_traffic.csv`
* `showdata.json`

### Step 2: Start Infrastructure
Launch the entire backend infrastructure via Docker.

```bash
cd docker
docker compose up -d zookeeper kafka mongo azurite spark spark-worker
```
*Wait ~30 seconds for all services to become healthy. You can verify status using `docker compose ps`.*

### Step 3: Initialize Kafka Topics
```bash
bash scripts/init_kafka.sh
```

### Step 4: Run the Pipeline
The master orchestrator handles execution. Choose your preferred run mode:

**A. Smoke Test** *(Recommended first run – ~2 minutes)*
```bash
docker compose run pipeline python pipeline_runner.py --smoke-test
```

**B. Batch Processing Only** *(Spark processing, ~10-20 minutes depending on hardware)*
```bash
docker compose run pipeline python pipeline_runner.py --batch-only
```

**C. Full Pipeline** *(Batch + Streaming; Streaming runs continuously until Ctrl-C)*
```bash
docker compose run pipeline python pipeline_runner.py
```

---

## 📊 Follow-Up Analysis (Jupyter Notebook)

You can launch the analytical notebooks either directly on your host machine or safely via Docker.

**Option A: Host Machine** (Requires Python)
```bash
pip install -r requirements.txt
cd notebooks
jupyter notebook analysis.ipynb
```

**Option B: Via Docker**
```bash
docker compose run --service-ports pipeline jupyter notebook \
  --ip=0.0.0.0 --no-browser notebooks/analysis.ipynb
```

---

## ⚙️ Pipeline Stages Architecture

* **Stage 1 (Ingestion):** `batch/ingest.py`
  * Uploads all raw datasets to Azure Blob Storage (Azurite, raw-data container).
* **Stage 2a (GTFS Processing):** `batch/gtfs_processor.py`
  * Spark jobs execute on GTFS data producing 3 analytical outputs loaded into MongoDB + Azure Blob.
* **Stage 2b (Rail Processing):** `batch/rail_processor.py`
  * Spark jobs process rail network + traffic producing 3 analytical outputs loaded into MongoDB + Azure.
* **Stage 3 (Real-Time Streaming):** `streaming/weather_producer.py` & `weather_consumer.py`
  * Kafka producer streams station events. Spark Structured Streaming consumes, aggregates by time window and geographic quadrant, and pushes to MongoDB + Azure Blob.

---

## 📂 Project Structure

```text
ireland_rail_pipeline/
├── config/
│   └── config.py              # Central configuration (Azure, Mongo, Kafka, Spark)
├── utils/
│   ├── logger.py              # Logging setup (file + console)
│   ├── azure_utils.py         # Azure Blob Storage helpers
│   ├── mongo_utils.py         # MongoDB CRUD helpers
│   └── spark_utils.py         # SparkSession factory
├── batch/                     
│   ├── ingest.py              # Stage 1: Upload raw data to Azure Blob
│   ├── gtfs_processor.py      # Stage 2a: GTFS Spark batch jobs
│   └── rail_processor.py      # Stage 2b: Rail data Spark batch jobs
├── streaming/
│   ├── weather_producer.py    # Kafka producer (weather station events)
│   └── weather_consumer.py    # Spark Structured Streaming consumer
├── notebooks/
│   └── analysis.ipynb         # Follow-up analysis + visualisations
├── docker/
│   ├── Dockerfile             # Pipeline application image
│   └── docker-compose.yml     # Full infrastructure stack
├── scripts/
│   ├── setup_data.sh          # Copy raw datasets into data/raw/
│   └── init_kafka.sh          # Create Kafka topics
├── data/
│   ├── raw/                   # Source datasets
│   └── processed/             # Output figures and exports
├── logs/                      # Auto-generated pipeline log files
├── requirements.txt           
└── pipeline_runner.py         # Master orchestrator (single entry point)
```

---

## 🖥️ Monitoring UIs & Administration

Access the following local dashboards to monitor your pipeline's health and throughput:

* **Spark Master:** `http://localhost:8080`
* **MongoDB Express:** `http://localhost:8081`
* **Azurite Blob Storage:** `http://localhost:10000`

**To cleanly shut down and remove all containers/volumes:**
```bash
cd docker && docker compose down -v
```

---

## 🔧 Troubleshooting
Log files are automatically generated and timestamped. Check the `logs/` directory if you encounter any issues:
* **Log location:** `logs/YYYY-MM-DD_pipeline.log`
