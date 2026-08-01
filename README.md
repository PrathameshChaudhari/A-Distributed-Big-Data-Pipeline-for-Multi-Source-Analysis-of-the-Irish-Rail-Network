IRELAND RAIL BIG DATA PIPELINE

Author: Prathamesh Yeshwant Chaudhari


PREREQUISITES

- Docker Desktop >= 24.0 with Docker Compose V2
- 8 GB RAM allocated to Docker
- 10 GB free disk space
- Bash (Linux/macOS/WSL2 on Windows)


STEP 1: PLACE RAW DATA FILES

Copy the four source datasets into the data/raw/ directory:

  bash scripts/setup_data.sh \
    /path/to/GTFS_Realtime__1_.zip \
    /path/to/Rail_Network_OSi_250k.csv \
    /path/to/TCA02_20260413205135.csv \
    /path/to/showdata.json

Expected files in data/raw/:
  • GTFS_Realtime.zip       
  • rail_network.csv
  • rail_traffic.csv
  • showdata.json


STEP 2: START INFRASTRUCTURE

  cd docker
  docker compose up -d zookeeper kafka mongo azurite spark spark-worker

Wait ~30 seconds for all services to become healthy:
  docker compose ps


STEP 3: INITIALISE KAFKA TOPICS

  bash scripts/init_kafka.sh


STEP 4: RUN THE PIPELINE

SMOKE TEST (recommended first run – ~2 minutes):
  docker compose run pipeline python pipeline_runner.py --smoke-test

BATCH ONLY (Spark processing, ~10-20 minutes depending on hardware):
  docker compose run pipeline python pipeline_runner.py --batch-only

FULL PIPELINE (batch + streaming, streaming runs until Ctrl-C):
  docker compose run pipeline python pipeline_runner.py


STEP 5: FOLLOW-UP ANALYSIS (Jupyter Notebook)

On the host (with Python and requirements installed):
  pip install -r requirements.txt
  cd notebooks
  jupyter notebook analysis.ipynb

Or via Docker:
  docker compose run --service-ports pipeline jupyter notebook \
    --ip=0.0.0.0 --no-browser notebooks/analysis.ipynb


MONITORING UIs

  Spark Master:    http://localhost:8080
  MongoDB Express: http://localhost:8081
  Azurite Blob:    http://localhost:10000


STOPPING

  cd docker && docker compose down -v


PIPELINE STAGES

Stage 1 (batch/ingest.py):
  Uploads all raw datasets to Azure Blob Storage (Azurite, raw-data container)

Stage 2a (batch/gtfs_processor.py):
  Spark jobs on GTFS data → 3 analytical outputs → MongoDB + Azure Blob

Stage 2b (batch/rail_processor.py):
  Spark jobs on rail network + traffic → 3 analytical outputs → MongoDB + Azure

Stage 3 (streaming/weather_producer.py + weather_consumer.py):
  Kafka producer streams station events; Spark Structured Streaming consumes,
  aggregates by time window and geographic quadrant → MongoDB + Azure Blob


FILE STRUCTURE

config/config.py        – All configuration (connections, paths)
utils/                  – Reusable helpers (Azure, MongoDB, Spark, logging)
batch/                  – Batch pipeline stages (Spark jobs)
streaming/              – Kafka producer + Spark Streaming consumer
notebooks/analysis.ipynb – Follow-up visualisation and analysis
docker/                 – Docker Compose + Dockerfile
scripts/                – Shell setup scripts
data/raw/               – Source datasets (populated by setup_data.sh)
logs/                   – Pipeline log files (auto-created)


TROUBLESHOOTING

See README.md for detailed troubleshooting steps.

Log files are written to: logs/YYYY-MM-DD_pipeline.log


# Project Structured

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
│   ├── gtfs_processor.py      # Stage 2a: GTFS Spark batch jobs (A1, A2, A3)
│   └── rail_processor.py      # Stage 2b: Rail data Spark batch jobs (B1, B2, B3)
├── streaming/
│   ├── weather_producer.py    # Kafka producer (weather station events)
│   └── weather_consumer.py    # Spark Structured Streaming consumer (C1, C2, C3)
├── notebooks/
│   └── analysis.ipynb         # Follow-up analysis + visualisations
├── docker/
│   ├── Dockerfile             # Pipeline application image
│   └── docker-compose.yml     # Full infrastructure stack
├── scripts/
│   ├── setup_data.sh          # Copy raw datasets into data/raw/
│   └── init_kafka.sh          # Create Kafka topics
├── data/
│   ├── raw/                   # Source datasets (populated by setup_data.sh)
│   └── processed/             # Output figures and exports
├── logs/                      # Pipeline log files
├── requirements.txt
└── pipeline_runner.py         # Master orchestrator (single entry point)

# Python dependencies

#  Apache Spark (PySpark)
pyspark==3.5.3

#  Apache Kafka
kafka-python==2.0.2

#  MongoDB 
pymongo==4.7.2

#  Azure Blob Storage
azure-storage-blob==12.20.0
azure-identity==1.17.1

#  Data processing utilities 
pandas==2.2.2
numpy==1.26.4
pyarrow==16.0.0        # Parquet read/write support for pandas

#  Analysis & visualisation (for Jupyter notebooks) 
matplotlib==3.9.0
seaborn==0.13.2
plotly==5.22.0
jupyter==1.0.0
ipykernel==6.29.4

#  Utilities 
python-dotenv==1.0.1   # Load .env files for local development
tqdm==4.66.4           # Progress bars
