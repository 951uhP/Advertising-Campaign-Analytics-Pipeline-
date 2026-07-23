# Data Engineering ETL Pipeline Project

This project implements a robust, end-to-end Data Engineering ETL (Extract, Transform, Load) pipeline using Apache Spark to process tracking events from Cassandra and load them into a MySQL data warehouse for visualization in Apache Superset. All services are containerized using Docker and Docker Compose.

## 🏗 Architecture

```mermaid
graph LR
    A[(Apache Cassandra<br>Raw Events)] -->|Extract| B(Apache Spark<br>PySpark ETL)
    B -->|Transform| B
    B -->|Load| C[(MySQL<br>Data Warehouse)]
    C -->|Visualize| D[Apache Superset<br>Dashboards]
    
    style A fill:#4F83C3,stroke:#333,stroke-width:2px,color:#fff
    style B fill:#E25A1C,stroke:#333,stroke-width:2px,color:#fff
    style C fill:#00758F,stroke:#333,stroke-width:2px,color:#fff
    style D fill:#32B67A,stroke:#333,stroke-width:2px,color:#fff
```

The pipeline consists of the following core components:

*   **Apache Cassandra**: Acts as the source database, storing raw tracking events.
*   **Apache Spark**: The core processing engine (Master & Worker). It runs an ETL script (`spark-apps/etl_pipeline.py`) to extract data from Cassandra, perform transformations (building a star schema), and load the data into MySQL.
*   **MySQL**: Acts as the Data Warehouse. It stores the transformed data in a Star Schema format (Dimension and Fact tables) and maintains a watermark for incremental loads.
*   **Apache Superset**: A Business Intelligence (BI) web application connected to MySQL for data visualization and dashboarding.

## 📊 Dashboard Preview

![Superset Dashboard Preview](images/etl-master-dashboard-2026-07-23T14-33-08.400Z.jpg)

## 🗄 Data Model (Star Schema)

The transformation process in Spark converts raw events into a Star Schema, suitable for analytics in Superset.

**Dimension Tables:**
*   `dim_date`: Time-based dimensions (hour, day, week, month, etc.).
*   `dim_user`: User information.
*   `dim_device`: Device information (browser, screen resolution, user agent, etc.).
*   `dim_campaign`: Marketing campaign tracking (UTM parameters).
*   `dim_publisher`: Publisher information.
*   `dim_job`: Job tracking information.

**Fact Table:**
*   `fact_tracking_events`: The central fact table containing surrogate keys to dimensions and numerical metrics (like bid, event values).

## ⚙️ ETL Pipeline Features

The Spark ETL job (`spark-apps/etl_pipeline.py`) supports two execution modes:

1.  **Full Load (`--mode full`)**: Extracts all available data from Cassandra, processes it, and loads it into MySQL. Useful for initial setup or historical backfilling.
2.  **Incremental Load (`--mode incremental`)**: Runs continuously, polling for new data every 5 minutes (300 seconds). It uses a watermark (`etl_watermarks` table in MySQL) to keep track of the last processed timestamp, ensuring only new data is processed in each batch.

## 🚀 Getting Started

### Prerequisites
*   Docker
*   Docker Compose

### Running the Infrastructure

To start all services (Cassandra, MySQL, Spark Master, Spark Worker, and Superset), run the following command in the project root:

```bash
docker-compose up -d
```

Wait a few moments for all containers to initialize, especially Cassandra and MySQL which run init scripts on startup.

### Running the ETL Pipeline

You can submit the Spark job to the Spark Master container.

**Run Full Load:**
```bash
docker exec -it spark-master spark-submit /opt/spark-apps/etl_pipeline.py --mode full
```

**Run Incremental Load (Continuous Polling):**
```bash
docker exec -it spark-master spark-submit /opt/spark-apps/etl_pipeline.py --mode incremental
```

### Accessing the Services

*   **Spark UI (Master)**: http://localhost:8080
*   **Spark UI (Worker)**: http://localhost:8081
*   **Apache Superset**: http://localhost:8088 (Wait for initialization, default credentials usually depend on your custom Dockerfile/entrypoint).
*   **MySQL**: `localhost:3306` (Credentials defined in `docker-compose.yaml`)
*   **Cassandra**: `localhost:9042`

## 📁 Project Structure

```text
DataPipeline/
├── docker-compose.yaml        # Defines the multi-container Docker application
├── Dockerfile-spark           # Custom Dockerfile for building Spark image
├── Dockerfile.superset        # Custom Dockerfile for building Superset image
├── spark-apps/                # Contains PySpark application scripts
│   ├── etl_pipeline.py        # The main ETL logic
│   └── faked_data.py          # Script to generate mock data for testing
├── init/                      # Initialization scripts for databases (SQL/CQL)
└── cassandra-config/          # Custom configuration for Cassandra
```

## 🛠 Stopping the Services

To stop and remove the containers, run:
```bash
docker-compose down
```
To also remove the data volumes, use:
```bash
docker-compose down -v
```
