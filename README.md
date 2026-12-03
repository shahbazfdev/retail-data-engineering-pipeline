# End-to-End Retail Data Engineering & Analytics Pipeline

[![Airflow](https://img.shields.io/badge/Orchestration-Apache_Airflow_2.7-017CEE?style=flat&logo=apache-airflow&logoColor=white)](https://airflow.apache.org/)
[![dbt](https://img.shields.io/badge/Transform-dbt_Core-FF694B?style=flat&logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![Soda](https://img.shields.io/badge/Quality-Soda_Core-4B0082?style=flat)](https://www.soda.io/)
[![Google Cloud](https://img.shields.io/badge/Warehouse-Google_BigQuery-4285F4?style=flat&logo=google-cloud&logoColor=white)](https://cloud.google.com/bigquery)
[![Metabase](https://img.shields.io/badge/BI-Metabase-509EE3?style=flat&logo=metabase&logoColor=white)](https://www.metabase.com/)
[![Podman](https://img.shields.io/badge/Containers-Podman_%2F_Docker-892CA0?style=flat&logo=podman&logoColor=white)](https://podman.io/)

> **Engineered by [Shahbaz Fareed](https://github.com/shahbazfdev)**  
> Production-grade, fully containerized modern data pipeline that extracts, ingests, validates, models, and visualizes over 540,000 retail transactions using **Apache Airflow**, **Google Cloud Storage (GCS)**, **BigQuery**, **dbt**, **Soda Core**, and **Metabase**.

---

## Architecture Overview

```
                                  [online_retail.csv]
                                           │
                                           ▼
 ┌────────────────────────────────────────────────────────────────────────────────────────┐
 │ 1. Ingestion Layer (GCS & BigQuery)                                                    │
 │    Local CSV ──► Upload to GCS Bucket ──► Ingest into BigQuery (`retail.raw_invoices`) │
 └─────────────────────────────────────────┬──────────────────────────────────────────────┘
                                           ▼
 ┌────────────────────────────────────────────────────────────────────────────────────────┐
 │ 2. Ingestion Quality Gate (Soda Core)                                                  │
 │    Verify row counts, non-null invoice IDs, customer schema, and price constraints    │
 └─────────────────────────────────────────┬──────────────────────────────────────────────┘
                                           ▼
 ┌────────────────────────────────────────────────────────────────────────────────────────┐
 │ 3. Dimensional Modeling Layer (dbt + Cosmos)                                           │
 │    Star Schema Transformation in BigQuery:                                             │
 │    ├── dim_customer (surrogate key, ISO country mapping)                               │
 │    ├── dim_datetime (granular date, time, day, month, year, weekday dimensions)       │
 │    ├── dim_product  (surrogate key, stock code, product descriptions)                 │
 │    └── fct_invoices (transaction quantities, totals, joined surrogate keys)            │
 └─────────────────────────────────────────┬──────────────────────────────────────────────┘
                                           ▼
 ┌────────────────────────────────────────────────────────────────────────────────────────┐
 │ 4. Transformation Quality Gate (Soda Core)                                             │
 │    Verify dimensional integrity, key uniqueness, and schema validity                   │
 └─────────────────────────────────────────┬──────────────────────────────────────────────┘
                                           ▼
 ┌────────────────────────────────────────────────────────────────────────────────────────┐
 │ 5. Analytical Marts Layer (dbt + Cosmos)                                               │
 │    Aggregated reporting tables for business insights:                                  │
 │    ├── report_customer_invoices (top revenue per customer country & ISO)               │
 │    ├── report_product_invoices  (top selling products by quantity and revenue)         │
 │    └── report_year_invoices     (monthly/yearly revenue trends)                        │
 └─────────────────────────────────────────┬──────────────────────────────────────────────┘
                                           ▼
 ┌────────────────────────────────────────────────────────────────────────────────────────┐
 │ 6. Reporting Quality Gate (Soda Core)                                                  │
 │    Validate aggregations and non-null metrics across reporting marts                   │
 └─────────────────────────────────────────┬──────────────────────────────────────────────┘
                                           ▼
 ┌────────────────────────────────────────────────────────────────────────────────────────┐
 │ 7. BI & Visualization Layer (Metabase)                                                 │
 │    Interactive dashboards querying BigQuery marts on http://localhost:3000             │
 └────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## Tech Stack & Container Components

| Component | Technology | Role & Container Configuration |
| :--- | :--- | :--- |
| **Orchestrator** | Apache Airflow 2.7+ (Astro Runtime 9.2) | Manages DAG schedules, task retries, dependencies, and state |
| **Isolated Execution** | Python Virtual Environments | `soda_venv` and `dbt_venv` inside the container prevent dependency conflicts |
| **Object Storage** | Google Cloud Storage (GCS) | Staging data lake bucket for raw CSV files |
| **Data Warehouse** | Google BigQuery | Scalable serverless cloud analytical data warehouse |
| **Data Quality** | Soda Core | Programmatic data testing gatekeeper before and after transformations |
| **Data Transformations** | dbt-core + astronomer-cosmos | Modular SQL modeling and lineage graphs managed as Airflow TaskGroups |
| **BI Dashboards** | Metabase | Local containerized dashboard engine querying BigQuery |
| **Container Engine** | Podman 5.8 / Docker Engine | Full rootless Linux container execution via docker-podman wrapper |

---

## Project Structure

```
├── dags/
│   └── retail.py                   # Main Airflow DAG defining the end-to-end pipeline
├── Dockerfile                      # Custom Astro image with isolated soda_venv & dbt_venv
├── docker-compose.yml              # Complete containerized compose configuration
├── docker-compose.override.yml     # Metabase BI service definition
├── .env.example                    # Environment configuration template
├── include/
│   ├── data/
│   │   ├── online_retail.csv       # Source transactions dataset (~540k rows, 44.5 MB)
│   │   └── country.csv             # ISO country code lookup table
│   ├── dbt/
│   │   ├── dbt_project.yml         # dbt project settings
│   │   ├── profiles.yml            # BigQuery profile configuration with env vars
│   │   ├── cosmos_config.py        # Astronomer Cosmos execution and profile config
│   │   ├── packages.yml            # dbt dependencies (dbt-labs/dbt_utils)
│   │   ├── seeds/country.csv       # Country seed table
│   │   └── models/
│   │       ├── sources/sources.yml # BigQuery source table definitions
│   │       ├── transform/          # Star schema dimensions & facts (dim_*, fct_*)
│   │       └── report/             # Analytical aggregated marts (report_*)
│   ├── gcp/
│   │   ├── service_account.json    # Your GCP Service Account JSON key (git-ignored)
│   │   └── service_account.json.example
│   ├── metabase-data/              # Local persistent volume for Metabase database
│   └── soda/
│       ├── configuration.yml       # Soda data source & BigQuery credentials
│       ├── check_function.py       # Reusable Soda scanner execution function
│       └── checks/                 # Declarative YAML quality checks
│           ├── sources/            # Ingestion data checks
│           ├── transform/          # Dimension & fact table checks
│           └── report/             # Reporting mart checks
└── requirements.txt                # Airflow Python provider dependencies
```

---

## Getting Started: Containerized Setup

This setup is optimized for **Linux (Fedora, Ubuntu, Debian, RHEL)** using **Podman** with the `docker-podman` wrapper, as well as native Docker Engine.

### 1. Clone & Prerequisites

```bash
# Clone the repository
git clone https://github.com/shahbazfdev/retail-data-engineering-pipeline.git
cd retail-data-engineering-pipeline

# Enable and start the rootless Podman user socket
systemctl --user enable --now podman.socket

# Export DOCKER_HOST for the current user
export DOCKER_HOST=unix:///run/user/$UID/podman/podman.sock

# Verify docker commands route to Podman
docker version
```

> **Note on Port Conflicts**: If you have other Airflow containers running on ports `8080` or `5432`, stop them before starting:
> ```bash
> docker stop $(docker ps -q --filter name=airflow)
> ```

---

### 2. Configure GCP Credentials & Environment

1. **Create a Google Cloud Project** with **BigQuery** and **Cloud Storage** APIs enabled.
2. **Create a Service Account** with the following roles:
   - `BigQuery Admin`
   - `Storage Admin`
3. **Generate and download a JSON Key**:
   - Save the key file as:
     ```bash
     include/gcp/service_account.json
     ```
4. **Create a GCS Bucket** (e.g. `retail-lakehouse-<your-name>`).
5. **Configure your `.env` file**:
   ```bash
   cp .env.example .env
   ```
   Edit `.env` with your project ID and bucket:
   ```dotenv
   GCP_PROJECT_ID=your-actual-gcp-project-id
   GCS_BUCKET=your-actual-gcs-bucket-name
   BQ_DATASET=retail
   AIRFLOW_WEBSERVER_PORT=8080
   ```

---

### 3. Launch the Pipeline in Containers

You can run the entire pipeline containerized using either **Standard Docker Commands** or the **Astronomer CLI**:

#### Option A: Using Docker / Podman Compose (Standard)

```bash
# 1. Build the customized Airflow image with isolated virtual environments
docker compose build

# 2. Start all services in the background (Postgres, Webserver, Scheduler, Triggerer, Metabase)
docker compose up -d

# 3. Check container status
docker compose ps
```

#### Option B: Using Astronomer CLI (`astro`)

If you have the Astro CLI installed (`curl -sSL install.astronomer.io | bash -s -- -b ~/.local/bin`):

```bash
astro dev start
```

---

### 4. Access Web Interfaces

| Service | URL | Credentials |
| :--- | :--- | :--- |
| **Airflow Webserver** | [http://localhost:8080](http://localhost:8080) | `admin` / `admin` |
| **Metabase BI** | [http://localhost:3000](http://localhost:3000) | Setup wizard on initial launch |
| **Postgres Database** | `localhost:5432` | `airflow` / `airflow` |

---

### 5. Setup the GCP Airflow Connection

If not automatically provisioned via environment variables:
1. Open the Airflow Web UI at [http://localhost:8080](http://localhost:8080).
2. Navigate to **Admin** → **Connections** → **Add a new record**.
3. Configure the connection:
   - **Connection Id**: `gcp`
   - **Connection Type**: `Google Cloud`
   - **Project Id**: `<your-gcp-project-id>`
   - **Keyfile Path**: `/usr/local/airflow/include/gcp/service_account.json`
4. Click **Save**.

---

### 6. Triggering & Monitoring the Pipeline

1. In the Airflow UI, unpause the **`retail`** DAG.
2. Click **Trigger DAG**.
3. Monitor the sequential execution flow:
   - `create_retail_dataset`: Ensures dataset `retail` exists in BigQuery.
   - `upload_csv_to_gcs` & `upload_country_to_gcs`: Streams data to your cloud bucket.
   - `gcs_to_raw` & `load_country`: Ingests files into BigQuery raw tables.
   - `check_load`: Executes Soda scan validating initial raw data ingestion.
   - `transform`: Executes dbt models (`dim_customer`, `dim_datetime`, `dim_product`, `fct_invoices`).
   - `check_transform`: Verifies dimensional modeling integrity.
   - `report`: Builds aggregated analytical marts.
   - `check_report`: Runs final quality gates before BI availability.

---

### 7. Exploring Data in Metabase

1. Open [http://localhost:3000](http://localhost:3000).
2. Complete the initial admin setup.
3. Add a new database:
   - **Database Type**: `BigQuery`
   - **Service Account Key**: Upload `include/gcp/service_account.json`
   - **Project ID**: Your GCP Project ID
   - **Dataset**: `retail`
4. Explore the modeled reporting tables:
   - `report_customer_invoices` (Top sales by country)
   - `report_product_invoices` (Best performing inventory items)
   - `report_year_invoices` (Revenue seasonality & annual growth)

---

## Helpful Container Commands

```bash
# View real-time logs from the Airflow scheduler
docker compose logs -f airflow-scheduler

# Follow Airflow webserver logs
docker compose logs -f airflow-webserver

# Open an interactive shell inside the Airflow container
docker compose exec airflow-webserver bash

# Run dbt commands manually inside the container's dbt venv
docker compose exec airflow-webserver bash -c "source /usr/local/airflow/dbt_venv/bin/activate && cd /usr/local/airflow/include/dbt && dbt debug"

# Run Soda scan manually inside the container's soda venv
docker compose exec airflow-webserver bash -c "source /usr/local/airflow/soda_venv/bin/activate && cd /usr/local/airflow && python3 -c 'from include.soda.check_function import check; check(\"manual_test\", \"sources\")'"

# Stop all pipeline containers
docker compose down

# Stop and wipe volume data (clean reset)
docker compose down -v
```

---

## License & Credits

Developed with modern data engineering standards by **[Shahbaz Fareed](https://github.com/shahbazfdev)**.  
Released under the MIT License.

---

## Portfolio & Technical Write-Up

- **Project Overview:** [Retail Data Lakehouse Analytics Pipeline](https://shahbazfdev.github.io/projects/retail-data-lakehouse-analytics-pipeline/)
- **Architecture Deep Dive:** [End-to-End Retail Data Lakehouse: Apache Airflow, BigQuery, dbt Core, Cosmos & Soda Core](https://shahbazfdev.github.io/blog/retail-data-lakehouse-airflow-dbt-soda-bigquery/)
