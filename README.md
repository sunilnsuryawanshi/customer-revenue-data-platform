# Customer Revenue Data Platform

An end-to-end customer data engineering and analytics platform built with Python, PostgreSQL, Apache Airflow, and dbt. The platform ingests customer data, validates and stores it in PostgreSQL, manages ingestion reliability, and transforms it into analytics-ready customer and revenue models.

---

## 1. Business Problem

Customer churn directly affects recurring revenue and long-term business performance. Organizations need reliable data pipelines to understand customer behaviour, identify churn-related patterns, and analyze revenue across customer segments.

This project is built around the following business questions:

- Why are customers leaving?
- Which customer segments are at greater risk of churn?
- How does customer churn affect recurring revenue?
- How can customer data be prepared for reliable business analysis?

The project uses the Telco Customer Churn dataset to build the data engineering foundation for customer and revenue analytics.

## 2. Project Objectives

- Build a structured data ingestion pipeline using Python.
- Validate incoming customer data before database loading.
- Store source data in PostgreSQL using a structured schema design.
- Implement reliable ingestion workflows with retry and snapshot recovery mechanisms.
- Orchestrate scheduled ingestion tasks using Apache Airflow.
- Transform raw data into analytics-ready models using dbt.
- Apply data quality checks to maintain consistency across transformation layers.

## 3. Key Engineering Capabilities

| Area | Implementation |
|---|---|
| Data ingestion | Python-based ingestion service and orchestration CLI |
| Data validation | Structured validation of incoming customer data |
| Database | PostgreSQL 17 |
| Database management | Versioned SQL migrations and migration history |
| Reliability | Retry handling, snapshots, and recovery workflows |
| Orchestration | Apache Airflow DAGs |
| Transformation | dbt models and SQL transformations |
| Data quality | dbt data tests and ingestion validation |
| Environment management | uv, Docker, and environment variables |

## 4. Technology Stack

- **Language:** Python 3.12
- **Database:** PostgreSQL 17
- **Data processing:** Pandas, NumPy
- **Orchestration:** Apache Airflow 3.4
- **Transformation:** dbt
- **Database connectivity:** psycopg, SQLAlchemy
- **Validation:** Pydantic
- **Dependency management:** uv
- **Containerization:** Docker and Docker Compose
- **Testing:** pytest

## 5. Architecture

```mermaid
flowchart TD
    A["Telco Customer Churn CSV"] --> B["Incoming Data Directory"]
    B --> C["Airflow Scheduled Discovery"]
    C --> D["File Validation"]
    D --> E["Python Ingestion Service"]
    E --> F["PostgreSQL Raw Schema"]
    F --> G["dbt Transformations"]
    G --> H["Staging Models"]
    H --> I["Analytics Marts"]
    I --> J["Customer and Revenue Analysis"]

    E --> K["Ingestion Metadata and Audit"]
    E --> L["Snapshot Management"]
    L --> M["Recovery Workflow"]
    E --> N["Retry Management"]
    N --> O["Retry Dispatcher DAG"]
```

### High-level data flow

1. Customer source files are placed in the incoming data directory.
2. Airflow periodically scans the directory and discovers eligible CSV files.
3. The ingestion workflow validates the file and dispatches the ingestion process.
4. Python ingestion components process the source data and load it into PostgreSQL.
5. Ingestion metadata and audit information support tracking and operational reliability.
6. Snapshot and retry components support recovery and failed-ingestion handling.
7. dbt transforms the stored data into staging and analytics-ready mart models.
8. The resulting models provide a foundation for customer churn and recurring revenue analysis.

## 6. Repository Structure

```text
customer-revenue-data-platform/
│
├── airflow/
│   └── dags/
│       ├── customer_ingestion_dag.py
│       ├── retry_dispatcher_dag.py
│       └── snapshot_recovery_dag.py
│
├── config/
│
├── data/
│   ├── incoming/
│   ├── processed/
│   ├── raw/
│   └── snapshots/
│
├── database/
│
├── ingestion/
│   ├── ingestion_service.py
│   ├── retry_manager.py
│   ├── snapshot_manager.py
│   ├── snapshot_recovery.py
│   ├── snapshot_registration.py
│   └── source_reader.py
│
├── orchestration/
│   ├── cli.py
│   └── services.py
│
├── profiling/
│
├── tests/
│
├── transformation/
│   ├── models/
│   │   ├── staging/
│   │   └── marts/
│   └── dbt_project.yml
│
├── validation/
│
├── .env.example
├── .gitignore
├── docker-compose.yml
├── pyproject.toml
├── uv.lock
└── README.md
```

**Directory overview**

- `airflow/` — Airflow DAG definitions and orchestration configuration.
- `config/` — Application configuration and environment settings.
- `data/` — Local source, incoming, processed, and snapshot storage.
- `database/` — Database-related SQL and migration components.
- `ingestion/` — Source reading, ingestion, retry, and snapshot management.
- `orchestration/` — CLI and services coordinating ingestion operations.
- `profiling/` — Data profiling components.
- `tests/` — Automated tests.
- `transformation/` — dbt project containing staging and mart models.
- `validation/` — Data validation components.

Generated data and environment files are excluded from version control where appropriate. The source CSV must be obtained separately.

## 7. Data Ingestion and Orchestration

The project supports both direct CLI-based ingestion and scheduled Airflow orchestration.

### CLI operations

The orchestration CLI exposes three operations:

| Command | Purpose |
|---|---|
| `ingest-file` | Register and process a specified source file |
| `dispatch-retries` | Dispatch and execute due ingestion retries |
| `recover` | Recover pending snapshot registrations |

Example:

```powershell
uv run python -m orchestration.cli ingest-file --source-path data/raw/WA_Fn-UseC_-Telco-Customer-Churn.csv
```

Dispatch due retries:

```powershell
uv run python -m orchestration.cli dispatch-retries --batch-size 10
```

Recover pending snapshot registrations:

```powershell
uv run python -m orchestration.cli recover
```

### Airflow workflows

The project includes three DAGs:

| DAG | Responsibility |
|---|---|
| `customer_ingestion_pipeline` | Discovers, ingests, and archives incoming customer files |
| `retry_dispatcher_dag` | Handles scheduled retry dispatch |
| `snapshot_recovery_dag` | Handles snapshot recovery operations |

The customer ingestion DAG:

- Runs on a one-minute schedule.
- Scans the configured `data/incoming/` directory.
- Accepts CSV files.
- Requires files to be at least 60 seconds old before processing.
- Uses dynamically mapped processing tasks.
- Allows one active DAG run and up to four active tasks.
- Archives processed files and identifies duplicate registrations.

**Important:** The incoming directory is scanned during scheduled DAG runs. It is not a real-time filesystem watcher.

## 8. PostgreSQL and Data Transformation

PostgreSQL is used as the primary application database.

The database uses separate schemas to organize source data, transformations, analytics models, and operational records.

| Schema | Purpose |
|---|---|
| `raw` | Source customer data |
| `staging` | Intermediate transformation models |
| `marts` | Analytics-ready customer and revenue models |
| `audit` | Operational and migration-related records |

### dbt transformation layer

The dbt project is located in `transformation/`.

It contains staging and mart models that prepare customer data for downstream analytics.

The implemented mart layer includes:

- `dim_customers` — Customer dimension model.
- `fct_customer_revenue` — Customer revenue fact model.

The models are designed to provide a structured foundation for customer segmentation, churn analysis, and recurring revenue analysis.

### Data quality

dbt tests are used to validate transformation models and their data quality expectations.

The ingestion and database components also include validation and operational safeguards to support reliable data processing.

## 9. Getting Started

### Prerequisites

Install the following:

- Python 3.12
- uv
- Docker Desktop
- Docker Compose

### Step 1: Clone the repository

```powershell
git clone https://github.com/sunilnsuryawanshi/customer-revenue-data-platform.git

cd customer-revenue-data-platform
```

### Step 2: Configure environment variables

Create a local environment file:

```powershell
Copy-Item .env.example .env
```

Update `.env` with your local configuration.

At minimum, configure:

- PostgreSQL database credentials.
- Airflow metadata database credentials.
- A valid Airflow Fernet key.
- Airflow API and JWT secrets.

Do not commit `.env` or expose credentials in the repository.

### Step 3: Obtain the dataset

Obtain the Telco Customer Churn CSV dataset separately.

Place the file at:

```text
data/raw/WA_Fn-UseC_-Telco-Customer-Churn.csv
```

The dataset is not committed to this repository.

### Step 4: Install Python dependencies

```powershell
uv sync --all-groups
```

### Step 5: Start PostgreSQL

```powershell
docker compose up -d postgres
```

Check the database service:

```powershell
docker compose ps
```

The application PostgreSQL service is exposed locally on port `5433`.

### Step 6: Run ingestion

Use the CLI to process a source file:

```powershell
uv run python -m orchestration.cli ingest-file --source-path data/raw/WA_Fn-UseC_-Telco-Customer-Churn.csv
```

### Step 7: Run dbt checks

From the project root:

```powershell
uv run dbt debug --project-dir transformation
```

Run the transformation tests:

```powershell
uv run dbt test --project-dir transformation
```

### Step 8: Start Airflow

After configuring all required Airflow environment variables:

```powershell
docker compose up -d --build
```

Check service status:

```powershell
docker compose ps
```

Access the Airflow web interface at:

```text
http://localhost:8080
```

Use the credentials configured for the Airflow authentication setup.

The DAGs are configured to be paused when created. Review and enable the required DAGs in the Airflow interface before expecting scheduled runs.

## 10. Testing and Verification

The project has undergone targeted testing of its migration and transformation components.

### Migration runner tests

Command:

```powershell
uv run pytest -q tests/test_migration_runner.py
```

Verified result:

```text
47 passed
```

These tests cover migration runner behaviour, including migration-history bootstrap and safety checks.

### dbt data tests

Command:

```powershell
uv run dbt test --project-dir transformation
```

Verified result:

```text
33 data tests passed
0 warnings
0 errors
```

The recorded dbt project discovery included:

- 8 models
- 33 data tests
- 1 source

These results describe the targeted migration tests and dbt tests, not the entire pytest suite.

## 11. Current Implementation Status

| Component | Status |
|---|---|
| Python ingestion service | Implemented |
| Incoming file validation | Implemented |
| PostgreSQL integration | Implemented |
| Versioned database migrations | Implemented |
| Migration history safeguards | Implemented |
| Snapshot management and recovery | Implemented |
| Retry management | Implemented |
| Airflow ingestion orchestration | Implemented |
| Retry and recovery DAGs | Implemented |
| dbt staging and mart models | Implemented |
| Targeted migration tests | Passed |
| dbt data tests | Passed |
| Power BI dashboards | Future scope |

## 12. Future Enhancements

The current deliverable focuses on the data engineering pipeline and analytics-ready data layer.

Potential future enhancements include:

- Power BI dashboards for executive and customer churn analysis.
- Additional customer segmentation and revenue metrics.
- Expanded pipeline monitoring and operational reporting.
- Further analytical models and business-focused insights.

## 13. Project Outcome

This project demonstrates an end-to-end data engineering workflow, covering source ingestion, validation, PostgreSQL storage, database migration management, recovery mechanisms, scheduled orchestration, and dbt-based transformation.

It establishes a reliable data foundation for customer churn and revenue analytics while keeping the analytical presentation layer as a separate future enhancement.

---

**Repository:** [customer-revenue-data-platform](https://github.com/sunilnsuryawanshi/customer-revenue-data-platform)