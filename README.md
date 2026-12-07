# Customer Revenue Data Platform

An end-to-end data engineering project built around the Telco Customer Churn dataset to transform raw customer data into structured, validated, and analytics-ready data in PostgreSQL.

The platform is designed to support customer churn and recurring revenue analysis by establishing a reliable data pipeline from ingestion to transformation.

## Business Problem

Customer churn directly affects recurring revenue and long-term business performance.

This project focuses on preparing reliable customer data to help answer three business questions:

- Why are customers leaving?
- Which customer segments are at greater risk of churn?
- How is customer churn affecting recurring revenue?

## Project Objectives

- Build a structured Python-based data ingestion pipeline.
- Store raw customer data in PostgreSQL.
- Validate incoming data and handle invalid records.
- Maintain ingestion audit information.
- Support snapshot and recovery operations.
- Orchestrate data processing workflows.
- Transform raw data into analytics-ready models using dbt.
- Apply data quality tests to maintain data reliability.

## Technology Stack

| Area | Technologies |
|---|---|
| Programming | Python |
| Data Processing | Pandas, NumPy |
| Database | PostgreSQL |
| Database Migrations | SQL, SQLAlchemy |
| Data Transformation | dbt |
| Workflow Orchestration | Apache Airflow |
| Containerization | Docker, Docker Compose |
| Testing | Pytest |
| Package Management | uv |

## Architecture

The project follows a modular pipeline architecture:

```text
Telco Customer Churn Dataset
             |
             v
      Data Ingestion
             |
             v
     Data Validation
             |
       +-----+-----+
       |           |
       v           v
  Valid Data   Invalid Data
       |           |
       v           v
  PostgreSQL   Quarantine
   Raw Layer   / Audit
       |
       v
  Data Transformation
       |
       v
       dbt
       |
       v
  Analytics Models
       |
       v
  PostgreSQL Marts
```

## Project Structure

```text
customer-revenue-data-platform/
|
|-- airflow/          # Workflow orchestration
|-- config/           # Application configuration
|-- dashboards/       # Reserved for future BI work
|-- data/             # Local data and ingestion directories
|-- database/         # Database connections and migrations
|-- ingestion/        # Data ingestion components
|-- orchestration/    # Pipeline orchestration logic
|-- profiling/        # Data profiling utilities
|-- tests/            # Automated tests
|-- transformation/   # dbt project and SQL models
|-- validation/       # Data validation components
|
|-- .env.example      # Environment variable template
|-- docker-compose.yml
|-- pyproject.toml
|-- uv.lock
|-- .gitignore
|-- .dockerignore
```

## Data Pipeline

### 1. Data Ingestion

Python-based ingestion components process incoming customer data and load records into PostgreSQL.

### 2. Data Validation

Incoming records are checked for data quality issues. Invalid records are handled separately rather than being treated as valid customer data.

### 3. PostgreSQL Storage

The database organizes data into schemas for different pipeline responsibilities:

- `raw` — ingested source data
- `staging` — intermediate transformation layer
- `marts` — analytics-ready models
- `audit` — ingestion and operational records

### 4. Database Migrations

Version-controlled SQL migrations manage database schema changes. The migration runner tracks applied migrations and uses an advisory lock to coordinate migration execution.

### 5. Data Transformation

dbt transforms the stored data into structured models for downstream analysis.

### 6. Data Quality Testing

dbt tests and Python tests help verify data integrity, uniqueness, accepted values, and other defined quality expectations.

## Analytics Models

The project includes analytics-ready models such as:

- `dim_customers` — customer-level dimensional data.
- `fct_customer_revenue` — customer revenue fact data.

These models provide a foundation for future churn and recurring revenue analysis.

## Setup

### Prerequisites

- Python 3.12
- Docker Desktop
- Git
- uv package manager

### 1. Clone the repository

```bash
git clone <YOUR_GITHUB_REPOSITORY_URL>
cd customer-revenue-data-platform
```

### 2. Configure environment variables

Create a local `.env` file using `.env.example` as the template.

Update the values according to your local environment.

### 3. Install dependencies

```bash
uv sync
```

### 4. Start PostgreSQL

```bash
docker compose up -d
```

### 5. Verify the database and transformation configuration

Use the project's configured database connection and dbt profile to verify connectivity before running pipeline operations.

```bash
uv run dbt debug
```

## Testing

The project uses Pytest for Python-level testing and dbt tests for transformation-level data quality checks.

Run the migration runner tests:

```bash
uv run pytest -q tests/test_migration_runner.py
```

Run dbt data quality tests:

```bash
uv run dbt test
```

## Current Project Status

**Implemented:**
- Python-based ingestion components
- PostgreSQL database structure
- SQL migration management
- Data validation and profiling
- Ingestion audit and operational components
- Snapshot and recovery functionality
- dbt transformations and analytics models
- Automated Python and dbt tests

**Future Work:**
- Power BI dashboards
- Executive churn overview
- Customer segment risk analysis
- Recurring revenue and churn impact visualization

## Dataset

This project uses the Telco Customer Churn dataset.

The dataset is used as the source for customer-level analysis and recurring revenue modelling.

The raw dataset is not committed to the repository. Users should obtain the dataset separately and configure its location for local ingestion.

## Project Focus

The primary focus is building a reliable and maintainable data pipeline that prepares customer data for business analytics.

The project separates ingestion, validation, storage, transformation, and analytics layers to make the workflow easier to maintain and extend.

---

**Project:** Customer Revenue Data Platform
**Domain:** Data Engineering | Customer Analytics | Revenue Analytics
**Status:** Pipeline development and stabilization
