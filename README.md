# Data Pipelines with Apache Airflow

## Project Overview

An automated ETL pipeline built with Apache Airflow that extracts song and user activity data from S3, transforms it into a star schema in Amazon Redshift, and performs data quality validation. The pipeline runs hourly to ensure analytics teams have access to fresh, reliable data.

## Architecture

**Data Flow:** S3 (JSON) → Redshift Staging → Star Schema → Quality Checks

**Technologies:**
- Apache Airflow 2.7.0
- Amazon S3
- Amazon Redshift Serverless
- Python 3.9

## Custom Operators

### StageToRedshiftOperator
Stages JSON data from S3 to Redshift using the COPY command with dynamic parameterization.

### LoadFactOperator
Loads the songplays fact table using append-only mode to preserve historical records.

### LoadDimensionOperator
Loads dimension tables (users, songs, artists, time) with configurable truncate-insert or append modes.

### DataQualityOperator
Validates data integrity by checking for empty tables and raising errors on failed checks.

## DAG Configuration

- **Schedule:** Hourly ('0 * * * *')
- **Retries:** 3 attempts with 5-minute delays
- **Dependencies:** Proper task sequencing with parallel execution where possible

## Project Structure
'''
├── dags/
│   ├── final_project.py
│   └── udacity/common/final_project_sql_statements.py
├── plugins/operators/
│   ├── stage_redshift.py
│   ├── load_fact.py
│   ├── load_dimension.py
│   └── data_quality.py
└── screenshots/
    └── dag_successful_run.png
'''

## Pipeline Execution Flow

1. Begin execution
2. Stage events and songs from S3 (parallel)
3. Load songplays fact table
4. Load dimension tables (parallel)
5. Run data quality checks
6. End execution

## Key Features

- Parameterized operators for reusability
- Automated quality checks with pipeline failure on errors
- Parallel task execution for efficiency
- Secure credential management via Airflow connections
- Idempotent design for safe re-runs

---

**Udacity Data Pipelines Project**