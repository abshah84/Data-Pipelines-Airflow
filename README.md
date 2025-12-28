# Data Pipelines with Airflow - Udacity Project

## Project Overview
This project builds an automated ETL pipeline using Apache Airflow to load and transform data from S3 into Amazon Redshift for the Sparkify music streaming company.

## Project Structure
'''
Data-Pipelines/
├── dags/
│   ├── final_project.py              # Main DAG definition with task dependencies
│   └── udacity/common/
│       └── final_project_sql_statements.py  # SQL transformation queries
├── plugins/
│   └── operators/
│       ├── stage_redshift.py         # Stages data from S3 to Redshift
│       ├── load_fact.py              # Loads songplays fact table
│       ├── load_dimension.py         # Loads dimension tables
│       └── data_quality.py           # Runs data quality checks
└── screenshots/
    └── dag_successful_run.png        # DAG execution proof
'''

## Custom Operators

### StageToRedshiftOperator
- Copies JSON data from S3 to Redshift staging tables
- Uses dynamic S3 paths with templated fields
- Implements COPY command with AWS credentials

### LoadFactOperator
- Loads songplays fact table from staging tables
- Append-only mode for fact data

### LoadDimensionOperator
- Loads dimension tables (users, songs, artists, time)
- Supports both truncate-insert and append modes
- Configurable via 'append_mode' parameter

### DataQualityOperator
- Validates data loaded correctly
- Checks for empty tables
- Parametrized tests
- Raises errors on quality check failures

## Pipeline Flow
1. Begin execution
2. Stage events and songs from S3 to Redshift (parallel)
3. Load songplays fact table
4. Load dimension tables (parallel)
   - Users
   - Songs
   - Artists
   - Time
5. Run data quality checks
6. End execution

## DAG Configuration
- **Schedule**: Runs hourly ('0 * * * *')
- **Retries**: 3 attempts with 5-minute delay
- **Catchup**: Disabled
- **Start Date**: November 1, 2018

## Data Sources
- **Log data**: S3 bucket containing user activity logs (JSON format)
- **Song data**: S3 bucket containing song metadata (JSON format)

## Technologies Used
- Apache Airflow 2.7.0
- Amazon S3
- Amazon Redshift Serverless
- Python 3.9
- PostgreSQL (Redshift)

## Project Requirements Met
✅ DAG runs without errors  
✅ Proper task dependencies configured  
✅ Default args with owner, retries, retry_delay, catchup  
✅ Hourly schedule implemented  
✅ Dynamic parameterized operators  
✅ Data quality checks with error handling  
✅ Append/delete modes for dimension loading  


**Udacity Data Pipelines Project**