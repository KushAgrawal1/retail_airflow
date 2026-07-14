# Retail Sales ETL Pipeline using Airflow + AWS

Modern Data Engineering project built with **Docker**, **Apache Airflow**, **uv**, and **AWS**.

## Project Overview
- End-to-end **ELT pipeline** for retail sales data
- Demonstrates orchestration, cloud integration, and XCom usage
- Perfect for UK Graduate Data Engineer applications

## Features
- Simulated retail transactions (London, Manchester, Birmingham stores)
- Data transformation with pandas + XCom
- Load data to **AWS S3** in Parquet format
- **AWS Glue** crawler for cataloging
- Fully containerized with Docker + uv

## Tech Stack
- **Airflow** (TaskFlow API)
- **Docker** + **docker-compose**
- **uv** (fast Python package manager)
- **AWS** (S3, Glue, IAM)
- Python 3.11, pandas, boto3

## How to Run Locally

1. Clone the repo
2. `uv sync`
3. `docker compose build`
4. `docker compose up -d`
5. Open Airflow UI: http://localhost:8080 (username: `admin`, password: `admin`)
6. Trigger the `retail_sales_etl` DAG

## Architecture Diagram
*(You can add a diagram later using draw.io)*

## Future Improvements
- Add dbt for transformations
- Athena dashboards
- Terraform for infrastructure
- Data quality checks with Great Expectations