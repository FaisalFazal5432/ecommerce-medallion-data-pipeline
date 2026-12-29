
# E-Commerce Medallion Data Pipeline

An end-to-end data engineering project that processes Brazilian e-commerce data using a Medallion Architecture (Bronze, Silver, and Gold). The pipeline uses Apache Airflow for orchestration, PySpark for data transformation, AWS S3 for storage, and DuckDB for analytical queries.

## Architecture

```text
Olist E-Commerce Dataset (CSV)
              |
              v
       AWS S3 - Bronze
         (Raw CSV)
              |
              v
       Apache Airflow
        (Orchestration)
              |
              v
       PySpark Processing
              |
              v
       AWS S3 - Silver
   (Cleaned Parquet Data)
              |
              v
       PySpark Data Modeling
              |
              v
        AWS S3 - Gold
 (Fact Tables, Dimensions,
    and Summary Tables)
              |
              v
           DuckDB
    (Analytical Queries)
```

## Technologies Used

- Python
- PySpark 3.5.6
- Apache Airflow 3.1.5
- AWS S3
- Boto3 1.41.5
- Docker and Docker Compose
- PostgreSQL 16 (Airflow metadata database)
- DuckDB 2.0.1
- Parquet
- Git and GitHub

## Dataset

This project uses the Brazilian E-Commerce Public Dataset by Olist.

Source: [Kaggle - Brazilian E-Commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

The dataset contains information about customers, orders, products, sellers, payments, reviews, geolocation, and product categories.

## Medallion Architecture

### Bronze Layer
- Stores the original CSV files in AWS S3.
- Preserves the source data without transformation.
- Uses Boto3 for ingestion.

### Silver Layer
- Cleans and standardizes raw data.
- Handles duplicate records.
- Converts data types.
- Applies data-quality rules.
- Stores processed datasets in Parquet format.

### Gold Layer

**Dimension tables**
- dim_customers
- dim_products
- dim_sellers
- dim_geolocation
- dim_date

**Fact tables**
- fact_orders
- fact_order_items
- fact_payments
- fact_reviews

**Summary tables**
- monthly_sales
- category_performance
- seller_performance
- customer_behavior

The Gold layer uses a dimensional modeling approach to support analytical queries.

## Pipeline Orchestration

Apache Airflow orchestrates the complete workflow:

1. Download Bronze data from AWS S3.
2. Transform raw datasets into Silver.
3. Upload Silver datasets to AWS S3.
4. Build Gold dimensions.
5. Build Gold fact tables.
6. Generate Gold summary tables.
7. Upload Gold datasets to AWS S3.
8. Run final data-quality validation.

The DAG contains 46 tasks and has completed a successful end-to-end run.

## Data Quality

The validation script checks all 22 Silver and Gold datasets for:

- Dataset existence.
- Non-empty data.
- Required key columns.
- Null primary keys.
- Duplicate primary keys.

All 22 datasets passed validation in the completed run.

## Project Structure

```text
ecommerce-medallion-data-pipeline/
│
├── dags/
│   └── ecommerce_medallion_pipeline.py
│
├── scripts/
│   ├── ingestion/
│   ├── silver/
│   ├── gold/
│   ├── validation/
│   └── s3_upload_utils.py
│
├── requirements.txt
├── Dockerfile
├── docker-compose.yaml
├── .gitignore
└── README.md
```

Local datasets, Airflow logs, and credentials are excluded from Git.

## Running the Project

### Prerequisites
- Docker Desktop
- AWS account with an S3 bucket
- AWS IAM credentials with the required S3 permissions
- Git

### Setup

1. Clone the repository.
2. Create a `.env` file in the project root.
3. Configure the following environment variables:

```env
AIRFLOW_UID=50000
AWS_ACCESS_KEY_ID=your_access_key
AWS_SECRET_ACCESS_KEY=your_secret_key
AWS_DEFAULT_REGION=ap-southeast-2
```

4. Update the S3 bucket name in the ingestion and upload scripts.
5. Download the Olist dataset and extract the CSV files into `data/raw/`.
6. Build and start the containers:

```powershell
docker compose up -d --build
```

7. Open Airflow:

`http://localhost:8080`

8. Trigger the `ecommerce_medallion_pipeline` DAG from the Airflow interface.

**Important:** Never commit `.env` or AWS credentials to GitHub.

## Analytical Queries

Gold datasets are stored in Parquet format and can be queried locally using DuckDB.

Example:

```sql
SELECT *
FROM read_parquet(
    'data/gold/monthly_sales/*.parquet'
);
```

## Project Status

Completed:
- Bronze ingestion to AWS S3.
- Silver transformations and uploads.
- Gold dimensional modeling and summary tables.
- Airflow orchestration.
- Data-quality validation.
- Successful end-to-end DAG execution.

## Author

Faisal Fazal

GitHub: @FaisalFazal5432

Project: E-Commerce Medallion Data Pipeline
