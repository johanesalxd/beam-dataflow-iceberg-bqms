"""
Configuration file for the Beam Iceberg demo.

Shared constants for:
- beam_iceberg_demo.py      -- Batch demo (8 pipelines, BigQueryIO + Managed I/O)
- beam_iceberg_date_demo.py -- DATE fix demo (IcebergIO with cross-language DATE cast)
"""

# GCP Project Configuration
GCP_PROJECT = "your-project-id"
BQ_DATASET = "your-dataset-name"
GCS_BUCKET = "gs://your-bucket-name"
# GCS_WAREHOUSE_PATH = f'{GCS_BUCKET}/iceberg-warehouse'
REGION = "us-central1"

# Table Configuration
# BigQuery table (standard)
BQ_TABLE_NAME = f"{GCP_PROJECT}.{BQ_DATASET}.employee_demo_table"
# BigQuery table for Managed I/O
BQ_MANAGEDIO_TABLE_NAME = f"{GCP_PROJECT}.{BQ_DATASET}.employee_demo_table_managedio"
# BigQuery Iceberg table (standard)
BQ_ICEBERG_TABLE_NAME = f"{GCP_PROJECT}.{BQ_DATASET}.employee_demo_table_iceberg"
# BigQuery table for Managed I/O Iceberg
BQ_ICEBERG_MANAGEDIO_TABLE_NAME = f"{BQ_DATASET}.employee_demo_table_iceberg_managedio"
# IcebergIO DATE fix demo table (beam_iceberg_date_demo.py)
BQ_ICEBERG_DATE_TABLE_NAME = f"{BQ_DATASET}.employee_date_demo_iceberg"

# Rich sample data for demonstration
SAMPLE_DATA = [
    {
        "id": 1,
        "name": "Alice Johnson",
        "age": 30,
        "city": "New York",
        "salary": 75000.50,
        "is_active": True,
        "department": "Engineering",
        "created_at": "2024-01-15T10:30:00Z",
    },
    {
        "id": 2,
        "name": "Bob Smith",
        "age": 25,
        "city": "San Francisco",
        "salary": 68000.00,
        "is_active": True,
        "department": "Product",
        "created_at": "2024-02-20T14:15:00Z",
    },
    {
        "id": 3,
        "name": "Charlie Brown",
        "age": 35,
        "city": "Chicago",
        "salary": 82000.75,
        "is_active": False,
        "department": "Engineering",
        "created_at": "2024-01-10T09:00:00Z",
    },
    {
        "id": 4,
        "name": "Diana Prince",
        "age": 28,
        "city": "Seattle",
        "salary": 71500.25,
        "is_active": True,
        "department": "Marketing",
        "created_at": "2024-03-05T11:45:00Z",
    },
    {
        "id": 5,
        "name": "Eve Wilson",
        "age": 32,
        "city": "Boston",
        "salary": 79000.00,
        "is_active": True,
        "department": "Engineering",
        "created_at": "2024-02-28T16:20:00Z",
    },
    {
        "id": 6,
        "name": "Frank Miller",
        "age": 42,
        "city": "Austin",
        "salary": 95000.00,
        "is_active": True,
        "department": "Management",
        "created_at": "2024-01-05T08:30:00Z",
    },
]

# Sample data for beam_iceberg_date_demo.py -- extends the employee schema with
# DATE fields (hire_date, birth_date) represented as ISO-8601 strings.
# The cross-language DateFieldCastTransform converts these to Iceberg DATE columns.
SAMPLE_DATA_WITH_DATES = [
    {
        "id": 1,
        "name": "Alice Johnson",
        "department": "Engineering",
        "hire_date": "2024-01-15",
        "birth_date": "1994-06-20",
        "salary": 75000.50,
    },
    {
        "id": 2,
        "name": "Bob Smith",
        "department": "Product",
        "hire_date": "2023-07-01",
        "birth_date": "1998-11-03",
        "salary": 68000.00,
    },
    {
        "id": 3,
        "name": "Charlie Brown",
        "department": "Engineering",
        "hire_date": "2022-03-10",
        "birth_date": "1989-02-14",
        "salary": 82000.75,
    },
    {
        "id": 4,
        "name": "Diana Prince",
        "department": "Marketing",
        "hire_date": "2024-03-05",
        "birth_date": "1996-09-30",
        "salary": 71500.25,
    },
    {
        "id": 5,
        "name": "Eve Wilson",
        "department": "Engineering",
        "hire_date": "2023-11-20",
        "birth_date": "1992-04-08",
        "salary": 79000.00,
    },
    {
        "id": 6,
        "name": "Frank Miller",
        "department": "Management",
        "hire_date": "2019-06-01",
        "birth_date": "1981-12-25",
        "salary": 95000.00,
    },
]
