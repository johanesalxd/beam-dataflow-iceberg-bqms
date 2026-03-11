# Apache Beam BigQuery and Managed I/O Demo

A demonstration of Apache Beam with standard BigQueryIO and Managed I/O for BigQuery operations. This demo showcases 8 different pipeline patterns for reading, writing, and copying data.

This repository contains three pipelines:
- **Batch demo** (`beam_iceberg_demo.py`): 8 sequential pipelines covering BigQueryIO and Managed I/O — described below.
- **IcebergIO DATE fix demo** (`beam_iceberg_date_demo.py`): Demonstrates the fix for [Beam issue #25946](https://github.com/apache/beam/issues/25946) — DATE fields written correctly to Iceberg via a cross-language Java transform. Requires Java 21, Maven, and Docker Desktop.
- **Streaming pipeline** (`pubsub_to_bigquery.py`): PubSub to BigQuery (+ optional Iceberg) — see [README_STREAM.md](README_STREAM.md).

## What This Demo Does

The demo runs 8 sequential pipelines:

### Standard BigQueryIO Operations
1. **Write Pipeline**: Creates sample employee data and writes it to a BigQuery table
2. **Read Pipeline**: Reads all data from the BigQuery table
3. **Filtered Read Pipeline**: Reads with SQL filters (active Engineering employees, age > 30)
4. **Copy to BigQuery Iceberg**: Copies data to BigQuery Iceberg table using standard BigQueryIO

### Managed I/O Operations
5. **Managed Copy Pipeline**: Copies data using Managed I/O (automatic schema handling)
6. **Managed Filtered Read**: Reads filtered data using Managed I/O with timestamp casting
7. **Copy to BigLake Iceberg**: Copies data to BigLake Iceberg table using Managed I/O
8. **Read from BigLake Iceberg**: Reads filtered data from BigLake Iceberg table using Managed I/O

## Prerequisites

1. **uv Package Manager**
   ```bash
   curl -LsSf https://astral.sh/uv/install.sh | sh
   ```

2. **GCP Project Setup**
   - Enable BigQuery API
   - Install Google Cloud SDK (`gcloud`, `bq`, `gsutil`)
   - Set up Application Default Credentials: `gcloud auth application-default login`

3. **Required Resources**
   - BigQuery dataset for storing the tables
   - GCS bucket for temporary files (configured in `beam_iceberg_config.py`)

4. **IcebergIO DATE fix demo only** (`beam_iceberg_date_demo.py`)
   - **Java 21** — required to build and run the cross-language transform. Java 26 breaks the Hadoop/Iceberg runtime.
   - **Maven** — build the JAR: `cd xlang-date-cast && mvn clean package -DskipTests`
   - **Docker Desktop** — must be running; Beam spawns a Java expansion service container at runtime.

## Quick Start

1. **Install Dependencies**
   ```bash
   uv sync
   ```

2. **Configure Settings**
   Update `beam_iceberg_config.py` with your GCP project details:
   - `GCP_PROJECT`: Your Google Cloud project ID
   - `BQ_DATASET`: BigQuery dataset name
   - `GCS_BUCKET`: GCS bucket for temporary files
   - `REGION`: GCP region for processing

3. **Run the Demo**
   ```bash
   uv run python beam_iceberg_demo.py
   ```

## Sample Data

The demo uses employee records with the following schema:
- `id` (int), `name` (str), `age` (int), `city` (str)
- `salary` (float), `is_active` (bool), `department` (str), `created_at` (timestamp)

## Key Features Demonstrated

### Standard BigQueryIO
- **Explicit Schema Definition**: Manual schema specification for table creation
- **Direct Table Operations**: Reading from and writing to specific tables
- **SQL Query Support**: Custom SQL queries for filtered reads
- **Disposition Control**: CREATE_IF_NEEDED and WRITE_TRUNCATE options

### Managed I/O
- **Automatic Schema Handling**: No need to define schemas manually
- **Simplified Configuration**: Streamlined config-based approach
- **Query-based Reading**: SQL queries with automatic type handling
- **Timestamp Workaround**: CAST operations for timestamp compatibility

## Tables Created

The demo creates four tables:
- **Standard Table** (`BQ_TABLE_NAME`): Original data written with BigQueryIO
- **Managed Table** (`BQ_MANAGEDIO_TABLE_NAME`): Copy created with Managed I/O
- **BigQuery Iceberg Table** (`BQ_ICEBERG_TABLE_NAME`): Copy created with BigQueryIO
- **BigLake Iceberg Table** (`BQ_ICEBERG_MANAGEDIO_TABLE_NAME`): Copy created with Managed I/O

### Catalog Configuration
Uses BigQuery Metastore Catalog with these settings:
- **Warehouse**: GCS bucket path for Iceberg data storage
- **Catalog Implementation**: `org.apache.iceberg.gcp.bigquery.BigQueryMetastoreCatalog`
- **Project**: GCP project for BigQuery operations
- **Location**: GCP region for processing

### Key Features
- **Automatic Schema Handling**: No manual schema definition required
- **Filter Support**: Native filter expressions for reading data
- **Simplified Configuration**: Config-based approach for table operations

## BigQuery Iceberg Table Limitations

The demo includes a special implementation for copying data to BigQuery Iceberg tables due to specific limitations:

### Limitations
- **No TRUNCATE Support**: Iceberg tables don't support TRUNCATE operations
- **Limited Write Dispositions**: Cannot use `CREATE_IF_NEEDED` or `WRITE_TRUNCATE` with BigQueryIO when writing to Iceberg tables
- **Manual Table Management**: Must use SQL DDL statements to create and manage Iceberg tables

### Solution Implemented
The `copy_table_iceberg()` function works around these limitations by:

1. **Manual Table Creation**: Uses `CREATE TABLE IF NOT EXISTS` with Iceberg-specific options:
   ```sql
   CREATE TABLE IF NOT EXISTS `table_name` (...)
   WITH CONNECTION DEFAULT
   OPTIONS (
       file_format = 'PARQUET',
       table_format = 'ICEBERG',
       storage_uri = 'gs://bucket/path'
   )
   ```

2. **Data Clearing**: Executes `DELETE FROM table WHERE TRUE` to clear existing data (equivalent to TRUNCATE)

3. **Safe Writing**: Uses `WRITE_APPEND` disposition since the table is freshly cleared

This approach ensures the Iceberg table behaves like a standard table with TRUNCATE functionality while respecting BigQuery Iceberg limitations.

## Known Issues

- **Managed I/O Timestamps**: The `created_at` field must be cast as STRING in Managed I/O queries to avoid TypeError when reading directly from tables
- **Iceberg Table Dependencies**: Requires `google-cloud-bigquery` client library for SQL execution

## Troubleshooting

- **Authentication**: Ensure `gcloud auth application-default login` is run
- **Permissions**: Need BigQuery Data Editor role
- **Dataset**: Verify BigQuery dataset exists in your project
- **GCS Bucket**: Ensure the GCS bucket exists and is accessible

## Files

- `beam_iceberg_demo.py`: Main demo script with 8 pipeline functions
- `beam_iceberg_date_demo.py`: IcebergIO DATE fix demo (cross-language Java transform)
- `beam_iceberg_config.py`: Configuration settings (update with your project details)
- `pyproject.toml`: Project metadata and dependencies (`uv`)
- `schemas/create_iceberg_tables.py`: Utility to create BigQuery Iceberg tables
- `schemas/generic_table.json`: BigQuery schema definition for the streaming pipeline
- `xlang-date-cast/`: Java Maven module containing `DateFieldCastTransform`

## Project Structure

```
.
├── beam_iceberg_demo.py        # Batch demo: 8 pipeline functions
├── beam_iceberg_date_demo.py   # IcebergIO DATE fix demo (Beam issue #25946)
├── beam_iceberg_config.py      # Shared configuration constants
├── pubsub_to_bigquery.py       # Streaming pipeline: PubSub -> BigQuery (+ Iceberg)
├── run_local.sh                # Run streaming pipeline locally (DirectRunner)
├── run_dataflow.sh             # Deploy streaming pipeline to Dataflow
├── schemas/
│   ├── create_iceberg_tables.py  # Utility to create BigQuery Iceberg tables
│   └── generic_table.json        # BigQuery schema for streaming pipeline
├── xlang-date-cast/
│   ├── pom.xml                   # Maven build (Java 21, Beam 2.70.0)
│   └── src/main/java/local/beam/
│       └── DateFieldCastTransform.java  # Cross-language DATE cast transform
├── pyproject.toml              # Project metadata and dependencies
├── uv.lock                     # Locked dependency versions
├── README.md                   # This file (batch demo)
└── README_STREAM.md            # Streaming pipeline documentation
```

## Resources

- [Apache Beam BigQuery I/O](https://beam.apache.org/documentation/io/built-in/google-bigquery/)
- [Apache Beam Managed I/O](https://beam.apache.org/documentation/io/managed/)
- [Apache Beam Documentation](https://beam.apache.org/documentation/)
- [Dataflow Managed I/O for Iceberg](https://cloud.google.com/dataflow/docs/guides/managed-io-iceberg)
- [Beam issue #25946](https://github.com/apache/beam/issues/25946) — IcebergIO DATE field bug (original investigation and fix source: `beam-iceberg-date`)
