# Apache Beam BigQuery and Managed I/O Demo

A demonstration of Apache Beam with standard BigQueryIO and Managed I/O for BigQuery operations.

This repository contains three pipelines:

- **Batch demo** (`beam_iceberg_demo.py`): 8 sequential pipelines covering BigQueryIO and Managed I/O — described below.
- **IcebergIO DATE fix demo** (`beam_iceberg_date_demo.py`): End-to-end fix for [Beam issue #25946](https://github.com/apache/beam/issues/25946) — DATE fields written correctly to Iceberg via a cross-language Java transform. Full investigation in [beam-iceberg-date](https://github.com/johanesalxd/beam-iceberg-date).
- **Streaming pipeline** (`pubsub_to_bigquery.py`): PubSub to BigQuery (+ optional Iceberg) — see [README_STREAM.md](README_STREAM.md).

---

## IcebergIO DATE Fix Demo

### The Problem

Apache Beam issue [#25946](https://github.com/apache/beam/issues/25946): the Python SDK cannot express `beam:logical_type:date:v1` in a way that survives the cross-language boundary to Java IcebergIO. Without the fix, every Python-side date representation — `datetime.date`, ISO string, epoch-day `int`, or custom logical type — produces wrong Iceberg column types (`timestamptz`, `string`, `long`) or fails at runtime with `Instant cannot be cast to LocalDate`.

The full investigation, matrix of all approaches tested, and local proof are in [beam-iceberg-date](https://github.com/johanesalxd/beam-iceberg-date).

### The Fix

Insert a small Java cross-language PTransform (`DateFieldCastTransform`) before the Iceberg write. Python sends date values as ISO-8601 strings; the Java transform converts them to `SqlTypes.DATE` (`java.time.LocalDate`) so IcebergIO writes correct Iceberg `DATE` columns.

```
beam.Create(rows)                     # date fields as ISO-8601 strings
  -> DateFieldCastTransform (Java)    # converts to SqlTypes.DATE
  -> managed.Write(ICEBERG)           # writes correct DATE columns
```

### Managed I/O and IcebergIO

This demo uses `managed.Write(managed.ICEBERG)` (Managed I/O) as the Python-facing API. Under the hood, Managed I/O delegates to [IcebergIO](https://beam.apache.org/releases/javadoc/current/org/apache/beam/sdk/io/iceberg/package-summary.html) on the Java side via a `SchemaTransform` bridge:

```
managed.Write(managed.ICEBERG)               # Python Managed I/O API
  -> IcebergWriteSchemaTransformProvider     # SchemaTransform bridge (Java)
    -> IcebergIO.writeRows()                 # actual Iceberg write (Java)
```

The DATE bug ([#25946](https://github.com/apache/beam/issues/25946)) is in IcebergIO's handling of Beam logical types across the cross-language boundary. Since Managed I/O wraps IcebergIO, **both APIs are affected by the same bug and both benefit from the `DateFieldCastTransform` fix**.

The `DateFieldCastTransform` itself has no IcebergIO or Managed I/O dependency — it only depends on `beam-sdks-java-core` (see `xlang-date-cast/pom.xml`) and operates purely at the Beam schema level, converting string fields to `SqlTypes.DATE` before the data reaches the write step.

References:
- [`IcebergWriteSchemaTransformProvider` Javadoc](https://beam.apache.org/releases/javadoc/current/org/apache/beam/sdk/io/iceberg/IcebergWriteSchemaTransformProvider.html): "SchemaTransform implementation for `IcebergIO.writeRows()`"
- [Dataflow: Write to Apache Iceberg](https://cloud.google.com/dataflow/docs/guides/write-to-iceberg): lists both `beam-sdks-java-managed` and `beam-sdks-java-io-iceberg` as required dependencies

### Sample Data

The pipeline inputs employee records with date fields as **plain Python strings** (ISO-8601 format). The `DateFieldCastTransform` converts only the date fields to `SqlTypes.DATE` on the Java side before the Iceberg write — all other fields pass through unchanged.

| Field | Python type (input) | Example value | Iceberg / BigQuery type (output) |
|-------|--------------------|--------------|---------------------------------|
| `id` | `int` | `1` | INT64 |
| `name` | `str` | `"Alice Johnson"` | STRING |
| `department` | `str` | `"Engineering"` | STRING |
| `hire_date` | **`str`** | **`"2024-01-15"`** | **DATE** |
| `birth_date` | **`str`** | **`"1994-06-20"`** | **DATE** |
| `salary` | `float` | `75000.50` | FLOAT64 |

6 employee records are written in total (see `SAMPLE_DATA_WITH_DATES` in `beam_iceberg_config.py`).

### How the Table Is Created

No manual DDL is needed. `managed.Write(managed.ICEBERG)` auto-creates the table on first write via the `BigQueryMetastoreCatalog`:

- The catalog config specifies `org.apache.iceberg.gcp.bigquery.BigQueryMetastoreCatalog` with a GCS warehouse path (`gs://<bucket>/iceberg_on_bq/`)
- On first write, the Iceberg library creates the table in BigQuery and writes Iceberg metadata and Parquet data files to GCS
- The table schema is inferred from the incoming Beam rows — because `DateFieldCastTransform` has already converted `hire_date` and `birth_date` to `SqlTypes.DATE`, the auto-created table gets correct `DATE` columns

### Prerequisites

- **Java 21** — required to build and run the cross-language transform. Java 26 breaks the Hadoop/Iceberg runtime (`getSubject is not supported`).
- **Maven** — to build the JAR.
- **Docker Desktop** — must be running; Beam spawns a `apache/beam_java21_sdk:2.70.0` container for the cross-language expansion service.
- **GCP project** — with BigQuery and GCS APIs enabled.
- **Application Default Credentials** — run `gcloud auth application-default login`.

### Quick Start

```bash
# 1. Install Python dependencies
uv sync

# 2. Build the cross-language JAR (Java 21 required)
cd xlang-date-cast && mvn clean package -DskipTests && cd ..

# 3. Update beam_iceberg_config.py with your GCP project details:
#    GCP_PROJECT = "your-project-id"
#    BQ_DATASET  = "your-dataset-name"
#    GCS_BUCKET  = "gs://your-bucket-name"   # include the gs:// prefix
#    REGION      = "us-central1"

# 4. Run the demo
#    IMPORTANT: set GOOGLE_APPLICATION_CREDENTIALS so the Java SDK Docker
#    container can authenticate to GCS (DirectRunner cross-language limitation)
export GOOGLE_APPLICATION_CREDENTIALS=~/.config/gcloud/application_default_credentials.json
uv run python beam_iceberg_date_demo.py

# 5. Verify in BigQuery — see "Verifying the Results" below for full bq CLI commands
```

### Expected Results

After a successful run, `employee_date_demo_iceberg` in BigQuery has this schema:

| Column | Type |
|--------|------|
| `id` | INT64 |
| `name` | STRING |
| `department` | STRING |
| `hire_date` | **DATE** |
| `birth_date` | **DATE** |
| `salary` | FLOAT64 |

`hire_date` and `birth_date` as `DATE` (not `STRING`, `TIMESTAMP`, or `INT64`) confirms the fix works end-to-end.

### Verifying the Results

After a successful run, use the `bq` CLI to verify:

```bash
# Check column types — hire_date and birth_date must be DATE, not STRING/TIMESTAMP/INT64
bq query --nouse_legacy_sql \
  'SELECT column_name, data_type
   FROM `YOUR_PROJECT.YOUR_DATASET.INFORMATION_SCHEMA.COLUMNS`
   WHERE table_name = "employee_date_demo_iceberg"
   ORDER BY ordinal_position'

# Show the full table schema
bq show --schema --format=prettyjson YOUR_PROJECT:YOUR_DATASET.employee_date_demo_iceberg

# Preview the written rows
bq head -n 6 YOUR_PROJECT:YOUR_DATASET.employee_date_demo_iceberg
```

### Why GOOGLE_APPLICATION_CREDENTIALS Must Be Set

The portable DirectRunner spawns the Java SDK worker inside a Docker container. The container cannot reach the GCE metadata server (`169.254.169.254`) on a local machine, so the Hadoop GCS connector (`GoogleHadoopFileSystemBase`) cannot obtain credentials via the default metadata service path. Setting `GOOGLE_APPLICATION_CREDENTIALS` to the ADC JSON file path allows Docker Desktop to mount it into the container, giving the GCS connector a credential file to use directly.

> Note: this is a [documented limitation](https://beam.apache.org/documentation/sdks/java-multi-language-pipelines/) of the portable DirectRunner — it "is currently unable to correctly forward local credentials for accessing GCS." Explicitly setting the env var is the workaround.

---

## Batch Demo

### What This Demo Does

The demo runs 8 sequential pipelines:

#### Standard BigQueryIO Operations
1. **Write Pipeline**: Creates sample employee data and writes it to a BigQuery table
2. **Read Pipeline**: Reads all data from the BigQuery table
3. **Filtered Read Pipeline**: Reads with SQL filters (active Engineering employees, age > 30)
4. **Copy to BigQuery Iceberg**: Copies data to BigQuery Iceberg table using standard BigQueryIO

#### Managed I/O Operations
5. **Managed Copy Pipeline**: Copies data using Managed I/O (automatic schema handling)
6. **Managed Filtered Read**: Reads filtered data using Managed I/O with timestamp casting
7. **Copy to BigLake Iceberg**: Copies data to BigLake Iceberg table using Managed I/O
8. **Read from BigLake Iceberg**: Reads filtered data from BigLake Iceberg table using Managed I/O

### Prerequisites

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

### Quick Start

1. **Install Dependencies**
   ```bash
   uv sync
   ```

2. **Configure Settings**
   Update `beam_iceberg_config.py` with your GCP project details:
   - `GCP_PROJECT`: Your Google Cloud project ID
   - `BQ_DATASET`: BigQuery dataset name
   - `GCS_BUCKET`: GCS bucket for temporary files — include the `gs://` prefix (e.g. `"gs://your-bucket-name"`)
   - `REGION`: GCP region for processing

3. **Run the Demo**
   ```bash
   uv run python beam_iceberg_demo.py
   ```

### Sample Data

The demo uses employee records with the following schema:
- `id` (int), `name` (str), `age` (int), `city` (str)
- `salary` (float), `is_active` (bool), `department` (str), `created_at` (timestamp)

### Key Features Demonstrated

#### Standard BigQueryIO
- **Explicit Schema Definition**: Manual schema specification for table creation
- **Direct Table Operations**: Reading from and writing to specific tables
- **SQL Query Support**: Custom SQL queries for filtered reads
- **Disposition Control**: CREATE_IF_NEEDED and WRITE_TRUNCATE options

#### Managed I/O
- **Automatic Schema Handling**: No need to define schemas manually
- **Simplified Configuration**: Streamlined config-based approach
- **Query-based Reading**: SQL queries with automatic type handling
- **Timestamp Workaround**: CAST operations for timestamp compatibility

### Tables Created

The batch demo creates four tables, plus the DATE fix demo creates one more:

| Table constant | Description |
|----------------|-------------|
| `BQ_TABLE_NAME` | Original data written with BigQueryIO |
| `BQ_MANAGEDIO_TABLE_NAME` | Copy created with Managed I/O |
| `BQ_ICEBERG_TABLE_NAME` | Copy created with BigQueryIO (Iceberg format) |
| `BQ_ICEBERG_MANAGEDIO_TABLE_NAME` | Copy created with Managed I/O (Iceberg format) |
| `BQ_ICEBERG_DATE_TABLE_NAME` | DATE fix demo — `hire_date`/`birth_date` as proper `DATE` columns |

### Catalog Configuration

Uses BigQuery Metastore Catalog with these settings:
- **Warehouse**: GCS bucket path for Iceberg data storage
- **Catalog Implementation**: `org.apache.iceberg.gcp.bigquery.BigQueryMetastoreCatalog`
- **Project**: GCP project for BigQuery operations
- **Location**: GCP region for processing

### BigQuery Iceberg Table Limitations

The demo includes a special implementation for copying data to BigQuery Iceberg tables due to specific limitations:

#### Limitations
- **No TRUNCATE Support**: Iceberg tables don't support TRUNCATE operations
- **Limited Write Dispositions**: Cannot use `CREATE_IF_NEEDED` or `WRITE_TRUNCATE` with BigQueryIO when writing to Iceberg tables
- **Manual Table Management**: Must use SQL DDL statements to create and manage Iceberg tables

#### Solution Implemented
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

### Known Issues

- **Managed I/O Timestamps**: The `created_at` field must be cast as STRING in Managed I/O queries to avoid TypeError when reading directly from tables
- **Iceberg Table Dependencies**: Requires `google-cloud-bigquery` client library for SQL execution

### Troubleshooting

- **Authentication**: Ensure `gcloud auth application-default login` is run
- **Permissions**: Need BigQuery Data Editor role
- **Dataset**: Verify BigQuery dataset exists in your project
- **GCS Bucket**: Ensure the GCS bucket exists and is accessible with the `gs://` prefix in `GCS_BUCKET`

---

## Files

- `beam_iceberg_demo.py`: Batch demo with 8 pipeline functions
- `beam_iceberg_date_demo.py`: IcebergIO DATE fix demo (cross-language Java transform)
- `beam_iceberg_config.py`: Shared configuration constants (update with your project details)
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
├── README.md                   # This file
└── README_STREAM.md            # Streaming pipeline documentation
```

## Resources

- [Apache Beam BigQuery I/O](https://beam.apache.org/documentation/io/built-in/google-bigquery/)
- [Apache Beam Managed I/O](https://beam.apache.org/documentation/io/managed/)
- [Apache Beam Documentation](https://beam.apache.org/documentation/)
- [Dataflow Managed I/O for Iceberg](https://cloud.google.com/dataflow/docs/guides/managed-io-iceberg)
- [Beam issue #25946](https://github.com/apache/beam/issues/25946) — IcebergIO DATE field type bug
- [beam-iceberg-date](https://github.com/johanesalxd/beam-iceberg-date) — Full investigation, approach matrix, and local proof of the DATE fix
