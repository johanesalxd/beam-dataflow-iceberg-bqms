# AGENTS.md

## Project Overview

Apache Beam pipelines demonstrating BigQueryIO and Managed I/O writes to standard BigQuery tables and BigQuery-managed Apache Iceberg tables. Runs on DirectRunner (local) or Google Cloud Dataflow.

- `beam_iceberg_demo.py` -- Batch demo with 8 sequential pipelines (read/write BigQuery + Iceberg)
- `beam_iceberg_date_demo.py` -- IcebergIO DATE fix demo (cross-language fix for Beam issue #25946)
- `pubsub_to_bigquery.py` -- Streaming pipeline: PubSub -> BigQuery (+ optional Iceberg)
- `beam_iceberg_config.py` -- Shared configuration constants
- `schemas/` -- Iceberg table creation utility and JSON schema definitions
- `xlang-date-cast/` -- Java Maven module: cross-language DateFieldCastTransform

## Build and Run

**Package manager:** `uv` exclusively. No pip, poetry, or requirements.txt.

```bash
# Install / sync dependencies
uv sync

# Run batch demo
uv run python beam_iceberg_demo.py

# Run IcebergIO DATE fix demo (requires Java 21, Maven, and Docker Desktop)
cd xlang-date-cast && mvn clean package -DskipTests && cd ..
uv run python beam_iceberg_date_demo.py

# Run streaming pipeline locally (DirectRunner)
uv run python pubsub_to_bigquery.py \
    --runner=DirectRunner \
    --project=<PROJECT_ID> \
    --output_table=<PROJECT:DATASET.TABLE> \
    --pubsub_subscription=<SUBSCRIPTION>

# Deploy to Dataflow
uv run python pubsub_to_bigquery.py \
    --runner=DataflowRunner \
    --project=<PROJECT_ID> \
    --region=<REGION> \
    --temp_location=gs://<BUCKET>/temp \
    --staging_location=gs://<BUCKET>/staging \
    --output_table=<PROJECT:DATASET.TABLE> \
    --pubsub_subscription=<SUBSCRIPTION>

# Create Iceberg tables
uv run python schemas/create_iceberg_tables.py \
    --project_id=<PROJECT_ID> \
    --dataset_id=<DATASET> \
    --table_id=<TABLE> \
    --storage_uri=gs://<BUCKET>/<PATH>
```

Orchestration scripts: `run_local.sh` (DirectRunner), `run_dataflow.sh` (DataflowRunner). Edit the configuration variables at the top before running.

## Dependencies

Managed in `pyproject.toml`. Lock file: `uv.lock`.

```bash
uv add <package>       # Add dependency
uv remove <package>    # Remove dependency
uv lock                # Update lock file
uv sync                # Install from lock file
```

Core dependencies: `apache-beam[gcp]>=2.70.0`, `google-cloud-pubsub`, `google-cloud-bigquery`.

## Testing

No tests exist yet. When adding tests, follow these conventions:

```bash
# Run all tests
uv run pytest

# Run a single test file
uv run pytest tests/test_transforms.py

# Run a single test function
uv run pytest tests/test_transforms.py::test_parse_message_valid_json

# Run with verbose output
uv run pytest -v
```

- Place tests in a `tests/` directory with `test_` prefix on files and functions.
- Use `pytest` (not unittest). Add as a dev dependency: `uv add --dev pytest`.
- Name tests `test_<function>_<scenario>`. Use bare `assert` statements.
- Prefer in-memory test data over mocks. Mock only external GCP services.
- Test Beam `DoFn` transforms using `apache_beam.testing.util.assert_that` with `TestPipeline`.

## Linting and Formatting

No linting is currently configured. When adding, use `ruff`:

```bash
uv add --dev ruff
uv run ruff check .          # Lint
uv run ruff check --fix .    # Lint with auto-fix
uv run ruff format .         # Format
```

## Code Style

### Formatting

- 4 spaces for indentation (no tabs).
- Target line length: 88 characters (ruff default).
- Single quotes for strings. Double quotes only to avoid escaping.
- Trailing commas in multi-line structures.

### Imports

Three groups separated by blank lines: stdlib, third-party, local. Alphabetically sorted within each group.

```python
import argparse
import json
import logging

import apache_beam as beam
from apache_beam.io.gcp import bigquery
from apache_beam.options.pipeline_options import PipelineOptions
from google.cloud import bigquery as bq_client

from beam_iceberg_config import BQ_DATASET, GCP_PROJECT
```

### Naming Conventions

| Element | Convention | Example |
|---------|-----------|---------|
| Functions, variables | `snake_case` | `run_pipeline()`, `event_time` |
| Classes, DoFns | `PascalCase` | `ParsePubSubMessage` |
| Constants | `UPPER_SNAKE_CASE` | `GCP_PROJECT`, `BQ_TABLE_NAME` |
| Beam transform labels | `PascalCase` strings | `'ParseMessages'`, `'WriteToBigQuery'` |
| Files | `snake_case` | `pubsub_to_bigquery.py` |

### Type Annotations

Use Python 3.10+ syntax. Do not import from `typing` except `Any`.

```python
def process_record(record: dict[str, str], threshold: float = 0.5) -> list[dict] | None:
```

### Docstrings

Google-style. Required for all public functions, classes, and modules.

```python
def create_iceberg_table(project_id: str, dataset_id: str, table_id: str) -> None:
    """Creates a BigQuery-managed Iceberg table if it does not exist.

    Args:
        project_id: GCP project ID.
        dataset_id: BigQuery dataset ID.
        table_id: Table name for the Iceberg table.

    Raises:
        google.api_core.exceptions.GoogleAPIError: If table creation fails.
    """
```

### Logging

Use a module-level logger with `%s` lazy formatting. Never use f-strings in log calls.

```python
import logging

logger = logging.getLogger(__name__)

logger.info("Processing %d records for table %s", count, table_name)
logger.error("Failed to create table %s: %s", table_name, err, exc_info=True)
```

### Error Handling

- Use specific exception types. Catch `Exception` only as a last resort.
- Fatal errors: log and re-raise. Streaming parse errors: log and skip.
- Never use bare `except:`. Always include the exception variable.

```python
# Fatal error pattern
try:
    query_job.result()
except Exception as e:
    logger.error("Query failed: %s", e)
    raise

# Streaming skip-malformed pattern
try:
    message = json.loads(element.decode('utf-8'))
    yield transform(message)
except (json.JSONDecodeError, UnicodeDecodeError) as e:
    logger.error("Skipping malformed message: %s", e)
```

## Apache Beam Patterns

- Entry points use `if __name__ == '__main__':` guard calling a `run_*()` function.
- Use `argparse` with `parse_known_args()` to split custom args from Beam pipeline args.
- Pass pipeline options via `PipelineOptions(pipeline_args)` and set runner-specific options
  with `view_as()`.
- Use `beam.DoFn` subclasses with a `process()` method for transforms; use `yield` to emit.
- Label transforms with descriptive `PascalCase` strings:
  `input | 'ParseMessages' >> beam.ParDo(...)`.

## Configuration

- `beam_iceberg_config.py` holds shared constants (project ID, dataset, table names, sample data).
- `pubsub_to_bigquery.py` uses `argparse` for CLI-driven configuration.
- Shell scripts (`run_local.sh`, `run_dataflow.sh`) define environment-specific variables.
- Schemas live in `schemas/` as JSON files or inline SQL DDL.

## GCP Prerequisites

- Google Cloud project with BigQuery, PubSub, Dataflow, and Cloud Storage APIs enabled.
- Application Default Credentials configured: `gcloud auth application-default login`.
- `gcloud`, `bq`, and `gsutil` CLI tools installed.

## IcebergIO DATE Fix Prerequisites (`beam_iceberg_date_demo.py` only)

The DATE fix demo uses a cross-language Java transform and requires additional tooling:

- **Java 21** -- Required to build and run the cross-language transform. Java 26 breaks the Hadoop/Iceberg runtime (`getSubject is not supported`).
- **Maven** -- Build the JAR: `cd xlang-date-cast && mvn clean package -DskipTests`
- **Docker Desktop** -- Must be running. Beam spawns a Java expansion service container to execute `JavaExternalTransform` and `managed.Write(managed.ICEBERG, ...)`.

The built JAR is expected at `xlang-date-cast/target/xlang-date-cast-1.0-SNAPSHOT.jar`. The demo raises `FileNotFoundError` with build instructions if the JAR is missing.

### Cross-language DATE fix: how it works

The Beam Python SDK cannot express `beam:logical_type:date:v1` in a way that survives the Python-to-Java cross-language boundary (Beam issue [#25946](https://github.com/apache/beam/issues/25946)). Without the fix, date values produce wrong Iceberg column types (`timestamptz`, `string`, `long`) or fail at runtime with `Instant cannot be cast to LocalDate`.

Fix: pass date fields as ISO-8601 strings from Python, then insert `JavaExternalTransform("local.beam.DateFieldCastTransform")` before the Iceberg write. The Java transform converts selected fields to `SqlTypes.DATE` (`java.time.LocalDate`) so IcebergIO writes correct Iceberg `DATE` columns.

The `PortableDatePreview` logical type must be registered on the Python side (done at module level in `beam_iceberg_date_demo.py`) so Python can deserialize the DATE-typed schema returned by the Java transform.

## Security

- Never hardcode credentials or API keys. Use ADC or environment variables.
- `.gitignore` excludes `.venv/`, `__pycache__/`, and `mise*` files.
- Add `.env`, `*.key`, `*.pem`, and `credentials.json` to `.gitignore` if used.
