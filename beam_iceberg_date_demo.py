"""
Apache Beam IcebergIO DATE Fix Demo
====================================

Demonstrates the fix for Apache Beam issue #25946: the Python SDK cannot
natively express the beam:logical_type:date:v1 logical type in a way that
survives cross-language serialization to Java IcebergIO.

Without the fix, every Python-side date representation (datetime.date, ISO
string, epoch-day int, or custom logical type) produces wrong Iceberg column
types (e.g., timestamptz, string, long) or fails at runtime with a cast error
like "Instant cannot be cast to LocalDate".

Fix: a small Java cross-language PTransform (DateFieldCastTransform) inserted
before the Iceberg write. Python sends date values as ISO-8601 strings; the
Java transform converts them to SqlTypes.DATE (java.time.LocalDate) so that
IcebergIO writes the correct Iceberg DATE columns.

Pipelines:
1. WriteEmployeesWithDates  -- Writes employee records (with DATE fields) to
                               an Iceberg table via Managed I/O.
2. ReadEmployeesWithDates   -- Reads back from the same Iceberg table and
                               prints the records to confirm DATE columns.

Requirements:
- Java 21 and Maven installed
- Docker Desktop running (Beam cross-language expansion service)
- JAR built: cd xlang-date-cast && mvn clean package -DskipTests
- GCP project with BigQuery enabled
- Application Default Credentials configured
"""

import logging
from pathlib import Path
from typing import NamedTuple

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.transforms import managed
from apache_beam.transforms.external import JavaExternalTransform
from apache_beam.typehints.schemas import LogicalType, NoArgumentLogicalType

from beam_iceberg_config import BQ_ICEBERG_DATE_TABLE_NAME
from beam_iceberg_config import GCP_PROJECT
from beam_iceberg_config import GCS_BUCKET
from beam_iceberg_config import REGION
from beam_iceberg_config import SAMPLE_DATA_WITH_DATES

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Path to the pre-built cross-language JAR.
# Build with: cd xlang-date-cast && mvn clean package -DskipTests
JAR = (
    Path(__file__).resolve().parent
    / "xlang-date-cast"
    / "target"
    / "xlang-date-cast-1.0-SNAPSHOT.jar"
)

# Catalog config: BigQuery Metastore Catalog, same as beam_iceberg_demo.py pipelines 7-8.
_CATALOG_CONFIG = {
    "catalog-impl": "org.apache.iceberg.gcp.bigquery.BigQueryMetastoreCatalog",
    "warehouse": f"{GCS_BUCKET}/iceberg_on_bq",
    "gcp_project": GCP_PROJECT,
    "location": REGION,
}


@LogicalType.register_logical_type
class PortableDatePreview(NoArgumentLogicalType):
    """Register beam:logical_type:date:v1 on the Python side.

    Required so the Python SDK can deserialize the Beam schema returned by
    the Java DateFieldCastTransform across the cross-language boundary.
    Without this, Python raises an unknown logical type error when it receives
    the DATE-typed schema from Java.
    """

    def __init__(self, argument=""):
        pass

    @classmethod
    def urn(cls):
        return "beam:logical_type:date:v1"

    @classmethod
    def language_type(cls):
        import datetime

        return datetime.date

    @classmethod
    def representation_type(cls):
        return int

    @classmethod
    def argument_type(cls):
        return str

    def argument(self):
        return ""

    def to_representation_type(self, value):
        import datetime

        return (value - datetime.date(1970, 1, 1)).days

    def to_language_type(self, value):
        import datetime

        return datetime.date(1970, 1, 1) + datetime.timedelta(days=int(value))


class EmployeeRow(NamedTuple):
    """Schema for the employee DATE demo.

    Date fields are passed as ISO-8601 strings from Python. The Java
    DateFieldCastTransform converts hire_date and birth_date to proper
    Iceberg DATE columns before the Iceberg write.
    """

    id: int
    name: str
    department: str
    hire_date: str
    birth_date: str
    salary: float


beam.coders.registry.register_coder(EmployeeRow, beam.coders.RowCoder)


def _pipeline_options() -> PipelineOptions:
    """Return shared pipeline options for DirectRunner."""
    return PipelineOptions(
        [
            f"--project={GCP_PROJECT}",
            f"--region={REGION}",
            "--runner=DirectRunner",
            f"--temp_location={GCS_BUCKET}/temp",
        ]
    )


def write_employees_with_dates() -> None:
    """Write employee records with DATE fields to an Iceberg table.

    Pipeline flow:
        beam.Create(rows)
          -> JavaExternalTransform (DateFieldCastTransform)
               Converts hire_date and birth_date from ISO strings to
               Beam SqlTypes.DATE (java.time.LocalDate on the Java side).
          -> managed.Write(managed.ICEBERG)
               Writes the rows to the Iceberg table. With correctly typed
               DATE fields, IcebergIO produces Iceberg DATE columns instead
               of incorrectly inferred types (timestamptz, string, long).
    """
    logger.info("Starting WriteEmployeesWithDates pipeline...")

    if not JAR.exists():
        raise FileNotFoundError(
            "Cross-language JAR not found at %s. "
            "Build it with: cd xlang-date-cast && mvn clean package -DskipTests" % JAR
        )

    rows = [EmployeeRow(**r) for r in SAMPLE_DATA_WITH_DATES]

    with beam.Pipeline(options=_pipeline_options()) as pipeline:
        logger.info(
            "Writing %d employee records to Iceberg table %s",
            len(rows),
            BQ_ICEBERG_DATE_TABLE_NAME,
        )
        (
            pipeline
            | "CreateEmployeeRows" >> beam.Create(rows).with_output_types(EmployeeRow)
            | "CastDateFields"
            >> JavaExternalTransform(
                "local.beam.DateFieldCastTransform",
                classpath=[str(JAR)],
            )("hire_date,birth_date")
            | "WriteToIceberg"
            >> managed.Write(
                managed.ICEBERG,
                config={
                    "table": BQ_ICEBERG_DATE_TABLE_NAME,
                    "catalog_name": "iceberg_on_bq",
                    "catalog_properties": _CATALOG_CONFIG,
                },
            )
        )

    logger.info("WriteEmployeesWithDates pipeline completed successfully.")


def read_employees_with_dates() -> None:
    """Read employee records back from the Iceberg table and log them.

    Verifies that the DATE columns were written correctly by reading them back.
    The managed.Read transform returns the Beam logical type representation for
    DATE fields (epoch days as int, decoded via PortableDatePreview).
    """
    logger.info("Starting ReadEmployeesWithDates pipeline...")

    with beam.Pipeline(options=_pipeline_options()) as pipeline:
        logger.info("Reading from Iceberg table %s", BQ_ICEBERG_DATE_TABLE_NAME)
        (
            pipeline
            | "ReadFromIceberg"
            >> managed.Read(
                managed.ICEBERG,
                config={
                    "table": BQ_ICEBERG_DATE_TABLE_NAME,
                    "catalog_name": "iceberg_on_bq",
                    "catalog_properties": _CATALOG_CONFIG,
                },
            )
            | "LogRecords"
            >> beam.Map(lambda record: logger.info("Employee record: %s", record))
        )

    logger.info("ReadEmployeesWithDates pipeline completed successfully.")


def run_demo() -> None:
    """Run the IcebergIO DATE fix demo: write then read employee records."""
    try:
        logger.info("=" * 60)
        logger.info("APACHE BEAM ICEBERGIO DATE FIX DEMO")
        logger.info("=" * 60)
        logger.info("Bug: apache/beam#25946 -- Python SDK DATE type not")
        logger.info("     preserved across cross-language boundary to IcebergIO.")
        logger.info("Fix: Java DateFieldCastTransform inserted before the write.")
        logger.info("=" * 60)

        logger.info("\n1. Writing employee records with DATE fields to Iceberg...")
        write_employees_with_dates()

        logger.info("\n2. Reading employee records back from Iceberg...")
        read_employees_with_dates()

        logger.info("\n%s", "=" * 60)
        logger.info("DEMO COMPLETED SUCCESSFULLY.")
        logger.info("hire_date and birth_date are stored as Iceberg DATE columns.")
        logger.info("%s", "=" * 60)

    except Exception as e:
        logger.error("Demo failed with error: %s", e)
        raise


if __name__ == "__main__":
    run_demo()
