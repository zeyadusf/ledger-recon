import argparse
import os
from datetime import date
from pathlib import Path

from dotenv import load_dotenv

import pyarrow as pa
import pyarrow.parquet as pq
import snowflake.connector

from src.extract.schema import TABLES

PROJECT_ROOT = Path(__file__).resolve().parents[2]
EXTRACT_ROOT = PROJECT_ROOT / "data" / "extract"

STAGE = "RAW.EXTRACT_STAGE"
FILE_FORMAT = "RAW.PARQUET_FMT"


def sf_type(t: pa.DataType) -> str:
    """Map PyArrow data types to Snowflake SQL types."""
    if pa.types.is_int64(t):
        return "NUMBER(38,0)"
    if pa.types.is_string(t):
        return "VARCHAR"
    if pa.types.is_timestamp(t):
        return "TIMESTAMP_NTZ"
    if pa.types.is_date32(t):
        return "DATE"
    if pa.types.is_decimal(t):
        return f"NUMBER({t.precision},{t.scale})"
    raise ValueError(f"Unsupported PyArrow type: {t}")


def raw_name(qualified: str) -> str:
    """Generate the RAW table name from the source table."""
    return "RAW_" + qualified.split(".")[1].upper()


def create_raw_table(cur, qualified: str, schema: pa.Schema) -> None:
    """Create the RAW table if it does not exist."""
    cols = [
        f"{field.name} {sf_type(field.type)}"
        f"{'' if field.nullable else ' NOT NULL'}"
        for field in schema
    ]
    cols.append("EXTRACT_DATE DATE NOT NULL")

    cur.execute(
        f"""
        CREATE TABLE IF NOT EXISTS RAW.{raw_name(qualified)}
        ({', '.join(cols)})
        """
    )


def parquet_select(field: pa.Field) -> str:
    """Build a Snowflake expression for a Parquet column."""
    column = f"$1:{field.name}"
    if pa.types.is_timestamp(field.type):
        # Parquet timestamps are returned as microseconds.
        return f"TO_TIMESTAMP_NTZ({column}::NUMBER, 6)"
    return f"{column}::{sf_type(field.type)}"


def delete_partition(cur, qualified: str, extract_date: str) -> int:
    """Remove existing rows for this extract_date so re-runs don't duplicate."""
    cur.execute(
        f"DELETE FROM RAW.{raw_name(qualified)} "
        f"WHERE EXTRACT_DATE = TO_DATE('{extract_date}')"
    )
    return cur.rowcount


def load_partition(cur, qualified: str, schema: pa.Schema, part_dir: Path) -> None:
    """Upload and load one Parquet partition into Snowflake."""
    table = qualified.split(".")[1]
    extract_date = part_dir.name.split("=")[1]
    stage_path = f"@{STAGE}/{table}/{part_dir.name}/"
    local_file = (part_dir / "part-0001.parquet").resolve().as_posix()

    cur.execute(
        f"""
        PUT file://{local_file}
        {stage_path}
        AUTO_COMPRESS=FALSE
        OVERWRITE=TRUE
        """
    )

    cols = ", ".join([field.name for field in schema] + ["EXTRACT_DATE"])
    selects = ", ".join(
        [parquet_select(field) for field in schema]
        + [f"TO_DATE('{extract_date}')"]
    )

    cur.execute(
        f"""
        COPY INTO RAW.{raw_name(qualified)} ({cols})
        FROM (
            SELECT {selects}
            FROM {stage_path}
        )
        FILE_FORMAT = (FORMAT_NAME = '{FILE_FORMAT}')
        ON_ERROR = 'ABORT_STATEMENT'
        """
    )


def count_partition(cur, qualified: str, extract_date: str) -> int:
    cur.execute(
        f"SELECT COUNT(*) FROM RAW.{raw_name(qualified)} "
        f"WHERE EXTRACT_DATE = TO_DATE('{extract_date}')"
    )
    return cur.fetchone()[0]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load Parquet partitions into Snowflake RAW.")
    parser.add_argument(
        "--extract-date",
        default=date.today().isoformat(),
        help="Partition to load (YYYY-MM-DD). Airflow passes {{ ds }}.",
    )
    args = parser.parse_args()
    date.fromisoformat(args.extract_date)
    return args


def main() -> None:
    load_dotenv(PROJECT_ROOT / ".env")
    args = parse_args()
    run_date = args.extract_date

    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database="LEDGER_RECON",
        schema="RAW",
    )
    conn.autocommit(False)
    cur = conn.cursor()

    try:
        for qualified, schema in TABLES.items():
            table = qualified.split(".")[1]
            part_dir = EXTRACT_ROOT / table / f"extract_date={run_date}"
            if not part_dir.exists():
                raise FileNotFoundError(f"Missing partition: {part_dir}")

            expected = pq.ParquetFile(part_dir / "part-0001.parquet").metadata.num_rows

            create_raw_table(cur, qualified, schema)
            existing = count_partition(cur, qualified, run_date)
            if existing == expected:
                print(f"Skipped {qualified} extract_date={run_date}: already loaded ({existing} rows)")
                continue

            delete_partition(cur, qualified, run_date)
            load_partition(cur, qualified, schema, part_dir)

            loaded = count_partition(cur, qualified, run_date)
            if loaded != expected:
                raise RuntimeError(
                    f"{qualified}: expected {expected} rows, loaded {loaded}"
                )
            conn.commit()  # commit per table so reruns don't roll back completed tables
            print(f"Loaded {qualified} extract_date={run_date}: {loaded} rows")
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()
