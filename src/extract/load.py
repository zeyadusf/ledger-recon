import os
from pathlib import Path

import pyarrow as pa
import snowflake.connector

from src.extract.schema import TABLES

EXTRACT_ROOT = Path("data/extract")
STAGE = "RAW.EXTRACT_STAGE"
FILE_FORMAT = "RAW.PARQUET_FMT"


def sf_type(t: pa.DataType) -> str:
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
    raise ValueError(f"unsupported type: {t}")


def raw_name(qualified: str) -> str:
    return "RAW_" + qualified.split(".")[1].upper()


def create_raw_table(cur, qualified: str, schema: pa.Schema) -> None:
    cols = [
        f"{f.name} {sf_type(f.type)}{'' if f.nullable else ' NOT NULL'}"
        for f in schema
    ]
    cols.append("extract_date DATE NOT NULL")
    cur.execute(
        f"CREATE TABLE IF NOT EXISTS RAW.{raw_name(qualified)} ({', '.join(cols)})"
    )


def load_partition(cur, qualified: str, schema: pa.Schema, part_dir: Path) -> None:
    table = qualified.split(".")[1]
    extract_date = part_dir.name.split("=")[1]
    stage_path = f"@{STAGE}/{table}/{part_dir.name}/"
    local_file = (part_dir / "part-0001.parquet").resolve().as_posix()

    cur.execute(
        f"PUT file://{local_file} {stage_path} AUTO_COMPRESS=FALSE OVERWRITE=TRUE"
    )

    cols = ", ".join([f.name for f in schema] + ["extract_date"])
    selects = ", ".join(
        [f"$1:{f.name}::{sf_type(f.type)}" for f in schema]
        + [f"TO_DATE('{extract_date}')"]
    )
    cur.execute(f"""
        COPY INTO RAW.{raw_name(qualified)} ({cols})
        FROM (SELECT {selects} FROM {stage_path})
        FILE_FORMAT = (FORMAT_NAME = '{FILE_FORMAT}')
        ON_ERROR = 'ABORT_STATEMENT'
    """)


def main() -> None:
    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database="LEDGER_RECON",
        schema="RAW",
    )
    cur = conn.cursor()
    try:
        for qualified, schema in TABLES.items():
            create_raw_table(cur, qualified, schema)
            table_dir = EXTRACT_ROOT / qualified.split(".")[1]
            for part_dir in sorted(table_dir.glob("extract_date=*")):
                load_partition(cur, qualified, schema, part_dir)
                print(f"loaded {qualified} {part_dir.name}")
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()