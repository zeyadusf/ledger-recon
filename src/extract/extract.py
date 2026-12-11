import os
from datetime import date
from pathlib import Path
from dotenv import load_dotenv
load_dotenv()

import psycopg
from psycopg import sql
import pyarrow as pa
import pyarrow.parquet as pq

from src.extract.schema import TABLES

OUT_ROOT = Path("data/extract")
BATCH_SIZE = 50_000


def extract_table(conn: psycopg.Connection, qualified: str, schema: pa.Schema, run_date: str) -> int:
    source_schema, table = qualified.split(".")
    out_dir = OUT_ROOT / table / f"extract_date={run_date}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = out_dir / "part-0001.parquet"

    query = sql.SQL("SELECT {cols} FROM {src}").format(
        cols=sql.SQL(", ").join(map(sql.Identifier, schema.names)),
        src=sql.Identifier(source_schema, table),
    )

    rows_written = 0
    with conn.cursor() as cur, pq.ParquetWriter(out_file, schema) as writer:
        cur.execute(query)
        while batch := cur.fetchmany(BATCH_SIZE):
            columns = list(zip(*batch))
            arrays = [pa.array(col, type=field.type) for col, field in zip(columns, schema)]
            writer.write_table(pa.Table.from_arrays(arrays, schema=schema))
            rows_written += len(batch)

    return rows_written


def main() -> None:
    run_date = date.today().isoformat()

    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        conn.read_only = True

        for qualified, schema in TABLES.items():
            n = extract_table(conn, qualified, schema, run_date)
            print(f"{qualified}: {n} rows")


if __name__ == "__main__":
    main()