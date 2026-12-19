"""
/src/load_raw_data_csv2db.py

Loads the generated CSV files into the Postgres ledger, in dependency order.

- Idempotent: all target tables are truncated first, in one statement.
- Atomic: the whole load runs in one transaction. Any error rolls everything back.
- Verified: after each COPY, the row count in Postgres must equal the row count in the CSV.
"""
import os
import sys
import time
from pathlib import Path

import psycopg

PROJECT_ROOT = Path(__file__).resolve().parents[1]
ENV_FILE = PROJECT_ROOT / ".env"
RAW_DIR = Path(os.getenv("RAW_DIR", str(PROJECT_ROOT / "generated_data" / "data" / "raw")))
CHUNK = 1 << 20  # 1 MB

# (csv name, target table) in dependency order
LOAD_ORDER = [
    ("customer", "ledger.customer"),
    ("customer_history", "ledger.customer_history"),
    ("account", "ledger.account"),
    ("merchant", "ledger.merchant"),
    ("transaction", "ledger.transaction"),
    ("refund", "ledger.refund"),
    ("chargeback", "ledger.chargeback"),
    ("settlement", "provider.settlement"),
    ("book_balance", "ledger.book_balance"),
]


def read_env_file(path):
    values = {}
    if not path.exists():
        return values
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip()
    return values


def build_dsn():
    env = read_env_file(ENV_FILE)

    def get(key, default):
        return os.getenv(key) or env.get(key) or default

    return "host={} port={} dbname={} user={} password={}".format(
        get("POSTGRES_HOST", "localhost"),
        get("POSTGRES_PORT", "5432"),
        get("POSTGRES_DB", "ledger"),
        get("POSTGRES_USER", "ledger"),
        get("POSTGRES_PASSWORD", ""),
    )


def count_csv_rows(path):
    with open(path, "rb") as f:
        return sum(1 for _ in f) - 1  # minus header


def copy_file(cur, path, table):
    sql = "COPY {} FROM STDIN WITH (FORMAT csv, HEADER true, NULL '')".format(table)
    with cur.copy(sql) as copy:
        with open(path, "rb") as f:
            while True:
                chunk = f.read(CHUNK)
                if not chunk:
                    break
                copy.write(chunk)


def main():
    missing = [
        str(RAW_DIR / (src + ".csv"))
        for src, _ in LOAD_ORDER
        if not (RAW_DIR / (src + ".csv")).exists()
    ]
    if missing:
        print("Missing CSV files (check RAW_DIR):")
        for m in missing:
            print("  ", m)
        sys.exit(1)

    started = time.time()
    tables_sql = ", ".join(table for _, table in reversed(LOAD_ORDER))

    try:
        with psycopg.connect(build_dsn()) as conn:
            with conn.cursor() as cur:
                print("truncating:", tables_sql)
                cur.execute("TRUNCATE TABLE " + tables_sql)

                for src, table in LOAD_ORDER:
                    path = RAW_DIR / (src + ".csv")
                    expected = count_csv_rows(path)
                    t0 = time.time()
                    copy_file(cur, path, table)
                    cur.execute("SELECT COUNT(*) FROM " + table)
                    loaded = cur.fetchone()[0]
                    elapsed = time.time() - t0

                    if loaded != expected:
                        raise RuntimeError(
                            "{}: csv has {} rows, postgres has {} rows".format(table, expected, loaded))

                    print("{:<24} rows={:>10}  {:>6.1f}s  OK".format(table, loaded, elapsed))

        print("\nLOAD COMMITTED in {:.1f}s".format(time.time() - started))

    except Exception as e:
        print("\nLOAD FAILED, nothing was committed.")
        print(e)
        sys.exit(1)


if __name__ == "__main__":
    main()