# ledger-recon

An end-to-end financial reconciliation pipeline that simulates ledger operations, extracts operational data from PostgreSQL, lands raw files in Snowflake, and uses dbt to produce analytics-ready reconciliation marts orchestrated by Apache Airflow.

## Table of Contents

- [Project Overview](#project-overview)
- [Project Description](#project-description)
- [Business Problem](#business-problem)
- [Project Objectives](#project-objectives)
- [Key Features](#key-features)
- [Architecture Overview](#architecture-overview)
- [Complete Data Pipeline](#complete-data-pipeline)
- [Technology Stack](#technology-stack)
- [Repository Structure](#repository-structure)
- [Data Sources and Database Schema](#data-sources-and-database-schema)
- [Data Generation](#data-generation)
- [Data Extraction and Loading](#data-extraction-and-loading)
- [Snowflake Data Warehouse Design](#snowflake-data-warehouse-design)
- [dbt Transformation Layers](#dbt-transformation-layers)
- [Data Quality and Testing](#data-quality-and-testing)
- [Airflow Orchestration](#airflow-orchestration)
- [Installation and Setup](#installation-and-setup)
- [Environment Variables Configuration](#environment-variables-configuration)
- [Running the Project](#running-the-project)
- [Monitoring and Troubleshooting](#monitoring-and-troubleshooting)
- [Idempotency and Reliability](#idempotency-and-reliability)
- [Testing Results](#testing-results)
- [Future Improvements](#future-improvements)
- [Appendix: Business Logic (dbt reconciliation rules)](#appendix-business-logic-dbt-reconciliation-rules)

## Project Overview

`ledger-recon` is a Data Engineering portfolio project built around a realistic fintech reconciliation use case. It demonstrates how to move data from an operational PostgreSQL ledger into a Snowflake analytical warehouse, then apply tested business rules with dbt to detect balance mismatches and settlement anomalies.

The repository is implemented as a complete batch pipeline (not only SQL models): synthetic data generation, source loading, extraction to Parquet, warehouse loading, transformation, testing, and Airflow orchestration are all present in the codebase.

## Project Description

The repository implements a batch reconciliation workflow:

- A Python generator creates deterministic synthetic ledger and provider CSV datasets (including injected data-quality/error cases).
- CSVs are loaded into a PostgreSQL operational schema (`ledger` and `provider`).
- A Python extractor reads PostgreSQL tables and writes Parquet partitions by `extract_date`.
- A Python loader uploads Parquet partitions to Snowflake and loads them into `RAW` tables.
- A dbt project (Snowflake adapter) builds staging/intermediate/mart models and runs data tests.
- An Airflow DAG orchestrates extraction, load, dbt dependency installation, and dbt build.

## Business Problem

Financial platforms need to reconcile what their internal ledger recorded against external settlement/provider outcomes and against stored book balances. In practice, mismatches occur: missing settlements, duplicate settlements, amount mismatches, late settlements, and internal balance drift.

This project models that problem by combining:
- internal transaction movements (`ledger.transaction`)
- daily stored account balances (`ledger.book_balance`)
- provider settlement records (`provider.settlement`)

The dbt marts produce reconciliation outputs that classify settlement behavior and quantify daily balance differences per account.

## Project Objectives

- Build an end-to-end batch pipeline from operational source data to analytics marts.
- Preserve raw source extracts in a warehouse landing layer (`RAW`) with extract-date partitioning.
- Implement reconciliation logic as transparent, testable SQL models.
- Detect settlement and balance anomalies with explicit business rules.
- Orchestrate the workflow with Airflow and validate task dependencies.
- Make reruns safer through idempotent loading patterns and transactional safeguards.

## Key Features

- Deterministic synthetic data generation with injected error scenarios (`generated_data/generate.py`).
- PostgreSQL operational model with ledger/provider schemas and constraints (`generated_data/01_ledger.sql`).
- CSV-to-Postgres loader with transaction safety and row-count verification (`generated_data/load_raw_data_csv2db.py`).
- Parquet extraction partitioned by `extract_date` (`src/extract/extract.py`).
- Snowflake RAW loader with schema creation, typed Parquet-to-SQL mapping, delete+load per partition, and row-count validation (`src/extract/load.py`).
- dbt project with `staging`, `intermediate`, and `marts` layers plus singular/generic tests (`src/ledger_dbt`).
- Airflow DAG (`ledger_pipeline`) with explicit task order: `extract -> load -> dbt_deps -> dbt_build`.
- Verified local end-to-end run (Airflow + dbt + row-count checks) documented in this README and in `E2E_AIRFLOW_TEST_REPORT.md`.

## Architecture Overview

### A. High-Level System Architecture

```mermaid
flowchart LR
    A["Generated CSV Data<br/>generated_data/data/raw/*.csv"] --> B["PostgreSQL<br/>ledger + provider schemas"]
    B --> C["Python Extraction<br/>src/extract/extract.py"]
    C --> D["Parquet Files<br/>data/extract/&lt;table&gt;/extract_date=YYYY-MM-DD/part-0001.parquet"]
    D --> E["Snowflake RAW<br/>LEDGER_RECON.RAW.RAW_*"]
    E --> F["dbt Transformations<br/>staging -> intermediate -> marts"]
    F --> G["Analytics / Reconciliation Marts<br/>fact + dim + mart models"]

    O["Apache Airflow DAG<br/>ledger_pipeline"] -. orchestrates .-> C
    O -. orchestrates .-> E
    O -. orchestrates .-> F
```

### B. Detailed Data Pipeline Flow (Airflow Tasks)

```mermaid
flowchart LR
    subgraph AF["Airflow DAG: ledger_pipeline"]
        T1["extract<br/>BashOperator"]
        T2["load<br/>BashOperator"]
        T3["dbt_deps<br/>BashOperator"]
        T4["dbt_build<br/>BashOperator"]
        T1 --> T2 --> T3 --> T4
    end

    I1[("PostgreSQL<br/>ledger and provider schemas")] -->|"SQL SELECT"| T1
    T1 -->|"writes Parquet partition"| O1[("data/extract/table_name/extract_date=YYYY-MM-DD/part-0001.parquet")]

    O1 -->|"PUT + COPY INTO"| T2
    T2 -->|"loads RAW tables"| O2[("Snowflake RAW tables")]

    O2 -->|"dbt source refs"| T3
    T3 -->|"dbt deps --profiles-dir ."| O3[("dbt packages installed")]

    O3 --> T4
    T4 -->|"dbt build --profiles-dir ."| O4[("Staging, Intermediate, Marts, and tests")]
```

**Task commands (actual DAG behavior):**
- `extract`: `uv run python -m src.extract.extract --extract-date {{ ds }}`
- `load`: `uv run python -m src.extract.load --extract-date {{ ds }}`
- `dbt_deps`: `uv run --project '<PROJECT_DIR>' dbt deps --profiles-dir .` (run in `src/ledger_dbt`)
- `dbt_build`: `uv run --project '<PROJECT_DIR>' dbt build --profiles-dir .` (run in `src/ledger_dbt`)

## Technology Stack

| Layer | Technology | Role in this project |
|---|---|---|
| Source generation | Python (`faker`, stdlib) | Generates synthetic ledger/provider datasets and injected anomalies |
| Operational database | PostgreSQL 16 (Docker Compose) | Stores source-of-truth operational tables (`ledger`, `provider`) |
| Data extraction/loading | Python (`psycopg`, `pyarrow`, `snowflake-connector-python`, `python-dotenv`) | Extracts to Parquet and loads to Snowflake RAW |
| File format | Apache Parquet | Typed, columnar batch extract format partitioned by extract date |
| Data warehouse | Snowflake | Stores RAW landing tables and dbt-built analytical schemas |
| Transformations | dbt Core + dbt-snowflake (`dbt_utils`) | Builds staging/intermediate/mart models and runs tests |
| Orchestration | Apache Airflow (BashOperator DAG) | Executes pipeline tasks in dependency order |
| Environment/deps | `uv`, `pyproject.toml` | Python dependency and command execution management |

## Repository Structure

```text
ledger-recon/
├── dags/
│   └── ledger_pipeline.py                 # Airflow DAG (extract -> load -> dbt_deps -> dbt_build)
├── generated_data/
│   ├── generate.py                        # Synthetic data generator
│   ├── load_raw_data_csv2db.py            # CSV -> PostgreSQL loader (transaction + row-count checks)
│   ├── 01_ledger.sql                      # PostgreSQL schema (ledger/provider)
│   └── data/raw/                          # Source CSVs (input for Postgres load)
├── src/
│   ├── extract/
│   │   ├── schema.py                      # PyArrow schemas / source table mapping
│   │   ├── extract.py                     # PostgreSQL -> Parquet extractor
│   │   └── load.py                        # Parquet -> Snowflake RAW loader
│   ├── snowflake_setup.sql                # Snowflake warehouse/db/schema/stage setup
│   └── ledger_dbt/
│       ├── dbt_project.yml                # dbt project config
│       ├── profiles.yml                   # dbt Snowflake profile (env-driven)
│       ├── packages.yml                   # dbt package dependency (dbt_utils)
│       └── models/
│           ├── sources.yaml               # RAW source definitions + freshness config
│           ├── staging/                   # stg_* models
│           ├── intermediate/              # int_* models
│           └── marts/                     # dim_*, fact_*, mart_* models
├── data/extract/                          # Extracted Parquet partitions (created by extract step)
├── docker-compose.yaml                    # Local PostgreSQL service
├── pyproject.toml                         # Python project/dependency definition
├── .env.example                           # Environment variable template
└── README.md
```

## Data Sources and Database Schema

### Operational sources (PostgreSQL)

The source schema is defined in `generated_data/01_ledger.sql` and mirrored in extractor schemas in `src/extract/schema.py`.

- `ledger.customer`: customer master data.
- `ledger.customer_history`: customer attributes over time (SCD2-style validity window: `valid_from`, `valid_to`).
- `ledger.account`: account metadata and status.
- `ledger.merchant`: merchant reference data.
- `ledger.transaction`: transaction movements (`debit/credit`, status, failure reason, `balance_after`).
- `ledger.refund`: refund records linked to transactions.
- `ledger.chargeback`: chargeback lifecycle linked to transactions.
- `ledger.book_balance`: daily stored closing balance per account (book/reference balance).
- `provider.settlement`: provider settlement records (gross/fee/net, settled date, provider reference).

### D. Database Entity Relationship Diagram (actual schema)

```mermaid
erDiagram
    CUSTOMER ||--o{ CUSTOMER_HISTORY : has
    CUSTOMER ||--o{ ACCOUNT : owns
    ACCOUNT ||--o{ TRANSACTION : records
    MERCHANT ||--o{ TRANSACTION : appears_in
    TRANSACTION ||--o{ REFUND : has
    TRANSACTION ||--o{ CHARGEBACK : has
    ACCOUNT ||--o{ BOOK_BALANCE : has_daily
    TRANSACTION ||--o{ SETTLEMENT : may_settle

    CUSTOMER {
        bigint id PK
        varchar full_name
        char gender
        date birth_date
        varchar governorate
        timestamp joined_at
    }
    CUSTOMER_HISTORY {
        bigint customer_id PK
        timestamp valid_from PK
        timestamp valid_to
        varchar segment
        varchar kyc_status
        varchar risk_level
    }
    ACCOUNT {
        bigint id PK
        bigint customer_id FK
        varchar account_type
        char currency
        varchar status
        timestamp opened_at
    }
    MERCHANT {
        bigint id PK
        varchar name
        varchar category
        varchar governorate
    }
    TRANSACTION {
        bigint id PK
        bigint account_id FK
        bigint merchant_id FK
        timestamp created_at
        varchar direction
        varchar channel
        numeric amount
        varchar status
        varchar failure_reason
        numeric balance_after
    }
    REFUND {
        bigint id PK
        bigint transaction_id FK
        timestamp created_at
        numeric amount
        varchar status
    }
    CHARGEBACK {
        bigint id PK
        bigint transaction_id FK
        timestamp opened_at
        timestamp resolved_at
        numeric amount
        varchar status
    }
    BOOK_BALANCE {
        bigint account_id PK,FK
        date balance_date PK
        numeric closing_balance
    }
    SETTLEMENT {
        bigint id PK
        varchar provider_ref UK
        bigint transaction_id FK
        numeric gross_amount
        numeric fee_amount
        numeric settled_amount
        date settled_date
    }
```

**Schema notes (from SQL):**
- `transaction.direction` is constrained to `debit|credit`, `status` to `success|failed`.
- `failure_reason` must be present iff transaction status is `failed`.
- `settlement.settled_amount = gross_amount - fee_amount` is enforced by a DB check.
- `book_balance` is keyed by `(account_id, balance_date)` (one daily closing balance per account).

## Data Generation

`generated_data/generate.py` generates deterministic synthetic data (fixed `SEED=42`) for a 2024-01-01 to 2025-12-31 period.

**Generated entities (CSV outputs):**
- `customer.csv`, `customer_history.csv`, `account.csv`, `merchant.csv`
- `transaction.csv`, `refund.csv`, `chargeback.csv`, `settlement.csv`
- `book_balance.csv` (daily closing balance per account)
- `injected_error.csv` (log of injected anomalies)

**Generation behavior (actual implementation):**
- Customers/accounts/merchants are created with weighted distributions (governorates, categories, segments, statuses).
- Transactions are generated per account/month with randomized timing and amounts.
- Transaction outcomes include success/failure logic (including planned failures and insufficient-funds failures).
- Refunds and chargebacks are generated from eligible successful debit card transactions.
- Settlements are created for successful card debit transactions (with fee/gross/net values and settlement lag).
- A daily `book_balance` is derived from transaction balance progression.
- The script intentionally injects anomalies (`duplicate_posting`, `missing_posting`, `amount_mismatch`, `late_posting`, `settlement_gap`) and writes them to `injected_error.csv`.

**Verified scale (current dataset / verified run):**
- 5,000 customers, 5,721 customer history rows, 5,511 accounts, 500 merchants
- 1,165,521 transactions, 16,524 refunds, 2,020 chargebacks
- 669,887 settlements, 4,028,541 book balance rows

## Data Extraction and Loading

### PostgreSQL -> Parquet (`src/extract/extract.py`)

- Connects to PostgreSQL using `DATABASE_URL` from `.env`.
- Uses `REPEATABLE READ` and read-only transaction settings.
- Reads tables defined in `src/extract/schema.py` (`TABLES` mapping).
- Writes Parquet files to: `data/extract/<table>/extract_date=<YYYY-MM-DD>/part-0001.parquet`.
- Uses a fixed batch size (`50_000`) and explicit PyArrow schema casting.
- Accepts `--extract-date` (default: today's date); the Airflow DAG passes `{{ ds }}`.

### Parquet -> Snowflake RAW (`src/extract/load.py`)

- Reads local Parquet partitions for the requested `extract_date`.
- Connects to Snowflake using env vars (`SNOWFLAKE_*`) and targets `LEDGER_RECON.RAW`.
- Ensures RAW table exists (`CREATE TABLE IF NOT EXISTS RAW.RAW_<TABLE>`).
- Maps PyArrow types to Snowflake SQL types (including decimal precision/scale and timestamps).
- Uploads Parquet via `PUT` to stage `@RAW.EXTRACT_STAGE` and loads via `COPY INTO`.
- Deletes existing rows for the same `EXTRACT_DATE` partition before loading (reload-safe partition refresh).
- Validates row counts (`loaded == parquet row count`) and raises on mismatch.
- Commits per table (resumable/idempotent behavior improvement for reruns).

### CSV -> PostgreSQL (`generated_data/load_raw_data_csv2db.py`)

- Loads CSVs from `generated_data/data/raw/` in dependency order.
- Truncates target tables in one statement, then copies all files in one transaction.
- Verifies each table's row count against the source CSV row count before commit.

## Snowflake Data Warehouse Design

### RAW landing design

`src/snowflake_setup.sql` provisions:
- Warehouse: `LEDGER_WH` (X-Small, auto suspend/resume)
- Database/schema: `LEDGER_RECON.RAW`
- File format: `RAW.PARQUET_FMT` (`TYPE = PARQUET`)
- Stage: `RAW.EXTRACT_STAGE`

The loader creates/uses RAW tables named `RAW_<SOURCE_TABLE>` (e.g., `RAW_TRANSACTION`, `RAW_SETTLEMENT`) and adds an `EXTRACT_DATE` column.

### dbt target schemas (actual project config)

`src/ledger_dbt/dbt_project.yml` configures:
- `staging` models as `view` in schema `staging`
- `intermediate` models as `view` in schema `intermediate`
- `marts` models as `table` in schema `marts`

With the included profile (`src/ledger_dbt/profiles.yml`, default `schema: LEDGER_SCHEMA`), dbt builds objects into Snowflake schemas such as `LEDGER_SCHEMA_STAGING`, `LEDGER_SCHEMA_INTERMEDIATE`, and `LEDGER_SCHEMA_MARTS` (as observed in the test environment).

## dbt Transformation Layers

### C. dbt Data Transformation Architecture (actual model names)
## Data Lineage

```mermaid
flowchart LR
    classDef raw fill:#EFF6FF,stroke:#2563EB,color:#1E3A8A;
    classDef stg fill:#ECFDF5,stroke:#059669,color:#064E3B;
    classDef int fill:#FFFBEB,stroke:#D97706,color:#78350F;
    classDef mart fill:#F5F3FF,stroke:#7C3AED,color:#4C1D95;

    RAW["Snowflake RAW<br/>9 tables"]:::raw --> STG["Staging<br/>9 views"]:::stg
    STG --> INT["Intermediate<br/>4 views"]:::int
    INT --> MART["Marts<br/>10 tables"]:::mart
    STG --> MART
```

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'fontFamily': 'Inter, Segoe UI, Arial, sans-serif', 'fontSize': '14px', 'lineColor': '#64748B', 'primaryTextColor': '#1E293B'}}}%%
flowchart LR
    classDef raw fill:#EFF6FF,stroke:#2563EB,stroke-width:1.5px,color:#1E3A8A;
    classDef stg fill:#ECFDF5,stroke:#059669,stroke-width:1.5px,color:#064E3B;
    classDef int fill:#FFFBEB,stroke:#D97706,stroke-width:1.5px,color:#78350F;
    classDef mart fill:#F5F3FF,stroke:#7C3AED,stroke-width:1.5px,color:#4C1D95;

    subgraph RAW["Snowflake RAW Sources"]
        direction TB
        R1["RAW_CUSTOMER"]
        R2["RAW_CUSTOMER_HISTORY"]
        R3["RAW_ACCOUNT"]
        R4["RAW_MERCHANT"]
        R5["RAW_TRANSACTION"]
        R6["RAW_REFUND"]
        R7["RAW_CHARGEBACK"]
        R8["RAW_BOOK_BALANCE"]
        R9["RAW_SETTLEMENT"]
    end

    subgraph STG["Staging · Views"]
        direction TB
        S1["stg_customer"]
        S2["stg_customer_history"]
        S3["stg_account"]
        S4["stg_merchant"]
        S5["stg_transaction"]
        S6["stg_refund"]
        S7["stg_chargeback"]
        S8["stg_book_balance"]
        S9["stg_settlement"]
    end

    subgraph INT["Intermediate · Views"]
        direction TB
        I1["int_account_opening_balance"]
        I2["int_transaction_ledger"]
        I3["int_daily_ledger_balance"]
        I4["int_settlement_candidates"]
    end

    subgraph MART["Marts · Tables"]
        direction TB
        M1["dim_customer"]
        M2["dim_account"]
        M3["dim_merchant"]
        M4["dim_date"]
        M5["fact_transactions"]
        M6["fact_refunds"]
        M7["fact_chargebacks"]
        M8["fact_settlements"]
        M9["mart_daily_balance_reconciliation"]
        M10["mart_settlement_reconciliation"]
    end

    R1 --> S1
    R2 --> S2
    R3 --> S3
    R4 --> S4
    R5 --> S5
    R6 --> S6
    R7 --> S7
    R8 --> S8
    R9 --> S9

    S5 --> I1
    S8 --> I1
    S5 --> I2
    S8 --> I3
    S5 --> I3
    I1 --> I3
    S5 --> I4
    S9 --> I4

    S1 --> M1
    S2 --> M1
    S3 --> M2
    S4 --> M3
    S5 --> M4
    S5 --> M5
    S3 --> M5
    M1 --> M5
    S6 --> M6
    S5 --> M6
    S7 --> M7
    S5 --> M7
    S9 --> M8
    S5 --> M8
    S8 --> M9
    I3 --> M9
    I4 --> M10

    class R1,R2,R3,R4,R5,R6,R7,R8,R9 raw;
    class S1,S2,S3,S4,S5,S6,S7,S8,S9 stg;
    class I1,I2,I3,I4 int;
    class M1,M2,M3,M4,M5,M6,M7,M8,M9,M10 mart;

    style RAW fill:#F8FAFC,stroke:#2563EB,stroke-width:2px,color:#1E3A8A;
    style STG fill:#F8FAFC,stroke:#059669,stroke-width:2px,color:#064E3B;
    style INT fill:#F8FAFC,stroke:#D97706,stroke-width:2px,color:#78350F;
    style MART fill:#F8FAFC,stroke:#7C3AED,stroke-width:2px,color:#4C1D95;

    linkStyle 0,1,2,3,4,5,6,7,8 stroke:#2563EB,stroke-width:1.5px;
    linkStyle 9,10,11,12,13,15,16,17,18,19,20,21,22,23,25,26,27,28,29,30,31 stroke:#059669,stroke-width:1.5px;
    linkStyle 14,32,33 stroke:#D97706,stroke-width:1.5px;
    linkStyle 24 stroke:#7C3AED,stroke-width:1.5px;
```

### Staging layer (`src/ledger_dbt/models/staging`)
- Normalizes raw fields (trim/lower/upper where relevant).
- Keeps the latest extract using `QUALIFY extract_date = max(extract_date) over ()` in staging models.
- Preserves source grain while standardizing column names (e.g., `id -> transaction_id`).

### Intermediate layer (`src/ledger_dbt/models/intermediate`)
- `int_account_opening_balance`: derives opening balance per account from the first transaction (or first book balance row for accounts with no movements).
- `int_transaction_ledger`: filters to successful transactions and computes `signed_amount` (`credit = +amount`, `debit = -amount`).
- `int_daily_ledger_balance`: reconstructs daily ledger closing balance per account/date using last successful movement per day and forward fill, falling back to opening balance.
- `int_settlement_candidates`: aggregates settlements per card-debit transaction and computes settlement lag/count/amount totals.

### Marts layer (`src/ledger_dbt/models/marts`)
- Dimensions: `dim_customer` (SCD2-style surrogate key + validity window), `dim_account`, `dim_merchant`, `dim_date` (date spine from transaction min/max).
- Facts: `fact_transactions`, `fact_refunds`, `fact_chargebacks`, `fact_settlements`.
- Reconciliation marts: `mart_daily_balance_reconciliation`, `mart_settlement_reconciliation`.

## Data Quality and Testing

The dbt project defines **115 data tests** (generic + singular) across staging, intermediate, and marts.

### Generic tests (schema YAML)
Examples include:
- `not_null` / `unique` keys on staging and mart models
- relationship tests (e.g., transaction -> account/merchant, refund/chargeback -> transaction)
- accepted values (statuses, directions, channels, categories, reconciliation statuses)

### Singular tests (`src/ledger_dbt/tests`)
Business-rule and integrity checks include:
- `assert_history_intervals.sql`: customer history `valid_to` is null or after `valid_from`
- `assert_one_open_history_row_per_customer.sql`: at most one open SCD row per customer
- `assert_dim_customer_no_overlap.sql`: no overlapping SCD validity windows
- `assert_account_opened_after_customer_joined.sql`: account opened on/after customer joined
- `assert_transaction_after_account_opened.sql`: transactions occur on/after account open date
- `assert_transaction_balance_chain.sql`: `balance_after` matches cumulative signed transaction effect
- `assert_daily_ledger_balance_unique.sql`: one daily ledger balance per account/date
- `assert_dim_date_covers_transactions.sql`: date dimension covers all transaction dates
- `assert_fact_transactions_complete.sql`: fact transaction count matches staging
- `assert_refund_matches_refund_channel.sql`, `assert_refund_not_over_original.sql`, `assert_refund_within_window.sql`, `assert_refunds_not_exceed_original.sql`: refund consistency rules
- `assert_chargeback_*`: chargeback linkage/timing rules
- `assert_settlement_gross_equals_transaction.sql`: settlement gross equals original transaction amount
- `assert_under_18_customers.sql`: warning-severity check (`severity = warn`) for customers under 18 at join date

### Source freshness (configured)
`src/ledger_dbt/models/sources.yaml` defines freshness checks on RAW sources (`warn_after 35 days`, `error_after 60 days`) based on `extract_date`. (Freshness was configured in code; this README documents the verified E2E run using `dbt build`.)

## Airflow Orchestration

### DAG
- File: `dags/ledger_pipeline.py`
- DAG ID: `ledger_pipeline`
- Schedule: `None` (manual trigger)
- Catchup: `False`
- Start date: `2026-12-01` (`Africa/Cairo`)
- Retries: `2` (5-minute delay)
- Operator: `BashOperator`

### Runtime behavior (actual implementation)
- Loads `.env` values from the project root and passes them to task subprocesses.
- Resolves project path via `LEDGER_PROJECT_DIR` env var or repository parent path fallback.
- Runs extract/load via `uv run python -m ...` from the project directory.
- Runs dbt commands from `src/ledger_dbt` and passes `--profiles-dir .` so the repo-local profile is used.

### Important execution note (tested setup)
The latest verified Airflow E2E run used an **isolated Airflow environment** (see [Testing Results](#testing-results)) because the main project `.venv` contained mixed Airflow 2.x/3.x leftovers. The DAG itself was executed successfully.

## Installation and Setup

The commands below are based on the actual repository scripts and the verified local run. Use a shell appropriate for your OS.

### Prerequisites

- Python 3.11+
- [`uv`](https://docs.astral.sh/uv/)
- Docker Desktop / Docker Engine + Docker Compose
- Access to a Snowflake account (for RAW load + dbt Snowflake models)

### 1. Clone the repository

```bash
git clone https://github.com/zeyadusf/ledger-recon.git ledger-recon
cd ledger-recon
```

### 2. Create the main project virtual environment and install dependencies

```bash
uv venv .venv --python 3.11
uv sync
```

This creates/uses the main project environment (`.venv`) for project scripts and dbt commands.

### 3. Configure environment variables

```bash
cp .env.example .env
```

Edit `.env` with your local Postgres and Snowflake values (see [Environment Variables Configuration](#environment-variables-configuration)).

### 4. Start PostgreSQL (Docker Compose)

```bash
docker compose up -d
docker exec ledger_db pg_isready -U ledger -d ledger
```

### 5. Create the PostgreSQL schema

```bash
# Linux/WSL/Git Bash
cat generated_data/01_ledger.sql | docker exec -i ledger_db psql -U ledger -d ledger -v ON_ERROR_STOP=1
```

```powershell
# PowerShell
Get-Content -Raw generated_data/01_ledger.sql | docker exec -i ledger_db psql -U ledger -d ledger -v ON_ERROR_STOP=1
```

### 6. Generate or load source data

The repository already includes CSVs under `generated_data/data/raw/`.

Load existing CSVs into PostgreSQL:

```bash
uv run python generated_data/load_raw_data_csv2db.py
```

Optional: regenerate synthetic CSVs (deterministic) before loading:

```bash
uv run python generated_data/generate.py
uv run python generated_data/load_raw_data_csv2db.py
```

### 7. Run PostgreSQL -> Parquet extraction

```bash
uv run python -m src.extract.extract --extract-date 2026-12-10
```

### 8. Load Parquet into Snowflake RAW

Run the Snowflake setup SQL once in your Snowflake account (via Snowsight/CLI) using `src/snowflake_setup.sql`, then:

```bash
uv run python -m src.extract.load --extract-date 2026-12-10
```

### 9. Install dbt dependencies and run dbt build

```bash
cd src/ledger_dbt
set -a && source ../../.env && set +a   # Linux/WSL/Git Bash
uv run --project ../.. dbt deps --profiles-dir .
uv run --project ../.. dbt build --profiles-dir .
```

```powershell
# PowerShell (alternative)
cd src/ledger_dbt
Get-Content ../../.env | ForEach-Object { if ($_ -match '^\s*([^#=]+)=(.*)$') { [System.Environment]::SetEnvironmentVariable($matches[1], $matches[2]) } }
uv run --project ../.. dbt deps --profiles-dir .
uv run --project ../.. dbt build --profiles-dir .
```

## Environment Variables Configuration

Use `.env.example` as the template. Do not commit secrets.

| Variable | Used by | Purpose |
|---|---|---|
| `POSTGRES_USER` | Docker Compose / Postgres | Postgres username |
| `POSTGRES_PASSWORD` | Docker Compose / Postgres | Postgres password |
| `POSTGRES_DB` | Docker Compose / Postgres | Postgres database name |
| `DATABASE_URL` | `src/extract/extract.py` | Postgres connection string for extraction |
| `SNOWFLAKE_ACCOUNT` | `src/extract/load.py`, dbt profile | Snowflake account identifier |
| `SNOWFLAKE_USER` | `src/extract/load.py`, dbt profile | Snowflake username |
| `SNOWFLAKE_PASSWORD` | `src/extract/load.py`, dbt profile | Snowflake password |
| `SNOWFLAKE_WAREHOUSE` | `src/extract/load.py`, dbt profile | Snowflake warehouse |
| `SNOWFLAKE_ROLE` (optional) | dbt profile | Role override (default in profile: `ACCOUNTADMIN`) |
| `SNOWFLAKE_DATABASE` (optional) | dbt profile | Database override (default: `LEDGER_RECON`) |
| `SNOWFLAKE_SCHEMA` (optional) | dbt profile | dbt target schema base (default: `LEDGER_SCHEMA`) |

**Notes:**
- `src/extract/load.py` currently connects to database `LEDGER_RECON` and schema `RAW` directly in code.
- `generated_data/load_raw_data_csv2db.py` reads `POSTGRES_*` values (or `RAW_DIR`) and defaults host/port/db/user to local values if unset.
- Airflow DAG loads `.env` from the project root and forwards those variables to task subprocesses.

## Running the Project

### Run pipeline components manually (recommended for first validation)

```bash
# 1) Start Postgres
docker compose up -d

# 2) Load CSVs into Postgres
uv run python generated_data/load_raw_data_csv2db.py

# 3) Extract Postgres -> Parquet
uv run python -m src.extract.extract --extract-date 2026-12-10

# 4) Load Parquet -> Snowflake RAW
uv run python -m src.extract.load --extract-date 2026-12-10

# 5) Run dbt
cd src/ledger_dbt
set -a && source ../../.env && set +a
uv run --project ../.. dbt deps --profiles-dir .
uv run --project ../.. dbt build --profiles-dir .
```

### Run with Airflow (actual tested isolated setup)

The verified Airflow execution used a **separate** virtual environment and a **separate** `AIRFLOW_HOME` to avoid conflicts with the main project `.venv`.

#### Why two environments were used
- Main project `.venv`: used for project scripts and dbt (`uv run ...`, `uv run dbt ...`).
- `.venv-airflow`: used for Airflow 2.11.0 runtime (isolated) because the main environment had mixed Airflow package leftovers.

#### Create isolated Airflow environment (one-time)

```bash
uv venv .venv-airflow --python 3.11
uv pip install "apache-airflow==2.11.0" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.11.0/constraints-3.11.txt" \
  --python .venv-airflow/bin/python
```

#### Initialize isolated Airflow home and run the DAG

```bash
mkdir -p .airflow_test
export AIRFLOW_HOME=/root/DataEngineer/ledger-recon/.airflow_test
export AIRFLOW__CORE__DAGS_FOLDER=/root/DataEngineer/ledger-recon/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////root/DataEngineer/ledger-recon/.airflow_test/airflow.db
export AIRFLOW__CORE__EXECUTOR=SequentialExecutor

.venv-airflow/bin/airflow db migrate
.venv-airflow/bin/airflow dags list-import-errors
.venv-airflow/bin/airflow dags list
.venv-airflow/bin/airflow tasks list ledger_pipeline --tree

# Execute the DAG end-to-end for a specific partition date
.venv-airflow/bin/airflow dags test ledger_pipeline 2026-12-10
```

To inspect task states for that run:

```bash
.venv-airflow/bin/airflow tasks states-for-dag-run ledger_pipeline manual__2026-12-10T00:00:00+00:00
```

## Monitoring and Troubleshooting

### What to check first

- **Postgres connectivity:** `docker exec ledger_db pg_isready -U ledger -d ledger`
- **DAG import errors:** `airflow dags list-import-errors`
- **Task logs:** use Airflow task logs (or CLI output from `airflow dags test` / `airflow tasks test`)
- **Row-count parity:** compare Postgres table counts, Parquet metadata row counts, and Snowflake RAW counts for the same `extract_date`

### Common issues observed in this repository

- **Snowflake load timeout on large files**: A prior run failed on a large `transaction` Parquet upload with `S3 request deadline exceeded after 600s` (network/stage-related). The loader now commits per table and skips already-loaded matching partitions, which reduces rerun impact.
- **Mixed Airflow packages in main `.venv`**: Airflow 2.x and 3.x leftovers caused CLI/config issues. Use the isolated `.venv-airflow` setup documented above for reliable DAG execution.
- **Docker Desktop not running**: Postgres startup/execution depends on Docker availability.
- **dbt warning (not an execution failure)**: `assert_under_18_customers` returns 24 rows by design of the test severity (`warn`).

## Idempotency and Reliability

### Implemented safeguards

- **CSV -> Postgres loader (`generated_data/load_raw_data_csv2db.py`)**
  - Truncates targets and loads in one DB transaction.
  - Verifies row counts per table before commit.
  - Rolls back on failure (no partial commit).

- **Postgres -> Parquet extractor (`src/extract/extract.py`)**
  - Deterministic partition path per table and `extract_date`.
  - Read-only, repeatable-read transaction during extraction.

- **Parquet -> Snowflake loader (`src/extract/load.py`)**
  - Creates RAW tables if missing.
  - Deletes existing rows for the target `EXTRACT_DATE` before load.
  - Validates row counts after load.
  - Commits per table and skips partitions already loaded with matching row counts (safer reruns/resume).

- **dbt models/tests**
  - Staging models select the latest `extract_date` partition from RAW.
  - Reconciliation logic is codified in SQL and continuously validated by tests.

- **Airflow DAG**
  - Explicit task dependency order and retries configured.
  - Manual schedule (`schedule=None`) to control partition/date execution.

### Current limitation
- End-to-end reliability still depends on external Snowflake network/stage availability for large file uploads.

## Testing Results

### Verified end-to-end run (actual)

- **Date of verified run:** 2026-12-19 (local logs)
- **Airflow version:** 2.11.0
- **Airflow execution environment:** isolated `.venv-airflow` + isolated `AIRFLOW_HOME=.airflow_test` (SequentialExecutor, SQLite metadata DB)
- **DAG:** `ledger_pipeline`
- **Run/partition date:** `2026-12-10`
- **DAG command:** `airflow dags test ledger_pipeline 2026-12-10`
- **Final DAG state:** `success`

### Airflow task results

| Task | Result |
|---|---|
| `extract` | SUCCESS |
| `load` | SUCCESS |
| `dbt_deps` | SUCCESS |
| `dbt_build` | SUCCESS |

### dbt build result (from Airflow `dbt_build` task)

- `PASS=137 WARN=1 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=138`
- Single warning: `assert_under_18_customers` (`Got 24 results, configured to warn if != 0`)

### Row-count validation (Postgres vs Parquet vs Snowflake RAW, `extract_date=2026-12-10`)

| Table | PostgreSQL | Parquet | Snowflake RAW |
|---|---:|---:|---:|
| customer / RAW_CUSTOMER | 5,000 | 5,000 | 5,000 |
| customer_history / RAW_CUSTOMER_HISTORY | 5,721 | 5,721 | 5,721 |
| account / RAW_ACCOUNT | 5,511 | 5,511 | 5,511 |
| merchant / RAW_MERCHANT | 500 | 500 | 500 |
| transaction / RAW_TRANSACTION | 1,165,521 | 1,165,521 | 1,165,521 |
| refund / RAW_REFUND | 16,524 | 16,524 | 16,524 |
| chargeback / RAW_CHARGEBACK | 2,020 | 2,020 | 2,020 |
| book_balance / RAW_BOOK_BALANCE | 4,028,541 | 4,028,541 | 4,028,541 |
| settlement / RAW_SETTLEMENT | 669,887 | 669,887 | 669,887 |

Additional validation (Snowflake RAW): checked large tables for duplicate extract-date loading; `count(distinct extract_date)=1` and total rows matched the `2026-12-10` partition rows for `RAW_TRANSACTION`, `RAW_BOOK_BALANCE`, and `RAW_SETTLEMENT`.

## Future Improvements

- Add a dedicated environment/setup for Airflow inside the project (or containerized Airflow) to remove the need for a manually isolated local Airflow venv.
- Add CI checks for Python linting/unit tests and `dbt parse`/`dbt compile` (and optionally dbt tests against a dev warehouse).
- Add incremental loading strategies for large tables (instead of full-partition reload patterns where appropriate).
- Add observability (structured logs/metrics/alerts) for extract/load durations and reconciliation anomaly counts.
- Parameterize Snowflake database/schema/stage settings consistently across SQL setup, loader code, and dbt profiles.
- Add a small sample dashboard/notebook layer consuming `mart_daily_balance_reconciliation` and `mart_settlement_reconciliation`.


## Appendix: Business Logic (dbt reconciliation rules)

### Transaction ledger and signed amounts (`int_transaction_ledger`)
- Source: `stg_transaction` filtered to `status = 'success'`.
- `signed_amount = amount` when `direction = 'credit'`, otherwise `-amount`.
- Purpose: normalize transaction impact for balance calculations.

### Account opening balance (`int_account_opening_balance`)
- Identifies the first transaction per account (by `created_at`, `transaction_id`).
- Reconstructs opening balance by reversing the first transaction effect:
  - credit: `balance_after - amount`
  - debit: `balance_after + amount`
  - non-success first row: `balance_after - 0`
- For accounts with no transactions but present in `stg_book_balance`, uses the earliest book balance as opening balance (`source = 'book_balance_no_movements'`).

### Daily ledger balance (`int_daily_ledger_balance`)
- Builds a daily spine from `stg_book_balance` (`account_id`, `balance_date`).
- Picks the last successful transaction per account/day (`balance_after` ordered by `created_at desc, transaction_id desc`).
- Forward-fills the last known transaction balance across days; if none exists, falls back to opening balance.
- Output: one `ledger_closing_balance` per account/day.

### Daily book-vs-ledger reconciliation (`mart_daily_balance_reconciliation`)
- Joins `stg_book_balance` (book closing balance) with `int_daily_ledger_balance` (reconstructed ledger closing balance).
- Computes:
  - `difference = book_closing_balance - ledger_closing_balance`
  - `recon_status = 'match'` when absolute difference `< 0.005`, else `'mismatch'`
  - `is_book_negative = (book_closing_balance < 0)`

### Settlement candidates (`int_settlement_candidates`)
- Filters `stg_transaction` to `channel = 'card'` and `direction = 'debit'` (card purchase attempts).
- Aggregates settlements per `transaction_id` (`count`, gross/fee/net sums, min settled date).
- Computes `settlement_lag_days` between transaction date and settled date.

### Settlement reconciliation (`mart_settlement_reconciliation`)
- Classifies each card-debit attempt using rule priority:
  - `failed_not_settled`: failed transaction, no settlement
  - `failed_but_settled`: failed transaction but settlement exists
  - `missing_settlement`: successful transaction, no settlement
  - `duplicate_settlement`: more than one settlement record
  - `amount_mismatch`: settled gross differs from transaction amount
  - `late_settlement`: settlement lag > 2 days
  - `matched`: settlement lag is 1-2 days
  - `unclassified`: anything not covered above

This model is the core business artifact for detecting settlement integrity issues (missing, duplicate, late, failed-but-settled, amount mismatch).







