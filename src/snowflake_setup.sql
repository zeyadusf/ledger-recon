-- ---------------------------------------------------------------------
-- 1) Warehouse: compute only, stores no data.
-- ---------------------------------------------------------------------
CREATE WAREHOUSE IF NOT EXISTS LEDGER_WH
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND   = 60
  AUTO_RESUME    = TRUE;


-- ---------------------------------------------------------------------
-- 2) Database, schema, file format, stage.
-- ---------------------------------------------------------------------
CREATE DATABASE IF NOT EXISTS LEDGER_RECON;
CREATE SCHEMA   IF NOT EXISTS LEDGER_RECON.RAW;

-- Tells Snowflake that the uploaded files are Parquet.
CREATE FILE FORMAT IF NOT EXISTS LEDGER_RECON.RAW.PARQUET_FMT
  TYPE = PARQUET;

-- Temporary file area used by PUT before COPY INTO.
CREATE STAGE IF NOT EXISTS LEDGER_RECON.RAW.EXTRACT_STAGE
  FILE_FORMAT = LEDGER_RECON.RAW.PARQUET_FMT;


-- ---------------------------------------------------------------------
-- 3) Session context used by the loader.
-- ---------------------------------------------------------------------
USE WAREHOUSE LEDGER_WH;
USE DATABASE  LEDGER_RECON;
USE SCHEMA    RAW;


-- ---------------------------------------------------------------------
-- 4) OPTIONAL: dedicated loader user (run as ACCOUNTADMIN).
--    Replace the placeholder with a strong password in a password
--    manager, then put it in .env. Do NOT commit the real value.
-- ---------------------------------------------------------------------
-- USE ROLE ACCOUNTADMIN;
--
-- CREATE USER IF NOT EXISTS LEDGER_LOADER
--   PASSWORD          = '<REPLACE_WITH_STRONG_PASSWORD>'
--   DEFAULT_ROLE      = SYSADMIN
--   DEFAULT_WAREHOUSE = LEDGER_WH
--   MUST_CHANGE_PASSWORD = FALSE;
--
-- GRANT ROLE SYSADMIN TO USER LEDGER_LOADER;
--
-- SHOW USERS LIKE 'LEDGER_LOADER';


-- ---------------------------------------------------------------------
-- 5) Verification: run after load.py.
-- ---------------------------------------------------------------------

-- Row counts per RAW table (compare with extract output).
SELECT 'RAW_CUSTOMER'         AS tbl, COUNT(*) AS n FROM LEDGER_RECON.RAW.RAW_CUSTOMER
UNION ALL SELECT 'RAW_CUSTOMER_HISTORY', COUNT(*) FROM LEDGER_RECON.RAW.RAW_CUSTOMER_HISTORY
UNION ALL SELECT 'RAW_ACCOUNT',          COUNT(*) FROM LEDGER_RECON.RAW.RAW_ACCOUNT
UNION ALL SELECT 'RAW_MERCHANT',         COUNT(*) FROM LEDGER_RECON.RAW.RAW_MERCHANT
UNION ALL SELECT 'RAW_TRANSACTION',      COUNT(*) FROM LEDGER_RECON.RAW.RAW_TRANSACTION
UNION ALL SELECT 'RAW_REFUND',           COUNT(*) FROM LEDGER_RECON.RAW.RAW_REFUND
UNION ALL SELECT 'RAW_CHARGEBACK',       COUNT(*) FROM LEDGER_RECON.RAW.RAW_CHARGEBACK
UNION ALL SELECT 'RAW_BOOK_BALANCE',     COUNT(*) FROM LEDGER_RECON.RAW.RAW_BOOK_BALANCE
UNION ALL SELECT 'RAW_SETTLEMENT',       COUNT(*) FROM LEDGER_RECON.RAW.RAW_SETTLEMENT;

-- One row per run date means no duplicate loads.
SELECT extract_date, COUNT(*) AS n
FROM LEDGER_RECON.RAW.RAW_TRANSACTION
GROUP BY extract_date
ORDER BY extract_date;