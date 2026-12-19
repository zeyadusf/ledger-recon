-- 01_ledger.sql : Postgres operational ledger 

CREATE SCHEMA IF NOT EXISTS ledger;
CREATE SCHEMA IF NOT EXISTS provider;

-- =========================
-- ledger schema
-- =========================

CREATE TABLE IF NOT EXISTS ledger.customer (
    id          bigint       PRIMARY KEY,
    full_name   varchar(120) NOT NULL,
    gender      char(1)      NOT NULL CHECK (gender IN ('M', 'F')),
    birth_date  date         NOT NULL,
    governorate varchar(60)  NOT NULL,
    joined_at   timestamp    NOT NULL
);

-- SCD2:
CREATE TABLE IF NOT EXISTS ledger.customer_history (
    customer_id bigint      NOT NULL REFERENCES ledger.customer (id),
    valid_from  timestamp   NOT NULL,
    valid_to    timestamp,
    segment     varchar(20) NOT NULL,
    kyc_status  varchar(20) NOT NULL,
    risk_level  varchar(10) NOT NULL,
    PRIMARY KEY (customer_id, valid_from),
    CHECK (valid_to IS NULL OR valid_to > valid_from)
);

CREATE TABLE IF NOT EXISTS ledger.account (
    id           bigint      PRIMARY KEY,
    customer_id  bigint      NOT NULL REFERENCES ledger.customer (id),
    account_type varchar(20) NOT NULL,
    currency     char(3)     NOT NULL DEFAULT 'EGP' CHECK (currency = 'EGP'),
    status       varchar(10) NOT NULL CHECK (status IN ('active', 'frozen', 'closed')),
    opened_at    timestamp   NOT NULL
);

CREATE TABLE IF NOT EXISTS ledger.merchant (
    id          bigint       PRIMARY KEY,
    name        varchar(120) NOT NULL,
    category    varchar(30)  NOT NULL CHECK (category IN (
                    'grocery', 'restaurant', 'transport', 'pharmacy',
                    'fuel', 'electronics', 'education')),
    governorate varchar(60)  NOT NULL
);

CREATE TABLE IF NOT EXISTS ledger.transaction (
    id              bigint         PRIMARY KEY,
    account_id      bigint         NOT NULL REFERENCES ledger.account (id),
    merchant_id     bigint         REFERENCES ledger.merchant (id),   -- NULL Ù„Ù„ØªØ­ÙˆÙŠÙ„Ø§Øª
    created_at      timestamp      NOT NULL,                          -- UTCØŒ Ø¨Ø§Ù„Ø«Ø§Ù†ÙŠØ©
    direction       varchar(6)     NOT NULL CHECK (direction IN ('debit', 'credit')),
    channel         varchar(20)    NOT NULL,
    amount          numeric(14, 2) NOT NULL CHECK (amount > 0),
    status          varchar(10)    NOT NULL CHECK (status IN ('success', 'failed')),
    failure_reason  varchar(30),
    balance_after   numeric(14, 2) NOT NULL,
    CHECK ((status = 'failed') = (failure_reason IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS ix_transaction_account_time
    ON ledger.transaction (account_id, created_at, id);

CREATE TABLE IF NOT EXISTS ledger.refund (
    id             bigint         PRIMARY KEY,
    transaction_id bigint         NOT NULL REFERENCES ledger.transaction (id),
    created_at     timestamp      NOT NULL,
    amount         numeric(14, 2) NOT NULL CHECK (amount > 0),
    status         varchar(10)    NOT NULL CHECK (status IN ('completed', 'failed'))
);

CREATE TABLE IF NOT EXISTS ledger.chargeback (
    id             bigint         PRIMARY KEY,
    transaction_id bigint         NOT NULL REFERENCES ledger.transaction (id),
    opened_at      timestamp      NOT NULL,
    resolved_at    timestamp,
    amount         numeric(14, 2) NOT NULL CHECK (amount > 0),
    status         varchar(12)    NOT NULL CHECK (status IN ('opened', 'under_review', 'won', 'lost')),
    CHECK ((status IN ('won', 'lost')) = (resolved_at IS NOT NULL))
);

CREATE TABLE IF NOT EXISTS ledger.book_balance (
    account_id      bigint         NOT NULL REFERENCES ledger.account (id),
    balance_date    date           NOT NULL,
    closing_balance numeric(14, 2) NOT NULL,
    PRIMARY KEY (account_id, balance_date)
);

-- =========================
-- provider schema 

CREATE TABLE IF NOT EXISTS provider.settlement (
    id             bigint         PRIMARY KEY,
    provider_ref   varchar(40)    NOT NULL UNIQUE,
    transaction_id bigint         REFERENCES ledger.transaction (id),
    gross_amount   numeric(14, 2) NOT NULL CHECK (gross_amount > 0),
    fee_amount     numeric(14, 2) NOT NULL CHECK (fee_amount >= 0),
    settled_amount numeric(14, 2) NOT NULL,
    settled_date   date           NOT NULL,
    CHECK (settled_amount = gross_amount - fee_amount)
);
