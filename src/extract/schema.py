import pyarrow as pa


def F(name: str, typ: pa.DataType, nullable: bool = False) -> pa.Field:
    return pa.field(name, typ, nullable=nullable)


TS = pa.timestamp("us")
DEC = pa.decimal128(14, 2)
I64 = pa.int64()
STR = pa.string()
DATE = pa.date32()

TABLES: dict[str, pa.Schema] = {
    "ledger.customer": pa.schema([
        F("id", I64),
        F("full_name", STR),
        F("gender", STR),
        F("birth_date", DATE),
        F("governorate", STR),
        F("joined_at", TS),
    ]),
    "ledger.customer_history": pa.schema([
        F("customer_id", I64),
        F("valid_from", TS),
        F("valid_to", TS, nullable=True),
        F("segment", STR),
        F("kyc_status", STR),
        F("risk_level", STR),
    ]),
    "ledger.account": pa.schema([
        F("id", I64),
        F("customer_id", I64),
        F("account_type", STR),
        F("currency", STR),
        F("status", STR),
        F("opened_at", TS),
    ]),
    "ledger.merchant": pa.schema([
        F("id", I64),
        F("name", STR),
        F("category", STR),
        F("governorate", STR),
    ]),
    "ledger.transaction": pa.schema([
        F("id", I64),
        F("account_id", I64),
        F("merchant_id", I64, nullable=True),
        F("created_at", TS),
        F("direction", STR),
        F("channel", STR),
        F("amount", DEC),
        F("status", STR),
        F("failure_reason", STR, nullable=True),
        F("balance_after", DEC),
    ]),
    "ledger.refund": pa.schema([
        F("id", I64),
        F("transaction_id", I64),
        F("created_at", TS),
        F("amount", DEC),
        F("status", STR),
    ]),
    "ledger.chargeback": pa.schema([
        F("id", I64),
        F("transaction_id", I64),
        F("opened_at", TS),
        F("resolved_at", TS, nullable=True),
        F("amount", DEC),
        F("status", STR),
    ]),
    "ledger.book_balance": pa.schema([
        F("account_id", I64),
        F("balance_date", DATE),
        F("closing_balance", DEC),
    ]),
    "provider.settlement": pa.schema([
        F("id", I64),
        F("provider_ref", STR),
        F("transaction_id", I64, nullable=True),
        F("gross_amount", DEC),
        F("fee_amount", DEC),
        F("settled_amount", DEC),
        F("settled_date", DATE),
    ]),
}