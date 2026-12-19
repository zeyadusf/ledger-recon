"""
generate.py
Generates ledger data as CSV files with a fixed seed.
Output: data/raw/*.csv
"""
import calendar
import csv
import itertools
import math
import random
import sys
from array import array
from bisect import bisect_left
from datetime import date, datetime, timedelta
from pathlib import Path

from faker import Faker

# ---------- Config ----------
SEED = 42
OUT_DIR = Path(__file__).resolve().parent / "data" / "raw"
START = datetime(2024, 1, 1)
END = datetime(2025, 12, 31, 23, 59, 59)
N_DAYS = (END.date() - START.date()).days + 1
N_CUSTOMERS = 5000
N_MERCHANTS = 500
TX_PER_ACCOUNT_MONTH = 8
FAIL_RATE = 0.06
REFUND_RATE = 0.025
CHARGEBACK_RATE = 0.003
ERROR_RATE = 0.005
SECOND_ACCOUNT_RATE = 0.10
SALARY_RATE = 0.70
FROZEN_RATE = 0.005
SIGMA = 0.6
FEE_RATE = 0.015
PROGRESS_EVERY = 500

rng = random.Random(SEED)
fake = Faker("ar_EG")
Faker.seed(SEED)

GOVERNORATES = [
    ("Cairo", 22), ("Giza", 14), ("Alexandria", 10), ("Dakahlia", 8),
    ("Sharqia", 8), ("Qalyubia", 6), ("Beheira", 5), ("Minya", 5),
    ("Asyut", 4), ("Gharbia", 5), ("Aswan", 2), ("Suez", 2),
    ("Ismailia", 2), ("Port Said", 1), ("Fayoum", 3), ("Beni Suef", 3),
    ("Sohag", 4), ("Qena", 3),
]
GOV_NAMES = [g for g, _ in GOVERNORATES]
GOV_W = [w for _, w in GOVERNORATES]

CATEGORY_RANGES = {
    "grocery": (30, 250, 2000),
    "restaurant": (60, 220, 1200),
    "transport": (10, 25, 200),
    "pharmacy": (25, 120, 1500),
    "fuel": (200, 600, 1200),
    "electronics": (300, 4000, 25000),
    "education": (300, 3000, 15000),
}
CATEGORY_W = {"grocery": 25, "restaurant": 20, "transport": 20, "pharmacy": 10,
              "fuel": 10, "electronics": 8, "education": 7}
CATS = list(CATEGORY_RANGES)
CAT_W = [CATEGORY_W[c] for c in CATS]

HOUR_W = [0.3, 0.1, 0.1, 0.1, 0.1, 0.2, 0.6, 0.9, 1.0, 1.0, 1.0, 1.2,
          1.6, 1.6, 1.1, 1.0, 1.0, 1.1, 1.2, 1.2, 1.2, 1.5, 1.5, 0.6]
FAIL_REASONS = ["wrong_pin", "timeout", "limit_exceeded", "card_declined"]
FAIL_REASON_W = [35, 30, 20, 15]
ERROR_TYPES = ["duplicate_posting", "missing_posting", "amount_mismatch",
               "late_posting", "settlement_gap"]


# ---------- Helpers ----------
def log(msg):
    print(msg, flush=True)


def poisson(lam):
    limit, k, p = math.exp(-lam), 0, 1.0
    while True:
        p *= rng.random()
        if p <= limit:
            return k
        k += 1


def lognorm(median, sigma, lo, hi):
    mu = math.log(median)
    for _ in range(100):
        x = rng.lognormvariate(mu, sigma)
        if lo <= x <= hi:
            return round(x, 2)
    return float(median)


def month_iter():
    y, m = START.year, START.month
    while (y, m) <= (END.year, END.month):
        yield y, m
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def new_event(keys, **kw):
    e = {"key": next(keys), "kind": "orig", "status": None, "reason": None,
         "planned_fail": False, "merchant": None, "balance_after": None}
    e.update(kw)
    return e


def write(name, header, rows):
    with open(OUT_DIR / f"{name}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


# ---------- Customers, accounts, merchants ----------
def build_customers():
    customers, histories, accounts, meta = [], [], [], {}
    acc_id = 0
    for cid in range(1, N_CUSTOMERS + 1):
        gender = rng.choice(["M", "F"])
        name = fake.name_male() if gender == "M" else fake.name_female()
        birth = date(1950, 1, 1) + timedelta(days=rng.randint(0, 50 * 365))
        gov = rng.choices(GOV_NAMES, GOV_W)[0]
        joined = START - timedelta(days=rng.randint(30, 3000))
        customers.append([cid, name, gender, birth, gov, joined])

        seg = rng.choices(["mass", "affluent", "premium"], [80, 15, 5])[0]
        kyc = rng.choices(["verified", "pending"], [95, 5])[0]
        risk = rng.choices(["low", "medium", "high"], [70, 25, 5])[0]
        if rng.random() < 0.15:
            change = START + timedelta(days=rng.randint(30, 700))
            histories.append([cid, joined, change, seg, kyc, risk])
            seg = rng.choices(["mass", "affluent", "premium"], [50, 35, 15])[0]
            kyc = rng.choices(["verified", "pending"], [80, 20])[0]
            risk = rng.choices(["low", "medium", "high"], [60, 30, 10])[0]
            histories.append([cid, change, None, seg, kyc, risk])
        else:
            histories.append([cid, joined, None, seg, kyc, risk])

        for _ in range(2 if rng.random() < SECOND_ACCOUNT_RATE else 1):
            acc_id += 1
            status = "frozen" if rng.random() < FROZEN_RATE else "active"
            acc_type = rng.choices(["current", "savings"], [70, 30])[0]
            accounts.append([acc_id, cid, acc_type, "EGP", status, joined])
            meta[acc_id] = {
                "opening": lognorm(3000, 1.0, 500, 20000),
                "salary": lognorm(7000, 0.5, 3000, 40000) if rng.random() < SALARY_RATE else None,
                "frozen": status == "frozen",
            }
        if cid % 1000 == 0:
            log(f"  customers built: {cid}/{N_CUSTOMERS}")
    return customers, histories, accounts, meta


def build_merchants():
    rows = []
    for mid in range(1, N_MERCHANTS + 1):
        cat = rng.choices(CATS, CAT_W)[0]
        gov = rng.choices(GOV_NAMES, GOV_W)[0]
        rows.append([mid, fake.company(), cat, gov])
    return rows


# ---------- Transaction generation ----------
def gen_events(acc_id, m, by_cat, keys):
    events = []
    if m["frozen"]:
        return events
    activity = rng.lognormvariate(-0.125, 0.5)

    for y, mo in month_iter():
        last = calendar.monthrange(y, mo)[1]
        day_w = [1.4 if (d >= 26 or d <= 5) else 1.0 for d in range(1, last + 1)]
        for _ in range(poisson(TX_PER_ACCOUNT_MONTH * activity)):
            day = rng.choices(range(1, last + 1), day_w)[0]
            ts = datetime(y, mo, day, rng.choices(range(24), HOUR_W)[0],
                          rng.randint(0, 59), rng.randint(0, 59))
            planned_fail = rng.random() < FAIL_RATE
            reason = rng.choices(FAIL_REASONS, FAIL_REASON_W)[0] if planned_fail else None
            r = rng.random()
            if r < 0.80:
                cat = rng.choices(CATS, CAT_W)[0]
                lo, med, hi = CATEGORY_RANGES[cat]
                events.append(new_event(
                    keys, acc=acc_id, merchant=rng.choice(by_cat[cat]), ts=ts,
                    direction="debit", channel="card",
                    amount=lognorm(med, SIGMA, lo, hi),
                    planned_fail=planned_fail, reason=reason))
            elif r < 0.90:
                events.append(new_event(
                    keys, acc=acc_id, ts=ts, direction="debit", channel="transfer",
                    amount=lognorm(1000, SIGMA, 100, 10000),
                    planned_fail=planned_fail, reason=reason))
            else:
                events.append(new_event(
                    keys, acc=acc_id, ts=ts, direction="credit", channel="transfer",
                    amount=lognorm(1000, SIGMA, 100, 10000)))

        if m["salary"] is not None:
            ts = datetime(y, mo, rng.randint(25, 28), 9, 0, 0)
            events.append(new_event(
                keys, acc=acc_id, ts=ts, direction="credit", channel="payroll",
                amount=round(m["salary"] * rng.uniform(0.97, 1.03), 2)))
    return events


# ---------- Pass 1: statuses ----------
def decide_statuses(events, opening):
    balance = opening
    for e in sorted(events, key=lambda e: (e["ts"], e["key"])):
        if e["direction"] == "credit":
            balance = round(balance + e["amount"], 2)
            e["status"] = "success"
        elif e["planned_fail"] or balance < e["amount"]:
            e["status"] = "failed"
            if not e["planned_fail"]:
                e["reason"] = "insufficient_funds"
        else:
            balance = round(balance - e["amount"], 2)
            e["status"] = "success"


# ---------- Refunds and chargebacks ----------
def make_refunds(events, keys):
    refunds, credits = [], []
    for e in events:
        if (e["kind"] != "orig" or e["status"] != "success"
                or e["direction"] != "debit" or e["merchant"] is None):
            continue
        if rng.random() < REFUND_RATE:
            rts = e["ts"] + timedelta(days=rng.randint(1, 14), hours=rng.randint(0, 23))
            if rts > END:
                continue
            ramt = e["amount"] if rng.random() < 0.6 else round(e["amount"] * rng.uniform(0.3, 0.9), 2)
            ok = rng.random() < 0.95
            refunds.append({"orig": e["key"], "ts": rts, "amount": ramt,
                            "status": "completed" if ok else "failed"})
            if ok:
                credits.append(new_event(
                    keys, acc=e["acc"], merchant=e["merchant"], ts=rts,
                    direction="credit", channel="refund", amount=ramt,
                    kind="refund", status="success"))
    return refunds, credits


def make_chargebacks(events):
    cbs = []
    for e in events:
        if (e["kind"] != "orig" or e["status"] != "success"
                or e["direction"] != "debit" or e["merchant"] is None):
            continue
        if rng.random() < CHARGEBACK_RATE:
            opened = e["ts"] + timedelta(days=rng.randint(3, 20))
            if opened > END:
                continue
            if rng.random() < 0.6:
                resolved = opened + timedelta(days=rng.randint(15, 60))
                if resolved <= END:
                    cbs.append({"orig": e["key"], "opened": opened, "resolved": resolved,
                                "amount": e["amount"], "status": rng.choice(["won", "lost"])})
                    continue
            cbs.append({"orig": e["key"], "opened": opened, "resolved": None,
                        "amount": e["amount"],
                        "status": rng.choices(["opened", "under_review"], [60, 40])[0]})
    return cbs


# ---------- Pass 2: running balance ----------
def final_balances(events, opening):
    events.sort(key=lambda e: (e["ts"], e["key"]))
    balance = opening
    times, balances = [], []
    for e in events:
        if e["status"] == "success":
            delta = e["amount"] if e["direction"] == "credit" else -e["amount"]
            balance = round(balance + delta, 2)
        e["balance_after"] = balance
        times.append(e["ts"])
        balances.append(balance)
    return times, balances


def daily_closings(opening, times, balances):
    out = []
    for d in range(N_DAYS):
        cutoff = START + timedelta(days=d + 1)
        idx = bisect_left(times, cutoff) - 1
        out.append(balances[idx] if idx >= 0 else opening)
    return out


# ---------- Main ----------
def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    log("[1/6] Building customers, accounts and merchants")
    customers, histories, accounts, meta = build_customers()
    merchants = build_merchants()
    by_cat = {}
    for mid, _, cat, _ in merchants:
        by_cat.setdefault(cat, []).append(mid)
    log(f"      customers={len(customers)} accounts={len(accounts)} merchants={len(merchants)}")

    log("[2/6] Generating transactions per account")
    keys = itertools.count(1)
    events_all, refunds, chargebacks = [], [], []
    book_vals = array("d")
    total_accounts = len(accounts)

    for i, row in enumerate(accounts, start=1):
        acc_id = row[0]
        m = meta[acc_id]
        events = gen_events(acc_id, m, by_cat, keys)
        decide_statuses(events, m["opening"])
        new_refunds, credits = make_refunds(events, keys)
        events.extend(credits)
        chargebacks.extend(make_chargebacks(events))
        times, balances = final_balances(events, m["opening"])
        book_vals.extend(daily_closings(m["opening"], times, balances))
        refunds.extend(new_refunds)
        events_all.extend(events)
        if i % PROGRESS_EVERY == 0 or i == total_accounts:
            pct = i / total_accounts * 100
            log(f"      accounts processed: {i}/{total_accounts} ({pct:.0f}%) "
                f"| events so far: {len(events_all)}")

    log("[3/6] Assigning transaction ids and building settlements")
    events_all.sort(key=lambda e: (e["ts"], e["key"]))
    key_to_id = {e["key"]: i for i, e in enumerate(events_all, start=1)}

    settlements, failed_info = [], []
    for e in events_all:
        if e["kind"] != "orig" or e["direction"] != "debit" or e["merchant"] is None:
            continue
        tid = key_to_id[e["key"]]
        if e["status"] == "success":
            sid = len(settlements) + 1
            gross = e["amount"]
            fee = round(gross * FEE_RATE, 2)
            settlements.append({
                "id": sid, "provider_ref": f"PRV{sid:09d}", "transaction_id": tid,
                "gross_amount": gross, "fee_amount": fee,
                "settled_amount": round(gross - fee, 2),
                "settled_date": e["ts"].date() + timedelta(days=rng.randint(1, 2))})
        else:
            failed_info.append((tid, e["amount"], e["ts"].date()))
    log(f"      settlements={len(settlements)} failed_attempts={len(failed_info)}")

    log("[4/6] Injecting known errors")
    errors = []
    n_per = max(1, int(len(settlements) * ERROR_RATE) // len(ERROR_TYPES))
    used = set()
    orig = list(settlements)

    def pick(pool, n):
        cand = [s for s in pool if s["id"] not in used]
        chosen = rng.sample(cand, min(n, len(cand)))
        used.update(s["id"] for s in chosen)
        return chosen

    next_sid = max(s["id"] for s in settlements) + 1

    log("      - duplicate_posting")
    for s in pick(orig, n_per):
        settlements.append({**s, "id": next_sid, "provider_ref": s["provider_ref"] + "-DUP"})
        errors.append(("duplicate_posting", "provider.settlement", next_sid))
        next_sid += 1

    log("      - missing_posting")
    removed = pick(orig, n_per)
    removed_ids = {s["id"] for s in removed}
    errors += [("missing_posting", "ledger.transaction", s["transaction_id"]) for s in removed]
    settlements = [s for s in settlements if s["id"] not in removed_ids]

    log("      - late_posting")
    for s in pick(orig, n_per):
        s["settled_date"] += timedelta(days=1)
        errors.append(("late_posting", "provider.settlement", s["id"]))

    log("      - settlement_gap")
    for tid, amt, d in rng.sample(failed_info, min(n_per, len(failed_info))):
        fee = round(amt * FEE_RATE, 2)
        settlements.append({
            "id": next_sid, "provider_ref": f"PRV{next_sid:09d}", "transaction_id": tid,
            "gross_amount": amt, "fee_amount": fee,
            "settled_amount": round(amt - fee, 2), "settled_date": d})
        errors.append(("settlement_gap", "provider.settlement", next_sid))
        next_sid += 1

    log("      - amount_mismatch")
    for idx in rng.sample(range(len(book_vals)), n_per):
        delta = round(rng.choice([-1, 1]) * rng.uniform(50, 500), 2)
        book_vals[idx] = round(book_vals[idx] + delta, 2)
        acc = idx // N_DAYS + 1
        day = START.date() + timedelta(days=idx % N_DAYS)
        errors.append(("amount_mismatch", "ledger.book_balance", f"{acc}|{day}"))
    log(f"      injected_errors={len(errors)}")

    log("[5/6] Preparing rows")
    tx_rows = [[i, e["acc"], e["merchant"], e["ts"], e["direction"], e["channel"],
                e["amount"], e["status"], e["reason"] or "", e["balance_after"]]
               for i, e in enumerate(events_all, start=1)]
    refund_rows = [[i, key_to_id[r["orig"]], r["ts"], r["amount"], r["status"]]
                   for i, r in enumerate(refunds, start=1)]
    cb_rows = [[i, key_to_id[c["orig"]], c["opened"], c["resolved"], c["amount"], c["status"]]
               for i, c in enumerate(chargebacks, start=1)]
    settlement_rows = [[s["id"], s["provider_ref"], s["transaction_id"], s["gross_amount"],
                        s["fee_amount"], s["settled_amount"], s["settled_date"]]
                       for s in settlements]

    log("[6/6] Writing CSV files")
    write("customer", ["id", "full_name", "gender", "birth_date", "governorate", "joined_at"], customers)
    log("      customer.csv done")
    write("customer_history", ["customer_id", "valid_from", "valid_to", "segment", "kyc_status", "risk_level"], histories)
    log("      customer_history.csv done")
    write("account", ["id", "customer_id", "account_type", "currency", "status", "opened_at"], accounts)
    log("      account.csv done")
    write("merchant", ["id", "name", "category", "governorate"], merchants)
    log("      merchant.csv done")
    write("transaction", ["id", "account_id", "merchant_id", "created_at", "direction", "channel",
                          "amount", "status", "failure_reason", "balance_after"], tx_rows)
    log(f"      transaction.csv done ({len(tx_rows)} rows)")
    write("refund", ["id", "transaction_id", "created_at", "amount", "status"], refund_rows)
    log("      refund.csv done")
    write("chargeback", ["id", "transaction_id", "opened_at", "resolved_at", "amount", "status"], cb_rows)
    log("      chargeback.csv done")
    write("settlement", ["id", "provider_ref", "transaction_id", "gross_amount",
                         "fee_amount", "settled_amount", "settled_date"], settlement_rows)
    log("      settlement.csv done")
    write("injected_error", ["error_type", "table_name", "row_id"], errors)
    log("      injected_error.csv done")

    days = [START.date() + timedelta(days=i) for i in range(N_DAYS)]
    with open(OUT_DIR / "book_balance.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["account_id", "balance_date", "closing_balance"])
        for idx, val in enumerate(book_vals):
            w.writerow([idx // N_DAYS + 1, days[idx % N_DAYS], f"{val:.2f}"])
    log(f"      book_balance.csv done ({len(book_vals)} rows)")

    log("DONE")


if __name__ == "__main__":
    main()