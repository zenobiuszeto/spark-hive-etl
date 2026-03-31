"""
generate_data.py
────────────────
Generates ~1 million synthetic bank account records and writes them as
CSV files to /app/data/raw/.  Designed to run BEFORE the Spark ETL job.

Output schema (raw / messy on purpose — ETL will clean it):
  account_id        str   UUID-like identifier
  customer_id       str   UUID-like identifier (customers can have >1 account)
  first_name        str   (may have leading/trailing spaces)
  last_name         str
  email             str   (some intentionally malformed)
  phone             str   (mixed formats)
  date_of_birth     str   (mixed date formats)
  account_type      str   CHECKING | SAVINGS | CREDIT | LOAN | INVESTMENT
  account_status    str   ACTIVE | INACTIVE | SUSPENDED | CLOSED | NULL
  balance           str   numeric string (some negative, some null)
  credit_limit      str   numeric (relevant for CREDIT accounts)
  open_date         str   ISO date
  last_transaction  str   ISO datetime (some null)
  country           str   ISO-2 code
  state             str   US state abbreviation (or blank for non-US)
  city              str
  zip_code          str
  risk_score        str   1-100 (some null, some out-of-range)
  kyc_verified      str   true/false (some null, some typos)
  currency          str   USD | EUR | GBP | CAD | AUD
"""

import csv
import os
import random
import sys
import uuid
from datetime import datetime, timedelta

# ── Faker is optional; we use it if available else fall back to pure random ──
try:
    from faker import Faker
    _USE_FAKER = True
    fake = Faker("en_US")
    Faker.seed(42)
except ImportError:
    _USE_FAKER = False

random.seed(42)

# ── Config ───────────────────────────────────────────────────────────────────
NUM_ACCOUNTS    = int(os.getenv("ETL_NUM_ACCOUNTS", "1_000_000"))
OUTPUT_DIR      = os.getenv("ETL_RAW_DATA_DIR", "/app/data/raw")
CHUNK_SIZE      = 100_000          # rows per CSV file
DIRTY_RATE      = 0.05             # ~5% intentionally dirty records

ACCOUNT_TYPES   = ["CHECKING", "SAVINGS", "CREDIT", "LOAN", "INVESTMENT"]
ACCOUNT_STATUSES = ["ACTIVE", "ACTIVE", "ACTIVE", "INACTIVE", "SUSPENDED", "CLOSED", None]
CURRENCIES      = ["USD", "USD", "USD", "EUR", "GBP", "CAD", "AUD"]
COUNTRIES       = ["US", "US", "US", "CA", "GB", "AU", "DE", "FR", "IN", "MX"]
US_STATES       = [
    "AL","AK","AZ","AR","CA","CO","CT","DE","FL","GA","HI","ID","IL","IN","IA",
    "KS","KY","LA","ME","MD","MA","MI","MN","MS","MO","MT","NE","NV","NH","NJ",
    "NM","NY","NC","ND","OH","OK","OR","PA","RI","SC","SD","TN","TX","UT","VT",
    "VA","WA","WV","WI","WY",
]

# ── Helpers ──────────────────────────────────────────────────────────────────

def _random_date(start_year=1950, end_year=2003) -> str:
    start = datetime(start_year, 1, 1)
    end   = datetime(end_year, 12, 31)
    delta = (end - start).days
    d = start + timedelta(days=random.randint(0, delta))
    # Mix date formats intentionally
    fmt = random.choice(["%Y-%m-%d", "%m/%d/%Y", "%d-%m-%Y", "%Y%m%d"])
    return d.strftime(fmt)


def _random_account_date(start_year=2000, end_year=2025) -> str:
    start = datetime(start_year, 1, 1)
    end   = datetime(end_year, 12, 31)
    delta = (end - start).days
    d = start + timedelta(days=random.randint(0, delta))
    return d.strftime("%Y-%m-%d")


def _random_transaction_ts(open_date_str: str) -> str | None:
    if random.random() < 0.08:
        return None
    try:
        open_dt = datetime.strptime(open_date_str, "%Y-%m-%d")
    except ValueError:
        open_dt = datetime(2010, 1, 1)
    delta = (datetime(2025, 12, 31) - open_dt).days
    if delta <= 0:
        return None
    d = open_dt + timedelta(days=random.randint(0, delta))
    return d.strftime("%Y-%m-%dT%H:%M:%S")


def _random_email(first: str, last: str) -> str:
    domains = ["gmail.com", "yahoo.com", "outlook.com", "hotmail.com",
               "example.com", "test.org", "mail.net"]
    email = f"{first.lower()}.{last.lower()}@{random.choice(domains)}"
    # Occasionally produce malformed emails
    if random.random() < DIRTY_RATE:
        email = random.choice([
            email.replace("@", ""),           # missing @
            email + "..",                      # trailing dots
            f"{first}@",                       # incomplete
            "  " + email + "  ",              # extra spaces
        ])
    return email


def _random_phone() -> str:
    area = random.randint(200, 999)
    mid  = random.randint(200, 999)
    end  = random.randint(1000, 9999)
    fmt  = random.choice([
        f"({area}) {mid}-{end}",
        f"{area}-{mid}-{end}",
        f"{area}{mid}{end}",
        f"+1{area}{mid}{end}",
    ])
    return fmt


def _random_balance(account_type: str) -> str | None:
    if random.random() < DIRTY_RATE / 2:
        return None
    if account_type in ("CREDIT", "LOAN"):
        bal = round(random.uniform(-50_000, 5_000), 2)
    elif account_type == "INVESTMENT":
        bal = round(random.uniform(0, 500_000), 2)
    else:
        bal = round(random.uniform(-500, 200_000), 2)
    # Occasionally add currency symbol or commas (dirty)
    if random.random() < DIRTY_RATE:
        return f"${bal:,.2f}"
    return str(bal)


def _random_credit_limit(account_type: str) -> str | None:
    if account_type == "CREDIT":
        return str(random.choice([500, 1000, 2500, 5000, 10000, 25000, 50000]))
    if random.random() < 0.02:  # occasional spurious value
        return str(random.randint(0, 100))
    return None


def _random_risk_score() -> str | None:
    if random.random() < DIRTY_RATE:
        return random.choice([None, "-5", "150", "N/A", "n/a"])
    return str(random.randint(1, 100))


def _random_kyc() -> str | None:
    if random.random() < DIRTY_RATE:
        return random.choice([None, "yes", "no", "TRUE", "FALSE", "1", "0"])
    return random.choice(["true", "false"])


def _faker_name() -> tuple[str, str]:
    if _USE_FAKER:
        # Occasionally add dirty whitespace
        first = fake.first_name()
        last  = fake.last_name()
    else:
        firsts = ["James","Mary","John","Patricia","Robert","Jennifer","Michael",
                  "Linda","William","Barbara","David","Susan","Richard","Jessica",
                  "Joseph","Sarah","Thomas","Karen","Charles","Lisa"]
        lasts  = ["Smith","Johnson","Williams","Brown","Jones","Garcia","Miller",
                  "Davis","Wilson","Moore","Taylor","Anderson","Thomas","Jackson",
                  "White","Harris","Martin","Thompson","Young","Robinson"]
        first = random.choice(firsts)
        last  = random.choice(lasts)
    if random.random() < DIRTY_RATE:
        first = "  " + first + "  "
    return first, last


def _faker_city(country: str) -> str:
    if _USE_FAKER and country == "US":
        return fake.city()
    cities = ["New York","Los Angeles","Chicago","Houston","Phoenix","Philadelphia",
              "San Antonio","San Diego","Dallas","San Jose","Austin","Jacksonville",
              "Toronto","London","Sydney","Berlin","Paris","Mumbai","Mexico City"]
    return random.choice(cities)


def _faker_zip(country: str) -> str:
    if country == "US":
        return f"{random.randint(10000, 99999):05d}"
    return str(random.randint(10000, 99999))


# ── Main generator ────────────────────────────────────────────────────────────

def generate_accounts(num_accounts: int = NUM_ACCOUNTS) -> None:
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    # Pool of customer IDs (customers own multiple accounts)
    num_customers = int(num_accounts * 0.7)
    customer_pool = [str(uuid.uuid4()) for _ in range(num_customers)]

    fieldnames = [
        "account_id", "customer_id", "first_name", "last_name", "email",
        "phone", "date_of_birth", "account_type", "account_status", "balance",
        "credit_limit", "open_date", "last_transaction", "country", "state",
        "city", "zip_code", "risk_score", "kyc_verified", "currency",
    ]

    chunk_num   = 0
    rows_written = 0
    writer      = None
    f_out       = None

    def _open_new_chunk():
        nonlocal writer, f_out, chunk_num
        if f_out:
            f_out.close()
        chunk_num += 1
        path = os.path.join(OUTPUT_DIR, f"accounts_part_{chunk_num:04d}.csv")
        f_out  = open(path, "w", newline="", encoding="utf-8")
        writer = csv.DictWriter(f_out, fieldnames=fieldnames)
        writer.writeheader()
        return path

    _open_new_chunk()
    print(f"[generator] Writing {num_accounts:,} accounts to {OUTPUT_DIR} "
          f"in chunks of {CHUNK_SIZE:,} ...")

    for i in range(num_accounts):
        if i > 0 and i % CHUNK_SIZE == 0:
            p = _open_new_chunk()
            pct = i / num_accounts * 100
            print(f"  [{pct:5.1f}%] chunk {chunk_num} → {p}")

        country      = random.choice(COUNTRIES)
        state        = random.choice(US_STATES) if country == "US" else ""
        acct_type    = random.choice(ACCOUNT_TYPES)
        acct_status  = random.choice(ACCOUNT_STATUSES)
        open_date    = _random_account_date()
        first, last  = _faker_name()

        row = {
            "account_id":       str(uuid.uuid4()),
            "customer_id":      random.choice(customer_pool),
            "first_name":       first,
            "last_name":        last,
            "email":            _random_email(first.strip(), last.strip()),
            "phone":            _random_phone(),
            "date_of_birth":    _random_date(),
            "account_type":     acct_type,
            "account_status":   acct_status,
            "balance":          _random_balance(acct_type),
            "credit_limit":     _random_credit_limit(acct_type),
            "open_date":        open_date,
            "last_transaction": _random_transaction_ts(open_date),
            "country":          country,
            "state":            state,
            "city":             _faker_city(country),
            "zip_code":         _faker_zip(country),
            "risk_score":       _random_risk_score(),
            "kyc_verified":     _random_kyc(),
            "currency":         random.choice(CURRENCIES),
        }
        writer.writerow(row)
        rows_written += 1

    if f_out:
        f_out.close()

    print(f"[generator] Done — {rows_written:,} rows in {chunk_num} files.")


if __name__ == "__main__":
    n = int(sys.argv[1]) if len(sys.argv) > 1 else NUM_ACCOUNTS
    generate_accounts(n)
