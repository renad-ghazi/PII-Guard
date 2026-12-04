"""
PII Scanner - Part 1
  1. Read CSVs with PySpark (inferSchema OFF, so every column is a string)
  2. Column-name rules   (guess PII from the column NAME)
  3. Regex patterns      (guess PII from the column VALUES)

Run:  python scanner_part1.py
Needs: pip install pyspark   (and Java 8/11/17 installed)
"""
import re
from pyspark.sql import SparkSession, functions as F

# ---------------------------------------------------------------
# 1. READ CSVs  (inferSchema off = everything stays a string)
# ---------------------------------------------------------------
spark = (SparkSession.builder
         .appName("pii-scanner")
         .master("local[*]")
         .getOrCreate())

FILES = {
    "customers": "customers.csv",
    "orders": "orders.csv",
}


def read_csv(path):
    df = (spark.read
          .option("header", True)
          .option("inferSchema", False)     # <-- off, as required
          .option("encoding", "UTF-8")
          .option("multiLine", False)
          .csv(path))
    # The file has a BOM (utf-8-sig). Strip it if it sticks to the first column name.
    for c in df.columns:
        clean = c.replace("\ufeff", "").strip()
        if clean != c:
            df = df.withColumnRenamed(c, clean)
    return df


tables = {name: read_csv(path) for name, path in FILES.items()}

# ---------------------------------------------------------------
# 2. COLUMN-NAME RULES
#    Each rule: (pii_type, sensitivity, regex on the lowercase column name)
#    Order matters: first match wins.
# ---------------------------------------------------------------
NAME_RULES = [
    ("national_id", "High",   r"national.?id|nat.?id|iqama|resident.?id|ssn|\bnid\b|هوية|اقامة|إقامة"),
    ("iban",        "High",   r"iban|account.?(no|num)|bank.?acc"),
    ("card",        "High",   r"card|cc.?num|pan\b|cvv"),
    ("phone",       "Medium", r"phone|mobile|\bmsisdn\b|\btel\b|whatsapp|جوال|هاتف"),
    ("email",       "Medium", r"e.?mail|البريد"),
    ("name",        "Medium", r"full.?name|first.?name|last.?name|\bname\b|الاسم"),
    ("address",     "Medium", r"address|street|\bzip\b|postal|عنوان"),
    ("birth_date",  "Medium", r"birth|dob|ميلاد"),
    ("free_text",   "Medium", r"note|comment|remark|description|memo|ملاحظ"),
]
_COMPILED_NAME_RULES = [(t, s, re.compile(p, re.IGNORECASE)) for t, s, p in NAME_RULES]


def classify_by_name(column_name):
    """Return (pii_type, sensitivity) or (None, None) if the name tells us nothing."""
    for pii_type, sensitivity, pattern in _COMPILED_NAME_RULES:
        if pattern.search(column_name):
            return pii_type, sensitivity
    return None, None


# ---------------------------------------------------------------
# 3. REGEX PATTERNS (for values; they also work INSIDE free text)
#    (?<!\d) and (?!\d) mean: not part of a longer number.
# ---------------------------------------------------------------
VALUE_PATTERNS = {
    # 05XXXXXXXX, +9665XXXXXXXX, 009665XXXXXXXX, 9665XXXXXXXX
    "phone":       r"(?<!\d)(?:\+966|00966|966|0)5\d{8}(?!\d)",
    # 10 digits, starts with 1 (citizen) or 2 (resident)
    "national_id": r"(?<!\d)[12]\d{9}(?!\d)",
    # Saudi IBAN: SA + 2 check digits + 20 letters/digits = 24 chars
    "iban":        r"(?<![A-Za-z0-9])SA\d{2}[0-9A-Z]{20}(?![A-Za-z0-9])",
    "email":       r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}",
}
_COMPILED_VALUE_PATTERNS = {k: re.compile(v) for k, v in VALUE_PATTERNS.items()}

# Arabic-Indic digits (٠١٢٣٤٥٦٧٨٩) -> normal digits, so the patterns still work
ARABIC_DIGITS = "٠١٢٣٤٥٦٧٨٩"
LATIN_DIGITS = "0123456789"


def normalize_digits(text):
    return text.translate(str.maketrans(ARABIC_DIGITS, LATIN_DIGITS))


def spark_normalized(col):
    """Same idea as normalize_digits, but for a Spark column."""
    return F.translate(col, ARABIC_DIGITS, LATIN_DIGITS)


def find_pii_in_text(text):
    """Return the list of pattern names found in one string."""
    text = normalize_digits(text)
    return [name for name, rx in _COMPILED_VALUE_PATTERNS.items() if rx.search(text)]


# ---------------------------------------------------------------
# SELF-TEST (runs without Spark data, just to prove the rules work)
# ---------------------------------------------------------------
def self_test():
    # name rules
    assert classify_by_name("national_id")[0] == "national_id"
    assert classify_by_name("Phone_Number")[0] == "phone"
    assert classify_by_name("notes")[0] == "free_text"
    assert classify_by_name("col7") == (None, None)          # the trap: name tells us nothing
    assert classify_by_name("order_amount") == (None, None)

    # value regex
    assert find_pii_in_text("0551234567") == ["phone"]
    assert find_pii_in_text("+966551234567") == ["phone"]
    assert find_pii_in_text("1012345678") == ["national_id"]
    assert find_pii_in_text("SA" + "1" * 22) == ["iban"]
    assert find_pii_in_text("a.b@test.com") == ["email"]
    assert find_pii_in_text("يرجى الاتصال - رقم بديل 0551234567") == ["phone"]  # phone inside text
    assert find_pii_in_text("٠٥٥١٢٣٤٥٦٧") == ["phone"]                          # Arabic digits
    assert find_pii_in_text("لا توجد ملاحظات") == []
    print("self-test passed")


if __name__ == "__main__":
    self_test()

    for name, df in tables.items():
        print(f"\n=== {name}: {df.count()} rows, {len(df.columns)} columns ===")
        df.printSchema()                         # all columns should say: string
        for col in df.columns:
            pii_type, level = classify_by_name(col)
            print(f"  {col:<18} name rule -> {pii_type} / {level}")

    spark.stop()
