"""
PII Scanner - Part 2
  1. Sample values in every column and measure how many match each pattern
  2. Combine name rule + value match into a confidence score
  3. Save the findings as Parquet

Run from the project root:  python spark/scanner_part2.py
"""
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType,
                               DoubleType, BooleanType, IntegerType)

# Reuse everything from Part 1 (rules, patterns, Spark session, tables)
from scanner_part1 import (spark, tables, classify_by_name,
                           VALUE_PATTERNS, spark_normalized)

SAMPLE_ROWS = 5000      # rows to sample per table
FULL_MATCH = 0.5        # at least 50% of values match -> structured PII column
FLAG_AT = 0.6           # confidence needed to flag a column
OUTPUT = "data/findings.parquet"

TYPE_LEVEL = {"national_id": "High", "iban": "High", "card": "High",
              "phone": "Medium", "email": "Medium", "name": "Medium",
              "address": "Medium", "birth_date": "Medium", "free_text": "Medium"}


def profile_column(sample, col):
    """Return (rows_checked, {pattern: pct_contains}, {pattern: pct_full_match})."""
    c = F.col(f"`{col}`")
    text = F.trim(spark_normalized(c))          # Arabic digits -> normal digits
    has_value = c.isNotNull() & (F.trim(c) != "")

    exprs = [F.sum(F.when(has_value, 1).otherwise(0)).alias("n")]
    for p, rx in VALUE_PATTERNS.items():
        exprs.append(F.sum(F.when(has_value & text.rlike(rx), 1)
                           .otherwise(0)).alias(f"has_{p}"))
        exprs.append(F.sum(F.when(has_value & text.rlike(f"^(?:{rx})$"), 1)
                           .otherwise(0)).alias(f"full_{p}"))

    r = sample.agg(*exprs).first().asDict()
    n = r["n"] or 0
    if n == 0:
        return 0, {p: 0.0 for p in VALUE_PATTERNS}, {p: 0.0 for p in VALUE_PATTERNS}
    has = {p: (r[f"has_{p}"] or 0) / n for p in VALUE_PATTERNS}
    full = {p: (r[f"full_{p}"] or 0) / n for p in VALUE_PATTERNS}
    return n, has, full


def score_column(name_type, name_level, has, full):
    """Decide what the column is and how confident we are."""
    best = max(has, key=has.get)
    has_pct, full_pct = has[best], full[best]
    name_hit = 1 if name_type else 0

    if full_pct >= FULL_MATCH:                      # clean PII column (e.g. col7)
        detected, how = best, "values"
        conf = 0.7 * has_pct + 0.3 * name_hit
    elif has_pct > 0:                               # PII hidden inside text
        detected, how = best, "hidden_in_text"
        conf = 0.8 if name_hit else 0.7
    elif name_type:                                 # only the name tells us
        detected, how = name_type, "name_only"
        conf = 0.6
    else:
        return None, "none", "None", 0.0, False, best, has_pct, full_pct

    level = TYPE_LEVEL.get(detected, name_level or "Medium")
    return detected, how, level, round(conf, 2), conf >= FLAG_AT, best, has_pct, full_pct


rows = []
for table, df in tables.items():
    sample = df.limit(SAMPLE_ROWS).cache()
    for col in sample.columns:
        n, has, full = profile_column(sample, col)
        name_type, name_level = classify_by_name(col)
        detected, how, level, conf, flagged, best, has_pct, full_pct = \
            score_column(name_type, name_level, has, full)
        rows.append({
            "table_name": table, "column_name": col,
            "detected_type": detected, "how_detected": how,
            "name_rule_type": name_type, "sensitivity": level,
            "value_match_pct": round(has_pct, 3),
            "full_match_pct": round(full_pct, 3),
            "confidence": float(conf), "flagged": bool(flagged),
            "rows_checked": int(n),
        })

# Show results
print(pd.DataFrame(rows)[["table_name", "column_name", "detected_type",
                          "how_detected", "value_match_pct",
                          "confidence", "flagged"]].to_string(index=False))

# Save as Parquet
schema = StructType([
    StructField("table_name", StringType()), StructField("column_name", StringType()),
    StructField("detected_type", StringType()), StructField("how_detected", StringType()),
    StructField("name_rule_type", StringType()), StructField("sensitivity", StringType()),
    StructField("value_match_pct", DoubleType()), StructField("full_match_pct", DoubleType()),
    StructField("confidence", DoubleType()), StructField("flagged", BooleanType()),
    StructField("rows_checked", IntegerType()),
])
data = [tuple(r[f.name] for f in schema.fields) for r in rows]
(spark.createDataFrame(data, schema).coalesce(1)
      .write.mode("overwrite").parquet(OUTPUT))
print(f"\nSaved {OUTPUT}")
spark.stop()