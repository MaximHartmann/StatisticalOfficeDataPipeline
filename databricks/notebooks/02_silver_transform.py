# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver – Clean & conform
# MAGIC
# MAGIC Turns the heterogeneous GENESIS flat files from bronze into **one conformed, typed observation table** plus dimensions.
# MAGIC
# MAGIC | Table | Grain / content |
# MAGIC |---|---|
# MAGIC | `silver_tables.fact_observation` | one row per *table × indicator × state × extra dimensions × year* with a numeric `value` |
# MAGIC | `silver_tables.dim_state` | 16 Bundesländer + Deutschland, abbreviation, region type, capital, ISO code |
# MAGIC | `silver_tables.dim_indicator` | indicator code, label, unit, topic, source table |
# MAGIC
# MAGIC **Cleaning rules**
# MAGIC * German decimals (`891,02`) → `double`; GENESIS special characters (`-`, `.`, `...`, `x`, `/`) → `NULL`, original kept in `value_flag`
# MAGIC * Time: `JAHR` → year; `STAG` (reference date) → year of the date, **01.01.YYYY is aligned to YYYY-1** (stock at year start = stock at end of previous year); `JAHRZR` (e.g. `2021-P2Y` = 2021/23) → end year of the period
# MAGIC * State dimension (`DLAND`) is detected per table; national totals become state code `DG`

# COMMAND ----------

from functools import reduce
from pyspark.sql import functions as F, DataFrame

CATALOG = "workspace"
BRONZE, SILVER = f"{CATALOG}.bronze_tables", f"{CATALOG}.silver_tables"

catalog = spark.table(f"{BRONZE}.genesis_table_catalog").collect()
topic_of = {r.table_code: r.topic for r in catalog}
print(f"{len(catalog)} bronze tables registered")

# COMMAND ----------

def conform(code: str) -> DataFrame:
    df = spark.table(f"{BRONZE}.genesis_{code.replace('-', '_')}")
    n_vars = sorted(int(c[3]) for c in df.columns if c.startswith("var") and c.endswith("_attr_code"))
    first = df.first()

    # which varN holds the federal state?
    state_n = next((n for n in n_vars if first[f"var{n}_code"] in ("DLAND", "DINSG")), None)
    other = [n for n in n_vars if n != state_n]
    if len(other) > 3:
        raise ValueError(f"{code}: more than 3 non-state dimensions not supported")

    def dim(i):
        if i < len(other):
            n = other[i]
            return [F.col(f"var{n}_code").alias(f"dim{i+1}_name_code"),
                    F.col(f"var{n}_label").alias(f"dim{i+1}_name"),
                    F.coalesce(F.nullif(F.col(f"var{n}_attr_code"), F.lit("")), F.lit("TOTAL")).alias(f"dim{i+1}_code"),
                    F.col(f"var{n}_attr_label").alias(f"dim{i+1}_label")]
        return [F.lit(None).cast("string").alias(f"dim{i+1}_name_code"), F.lit(None).cast("string").alias(f"dim{i+1}_name"),
                F.lit("TOTAL").alias(f"dim{i+1}_code"), F.lit(None).cast("string").alias(f"dim{i+1}_label")]

    if state_n:
        state_code = F.when(F.col(f"var{state_n}_attr_code").isin("", "DG"), F.lit("DG")).otherwise(F.col(f"var{state_n}_attr_code"))
    else:
        state_code = F.lit("DG")  # Germany-only table

    return df.select(
        F.lit(code).alias("table_code"),
        F.lit(topic_of.get(code)).alias("topic"),
        F.col("value_variable_code").alias("indicator_code"),
        F.col("value_variable_label").alias("indicator_label"),
        F.col("value_unit").alias("unit"),
        state_code.alias("state_code"),
        *dim(0), *dim(1), *dim(2),
        F.col("time_code"), F.col("time").alias("time_raw"),
        F.col("value").alias("value_raw"),
        F.col("_ingested_at"),
    )


fact = reduce(DataFrame.unionByName, [conform(r.table_code) for r in catalog])

# COMMAND ----------

# --- time -------------------------------------------------------------------------------------------------
ref_date = F.when(F.col("time_code") == "STAG", F.to_date("time_raw"))
period_start = F.regexp_extract("time_raw", r"^(\d{4})", 1).cast("int")
period_len = F.coalesce(F.regexp_extract("time_raw", r"P(\d+)Y", 1).cast("int"), F.lit(0))

year = (
    F.when((F.col("time_code") == "STAG") & (F.month(ref_date) == 1) & (F.dayofmonth(ref_date) == 1), F.year(ref_date) - 1)
     .when(F.col("time_code") == "STAG", F.year(ref_date))
     .when(F.col("time_code") == "JAHRZR", period_start + period_len)
     .otherwise(period_start)
)
period_label = (
    F.when(F.col("time_code") == "JAHRZR", F.concat(period_start.cast("string"), F.lit("/"), F.substring((period_start + period_len).cast("string"), 3, 2)))
     .when(F.col("time_code") == "STAG", F.date_format(ref_date, "dd.MM.yyyy"))
     .otherwise(F.col("time_raw"))
)

# --- value ------------------------------------------------------------------------------------------------
clean = F.regexp_replace(F.trim("value_raw"), ",", ".")
is_number = clean.rlike(r"^-?\d+(\.\d+)?$")

fact = (
    fact.withColumn("year", year.cast("int"))
        .withColumn("ref_date", F.coalesce(ref_date, F.make_date(F.col("year"), F.lit(12), F.lit(31))))
        .withColumn("period_label", period_label)
        .withColumn("value", F.when(is_number, clean.cast("double")))
        .withColumn("value_flag", F.when(~is_number, F.col("value_raw")))
        .drop("time_raw", "value_raw")
)

# COMMAND ----------

# MAGIC %md ### Data-quality checks

# COMMAND ----------

# some tables publish the same indicator in two units (e.g. CPI as index and as % change) -> unit is part of the key
key = ["table_code", "indicator_code", "unit", "state_code", "dim1_code", "dim2_code", "dim3_code", "year"]
dupes = fact.groupBy(key).count().where("count > 1").count()
null_years = fact.where("year IS NULL").count()
assert dupes == 0, f"{dupes} duplicate keys in fact_observation"
assert null_years == 0, f"{null_years} rows without year"

(fact.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.fact_observation"))
spark.sql(f"COMMENT ON TABLE {SILVER}.fact_observation IS 'Conformed GENESIS observations (long format), one row per table/indicator/state/dimension/year'")

# COMMAND ----------

# MAGIC %md ### Dimensions

# COMMAND ----------

states = [
    # code, name,                     abbr, iso,     region,        capital,      lat,     lon
    ("01", "Schleswig-Holstein",      "SH", "DE-SH", "West",        "Kiel",        54.3233, 10.1228),
    ("02", "Hamburg",                 "HH", "DE-HH", "Stadtstaat",  "Hamburg",     53.5511,  9.9937),
    ("03", "Niedersachsen",           "NI", "DE-NI", "West",        "Hannover",    52.3759,  9.7320),
    ("04", "Bremen",                  "HB", "DE-HB", "Stadtstaat",  "Bremen",      53.0793,  8.8017),
    ("05", "Nordrhein-Westfalen",     "NW", "DE-NW", "West",        "Düsseldorf",  51.2277,  6.7735),
    ("06", "Hessen",                  "HE", "DE-HE", "West",        "Wiesbaden",   50.0782,  8.2398),
    ("07", "Rheinland-Pfalz",         "RP", "DE-RP", "West",        "Mainz",       49.9929,  8.2473),
    ("08", "Baden-Württemberg",       "BW", "DE-BW", "West",        "Stuttgart",   48.7758,  9.1829),
    ("09", "Bayern",                  "BY", "DE-BY", "West",        "München",     48.1351, 11.5820),
    ("10", "Saarland",                "SL", "DE-SL", "West",        "Saarbrücken", 49.2402,  6.9969),
    ("11", "Berlin",                  "BE", "DE-BE", "Stadtstaat",  "Berlin",      52.5200, 13.4050),
    ("12", "Brandenburg",             "BB", "DE-BB", "Ost",         "Potsdam",     52.3906, 13.0645),
    ("13", "Mecklenburg-Vorpommern",  "MV", "DE-MV", "Ost",         "Schwerin",    53.6355, 11.4012),
    ("14", "Sachsen",                 "SN", "DE-SN", "Ost",         "Dresden",     51.0504, 13.7373),
    ("15", "Sachsen-Anhalt",          "ST", "DE-ST", "Ost",         "Magdeburg",   52.1205, 11.6276),
    ("16", "Thüringen",               "TH", "DE-TH", "Ost",         "Erfurt",      50.9848, 11.0299),
    ("DG", "Deutschland",             "DE", "DE",    "Bund",        "Berlin",      51.1657, 10.4515),
]
dim_state = (
    spark.createDataFrame(states, "state_code string, state_name string, state_abbr string, iso_code string, region_type string, capital string, latitude double, longitude double")
    .withColumn("is_state", F.col("state_code") != "DG")
    .withColumn("is_bw", F.col("state_code") == "08")
    .withColumn("map_location", F.concat_ws(", ", "state_name", F.lit("Deutschland")))
    .withColumn("sort_order", F.when(F.col("state_code") == "DG", 99).otherwise(F.col("state_code").cast("int")))
)
dim_state.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.dim_state")

dim_indicator = (
    spark.table(f"{SILVER}.fact_observation")
    .groupBy("table_code", "topic", "indicator_code", "indicator_label", "unit")
    .agg(F.min("year").alias("first_year"), F.max("year").alias("last_year"), F.count("*").alias("observations"))
    .join(spark.table(f"{BRONZE}.genesis_table_catalog").select("table_code", F.col("genesis_title").alias("table_title")), "table_code", "left")
)
dim_indicator.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.dim_indicator")

# COMMAND ----------

display(spark.sql(f"""
  SELECT table_code, topic, count(*) AS rows, min(year) AS from_year, max(year) AS to_year,
         count_if(value IS NULL) AS null_values, count(DISTINCT state_code) AS states
  FROM {SILVER}.fact_observation GROUP BY ALL ORDER BY table_code"""))
