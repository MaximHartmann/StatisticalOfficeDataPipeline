# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold – KPIs „Bundesländer im Vergleich“
# MAGIC
# MAGIC | Table | Purpose in Power BI |
# MAGIC |---|---|
# MAGIC | `gold_tables.kpi_state_year` | wide KPI table, 16 Länder + Deutschland × year (main fact) |
# MAGIC | `gold_tables.kpi_long` | same KPIs unpivoted + rank among the 16 Länder + gap to Germany (KPI slicer, ranking charts) |
# MAGIC | `gold_tables.dim_kpi` | KPI catalogue: label, unit, category, format, „higher is better“ |
# MAGIC | `gold_tables.state_scorecard` | latest value per KPI for every Land: rank, Germany value, 5-/10-year change (`bw_scorecard` = BW subset) |
# MAGIC | `gold_tables.gender_kpi` | Frauen vs. Männer: life expectancy, unemployment rate, population, births, migration |
# MAGIC | `gold_tables.age_sex_distribution` | age pyramid: 5-year age groups by sex, share of total population |
# MAGIC | `gold_tables.labour_sex_age` | Mikrozensus: population, employed, unemployed for every sex × contiguous age range (filterable in Power BI) |
# MAGIC | `gold_tables.age_distribution` | age pyramid data (share of population per age), BW vs. Deutschland |
# MAGIC | `gold_tables.dim_state` | copy of the state dimension for the semantic model |
# MAGIC
# MAGIC Germany (`DG`) is computed bottom-up from the 16 states for additive measures; ratios are recomputed from the sums.

# COMMAND ----------

from pyspark.sql import functions as F, Window as W

CATALOG = "workspace"
SILVER, GOLD = f"{CATALOG}.silver_tables", f"{CATALOG}.gold_tables"
obs = spark.table(f"{SILVER}.fact_observation")
STATES = [f"{i:02d}" for i in range(1, 17)]


def series(name, table, indicator, dim1="TOTAL", dim2="TOTAL", include_dg=False, unit=None):
    """Pick one GENESIS series (table × indicator × dimension members [× unit]) as column `name`."""
    df = obs.where((F.col("table_code") == table) & (F.col("indicator_code") == indicator)
                   & (F.col("dim1_code") == dim1) & (F.col("dim2_code") == dim2))
    if unit:
        df = df.where(F.col("unit") == unit)
    df = df.where(F.col("state_code").isin(STATES + (["DG"] if include_dg else [])))
    return df.select("state_code", "year", F.col("value").alias(name))

# COMMAND ----------

# MAGIC %md ## 1 · Base measures per state & year

# COMMAND ----------

base_series = [
    series("population",       "12411-0010", "BEVSTD"),
    series("births",           "12612-0100", "BEV001"),
    series("deaths",           "12613-0010", "BEV002"),
    series("immigration",      "12711-0020", "BEV013"),
    series("emigration",       "12711-0020", "BEV014"),
    series("net_migration",    "12711-0020", "BEV015"),
    series("unemployed",       "13211-0007", "ERW006"),
    series("vacancies",        "13211-0007", "ERW007"),
    series("unemployment_rate_pct", "13211-0007", "ERW112"),
    series("gdp_mio_eur",      "82111-0010", "BIP006"),
    series("cpi_2020_100",     "61111-0010", "PREIS1", unit="2020=100"),
    series("arrivals",         "45412-0020", "GAST01"),
    series("overnight_stays",  "45412-0020", "GAST02"),
    series("road_casualties",  "46241-0023", "VER008"),
    series("road_deaths",      "46241-0023", "VER008", dim2="GETOETETE"),
    series("cars",             "46251-0010", "VER012", dim1="PKWINS"),
    series("motor_vehicles",   "46251-0010", "VER012", dim1="KFZINS"),
    series("life_exp_male",    "12621-0004", "LEB008", dim1="GESM"),
    series("life_exp_female",  "12621-0004", "LEB008", dim1="GESW"),
]

# age structure from single age years
age = (obs.where((F.col("table_code") == "12411-0012") & F.col("state_code").isin(STATES) & (F.col("dim1_code") != "TOTAL"))
          .withColumn("age", F.regexp_extract("dim1_code", r"^ALT(\d{3})", 1).cast("int")))
age_agg = age.groupBy("state_code", "year").agg(
    F.sum(F.when(F.col("age") < 18, F.col("value"))).alias("pop_under18"),
    F.sum(F.when(F.col("age") < 20, F.col("value"))).alias("pop_under20"),
    F.sum(F.when(F.col("age").between(20, 64), F.col("value"))).alias("pop_20_64"),
    F.sum(F.when(F.col("age") >= 65, F.col("value"))).alias("pop_65plus"),
    F.sum(F.when(F.col("age") >= 80, F.col("value"))).alias("pop_80plus"),
    # 90+ is an open class -> approximate with 92.5 years
    F.sum(F.col("value") * F.when(F.col("age") == 90, 92.5).otherwise(F.col("age") + 0.5)).alias("_age_x_pop"),
    F.sum("value").alias("_age_pop"),
)

# area: published until the last survey year -> carry the latest value forward
area = series("area_km2", "11111-0001", "FLC006")

grid = (obs.where(F.col("state_code").isin(STATES)).select("year").distinct()
           .crossJoin(spark.createDataFrame([(s,) for s in STATES], "state_code string")))
base = grid
for s in base_series + [age_agg]:
    base = base.join(s, ["state_code", "year"], "left")
w_ffill = W.partitionBy("state_code").orderBy("year").rowsBetween(W.unboundedPreceding, 0)
base = (base.join(area, ["state_code", "year"], "left")
            .withColumn("area_km2", F.last("area_km2", ignorenulls=True).over(w_ffill)))

# COMMAND ----------

# MAGIC %md ## 2 · Germany = sum of the 16 Länder

# COMMAND ----------

additive = [c for c in base.columns if c not in ("state_code", "year", "unemployment_rate_pct", "cpi_2020_100",
                                                  "life_exp_male", "life_exp_female")]
de = (base.groupBy("year").agg(
        *[F.sum(c).alias(c) for c in additive],
        # labour force implied by each state's rate -> national rate
        (F.sum("unemployed") / F.sum(F.col("unemployed") / (F.col("unemployment_rate_pct") / 100)) * 100).alias("unemployment_rate_pct"),
        # population-weighted mean (approximation, Destatis publishes no national value in this table)
        (F.sum(F.col("life_exp_male") * F.col("population")) / F.sum(F.when(F.col("life_exp_male").isNotNull(), F.col("population")))).alias("life_exp_male"),
        (F.sum(F.col("life_exp_female") * F.col("population")) / F.sum(F.when(F.col("life_exp_female").isNotNull(), F.col("population")))).alias("life_exp_female"),
        F.count("population").alias("_n_states"))
      .where("_n_states = 16").drop("_n_states")
      .join(series("cpi_2020_100", "61111-0001", "PREIS1", include_dg=True, unit="2020=100").drop("state_code"), "year", "left")
      .withColumn("state_code", F.lit("DG")))

base_all = base.unionByName(de)

# COMMAND ----------

# MAGIC %md ## 2b · Topic data (earnings, housing, education, land use, culture, mobility)
# MAGIC Additive raw values: Germany = sum of the 16 Länder (only if all 16 are reported).
# MAGIC Ratios (earnings, pay gap, low-wage share): Germany from the national GENESIS tables.

# COMMAND ----------

def s3(name, table, indicator, d1="TOTAL", d2="TOTAL", d3="TOTAL", unit=None, codes=STATES):
    df = obs.where((F.col("table_code") == table) & (F.col("indicator_code") == indicator)
                   & (F.col("dim1_code") == d1) & (F.col("dim2_code") == d2) & (F.col("dim3_code") == d3)
                   & F.col("state_code").isin(codes))
    if unit:
        df = df.where(F.col("unit") == unit)
    return df.select("state_code", "year", F.col("value").alias(name))

def summed_dim1(name, table, indicator):
    """Sum over all members of dim1 (e.g. public + mixed + private transport companies)."""
    return (obs.where((F.col("table_code") == table) & (F.col("indicator_code") == indicator) & (F.col("dim1_code") != "TOTAL")
                      & (F.col("dim2_code") == "TOTAL") & (F.col("dim3_code") == "TOTAL") & F.col("state_code").isin(STATES))
               .groupBy("state_code", "year").agg(F.sum("value").alias(name)))

TOPIC_ADD = [
    s3("living_space_1000qm", "31231-0010", "FLC001"),
    s3("dwellings", "31231-0010", "WOH001"),
    # no building-type total in this table -> residential + non-residential buildings
    s3("permits_dwellings_w", "31111-0100", "WOHN01", d1="BAUART1", d2="BTK-GEB", d3="GBD-W"),
    s3("permits_dwellings_nw", "31111-0100", "WOHN01", d1="BAUART1", d2="BTK-GEB", d3="GBD-NW"),
    s3("school_leavers", "21111-0013", "BILABS"),
    s3("school_leavers_no_cert", "21111-0013", "BILABS", d3="BILABS11"),
    s3("school_leavers_abitur", "21111-0013", "BILABS", d3="BILABS15"),
    s3("students", "21311-0005", "BIL002"),
    s3("students_female", "21311-0005", "BIL002", d2="GESW"),
    s3("first_year_students", "21311-0014", "BIL016"),
    s3("land_total_km2", "33111-0008", "FLC005"),
    s3("land_settlement_km2", "33111-0008", "FLC005", d1="TN23-10000000"),
    s3("land_transport_km2", "33111-0008", "FLC005", d1="TN23-20000000"),
    s3("land_agri_km2", "33111-0008", "FLC005", d1="TN23-31000000"),
    s3("land_forest_km2", "33111-0008", "FLC005", d1="TN23-32000000"),
    s3("cinema_visits_mio", "21611-0003", "FILM04"),
    s3("cinema_screens", "21611-0003", "FILM02"),
    s3("museum_visits_1000", "21611-0102", "KULT03"),
    s3("library_visits_1000", "21611-0201", "BIBL05", d1="BIB-OEFF"),
    summed_dim1("pt_trips", "46181-0011", "VER013"),
    summed_dim1("pt_pkm", "46181-0011", "GUT004"),
    s3("cars_by_fuel_total", "46251-0011", "PKW001"),
    s3("cars_bev", "46251-0011", "PKW001", d1="KS-ELEKTRO"),
    s3("cars_phev", "46251-0011", "PKW001", d1="KS-PIH"),
    s3("rail_km", "46161-0002", "VER025"),
]
# ratios: (name, state series, Germany series)
TOPIC_RATIO = [
    ("earn_hourly_eur", s3("v", "62361-0051", "VST007"), s3("v", "62361-0046", "VST007", codes=["DG"])),
    ("earn_hourly_w", s3("v", "62361-0051", "VST007", d1="GESW"), s3("v", "62361-0046", "VST007", d2="GESW", codes=["DG"])),
    ("earn_hourly_m", s3("v", "62361-0051", "VST007", d1="GESM"), s3("v", "62361-0046", "VST007", d2="GESM", codes=["DG"])),
    ("gender_pay_gap_pct", s3("v", "62361-0051", "VST100"), s3("v", "62361-0046", "VST100", codes=["DG"])),
    ("low_wage_share_pct", s3("v", "62361-0050", "BES033"), s3("v", "62361-0043", "BES033", codes=["DG"])),
    ("real_wage_change_pct", s3("v", "62361-0102", "VST074", unit="%"), None),
]

topic_st = grid
for df in TOPIC_ADD:
    topic_st = topic_st.join(df, ["state_code", "year"], "left")
add_cols = [c for c in topic_st.columns if c not in ("state_code", "year")]
topic_de = (topic_st.groupBy("year").agg(*[F.when(F.count(c) == 16, F.sum(c)).alias(c) for c in add_cols])
                    .withColumn("state_code", F.lit("DG")))
topics = topic_st.unionByName(topic_de)
for name, st, dg in TOPIC_RATIO:
    both = st if dg is None else st.unionByName(dg)
    topics = topics.join(both.withColumnRenamed("v", name), ["state_code", "year"], "left")
TOPIC_RAW = add_cols

# COMMAND ----------

# MAGIC %md ## 2c · Labour force by sex and age (Mikrozensus) – every contiguous age range precomputed
# MAGIC Small cells are not published (`/`). A range is only filled if all of its 5-year groups are published,
# MAGIC otherwise the published total row is used (all ages, or both sexes). Nothing is silently under-counted.

# COMMAND ----------

MZ = {"BEV036": "population", "ERW040": "labour_force", "ERW041": "employed", "ERW042": "unemployed"}
MZ_VARS = list(MZ.values())
mz = (obs.where(F.col("indicator_code").isin(list(MZ))
                & (((F.col("table_code") == "12211-1001") & F.col("state_code").isin(STATES))
                   | ((F.col("table_code") == "12211-0001") & (F.col("state_code") == "DG")))))
is_sex1 = F.col("dim1_name_code").startswith("GES")
mz = (mz.withColumn("sex_code", F.when(is_sex1, F.col("dim1_code")).otherwise(F.col("dim2_code")))
        .withColumn("age_code", F.when(is_sex1, F.col("dim2_code")).otherwise(F.col("dim1_code")))
        .withColumn("sex", F.when(F.col("sex_code") == "GESW", "Frauen").when(F.col("sex_code") == "GESM", "Männer").otherwise("Alle")))
mzw = (mz.groupBy("state_code", "year", "sex", "age_code").pivot("indicator_code", list(MZ)).agg(F.first("value")))
for code, nm in MZ.items():
    mzw = mzw.withColumnRenamed(code, nm)

GROUPS = [(15 + 5 * i, 19 + 5 * i) for i in range(12)] + [(75, 99)]
groups_df = spark.createDataFrame([(i, a, b) for i, (a, b) in enumerate(GROUPS)], "idx int, g_from int, g_to int")
ranges_df = spark.createDataFrame([(i, j, GROUPS[i][0], GROUPS[j][1]) for i in range(len(GROUPS)) for j in range(i, len(GROUPS))],
                                  "i int, j int, age_from int, age_to int")
grp = (mzw.where(F.col("age_code").rlike(r"^ALT\d{3}"))
          .withColumn("g_from", F.regexp_extract("age_code", r"^ALT(\d{3})", 1).cast("int"))
          .where(F.col("g_from") >= 15)
          .join(groups_df, "g_from"))
rng = (grp.join(ranges_df, (grp.idx >= ranges_df.i) & (grp.idx <= ranges_df.j))
          .groupBy("state_code", "year", "sex", "age_from", "age_to", "i", "j")
          .agg(F.count("*").alias("_n"), *[F.when(F.count(v) == F.count("*"), F.sum(v)).alias(v) for v in MZ_VARS])
          .where(F.col("_n") == F.col("j") - F.col("i") + 1).drop("_n", "i", "j"))

# all ages (15+): published total row; population of 15+ = total - under 15
tot = mzw.where("age_code = 'TOTAL'").select("state_code", "year", "sex", *[F.col(v).alias(f"t_{v}") for v in MZ_VARS])
u15 = mzw.where("age_code LIKE 'ALT000%'").select("state_code", "year", "sex", F.col("population").alias("u15_pop"))
full = (tot.join(u15, ["state_code", "year", "sex"], "left")
           .select("state_code", "year", "sex", F.lit(15).alias("age_from"), F.lit(99).alias("age_to"),
                   (F.col("t_population") - F.col("u15_pop")).alias("f_population"),
                   *[F.col(f"t_{v}").alias(f"f_{v}") for v in MZ_VARS if v != "population"]))
rng = (rng.join(full, ["state_code", "year", "sex", "age_from", "age_to"], "left")
          .select("state_code", "year", "sex", "age_from", "age_to",
                  *[F.coalesce(F.col(v), F.col(f"f_{v}")).alias(v) for v in MZ_VARS]))
# both sexes: fall back to women + men where the total row is suppressed
wm = (rng.where("sex <> 'Alle'").groupBy("state_code", "year", "age_from", "age_to")
         .agg(*[F.when(F.count(v) == 2, F.sum(v)).alias(f"wm_{v}") for v in MZ_VARS]))
rng = (rng.join(wm, ["state_code", "year", "age_from", "age_to"], "left")
          .select("state_code", "year", "sex", "age_from", "age_to",
                  *[F.when(F.col("sex") == "Alle", F.coalesce(F.col(v), F.col(f"wm_{v}"))).otherwise(F.col(v)).alias(v) for v in MZ_VARS]))

labour = (rng
    .withColumn("age_label", F.when(F.col("age_to") == 99, F.concat(F.col("age_from").cast("string"), F.lit("+ Jahre")))
                              .otherwise(F.concat_ws("–", F.col("age_from").cast("string"), F.col("age_to").cast("string")))))
labour = (labour
    .withColumn("employment_rate_pct", F.col("employed") / F.col("population") * 100)
    .withColumn("activity_rate_pct", F.col("labour_force") / F.col("population") * 100)
    .withColumn("unemployment_rate_pct", F.col("unemployed") / F.col("labour_force") * 100)
    .join(spark.table(f"{SILVER}.dim_state").select("state_code", "state_name", "state_abbr"), "state_code"))
labour.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{GOLD}.labour_sex_age")

emp_15_64 = (spark.table(f"{GOLD}.labour_sex_age").where("age_from = 15 AND age_to = 64")
               .groupBy("state_code", "year").pivot("sex", ["Alle", "Frauen", "Männer"]).agg(F.first("employment_rate_pct"))
               .select("state_code", "year", F.col("Alle").alias("employment_rate_15_64_pct"),
                       F.col("Frauen").alias("employment_rate_w_15_64_pct"), F.col("Männer").alias("employment_rate_m_15_64_pct")))
topics = topics.join(emp_15_64, ["state_code", "year"], "left")
base_all = base_all.join(topics, ["state_code", "year"], "left")

# COMMAND ----------

# MAGIC %md ## 3 · KPIs

# COMMAND ----------

w = W.partitionBy("state_code").orderBy("year")
def per(num, den, k):
    return F.when(F.col(den) > 0, F.col(num) / F.col(den) * k)
def yoy(c):
    return F.when(F.lag(c).over(w) > 0, (F.col(c) / F.lag(c).over(w) - 1) * 100)

kpi = (base_all
  .withColumn("population_growth_pct", yoy("population"))
  .withColumn("population_density", per("population", "area_km2", 1))
  .withColumn("share_under18_pct", per("pop_under18", "_age_pop", 100))
  .withColumn("share_65plus_pct", per("pop_65plus", "_age_pop", 100))
  .withColumn("share_80plus_pct", per("pop_80plus", "_age_pop", 100))
  .withColumn("old_age_dependency", per("pop_65plus", "pop_20_64", 100))
  .withColumn("youth_dependency", per("pop_under20", "pop_20_64", 100))
  .withColumn("average_age", per("_age_x_pop", "_age_pop", 1))
  .withColumn("births_per_1000", per("births", "population", 1000))
  .withColumn("deaths_per_1000", per("deaths", "population", 1000))
  .withColumn("natural_balance_per_1000", F.col("births_per_1000") - F.col("deaths_per_1000"))
  .withColumn("net_migration_per_1000", per("net_migration", "population", 1000))
  .withColumn("vacancies_per_100_unemployed", per("vacancies", "unemployed", 100))
  .withColumn("gdp_per_capita_eur", per("gdp_mio_eur", "population", 1_000_000))
  .withColumn("gdp_growth_nominal_pct", yoy("gdp_mio_eur"))
  .withColumn("inflation_pct", yoy("cpi_2020_100"))
  .withColumn("overnight_stays_per_capita", per("overnight_stays", "population", 1))
  .withColumn("avg_stay_days", per("overnight_stays", "arrivals", 1))
  .withColumn("road_casualties_per_100k", per("road_casualties", "population", 100_000))
  .withColumn("road_deaths_per_1m", per("road_deaths", "population", 1_000_000))
  .withColumn("cars_per_1000", per("cars", "population", 1000))
  .withColumn("life_expectancy_avg", (F.col("life_exp_male") + F.col("life_exp_female")) / 2)
  # topics
  .withColumn("living_space_per_capita", per("living_space_1000qm", "population", 1000))
  .withColumn("dwellings_per_1000", per("dwellings", "population", 1000))
  .withColumn("_permits", F.col("permits_dwellings_w") + F.coalesce(F.col("permits_dwellings_nw"), F.lit(0)))
  .withColumn("permits_per_10000", per("_permits", "population", 10000))
  .withColumn("no_cert_share_pct", per("school_leavers_no_cert", "school_leavers", 100))
  .withColumn("abitur_share_pct", per("school_leavers_abitur", "school_leavers", 100))
  .withColumn("students_per_1000", per("students", "population", 1000))
  .withColumn("first_year_students_per_1000", per("first_year_students", "population", 1000))
  .withColumn("female_students_share_pct", per("students_female", "students", 100))
  .withColumn("_suv_km2", F.col("land_settlement_km2") + F.col("land_transport_km2"))
  .withColumn("settlement_transport_share_pct", per("_suv_km2", "land_total_km2", 100))
  .withColumn("settlement_area_per_capita_m2", F.when(F.col("population") > 0, F.col("_suv_km2") * 1_000_000 / F.col("population")))
  .withColumn("forest_share_pct", per("land_forest_km2", "land_total_km2", 100))
  .withColumn("agriculture_share_pct", per("land_agri_km2", "land_total_km2", 100))
  .withColumn("cinema_visits_per_capita", per("cinema_visits_mio", "population", 1_000_000))
  .withColumn("museum_visits_per_capita", per("museum_visits_1000", "population", 1000))
  .withColumn("library_visits_per_capita", per("library_visits_1000", "population", 1000))
  .withColumn("cinema_screens_per_100k", per("cinema_screens", "population", 100_000))
  .withColumn("pt_trips_per_capita", per("pt_trips", "population", 1))
  .withColumn("pt_pkm_per_capita", per("pt_pkm", "population", 1))
  .withColumn("ev_share_pct", per("cars_bev", "cars_by_fuel_total", 100))
  .withColumn("phev_share_pct", per("cars_phev", "cars_by_fuel_total", 100))
  .withColumn("rail_km_per_100km2", per("rail_km", "area_km2", 100))
  .drop(*TOPIC_RAW, "_suv_km2", "_permits")
  .drop("_age_x_pop", "_age_pop", "pop_under20")
  .join(spark.table(f"{SILVER}.dim_state").select("state_code", "state_name", "state_abbr", "is_bw"), "state_code")
  .withColumn("loaded_at", F.current_timestamp())
)
kpi = kpi.select("state_code", "state_name", "state_abbr", "is_bw", "year",
                 *[c for c in kpi.columns if c not in ("state_code", "state_name", "state_abbr", "is_bw", "year", "loaded_at")], "loaded_at")

# keep years where at least the population is known
kpi = kpi.where("population IS NOT NULL")
kpi.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{GOLD}.kpi_state_year")

# COMMAND ----------

# MAGIC %md ## 4 · KPI catalogue, long format with ranking, BW scorecard

# COMMAND ----------

KPIS = [
  # key,                         label (de),                                  category,         unit,     fmt,      higher_is_better, sort
  ("population",                 "Einwohner",                                 "Bevölkerung",    "Pers.",  "#,0",     None,  1),
  ("population_growth_pct",      "Bevölkerungswachstum",                      "Bevölkerung",    "%",      "0.00",    True,  2),
  ("population_density",         "Bevölkerungsdichte",                        "Bevölkerung",    "EW/km²", "#,0",     None,  3),
  ("average_age",                "Durchschnittsalter",                        "Demografie",     "Jahre",  "0.0",     False, 4),
  ("share_under18_pct",          "Anteil unter 18 Jahren",                    "Demografie",     "%",      "0.0",     True,  5),
  ("share_65plus_pct",           "Anteil 65 Jahre und älter",                 "Demografie",     "%",      "0.0",     False, 6),
  ("old_age_dependency",         "Altenquotient (65+ je 100 20–64-J.)",       "Demografie",     "",       "0.0",     False, 7),
  ("births_per_1000",            "Geburten je 1.000 EW",                      "Demografie",     "‰",      "0.0",     True,  8),
  ("deaths_per_1000",            "Sterbefälle je 1.000 EW",                   "Demografie",     "‰",      "0.0",     False, 9),
  ("natural_balance_per_1000",   "Natürlicher Saldo je 1.000 EW",             "Demografie",     "‰",      "0.0",     True, 10),
  ("net_migration_per_1000",     "Wanderungssaldo je 1.000 EW",               "Demografie",     "‰",      "0.0",     True, 11),
  ("life_expectancy_avg",        "Lebenserwartung bei Geburt (Ø m/w)",        "Gesundheit",     "Jahre",  "0.0",     True, 12),
  ("unemployment_rate_pct",      "Arbeitslosenquote",                         "Arbeitsmarkt",   "%",      "0.0",     False,13),
  ("vacancies_per_100_unemployed","Offene Stellen je 100 Arbeitslose",        "Arbeitsmarkt",   "",       "0.0",     True, 14),
  ("gdp_per_capita_eur",         "BIP je Einwohner",                          "Wirtschaft",     "€",      "#,0",     True, 15),
  ("gdp_growth_nominal_pct",     "BIP-Wachstum (nominal)",                    "Wirtschaft",     "%",      "0.0",     True, 16),
  ("inflation_pct",              "Inflationsrate (VPI)",                      "Preise",         "%",      "0.0",     False,17),
  ("overnight_stays_per_capita", "Übernachtungen je Einwohner",               "Tourismus",      "",       "0.0",     True, 18),
  ("avg_stay_days",              "Ø Aufenthaltsdauer",                        "Tourismus",      "Tage",   "0.0",     None, 19),
  ("road_casualties_per_100k",   "Verunglückte je 100.000 EW",                "Verkehr",        "",       "0",       False,20),
  ("road_deaths_per_1m",         "Verkehrstote je 1 Mio. EW",                 "Verkehr",        "",       "0.0",     False,21),
  ("cars_per_1000",              "Pkw je 1.000 Einwohner",                    "Verkehr",        "",       "0",       None, 22),
  # --- topics (page "Themen"; not part of the overview page) ---
  ("earn_hourly_eur",            "Bruttostundenverdienst",                    "Verdienste",     "€",      "0.00",    True, 23),
  ("low_wage_share_pct",         "Niedriglohnquote",                          "Verdienste",     "%",      "0.0",     False,24),
  ("real_wage_change_pct",       "Reallohnentwicklung ggü. Vorjahr",          "Verdienste",     "%",      "0.0",     True, 25),
  ("gender_pay_gap_pct",         "Gender Pay Gap (unbereinigt)",              "Gender Pay Gap", "%",      "0",       False,26),
  ("earn_hourly_w",              "Bruttostundenverdienst Frauen",             "Gender Pay Gap", "€",      "0.00",    True, 27),
  ("earn_hourly_m",              "Bruttostundenverdienst Männer",             "Gender Pay Gap", "€",      "0.00",    True, 28),
  ("employment_rate_w_15_64_pct","Erwerbstätigenquote Frauen (15–64)",        "Gender Pay Gap", "%",      "0.0",     True, 29),
  ("employment_rate_m_15_64_pct","Erwerbstätigenquote Männer (15–64)",        "Gender Pay Gap", "%",      "0.0",     True, 30),
  ("female_students_share_pct",  "Frauenanteil unter Studierenden",           "Gender Pay Gap", "%",      "0.0",     None, 31),
  ("employment_rate_15_64_pct",  "Erwerbstätigenquote (15–64)",               "Arbeitsmarkt",   "%",      "0.0",     True, 32),
  ("living_space_per_capita",    "Wohnfläche je Einwohner",                   "Wohnen",         "m²",     "0.0",     None, 33),
  ("dwellings_per_1000",         "Wohnungen je 1.000 EW",                     "Wohnen",         "",       "0",       None, 34),
  ("permits_per_10000",          "Baugenehmigte Wohnungen je 10.000 EW",      "Wohnen",         "",       "0.0",     True, 35),
  ("no_cert_share_pct",          "Schulabgänger ohne Abschluss",              "Bildung",        "%",      "0.0",     False,36),
  ("abitur_share_pct",           "Absolventen mit Abitur",                    "Bildung",        "%",      "0.0",     True, 37),
  ("students_per_1000",          "Studierende je 1.000 EW",                   "Bildung",        "",       "0.0",     None, 38),
  ("first_year_students_per_1000","Studienanfänger je 1.000 EW",              "Bildung",        "",       "0.0",     None, 39),
  ("settlement_transport_share_pct","Siedlungs- und Verkehrsfläche",          "Flächennutzung", "%",      "0.0",     None, 40),
  ("settlement_area_per_capita_m2","Siedlungs- und Verkehrsfläche je EW",     "Flächennutzung", "m²",     "#,0",     False,41),
  ("forest_share_pct",           "Waldanteil",                                "Flächennutzung", "%",      "0.0",     None, 42),
  ("agriculture_share_pct",      "Landwirtschaftsfläche",                     "Flächennutzung", "%",      "0.0",     None, 43),
  ("cinema_visits_per_capita",   "Kinobesuche je Einwohner",                  "Kultur",         "",       "0.00",    True, 44),
  ("museum_visits_per_capita",   "Museumsbesuche je Einwohner",               "Kultur",         "",       "0.00",    True, 45),
  ("library_visits_per_capita",  "Bibliotheksbesuche je Einwohner",           "Kultur",         "",       "0.00",    True, 46),
  ("cinema_screens_per_100k",    "Kinoleinwände je 100.000 EW",               "Kultur",         "",       "0.0",     True, 47),
  ("pt_trips_per_capita",        "ÖPNV-Fahrten je Einwohner",                 "Verkehr",        "",       "0",       True, 48),
  ("pt_pkm_per_capita",          "ÖPNV-Personenkilometer je EW",              "Verkehr",        "km",     "#,0",     True, 49),
  ("ev_share_pct",               "Anteil Elektro-Pkw",                        "Verkehr",        "%",      "0.0",     True, 50),
  ("phev_share_pct",             "Anteil Plug-in-Hybride",                    "Verkehr",        "%",      "0.0",     None, 51),
  ("rail_km_per_100km2",         "Schienennetz je 100 km²",                   "Verkehr",        "km",     "0.0",     True, 52),
]
dim_kpi = (spark.createDataFrame(KPIS, "kpi_key string, kpi_label string, category string, unit string, format_string string, higher_is_better boolean, sort_order int")
             .withColumn("is_core", F.col("sort_order") <= 22))
dim_kpi.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{GOLD}.dim_kpi")

stack_expr = "stack({n}, {pairs}) AS (kpi_key, value)".format(
    n=len(KPIS), pairs=", ".join(f"'{k[0]}', CAST({k[0]} AS DOUBLE)" for k in KPIS))
long = (spark.table(f"{GOLD}.kpi_state_year")
          .selectExpr("state_code", "state_name", "state_abbr", "is_bw", "year", stack_expr)
          .where("value IS NOT NULL")
          .join(dim_kpi.select("kpi_key", "higher_is_better"), "kpi_key"))

de_val = long.where("state_code = 'DG'").select("kpi_key", "year", F.col("value").alias("germany_value"))
states_only = F.col("state_code") != "DG"
w_rank_desc = W.partitionBy("kpi_key", "year").orderBy(F.col("value").desc())
w_rank_asc = W.partitionBy("kpi_key", "year").orderBy(F.col("value").asc())
ranked = (long.where(states_only)
              .withColumn("rank_desc", F.rank().over(w_rank_desc))
              .withColumn("rank_asc", F.rank().over(w_rank_asc))
              # rank 1 = best performer (or highest value where there is no normative direction)
              .withColumn("rank_among_states", F.when(F.col("higher_is_better") == False, F.col("rank_asc")).otherwise(F.col("rank_desc")))
              .drop("rank_desc", "rank_asc"))
kpi_long = (ranked.unionByName(long.where(~states_only).withColumn("rank_among_states", F.lit(None).cast("int")))
                  .join(de_val, ["kpi_key", "year"], "left")
                  .withColumn("diff_to_germany", F.col("value") - F.col("germany_value"))
                  .withColumn("index_germany_100", F.when(F.col("germany_value") != 0, F.col("value") / F.col("germany_value") * 100))
                  .drop("higher_is_better"))
kpi_long.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{GOLD}.kpi_long")

# COMMAND ----------

lng = spark.table(f"{GOLD}.kpi_long").where("state_code <> 'DG'")
latest = lng.groupBy("kpi_key").agg(F.max("year").alias("year"))
cur = lng.join(latest, ["kpi_key", "year"])
def back(n):
    return lng.select("kpi_key", "state_code", (F.col("year") + n).alias("year"), F.col("value").alias(f"value_{n}y_ago"))
state_scorecard = (cur.join(back(5), ["kpi_key", "state_code", "year"], "left")
                      .join(back(10), ["kpi_key", "state_code", "year"], "left")
                      .withColumn("change_5y", F.col("value") - F.col("value_5y_ago"))
                      .withColumn("change_10y", F.col("value") - F.col("value_10y_ago"))
                      .join(dim_kpi, "kpi_key")
                      .select("state_code", "state_name", "sort_order", "category", "kpi_key", "kpi_label", "unit", "format_string",
                              "higher_is_better", F.col("year").alias("latest_year"), F.col("value").alias("state_value"),
                              "germany_value", "diff_to_germany", "index_germany_100", "rank_among_states",
                              "value_5y_ago", "change_5y", "value_10y_ago", "change_10y"))
state_scorecard.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{GOLD}.state_scorecard")

# BW view kept for compatibility
scorecard = (spark.table(f"{GOLD}.state_scorecard").where("state_code = '08'")
                .select("sort_order", "category", "kpi_key", "kpi_label", "unit", "format_string", "higher_is_better",
                        "latest_year", F.col("state_value").alias("bw_value"), "germany_value", "diff_to_germany",
                        "index_germany_100", "rank_among_states", "value_5y_ago", "change_5y", "value_10y_ago", "change_10y")
                .orderBy("sort_order"))
scorecard.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{GOLD}.bw_scorecard")

# COMMAND ----------

# MAGIC %md ## 5 · Age distribution (BW vs. Deutschland)

# COMMAND ----------

ages = (obs.where((F.col("table_code") == "12411-0012") & F.col("state_code").isin(STATES) & (F.col("dim1_code") != "TOTAL"))
           .withColumn("age", F.regexp_extract("dim1_code", r"^ALT(\d{3})", 1).cast("int")))
ages_de = ages.groupBy("year", "age").agg(F.sum("value").alias("value")).withColumn("state_code", F.lit("DG"))
ages_all = ages.select("state_code", "year", "age", "value").unionByName(ages_de)
w_tot = W.partitionBy("state_code", "year")
age_distribution = (ages_all
    .withColumn("share_pct", F.col("value") / F.sum("value").over(w_tot) * 100)
    .withColumn("age_group_5y", F.when(F.col("age") >= 90, "90+").otherwise(
        F.concat(F.lpad((F.floor(F.col("age") / 5) * 5).cast("string"), 2, "0"), F.lit("–"), F.lpad((F.floor(F.col("age") / 5) * 5 + 4).cast("string"), 2, "0"))))
    .withColumn("age_label", F.when(F.col("age") >= 90, "90+").otherwise(F.col("age").cast("string")))
    .withColumnRenamed("value", "population")
    .join(spark.table(f"{SILVER}.dim_state").select("state_code", "state_name"), "state_code"))
age_distribution.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{GOLD}.age_distribution")

spark.table(f"{SILVER}.dim_state").write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{GOLD}.dim_state")

# COMMAND ----------

# MAGIC %md ## 6 · Frauen & Männer

# COMMAND ----------

def by_sex(table, indicator=None, other="TOTAL"):
    """Series split by sex (GES variable in dim1 or dim2). other: code of the second dimension ('TOTAL' or None = all)."""
    df = obs.where(F.col("table_code") == table)
    if indicator:
        df = df.where(F.col("indicator_code") == indicator)
    g1 = F.col("dim1_name_code") == "GES"
    df = (df.withColumn("sex_code", F.when(g1, F.col("dim1_code")).otherwise(F.col("dim2_code")))
            .withColumn("other_code", F.when(g1, F.col("dim2_code")).otherwise(F.col("dim1_code")))
            .where(F.col("sex_code").isin("GESM", "GESW")))
    if other:
        df = df.where(F.col("other_code") == other)
    return df.withColumn("sex", F.when(F.col("sex_code") == "GESW", "W").otherwise("M"))

def states_and_de(df, how):
    """16 Länder + Germany (taken from the source if published, else aggregated)."""
    st = df.where(F.col("state_code").isin(STATES)).select("state_code", "year", "sex", "value")
    src_de = df.where(F.col("state_code") == "DG").select("state_code", "year", "sex", "value")
    if src_de.limit(1).count() > 0:
        return st.unionByName(src_de)
    return st.unionByName(how(st))

pop_sex = states_and_de(by_sex("12411-0013", "BEVSTD"),
                        lambda st: st.groupBy("year", "sex").agg(F.sum("value").alias("value")).withColumn("state_code", F.lit("DG")))

def pop_weighted(st):
    w = st.join(pop_sex.withColumnRenamed("value", "pop"), ["state_code", "year", "sex"])
    return (w.groupBy("year", "sex").agg((F.sum(F.col("value") * F.col("pop")) / F.sum("pop")).alias("value"))
             .withColumn("state_code", F.lit("DG")))

summed = lambda st: st.groupBy("year", "sex").agg(F.sum("value").alias("value")).withColumn("state_code", F.lit("DG"))
alq_indicator = (obs.where(F.col("table_code") == "13211-0011").select("indicator_code").distinct()
                    .orderBy("indicator_code").first()["indicator_code"])
life = states_and_de(by_sex("12621-0004", "LEB008"), pop_weighted)
alq = states_and_de(by_sex("13211-0011", alq_indicator), pop_weighted)
births_sex = states_and_de(by_sex("12612-0100", "BEV001"), summed)
mig_sex = states_and_de(by_sex("12711-0020", "BEV015"), summed)
mig_per_1000 = (mig_sex.join(pop_sex.withColumnRenamed("value", "pop"), ["state_code", "year", "sex"])
                       .select("state_code", "year", "sex", (F.col("value") / F.col("pop") * 1000).alias("value")))

GENDER = [("life_expectancy", "Lebenserwartung bei Geburt", "Jahre", life),
          ("unemployment_rate", "Arbeitslosenquote", "%", alq),
          ("population", "Bevölkerung", "Pers.", pop_sex),
          ("births", "Lebendgeborene", "Anzahl", births_sex),
          ("net_migration_per_1000", "Wanderungssaldo je 1.000 EW", "‰", mig_per_1000)]
gender_kpi = None
for key, label, unit, df in GENDER:
    df = df.select("state_code", "year", "sex", F.col("value").cast("double").alias("value")) \
           .withColumn("kpi_key", F.lit(key)).withColumn("kpi_label", F.lit(label)).withColumn("unit", F.lit(unit))
    gender_kpi = df if gender_kpi is None else gender_kpi.unionByName(df)
gender_kpi = (gender_kpi.where("value IS NOT NULL")
                .withColumn("sex_label", F.when(F.col("sex") == "W", "Frauen").otherwise("Männer"))
                .join(spark.table(f"{SILVER}.dim_state").select("state_code", "state_name"), "state_code")
                .select("state_code", "state_name", "year", "kpi_key", "kpi_label", "unit", "sex", "sex_label", "value"))
gender_kpi.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{GOLD}.gender_kpi")

# age pyramid: 5-year age groups by sex, share of the total population of the state
ages_sex = (by_sex("12411-0013", "BEVSTD", other=None)
              .where(F.col("other_code") != "TOTAL")
              .withColumn("age", F.regexp_extract("other_code", r"^ALT(\d{3})", 1))
              .where(F.col("age") != "")
              .withColumn("age", F.col("age").cast("int"))
              .where(F.col("state_code").isin(STATES)))
grp = (ages_sex.withColumn("age_group_5y", F.when(F.col("age") >= 90, "90+").otherwise(
          F.concat(F.lpad((F.floor(F.col("age") / 5) * 5).cast("string"), 2, "0"), F.lit("–"),
                   F.lpad((F.floor(F.col("age") / 5) * 5 + 4).cast("string"), 2, "0"))))
          .groupBy("state_code", "year", "age_group_5y", "sex").agg(F.sum("value").alias("population")))
grp = grp.unionByName(grp.groupBy("year", "age_group_5y", "sex").agg(F.sum("population").alias("population"))
                         .withColumn("state_code", F.lit("DG")))
age_sex_distribution = (grp
    .withColumn("share_pct", F.col("population") / F.sum("population").over(W.partitionBy("state_code", "year")) * 100)
    .withColumn("sex_label", F.when(F.col("sex") == "W", "Frauen").otherwise("Männer"))
    .join(spark.table(f"{SILVER}.dim_state").select("state_code", "state_name"), "state_code"))
age_sex_distribution.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{GOLD}.age_sex_distribution")


# COMMAND ----------

display(spark.table(f"{GOLD}.bw_scorecard"))
