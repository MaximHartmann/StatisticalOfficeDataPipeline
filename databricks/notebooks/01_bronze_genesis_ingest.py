# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze – GENESIS-Online API Ingestion
# MAGIC
# MAGIC Calls the **GENESIS-Online REST webservice** (`/genesisWS/rest/2020/`) of the German statistical offices and lands every
# MAGIC configured table **unchanged** (all columns as strings) in `workspace.bronze_tables`.
# MAGIC
# MAGIC | Step | What happens |
# MAGIC |---|---|
# MAGIC | 1 | `helloworld/logincheck` – verify the API token (stored in secret scope `genesis`, key `token`) |
# MAGIC | 2 | `metadata/table` – fetch title / time coverage of each table |
# MAGIC | 3 | `data/tablefile?format=ffcsv` – download the flat-file CSV (zipped) |
# MAGIC | 4 | Write one Delta table per GENESIS table: `bronze_tables.genesis_<code>` (+ `_ingestion_log`, `genesis_table_catalog`) |
# MAGIC
# MAGIC The API delivers state-level (Bundesländer) data, so the report focuses on **Baden-Württemberg vs. the other 15 states**.

# COMMAND ----------

dbutils.widgets.text("start_year", "2000", "Start year")
dbutils.widgets.text("base_url", "https://genesis.destatis.de/genesisWS/rest/2020/", "GENESIS REST base URL")

START_YEAR = dbutils.widgets.get("start_year")
BASE_URL = dbutils.widgets.get("base_url").rstrip("/") + "/"
CATALOG = "workspace"
BRONZE = f"{CATALOG}.bronze_tables"

# Token never appears in code or logs – it lives in a Databricks secret.
TOKEN = dbutils.secrets.get("genesis", "token")

# COMMAND ----------

# MAGIC %md ## Table configuration

# COMMAND ----------

TABLES = [
    # code,          topic,               why we need it
    ("12411-0010", "Bevölkerung",       "Bevölkerungsstand am 31.12."),
    ("11111-0001", "Fläche",            "Gebietsfläche in km²"),
    ("12411-0012", "Altersstruktur",    "Bevölkerung nach Altersjahren"),
    ("12612-0100", "Geburten",          "Lebendgeborene"),
    ("12613-0010", "Sterbefälle",       "Gestorbene"),
    ("12711-0020", "Wanderungen",       "Zuzüge, Fortzüge, Wanderungssaldo über Landesgrenzen"),
    ("13211-0007", "Arbeitsmarkt",      "Arbeitslose, Arbeitslosenquote, gemeldete Stellen"),
    ("82111-0010", "Wirtschaft",        "Bruttoinlandsprodukt (nominal)"),
    ("61111-0010", "Preise",            "Verbraucherpreisindex der Länder"),
    ("61111-0001", "Preise",            "Verbraucherpreisindex Deutschland"),
    ("45412-0020", "Tourismus",         "Ankünfte, Übernachtungen, Aufenthaltsdauer"),
    ("46241-0023", "Verkehrssicherheit","Verunglückte im Straßenverkehr"),
    ("46251-0010", "Mobilität",         "Kraftfahrzeugbestand nach Fahrzeugart"),
    ("12621-0004", "Gesundheit",        "Lebenserwartung bei Geburt"),
    ("12411-0013", "Geschlecht",        "Bevölkerung nach Geschlecht und Altersjahren"),
    ("13211-0011", "Geschlecht",        "Arbeitslosenquote nach Geschlecht"),
    # Mikrozensus: labour force by sex x 5-year age group (Länder + Germany)
    ("12211-1001", "Erwerbsbeteiligung", "Bevölkerung, Erwerbstätige, Erwerbslose nach Geschlecht und Alter (Länder)"),
    ("12211-0001", "Erwerbsbeteiligung", "Bevölkerung, Erwerbstätige, Erwerbslose nach Geschlecht und Alter (Deutschland)"),
    # earnings & gender pay gap (Verdiensterhebung, April of each year)
    ("62361-0051", "Verdienste",        "Bruttostundenverdienste und Gender Pay Gap (Länder)"),
    ("62361-0046", "Verdienste",        "Bruttostundenverdienste und Gender Pay Gap (Deutschland)"),
    ("62361-0050", "Verdienste",        "Niedriglohnquote (Länder)"),
    ("62361-0043", "Verdienste",        "Niedriglohnquote (Deutschland)"),
    ("62361-0102", "Verdienste",        "Real- und Nominallohnindex (Länder)"),
    # housing
    ("31231-0010", "Wohnen",            "Wohnungsbestand und Wohnfläche"),
    ("31111-0100", "Wohnen",            "Baugenehmigungen im Hochbau"),
    # education
    ("21111-0013", "Bildung",           "Absolventen und Abgänger nach Schulabschluss"),
    ("21311-0005", "Bildung",           "Studierende"),
    ("21311-0014", "Bildung",           "Studienanfänger"),
    # land use
    ("33111-0008", "Flächennutzung",    "Bodenfläche nach tatsächlicher Nutzung"),
    # culture
    ("21611-0003", "Kultur",            "Kinos und Filmbesuche"),
    ("21611-0102", "Kultur",            "Museen und Museumsbesuche"),
    ("21611-0201", "Kultur",            "Bibliotheken und Bibliotheksbesuche"),
    # mobility: public transport vs. car
    ("46181-0011", "Mobilität",         "Personenverkehr mit Bussen und Bahnen (ÖPNV)"),
    ("46251-0011", "Mobilität",         "Pkw-Bestand nach Kraftstoffarten"),
    ("46161-0002", "Mobilität",         "Streckenlänge des Schienennetzes"),
]

# COMMAND ----------

import io, re, time, zipfile, uuid, json, datetime as dt
import requests
import pandas as pd
from pyspark.sql import functions as F, types as T

RUN_ID = str(uuid.uuid4())
RUN_TS = dt.datetime.now(dt.timezone.utc)
HEADERS = {"username": TOKEN, "password": "", "Content-Type": "application/x-www-form-urlencoded"}


class GenesisError(RuntimeError):
    pass


def genesis_post(method: str, data: dict, retries: int = 4, timeout: int = 600) -> requests.Response:
    """POST to the GENESIS REST API with credentials in the header (recommended by the API docs)."""
    payload = {"language": "de", **data}
    last = None
    for attempt in range(1, retries + 1):
        try:
            r = requests.post(BASE_URL + method, headers=HEADERS, data=payload, timeout=timeout)
            if r.status_code == 200:
                return r
            last = f"HTTP {r.status_code}: {r.text[:200]}"
        except requests.RequestException as e:
            last = repr(e)
        time.sleep(5 * attempt)  # back-off; the API allows max. 3 parallel requests per user
    raise GenesisError(f"{method} failed after {retries} attempts: {last}")


def genesis_json(method: str, data: dict) -> dict:
    j = genesis_post(method, data).json()
    status = j.get("Status") or {}
    if isinstance(status, dict) and status.get("Type") == "Error":
        raise GenesisError(f"{method}: {status.get('Code')} {status.get('Content')}")
    return j

# COMMAND ----------

# MAGIC %md ## 1 · Login check

# COMMAND ----------

login = genesis_post("helloworld/logincheck", {}).json()
assert "erfolgreich" in str(login.get("Status", "")), "GENESIS login failed – check secret genesis/token"
print("GENESIS login OK")

# COMMAND ----------

# MAGIC %md ## 2 · Download and land the tables

# COMMAND ----------

def sanitize(col: str) -> str:
    """'1_variable_attribute_code' -> 'var1_attr_code' (Delta/SQL friendly)."""
    m = re.match(r"^(\d+)_variable_(attribute_)?(code|label)$", col)
    if m:
        return f"var{m.group(1)}_{'attr_' if m.group(2) else ''}{m.group(3)}"
    return re.sub(r"[^0-9a-zA-Z_]", "_", col).lower()


class TableTooLarge(GenesisError):
    pass


class NoValues(GenesisError):
    pass


def fetch_tablefile(code: str, start: int = None, end: int = None, _split: bool = False) -> pd.DataFrame:
    """Download a table as flat-file CSV. Tables that are too large for a synchronous download
    (GENESIS status 98) are fetched in year slices (range halved recursively) and concatenated."""
    start = int(start or START_YEAR)
    end = int(end or dt.date.today().year)
    try:
        return _fetch_range(code, start, end)
    except NoValues:
        if _split:  # year slice before the table's first year -> simply no rows
            return pd.DataFrame()
        raise
    except TableTooLarge:
        if start >= end:
            raise
        mid = (start + end) // 2
        print(f"  {code}: too large for {start}–{end}, splitting into {start}–{mid} and {mid + 1}–{end}")
        parts = [fetch_tablefile(code, start, mid, True), fetch_tablefile(code, mid + 1, end, True)]
        parts = [p for p in parts if len(p)]
        if not parts:
            raise NoValues(f"{code}: no values for {start}–{end}")
        return pd.concat(parts, ignore_index=True)


def _fetch_range(code: str, start: int, end: int) -> pd.DataFrame:
    params = {"name": code, "area": "all", "compress": "false", "startyear": str(start), "endyear": str(end), "format": "ffcsv"}
    r = genesis_post("data/tablefile", params)
    if "json" in r.headers.get("Content-Type", ""):  # the API answers errors as JSON
        st = r.json().get("Status", {})
        if str(st.get("Code")) == "98":
            raise TableTooLarge(f"{code}: {st.get('Content')}")
        if str(st.get("Code")) == "7015":
            raise NoValues(f"{code}: {st.get('Content')}")
        raise GenesisError(f"{code}: {st}")
    raw = r.content
    if raw[:2] == b"PK":  # ffcsv is delivered zipped
        z = zipfile.ZipFile(io.BytesIO(raw))
        raw = z.read(z.namelist()[0])
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = raw.decode("cp1252")
    pdf = pd.read_csv(io.StringIO(text), sep=";", dtype=str, keep_default_na=False)
    pdf.columns = [sanitize(c) for c in pdf.columns]
    return pdf


def table_metadata(code: str) -> dict:
    try:
        obj = genesis_json("metadata/table", {"name": code, "area": "all"}).get("Object") or {}
        return {"title": obj.get("Content"), "time_coverage": json.dumps(obj.get("Time"), ensure_ascii=False)[:500]}
    except Exception as e:  # metadata is nice-to-have
        return {"title": None, "time_coverage": f"error: {e}"[:500]}

# COMMAND ----------

log_rows, catalog_rows = [], []

for code, topic, description in TABLES:
    target = f"{BRONZE}.genesis_{code.replace('-', '_')}"
    t0 = time.time()
    try:
        pdf = fetch_tablefile(code)
        sdf = (
            spark.createDataFrame(pdf)
            .withColumn("_source_table", F.lit(code))
            .withColumn("_source_endpoint", F.lit(BASE_URL + "data/tablefile"))
            .withColumn("_start_year", F.lit(START_YEAR))
            .withColumn("_ingested_at", F.lit(RUN_TS))
            .withColumn("_run_id", F.lit(RUN_ID))
        )
        (sdf.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target))
        meta = table_metadata(code)
        catalog_rows.append((code, topic, description, meta["title"], meta["time_coverage"], len(pdf), RUN_TS))
        log_rows.append((RUN_ID, code, target, "SUCCESS", len(pdf), round(time.time() - t0, 1), None, RUN_TS))
        print(f"✔ {code:<11} {len(pdf):>7,} rows -> {target}")
    except Exception as e:
        log_rows.append((RUN_ID, code, target, "FAILED", 0, round(time.time() - t0, 1), str(e)[:1000], RUN_TS))
        print(f"✘ {code:<11} {e}")
    time.sleep(1)  # be polite to the public API

# COMMAND ----------

log_schema = "run_id string, table_code string, target_table string, status string, row_count long, duration_s double, error string, ingested_at timestamp"
spark.createDataFrame(log_rows, log_schema).write.mode("append").saveAsTable(f"{BRONZE}._ingestion_log")

cat_schema = "table_code string, topic string, description string, genesis_title string, time_coverage string, row_count long, ingested_at timestamp"
spark.createDataFrame(catalog_rows, cat_schema).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{BRONZE}.genesis_table_catalog")

failed = [r for r in log_rows if r[3] == "FAILED"]
display(spark.table(f"{BRONZE}._ingestion_log").where(F.col("run_id") == RUN_ID))
if failed:
    raise Exception(f"{len(failed)} table(s) failed: {[f[1] for f in failed]}")
