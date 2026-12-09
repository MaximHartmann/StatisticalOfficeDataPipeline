"""
Generates the Power BI project (PBIP: TMDL semantic model + PBIR report) for the
"Bundesländer im Vergleich" report on top of the Databricks gold layer.

    python build_pbip.py <gold_cols.json> <output_dir>

gold_cols.json: {table: [[column, databricks_type], ...]} (from information_schema.columns)
"""
import json, os, sys, uuid, shutil

GOLD_COLS = json.load(open(sys.argv[1], encoding="utf-8"))
OUT = sys.argv[2]
NAME = "StatisticalAnalysis"
HOST = "dbc-9d112bc5-27e4.cloud.databricks.com"
HTTP_PATH = "/sql/1.0/warehouses/177b1c8b252d590e"
BASE_THEMES = r"E:\PowerBI\bin\WebView2Resources\minerva\sharedresources\BaseThemes"
BASE_THEME = "CY26SU11"

SM = os.path.join(OUT, f"{NAME}.SemanticModel")
RP = os.path.join(OUT, f"{NAME}.Report")
SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition"

# dark palette
# "Graphit & Petrol": neutral dark greys, selected state petrol, Germany amber
BW, DE, OTHER = "#14B8A6", "#F5A524", "#3A4048"
PAGE_BG, CARD_BG, CARD_ALT, HEADER_BG, HOVER = "#121417", "#1C1F24", "#212429", "#16181C", "#2A2E35"
TEXT, MUTED, FAINT, GRID, BORDER = "#ECEEF1", "#9BA3AE", "#646C77", "#2A2E35", "#2E333A"
GOOD, BAD, MID = "#4ADE80", "#F87171", "#646C77"
ON_ACCENT = "#0B1F1C"            # text on petrol (selected navigation button)
RADIUS = 3                       # corner radius of cards and buttons

def gid():
    return str(uuid.uuid4())


def write(path, content):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    if not isinstance(content, str):
        content = json.dumps(content, indent=2, ensure_ascii=False)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(content)


# =====================================================================================================
# Semantic model (TMDL)
# =====================================================================================================
TYPE = {"STRING": "string", "INT": "int64", "BIGINT": "int64", "DOUBLE": "double", "BOOLEAN": "boolean",
        "TIMESTAMP": "dateTime", "DATE": "dateTime", "FLOAT": "double"}

FORMATS = {  # column -> format string
    "population": "#,0", "area_km2": "#,0", "gdp_mio_eur": "#,0", "gdp_per_capita_eur": "#,0 €",
    "share_pct": "0.00", "bw_value": "#,0.0", "germany_value": "#,0.0", "value": "#,0.0",
}
SORT_BY = {("dim_state", "state_name"): "sort_order", ("dim_state", "state_abbr"): "sort_order",
           ("dim_kpi", "kpi_label"): "sort_order"}
HIDDEN = {"loaded_at", "sort_order", "latitude", "longitude"}

GOLD_TABLES = ["dim_state", "dim_kpi", "kpi_state_year", "kpi_long", "state_scorecard", "age_distribution",
               "gender_kpi", "age_sex_distribution", "labour_sex_age"]


def m_source(table):
    return f"""let
    Quelle = Databricks.Catalogs(DatabricksHost, DatabricksHttpPath, [Catalog = null, Database = null, EnableAutomaticProxyDiscovery = null]),
    Katalog = Quelle{{[Name = "workspace", Kind = "Database"]}}[Data],
    Schema = Katalog{{[Name = "gold_tables", Kind = "Schema"]}}[Data],
    Tabelle = Schema{{[Name = "{table}", Kind = "Table"]}}[Data]
in
    Tabelle"""


def indent(text, n):
    return "\n".join(("\t" * n + line) if line.strip() else "" for line in text.splitlines())


def column_tmdl(table, col, dtype):
    lines = [f"\tcolumn {col}", f"\t\tdataType: {TYPE[dtype]}"]
    if TYPE[dtype] == "double":
        lines.append(f"\t\tformatString: {FORMATS.get(col, '#,0.00')}")
    elif TYPE[dtype] == "int64" and col != "year" and col != "age":
        lines.append("\t\tformatString: 0")
    lines.append(f"\t\tlineageTag: {gid()}")
    lines.append("\t\tsummarizeBy: none")
    lines.append(f"\t\tsourceColumn: {col}")
    if (table, col) in SORT_BY:
        lines.append(f"\t\tsortByColumn: {SORT_BY[(table, col)]}")
    if col in HIDDEN or col.startswith("_"):
        lines.append("\t\tisHidden")
    lines.append("")
    lines.append("\t\tannotation SummarizationSetBy = Automatic")
    return "\n".join(lines) + "\n"


def table_tmdl(table, cols, source):
    out = [f"table {table}", f"\tlineageTag: {gid()}", ""]
    for c, t in cols:
        out.append(column_tmdl(table, c, t))
    out.append(f"\tpartition {table} = m")
    out.append("\t\tmode: import")
    out.append("\t\tsource =")
    out.append(indent(source, 4))
    out.append("")
    out.append("\tannotation PBI_ResultType = Table")
    return "\n".join(out) + "\n"


# ---- measures ---------------------------------------------------------------------------------------
MEASURES = []  # (name, dax, format, folder, formatStringDefinition)


def M(name, dax, fmt=None, folder=None, fmt_def=None):
    if any(m[0] == name for m in MEASURES):
        return name
    MEASURES.append((name, dax.strip(), fmt, folder, fmt_def))
    return name


# ---- state selection (disconnected table "auswahl_land", default Baden-Württemberg) ----
M("Land Code", 'SELECTEDVALUE ( auswahl_land[Code], "08" )', None, "Auswahl")
M("Land Name", 'SELECTEDVALUE ( auswahl_land[Bundesland], "Baden-Württemberg" )', None, "Auswahl")
M("Land Kurz", 'IF ( [Land Code] = "13", "Meckl.-Vorpommern", [Land Name] )', None, "Auswahl")
M("Bundesland Name", 'SELECTEDVALUE ( dim_state[state_name] )', None, "Auswahl")
VC = "VAR _c = [Land Code]\n"

# time series measures on kpi_state_year (selected state / Germany)
SERIES = [
    ("Arbeitslosenquote", "unemployment_rate_pct", "0.0"),
    ("BIP je Einwohner", "gdp_per_capita_eur", "#,0 €"),
    ("Inflationsrate", "inflation_pct", "0.0"),
    ("Durchschnittsalter", "average_age", "0.0"),
    ("Wanderungssaldo je 1.000 EW", "net_migration_per_1000", "0.0"),
    ("Geburten je 1.000 EW", "births_per_1000", "0.0"),
    ("Sterbefälle je 1.000 EW", "deaths_per_1000", "0.0"),
    ("Einwohner", "population", "#,0"),
    ("Lebenserwartung", "life_expectancy_avg", "0.0"),
]
for label, col, fmt in SERIES:
    M(f"{label} Land", f"{VC}RETURN CALCULATE ( AVERAGE ( kpi_state_year[{col}] ), dim_state[state_code] = _c )", fmt, "Zeitreihen")
    M(f"{label} DE", f'CALCULATE ( AVERAGE ( kpi_state_year[{col}] ), dim_state[state_code] = "DG" )', fmt, "Zeitreihen")


def latest_states(col):
    return f"""
VAR _jahr = CALCULATE ( MAX ( kpi_state_year[year] ), REMOVEFILTERS ( kpi_state_year ), NOT ISBLANK ( kpi_state_year[{col}] ) )
RETURN
    IF (
        SELECTEDVALUE ( dim_state[state_code] ) = "DG",
        BLANK (),
        CALCULATE ( AVERAGE ( kpi_state_year[{col}] ), kpi_state_year[year] = _jahr, REMOVEFILTERS ( dim_year ) )
    )"""


M("BIP je EW aktuell (Länder)", latest_states("gdp_per_capita_eur"), "#,0 €", "Aktuelles Jahr")
M("Arbeitslosenquote aktuell (Länder)", latest_states("unemployment_rate_pct"), "0.0", "Aktuelles Jahr")
M("Einwohner aktuell (Länder)", latest_states("population"), "#,0", "Aktuelles Jahr")
M("Achse ALQ Max", "MAXX ( FILTER ( ALL ( dim_state ), dim_state[is_state] ), [Arbeitslosenquote aktuell (Länder)] ) * 1.2", "0.0", "Formatierung")
M("Balkenfarbe", f'{VC}RETURN SWITCH ( SELECTEDVALUE ( dim_state[state_code] ), _c, "{BW}", "DG", "{DE}", "{OTHER}" )', None, "Formatierung")

# KPI tiles from the state scorecard (latest available year per KPI): key -> (title, format, divisor)
TILES = {
    "population": ("Einwohner (Mio.)", "#,0.00", 1_000_000),
    "gdp_per_capita_eur": ("BIP je Einwohner (€)", "#,0", 1),
    "unemployment_rate_pct": ("Arbeitslosenquote (%)", "0.0", 1),
    "life_expectancy_avg": ("Lebenserwartung (Jahre)", "0.0", 1),
    "average_age": ("Durchschnittsalter (Jahre)", "0.0", 1),
    "inflation_pct": ("Inflationsrate (%)", "0.0", 1),
    "share_65plus_pct": ("Anteil 65 Jahre und älter (%)", "0.0", 1),
    "old_age_dependency": ("Altenquotient", "0.0", 1),
    "births_per_1000": ("Geburten je 1.000 EW", "0.0", 1),
    "gdp_growth_nominal_pct": ("BIP-Wachstum nominal (%)", "0.0", 1),
    "vacancies_per_100_unemployed": ("Offene Stellen je 100 AL", "0.0", 1),
}
for key, (label, fmt, div) in TILES.items():
    sel = f'state_scorecard[kpi_key] = "{key}", state_scorecard[state_code] = _c, REMOVEFILTERS ( dim_kpi )'
    d = f" / {div}" if div != 1 else ""
    M(f"Kachel {key}", f"{VC}RETURN CALCULATE ( SUM ( state_scorecard[state_value] ), {sel} ){d}", fmt, "Kacheln")
    M(f"Kachel {key} Info", f"""{VC}VAR _de = CALCULATE ( SUM ( state_scorecard[germany_value] ), {sel} ){d}
VAR _rk = CALCULATE ( MIN ( state_scorecard[rank_among_states] ), {sel} )
VAR _j = CALCULATE ( MAX ( state_scorecard[latest_year] ), {sel} )
RETURN _j & "  ·  DE " & FORMAT ( _de, "{fmt}" ) & "  ·  Rang " & _rk & "/16\"""", None, "Kacheln")

# scorecard: rows = dim_kpi, values for the selected state (row-wise dynamic format)
SC_FMT = 'SELECTEDVALUE ( dim_kpi[format_string], "#,0.0" )'


def sc(expr):
    return f"{VC}RETURN CALCULATE ( {expr}, state_scorecard[state_code] = _c )"


M("SC Land", sc("SUM ( state_scorecard[state_value] )"), None, "Scorecard", SC_FMT)
M("SC Deutschland", sc("SUM ( state_scorecard[germany_value] )"), None, "Scorecard", SC_FMT)
M("SC Veränderung 10 Jahre", sc("SUM ( state_scorecard[change_10y] )"), None, "Scorecard", SC_FMT)
M("SC Jahr", sc("MAX ( state_scorecard[latest_year] )"), "0", "Scorecard")
M("SC Rang", sc("MIN ( state_scorecard[rank_among_states] )"), "0", "Scorecard")
M("SC Rang bewertet", "IF ( ISBLANK ( SELECTEDVALUE ( dim_kpi[higher_is_better] ) ), BLANK (), [SC Rang] )", "0", "Scorecard")
M("SC Rangfarbe", f"""
VAR _r = [SC Rang]
VAR _h = SELECTEDVALUE ( dim_kpi[higher_is_better] )
RETURN
    SWITCH (
        TRUE (),
        ISBLANK ( _r ) || ISBLANK ( _h ), "{FAINT}",
        _r <= 4, "{GOOD}",
        _r >= 13, "{BAD}",
        "{MID}"
    )""", None, "Scorecard")
M("Titel Wo steht", '"Wo steht " & [Land Kurz] & "?"', None, "Titel")
M("Titel Scorecard", '"Scorecard " & [Land Kurz]', None, "Titel")

# dynamic KPI comparison (page "Ländervergleich")
M("KPI gewählt", """
VAR _one = SELECTEDVALUE ( dim_kpi[kpi_key] )
VAR _first = MAXX ( TOPN ( 1, VALUES ( dim_kpi ), dim_kpi[sort_order], ASC ), dim_kpi[kpi_key] )
RETURN COALESCE ( _one, _first, "gdp_per_capita_eur" )""", None, "Vergleich")
M("Jahr gewählt", """
VAR _k = [KPI gewählt]
RETURN
    IF (
        ISFILTERED ( dim_year[year] ),
        MAX ( dim_year[year] ),
        CALCULATE ( MAX ( kpi_long[year] ), REMOVEFILTERS ( dim_kpi ), dim_kpi[kpi_key] = _k, REMOVEFILTERS ( dim_state ), REMOVEFILTERS ( dim_year ) )
    )""", "0", "Vergleich")
FMT_DEF = 'LOOKUPVALUE ( dim_kpi[format_string], dim_kpi[kpi_key], [KPI gewählt] )'


def kpi_value(extra=""):
    return f"""{VC}VAR _k = [KPI gewählt]
VAR _j = [Jahr gewählt]
RETURN CALCULATE ( SUM ( kpi_long[value] ), REMOVEFILTERS ( dim_kpi ), dim_kpi[kpi_key] = _k, dim_year[year] = _j{extra} )"""


M("Wert", kpi_value(), None, "Vergleich", FMT_DEF)
M("Wert (Länder)", 'IF ( SELECTEDVALUE ( dim_state[state_code] ) = "DG", BLANK (), [Wert] )', None, "Vergleich", FMT_DEF)
M("Wert Land", kpi_value(", dim_state[state_code] = _c"), None, "Vergleich", FMT_DEF)
M("Wert Deutschland", kpi_value(', dim_state[state_code] = "DG"'), None, "Vergleich", FMT_DEF)
M("Abweichung Land zu DE", "[Wert Land] - [Wert Deutschland]", None, "Vergleich", FMT_DEF)
M("Rang Land", f"""{VC}VAR _k = [KPI gewählt]
VAR _j = [Jahr gewählt]
RETURN CALCULATE ( MIN ( kpi_long[rank_among_states] ), REMOVEFILTERS ( dim_kpi ), dim_kpi[kpi_key] = _k, dim_year[year] = _j, dim_state[state_code] = _c )""", "0", "Vergleich")
M("Achse Jahr Start KPI", """
VAR _k = [KPI gewählt]
RETURN CALCULATE ( MIN ( kpi_long[year] ), REMOVEFILTERS ( dim_kpi ), dim_kpi[kpi_key] = _k, REMOVEFILTERS ( dim_state ), REMOVEFILTERS ( dim_year ) )""", "0", "Formatierung")
M("Titel Thema", '"Kennzahlen zum Thema " & SELECTEDVALUE ( dim_kpi[category] ) & " · " & [Land Kurz]', None, "Titel")
M("Rang Land Text", '"Platz " & [Rang Land] & " von 16"', None, "Vergleich")
M("KPI Titel", """
VAR _l = LOOKUPVALUE ( dim_kpi[kpi_label], dim_kpi[kpi_key], [KPI gewählt] )
VAR _u = LOOKUPVALUE ( dim_kpi[unit], dim_kpi[kpi_key], [KPI gewählt] )
RETURN _l & IF ( _u <> "", " (" & _u & ")" )""", None, "Vergleich")
M("Titel Ranking", '[KPI Titel] & " · alle Länder · " & [Jahr gewählt]', None, "Titel")
M("Titel Zeitreihe", '[KPI Titel] & " · " & [Land Kurz] & " vs. Deutschland"', None, "Titel")
M("Titel Abweichung", '"Abweichung " & [Land Kurz] & " zu Deutschland · " & [KPI Titel]', None, "Titel")
M("Titel Wert Land", '[Land Kurz] & " · " & [Jahr gewählt]', None, "Titel")
M("KPI Bedeutung", """
VAR _k = [KPI gewählt]
VAR _l = LOOKUPVALUE ( dim_kpi[kpi_label], dim_kpi[kpi_key], _k )
VAR _u = LOOKUPVALUE ( dim_kpi[unit], dim_kpi[kpi_key], _k )
RETURN _l & IF ( _u <> "", "  ·  Einheit: " & _u )""", None, "Titel")
M("Rang Bedeutung", """
VAR _h = LOOKUPVALUE ( dim_kpi[higher_is_better], dim_kpi[kpi_key], [KPI gewählt] )
RETURN "unter 16 Ländern  ·  Platz 1 = " & IF ( _h == FALSE (), "niedrigster", "höchster" ) & " Wert" """, None, "Titel")
M("Titel Wert DE", '"Deutschland · " & [Jahr gewählt]', None, "Titel")
M("Titel Rang Land", '"Rang " & [Land Kurz]', None, "Titel")

# demography
age_year = "VAR _j = CALCULATE ( MAX ( age_distribution[year] ), REMOVEFILTERS ( age_distribution ) )"
for _nm, _code in (("Land", "_c"), ("DE", '"DG"')):
    M(f"Altersanteil {_nm}", f"""{VC}{age_year}
RETURN
    IF (
        MAX ( age_distribution[age] ) >= 90,
        BLANK (),
        CALCULATE ( SUM ( age_distribution[share_pct] ), age_distribution[state_code] = {_code}, age_distribution[year] = _j )
    )""", "0.00", "Demografie")
M("Titel Altersstruktur", f'{age_year}\nRETURN "Altersstruktur " & _j & " · " & [Land Kurz] & " vs. Deutschland (% je Altersjahr)"', None, "Titel")
M("Titel Geburten Sterbefälle", '"Geburten und Sterbefälle je 1.000 Einwohner · " & [Land Kurz]', None, "Titel")

# ---- women & men (gold_tables.gender_kpi: kpi_key x sex W/M; gold_tables.age_sex_distribution) ----
SEX = {"W": "Frauen", "M": "Männer"}


def g_series(kpi, sex, code="_c"):
    return (f"{VC}RETURN CALCULATE ( AVERAGE ( gender_kpi[value] ), gender_kpi[kpi_key] = \"{kpi}\", "
            f"gender_kpi[sex] = \"{sex}\", dim_state[state_code] = {code} )")


def g_latest(kpi, sex, code="_c"):
    return f"""{VC}VAR _j = CALCULATE ( MAX ( gender_kpi[year] ), gender_kpi[kpi_key] = "{kpi}", REMOVEFILTERS ( gender_kpi ), REMOVEFILTERS ( dim_state ), REMOVEFILTERS ( dim_year ) )
RETURN CALCULATE ( AVERAGE ( gender_kpi[value] ), gender_kpi[kpi_key] = "{kpi}", gender_kpi[sex] = "{sex}", gender_kpi[year] = _j, dim_state[state_code] = {code}, REMOVEFILTERS ( dim_year ) )"""


def g_year(kpi):
    return f'CALCULATE ( MAX ( gender_kpi[year] ), gender_kpi[kpi_key] = "{kpi}", REMOVEFILTERS ( gender_kpi ), REMOVEFILTERS ( dim_state ), REMOVEFILTERS ( dim_year ) )'


GENDER_KPIS = {"life_expectancy": ("Lebenserwartung", "0.0"), "unemployment_rate": ("Arbeitslosenquote", "0.0")}
for kpi, (lbl, fmt) in GENDER_KPIS.items():
    for sx, sxl in SEX.items():
        M(f"{lbl} {sxl} Land", g_series(kpi, sx), fmt, "Frauen & Männer")
        M(f"{lbl} {sxl} DE", g_series(kpi, sx, '"DG"'), fmt, "Frauen & Männer")
        M(f"{lbl} {sxl} aktuell", g_latest(kpi, sx), fmt, "Frauen & Männer")
        M(f"{lbl} {sxl} aktuell DE", g_latest(kpi, sx, '"DG"'), fmt, "Frauen & Männer")
        M(f"{lbl} {sxl} Info",
          f'{g_year(kpi)} & "  ·  DE " & FORMAT ( [{lbl} {sxl} aktuell DE], "{fmt}" )', None, "Frauen & Männer")
M("Lebenserwartung Vorsprung Frauen", "[Lebenserwartung Frauen aktuell] - [Lebenserwartung Männer aktuell]", "0.0", "Frauen & Männer")
M("Lebenserwartung Vorsprung Frauen Info",
  f'{g_year("life_expectancy")} & "  ·  DE " & FORMAT ( [Lebenserwartung Frauen aktuell DE] - [Lebenserwartung Männer aktuell DE], "0.0" ) & " Jahre"',
  None, "Frauen & Männer")
M("Frauenanteil", f"""{VC}VAR _j = {g_year("population")}
VAR _w = CALCULATE ( SUM ( gender_kpi[value] ), gender_kpi[kpi_key] = "population", gender_kpi[sex] = "W", gender_kpi[year] = _j, dim_state[state_code] = _c, REMOVEFILTERS ( dim_year ) )
VAR _m = CALCULATE ( SUM ( gender_kpi[value] ), gender_kpi[kpi_key] = "population", gender_kpi[sex] = "M", gender_kpi[year] = _j, dim_state[state_code] = _c, REMOVEFILTERS ( dim_year ) )
RETURN DIVIDE ( _w, _w + _m ) * 100""", "0.0", "Frauen & Männer")
M("Frauenanteil Info", f'{g_year("population")} & "  ·  " & FORMAT ( DIVIDE ( [Frauenanteil], 100 - [Frauenanteil] ) * 100, "0" ) & " Frauen je 100 Männer"', None, "Frauen & Männer")
M("Lebenserwartung Vorsprung Frauen (Länder)", f"""
VAR _j = {g_year("life_expectancy")}
VAR _w = CALCULATE ( AVERAGE ( gender_kpi[value] ), gender_kpi[kpi_key] = "life_expectancy", gender_kpi[sex] = "W", gender_kpi[year] = _j, REMOVEFILTERS ( dim_year ) )
VAR _m = CALCULATE ( AVERAGE ( gender_kpi[value] ), gender_kpi[kpi_key] = "life_expectancy", gender_kpi[sex] = "M", gender_kpi[year] = _j, REMOVEFILTERS ( dim_year ) )
RETURN IF ( SELECTEDVALUE ( dim_state[state_code] ) = "DG", BLANK (), _w - _m )""", "0.0", "Frauen & Männer")
pyr_year = "VAR _j = CALCULATE ( MAX ( age_sex_distribution[year] ), REMOVEFILTERS ( age_sex_distribution ) )"
for sx, sxl in SEX.items():
    sign = "-1 * " if sx == "M" else ""
    M(f"Pyramide {sxl}", f"""{VC}{pyr_year}
RETURN {sign}CALCULATE ( SUM ( age_sex_distribution[share_pct] ), age_sex_distribution[sex] = "{sx}", age_sex_distribution[state_code] = _c, age_sex_distribution[year] = _j )""",
      "0.0;0.0", "Frauen & Männer")
M("Titel Pyramide", f'{pyr_year}\nRETURN "Alterspyramide " & [Land Kurz] & " " & _j & " (% der Bevölkerung)"', None, "Titel")
M("Titel LE Geschlecht", '"Lebenserwartung (Jahre) · " & [Land Kurz]', None, "Titel")
M("Titel ALQ Geschlecht", '"Arbeitslosenquote (%) · " & [Land Kurz]', None, "Titel")

# ---- labour market by sex & age (gold_tables.labour_sex_age; slicers auswahl_geschlecht / auswahl_alter) ----
AM_SEL = """VAR _s = SELECTEDVALUE ( auswahl_geschlecht[Code], "Alle" )
VAR _age = ISFILTERED ( auswahl_alter )
VAR _lo = IF ( _age, MIN ( auswahl_alter[Alter] ), 15 )
VAR _hi = IF ( _age, MAX ( auswahl_alter[AlterBis] ), 64 )
VAR _j = IF ( ISINSCOPE ( dim_year[year] ), MAX ( dim_year[year] ), CALCULATE ( MAX ( labour_sex_age[year] ), REMOVEFILTERS () ) )
"""


def am(expr, code, sex=None):
    sx = f'"{sex}"' if sex else "_s"
    return f"""{VC}{AM_SEL}RETURN
    CALCULATE ( {expr}, labour_sex_age[state_code] = {code}, labour_sex_age[sex] = {sx},
        labour_sex_age[age_from] = _lo, labour_sex_age[age_to] = _hi, labour_sex_age[year] = _j )"""


STATE_CTX = 'SELECTEDVALUE ( dim_state[state_code] )'
AM_RATES = [("Erwerbstätigenquote", "employed", "population"), ("Erwerbsquote", "labour_force", "population"),
            ("Erwerbslosenquote", "unemployed", "labour_force")]
for _lbl, _num, _den in AM_RATES:
    _e = f"DIVIDE ( SUM ( labour_sex_age[{_num}] ), SUM ( labour_sex_age[{_den}] ) ) * 100"
    M(f"{_lbl} Auswahl Land", am(_e, "_c"), "0.0", "Arbeitsmarkt")
    M(f"{_lbl} Auswahl DE", am(_e, '"DG"'), "0.0", "Arbeitsmarkt")
    M(f"{_lbl} Auswahl (Länder)", f'IF ( {STATE_CTX} = "DG", BLANK (), {am(_e, STATE_CTX).replace(VC, "")} )', "0.0", "Arbeitsmarkt")
    for _sx in ("Frauen", "Männer"):
        M(f"{_lbl} {_sx} Land", am(_e, "_c", _sx), "0.0", "Arbeitsmarkt")
    M(f"Kachel AM {_lbl}", f'VAR _v = [{_lbl} Auswahl Land]\nRETURN IF ( ISBLANK ( _v ), "n. v.", FORMAT ( _v, "0.0" ) )', None, "Arbeitsmarkt")
    M(f"Kachel AM {_lbl} Info", f'VAR _d = [{_lbl} Auswahl DE]\nRETURN [AM Jahr] & "  ·  DE " & IF ( ISBLANK ( _d ), "n. v.", FORMAT ( _d, "0.0" ) )',
      None, "Arbeitsmarkt")
for _lbl, _col in (("Erwerbstätige", "employed"), ("Erwerbslose", "unemployed"), ("Bevölkerung", "population")):
    M(f"{_lbl} Auswahl Land", am(f"SUM ( labour_sex_age[{_col}] )", "_c"), "#,0", "Arbeitsmarkt")
    M(f"Kachel AM {_lbl}", f'VAR _v = [{_lbl} Auswahl Land]\nRETURN IF ( ISBLANK ( _v ), "n. v.", FORMAT ( _v, "#,0" ) )', None, "Arbeitsmarkt")
M("AM Jahr", "CALCULATE ( MAX ( labour_sex_age[year] ), REMOVEFILTERS () )", "0", "Arbeitsmarkt")
M("AM Gruppe", f"""{AM_SEL}RETURN
    IF ( _s = "Alle", "Frauen und Männer", _s ) & ", " & _lo & IF ( _hi = 99, " Jahre und älter", "–" & _hi & " Jahre" )""", None, "Arbeitsmarkt")
M("Kachel AM Bevölkerung Info", '[AM Jahr] & "  ·  " & [AM Gruppe]', None, "Arbeitsmarkt")
M("Kachel AM Erwerbstätige Info", '[AM Jahr] & "  ·  Erwerbslose: " & [Kachel AM Erwerbslose]', None, "Arbeitsmarkt")
M("AM Auswahl Text", '[Land Name] & "  ·  " & [AM Gruppe] & "  ·  Mikrozensus " & [AM Jahr]', None, "Arbeitsmarkt")
for _lbl, _ in [(r[0], None) for r in AM_RATES]:
    M(f"Titel AM {_lbl}", f'"{_lbl} (%) · " & [Land Kurz] & " vs. Deutschland"', None, "Titel")
M("Titel AM Altersprofil", '"Erwerbstätigenquote nach Alter (%) · " & [Land Kurz] & " " & [AM Jahr]', None, "Titel")
M("Titel AM Ranking", '"Erwerbstätigenquote (%) der Auswahl · alle Länder · " & [AM Jahr]', None, "Titel")

M("Achse Jahr Ende", "CALCULATE ( MAX ( kpi_state_year[year] ), REMOVEFILTERS () )", "0", "Formatierung")
M("Datenstand", '"Datenstand: " & FORMAT ( MAX ( kpi_state_year[loaded_at] ), "DD.MM.YYYY HH:mm" ) & "   ·   Quelle: Statistisches Bundesamt (Destatis), GENESIS-Online · Datenlizenz dl-de/by-2-0"', None, "Info")


def calc_table_tmdl(name, cols_, source):
    """Calculated (disconnected) helper table. cols_: (column, dataType, extra property or None)."""
    out = [f"table {name}", f"\tlineageTag: {gid()}", ""]
    for c, t, extra in cols_:
        out += [f"\tcolumn {c}", f"\t\tdataType: {t}", f"\t\tlineageTag: {gid()}", "\t\tsummarizeBy: none",
                "\t\tisNameInferred", f"\t\tsourceColumn: [{c}]"]
        if extra:
            out.append(f"\t\t{extra}")
        out.append("")
    out += [f"\tpartition {name} = calculated", "\t\tmode: import", f"\t\tsource = {source}", ""]
    return "\n".join(out) + "\n"


AGE_GROUPS = [(15 + 5 * i, 19 + 5 * i) for i in range(12)] + [(75, 99)]
def helper_tables():
    sex = calc_table_tmdl("auswahl_geschlecht",
                          [("Geschlecht", "string", "sortByColumn: Sortierung"), ("Code", "string", "isHidden"),
                           ("Sortierung", "int64", "isHidden")],
                          'DATATABLE ( "Geschlecht", STRING, "Code", STRING, "Sortierung", INTEGER, '
                          '{ { "Frauen und Männer", "Alle", 1 }, { "Nur Frauen", "Frauen", 2 }, { "Nur Männer", "Männer", 3 } } )')
    rows = ", ".join('{ "%s", %d, %d }' % (f"{a}+" if b == 99 else f"{a}–{b}", a, b) for a, b in AGE_GROUPS)
    age = calc_table_tmdl("auswahl_alter",
                          [("Altersgruppe", "string", "sortByColumn: Alter"), ("Alter", "int64", None), ("AlterBis", "int64", "isHidden")],
                          f'DATATABLE ( "Altersgruppe", STRING, "Alter", INTEGER, "AlterBis", INTEGER, {{ {rows} }} )')
    return {"auswahl_geschlecht": sex, "auswahl_alter": age}


def selection_table_tmdl():
    """Disconnected state list for the (synced) state slicer; measures read it via [Land Code]."""
    cols_ = [("Bundesland", "string", None), ("Code", "string", None), ("Sortierung", "int64", "isHidden")]
    out = ["table auswahl_land", f"\tlineageTag: {gid()}", ""]
    for c, t, extra in cols_:
        out += [f"\tcolumn {c}", f"\t\tdataType: {t}", f"\t\tlineageTag: {gid()}", "\t\tsummarizeBy: none",
                "\t\tisNameInferred", f"\t\tsourceColumn: [{c}]"]
        if extra:
            out.append(f"\t\t{extra}")
        out.append("")
    out += ["\tpartition auswahl_land = calculated", "\t\tmode: import",
            '\t\tsource = SELECTCOLUMNS ( FILTER ( dim_state, dim_state[is_state] ), "Bundesland", dim_state[state_name], '
            '"Code", dim_state[state_code], "Sortierung", dim_state[sort_order] )', ""]
    return "\n".join(out) + "\n"


def measures_table_tmdl():
    out = ["table Kennzahlen", f"\tlineageTag: {gid()}", ""]
    for name, dax, fmt, folder, fmt_def in MEASURES:
        q = f"'{name}'"
        if "\n" in dax:
            out.append(f"\tmeasure {q} = ```")
            out.append(indent(dax, 3))
            out.append("\t\t\t```")
        else:
            out.append(f"\tmeasure {q} = {dax}")
        if fmt:
            out.append(f"\t\tformatString: {fmt}")
        if folder:
            out.append(f"\t\tdisplayFolder: {folder}")
        out.append(f"\t\tlineageTag: {gid()}")
        if fmt_def:  # child object -> must come after all plain properties
            out.append("")
            out.append(f"\t\tformatStringDefinition = {fmt_def}")
        out.append("")
    out += ["\tcolumn Hilfsspalte", "\t\tdataType: int64", "\t\tformatString: 0", "\t\tisHidden",
            f"\t\tlineageTag: {gid()}", "\t\tsummarizeBy: none", "\t\tisNameInferred", "\t\tsourceColumn: [Hilfsspalte]", "",
            "\tpartition Kennzahlen = calculated", "\t\tmode: import", '\t\tsource = ROW ( "Hilfsspalte", 0 )', ""]
    return "\n".join(out) + "\n"


def build_model():
    d = os.path.join(SM, "definition")
    write(os.path.join(SM, "definition.pbism"), {"version": "4.0", "settings": {}})
    write(os.path.join(SM, ".platform"), {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": "SemanticModel", "displayName": NAME}, "config": {"version": "2.0", "logicalId": gid()}})
    write(os.path.join(d, "database.tmdl"), "database\n\tcompatibilityLevel: 1601\n")
    tables = GOLD_TABLES + ["dim_year", "auswahl_land", "auswahl_geschlecht", "auswahl_alter", "Kennzahlen"]
    model = ["model Model", "\tculture: de-DE", "\tdefaultPowerBIDataSourceVersion: powerBI_V3",
             "\tdiscourageImplicitMeasures", "\tsourceQueryCulture: de-DE", "\tdataAccessOptions",
             "\t\tlegacyRedirects", "\t\treturnErrorValuesAsNull", "",
             "annotation __PBI_TimeIntelligenceEnabled = 0", "",
             'annotation PBI_QueryOrder = ' + json.dumps(["DatabricksHost", "DatabricksHttpPath"] + GOLD_TABLES + ["dim_year"]), ""]
    model += [f"ref table {t}" for t in tables]
    write(os.path.join(d, "model.tmdl"), "\n".join(model) + "\n")
    write(os.path.join(d, "expressions.tmdl"),
          f'expression DatabricksHost = "{HOST}" meta [IsParameterQuery = true, Type = "Text", IsParameterQueryRequired = true]\n'
          f"\tlineageTag: {gid()}\n\n\tannotation PBI_ResultType = Text\n\n"
          f'expression DatabricksHttpPath = "{HTTP_PATH}" meta [IsParameterQuery = true, Type = "Text", IsParameterQueryRequired = true]\n'
          f"\tlineageTag: {gid()}\n\n\tannotation PBI_ResultType = Text\n")
    for t in GOLD_TABLES:
        write(os.path.join(d, "tables", f"{t}.tmdl"), table_tmdl(t, GOLD_COLS[t], m_source(t)))
    year_src = """let
    Jahre = {2000 .. Date.Year(DateTime.LocalNow())},
    Tabelle = Table.FromList(Jahre, Splitter.SplitByNothing(), type table [year = Int64.Type])
in
    Tabelle"""
    write(os.path.join(d, "tables", "dim_year.tmdl"), table_tmdl("dim_year", [("year", "INT")], year_src))
    write(os.path.join(d, "tables", "auswahl_land.tmdl"), selection_table_tmdl())
    for t, txt in helper_tables().items():
        write(os.path.join(d, "tables", f"{t}.tmdl"), txt)
    write(os.path.join(d, "tables", "Kennzahlen.tmdl"), measures_table_tmdl())
    rels = [("kpi_state_year", "state_code", "dim_state", "state_code"),
            ("kpi_state_year", "year", "dim_year", "year"),
            ("kpi_long", "state_code", "dim_state", "state_code"),
            ("kpi_long", "kpi_key", "dim_kpi", "kpi_key"),
            ("kpi_long", "year", "dim_year", "year"),
            ("age_distribution", "year", "dim_year", "year"),
            ("state_scorecard", "kpi_key", "dim_kpi", "kpi_key"),
            ("gender_kpi", "state_code", "dim_state", "state_code"),
            ("gender_kpi", "year", "dim_year", "year")]
    txt = []
    for ft, fc, tt, tc in rels:
        txt += [f"relationship {gid()}", f"\tfromColumn: {ft}.{fc}", f"\ttoColumn: {tt}.{tc}", ""]
    write(os.path.join(d, "relationships.tmdl"), "\n".join(txt))


# =====================================================================================================
# Report (PBIR)
# =====================================================================================================
def lit(v):
    return {"expr": {"Literal": {"Value": v}}}


def s(text):  # string literal
    return lit("'" + text.replace("'", "''") + "'")


def num(n):
    return lit(f"{n}D")


TRUE, FALSE = lit("true"), lit("false")


def color(hex_):
    return {"solid": {"color": s(hex_)}}


def color_expr(measure_field):
    return {"solid": {"color": {"expr": measure_field}}}


def col(table, c):
    return {"Column": {"Expression": {"SourceRef": {"Entity": table}}, "Property": c}}


def meas(name):
    return {"Measure": {"Expression": {"SourceRef": {"Entity": "Kennzahlen"}}, "Property": name}}


def ref(field):
    k = "Measure" if "Measure" in field else "Column"
    return f'{field[k]["Expression"]["SourceRef"]["Entity"]}.{field[k]["Property"]}'


def proj(field, display=None):
    p = {"field": field, "queryRef": ref(field), "nativeQueryRef": ref(field).split(".", 1)[1]}
    if display:
        p["displayName"] = display
    return p


def props(**kw):
    return [{"properties": kw}]


NO_CHROME = {"background": props(show=FALSE), "border": props(show=FALSE), "dropShadow": props(show=FALSE),
             "title": props(show=FALSE), "visualHeader": props(show=FALSE)}


def axes(categorical=False, value_axis=True, cat_titles=False):
    ca = {"showAxisTitle": TRUE if cat_titles else FALSE, "labelColor": color(MUTED), "fontSize": num(9)}
    if categorical:  # year axis: continuous, 2000 .. latest data year (dynamic via measure)
        ca.update(axisType=s("Scalar"), start=num(2000), end={"expr": meas("Achse Jahr Ende")})
    va = {"show": TRUE if value_axis else FALSE, "showAxisTitle": TRUE if cat_titles else FALSE,
          "labelColor": color(MUTED), "gridlineColor": color(GRID), "fontSize": num(9)}
    if cat_titles:
        ca["titleColor"] = color(MUTED)
        va["titleColor"] = color(MUTED)
    return {"categoryAxis": props(**ca), "valueAxis": props(**va)}


def legend():
    return {"legend": props(show=TRUE, position=s("Top"), labelColor=color(MUTED), fontSize=num(9))}


def series_colors(pairs):
    return {"dataPoint": [{"properties": {"fill": color(c)}, "selector": {"metadata": ref(f)}} for f, c in pairs]}


# ---- layout grid (canvas 1280 x 720) -------------------------------------------------------------------
CW, CH = 1280, 720
MX, GAP = 16, 12
TOP, BOTTOM = 76, 690           # content area (header above, footer below)
CONTENT_W = CW - 2 * MX         # 1248


def cols(n, x0=MX, width=CONTENT_W):
    """x positions and width of n equally wide columns."""
    w = (width - (n - 1) * GAP) / n
    return [round(x0 + i * (w + GAP)) for i in range(n)], int(w)


PAGES = []


class Page:
    def __init__(self, name, nav_label, title, subtitle):
        self.name, self.nav_label, self.title, self.subtitle = name, nav_label, title, subtitle
        self.visuals, self.interactions, self.filters = [], [], []
        PAGES.append(self)
        self.header()
        self.footer()

    def add(self, name, vtype, x, y, w, h, roles=None, title=None, subtitle=None, objects=None, vco=None, sort=None, z=None,
            extra=None):
        visual = {"visualType": vtype, **(extra or {})}
        if roles:
            visual["query"] = {"queryState": {r: {"projections": [proj(*f) if isinstance(f, tuple) else proj(f) for f in fs]}
                                              for r, fs in roles.items()}}
            if sort:
                visual["query"]["sortDefinition"] = {"sort": [{"field": sort[0], "direction": sort[1]}], "isDefaultSort": False}
        if objects:
            visual["objects"] = objects
        v = dict(vco or {})
        if title is not None:
            v["title"] = props(show=TRUE, text={"expr": title} if isinstance(title, dict) else s(title),
                               fontColor=color(TEXT), fontSize=num(11))
        if subtitle is not None:
            v["subTitle"] = props(show=TRUE, text=s(subtitle), fontColor=color(MUTED), fontSize=num(9))
        if v:
            visual["visualContainerObjects"] = v
        self.visuals.append({
            "$schema": f"{SCHEMA}/visualContainer/1.8.0/schema.json",
            "name": name,
            "position": {"x": x, "y": y, "z": z if z is not None else 1000 + len(self.visuals) * 100,
                         "height": h, "width": w, "tabOrder": len(self.visuals) * 100},
            "visual": visual,
        })
        return name

    # ---- page chrome ----
    def header(self):
        para = [
            {"textRuns": [{"value": self.title, "textStyle": {"fontWeight": "bold", "fontSize": "18pt", "color": TEXT, "fontFamily": "Segoe UI Semibold"}}]},
            {"textRuns": [{"value": self.subtitle, "textStyle": {"fontSize": "9pt", "color": MUTED}}]},
        ]
        self.add("hdr_" + self.name, "textbox", 0, 0, CW, 64,
                 objects={"general": [{"properties": {"paragraphs": para}}]},
                 vco={"background": props(show=TRUE, color=color(HEADER_BG), transparency=num(0)),
                      "border": props(show=FALSE), "dropShadow": props(show=FALSE), "visualHeader": props(show=FALSE),
                      "padding": props(top=num(8), left=num(20), bottom=num(0), right=num(0))}, z=0)
        # page navigation (highlights the current page automatically via the "selected" state)
        states = lambda key, default, hover, selected: [
            {"properties": {key: color(default)}, "selector": {"id": "default"}},
            {"properties": {key: color(hover)}, "selector": {"id": "hover"}},
            {"properties": {key: color(selected)}, "selector": {"id": "selected"}}]
        fill = [{"properties": {"show": TRUE}}] + states("fillColor", CARD_BG, HOVER, BW)
        text = [{"properties": {"show": TRUE, "fontSize": num(9), "fontFamily": s("Segoe UI Semibold")}}] + states("fontColor", MUTED, TEXT, ON_ACCENT)
        # state selection, synced across all pages (default: Baden-Württemberg)
        land_default = {"filter": {"Version": 2, "From": [{"Name": "a", "Entity": "auswahl_land", "Type": 0}],
                                   "Where": [{"Condition": {"In": {
                                       "Expressions": [{"Column": {"Expression": {"SourceRef": {"Source": "a"}}, "Property": "Bundesland"}}],
                                       "Values": [[{"Literal": {"Value": "'Baden-Württemberg'"}}]]}}}]}}
        self.add("slc_land_" + self.name, "slicer", 380, 14, 236, 36,
                 roles={"Values": [(col("auswahl_land", "Bundesland"), "Bundesland")]},
                 objects={"data": props(mode=s("Dropdown")), "selection": props(singleSelect=TRUE),
                          "header": props(show=FALSE),
                          "items": props(fontColor=color(TEXT), background=color(CARD_BG), fontSize=num(12),
                                         fontFamily=s("Segoe UI Semibold"), outlineColor=color(BW), outline=s("Frame")),
                          "general": props(filter=land_default)},
                 vco={"background": props(show=FALSE), "border": props(show=FALSE), "dropShadow": props(show=FALSE),
                      "title": props(show=FALSE), "visualHeader": props(show=FALSE),
                      "padding": props(top=num(0), bottom=num(0), left=num(0), right=num(0))},
                 z=50000, extra={"syncGroup": {"groupName": "Bundesland", "fieldChanges": True, "filterChanges": True}})
        nav_x = 628
        self.add("nav_" + self.name, "pageNavigator", nav_x, 14, CW - MX - nav_x, 36,
                 objects={"fill": fill, "text": text,
                          "outline": [{"properties": {"show": TRUE, "roundEdge": num(RADIUS)}}] + states("lineColor", BORDER, BW, BW),
                          "shape": props(tileShape=s("rectangleRounded"), roundEdge=num(RADIUS))},
                 vco={"background": props(show=FALSE), "border": props(show=FALSE), "dropShadow": props(show=FALSE),
                      "title": props(show=FALSE), "visualHeader": props(show=FALSE),
                      "padding": props(top=num(0), bottom=num(0), left=num(0), right=num(0))},
                 z=50000)

    def footer(self):
        self.add("ftr_" + self.name, "card", MX, BOTTOM + 4, CONTENT_W, 22, roles={"Values": [meas("Datenstand")]},
                 objects={"labels": props(fontSize=num(8), color=color(FAINT)), "categoryLabels": props(show=FALSE)},
                 vco=dict(NO_CHROME, padding=props(top=num(0), bottom=num(0), left=num(0), right=num(0))))

    # ---- building blocks ----
    def tile(self, key, x, y, w, h=110, title=None, value=None, info=None):
        """KPI tile = value card (static title) + transparent info card at the bottom."""
        label = title or TILES[key][0]
        value = value or f"Kachel {key}"
        info = info or f"Kachel {key} Info"
        self.add(f"tile_{key}", "card", x, y, w, h, roles={"Values": [(meas(value), label)]},
                 objects={"labels": props(fontSize=num(22), color=color(TEXT), labelDisplayUnits=num(1)),
                          "categoryLabels": props(show=FALSE)},
                 vco={"title": props(show=TRUE, text=s(label), fontColor=color(MUTED), fontSize=num(10)),
                      "padding": props(top=num(8), bottom=num(26), left=num(10), right=num(10))})
        self.add(f"tinfo_{key}", "card", x + 8, y + h - 30, w - 16, 24, roles={"Values": [meas(info)]},
                 objects={"labels": props(fontSize=num(9), color=color(MUTED)), "categoryLabels": props(show=FALSE)},
                 vco=dict(NO_CHROME, padding=props(top=num(0), bottom=num(0), left=num(0), right=num(0))),
                 z=40000 + len(self.visuals))

    def tiles(self, keys, y=TOP, h=110):
        xs, w = cols(len(keys))
        for k, x in zip(keys, xs):
            if isinstance(k, tuple):   # custom tile: (key, title, value measure, info measure)
                self.tile(k[0], x, y, w, h, title=k[1], value=k[2], info=k[3])
            else:
                self.tile(k, x, y, w, h)
        return y + h + GAP

    def land_de(self, name, label, x, y, w, h, title, vtype="lineChart", subtitle=None):
        """Time series: selected state vs. Germany, with a dynamic title."""
        t = M(f"Titel {label}", f'"{title} · " & [Land Kurz] & " vs. Deutschland"', None, "Titel")
        objs = {**legend(), **axes(categorical=True),
                **series_colors([(meas(f"{label} Land"), BW), (meas(f"{label} DE"), DE)])}
        if vtype == "lineChart":
            objs["lineStyles"] = props(strokeWidth=num(3), showMarker=TRUE, markerSize=num(3))
        return self.add(name, vtype, x, y, w, h,
                        roles={"Category": [(col("dim_year", "year"), "Jahr")],
                               "Y": [(meas(f"{label} Land"), "Ausgewähltes Land"), (meas(f"{label} DE"), "Deutschland")]},
                        title=meas(t), subtitle=subtitle, objects=objs, sort=(col("dim_year", "year"), "Ascending"))


def bar_highlight_objects():
    return {"dataPoint": [{"properties": {"fill": color_expr(meas("Balkenfarbe"))},
                           "selector": {"data": [{"dataViewWildcard": {"matchingOption": 1}}]}}],
            "labels": props(show=TRUE, fontSize=num(9), color=color(TEXT), labelDisplayUnits=num(1)),
            **axes(value_axis=False)}


def kpi_card_objects(c, size=20):
    return {"labels": props(fontSize=num(size), color=color(c), labelDisplayUnits=num(1)),
            "categoryLabels": props(show=FALSE)}


def card_title_sub(t, sub):
    o = card_title(t)
    o["subTitle"] = props(show=TRUE, text={"expr": sub}, fontColor=color(TEXT), fontSize=num(9), titleWrap=TRUE)
    return o


def card_title(t):
    return {"title": props(show=TRUE, text={"expr": t} if isinstance(t, dict) else s(t), fontColor=color(MUTED), fontSize=num(10),
                           titleWrap=FALSE)}


def region_color(value, c):
    return {"properties": {"fill": color(c)},
            "selector": {"data": [{"scopeId": {"Comparison": {"ComparisonKind": 0, "Left": col("dim_state", "region_type"),
                                                              "Right": {"Literal": {"Value": f"'{value}'"}}}}}]}}


def in_filter(entity, prop, literal):
    """Filter definition 'entity[prop] IN (literal)' (literal already DAX/PBIR formatted, e.g. "'Text'" or "true")."""
    return {"Version": 2, "From": [{"Name": "f", "Entity": entity, "Type": 0}],
            "Where": [{"Condition": {"In": {"Expressions": [{"Column": {"Expression": {"SourceRef": {"Source": "f"}}, "Property": prop}}],
                                            "Values": [[{"Literal": {"Value": literal}}]]}}}]}


def page_filter(name, entity, prop, literal):
    return {"name": name, "field": col(entity, prop), "type": "Categorical",
            "filter": in_filter(entity, prop, literal), "howCreated": "User"}


ROW1 = TOP + 110 + GAP          # first chart row below the tiles (198)
FULL_H = BOTTOM - ROW1          # 492
W_COL, M_COL = "#C084FC", "#60A5FA"   # women / men

# ---------------------------------------------------------------- Page 1: Überblick
p1 = Page("ueberblick", "Überblick", "Länderprofil", "GENESIS-Online (Destatis) · Databricks Bronze → Silver → Gold")
p1.tiles(["population", "gdp_per_capita_eur", "unemployment_rate_pct", "life_expectancy_avg", "average_age", "inflation_pct"])
p1.filters = [page_filter("kernkennzahlen", "dim_kpi", "is_core", "true")]
left_w = 500
p1.add("bar_rang_land", "clusteredBarChart", MX, ROW1, left_w, FULL_H,
       roles={"Category": [(col("dim_kpi", "kpi_label"), "Kennzahl")], "Y": [(meas("SC Rang bewertet"), "Rang")]},
       title=meas("Titel Wo steht"),
       subtitle="Rang unter 16 Ländern · 1 = bester Wert · grün = Top 4, rot = letzte 4",
       sort=(col("dim_kpi", "kpi_label"), "Ascending"),
       objects={"dataPoint": [{"properties": {"fill": color_expr(meas("SC Rangfarbe"))},
                               "selector": {"data": [{"dataViewWildcard": {"matchingOption": 1}}]}}],
                "labels": props(show=TRUE, fontSize=num(9), color=color(TEXT)),
                **axes(value_axis=False)})
p1.visuals[-1]["visual"]["objects"]["categoryAxis"][0]["properties"].update(
    maxMarginFactor=num(55), fontSize=num(9), labelColor=color(TEXT))
tx = MX + left_w + GAP
tw = CONTENT_W - left_w - GAP   # 736
sc_cols = [(col("dim_kpi", "kpi_label"), "Kennzahl", 236),
           (col("dim_kpi", "unit"), "Einheit", 58), (meas("SC Jahr"), "Jahr", 44),
           (meas("SC Land"), "Land", 92), (meas("SC Deutschland"), "Deutschland", 92),
           (meas("SC Rang"), "Rang", 44), (meas("SC Veränderung 10 Jahre"), "Δ 10 Jahre", 76)]
p1.add("tbl_scorecard", "tableEx", tx, ROW1, tw, FULL_H,
       roles={"Values": [(f, d) for f, d, _ in sc_cols]},
       title=meas("Titel Scorecard"), subtitle="Alle Kennzahlen, jeweils letztes verfügbares Jahr · Δ = Veränderung gegenüber vor 10 Jahren",
       sort=(col("dim_kpi", "kpi_label"), "Ascending"),
       objects={"values": [{"properties": {"fontSize": num(9), "wordWrap": FALSE, "fontColorPrimary": color(TEXT), "backColorPrimary": color(CARD_BG),
                                           "fontColorSecondary": color(TEXT), "backColorSecondary": color(CARD_ALT)}},
                           {"properties": {"fontColor": color_expr(meas("SC Rangfarbe"))},
                            "selector": {"data": [{"dataViewWildcard": {"matchingOption": 1}}], "metadata": ref(meas("SC Rang"))}}],
                "columnHeaders": props(fontSize=num(9), wordWrap=FALSE, fontColor=color(TEXT), backColor=color(HOVER), bold=TRUE),
                "grid": props(gridHorizontal=TRUE, gridHorizontalColor=color(GRID), gridVertical=FALSE, outlineColor=color(GRID), rowPadding=num(0)),
                "total": props(totals=FALSE),
                "columnWidth": [{"properties": {"value": num(wd)}, "selector": {"metadata": ref(f)}} for f, _, wd in sc_cols]})

# ---------------------------------------------------------------- Page 2: Ländervergleich
p2 = Page("laendervergleich", "Vergleich", "Ländervergleich", "Kennzahl und Jahr wählen · Auswahl petrol, Deutschland bernstein")
slicer_objs = lambda header: {"data": props(mode=s("Dropdown")),
                              "selection": props(singleSelect=TRUE),
                              "header": props(show=TRUE, text=s(header), fontSize=num(10), fontColor=color(MUTED)),
                              "items": props(fontColor=color(TEXT), background=color(CARD_BG), fontSize=num(10))}
CTRL_H = 72
kpi_default = {"filter": {"Version": 2, "From": [{"Name": "k", "Entity": "dim_kpi", "Type": 0}],
                          "Where": [{"Condition": {"In": {
                              "Expressions": [{"Column": {"Expression": {"SourceRef": {"Source": "k"}}, "Property": "kpi_label"}}],
                              "Values": [[{"Literal": {"Value": "'BIP je Einwohner'"}}]]}}}]}}
p2.add("slc_kpi", "slicer", MX, TOP, 400, CTRL_H, roles={"Values": [(col("dim_kpi", "kpi_label"), "Kennzahl")]},
       objects={**slicer_objs("Kennzahl"), "general": props(filter=kpi_default)}, vco={"title": props(show=FALSE)})
p2.add("slc_jahr", "slicer", MX + 400 + GAP, TOP, 150, CTRL_H, roles={"Values": [(col("dim_year", "year"), "Jahr")]},
       objects=slicer_objs("Jahr"), vco={"title": props(show=FALSE)})
cx0 = MX + 400 + GAP + 150 + GAP
(cxs, cw) = cols(3, cx0, CW - MX - cx0)
p2.add("card_wert_land", "card", cxs[0], TOP, cw, CTRL_H, roles={"Values": [(meas("Wert Land"), "Ausgewähltes Land")]},
       objects=kpi_card_objects(BW), vco=card_title(meas("Titel Wert Land")))
p2.add("card_wert_de", "card", cxs[1], TOP, cw, CTRL_H, roles={"Values": [(meas("Wert Deutschland"), "Deutschland")]},
       objects=kpi_card_objects(DE), vco=card_title(meas("Titel Wert DE")))
p2.add("card_rang", "card", cxs[2], TOP, cw, CTRL_H, roles={"Values": [(meas("Rang Land Text"), "Rang")]},
       objects=kpi_card_objects(TEXT), vco=card_title(meas("Titel Rang Land")))
R2 = TOP + CTRL_H + GAP          # 160
H2 = BOTTOM - R2                 # 530
lw2 = 560
p2.add("bar_ranking", "clusteredBarChart", MX, R2, lw2, H2,
       roles={"Category": [(col("dim_state", "state_name"), "Bundesland")], "Y": [(meas("Wert (Länder)"), "Wert")]},
       title=meas("Titel Ranking"), objects=bar_highlight_objects(), sort=(meas("Wert (Länder)"), "Descending"))
rx = MX + lw2 + GAP
rw = CW - MX - rx
rh = (H2 - GAP) // 2
ts = p2.add("line_kpi_zeit", "lineChart", rx, R2, rw, rh,
            roles={"Category": [(col("dim_year", "year"), "Jahr")],
                   "Y": [(meas("Wert Land"), "Ausgewähltes Land"), (meas("Wert Deutschland"), "Deutschland")]},
            title=meas("Titel Zeitreihe"), sort=(col("dim_year", "year"), "Ascending"),
            objects={**legend(), **axes(categorical=True),
                     "lineStyles": props(strokeWidth=num(3), showMarker=TRUE, markerSize=num(3)),
                     **series_colors([(meas("Wert Land"), BW), (meas("Wert Deutschland"), DE)])})
dv = p2.add("col_abweichung", "clusteredColumnChart", rx, R2 + rh + GAP, rw, H2 - rh - GAP,
            roles={"Category": [(col("dim_year", "year"), "Jahr")], "Y": [(meas("Abweichung Land zu DE"), "Land minus Deutschland")]},
            title=meas("Titel Abweichung"), sort=(col("dim_year", "year"), "Ascending"),
            objects={"dataPoint": props(fill=color(BW)), "labels": props(show=FALSE), **axes(categorical=True)})
p2.visuals[-2]["visual"]["objects"]["categoryAxis"][0]["properties"]["start"] = {"expr": meas("Achse Jahr Start KPI")}
p2.interactions = [{"source": "slc_jahr", "target": ts, "type": "NoFilter"},
                   {"source": "slc_jahr", "target": dv, "type": "NoFilter"}]

# ---------------------------------------------------------------- Page: Themen (topic dropdown)
p6 = Page("themen", "Themen", "Themen", "Thema wählen · Zeile in der Tabelle anklicken, um die Kennzahl zu wechseln")
TH_TOP = 96
p6.add("slc_thema", "slicer", MX, TOP, 400, TH_TOP, roles={"Values": [(col("dim_kpi", "category"), "Thema")]},
       objects={"data": props(mode=s("Dropdown")), "selection": props(singleSelect=TRUE),
                "header": props(show=TRUE, text=s("Thema"), fontSize=num(10), fontColor=color(MUTED)),
                "items": props(fontColor=color(TEXT), background=color(CARD_BG), fontSize=num(13), fontFamily=s("Segoe UI Semibold"),
                               outlineColor=color(BW), outline=s("Frame")),
                "general": props(filter={"filter": in_filter("dim_kpi", "category", "'Verdienste'")})},
       vco={"title": props(show=FALSE)})
tx0 = MX + 400 + GAP
(txs, tcw) = cols(3, tx0, CW - MX - tx0)
p6.add("card_t_land", "card", txs[0], TOP, tcw, TH_TOP, roles={"Values": [(meas("Wert Land"), "Ausgewähltes Land")]},
       objects=kpi_card_objects(BW), vco=card_title_sub(meas("Titel Wert Land"), meas("KPI Bedeutung")))
p6.add("card_t_de", "card", txs[1], TOP, tcw, TH_TOP, roles={"Values": [(meas("Wert Deutschland"), "Deutschland")]},
       objects=kpi_card_objects(DE), vco=card_title_sub(meas("Titel Wert DE"), meas("KPI Bedeutung")))
p6.add("card_t_rang", "card", txs[2], TOP, tcw, TH_TOP, roles={"Values": [(meas("Rang Land Text"), "Rang")]},
       objects=kpi_card_objects(TEXT), vco=card_title_sub(meas("Titel Rang Land"), meas("Rang Bedeutung")))
lw6 = 620
R6 = TOP + TH_TOP + GAP
th6 = 240
t_cols = [(col("dim_kpi", "kpi_label"), "Kennzahl", 262), (col("dim_kpi", "unit"), "Einheit", 52), (meas("SC Jahr"), "Jahr", 44),
          (meas("SC Land"), "Land", 84), (meas("SC Deutschland"), "Deutschland", 84), (meas("SC Rang"), "Rang", 44)]
tt = p6.add("tbl_thema", "tableEx", MX, R6, lw6, th6, roles={"Values": [(f, d) for f, d, _ in t_cols]},
            title=meas("Titel Thema"), subtitle="Letztes verfügbares Jahr · Rang unter 16 Ländern · Zeile anklicken = Diagramme zeigen diese Kennzahl",
            sort=(col("dim_kpi", "kpi_label"), "Ascending"),
            objects={"values": [{"properties": {"fontSize": num(10), "wordWrap": FALSE, "fontColorPrimary": color(TEXT), "backColorPrimary": color(CARD_BG),
                                                "fontColorSecondary": color(TEXT), "backColorSecondary": color(CARD_ALT)}},
                                {"properties": {"fontColor": color_expr(meas("SC Rangfarbe"))},
                                 "selector": {"data": [{"dataViewWildcard": {"matchingOption": 1}}], "metadata": ref(meas("SC Rang"))}}],
                     "columnHeaders": props(fontSize=num(9), wordWrap=FALSE, fontColor=color(TEXT), backColor=color(HOVER), bold=TRUE),
                     "grid": props(gridHorizontal=TRUE, gridHorizontalColor=color(GRID), gridVertical=FALSE, outlineColor=color(GRID), rowPadding=num(3)),
                     "total": props(totals=FALSE),
                     "columnWidth": [{"properties": {"value": num(wd)}, "selector": {"metadata": ref(f)}} for f, _, wd in t_cols]})
ly6 = R6 + th6 + GAP
tl = p6.add("line_t_zeit", "lineChart", MX, ly6, lw6, BOTTOM - ly6,
            roles={"Category": [(col("dim_year", "year"), "Jahr")],
                   "Y": [(meas("Wert Land"), "Ausgewähltes Land"), (meas("Wert Deutschland"), "Deutschland")]},
            title=meas("Titel Zeitreihe"), sort=(col("dim_year", "year"), "Ascending"),
            objects={**legend(), **axes(categorical=True),
                     "lineStyles": props(strokeWidth=num(3), showMarker=TRUE, markerSize=num(4)),
                     **series_colors([(meas("Wert Land"), BW), (meas("Wert Deutschland"), DE)])})
p6.visuals[-1]["visual"]["objects"]["categoryAxis"][0]["properties"]["start"] = {"expr": meas("Achse Jahr Start KPI")}
rx6 = MX + lw6 + GAP
tb = p6.add("bar_t_ranking", "clusteredBarChart", rx6, R6, CW - MX - rx6, BOTTOM - R6,
            roles={"Category": [(col("dim_state", "state_name"), "Bundesland")], "Y": [(meas("Wert (Länder)"), "Wert")]},
            title=meas("Titel Ranking"), subtitle="Ausgewähltes Land farbig hervorgehoben",
            objects=bar_highlight_objects(), sort=(meas("Wert (Länder)"), "Descending"))
p6.interactions = [{"source": tb, "target": t, "type": "NoFilter"} for t in (tt, tl, "card_t_land", "card_t_de", "card_t_rang")]

# ---------------------------------------------------------------- Page 3: Demografie
p3 = Page("demografie", "Demografie", "Demografie", "Altersstruktur, Geburten, Sterbefälle, Wanderungen")
p3.tiles(["average_age", "share_65plus_pct", "old_age_dependency", "births_per_1000", "life_expectancy_avg"])
lw3 = 612
p3.add("line_alter_struktur", "lineChart", MX, ROW1, lw3, FULL_H,
       roles={"Category": [(col("age_distribution", "age"), "Alter")],
              "Y": [(meas("Altersanteil Land"), "Ausgewähltes Land"), (meas("Altersanteil DE"), "Deutschland")]},
       title=meas("Titel Altersstruktur"), subtitle="Altersjahre 0 bis 89 (90+ ist eine Sammelklasse und daher ausgeblendet)",
       sort=(col("age_distribution", "age"), "Ascending"),
       objects={**legend(), **axes(),
                **series_colors([(meas("Altersanteil Land"), BW), (meas("Altersanteil DE"), DE)]),
                "lineStyles": props(strokeWidth=num(3), showMarker=FALSE)})
rx3 = MX + lw3 + GAP
rw3 = CW - MX - rx3
rh3 = (FULL_H - 2 * GAP) // 3
p3.land_de("line_alter", "Durchschnittsalter", rx3, ROW1, rw3, rh3, "Durchschnittsalter (Jahre)")
p3.add("col_geb_sterb", "clusteredColumnChart", rx3, ROW1 + rh3 + GAP, rw3, rh3,
       roles={"Category": [(col("dim_year", "year"), "Jahr")],
              "Y": [(meas("Geburten je 1.000 EW Land"), "Geburten"), (meas("Sterbefälle je 1.000 EW Land"), "Sterbefälle")]},
       title=meas("Titel Geburten Sterbefälle"), sort=(col("dim_year", "year"), "Ascending"),
       objects={**legend(), **axes(categorical=True),
                **series_colors([(meas("Geburten je 1.000 EW Land"), GOOD), (meas("Sterbefälle je 1.000 EW Land"), FAINT)])})
p3.land_de("col_wanderung", "Wanderungssaldo je 1.000 EW", rx3, ROW1 + 2 * (rh3 + GAP), rw3, FULL_H - 2 * (rh3 + GAP),
           "Wanderungssaldo je 1.000 EW", vtype="clusteredColumnChart")

# ---------------------------------------------------------------- Page 4: Frauen & Männer
p5 = Page("geschlecht", "Geschlecht", "Frauen & Männer", "Lebenserwartung, Arbeitsmarkt und Altersaufbau nach Geschlecht")
p5.tiles([("le_w", "Lebenserwartung Frauen", "Lebenserwartung Frauen aktuell", "Lebenserwartung Frauen Info"),
          ("le_m", "Lebenserwartung Männer", "Lebenserwartung Männer aktuell", "Lebenserwartung Männer Info"),
          ("le_gap", "Vorsprung Frauen (Jahre)", "Lebenserwartung Vorsprung Frauen", "Lebenserwartung Vorsprung Frauen Info"),
          ("alq_w", "Arbeitslosenquote Frauen", "Arbeitslosenquote Frauen aktuell", "Arbeitslosenquote Frauen Info"),
          ("alq_m", "Arbeitslosenquote Männer", "Arbeitslosenquote Männer aktuell", "Arbeitslosenquote Männer Info"),
          ("anteil_w", "Frauenanteil (%)", "Frauenanteil", "Frauenanteil Info")])
lw5 = 480
p5.add("bar_pyramide", "barChart", MX, ROW1, lw5, FULL_H,
       roles={"Category": [(col("age_sex_distribution", "age_group_5y"), "Alter")],
              "Y": [(meas("Pyramide Männer"), "Männer"), (meas("Pyramide Frauen"), "Frauen")]},
       title=meas("Titel Pyramide"),
       sort=(col("age_sex_distribution", "age_group_5y"), "Descending"),
       objects={**legend(), **axes(),
                **series_colors([(meas("Pyramide Männer"), M_COL), (meas("Pyramide Frauen"), W_COL)]),
                "labels": props(show=FALSE)})
p5.visuals[-1]["visual"]["objects"]["categoryAxis"][0]["properties"].update(labelColor=color(TEXT), fontSize=num(9),
    innerPadding=num(10))
p5.visuals[-1]["visual"]["objects"]["valueAxis"][0]["properties"].update(show=FALSE)
rx5 = MX + lw5 + GAP
rw5 = CW - MX - rx5
(gx5, gw5) = cols(2, rx5, rw5)
gh5 = (FULL_H - GAP) // 2
for (nm, lbl, t), xx in zip([("line_le_sex", "Lebenserwartung", "Titel LE Geschlecht"),
                             ("line_alq_sex", "Arbeitslosenquote", "Titel ALQ Geschlecht")], gx5):
    p5.add(nm, "lineChart", xx, ROW1, gw5, gh5,
           roles={"Category": [(col("dim_year", "year"), "Jahr")],
                  "Y": [(meas(f"{lbl} Frauen Land"), "Frauen"), (meas(f"{lbl} Männer Land"), "Männer")]},
           title=meas(t), sort=(col("dim_year", "year"), "Ascending"),
           objects={**legend(), **axes(categorical=True),
                    "lineStyles": props(strokeWidth=num(3), showMarker=TRUE, markerSize=num(3)),
                    **series_colors([(meas(f"{lbl} Frauen Land"), W_COL), (meas(f"{lbl} Männer Land"), M_COL)])})
p5.add("col_le_gap_laender", "clusteredColumnChart", rx5, ROW1 + gh5 + GAP, rw5, FULL_H - gh5 - GAP,
       roles={"Category": [(col("dim_state", "state_abbr"), "Land")],
              "Y": [(meas("Lebenserwartung Vorsprung Frauen (Länder)"), "Vorsprung der Frauen (Jahre)")],
              "Tooltips": [(meas("Bundesland Name"), "Bundesland")]},
       title="Lebenserwartung: Vorsprung der Frauen gegenüber Männern (Jahre) je Land",
       subtitle="Aktuelles Jahr · ausgewähltes Land farbig hervorgehoben",
       sort=(meas("Lebenserwartung Vorsprung Frauen (Länder)"), "Descending"),
       objects={**bar_highlight_objects()})
p5.visuals[-1]["visual"]["objects"]["labels"][0]["properties"]["labelPrecision"] = num(1)

# ---------------------------------------------------------------- Page 5: Wirtschaft & Arbeitsmarkt
p4 = Page("wirtschaft", "Wirtschaft", "Wirtschaft & Arbeitsmarkt", "Wirtschaftskraft, Arbeitsmarkt und Preise")
p4.tiles(["gdp_per_capita_eur", "gdp_growth_nominal_pct", "unemployment_rate_pct", "vacancies_per_100_unemployed", "inflation_pct"])
(gx, gw) = cols(2)
gh = (FULL_H - GAP) // 2
r2y = ROW1 + gh + GAP
p4.land_de("line_bip", "BIP je Einwohner", gx[0], ROW1, gw, gh, "BIP je Einwohner (€)")
p4.land_de("line_alq", "Arbeitslosenquote", gx[1], ROW1, gw, gh, "Arbeitslosenquote (%)")
p4.add("scatter_bip_alq", "scatterChart", gx[0], r2y, gw, BOTTOM - r2y,
       roles={"Category": [(col("dim_state", "state_abbr"), "Land")],
              "Series": [(col("dim_state", "region_type"), "Region")],
              "X": [(meas("BIP je EW aktuell (Länder)"), "BIP je Einwohner (€)")],
              "Y": [(meas("Arbeitslosenquote aktuell (Länder)"), "ALQ (%)")],
              "Size": [(meas("Einwohner aktuell (Länder)"), "Einwohner")],
              "Tooltips": [(meas("Bundesland Name"), "Bundesland")]},
       title="Wirtschaftskraft vs. Arbeitslosigkeit", subtitle="Aktuelles Jahr · Blasengröße = Einwohner · Mauszeiger auf Blase zeigt das Land",
       objects={"categoryLabels": props(show=TRUE, color=color(TEXT), fontSize=num(9)),
                **legend(), **axes(cat_titles=True),
                "dataPoint": [region_color("West", "#60A5FA"), region_color("Ost", "#C084FC"), region_color("Stadtstaat", "#FACC15")]})
p4.visuals[-1]["visual"]["objects"]["valueAxis"][0]["properties"].update(start=num(0), end={"expr": meas("Achse ALQ Max")})
p4.land_de("col_inflation", "Inflationsrate", gx[1], r2y, gw, BOTTOM - r2y, "Inflationsrate (%)", vtype="clusteredColumnChart")

# ---------------------------------------------------------------- Page: Arbeitsmarkt nach Geschlecht & Alter
p7 = Page("arbeitsmarkt", "Arbeitsmarkt", "Arbeitsmarkt", "Erwerbsbeteiligung nach Geschlecht und Alter (Mikrozensus)")
AM_H = 40
p7.add("slc_geschlecht", "slicer", MX, TOP, 260, AM_H, roles={"Values": [(col("auswahl_geschlecht", "Geschlecht"), "Geschlecht")]},
       objects={"data": props(mode=s("Dropdown")), "selection": props(singleSelect=TRUE), "header": props(show=FALSE),
                "items": props(fontColor=color(TEXT), background=color(CARD_BG), fontSize=num(12), fontFamily=s("Segoe UI Semibold"),
                               outlineColor=color(BW), outline=s("Frame")),
                "general": props(filter={"filter": in_filter("auswahl_geschlecht", "Geschlecht", "'Frauen und Männer'")})},
       vco={"title": props(show=FALSE), "padding": props(top=num(2), bottom=num(2), left=num(0), right=num(0))})
ax0 = MX + 260 + GAP
p7.add("txt_am_auswahl", "card", ax0, TOP, CW - MX - ax0, AM_H, roles={"Values": [meas("AM Auswahl Text")]},
       objects={"labels": props(fontSize=num(12), color=color(TEXT)), "categoryLabels": props(show=FALSE)},
       vco={"padding": props(top=num(2), bottom=num(2), left=num(12), right=num(12))})
AM_TY = TOP + AM_H + GAP
p7.tiles([("am_etq", "Erwerbstätigenquote (%)", "Kachel AM Erwerbstätigenquote", "Kachel AM Erwerbstätigenquote Info"),
          ("am_ewq", "Erwerbsquote (%)", "Kachel AM Erwerbsquote", "Kachel AM Erwerbsquote Info"),
          ("am_elq", "Erwerbslosenquote (%)", "Kachel AM Erwerbslosenquote", "Kachel AM Erwerbslosenquote Info"),
          ("am_et", "Erwerbstätige (Tsd.)", "Kachel AM Erwerbstätige", "Kachel AM Erwerbstätige Info"),
          ("am_bev", "Personen in der Auswahl (Tsd.)", "Kachel AM Bevölkerung", "Kachel AM Bevölkerung Info")], y=AM_TY, h=100)
AM_CY = AM_TY + 100 + GAP
AM_CH = (BOTTOM - AM_CY - GAP) // 2
(amx, amw) = cols(2)
for i, (lbl, sub) in enumerate([("Erwerbstätigenquote", "Anteil Erwerbstätiger an allen Personen der Auswahl"),
                                ("Erwerbslosenquote", "Leere Jahre/Länder: Fallzahl zu klein, von Destatis nicht veröffentlicht")]):
    yy = AM_CY + i * (AM_CH + GAP)
    p7.add(f"line_am_{i}", "lineChart", amx[0], yy, amw, AM_CH,
           roles={"Category": [(col("dim_year", "year"), "Jahr")],
                  "Y": [(meas(f"{lbl} Auswahl Land"), "Ausgewähltes Land"), (meas(f"{lbl} Auswahl DE"), "Deutschland")]},
           title=meas(f"Titel AM {lbl}"), subtitle=sub, sort=(col("dim_year", "year"), "Ascending"),
           objects={**legend(), **axes(categorical=True),
                    "lineStyles": props(strokeWidth=num(3), showMarker=TRUE, markerSize=num(5)),
                    **series_colors([(meas(f"{lbl} Auswahl Land"), BW), (meas(f"{lbl} Auswahl DE"), DE)])})
    p7.visuals[-1]["visual"]["objects"]["categoryAxis"][0]["properties"]["start"] = num(2020)
p7.add("col_am_alter", "clusteredColumnChart", amx[1], AM_CY, amw, AM_CH,
       roles={"Category": [(col("auswahl_alter", "Altersgruppe"), "Alter")],
              "Y": [(meas("Erwerbstätigenquote Frauen Land"), "Frauen"), (meas("Erwerbstätigenquote Männer Land"), "Männer")]},
       title=meas("Titel AM Altersprofil"), subtitle="Kacheln: 15–64 Jahre · Säule anklicken = nur diese Altersgruppe, erneut klicken = zurück",
       sort=(col("auswahl_alter", "Altersgruppe"), "Ascending"),
       objects={**legend(), **axes(),
                **series_colors([(meas("Erwerbstätigenquote Frauen Land"), W_COL), (meas("Erwerbstätigenquote Männer Land"), M_COL)])})
p7.add("col_am_ranking", "clusteredColumnChart", amx[1], AM_CY + AM_CH + GAP, amw, AM_CH,
       roles={"Category": [(col("dim_state", "state_abbr"), "Land")],
              "Y": [(meas("Erwerbstätigenquote Auswahl (Länder)"), "Erwerbstätigenquote (%)")],
              "Tooltips": [(meas("Bundesland Name"), "Bundesland")]},
       title=meas("Titel AM Ranking"), sort=(meas("Erwerbstätigenquote Auswahl (Länder)"), "Descending"),
       objects=bar_highlight_objects())
p7.visuals[-1]["visual"]["objects"]["labels"][0]["properties"].update(labelPrecision=num(0), fontSize=num(8))


# ---------------------------------------------------------------- dark theme + report files
THEME = {
    "name": "Statistik Graphit",
    "dataColors": [BW, DE, "#60A5FA", "#C084FC", "#FACC15", GOOD, BAD, MUTED],
    "foreground": TEXT, "foregroundNeutralSecondary": MUTED, "foregroundNeutralTertiary": FAINT,
    "background": CARD_BG, "backgroundLight": CARD_ALT, "backgroundNeutral": HOVER,
    "tableAccent": BW, "good": GOOD, "neutral": "#FACC15", "bad": BAD,
    "maximum": BW, "center": HOVER, "minimum": BAD, "hyperlink": BW, "visitedHyperlink": "#C084FC",
    "textClasses": {
        "title": {"fontFace": "Segoe UI Semibold", "fontSize": 11, "color": TEXT},
        "callout": {"fontFace": "Segoe UI Semibold", "fontSize": 22, "color": TEXT},
        "label": {"fontFace": "Segoe UI", "fontSize": 10, "color": MUTED},
        "header": {"fontFace": "Segoe UI Semibold", "fontSize": 12, "color": TEXT},
        "largeTitle": {"fontFace": "Segoe UI Semibold", "fontSize": 14, "color": TEXT},
    },
    "visualStyles": {
        "*": {"*": {
            "background": [{"show": True, "color": {"solid": {"color": CARD_BG}}, "transparency": 0}],
            "border": [{"show": False, "color": {"solid": {"color": BORDER}}, "radius": RADIUS}],
            "dropShadow": [{"show": True, "color": {"solid": {"color": "#000000"}}, "position": "Outer", "preset": "Custom",
                            "shadowSpread": 0, "shadowBlur": 10, "angle": 90, "shadowDistance": 2, "transparency": 55}],
            "title": [{"show": True, "fontColor": {"solid": {"color": TEXT}}, "fontSize": 11, "fontFamily": "Segoe UI Semibold"}],
            "subTitle": [{"fontColor": {"solid": {"color": MUTED}}, "fontSize": 9}],
            "padding": [{"top": 10, "bottom": 10, "left": 12, "right": 12}],
            "visualHeader": [{"background": {"solid": {"color": CARD_BG}}, "foreground": {"solid": {"color": MUTED}},
                              "border": {"solid": {"color": BORDER}}}],
            "visualTooltip": [{"background": {"solid": {"color": HOVER}}, "titleFontColor": {"solid": {"color": MUTED}},
                               "valueFontColor": {"solid": {"color": TEXT}}}],
            "categoryAxis": [{"labelColor": {"solid": {"color": MUTED}}, "titleColor": {"solid": {"color": MUTED}}, "showAxisTitle": False}],
            "valueAxis": [{"labelColor": {"solid": {"color": MUTED}}, "titleColor": {"solid": {"color": MUTED}},
                           "gridlineColor": {"solid": {"color": GRID}}, "showAxisTitle": False}],
            "legend": [{"labelColor": {"solid": {"color": MUTED}}}],
            "labels": [{"color": {"solid": {"color": TEXT}}}],
        }},
        "page": {"*": {"background": [{"color": {"solid": {"color": PAGE_BG}}, "transparency": 0}],
                       "outspace": [{"color": {"solid": {"color": PAGE_BG}}, "transparency": 0}]}},
        "textbox": {"*": {"background": [{"show": False}], "border": [{"show": False}], "dropShadow": [{"show": False}]}},
        "tableEx": {"*": {
            "columnHeaders": [{"fontColor": {"solid": {"color": TEXT}}, "backColor": {"solid": {"color": HOVER}}}],
            "values": [{"fontColorPrimary": {"solid": {"color": TEXT}}, "backColorPrimary": {"solid": {"color": CARD_BG}},
                        "fontColorSecondary": {"solid": {"color": TEXT}}, "backColorSecondary": {"solid": {"color": CARD_ALT}}}],
            "grid": [{"gridHorizontalColor": {"solid": {"color": GRID}}, "outlineColor": {"solid": {"color": GRID}}}]}},
        "slicer": {"*": {
            "items": [{"fontColor": {"solid": {"color": TEXT}}, "background": {"solid": {"color": CARD_BG}}}],
            "header": [{"fontColor": {"solid": {"color": MUTED}}}]}},
        "card": {"*": {"labels": [{"color": {"solid": {"color": TEXT}}}],
                       "categoryLabels": [{"color": {"solid": {"color": MUTED}}}]}},
    },
}


def build_report():
    d = os.path.join(RP, "definition")
    write(os.path.join(RP, "definition.pbir"), {"version": "4.0", "datasetReference": {"byPath": {"path": f"../{NAME}.SemanticModel"}}})
    write(os.path.join(RP, ".platform"), {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": "Report", "displayName": NAME}, "config": {"version": "2.0", "logicalId": gid()}})
    write(os.path.join(d, "version.json"), {"$schema": f"{SCHEMA}/versionMetadata/1.0.0/schema.json", "version": "2.0.0"})
    shared = os.path.join(RP, "StaticResources", "SharedResources", "BaseThemes", f"{BASE_THEME}.json")
    os.makedirs(os.path.dirname(shared), exist_ok=True)
    shutil.copyfile(os.path.join(BASE_THEMES, f"{BASE_THEME}.json"), shared)
    theme_file = "Statistik_Graphit.json"
    write(os.path.join(RP, "StaticResources", "RegisteredResources", theme_file), THEME)
    write(os.path.join(d, "report.json"), {
        "$schema": f"{SCHEMA}/report/1.3.0/schema.json",
        "themeCollection": {
            "baseTheme": {"name": BASE_THEME, "reportVersionAtImport": "5.70", "type": "SharedResources"},
            "customTheme": {"name": theme_file, "reportVersionAtImport": "5.70", "type": "RegisteredResources"}},
        "layoutOptimization": "None",
        "resourcePackages": [
            {"name": "SharedResources", "type": "SharedResources",
             "items": [{"name": BASE_THEME, "path": f"BaseThemes/{BASE_THEME}.json", "type": "BaseTheme"}]},
            {"name": "RegisteredResources", "type": "RegisteredResources",
             "items": [{"name": theme_file, "path": theme_file, "type": "CustomTheme"}]}],
        "settings": {"useStylableVisualContainerHeader": True, "exportDataMode": "AllowSummarized",
                     "defaultDrillFilterOtherVisuals": True, "allowChangeFilterTypes": True,
                     "useEnhancedTooltips": True, "useDefaultAggregateDisplayName": True},
    })
    write(os.path.join(d, "pages", "pages.json"), {
        "$schema": f"{SCHEMA}/pagesMetadata/1.1.0/schema.json",
        "pageOrder": [p.name for p in PAGES], "activePageName": PAGES[0].name})
    for p in PAGES:
        page = {"$schema": f"{SCHEMA}/page/1.5.0/schema.json", "name": p.name, "displayName": p.nav_label,
                "displayOption": "FitToPage", "height": CH, "width": CW}
        if p.interactions:
            page["visualInteractions"] = p.interactions
        if p.filters:
            page["filterConfig"] = {"filters": p.filters}
        write(os.path.join(d, "pages", p.name, "page.json"), page)
        for v in p.visuals:
            write(os.path.join(d, "pages", p.name, "visuals", v["name"], "visual.json"), v)


def build_pbip():
    write(os.path.join(OUT, f"{NAME}.pbip"), {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/pbip/pbipProperties/1.0.0/schema.json",
        "version": "1.0", "artifacts": [{"report": {"path": f"{NAME}.Report"}}], "settings": {"enableAutoRecovery": True}})


def check_layout():
    """No two content visuals may overlap (overlay info cards / header / navigation excluded)."""
    problems = []
    for p in PAGES:
        boxes = [(v["name"], v["position"]) for v in p.visuals
                 if not v["name"].startswith(("tinfo_", "hdr_", "nav_"))]
        for i, (n1, a) in enumerate(boxes):
            if a["x"] < 0 or a["y"] < 0 or a["x"] + a["width"] > CW or a["y"] + a["height"] > CH:
                problems.append(f"{p.name}: {n1} outside canvas")
            for n2, b in boxes[i + 1:]:
                if a["x"] < b["x"] + b["width"] and b["x"] < a["x"] + a["width"] and \
                   a["y"] < b["y"] + b["height"] and b["y"] < a["y"] + a["height"]:
                    problems.append(f"{p.name}: {n1} overlaps {n2}")
    return problems


if __name__ == "__main__":
    for p in (SM, RP):
        if os.path.exists(p):
            shutil.rmtree(p)
    build_model()
    build_report()
    build_pbip()
    issues = check_layout()
    print("\n".join(issues) if issues else "layout: no overlaps")
    print(f"{len(MEASURES)} measures, {len(PAGES)} pages, {sum(len(p.visuals) for p in PAGES)} visuals -> {OUT}")
