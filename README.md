# Bundesländer im Vergleich

Power-BI-Bericht zu den 16 Bundesländern auf Basis der amtlichen Statistik
(Statistisches Bundesamt, **GENESIS-Online**). Die Daten laufen über eine
Databricks-Pipeline (Bronze → Silver → Gold); der Bericht wird per Python-Skript
als Power-BI-Projekt (PBIP: TMDL-Modell + PBIR-Bericht) erzeugt.

## Aufbau

```
databricks/notebooks/
  01_bronze_genesis_ingest.py   GENESIS-REST-API → workspace.bronze_tables (35 Tabellen, unverändert)
  02_silver_transform.py        → workspace.silver_tables.fact_observation (einheitliches Langformat)
  03_gold_kpis.py               → workspace.gold_tables (Kennzahlen, Ränge, Scorecards, Mikrozensus)
powerbi_generator/
  build_pbip.py                 erzeugt StatisticalAnalysis.SemanticModel + .Report
  gold_cols.json                Spalten/Typen der Gold-Tabellen (aus information_schema)
  validate_pbir.py              prüft die Berichtsdateien gegen die PBIR-JSON-Schemas
  check_tmdl.ps1                prüft das TMDL-Modell (Tabellen, Beziehungen, Measures)
StatisticalAnalysis.pbip        in Power BI Desktop öffnen
StatisticalAnalysis.pbix        dasselbe als einzelne Datei inkl. Daten (Stand 09.12.2026), ohne Databricks-Zugang nutzbar
```

## Berichtsseiten

| Seite | Inhalt |
|---|---|
| Überblick | Länderprofil: 6 Kacheln, Rang je Kennzahl, Scorecard der 22 Kernkennzahlen |
| Vergleich | eine Kennzahl + Jahr wählen: Ranking, Zeitreihe, Abweichung zu Deutschland |
| Themen | Thema wählen (Verdienste, Gender Pay Gap, Arbeitsmarkt, Wohnen, Bildung, Flächennutzung, Kultur, Verkehr); Tabellenzeile anklicken wechselt die Kennzahl |
| Demografie | Altersstruktur, Geburten, Sterbefälle, Wanderungen |
| Geschlecht | Bevölkerungspyramide, Lebenserwartung und Arbeitslosenquote nach Geschlecht |
| Wirtschaft | BIP, Arbeitsmarkt, Preise; BIP vs. Arbeitslosenquote (Streudiagramm) |
| Arbeitsmarkt | Mikrozensus nach Geschlecht (Dropdown) und Alter (Säule anklicken, Standard 15–64 Jahre) |

Das Bundesland wird oben auf jeder Seite gewählt (synchronisiertes Dropdown).

## Aktualisieren

1. **Daten:** Databricks-Job mit den drei Notebooks ausführen (Bronze → Silver → Gold).
   GENESIS-Token liegt im Secret Scope `genesis` (Key `token`).
2. **Bericht neu erzeugen** (nur nötig, wenn sich Spalten oder der Generator ändern):

   ```powershell
   cd powerbi_generator
   python build_pbip.py gold_cols.json ..
   ```

   Neue/geänderte Gold-Spalten vorher in `gold_cols.json` eintragen
   (`information_schema.columns`, `table_schema = 'gold_tables'`).
3. `StatisticalAnalysis.pbip` öffnen → **Aktualisieren**. Anmeldung an Databricks
   (Host/HTTP-Pfad sind Parameter im Modell) erfolgt in Power BI.

Änderungen am Bericht bitte im Generator machen – manuelle Änderungen in Power BI
werden beim nächsten Erzeugen überschrieben.

## Hinweise zu den Daten

- Werte werden für das jeweils letzte verfügbare Jahr gezeigt; Rang 1 = bester Wert
  (bzw. höchster Wert, wo es keine Wertung gibt).
- Mikrozensus: Destatis veröffentlicht kleine Fallzahlen nicht. Die Erwerbslosenquote
  nach Alter fehlt daher für kleinere Länder (z. B. MV, HB, SL) – im Bericht „n. v.“.
- Deutschland-Werte der Themenkennzahlen sind die Summe aller Länder (nur wenn alle 16
  melden) bzw. stammen aus Bundestabellen (Gender Pay Gap, Niedriglohnquote).

Quelle: Statistisches Bundesamt (Destatis), GENESIS-Online, Datenlizenz Deutschland –
Namensnennung – Version 2.0 (dl-de/by-2-0).
