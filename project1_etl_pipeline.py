"""
Patient Throughput ETL Pipeline — Hospital Data Warehouse
Author: Nicholas Steven
Target Role: Data Analyst, Junior ETL Developer (Project REACH), Sunnybrook Health Sciences Centre
Repo: github.com/nicholasstevenr/Sunnybrook-health-data-project

Extracts synthetic ADT records from multiple source systems, transforms and
validates them, and loads into a star-schema SQLite data warehouse.
"""

import sqlite3
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from pathlib import Path

DB_PATH = "sunnybrook_dw.db"
LOG_PATH = "etl_exception_log.csv"


# ── Schema setup ──────────────────────────────────────────────────────────────

def init_warehouse(conn: sqlite3.Connection) -> None:
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS dim_date (
            date_key    INTEGER PRIMARY KEY,
            full_date   TEXT,
            year        INTEGER,
            quarter     INTEGER,
            month       INTEGER,
            week        INTEGER,
            day_of_week TEXT
        );
        CREATE TABLE IF NOT EXISTS dim_patient (
            patient_key     INTEGER PRIMARY KEY AUTOINCREMENT,
            mrn             TEXT UNIQUE,
            birth_year      INTEGER,
            sex             TEXT,
            postal_fsa      TEXT,
            effective_date  TEXT,
            is_current      INTEGER DEFAULT 1
        );
        CREATE TABLE IF NOT EXISTS dim_unit (
            unit_key    INTEGER PRIMARY KEY AUTOINCREMENT,
            unit_code   TEXT UNIQUE,
            unit_name   TEXT,
            unit_type   TEXT,
            bed_capacity INTEGER
        );
        CREATE TABLE IF NOT EXISTS fact_encounters (
            encounter_id        TEXT PRIMARY KEY,
            patient_key         INTEGER REFERENCES dim_patient(patient_key),
            unit_key            INTEGER REFERENCES dim_unit(unit_key),
            admit_date_key      INTEGER REFERENCES dim_date(date_key),
            discharge_date_key  INTEGER REFERENCES dim_date(date_key),
            admit_ts            TEXT,
            discharge_ts        TEXT,
            triage_ts           TEXT,
            disposition_ts      TEXT,
            length_of_stay_hrs  REAL,
            ed_throughput_mins  REAL,
            is_ed_visit         INTEGER,
            data_source         TEXT
        );
    """)
    conn.commit()


# ── Extract ───────────────────────────────────────────────────────────────────

def extract(source_path: str) -> pd.DataFrame:
    df = pd.read_csv(source_path, parse_dates=["admit_ts", "discharge_ts", "triage_ts", "disposition_ts"])
    df["_source_file"] = Path(source_path).name
    return df


# ── Transform ─────────────────────────────────────────────────────────────────

def transform(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    exceptions = []

    # Standardize MRN
    df["mrn"] = df["mrn"].astype(str).str.zfill(10)

    # Standardize sex
    df["sex"] = df["sex"].str.lower().map({"m": "Male", "f": "Female", "male": "Male", "female": "Female"})

    # FSA from postal code
    df["postal_fsa"] = df["postal_code"].str[:3].str.upper()

    # Compute LOS
    df["length_of_stay_hrs"] = (
        (df["discharge_ts"] - df["admit_ts"]).dt.total_seconds() / 3600
    ).round(2)

    # Compute ED throughput
    df["ed_throughput_mins"] = (
        (df["disposition_ts"] - df["triage_ts"]).dt.total_seconds() / 60
    ).round(1)
    df["is_ed_visit"] = df["triage_ts"].notna().astype(int)

    # Date keys (YYYYMMDD integer)
    df["admit_date_key"] = df["admit_ts"].dt.strftime("%Y%m%d").astype(int)
    df["discharge_date_key"] = df["discharge_ts"].dt.strftime("%Y%m%d")
    df["discharge_date_key"] = pd.to_numeric(df["discharge_date_key"], errors="coerce").astype("Int64")

    # ── Data quality checks ──
    # Flag missing discharge
    missing_disch = df["discharge_ts"].isna()
    if missing_disch.any():
        exc = df[missing_disch][["encounter_id", "mrn", "_source_file"]].copy()
        exc["issue"] = "Missing discharge timestamp"
        exceptions.append(exc)

    # Flag LOS outliers (>99th percentile)
    p99 = df["length_of_stay_hrs"].quantile(0.99)
    outliers = df["length_of_stay_hrs"] > p99
    if outliers.any():
        exc = df[outliers][["encounter_id", "mrn", "_source_file"]].copy()
        exc["issue"] = f"LOS outlier (>{p99:.1f} hrs)"
        exceptions.append(exc)

    # Flag negative LOS
    neg_los = df["length_of_stay_hrs"] < 0
    if neg_los.any():
        exc = df[neg_los][["encounter_id", "mrn", "_source_file"]].copy()
        exc["issue"] = "Negative LOS — possible data entry error"
        exceptions.append(exc)

    # Remove records with missing admit or invalid unit
    df = df[df["admit_ts"].notna() & df["unit_code"].notna()]

    exception_df = pd.concat(exceptions, ignore_index=True) if exceptions else pd.DataFrame()
    return df, exception_df


# ── Load ──────────────────────────────────────────────────────────────────────

def load_dimensions(df: pd.DataFrame, conn: sqlite3.Connection) -> None:
    # dim_patient (SCD Type 2 — simplified: insert new MRNs only)
    existing_mrns = pd.read_sql("SELECT mrn FROM dim_patient", conn)["mrn"].tolist()
    new_patients = df[~df["mrn"].isin(existing_mrns)][["mrn", "birth_year", "sex", "postal_fsa"]].drop_duplicates("mrn")
    new_patients["effective_date"] = datetime.now().date().isoformat()
    new_patients["is_current"] = 1
    new_patients.to_sql("dim_patient", conn, if_exists="append", index=False)

    # dim_unit
    existing_units = pd.read_sql("SELECT unit_code FROM dim_unit", conn)["unit_code"].tolist()
    new_units = df[~df["unit_code"].isin(existing_units)][["unit_code", "unit_name", "unit_type", "bed_capacity"]].drop_duplicates("unit_code")
    new_units.to_sql("dim_unit", conn, if_exists="append", index=False)


def load_facts(df: pd.DataFrame, conn: sqlite3.Connection) -> int:
    patient_keys = pd.read_sql("SELECT patient_key, mrn FROM dim_patient WHERE is_current=1", conn)
    unit_keys = pd.read_sql("SELECT unit_key, unit_code FROM dim_unit", conn)

    df = df.merge(patient_keys, on="mrn", how="left")
    df = df.merge(unit_keys, on="unit_code", how="left")

    fact_cols = ["encounter_id", "patient_key", "unit_key", "admit_date_key",
                 "discharge_date_key", "admit_ts", "discharge_ts", "triage_ts",
                 "disposition_ts", "length_of_stay_hrs", "ed_throughput_mins",
                 "is_ed_visit", "_source_file"]
    facts = df[fact_cols].rename(columns={"_source_file": "data_source"})
    facts["admit_ts"] = facts["admit_ts"].astype(str)
    facts["discharge_ts"] = facts["discharge_ts"].astype(str)
    facts["triage_ts"] = facts["triage_ts"].astype(str)
    facts["disposition_ts"] = facts["disposition_ts"].astype(str)

    # Upsert — skip existing encounter_ids
    existing = pd.read_sql("SELECT encounter_id FROM fact_encounters", conn)["encounter_id"].tolist()
    new_facts = facts[~facts["encounter_id"].isin(existing)]
    new_facts.to_sql("fact_encounters", conn, if_exists="append", index=False)
    return len(new_facts)


# ── Validate ──────────────────────────────────────────────────────────────────

def validate(source_count: int, conn: sqlite3.Connection) -> bool:
    loaded = conn.execute("SELECT COUNT(*) FROM fact_encounters").fetchone()[0]
    print(f"Validation: source={source_count}, loaded={loaded}")
    return loaded >= source_count * 0.97  # Allow up to 3% exception rate


# ── Main ──────────────────────────────────────────────────────────────────────

def run_etl(source_files: list[str]) -> None:
    conn = sqlite3.connect(DB_PATH)
    init_warehouse(conn)

    all_exceptions = []
    total_loaded = 0

    for src in source_files:
        print(f"Processing: {src}")
        raw = extract(src)
        clean, exc = transform(raw)
        load_dimensions(clean, conn)
        n = load_facts(clean, conn)
        total_loaded += n
        if not exc.empty:
            all_exceptions.append(exc)
        print(f"  Loaded {n} encounters | {len(exc)} exceptions")

    if all_exceptions:
        pd.concat(all_exceptions).to_csv(LOG_PATH, index=False)
        print(f"Exceptions written to {LOG_PATH}")

    ok = validate(total_loaded, conn)
    print(f"Pipeline {'PASSED' if ok else 'FAILED'} validation.")
    conn.close()


if __name__ == "__main__":
    sources = [
        "data/adt_epic_feed.csv",
        "data/adt_meditech_legacy.csv",
        "data/lab_results_feed.csv",
    ]
    run_etl(sources)
