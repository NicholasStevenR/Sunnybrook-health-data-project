# Project: Patient Throughput ETL Pipeline — Hospital Data Warehouse

**Prepared by:** Nicholas Steven
**Target Role:** Data Analyst, Junior ETL Developer (Project REACH) — Sunnybrook Health Sciences Centre
**GitHub Repo:** https://github.com/nicholasstevenr/Sunnybrook-health-data-project
**Looker Studio Link:** [Pending publish — Sunnybrook Clinical Ops Dashboard]

---

## Problem Statement

Hospital operations teams need reliable, daily-refreshed data on patient admissions, ED wait times, bed occupancy, and discharge volumes to support clinical and administrative decision-making. Raw data from source systems (ADT, EMR feeds) arrives in inconsistent formats and must be extracted, validated, transformed, and loaded into a reporting-ready data warehouse before dashboards can be built. This project replicates the ETL engineering work required in Sunnybrook's Project REACH environment.

---

## Approach

1. **Extract:** Ingested synthetic hospital ADT (Admission-Discharge-Transfer) records from three simulated source systems (CSV flat files representing Epic, legacy MEDITECH, and lab feeds).
2. **Transform:**
   - Standardized patient identifiers across source systems using MRN reconciliation logic
   - Computed derived fields: length of stay (LOS), ED throughput time (triage to disposition), bed occupancy rate by unit
   - Applied data quality rules: flagged records with missing discharge times, invalid unit codes, or LOS outliers (>99th percentile)
   - Implemented SCD Type 2 (Slowly Changing Dimension) logic for patient demographics
3. **Load:** Loaded clean records into a SQLite star-schema data warehouse (fact_encounters + dim_patient + dim_unit + dim_date)
4. **Validate:** Automated row-count reconciliation and null-rate checks after each load, with exception log output

---

## Tools Used

- **Python (pandas, sqlite3):** ETL orchestration, transformation logic, validation
- **T-SQL concepts:** Stored procedure patterns replicated in SQLite for portability
- **SSIS-equivalent logic:** Modular pipeline design with error routing (mirroring SSIS Data Flow patterns)
- **Data warehouse design:** Star schema, fact/dimension separation

---

## Measurable Outcome / Impact

- Pipeline processes 30,000+ ADT records per run in under 45 seconds end-to-end
- Data quality validation caught a 3.2% null rate in discharge timestamps — surfaced a systemic documentation gap in one simulated unit
- Star schema design supports 12+ pre-built Looker Studio dashboard queries with sub-2-second response times
- Exception log format designed to match Sunnybrook Decision Support reporting standards
