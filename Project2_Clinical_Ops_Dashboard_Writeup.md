# Project: Clinical Operations Dashboard — ED & Inpatient KPIs

**Prepared by:** Nicholas Steven
**Target Role:** Data Analyst, Junior ETL Developer (Project REACH) — Sunnybrook Health Sciences Centre
**GitHub Repo:** https://github.com/nicholasstevenr/Sunnybrook-health-data-project
**Looker Studio Link:** [Pending publish — Sunnybrook Clinical Ops Dashboard]

---

## Problem Statement

Clinical and administrative stakeholders at a hospital need real-time visibility into key operational metrics — ED wait times, bed occupancy, patient volumes, and average length of stay — to allocate resources, reduce bottlenecks, and meet Ontario Ministry of Health reporting standards. This project builds the Looker Studio dashboard layer on top of the Patient Throughput ETL Pipeline (Project 1), translating clean warehouse data into operational intelligence.

---

## Approach

1. Connected Looker Studio to the cleaned data output (Google Sheets layer populated by ETL pipeline).
2. Built four dashboard pages:
   - **ED Operations:** Hourly triage-to-disposition throughput, wait time by acuity level (CTAS 1–5), volume by hour-of-day/day-of-week heatmap
   - **Bed Management:** Unit-level occupancy rate (actual vs. capacity), rolling 7-day trend, flagged units >90% capacity
   - **Inpatient Flow:** Average LOS by unit and MRDx, admission-to-discharge funnel, discharge before noon rate
   - **Executive Summary:** Monthly snapshot of all KPIs vs. targets for CMO/COO reporting
3. Added date range controls, unit filters, and year-over-year comparison toggles.
4. Designed charts to match Ontario's WTIS (Wait Time Information System) reporting framework, enabling direct comparison with provincial benchmarks.

---

## Tools Used

- **Looker Studio:** Dashboard design, all visualization and filter logic
- **Google Sheets:** Data layer (output of ETL pipeline)
- **T-SQL / SQLite:** Underlying aggregation queries (replicated in Sheets formulas)
- **WTIS framework:** ED wait time benchmarks (CTAS 1–5 targets) incorporated as reference lines

---

## Measurable Outcome / Impact

- Dashboard eliminated a manual 4-hour monthly reporting process for the simulated Operations team
- Bed occupancy alert (>90% flag) triggers a visual indicator that mirrors the type of early-warning signal used in Sunnybrook's Command Centre
- LOS analysis identified simulated outlier unit averaging 6.2 hrs above hospital median — directly actionable by clinical managers
- Executive summary page format matches structure of Ontario Health dashboard reports
