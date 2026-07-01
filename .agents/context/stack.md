# Technology Stack — DAE Astro Airflow

> **Last updated:** 2026-06-30
> **Maintained by:** AI assistants — update when dependencies or versions change

---

## Core Orchestration

| Technology | Role |
|-----------|------|
| **Apache Airflow** | Workflow orchestration platform |
| **Astronomer (Astro)** | Managed Airflow deployment platform |
| **Docker** | Containerised execution environment |

---

## Transformation Layer

| Technology | Role |
|-----------|------|
| **dbt (data build tool)** | SQL-based data transformation framework |

---

## Python Environment

- **Runtime:** Python 3.x (see `Dockerfile` for exact version)
- **Dependencies:** `requirements.txt` — Python packages
- **OS packages:** `packages.txt` — system-level dependencies

---

## Data Sources & Integrations

| System | Domain | Direction |
|--------|--------|-----------|
| Adobe Analytics | Marketing | Ingestion |
| Adyen | Payments | Ingestion |
| Amperity | Customer Data Platform | Ingestion |
| Attentive | SMS Marketing | Ingestion |
| Bluecore | Email Marketing | Ingestion + Export |
| Blue Yonder (JDA) | Supply Chain / Inventory | Ingestion |
| Caselot | Inventory Management | Ingestion |
| Freedom Pay | Payments | Ingestion |
| Lucernex | Real Estate / Locations | Ingestion |
| Customer Mart (CCore) | Customer Profiles | Ingestion |

---

## Cloud & Infrastructure

> Update this section when infrastructure details are confirmed.

- **Cloud Provider:** TBD — update with actual cloud (GCP/AWS/Azure)
- **Data Warehouse:** TBD — update with actual DW (Snowflake/BigQuery/Redshift)
- **Data Lake:** TBD — update with lake storage details

---

## Airflow Connections & Variables

- Connections are managed in Airflow's connection store (not in code)
- Variables are defined in `variables/` as JSON files
- **Never hardcode connection strings or credentials in DAG files**

---

## Notes

<!-- AI assistants: append stack changes, version updates, and new integrations here -->
