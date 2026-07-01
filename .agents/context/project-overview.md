# Project Overview — DAE Astro Airflow

> **Last updated:** 2026-06-30
> **Maintained by:** AI assistants — update this file when project scope changes

---

## What Is This Project?

This repository contains **Apache Airflow DAGs and plugins** for the Data & Analytics Engineering (DAE) team at Foot Locker. It orchestrates data pipelines across multiple business regions and systems.

---

## Business Domains

| Domain | Description |
|--------|-------------|
| Retail / Sales | Sales data ingestion, promo sales, budget sales |
| Customer | Customer profiles, gender/age propensity, address hygiene |
| Inventory | Caselot inventory, ATP (Available-to-Promise), allocation |
| Marketing | Bluecore, Attentive SMS, Adobe, media spend |
| Finance | Adyen payments, currency, ledger |
| Location | Store locations, trade areas, Lucernex |
| Loyalty / CRM | Amperity, Freedom Pay, customer mart |

---

## Regions Supported

| Region | Code | Notes |
|--------|------|-------|
| North America | `na` / `us` | Primary region |
| Europe/Middle East/Africa | `eur` / `emea` | EU data residency considerations |
| Asia-Pacific | `apac` / `aus` | Australia + broader APAC |
| Champion | `champ` | Champs Sports brand |
| Global | `global` | Cross-region aggregations |

---

## Repository Structure

```
/
├── dags/                   # All Airflow DAG definitions
├── plugins/                # Custom Airflow operators, hooks, sensors
├── tests/
│   ├── dags/               # DAG-level unit/integration tests
│   └── plugins/            # Plugin tests
├── archive/                # Deprecated DAGs kept for reference
├── variables/              # Airflow variable JSON definitions
├── Dockerfile              # Container image for Airflow workers
├── requirements.txt        # Python dependencies
├── packages.txt            # OS-level packages
├── APPINFO.md              # Application metadata
├── CHANGELOG.md            # Change history
└── .agents/                # AI assistant context and memory
```

---

## Key Teams & Stakeholders

- **DAE Team** — owners of this repository
- **Data Engineering** — pipeline infrastructure
- **Analytics Engineering** — dbt model ownership
- **Marketing Tech** — Bluecore, Attentive, Adobe integrations

---

## Notes

<!-- AI assistants: append project-level observations here -->
