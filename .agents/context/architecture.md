# Architecture — DAE Astro Airflow

> **Last updated:** 2026-06-30
> **Maintained by:** AI assistants — update when architecture evolves

---

## DAG Categories & Naming Conventions

DAG files follow a consistent naming pattern that encodes their function:

```
{prefix}_{domain}_{sub-domain/system}_{region}_{schedule}.py
```

### Prefixes

| Prefix | Meaning |
|--------|---------|
| `dbt_ingestion_` | Runs dbt models that ingest raw source data |
| `dbt_process_` | Runs dbt models that transform/process data |
| `copy_` | Copies data between environments/regions |
| `caselot_` | Caselot inventory-specific pipelines |
| `bluecore_` | Bluecore marketing platform pipelines |
| `blueyonder_` | Blue Yonder (JDA) supply chain pipelines |
| *(none)* | Custom/standalone DAGs |

### Schedule Suffixes

| Suffix | Frequency |
|--------|-----------|
| `_daily` | Runs once per day |
| `_hourly` | Runs every hour |
| `_weekly` | Runs once per week |

---

## Pipeline Design Patterns

### dbt DAGs
- Use Airflow's dbt operator or BashOperator to invoke dbt CLI
- Models are organised by domain and region in the dbt project
- dbt jobs are typically called with `--select` tags or model paths

### Copy DAGs
- Move processed data from US/NA environment to EU or AUS environments
- Important for data residency compliance — EU data must stay in EU after copy

### Ingestion DAGs
- Pull data from source systems (APIs, SFTP, databases)
- Land raw data into the data lake before dbt processing

---

## Dependency Patterns

- Many `dbt_process_` DAGs depend on their corresponding `dbt_ingestion_` DAG completing first
- Regional `copy_` DAGs typically run after the US pipeline completes
- Allocation DAGs (`dbt_process_allocation_*`) have both daily and weekly variants that operate on different model selections

---

## Plugin Architecture

```
plugins/
```
Custom plugins extend Airflow with project-specific operators, hooks, and sensors. Always check plugins before writing custom Python inside a DAG — the functionality may already exist.

---

## Test Structure

```
tests/
├── dags/       # Import tests, DAG structure validation, task count checks
└── plugins/    # Unit tests for custom operators/hooks
```

---

## Notes

<!-- AI assistants: append architectural observations and changes here -->
