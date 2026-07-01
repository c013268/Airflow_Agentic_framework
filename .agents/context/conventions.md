# Conventions & Coding Standards — DAE Astro Airflow

> **Last updated:** 2026-06-30
> **Maintained by:** AI assistants — update when new patterns are established

---

## DAG File Conventions

### File Naming
- Use snake_case for all DAG filenames
- Follow the pattern: `{prefix}_{domain}_{system}_{region}_{schedule}.py`
- Region codes: `na`, `us`, `eur`, `emea`, `apac`, `aus`, `champ`, `global`
- Schedule codes: `daily`, `hourly`, `weekly`

### DAG ID
- DAG ID should match or closely reflect the filename (without `.py`)
- Must be unique across the entire Airflow environment

### DAG Structure Template
```python
from airflow import DAG
from airflow.utils.dates import days_ago
from datetime import timedelta

default_args = {
    'owner': 'dae',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': True,
}

with DAG(
    dag_id='...',
    default_args=default_args,
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
    tags=['domain', 'region', 'schedule'],
) as dag:
    ...
```

---

## Coding Standards

### General Python
- Follow **PEP 8** style guidelines
- Use type hints where practical
- Keep DAG files focused — business logic belongs in plugins or dbt, not inline in DAGs
- Avoid long inline shell scripts; extract to scripts or operators

### Airflow Specifics
- Always set `catchup=False` unless backfilling is explicitly required
- Use `tags` on every DAG for filtering in the UI
- Use Airflow Variables and Connections — never hardcode environment-specific values
- Prefer `TaskFlow API` (`@task` decorator) for new Python tasks
- Use `depends_on_past=False` unless there is an explicit reason

### dbt DAGs
- Pass `--no-write-json` when running dbt in production to reduce overhead unless artifacts are needed
- Use `--profiles-dir` to point to the correct profiles location
- Tag dbt models and select by tag in DAG calls where possible

---

## Testing Standards

- Every new DAG must have at minimum an **import test** in `tests/dags/`
- Import tests verify the DAG file loads without errors and the DAG object is valid
- Plugin unit tests live in `tests/plugins/`
- Run tests locally before committing: `pytest tests/`

---

## Git & Change Management

- Deprecated DAGs go to `archive/` — do not delete them outright
- Include the JIRA/ticket number in commit messages where applicable
- Update `CHANGELOG.md` for any significant DAG additions or removals

---

## Notes

<!-- AI assistants: append new conventions and patterns as they are established -->
