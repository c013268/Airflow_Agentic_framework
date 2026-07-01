# Rules & Guardrails

> These are hard constraints. AI assistants must check this file before making any change.
> Format: `## [YYYY-MM-DD] Rule Title`

---

## [2026-06-30] Never Hardcode Credentials
**Rule:** Never write connection strings, passwords, API keys, or credentials directly in any DAG or plugin file.
**Reason:** Security — credentials must live in Airflow Connections or environment variables only.
**Enforcement:** If a DAG file needs a connection, use `BaseHook.get_connection('conn_id')` or an Airflow Variable.

---

## [2026-06-30] Never Delete DAGs — Archive Instead
**Rule:** When a DAG is deprecated or retired, move it to `archive/` — do not delete it.
**Reason:** Audit trail and potential rollback reference.
**Enforcement:** Always `mv dags/file.py archive/file.py` and update `CHANGELOG.md`.

---

## [2026-06-30] Scope Changes Narrowly in Multi-Region Pipelines
**Rule:** When modifying a DAG that has regional variants (e.g., `_na_`, `_eur_`, `_apac_`), do not assume the same fix applies to all regions without checking each variant.
**Reason:** Regional pipelines may have different schemas, schedules, data sources, or compliance requirements.
**Enforcement:** Read each regional variant independently before applying a change.

---

## [2026-06-30] catchup=False Is Default
**Rule:** All new DAGs must have `catchup=False` unless backfilling is explicitly required and documented.
**Reason:** Accidental catchup runs can trigger hundreds of historical pipeline executions, overloading the system and data warehouse.
**Enforcement:** Verify `catchup=False` is present before submitting any new DAG.

---

## [2026-06-30] EU Data Residency
**Rule:** Do not route EU customer data through non-EU infrastructure. Copy DAGs that move data TO EU are fine; never write DAGs that copy EU customer data OUT of EU to non-EU systems.
**Reason:** GDPR compliance.
**Enforcement:** Always check the direction of data flow in `copy_eur_*` and `copy_*_eu*` DAGs.

---

## [2026-06-30] Tests Required for New DAGs
**Rule:** Every new DAG must have at minimum an import test in `tests/dags/`.
**Reason:** Prevents broken DAG files from causing Airflow scheduler failures.
**Enforcement:** PR should not be merged without corresponding test file.

---

<!-- AI assistants: append new rules and guardrails above this line -->
