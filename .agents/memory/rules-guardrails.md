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

## [2026-08-04] Lineage extractor — never emit unvalidated backend-action detail
**Rule:** When resolving Databricks action detail in `tools/dag_extractor.py`, never emit a value that hasn't passed a shape guard. `main_class` must pass `_is_class_name` (alnum + `._$`); `python_file`/`package_name`/`entry_point`/`notebook_path` must pass `_clean_detail` (no `[](){}'"`). If a value can't be statically resolved, leave it null → it surfaces as `backend=UNRESOLVED` in the export.
**Reason:** The Databricks→Snowflake migration relies on this output being TRUTHFUL. A leaked source template (e.g. `dag_variables[step]['run_file']`) masquerading as a real path is worse than an honest gap.
**Enforcement:** After any extractor change, regenerate and re-run the verifier (resolved values must match DAG source OR `variables/*.json` verbatim, modulo f-string composition); confirm `databricks_tasks.xlsx` has 0 garbage in main_class/path/name columns.

---

<!-- AI assistants: append new rules and guardrails above this line -->

