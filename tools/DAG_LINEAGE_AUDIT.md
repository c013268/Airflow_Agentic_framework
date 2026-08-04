# DAG Lineage Extractor — Dynamic-Task Coverage Audit & Fixes

**Date:** 2026-08-04
**Scope:** All 566 DAGs in `dags/`
**Component:** `tools/dag_extractor.py` (pure-stdlib AST parser → `tools/dag_lineage.json`)

---

## 1. Executive summary

The lineage extractor was **silently dropping dynamically-generated tasks** — tasks
built inside `for` loops, comprehensions, and factory functions. Because the drop was
silent, downstream artifacts (the visualizer graphs and the Excel exports) looked
"complete" while actually missing hundreds of tasks and their dependency edges.

A repo-wide audit found **90 dropped call sites and 18 collapsed dynamic templates**
across ~65 DAG files. We implemented a series of AST-resolution enhancements that
recovered **every recoverable task**.

A second, deeper audit then checked **dependency edges** (not just task nodes) and
found that many dynamic tasks were captured as *nodes* but left **disconnected** —
their `>>` edges were being dropped or pointed at phantom nodes. This was the more
dangerous class of defect because task counts looked correct while the *graph* was
wrong. All recoverable edges are now captured.

| Metric | Before | After | Δ |
|---|---|---|---|
| Total tasks | 6,919 | **7,532** | **+613** |
| Databricks JAR tasks | 1,597 | 1,614 | +17 |
| Intra-DAG edges | 7,706 | **8,463** | **+757** |
| Inter-DAG edges | 249 | 249 | 0 |
| Hard drops | 90 | **7** * | −83 |
| Collapsed dynamic templates | 18 | **0** | −18 |
| **Dynamic tasks with no edges (orphans)** | many | **0** | — |
| **Edges pointing at phantom (non-task) nodes** | 24 | **0** | −24 |
| Template-brace / self-loop edges | — | **0** | — |
| DAGs that lost tasks | — | **0** | — |
| Files with parse errors | 0 | 0 | 0 |

\* The 7 remaining "drops" are **false positives by design** — see §5.

> Combined with the earlier Bluecore fix (6,731 → 6,919), total recovery this
> initiative is **6,731 → 7,532 tasks (+801)**.

---

## 2. Root cause

The extractor resolves a task only when it can compute the task's `task_id` string at
parse time. A task was dropped whenever a `task_id=` value **could not be resolved**,
usually because the value depended on a loop variable, a config value, or a Python
construct the resolver didn't understand.

Two failure modes:

- **Hard drop** — `task_id=` present but unresolvable → task never recorded.
- **Collapsed template** — the `task_id` was recorded but still contained an
  unexpanded placeholder (e.g. `amperity_ingestion_{table['name']}`), so the loop's
  N tasks collapsed into 1 template node.

---

## 3. Patterns observed (grouped by DAG-name family)

Each pattern below is a distinct code idiom used across the repo. The example DAG
names show how widespread each idiom is.

| # | Pattern | Symptom | Example DAGs |
|---|---|---|---|
| 1 | **String concatenation in `task_id`** (`'x_{}'.format(t) + '_gen2'`, `'prefix_' + i`) | Hard drop | `ingestion_*_gen2`, `process_hyperparametertuning_*`, `process_product_markdown_weekly`, `ingestion_online_ca_customers`, `ingestion_peoplesoft_purchase*` |
| 2 | **Loop over list-of-dicts / list-of-tuples** (`for cfg in tables: task_id=cfg['adlsTableName']`) | Hard drop + collapsed template | `export_npd_weekly`, `dbt_process_amperity_na_daily` |
| 3 | **Loop over a dict / `dict.keys()` comprehension** (`[i for i in cfg.keys()]`) | Hard drop | multiple `ingestion_*` |
| 4 | **Factory functions** (`def _f(task_id): return Operator(task_id=task_id)` called in a loop, positional or kwarg) | Hard drop | `dbt_process_adyen_na_daily`, `dbt_process_amperity_na_daily`, `dbt_process_bluecore_daily`, `dbt_process_attentive_sms_daily`, `dbt_process_allocation_zebra_daily`, `ingestion_plan_dbt_daily`, `process_ImpactMdo_daily` |
| 5 | **`range()` / `enumerate()` loops** (`'group_{}_start'.format(i)`, `powerbi_truncate_{number}`) | Hard drop | `ingestion_product_online_ses_daily`, `ingestion_product_retail_bm_daily`, `process_promotion_master_daily`, `process_truncate_pbi_daily` |
| 6 | **Builtin `format()` / `len()` / `json.loads()` / `str.join()`** | Hard drop | `export_npd_weekly`, `process_fair_share_model` |
| 7 | **`str.replace` / `os.path.*` on a loop var** | Hard drop | `example_dag_advanced`, `ingestion_inmoment_*` |
| 8 | **f-string `task_id` collapsing** (`f"dom_{group}_run"`) | Collapsed template | `dbt_process_amperity_na_daily`, `dbx_dom_global_daily` |
| 9 | **Function-local config loops** (`groups = cfg.get(...); for g in groups: ...`) | Collapsed template | `dbx_dom_global_daily` |

### 3b. Edge-loss patterns (nodes captured, dependencies dropped)

These produced correct task *counts* but a broken *graph* — the more dangerous class.

| # | Pattern | Symptom | Example DAGs |
|---|---|---|---|
| E1 | **Accumulator wired in a separate loop** — `tasks.append(t)` inside a dynamic loop, then `for t in tasks: start >> t` / `zip(tasks, exec_tasks)` afterwards | Dynamic tasks captured but **0 edges** | `dbx_dom_global_daily` |
| E2 | **List-literal of operators fanned out** — `ALL_TASKS = [op1, ...]`; `x >> ALL_TASKS >> y` | List treated as one **phantom node**; members orphaned | `export_databricks_fl_datashare`, `export_databricks_zebra_datashare` |
| E3 | **List-comprehension of factory tasks** — `bronze = [factory(task_id=e["id"]) for e in cfg]`; `bronze >> next` | Phantom `bronze` node; members orphaned | `dbt_process_allocation_zebra_daily`, `process_ImpactMdo_daily`, `ingestion_plan_dbt_daily` |
| E4 | **Loop var wired after the loop** — `for t in list: task = Op(...)`; then `... >> task >> ...` | Phantom node named after the variable | `ingestion_store_live_daily`, `ingestion_online_ca_customers_daily`, `ingestion_inmoment_*` |

---

## 4. Fixes (13 enhancements to `tools/dag_extractor.py`)

All changes are additive resolution logic — **no existing behavior was removed**, and
the graph schema is unchanged.

1. **`ast.BinOp`** resolution — `+` (str/num/list), `%` (str), `*`, and numeric
   `-` `/` `//` `**`. (Pattern 1)
2. **Dict methods & builtins** in `_resolve_call` — `.keys()/.values()/.items()`,
   `format()`, `len()`, `json.loads()` / bare `loads()`, `str.join()`. (Patterns 2, 3, 6)
3. **`os.path.*`** — `split/basename/dirname/join/splitext`. *Ordered **before** the
   `str.split` branch* because they share the `.split` attribute name. (Pattern 7)
4. **`isinstance()` + `ast.IfExp`** (ternary) — resolves
   `g if isinstance(g, list) else [g]`. (Pattern 9)
5. **Relaxed `_resolve_iterable`** — accepts a list/tuple of *any* concrete element
   (scalars **or** dicts/lists/tuples), still strict for literals with unresolved
   elements. Added `range()`, `enumerate()`, `zip()`. (Patterns 2, 3, 5)
6. **`visit_For` tuple-unpacking** — `for k, v in items:` via `_target_names` +
   `_unpackable`. (Pattern 3)
7. **Comprehension resolution** — `_resolve_comprehension` for
   list/set/dict/generator comprehensions. (Pattern 3)
8. **Comprehension visitor** — records operator-producing comprehensions like
   `[factory(task_id=e['id']) for e in cfg]`. (Patterns 4, 8)
9. **Factory detection** — a pre-pass (`_collect_factories`) finds module-level
   `def`s that `return Operator(task_id=<param>, ...)`; call sites route through
   `_record_factory_task`, resolving the `task_id` from a kwarg **or** a positional
   arg and recording the **real** operator name. (Pattern 4)
10. **f-string resolution** — `_resolve_joinedstr` on `ast.JoinedStr` (handles `!r`
    `!s` `!a` conversions and format specs). The key fix for collapsed templates.
    (Pattern 8)
11. **Nested `if` / `with` in loops** — `_bind_loop_assignment` recurses into the
    taken branch and `with` bodies. (Pattern 7)
12. **`visit_FunctionDef`** — snapshots the variable table, pre-binds resolvable
    function-local straight-line assignments, walks the body, then restores (scope is
    isolated, so nothing leaks between functions). Enables function-local config
    loops. (Pattern 9)
13. **`ast.Slice` in subscripts** — `x[:-1]`, `x[1:]`, `x[::2]` (from the earlier
    Bluecore fix, retained).

### Edge-integrity fixes (dependency capture)

14. **Per-iteration append tracking** (`_track_loop_appends`) — records
    `list.append(operator)` inside a dynamic loop so the accumulator resolves to
    the concrete per-iteration task_ids for later wiring loops. (E1)
15. **List-literal task lists** — `X = [op1, op2, ...]` is registered in
    `_task_lists`, so `x >> X >> y` fans out to every member. (E2)
16. **List-comprehension task lists** (`visit_Assign` + `_comprehension_task_ids`)
    — `X = [factory(...) for e in cfg]` registers X → member task_ids. (E3)
17. **Last-iteration operator scoping** — operator variables assigned in a loop
    body keep their final task_id after the loop (Python semantics), so
    `... >> task >> ...` written after the loop resolves to the real final task
    instead of a phantom node. (E4)
18. **Template-guard on task lists** — unresolved template ids (containing `{`)
    are never added to `_task_lists`, preventing phantom template edges.

---

## 5. Remaining "drops" — false positives (do not fix)

Seven hard drops remain. All are the `task_id=task_id` line **inside a factory
definition**:

```python
def _dbt_task(task_id, ...):
    return DbtCloudRunJobOperator(task_id=task_id, ...)   # <-- audit flags this
```

`task_id` here is a function parameter — it is only a concrete value at the **call
site**, which we DO capture. Flagging the definition is inherent to a static audit and
is expected. Affected definitions: `dbt_process_adyen_na_daily`,
`dbt_process_allocation_zebra_daily`, `dbt_process_amperity_na_daily`,
`dbt_process_attentive_sms_daily`, `dbt_process_bluecore_daily`,
`ingestion_plan_dbt_daily`, `process_ImpactMdo_daily`.

**Resolved (2026-08-04):** when a Databricks task's `json=` payload is built by a
*user-defined* function (e.g. `json=get_ingestion_json(...)`), the backend action
detail is now recovered. `_collect_json_builders` records module-level functions
that return a dict literal, and `_resolve_json_builder_call` binds the resolvable
call args to the function's parameters and statically resolves the returned dict —
recovering the constant `main_class_name` and the jar Variables. A `_is_class_name`
guard rejects any leaked source template (e.g. a `main_class_name` that is itself
`'{}'.format(json_dict.get('mainclass'))`), keeping it `null` instead. This raised
Databricks JAR-task coverage from 1,614 to 2,264.

### 5b. Remaining orphan tasks are REAL (defects in the DAG source, not the extractor)

After the edge fixes, **68 tasks still have no edges** — but every one was verified
to be genuinely unwired *in the DAG source*. The extractor is correctly reporting
them; several are latent authoring bugs worth fixing in the DAGs:

- **Defined-but-never-wired tasks** — e.g. `wait_operator`, `wait_operator_etl`,
  `powerbirefresh_lst`, `wait_operator_for_ingestion` are instantiated but never
  appear in any `>>` / `set_upstream` / `chain()` (`export_omni_enterprise_*`,
  `export_storeprofile_daily`, `ingestion_allocation_*`).
- **Missing-`>>` authoring bug** — several DAGs write:
  ```python
  store_ExecutionTime
  (
      dagstart >> task_a >> task_b >> dagend
  )
  ```
  The newline before `(` makes Python parse this as the call
  `store_ExecutionTime(dagstart >> ... >> dagend)`, so `store_ExecutionTime` is
  **not** in the dependency chain. Appears in ~20 `export_*` / `ingestion_*` DAGs.
  These should be fixed in the DAGs (change to `... >> store_ExecutionTime`).

> Bottom line: **0 orphans are caused by the extractor.** The remaining orphans are
> a faithful reflection of the code as written.

---

## 6. How to validate

Run from the repo root (`C:\...\Airflow_FL`). PowerShell; `2>$null` suppresses one
known `SyntaxWarning` from `export_market_planning_na_quarterly.py`.

### 6.1 Regenerate the lineage and check the headline metrics

```powershell
python tools/dag_extractor.py --dag-dir dags --var-dir variables --output tools/dag_lineage.json 2>$null
```

Confirm the summary shows:
`566 DAGs`, `7532 total tasks`, `1614 Databricks JAR tasks`,
`0 files with errors`, `0 unresolved cross-refs`.

### 6.2 Confirm no DAG is empty and no task_id leaked source text

```powershell
python -c "import json,re; d=json.load(open('tools/dag_lineage.json'))['dags']; empty=[k for k,v in d.items() if not v['tasks']]; bad=[(k,t['task_id']) for k,v in d.items() for t in v['tasks'] if re.search(r'[()\[\] {}]', t['task_id'])]; print('empty DAGs:', len(empty), '| bogus task_ids:', len(bad))"
```

Expected: `empty DAGs: 0 | bogus task_ids: 0`.

### 6.3 Spot-check a previously-broken DAG

```powershell
python -c "import json; d=json.load(open('tools/dag_lineage.json'))['dags']; print(sorted(t['task_id'] for t in d['dbx_dom_global_daily']['tasks'] if 'dom_' in t['task_id'] or 'store_exec' in t['task_id']))"
```

Expected: 6 `dom_*_run` + 6 `store_execution_*` tasks (previously 2 collapsed
templates).

### 6.4 Edge-integrity audit (the important one)

This is how you prove the *graph* is correct, not just the task counts. Run the
permanent audit script — it checks for phantom (non-task) edge endpoints, dynamic
tasks left with no edges, template-brace edges, self-loops, empty DAGs, and bogus
task_ids. It exits non-zero (`RESULT: FAIL`) if any hard check fails.

```powershell
python tools/audit_lineage.py
```

Expected tail:

```
Phantom edges ......... 0   (must be 0)
Dynamic orphans ....... 0   (must be 0)
Brace edges ........... 0   (must be 0)
Self-loop edges ....... 0   (must be 0)
Empty multi-DAGs ...... 0   (must be 0)
Bogus task_ids ........ 0   (must be 0)
Static orphans ........ 68   (DAG-source review, not a bug)

RESULT: PASS
```

To review the 68 static orphans (tasks the DAG authors never wired — see §5b):

```powershell
python tools/audit_lineage.py --list-orphans
```

### 6.5 Spot-check a previously-disconnected dynamic DAG

```powershell
python -c "import json; v=json.load(open('tools/dag_lineage.json'))['dags']['dbx_dom_global_daily']; print([(e['upstream'],e['downstream']) for e in v['intra_dag_lineage'] if 'consignments' in e['upstream'] or 'consignments' in e['downstream']])"
```

Expected: `dom_databricks_group_start -> dom_consignments_run`,
`dom_consignments_run -> store_execution_consignments`,
`store_execution_consignments -> databricks_done`.

### 6.6 Render the graph

```powershell
python tools/dag_visualizer.py dbx_dom_global_daily -o
python tools/dag_visualizer.py ingestion_bluecore_daily -o
```

### 6.7 Export the Excel workbooks

```powershell
python tools/export_dag_details.py 2>$null
```

Expected: `dag_overview.xlsx` (566 rows) and `databricks_tasks.xlsx` (2,974 rows) in
`output/`. **Verified working** with the regenerated lineage — no schema change was
made, so the export required no updates.

---

## 7. Files touched

- **`tools/dag_extractor.py`** — 18 enhancements (13 node-coverage + 5 edge-integrity).
  No schema change.
- **`tools/audit_lineage.py`** — NEW permanent integrity audit (node + edge). Run it
  after every regeneration; it exits non-zero on any hard failure.
- **`tools/dag_lineage.json`** — regenerated (canonical output, 7,532 tasks, 8,463 edges).
- Memory: `.agents/memory/errors-gotchas.md`, `.agents/memory/implementations.md`
  (dated `2026-08-04` entries).
- No DAG files were modified — only analyzed. (§5b lists DAG-source authoring bugs
  the audit surfaced, for owner review.)
