# Implementations Log

> AI assistants must append to this file after completing any significant implementation.
> Format: `## [YYYY-MM-DD] Short Title`

---

## [2026-06-30] Agentic Architecture Setup
**Context:** Initial project setup for AI assistant support
**Finding:** Created `.agents/` folder structure with `context/` and `memory/` subfolders. Created `CLAUDE.md` and `COPILOT.md` at root. Established `agents.md` as the central instruction hub for all AI assistants.
**Impact:** All future AI sessions should read `.agents/agents.md` first, then consult context and memory files before taking any action.

---

## [2026-06-30] DAG Lineage Extractor (dag_extractor.py)
**Context:** Needed a structured map of DAG IDs, tasks, and lineage (intra- and inter-DAG) as a foundation for lineage visualization.
**Finding:** Built `dag_extractor.py` — a pure-stdlib (AST-based, no Airflow runtime needed) extractor that produces `dag_lineage.json`. It captures: (1) intra-DAG task lineage via `>>`/`<<`, `.set_downstream/.set_upstream`, `chain()`, and list fan-out/in; (2) inter-DAG lineage via `ExternalTaskSensor` (upstream `external_dag_id`) and `TriggerDagRunOperator` (downstream `trigger_dag_id`); (3) a global `inter_dag_graph` with nodes/edges; (4) `critical_chains` = longest cross-DAG paths. Dynamic dag_ids (e.g. `"{}".format(var)`, Variable-JSON dict lookups) are flagged under `unresolved_references` with raw source expressions rather than dropped. Run: `python dag_extractor.py`.
**Findings on the repo:** 566 DAGs, 7,061 tasks, 8,172 intra-DAG edges, 112 inter-DAG edges, 3 external (undefined-in-repo) DAGs referenced, 48 unresolved dynamic cross-refs. Hub DAGs: `trigger_bimigration*` fan out to many ingestion DAGs; `trigger_goa_job_for_epsilon` triggers the epsilon customer pipelines; allocation DAGs form 4-hop cross-DAG chains.
**Impact:** `dag_lineage.json` is the canonical lineage source for downstream visualization/analysis. The 48 unresolved refs come from dag names stored in Airflow Variable JSON (`variables/`) and need manual/Variable-backed resolution if full inter-DAG closure is required.

---

## [2026-06-30] DAG Lineage Query Tool (dag_query.py)
**Context:** Needed convenient ways to interrogate `dag_lineage.json` instead of reading raw JSON.
**Finding:** Built `dag_query.py`, a stdlib CLI over the lineage graph. Common flags `--json` and `--file` work both before and after the sub-command. Commands: `summary`, `show/tasks/intra` (per-DAG detail), graph traversal `upstream/downstream/neighbors/impact/depends/path` (use `--all` for transitive), structure `roots/leaves/orphans/hubs/chains/cycles`, filters `tag/schedule/find-dag/find-task/operator/mechanism`, data-quality `external/unresolved/errors`, and exports `export-mermaid`/`export-dot`.
**Repo findings via the tool:** 34 root DAGs, 58 leaves, 445 orphans (intra-DAG only, no cross-DAG deps), 56 `US`-tagged DAGs. Top hubs: `trigger_bimigration` (out=12), `trigger_bimigration_eur` (out=11), `ingestion_customer_master_daily` (in=5). `cycles` flags real cycles: the 3 `ingestion_adobe_hourly_*` self-triggers (self-loop via `re_trigger_dag` TriggerDagRunOperator) and a 3-DAG `retail_scam_sales` aus→eur→us→aus loop — worth reviewing.
**Impact:** Query layer is the bridge between `dag_lineage.json` and visualization. `export-mermaid <dag> --depth N` and `export-dot` produce ready-to-render diagrams.

---

## [2026-06-30] DAG Extractor v3 — Skeleton + Action + Variable Lineage (dag_extractor.py)
**Context:** v2 left 48 unresolved dynamic cross-DAG refs and captured no task "action" detail. For the Databricks->Snowflake migration we need (a) full re-drawable DAG skeletons, (b) what each task actually does — esp. Databricks JAR main_class + jar + params, dbt job_id — and (c) resolved cross-DAG lineage including store-time Variable deps. Studied dbt_dom_global_daily, dbx_dom_global_daily, process_inventory_daily as representative patterns.
**Finding:** Rewrote `dag_extractor.py` to schema v3.0. New capabilities:
  - **Variable JSON store**: loads all `variables/*.json` (files shaped `{"<var>": <value>}`), registered by var name. A general `_resolve_value()` resolves Constants, Names, Subscripts `j["k"]`, `.get("k", default)` chains, `Variable.get("X", deserialize_json=True)`, `"{}".format(x)`, and nested list/dict — so dynamic `external_dag_id`, jar paths, main classes and JAR parameters (incl. Snowflake table names like `prod.sales_npii.oms_orders`) all resolve.
  - **Task action**: Databricks (both `json={...}` and direct `spark_jar_task=`/`libraries=` forms) -> `{type, main_class, jar, parameters, notebook_path, python_file}`; dbt `DbtCloudRunJobOperator` -> `{type:dbt_cloud_job, job_id}`.
  - **Store-time Variable lineage**: producer = `Variable.set("X_ExecutionTime"/"...CompletionTime")`; consumer = same string read elsewhere; emits `execution_time_variable` inter-DAG edges (producer->consumer). NOTE: producer var name often differs from the DAG name (e.g. `copy_eur_calendar_weekly` sets `sqoop_eur_calendar_daily_ExecutionTime`).
  - **Dynamic tasks**: f-string `task_id` captured as template (e.g. `dom_{group_task_id}_run`) with `dynamic:true`, action still resolved.
  - **Downstream** now derived from the global edge list; per-DAG `inter_dag_dependencies` has both directions; edges carry `mechanism` + `via_task`/`via_variable`.
**Repo findings:** 566 DAGs, 7,079 tasks, 1,845 Databricks JAR tasks captured, 236 inter-DAG edges (ExternalTaskSensor 81, TriggerDagRunOperator 78, execution_time_variable 77), **0 unresolved cross-refs** (was 48). 1,974 variables loaded.
**Impact:** `dag_lineage.json` is now a re-drawable skeleton + backend-logic map ready for Snowflake migration analysis. `dag_query.py` updated (mechanism printer falls back to `via_variable`). Run: `python dag_extractor.py`.

---

## [2026-06-30] DAG Lineage Visualizer (dag_visualizer.py)
**Context:** Needed to actually *draw* a DAG's task lineage (like the Airflow Graph view) from `dag_lineage.json`, with optional upstream/downstream DAG context.
**Finding:** Built `dag_visualizer.py` using `networkx` + `matplotlib` (Agg backend, writes PNG/SVG; no system Graphviz binary required — layered layout is computed via `nx.topological_generations` + `multipartite_layout`, falling back to spring layout on cycles). It renders the internal task graph from `intra_dag_lineage`, with nodes drawn as colour-coded boxes keyed by task type: Databricks (orange), dbt Cloud job (teal), Sensor (blue), Trigger (purple), Python/other (yellow), External DAG (grey). Cross-DAG context: `--upstream`/`-u`, `--downstream`/`-d`, `--neighbors`/`-n`. Upstream DAGs connect to the relevant `via_task` (or roots), downstream DAGs connect from `from_task`/`via_task` (or leaves); cross-DAG edges are labelled with the mechanism or `via_variable`. Other flags: `--list` (list all dag ids), `-o/--output`, `--dpi`, `--open`. Run: `python dag_visualizer.py <dag_id> [-u] [-d]`.
**Validated on:** dbx_dom_global_daily (15 tasks/18 edges), process_inventory_daily --neighbors (17 tasks, upstream ingestion DAGs + downstream export_nike_inventory_daily/weekly via ExternalTaskSensor + *_ExecutionTime variable edges), dbt_dom_global_daily -d.
**Impact:** Completes the extract -> query -> draw toolchain over `dag_lineage.json`. **Dependency note:** requires `pip install networkx matplotlib` (NOT in requirements.txt — dev-only tool, kept out of the Airflow image). These are not stdlib like the other two tools.

---

## [2026-06-30] DAG Extractor — Conditional Branch Resolution (if/elif/else)
**Context:** Many DAGs (24+) use `gen1_enabled` / `gen2_enabled` flags derived from JSON variables to conditionally create tasks and lineage inside `if(gen1_enabled):` / `else:` blocks. The extractor was visiting ALL branches of if statements, producing incorrect lineage that included both gen1 and gen2 paths.
**Finding:** Implemented three-part fix in `dag_extractor.py`:
  1. **Extended `_resolve_value`** to handle `int()`/`str()`/`float()` builtins, `ast.Compare` (==, !=, <, >, <=, >=), `ast.BoolOp` (and, or), and `ast.UnaryOp` (not, -). This allows evaluating conditions like `int(json["gen1_enabled_localoverride"])==1 and int(Variable.get("gen1_enabled_global"))==1`.
  2. **Extended `_collect_assignments`** with `_collect_conditional_assigns()` to detect module-level `if/elif/else` blocks where all branches assign the same variable (e.g. `gen1_enabled`). Evaluates conditions using resolved variable store and picks the correct branch value. Also filters `ast.walk` results to exclude assignments *inside* conditional blocks (which previously caused premature resolution to wrong values).
  3. **Added `visit_If`** to conditionally traverse only the resolved branch during pass 3, so tasks/edges from the wrong branch are never recorded. Falls back to visiting all branches if the condition can't be resolved.
**Results:** For `process_inventory_daily` with `localoverride="1"` + `global=1` → `gen1_enabled=False` → only gen2 tasks/lineage extracted. Overall: task count dropped from 7076→6731, intra-DAG edges 8076→7514, still 0 errors, 0 unresolved refs.
**Impact:** All 24+ DAGs using gen1/gen2 conditional patterns now extract only the *active* lineage path.
**Run:** From project root: `python tools/dag_extractor.py --dag-dir dags --var-dir variables --output dag_lineage.json`. From tools dir: `python dag_extractor.py --dag-dir ../dags --var-dir ../variables --output dag_lineage.json`.

---

## [2026-07-01] DAG Extractor — Custom Sensor Cross-DAG Detection
**Context:** `dbt_dom_global_daily` depends on `process_na_product_master_daily` via an inline `ProductMasterSensor(BaseSensorOperator)` class with `pm_dag_id` default parameter. The extractor only recognized `ExternalTaskSensor`/`TriggerDagRunOperator` for cross-DAG edges, missing custom sensor classes.
**Finding:** Added Pass 0 (`_collect_custom_sensors`) to `dag_extractor.py` that detects class definitions extending sensor bases (or with "Sensor" in the name) whose `__init__` has `*dag_id*`-named parameters. These are recorded so that `_record_cross_ref` can emit `CustomSensor` mechanism edges when tasks using these classes are instantiated. Values come from kwargs at instantiation or class defaults.
**Impact:** `dbt_dom_global_daily` now correctly shows `process_na_product_master_daily` as upstream. Any future inline custom sensors with dag_id-like params will be auto-detected. Added `CustomSensor` to `MECH_STYLE` in visualizer (indigo `#5c6bc0`).

---

## [2026-08-03] DAG Extractor — Value-list `for` loops now resolve dynamic tasks
**Context:** `ingestion_bluecore_daily` (and 51 other DAGs) generate tasks inside `for x in <value list>` loops — e.g. `for file_type in file_types_list:` where `file_types_list` comes from a Variable-JSON string via `.split(",")`, and `task_id = "..._{0}".format(filetype)` with `filetype = file_type.replace("*","")[:-1]`. These dynamic tasks and their edges were being dropped entirely.
**Finding:** Extended `tools/dag_extractor.py` value-resolution + loop handling:
  - `_resolve_call`: generalized `.format()` (any template incl. `"{0}"`, positional + kwargs), added `str.split`, `str.replace`, `str.strip/lstrip/rstrip`.
  - `_resolve_value`: Subscript branch now handles `ast.Slice` (`x[:-1]`, `x[1:]`, `x[::2]`) in addition to index access.
  - New `_resolve_iterable()`: strictly resolves a loop iterable to a concrete list of scalars (returns `_UNRESOLVED` unless every element is a resolved str/int/float/bool — prevents leaking raw source of unresolved elements).
  - New Pattern 3 in `visit_For`: binds the loop var to each concrete value, binds loop-body assignments via new `_bind_loop_assignment()` (updates `_var_obj` for values, `_var_to_task`/`_callable_to_task` for operator instances), visits the body per element, and restores `_var_to_task` afterward. Existing Pattern 1 (`_task_lists` append accumulators) and Pattern 2 (`zip(...)`) are unchanged and take precedence.
**Repo results:** total tasks 6731→6919 (+188), intra-DAG edges 7514→7706 (+192), inter-DAG edges 237→249 (+12, all legit `TriggerDagRunOperator` edges from `trigger_bimigration_au/eu` loops). 52 DAGs gained tasks; **0 DAGs lost tasks**, `databricks_jar_tasks` unchanged (1597), 0 errors, 0 unresolved. `ingestion_bluecore_daily` 19→40 tasks; visualizer renders 40 tasks / 59 edges cleanly (was incomplete).
**Limitation:** Dynamic Databricks tasks whose `json=` is a user-defined function call (e.g. `pii_ingestion(...)`) capture the task + lineage but not the backend action detail (`main_class`/`jar`/`parameters` stay null) since user functions aren't executed.
**Run:** `python tools/dag_extractor.py --dag-dir dags --var-dir variables --output tools/dag_lineage.json`

---

## [2026-07-01] DAG Visualizer — Fixed `-o` flag (open in browser)
**Context:** The `-o` flag was mapped to `--output` (filename argument), but since the tool always writes to `output/<dag_id>/<dag_id>.html`, this was confusing. Running `-o neighbours` silently consumed "neighbours" as a filename. Also, the info message went to stderr, causing PowerShell `NativeCommandError`.
**Finding:** Changed `-o` to `--open` (boolean flag, opens the HTML in the default browser via `webbrowser.open()`). Custom output path remains as `--output` (long-form only). Info message now prints to stdout.
**Impact:** `-o` now opens the generated file in the browser. `-o -n` = open with neighbors. `--output custom.html` for custom paths.

---

## [2026-08-04] DAG Extractor — Phase 2: repo-wide dynamic-task coverage (13 enhancements)
**Context:** Follow-up to the Bluecore fix. Goal: “not miss even a single task” across all 566 DAGs. Drove the work with a temporary audit harness (`tools/_audit_drops.py`, now deleted) reporting hard drops + collapsed templates after each change.
**Enhancements in `tools/dag_extractor.py`:**
  - `ast.BinOp` (`_resolve_binop`): Add (str/num/list), Mod (`str %`), Mult, Sub/Div/FloorDiv/Pow — fixes concatenated/formatted task_ids.
  - `_resolve_call` builtins: dict `.keys()/.values()/.items()`, `format()`, `len()`, `json.loads`/bare `loads()`, `str.join()`, and `os.path.split/basename/dirname/join/splitext`. **os.path block ordered BEFORE str.split** (shared `.split` attr).
  - `isinstance(x, type|tuple)` via new `_resolve_type_arg` (maps list/dict/str/int/float/bool/tuple/set) + `ast.IfExp` ternary resolution — fixes `g if isinstance(g, list) else [g]`.
  - Relaxed `_resolve_iterable`: accepts list/tuple of ANY concrete element (scalars OR dict/list/tuple) via `_is_concrete_element`; added `range()`, `enumerate()`, `zip()`.
  - `visit_For` Pattern 3 generalized with `_target_names` + `_unpackable` — handles `for k, v in items` tuple-unpacking.
  - Comprehension resolution (`_resolve_comprehension`) + comprehension VISITOR (`_visit_comprehension` on ListComp/SetComp/GeneratorExp/DictComp) — records operator-producing comprehensions like `[factory(task_id=e['id']) for e in cfg]`.
  - Factory detection: Pass 0b `_collect_factories` scans module-level FunctionDefs for `return Operator(task_id=<param>, ...)`; `visit_Call` routes factory calls to `_record_factory_task` (resolves task_id from kwarg OR positional arg, records the REAL operator name).
  - f-string resolution (`_resolve_joinedstr` on `ast.JoinedStr`) — KEY fix: collapsed templates resolve concretely once loop vars are bound.
  - `_bind_loop_assignment` recurses into taken `if` branch + `with` bodies (nested-in-loop assignments).
  - **`visit_FunctionDef`**: snapshots `_var_obj`, pre-binds resolvable function-local straight-line assignments, `generic_visit`, then restores (isolated scope). Fixes function-local config loops (e.g. `dbx_dom_global_daily`: `dom_table_groups = dom_json.get(...); for group in ...`).
**Repo results:** total tasks 6919→7532 (+613), Databricks JAR tasks 1597→1614, intra-DAG edges 7706→8391 (+685), inter-DAG edges stable 249. Hard drops 90→7 (all factory-internal FALSE POSITIVES), collapsed templates 18→0. **0 DAGs lost tasks, 0 empty DAGs, 0 files with errors, 0 unresolved cross-refs, 0 bogus/leaked task_ids.** `dbx_dom_global_daily` now expands all 6 `dom_*_run` + 6 `store_execution_*` tasks (was 2 collapsed templates).
**Verified factory call-site tasks captured:** adyen, zebra, plan_dbt, ImpactMdo, amperity (`amperity_ingestion_customer_360`), attentive, bluecore triggers.
**Limitations:** 7 factory-definition-internal audit false positives (real tasks captured at call sites); user-function `json=` backend-action detail still null (task+lineage captured).
**Run:** `python tools/dag_extractor.py --dag-dir dags --var-dir variables --output tools/dag_lineage.json`

---

## [2026-08-04] DAG Extractor — Phase 3: edge-integrity (dependency capture) + permanent audit
**Context:** Node coverage was complete (7532 tasks) but the GRAPH was broken — many dynamic tasks were captured as nodes yet left disconnected. Added 5 edge-integrity fixes and a permanent audit tool.
**Enhancements in `tools/dag_extractor.py`:**
  - `_track_loop_appends(stmt)` — called per-iteration in visit_For Pattern 3 (after the body is visited, so `_var_to_task` is current); records `<list>.append(<operator>)` (recursing taken `if`/`with`) into `_task_lists` with concrete per-iteration task_ids. Fixes accumulators wired in a separate loop (E1: `dbx_dom_global_daily`).
  - List-literal task lists — pre-pass now registers `X = [op1, op2, ...]` (all elements operator vars) into `_task_lists`, so `x >> X >> y` fans out. Fixes E2 (`export_databricks_fl_datashare`).
  - `visit_Assign` + `_comprehension_task_ids` + `_elt_call_task_id` — registers `X = [factory(task_id=e['id']) for e in cfg]` into `_task_lists` by binding generator targets over resolved iterables and resolving each element's task_id (factory or direct operator). Fixes E3 (`dbt_process_allocation_zebra_daily`, `process_ImpactMdo_daily`, `ingestion_plan_dbt_daily`).
  - Pattern 3 no-restore — operator variables assigned in a loop body keep their LAST-iteration task_id (Python scoping) instead of being restored, so `... >> task >> ...` written after the loop resolves to the real final task. Fixes E4 (`ingestion_store_live_daily`, `ingestion_online_ca_customers_daily`).
  - Template guard — task_ids containing `{` are never added to `_task_lists` (no phantom template edges).
**New tool `tools/audit_lineage.py`:** node+edge integrity audit. Checks phantom edges, dynamic orphans, brace edges, self-loops, empty multi-task DAGs, bogus task_ids; reports static orphans separately (DAG-source review). Exits non-zero on any hard failure. `--list-orphans` lists unwired-in-source tasks.
**Repo results:** intra-DAG edges 8391→8463 (+72), phantom edges 24→0, dynamic orphans →0, brace/self-loop edges 0. Tasks unchanged 7532, Databricks JAR 1614, inter-DAG 249, 0 files with errors. `dbx_dom_global_daily` fully connected (32 edges, 0 orphans; visualizer 34 edges vs 16 before). `export_databricks_fl_datashare` 20 orphans→0.

---

## [2026-08-04] DAG Extractor — subscript-into-accumulator edge fix + Databricks main_class recovery + coverage audit
**Context:** (1) `ingestion_product_online_ses_daily` rendered DISCONNECTED despite all tasks captured. (2) The prior "known limitation" — dynamic Databricks tasks whose `json=` is built by a user function had null `main_class`/`jar` — needed to be resolved for the Databricks→Snowflake migration (need each task's concrete backend action). (3) User asked for validation, full pattern-coverage assurance, and downstream-tool compatibility.
**Finding / fixes in `tools/dag_extractor.py`:**
  - **Subscript-accumulator edges** (3-part fix): idiom `start_list.append(op)` in a loop then `end_list[i-1] >> start_list[i]`, `create >> start_list[0]`, `end_list[len(end_list)-1] >> delete` was collapsing to phantoms. Fix: `_resolve_compare` handles `In`/`NotIn` (so `if i not in [0]:` evaluates, avoiding a spurious `end[-1]>>start[0]` at i=0); `_operand_to_ids` gained an `ast.Subscript` branch → `_subscript_task_id` (resolves `list[idx]` by temporarily binding every `_task_lists` name into `_var_obj`); `_prepopulate_loop_accumulators` runs a side-effect-free assign+append pre-pass so accumulator lists are FULLY populated before the loop body is visited. Result: +28 edges repo-wide (8463→8491), 6 edges recovered for the target DAG; sibling `ingestion_product_retail_bm_daily` also fixed.
  - **main_class from user json-builders**: `_collect_json_builders` (uses `ast.walk` so it also finds functions nested inside indented blocks) records funcs returning a dict literal; `_resolve_json_builder_call` binds resolvable call args to params, resolves the returned dict, restores. `_resolve_call` routes any call whose name is a known builder through it — so builder results resolve inline (`json=get_x(...)`) AND when assigned then referenced (`cfg = create_spark_config(...)` … `json=cfg`). Recovers constant `main_class_name`, jar Variables, `python_file`, `package_name`/`entry_point`. Databricks JAR (main_class) tasks 1614→2264.
  - **python_wheel_task support**: `_databricks_action`/`absorb_spec` now handle `python_wheel_task` (`package_name`, `entry_point`, `parameters`) in addition to `spark_jar_task`, `notebook_task`, `spark_python_task`. Cut SubmitRun tasks with NO action detail 356→1.
  - **Detail guards**: `_is_class_name` (alnum + `._$` only) rejects leaked source templates for `main_class`; new `_clean_detail` strips whitespace and DROPS values containing `[](){}'"` (leaked unresolved sub-expressions) for `python_file`/`package_name`/`entry_point`/`notebook_path`. Removed a `dag_variables[step]['run_file']` leak and a trailing-`\r\n` path.
**Final Databricks coverage audit (2974 tasks, only 3 operators repo-wide: SubmitRun / CreateCluster / TerminateCluster):** 2264 spark_jar (main_class), 315 python_wheel, 245 spark_python, 6 notebook, 142 cluster_lifecycle (create/terminate — no action BY DESIGN), 2 genuinely UNRESOLVED (runtime Variable-driven config the static parser cannot resolve: `ingestion_car_data_monthly`, `process_product_markdown_eu_weekly`). = 2830/2974 (95.2%) resolved to a concrete action.
**Validation method:** cross-checked every resolved value verbatim against DAG source + the whole `variables/*.json` Variable store. Of ~3140 detail values, only 9 not found verbatim — all legitimately f-string-composed (`export_bi_extracts_reports_daily`: `f"com.footlocker.BIExtracts.apps.{main_class}"`). 0 fabricated, 0 leaked source.
**Coverage assurance:** empirically enumerated — only the 3 operators above and task types spark_jar_task / spark_python_task / python_wheel_task (+ notebook via Variables) exist repo-wide; no RunNow / spark_submit / sql / dbt / pipeline / run_job variants. Coverage is evidence-based, not assumed.
**Downstream compat:** `tools/export_dag_details.py` runs clean on the updated schema (566 DAGs, 2974 Databricks rows) — added a `_backend()` classifier + `backend`/`package_name`/`entry_point` columns to `databricks_tasks.xlsx`. Schema is additive; `dag_visualizer.py` unaffected.
**Run:** `python tools/dag_extractor.py --dag-dir dags --var-dir variables --output tools/dag_lineage.json 2>$null` (exit 1 + SyntaxWarning from `export_market_planning_na_quarterly.py` is EXPECTED; report still writes).
**Finding — 68 remaining static orphans are DAG-source bugs, not extractor misses:** defined-but-never-wired tasks, and the `store_ExecutionTime\n(chain)` missing-`>>` idiom parsed as a function call (~20 DAGs). Surfaced for owner review.
**Docs:** `tools/DAG_LINEAGE_AUDIT.md` (shareable) updated with edge-loss patterns (E1–E4), edge-integrity fixes (14–18), and the validation runbook (§6 incl. `audit_lineage.py`).
**Run:** `python tools/dag_extractor.py --dag-dir dags --var-dir variables --output tools/dag_lineage.json` then `python tools/audit_lineage.py` (expect `RESULT: PASS`).

---