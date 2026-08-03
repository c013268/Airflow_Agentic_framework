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

## [2026-07-01] DAG Visualizer — Fixed `-o` flag (open in browser)
**Context:** The `-o` flag was mapped to `--output` (filename argument), but since the tool always writes to `output/<dag_id>/<dag_id>.html`, this was confusing. Running `-o neighbours` silently consumed "neighbours" as a filename. Also, the info message went to stderr, causing PowerShell `NativeCommandError`.
**Finding:** Changed `-o` to `--open` (boolean flag, opens the HTML in the default browser via `webbrowser.open()`). Custom output path remains as `--output` (long-form only). Info message now prints to stdout.
**Impact:** `-o` now opens the generated file in the browser. `-o -n` = open with neighbors. `--output custom.html` for custom paths.

---