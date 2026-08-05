# Errors, Gotchas & Pitfalls

> AI assistants must append to this file when encountering bugs, unexpected behaviours, or tricky edge cases.
> Format: `## [YYYY-MM-DD] Short Title`

---

## Template Entry
```
## [YYYY-MM-DD] Short descriptive title
**Context:** What was being worked on when this was found
**Error/Gotcha:** What happened or what the problem is
**Root Cause:** Why it happens (if known)
**Fix/Workaround:** How to resolve or avoid it
**Affects:** Which DAGs, files, or regions are impacted
```

---

## [2026-06-30] DAG Extractor v3 — store-time Variable edge nuances
**Context:** Building `execution_time_variable` cross-DAG edges in `dag_extractor.py` from `Variable.set`/`Variable.get` of `*ExecutionTime`/`*CompletionTime`.
**Error/Gotcha:** (1) f-string var names (e.g. `f"dbx_dom_{group}_ExecutionTime"`) contribute a bare `_ExecutionTime` Constant fragment that was wrongly picked up as a consumed variable. (2) The same store-time variable is sometimes `Variable.set` by more than one DAG, producing multiple producer->consumer edges for one variable.
**Root Cause:** AST string-suffix matching catches JoinedStr fragments; producer var names are not unique across DAGs.
**Fix/Workaround:** Exclude JoinedStr constant fragments and names starting with `_` or shorter than `CompletionTime` (see `_collect_store_time_variables`). Multiple producers are kept intentionally — they reflect a real ambiguity worth reviewing, not a bug.
**Affects:** `dag_extractor.py`, `dag_lineage.json` `execution_time_variable` edges.

## [2026-06-30] DAG Extractor — ast.walk picks up assignments inside if blocks
**Context:** Implementing conditional branch resolution for `gen1_enabled` in `dag_extractor.py`.
**Error/Gotcha:** `ast.walk(tree)` visits ALL nodes including those nested inside `if/elif/else` bodies. When collecting `assigns`, it found `gen1_enabled = True` from inside the first `if` branch body and resolved it as a simple constant assignment — before the conditional logic could be evaluated.
**Root Cause:** `ast.walk` is a depth-first traversal over the entire tree; it doesn't distinguish between top-level statements and nested blocks.
**Fix/Workaround:** After identifying which `if` blocks contain conditional variable assignments (`_collect_conditional_assigns`), filter the `assigns` list to exclude any assignment node whose variable name matches a conditional variable AND whose node is physically inside one of those `if` blocks (checked via `_node_inside_if_blocks` using `id()` comparison).
**Affects:** `dag_extractor.py` `_collect_assignments()`. Any future changes to variable resolution should be aware that conditional assignments are handled separately from simple assignments.

## [2026-06-30] DAG Extractor — Running from tools/ directory requires relative paths
**Context:** Running `python dag_extractor.py --dag-dir dags --var-dir variables` from the `tools/` directory.
**Error/Gotcha:** The default paths in `main()` use `os.path.join(here, "dags")` where `here` is the directory of the script itself (`tools/`). So the defaults resolve to `tools/dags` and `tools/variables` which don't exist.
**Root Cause:** Defaults are relative to the script's location, not CWD. When running from `tools/`, you must override with `--dag-dir ../dags --var-dir ../variables`.
**Fix/Workaround:** Either run from the project root (`python tools/dag_extractor.py`) which uses correct defaults (sibling `dags/` and `variables/` folders), or explicitly pass `--dag-dir ../dags --var-dir ../variables` when running from `tools/`.
**Affects:** `dag_extractor.py`, `dag_visualizer.py`, `dag_query.py` — all tools in `tools/` share this convention.

## [2026-08-03] DAG Extractor — dynamic tasks in `for x in <value list>` loops were dropped
**Context:** `ingestion_bluecore_daily` builds tasks in `for file_type in file_types_list:` loops where `file_types_list = bluecore_ingestion_json["bluecore_file_types"].split(",")` (a Variable-JSON value) and `task_id = "ingest_files_from_bluecore_blob_{0}".format(filetype)` with `filetype = file_type.replace("*","")[:-1]`.
**Error/Gotcha:** The extractor captured only the 19 static tasks and silently DROPPED all 21 dynamically-generated tasks (`ingest_files_from_bluecore_blob_*`, `strip_pii_data_from_bluecore_gen2_*`, `archive_bluecore_*`) plus their edges. The visualizer then rendered an incomplete graph. This same pattern affected **52 DAGs total** (188 tasks, 192 intra-edges, 12 inter-edges missing repo-wide).
**Root Cause:** `visit_For` only handled loops over `_task_lists` (`.append()` accumulators) and `zip(...)`; iterating a resolvable *value* list fell to `generic_visit` with the loop var unresolved. Compounding this: `_resolve_call` `.format` only handled the literal `"{}"` (not `"..._{0}"`), there was no `str.split`/`str.replace` resolution, and `_resolve_value`'s Subscript branch didn't handle `ast.Slice` (`[:-1]`).
**Fix/Workaround:** In `tools/dag_extractor.py`: (1) generalized `.format` + added `str.split`/`.replace`/`.strip` in `_resolve_call`; (2) added `ast.Slice` support in the Subscript branch of `_resolve_value`; (3) added `_resolve_iterable` (strict — only concrete scalar lists, guards against leaking raw source of unresolved list elements); (4) added Pattern 3 to `visit_For` that binds the loop var per element, binds loop-body assignments via `_bind_loop_assignment` (updates `_var_obj` for values and `_var_to_task` for operator instances so `>>` edges resolve), visits the body, then restores `_var_to_task`. No regressions: 0 DAGs lost tasks, `databricks_jar_tasks` unchanged, 0 errors, 0 unresolved.
**Known remaining limitation:** When a dynamic Databricks task's `json=` is built by a *user-defined* function (e.g. `json=pii_ingestion(...)`), the action's `main_class`/`jar`/`parameters` stay null because the extractor does not execute user functions. The task and its lineage ARE captured; only the backend-action detail is partial. Revisit if migration analysis needs those main_classes.
**Affects:** `tools/dag_extractor.py`; 52 DAGs incl. `ingestion_bluecore_daily(_eu)`, `ingestion_allocation_*`, `ingestion_po_*`, `ingestion_target_*`, `trigger_bimigration_au/eu`, `ingestion_retail_scam_sales_*`.

## [2026-08-04] DAG Extractor — repo-wide audit found 9 more dynamic-task drop patterns
**Context:** After the Bluecore fix, ran an exhaustive repo-wide audit (temporary harness `tools/_audit_drops.py`, since deleted) that flagged every operator Call with a `task_id=` kwarg that failed to resolve (hard drops) plus task_ids still containing `{`/`}` (collapsed dynamic templates). Baseline: 90 hard drops + 18 collapsed templates across ~52 DAGs.
**Error/Gotcha categories found (all silently dropped or collapsed dynamic tasks):**
  1. BinOp string concat in task_id (`'x_{}'.format(t) + '_gen2'`, `'prefix_' + i`).
  2. Loops over list-of-dicts / list-of-tuples (`for cfg in configs:` where each elt is a dict).
  3. `for x in <dict>` and `[i for i in dict.keys()]` comprehensions.
  4. **Factory functions** — `def _f(task_id, ...): return Operator(task_id=task_id, ...)` called with the task_id positionally (`_dbt_task("trigger_...", ...)`) or by kwarg.
  5. `range(...)` / `enumerate(...)` / `zip(...)` loops.
  6. builtin `format(v)`, `len()`, `json.loads`/bare `loads()`, `str.join()`, `os.path.*`.
  7. f-string task_ids (`f"dom_{group}_run"`) collapsing when loop vars were bound but f-strings weren't resolved.
  8. Nested `if`/`with` inside loops hiding the loop-body assignment.
  9. **Function-local** config loops (`groups = cfg.get(...); for g in groups:`) — `_collect_assignments` only bound MODULE-level names, so function-local iterables never resolved.
**Gotcha — `str.split` swallowed `os.path.split`:** both are `.split` attribute accesses; the `str.split` branch in `_resolve_call` matched `os.path.split(...)` first and returned garbage. **Fix: order the `os.path.*` block BEFORE the `str.split` block.**
**Gotcha — factory-definition internals are inherent audit FALSE POSITIVES:** the `task_id=task_id` line inside a `def` never resolves (task_id is a param); the real task comes from the call site. 7 such false positives remain by design — do NOT try to “fix”

---

## [2026-08-04] Edge-loss idiom: subscript into an operator-accumulator list
**Context:** `ingestion_product_online_ses_daily` / `ingestion_product_retail_bm_daily` rendered DISCONNECTED though all tasks were captured.
**Finding:** Idiom `start_list.append(op)` in a loop, then wiring via list INDEX — `end_list[i-1] >> start_list[i]`, `create >> start_list[0]`, `end_list[len(end_list)-1] >> delete`. `_operand_to_ids` returned `[None]` for `ast.Subscript` (so `>>` collapsed to a phantom), and the accumulator was only populated AFTER each iteration so index `i` wasn't present during iter `i`. Two subtle traps: (a) `if i not in [0]:` needs `_resolve_compare` to handle `In`/`NotIn` or i=0 makes a spurious `end[-1]>>start[0]` edge; (b) need a side-effect-free PRE-pass (`_prepopulate_loop_accumulators`) to fully populate the list before the body is visited.
**Impact:** Verify a DAG by asserting phantom edges == [] and self-loops == [] against its task set. Any list-index wiring after an append-loop is a candidate for this bug.

---

## [2026-08-04] Gotcha: resolved detail values can be Variable-store-sourced OR leaked source
**Context:** A correctness verifier flagged 1268 main_class "mismatches" that turned out NOT to be fabrications.
**Finding:** DAGs read `main_class_name` / jar / `python_file` from the Airflow **Variable store** (`variables/*.json`) at parse time, so a resolved value that is NOT in the `.py` source is often legitimately in a Variable JSON. When validating extractor output, the haystack MUST be DAG source + the whole Variable store. Separately, unresolved sub-expressions leak back as their SOURCE text (e.g. `dag_variables[step]['run_file']`); `_clean_detail` drops any path/name value containing `[](){}'"`. Real remaining "unverifiable" values are f-string compositions (prefix + resolved var), e.g. `f"com.footlocker.BIExtracts.apps.{main_class}"` — correct, just not verbatim.
**Impact:** 2 Databricks tasks (`ingestion_car_data_monthly`, `process_product_markdown_eu_weekly`) are genuinely UNRESOLVED (runtime Variable-driven config) and are honestly flagged `backend=UNRESOLVED` in the export rather than emitting garbage.

---

## [2026-08-04] main_class resolved to the literal word "main_class" (fixpoint caching-order leak)
**Context:** `databricks_tasks.xlsx` showed `main_class` = the literal string `"main_class"` for all the `bim-Snowflake-Transfer` ingestion `*TableRefresh*_adls_snowflake` tasks (and their params showed `applicationPath_main`/`adlPrefix_main`). The real classes live in the Variable store (e.g. `snowflake_calendar` → `main_class_gen1`/`main_class_gen2`); the DAG does `main_class = main_class_gen1/gen2` inside an `if/elif` with **no `else`**.
**Finding:** Root cause was resolution ORDER + caching in `_collect_assignments`. Each fixpoint pass resolves SIMPLE assignments before CONDITIONAL ones. The payload dict (a simple assign, e.g. `calendarTableRefresh_us_json = {... "main_class_name": main_class ...}`) was resolved while `main_class` (a conditional assign) was still unbound, so the dict value fell back to `unparse(Name)` = `"main_class"` and was **cached** in `_var_obj`. Cached containers are never recomputed, so the later-resolved `main_class` never propagated. `"main_class"` slipped past `_is_class_name` because it is a valid identifier.
**Fix:** Added `self._strict_resolve`. In `_resolve_value` List/Tuple/Dict branches, when strict and any element is `_UNRESOLVED`, return `_UNRESOLVED` (no `unparse` fallback) so a container is not cached until its forward references resolve. The fixpoint now runs strict (6 passes) then a final LENIENT pass binds genuinely-unresolvable names (preserving the best-effort `unparse` fallback). Also applied `_clean_detail` to the `jar` field, removing a leaked `'{}'.format(json_dict.get('jarpath'))` in `ingest_epsilon_xref_table_daily`. Result: 2264 main_class values, all dotted FQCNs, 0 path/name leaks; task/edge/JAR counts unchanged (7532/8491/2264).
**Impact:** Any config assembled into a dict/list that references a value set later (conditional block, forward ref) now resolves correctly instead of freezing the source identifier. When triaging a "value == its own variable name" symptom, suspect the strict-resolve caching path. them.
**Fix/Workaround:** 13 extractor enhancements in `tools/dag_extractor.py` (see implementations.md 2026-08-04). Final: 90→7 hard drops (all false positives), 18→0 collapsed templates, 0 DAGs lost tasks, 0 empty DAGs, 0 bogus/leaked task_ids.
**Known remaining limitation:** factory-internal audit false positives (7); user-function `json=` action detail still unresolved (main_class/jar null, task+lineage captured) — unchanged from Bluecore fix.
## [2026-08-04] DAG Extractor — dynamic tasks captured as NODES but their EDGES were dropped
**Context:** After node-coverage was fixed (7532 tasks), the visualizer showed dynamic tasks (e.g. `dbx_dom_global_daily` `dom_*_run`, `store_execution_*`) as FLOATING nodes with no dependencies. Task COUNT looked right but the GRAPH was broken — the more dangerous failure mode. A node-count audit misses this entirely; you must audit EDGES.
**Error/Gotcha — four distinct edge-loss patterns:**
  E1. **Accumulator wired in a separate loop:** `tasks.append(t)` inside a dynamic loop, then `for t in tasks: start >> t` / `zip(tasks, exec_tasks)` afterwards. `_task_lists` was only built in the module pre-pass from `.append()` where the arg's task_id was ALREADY known — but loop-local operators have TEMPLATE task_ids at pre-pass time, so the list captured `dom_{group_task_id}_run` (a template) or nothing. Result: wiring loops produced ZERO real edges. Fixed by `_track_loop_appends` (records concrete per-iteration task_ids into `_task_lists` during visit_For Pattern 3). DAG: `dbx_dom_global_daily`.
  E2. **List-literal of operators:** `ALL_TASKS = [op1, op2, ...]`; `x >> ALL_TASKS >> y`. `_operand_to_ids` only expanded names in `_task_lists`; a list-literal name fell through to `_var_to_task.get(name, name)` = the raw string → PHANTOM node `ALL_TASKS`, all 20 members orphaned. Fixed by registering list-literal-of-operators assignments into `_task_lists` (pre-pass). DAGs: `export_databricks_fl_datashare` (20 orphans), `export_databricks_zebra_datashare`.
  E3. **List-comprehension of factory tasks:** `bronze = [factory(task_id=e['id']) for e in cfg]`; `bronze >> next`. Comprehension visitor recorded the task NODES but never registered `bronze` in `_task_lists` → phantom `bronze` node, members orphaned. Fixed by `visit_Assign` + `_comprehension_task_ids`. DAGs: `dbt_process_allocation_zebra_daily`, `process_ImpactMdo_daily`, `ingestion_plan_dbt_daily`.
  E4. **Loop var wired AFTER the loop:** `for x in list: task = Op(...)`; then `... >> task >> ...` outside the loop. Pattern 3 RESTORED `_var_to_task[task]` after the loop → phantom `task` node. Python scoping keeps the LAST iteration's value, so the fix is to NOT restore loop-body operator-var mappings (they legitimately persist). DAGs: `ingestion_store_live_daily`, `ingestion_online_ca_customers_daily`, `ingestion_inmoment_*`.
**Gotcha — template guard:** never add a task_id containing `{` to `_task_lists` (prevents phantom template edges). Applied in all three `_task_lists` writers.
**Fix/Workaround:** 5 edge-integrity enhancements (see implementations.md 2026-08-04 edge section). Result: intra-DAG edges 8391→8463, phantom edges 24→0, dynamic orphans →0, brace/self-loop edges 0. Task count unchanged (7532), 0 files with errors.
**KEY LESSON:** validate the GRAPH, not just task counts. Use `python tools/audit_lineage.py` (permanent) — it flags phantom edges, dynamic orphans, brace edges, self-loops, empty DAGs, bogus task_ids and exits non-zero on failure. A correct task count can hide a completely disconnected graph.
**Remaining static orphans (68) are REAL DAG-source bugs, NOT extractor misses:** (a) defined-but-never-wired tasks (`wait_operator`, `powerbirefresh_lst`, `wait_operator_for_ingestion`); (b) a `store_ExecutionTime\n(chain)` idiom in ~20 `export_*`/`ingestion_*` DAGs where the newline before `(` makes Python parse it as the CALL `store_ExecutionTime(chain)` — so the task is never in the `>>` chain. Flag these to DAG owners.
**Affects:** `tools/dag_extractor.py` (`_track_loop_appends`, `visit_Assign`, `_comprehension_task_ids`, `_operand_to_ids` list handling, Pattern 3 no-restore), `tools/audit_lineage.py` (new).

<!-- AI assistants: append new error/gotcha entries above this line -->
