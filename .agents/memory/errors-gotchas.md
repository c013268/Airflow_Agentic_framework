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

<!-- AI assistants: append new error/gotcha entries above this line -->
