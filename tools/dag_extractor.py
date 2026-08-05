"""
DAG Lineage Extractor (v3 — skeleton + action + variable lineage)
=================================================================
Statically parses every Airflow DAG file in this repository (via Python AST,
no Airflow runtime required) and builds a complete, re-drawable lineage graph
designed to support the Databricks -> Snowflake migration.

For every DAG it captures:

  1. SKELETON           -> every task, its operator, and the full intra-DAG
                           task-to-task lineage (>>, <<, set_downstream/upstream,
                           chain(), list fan-out/in). Enough to re-draw the graph.

  2. TASK ACTION        -> what each task actually does:
                             - Databricks JAR jobs  -> main_class + jar + parameters
                             - Databricks notebook   -> notebook_path
                             - Databricks python      -> python_file
                             - dbt Cloud jobs         -> job_id
                           (the JAR / main class is the backend logic that must be
                            recreated in Snowflake.)

  3. CROSS-DAG LINEAGE  -> dependencies ACROSS DAGs, resolved through the Airflow
                           Variable JSON store in ./variables/:
                             - ExternalTaskSensor      (upstream, dag_id from JSON)
                             - TriggerDagRunOperator    (downstream)
                             - ExecutionTime / CompletionTime "store-time" Variables:
                               a DAG that Variable.set("X_ExecutionTime", ...) is the
                               PRODUCER; a DAG that Variable.get("X_ExecutionTime")
                               is a CONSUMER -> producer -> consumer edge.

  4. DOWNSTREAM          -> derived from the global inter-DAG edge list (so both
                           upstream and downstream are available per DAG).

Dynamic dag_ids that cannot be resolved are recorded with their raw source
expression under `unresolved_references` rather than dropped.

Output: a single structured JSON document (default: dag_lineage.json).

Usage:
    python tools/dag_extractor.py
    python tools/dag_extractor.py --dag-dir dags --var-dir variables --output dag_lineage.json
    python tools/dag_extractor.py --quiet
"""

from __future__ import annotations

import argparse
import ast
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

SCHEMA_VERSION = "3.0"

# Operators / sensors that create cross-DAG dependencies
EXTERNAL_SENSOR_NAMES = {"ExternalTaskSensor", "ExternalTaskMarker"}
TRIGGER_OPERATOR_NAMES = {"TriggerDagRunOperator"}
DAG_FACTORY_NAMES = {"DAG", "models.DAG", "airflow.DAG"}

# Sentinel for "could not statically resolve this expression"
_UNRESOLVED = object()


# --------------------------------------------------------------------------- #
# Source / literal helpers
# --------------------------------------------------------------------------- #

def unparse(node: ast.AST | None) -> str | None:
    """Return the source representation of an AST node (best effort)."""
    if node is None:
        return None
    try:
        return ast.unparse(node)
    except Exception:
        return None


def literal_str(node: ast.expr | None) -> str | None:
    """Return the value if node is a string literal, else None."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def _clean(value: Any) -> Any:
    """Make a resolved value JSON-safe (sentinel -> None)."""
    if value is _UNRESOLVED:
        return None
    return value


def _is_class_name(value: Any) -> bool:
    """True for a real JVM main-class string (no leaked source templates)."""
    return isinstance(value, str) and bool(value) and all(
        c.isalnum() or c in "._$" for c in value
    )


def _clean_detail(value: Any) -> Any:
    """Strip a resolved path/name field; drop it if it still holds source text.

    Unresolved sub-expressions leak back as their source (e.g.
    `dag_variables[step]['run_file']`); brackets/parens/braces/quotes never
    appear in a real file path, package, entry point or notebook path.
    """
    if not isinstance(value, str):
        return value
    v = value.strip()
    if not v or any(c in v for c in "[](){}'\""):
        return None
    return v


def _extract_jar(libraries: Any) -> Any:
    """Pull jar / whl / egg paths out of a resolved `libraries` list."""
    jars: list[Any] = []
    if isinstance(libraries, list):
        for item in libraries:
            if isinstance(item, dict):
                for key in ("jar", "whl", "egg"):
                    if key in item:
                        jars.append(item[key])
    if not jars:
        return None
    return jars[0] if len(jars) == 1 else jars


# --------------------------------------------------------------------------- #
# Airflow Variable JSON store
# --------------------------------------------------------------------------- #

def load_variable_store(var_dir: str) -> dict[str, Any]:
    """
    Load every ./variables/*.json file into a lookup keyed by Variable name.

    Each file is shaped like {"<variable_name>": <value>}; we register the inner
    value under both the wrapping key and the file stem so that
    Variable.get("<variable_name>") resolves to the actual value.
    """
    store: dict[str, Any] = {}
    var_path = Path(var_dir)
    if not var_path.exists():
        return store
    for fp in sorted(var_path.glob("*.json")):
        try:
            data = json.loads(fp.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError, UnicodeDecodeError):
            continue
        stem = fp.stem
        if isinstance(data, dict) and len(data) == 1:
            (key, value), = data.items()
            store[key] = value
            store.setdefault(stem, value)
        else:
            store[stem] = data
    return store


# --------------------------------------------------------------------------- #
# Per-file extractor
# --------------------------------------------------------------------------- #

class FileLineageExtractor(ast.NodeVisitor):
    """Extracts DAGs, tasks, actions and lineage from one Python source file."""

    def __init__(self, filepath: str, var_json: dict[str, Any]):
        self.filepath = filepath
        self.filename = os.path.basename(filepath)
        self.var_json = var_json

        # DAG-level metadata: list of {dag_id, schedule_interval, tags}
        self.dags: list[dict[str, Any]] = []

        # Tasks: {task_id: {"operator": str, "action": dict|None, "dynamic": bool}}
        self.tasks: dict[str, dict[str, Any]] = {}

        # Intra-DAG edges as ordered unique pairs
        self.intra_edges: set[tuple[str, str]] = set()

        # Cross-DAG references discovered on tasks (external sensor / trigger)
        self.cross_refs: list[dict[str, Any]] = []

        # ExecutionTime/CompletionTime store-time variables
        self.produced_vars: list[str] = []
        self.consumed_vars: list[str] = []

        # name -> task_id (variable assigned to an operator instance)
        self._var_to_task: dict[str, str] = {}
        # name -> resolved python object (module-level assignments)
        self._var_obj: dict[str, Any] = {}
        # list_name -> [task_id, ...] (lists that accumulate task instances via .append())
        self._task_lists: dict[str, list[str]] = {}
        # Custom sensor classes defined in this file that create cross-DAG deps.
        # class_name -> {"dag_id_param": str, "task_id_param": str|None,
        #                "default_dag_id": str|None, "default_task_id": str|None}
        self._custom_sensors: dict[str, dict[str, Any]] = {}
        # function_name -> task_id (for python_callable -> task resolution)
        self._callable_to_task: dict[str, str] = {}
        # var_name -> task_id that produces/consumes it (store-time variables)
        self._produced_var_tasks: dict[str, str | None] = {}
        self._consumed_var_tasks: dict[str, str | None] = {}
        # factory func_name -> (operator_short, task_id_arg_index, task_id_param_name)
        self._factories: dict[str, tuple[str, int, str]] = {}
        # module-level functions that return a dict literal (e.g. Databricks
        # `json=` payload builders): func_name -> ast.FunctionDef
        self._json_builders: dict[str, ast.FunctionDef] = {}
        # When True, `_resolve_value` refuses to cache a list/dict that still
        # contains an unresolved element (no unparse() fallback) — used during
        # the assignment fixpoint so forward references (e.g. a value assigned
        # later in a conditional block) are not frozen as leaked source text.
        self._strict_resolve = False

    # -- public ------------------------------------------------------------- #

    def extract(self) -> dict[str, Any]:
        try:
            source = Path(self.filepath).read_text(encoding="utf-8")
            tree = ast.parse(source, filename=self.filepath)
        except (SyntaxError, UnicodeDecodeError, OSError) as exc:
            return {"file": self.filename, "error": f"{type(exc).__name__}: {exc}"}

        # Pass 0: detect custom sensor classes with cross-DAG dependencies
        self._collect_custom_sensors(tree)
        # Pass 0b: detect operator-factory functions (task_id passed as arg)
        self._collect_factories(tree)
        # Pass 0c: detect functions that build/return a dict (json payload builders)
        self._collect_json_builders(tree)
        # Pass 1: resolve module-level variables + var->task map
        self._collect_assignments(tree)
        # Pass 2: store-time Variable producers / consumers
        self._collect_store_time_variables(tree)
        # Pass 3: DAGs, tasks, actions, cross-refs, intra-DAG edges
        self.visit(tree)

        return {
            "file": self.filename,
            "dags": self.dags,
            "tasks": self.tasks,
            "intra_edges": sorted(self.intra_edges),
            "cross_refs": self.cross_refs,
            "produced_vars": sorted(set(self.produced_vars)),
            "consumed_vars": sorted(set(self.consumed_vars)),
            "produced_var_tasks": self._produced_var_tasks,
            "consumed_var_tasks": self._consumed_var_tasks,
        }

    # -- pass 0: custom sensor class detection ------------------------------- #

    def _collect_custom_sensors(self, tree: ast.Module) -> None:
        """Detect class definitions that extend a Sensor base and have dag_id-like __init__ params.

        Pattern detected:
            class FooSensor(BaseSensorOperator):
                def __init__(self, pm_dag_id="some_dag", pm_task_id="some_task", **kwargs):
                    ...
                    self.pm_dag_id = pm_dag_id

        This records FooSensor so that instantiations like FooSensor(task_id=...)
        produce a cross-DAG upstream reference.
        """
        SENSOR_BASES = {"BaseSensorOperator", "BaseSensor"}

        for node in ast.iter_child_nodes(tree):
            if not isinstance(node, ast.ClassDef):
                continue
            # Check if the class extends a sensor base (or has "Sensor" in name)
            is_sensor = any(
                (isinstance(b, ast.Name) and b.id in SENSOR_BASES)
                or (isinstance(b, ast.Attribute) and b.attr in SENSOR_BASES)
                for b in node.bases
            ) or "Sensor" in node.name

            if not is_sensor:
                continue

            # Look for __init__ and find *dag_id* parameters with defaults
            for item in node.body:
                if not (isinstance(item, ast.FunctionDef) and item.name == "__init__"):
                    continue
                args = item.args
                # Pair up params with defaults (defaults align to the right of args)
                all_args = args.posonlyargs + args.args
                n_defaults = len(args.defaults)
                defaults_padded = [None] * (len(all_args) - n_defaults) + list(args.defaults)

                dag_id_param = None
                default_dag_id = None
                task_id_param = None
                default_task_id = None

                for arg, default in zip(all_args, defaults_padded):
                    name = arg.arg
                    if name == "self":
                        continue
                    if "dag_id" in name and name != "task_id":
                        dag_id_param = name
                        if default is not None:
                            default_dag_id = literal_str(default)
                    elif "task_id" in name and name != "task_id":
                        # e.g. pm_task_id, external_task_id — NOT the Airflow task_id
                        task_id_param = name
                        if default is not None:
                            default_task_id = literal_str(default)

                if dag_id_param:
                    self._custom_sensors[node.name] = {
                        "dag_id_param": dag_id_param,
                        "task_id_param": task_id_param,
                        "default_dag_id": default_dag_id,
                        "default_task_id": default_task_id,
                    }
                break  # only need __init__

    # -- pass 1: assignments ------------------------------------------------ #

    def _collect_assignments(self, tree: ast.Module) -> None:
        # Also collect conditional assignments from if/elif/else blocks
        conditional_assigns = self._collect_conditional_assigns(tree)
        conditional_var_names = set(conditional_assigns.keys())

        # Collect simple assignments, but exclude those that are inside
        # if/elif/else blocks handled by conditional_assigns
        conditional_if_nodes = self._get_conditional_if_nodes(tree, conditional_var_names)
        assigns = []
        for n in ast.walk(tree):
            if isinstance(n, ast.Assign) and len(n.targets) == 1 and isinstance(n.targets[0], ast.Name):
                name = n.targets[0].id
                # Skip assignments that are inside conditional if blocks we handle
                if name in conditional_var_names and self._node_inside_if_blocks(n, tree, conditional_if_nodes):
                    continue
                assigns.append(n)

        # A few fixpoint passes to handle forward references between variables.
        # Strict mode: a container (list/dict) that still references an unresolved
        # name is NOT cached, so it is re-resolved on a later pass once that name
        # (often a value set in a conditional block) becomes available — instead
        # of being frozen with the leaked source identifier.
        self._strict_resolve = True
        for _ in range(6):
            changed = False
            for node in assigns:
                name = node.targets[0].id
                if name not in self._var_obj:
                    value = self._resolve_value(node.value)
                    if value is not _UNRESOLVED:
                        self._var_obj[name] = value
                        changed = True
                if name not in self._var_to_task and isinstance(node.value, ast.Call):
                    tid, _dyn = self._call_task_id(node.value)
                    if tid:
                        self._var_to_task[name] = tid
                        # Track python_callable -> task_id for PythonOperator-like tasks
                        callable_kw = self._kwarg(node.value, "python_callable")
                        if callable_kw is not None and isinstance(callable_kw, ast.Name):
                            self._callable_to_task[callable_kw.id] = tid
            # Try to resolve conditional assignments
            for name, branches in conditional_assigns.items():
                if name not in self._var_obj:
                    resolved = self._resolve_conditional_branches(branches)
                    if resolved is not _UNRESOLVED:
                        self._var_obj[name] = resolved
                        changed = True
                # Also resolve _var_to_task from conditional operator assignments
                if name not in self._var_to_task:
                    call_node = self._resolve_conditional_call(branches)
                    if call_node is not None:
                        tid, _dyn = self._call_task_id(call_node)
                        if tid:
                            self._var_to_task[name] = tid
                            changed = True
                            callable_kw = self._kwarg(call_node, "python_callable")
                            if callable_kw is not None and isinstance(callable_kw, ast.Name):
                                self._callable_to_task[callable_kw.id] = tid
            if not changed:
                break

        # Final lenient pass: bind any names still unresolved after the strict
        # fixpoint, accepting the best-effort unparse() fallback for genuinely
        # unresolvable sub-expressions (e.g. runtime-only values).
        self._strict_resolve = False
        for node in assigns:
            name = node.targets[0].id
            if name not in self._var_obj:
                value = self._resolve_value(node.value)
                if value is not _UNRESOLVED:
                    self._var_obj[name] = value
        for name, branches in conditional_assigns.items():
            if name not in self._var_obj:
                resolved = self._resolve_conditional_branches(branches)
                if resolved is not _UNRESOLVED:
                    self._var_obj[name] = resolved

        # Track lists that accumulate task instances via .append() calls.
        # Pattern: some_list.append(var) where var is in _var_to_task
        for node in ast.walk(tree):
            if (isinstance(node, ast.Expr)
                    and isinstance(node.value, ast.Call)
                    and isinstance(node.value.func, ast.Attribute)
                    and node.value.func.attr == "append"
                    and isinstance(node.value.func.value, ast.Name)
                    and node.value.args):
                list_name = node.value.func.value.id
                arg = node.value.args[0]
                if isinstance(arg, ast.Name) and arg.id in self._var_to_task:
                    tid = self._var_to_task[arg.id]
                    # Skip unresolved template task_ids (e.g. loop-local operators
                    # whose real, concrete ids are recorded per-iteration by
                    # _track_loop_appends during visit_For Pattern 3).
                    if "{" not in tid:
                        self._task_lists.setdefault(list_name, []).append(tid)

        # Track lists ASSIGNED from a literal of task instances:
        #   ALL_TASKS = [op1, op2, ...]   (or a tuple)
        # so `x >> ALL_TASKS` / `ALL_TASKS >> y` fan out to every member.
        for node in ast.walk(tree):
            if (isinstance(node, ast.Assign)
                    and len(node.targets) == 1
                    and isinstance(node.targets[0], ast.Name)
                    and isinstance(node.value, (ast.List, ast.Tuple))
                    and node.value.elts):
                members: list[str] = []
                for elt in node.value.elts:
                    if isinstance(elt, ast.Name) and elt.id in self._var_to_task:
                        tid = self._var_to_task[elt.id]
                        if "{" not in tid:
                            members.append(tid)
                # Only treat as a task list when EVERY element is a task instance.
                if members and len(members) == len(node.value.elts):
                    lst = self._task_lists.setdefault(node.targets[0].id, [])
                    for tid in members:
                        if tid not in lst:
                            lst.append(tid)

    def _get_conditional_if_nodes(self, tree: ast.Module, conditional_var_names: set[str]) -> set[int]:
        """Get the ids of If nodes at module level that assign conditional variables."""
        if_node_ids: set[int] = set()
        for node in ast.iter_child_nodes(tree):
            if isinstance(node, ast.If):
                # Check if this if block assigns any conditional variable
                for child in ast.walk(node):
                    if (isinstance(child, ast.Assign)
                            and len(child.targets) == 1
                            and isinstance(child.targets[0], ast.Name)
                            and child.targets[0].id in conditional_var_names):
                        if_node_ids.add(id(node))
                        break
        return if_node_ids

    def _node_inside_if_blocks(self, node: ast.AST, tree: ast.Module, if_node_ids: set[int]) -> bool:
        """Check if an assignment node is nested inside one of the conditional if blocks."""
        for top_stmt in ast.iter_child_nodes(tree):
            if isinstance(top_stmt, ast.If) and id(top_stmt) in if_node_ids:
                for child in ast.walk(top_stmt):
                    if child is node:
                        return True
        return False

    def _collect_conditional_assigns(self, tree: ast.Module) -> dict[str, list[tuple[ast.expr | None, ast.expr]]]:
        """
        Find if/elif/else blocks at module level that assign a single variable
        in each branch. Returns {var_name: [(condition_expr, value_expr), ...]}.
        condition_expr is None for the else branch.
        """
        result: dict[str, list[tuple[ast.expr | None, ast.expr]]] = {}
        for node in ast.iter_child_nodes(tree):
            if not isinstance(node, ast.If):
                continue
            branches = self._extract_if_branches(node)
            if not branches:
                continue
            # Check if all branches assign the same single variable
            names_per_branch: list[set[str]] = []
            for _cond, body in branches:
                names: set[str] = set()
                for stmt in body:
                    if (isinstance(stmt, ast.Assign)
                            and len(stmt.targets) == 1
                            and isinstance(stmt.targets[0], ast.Name)):
                        names.add(stmt.targets[0].id)
                names_per_branch.append(names)
            if not names_per_branch:
                continue
            # Find variables assigned in ALL branches
            common = names_per_branch[0]
            for s in names_per_branch[1:]:
                common = common & s
            for var_name in common:
                branch_list: list[tuple[ast.expr | None, ast.expr]] = []
                for cond, body in branches:
                    for stmt in body:
                        if (isinstance(stmt, ast.Assign)
                                and len(stmt.targets) == 1
                                and isinstance(stmt.targets[0], ast.Name)
                                and stmt.targets[0].id == var_name):
                            branch_list.append((cond, stmt.value))
                            break
                if branch_list:
                    result[var_name] = branch_list
        return result

    def _extract_if_branches(self, node: ast.If) -> list[tuple[ast.expr | None, list[ast.stmt]]]:
        """Extract all (condition, body) pairs from an if/elif/else chain."""
        branches: list[tuple[ast.expr | None, list[ast.stmt]]] = []
        branches.append((node.test, node.body))
        orelse = node.orelse
        while orelse:
            if len(orelse) == 1 and isinstance(orelse[0], ast.If):
                branches.append((orelse[0].test, orelse[0].body))
                orelse = orelse[0].orelse
            else:
                branches.append((None, orelse))
                break
        return branches

    def _resolve_conditional_branches(self, branches: list[tuple[ast.expr | None, ast.expr]]) -> Any:
        """Evaluate if/elif/else conditions and return the value from the matching branch."""
        for cond, value_expr in branches:
            if cond is None:
                # else branch
                return self._resolve_value(value_expr)
            cond_val = self._resolve_value(cond)
            if cond_val is _UNRESOLVED:
                return _UNRESOLVED
            if cond_val:
                return self._resolve_value(value_expr)
        return _UNRESOLVED

    def _resolve_conditional_call(self, branches: list[tuple[ast.expr | None, ast.expr]]) -> ast.Call | None:
        """Evaluate conditions and return the Call AST node from the matching branch.

        Used for operator assignments inside if/else blocks where the value is
        an operator instantiation (e.g. DatabricksSubmitRunOperator(task_id=...)).
        """
        for cond, value_expr in branches:
            if cond is None:
                # else branch
                return value_expr if isinstance(value_expr, ast.Call) else None
            cond_val = self._resolve_value(cond)
            if cond_val is _UNRESOLVED:
                return None
            if cond_val:
                return value_expr if isinstance(value_expr, ast.Call) else None
        return None

    # -- pass 2: store-time variables --------------------------------------- #

    def _collect_store_time_variables(self, tree: ast.Module) -> None:
        produced: set[str] = set()
        exec_strings: set[str] = set()
        # f-string fragments (e.g. the trailing "_ExecutionTime" of an f-string)
        # are not real variable names — collect and exclude them.
        fstring_fragments: set[str] = set()
        # Track which function each Variable.set/get is inside
        # var_name -> function_name (or None if at module level)
        produced_in_func: dict[str, str | None] = {}
        consumed_in_func: dict[str, str | None] = {}

        for node in ast.walk(tree):
            if isinstance(node, ast.JoinedStr):
                for value in node.values:
                    if isinstance(value, ast.Constant) and isinstance(value.value, str):
                        fstring_fragments.add(value.value)

        # Walk function definitions to find Variable.set/get inside them
        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef):
                func_name = node.name
                for child in ast.walk(node):
                    if isinstance(child, ast.Call):
                        if self._call_name(child) == "Variable.set" and child.args:
                            s = self._resolve_str(child.args[0])
                            if not s and len(child.args) >= 1:
                                # Try resolving default kwarg value (e.g. var_key="X")
                                s = self._resolve_func_default_arg(tree, func_name, child.args[0])
                            if s:
                                produced.add(s)
                                produced_in_func[s] = func_name
                        if self._call_name(child) == "Variable.get" and child.args:
                            s = self._resolve_str(child.args[0])
                            if s:
                                low = s.lower()
                                if low.endswith("executiontime") or low.endswith("completiontime"):
                                    exec_strings.add(s)
                                    consumed_in_func.setdefault(s, func_name)

        # Also scan module-level Variable.set calls (not in any function)
        func_nodes: set[int] = set()
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                func_nodes.add(id(node))
        for node in ast.iter_child_nodes(tree):
            if id(node) in func_nodes:
                continue
            for child in ast.walk(node):
                if isinstance(child, ast.Call):
                    if self._call_name(child) == "Variable.set" and child.args:
                        s = self._resolve_str(child.args[0])
                        if s and s not in produced:
                            produced.add(s)
                            produced_in_func[s] = None

        # Scan for bare execution-time string constants (consumed references)
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                low = node.value.lower()
                if low.endswith("executiontime") or low.endswith("completiontime"):
                    exec_strings.add(node.value)

        def is_real_var(name: str) -> bool:
            # Drop f-string fragments and bare/suffix-only fragments.
            return (
                name not in fstring_fragments
                and not name.startswith("_")
                and len(name) > len("CompletionTime")
            )

        self.produced_vars = sorted(v for v in produced if is_real_var(v))
        self.consumed_vars = sorted(
            v for v in (exec_strings - produced) if is_real_var(v)
        )

        # Resolve function names to task_ids (requires Pass 1 to have run first)
        for var in self.produced_vars:
            func = produced_in_func.get(var)
            self._produced_var_tasks[var] = self._callable_to_task.get(func) if func else None
        for var in self.consumed_vars:
            func = consumed_in_func.get(var)
            self._consumed_var_tasks[var] = self._callable_to_task.get(func) if func else None

    def _resolve_func_default_arg(self, tree: ast.Module, func_name: str, arg_node: ast.expr) -> str | None:
        """If arg_node is a Name referencing a function parameter with a default, resolve it."""
        if not isinstance(arg_node, ast.Name):
            return None
        param_name = arg_node.id
        # Find the function and check its default values
        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef) and node.name == func_name:
                all_args = node.args.posonlyargs + node.args.args
                n_defaults = len(node.args.defaults)
                defaults_padded = [None] * (len(all_args) - n_defaults) + list(node.args.defaults)
                for arg, default in zip(all_args, defaults_padded):
                    if arg.arg == param_name and default is not None:
                        return self._resolve_str(default)
                break
        return None

    # -- pass 3: visitors --------------------------------------------------- #

    def visit_Call(self, node: ast.Call) -> None:
        name = self._call_name(node)

        if name in DAG_FACTORY_NAMES:
            self._record_dag(node)

        if name in self._factories:
            self._record_factory_task(node, name)
        else:
            task_id, dynamic = self._call_task_id(node)
            if task_id:
                short = (name or "").split(".")[-1]
                action = self._extract_action(node, short)
                if task_id not in self.tasks:
                    self.tasks[task_id] = {
                        "operator": name or "Unknown",
                        "action": action,
                        "dynamic": dynamic,
                    }
                self._record_cross_ref(node, name, task_id)

        if name == "chain":
            self._record_chain(node.args)

        if isinstance(node.func, ast.Attribute) and node.func.attr in (
            "set_downstream",
            "set_upstream",
        ):
            self._record_set_method(node)

        self.generic_visit(node)

    def _record_factory_task(self, node: ast.Call, name: str) -> None:
        """Record a task created via an operator-factory function call.

        The factory's task_id may be passed positionally or by keyword; resolve
        it and register the task under the factory's underlying operator name.
        """
        op_short, idx, param_name = self._factories[name]
        tid_node = self._kwarg(node, param_name)
        if tid_node is None and idx < len(node.args):
            tid_node = node.args[idx]
        if tid_node is None:
            return
        s = self._resolve_str(tid_node)
        dynamic = False
        if s is None:
            template = self._fstring_template(tid_node)
            if template is not None:
                s, dynamic = template, True
        if s and s not in self.tasks:
            self.tasks[s] = {
                "operator": op_short,
                "action": None,
                "dynamic": dynamic,
            }

    def _visit_comprehension(self, node: ast.expr) -> None:
        """Bind comprehension generator targets and visit the element expression.

        Lets operator-producing comprehensions
        (e.g. `[factory(task_id=e['id']) for e in cfg]`) record their tasks.
        Falls back to the default walk when the iterable can't be resolved.
        """
        generators = node.generators  # type: ignore[attr-defined]
        handled = [True]

        def rec(i: int) -> None:
            if i == len(generators):
                if isinstance(node, ast.DictComp):
                    self.visit(node.key)
                    self.visit(node.value)
                else:
                    self.visit(node.elt)  # type: ignore[attr-defined]
                return
            gen = generators[i]
            names = self._target_names(gen.target)
            iterable = self._resolve_iterable(gen.iter) if names is not None else _UNRESOLVED
            if names is None or iterable is _UNRESOLVED or not self._unpackable(names, iterable):
                handled[0] = False
                return
            tuple_target = not isinstance(gen.target, ast.Name)
            sentinel = object()
            for value in iterable:
                saved = {nm: self._var_obj.get(nm, sentinel) for nm in names}
                try:
                    if tuple_target:
                        for nm, comp in zip(names, value):
                            self._var_obj[nm] = comp
                    else:
                        self._var_obj[names[0]] = value
                    keep = True
                    for cond in gen.ifs:
                        cv = self._resolve_value(cond)
                        if cv is not _UNRESOLVED and not cv:
                            keep = False
                            break
                    if keep:
                        rec(i + 1)
                finally:
                    for nm in names:
                        if saved[nm] is sentinel:
                            self._var_obj.pop(nm, None)
                        else:
                            self._var_obj[nm] = saved[nm]

        rec(0)
        if not handled[0]:
            self.generic_visit(node)

    def visit_ListComp(self, node: ast.ListComp) -> None:
        self._visit_comprehension(node)

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        """Visit a function body, pre-binding its resolvable local assignments.

        Straight-line assignments whose RHS resolves from module-level values are
        bound before the body is walked, so loops / f-strings driven by function-
        local config (e.g. `groups = cfg.get("groups"); for g in groups: ...`)
        expand correctly. Bindings are isolated to the function via snapshot.
        """
        saved_obj = dict(self._var_obj)
        for stmt in node.body:
            if (isinstance(stmt, ast.Assign) and len(stmt.targets) == 1
                    and isinstance(stmt.targets[0], ast.Name)):
                val = self._resolve_value(stmt.value)
                if val is not _UNRESOLVED:
                    self._var_obj[stmt.targets[0].id] = val
        self.generic_visit(node)
        self._var_obj = saved_obj

    def visit_SetComp(self, node: ast.SetComp) -> None:
        self._visit_comprehension(node)

    def visit_GeneratorExp(self, node: ast.GeneratorExp) -> None:
        self._visit_comprehension(node)

    def visit_DictComp(self, node: ast.DictComp) -> None:
        self._visit_comprehension(node)

    def _collect_factories(self, tree: ast.Module) -> None:
        """Detect module-level functions that return an operator instance.

        A factory is `def f(..., task_id, ...): return SomeOperator(task_id=task_id, ...)`.
        Records func_name -> (operator_short, task_id_arg_index, task_id_param).
        """
        for node in tree.body:
            if not isinstance(node, ast.FunctionDef):
                continue
            op_call: ast.Call | None = None
            op_short = ""
            for sub in ast.walk(node):
                if isinstance(sub, ast.Return) and isinstance(sub.value, ast.Call):
                    short = (self._call_name(sub.value) or "").split(".")[-1]
                    if short.endswith("Operator") or short.endswith("Sensor"):
                        op_call = sub.value
                        op_short = short
                        break
            if op_call is None:
                continue
            tid_kw = self._kwarg(op_call, "task_id")
            if not isinstance(tid_kw, ast.Name):
                continue
            param_name = tid_kw.id
            params = list(node.args.posonlyargs) + list(node.args.args)
            idx = next((k for k, a in enumerate(params) if a.arg == param_name), None)
            if idx is None:
                continue
            self._factories[node.name] = (op_short, idx, param_name)

    def _collect_json_builders(self, tree: ast.Module) -> None:
        """Record module-level functions that return a dict literal.

        Databricks operators are often called as `json=build_payload(...)` where
        the builder returns a dict containing `spark_jar_task.main_class_name`.
        The main_class is a constant, so the return dict can be resolved
        statically to recover it (and the jar) for these tasks. Walks nested
        scopes too (some DAG bodies live inside `with DAG(...) as dag:`).
        """
        for node in ast.walk(tree):
            if not isinstance(node, ast.FunctionDef):
                continue
            for sub in ast.walk(node):
                if isinstance(sub, ast.Return) and isinstance(sub.value, ast.Dict):
                    self._json_builders[node.name] = node
                    break

    def visit_Expr(self, node: ast.Expr) -> None:
        if isinstance(node.value, ast.BinOp):
            chain = self._flatten_bitshift(node.value)
            if chain:
                self._emit_chain_edges(chain)
        self.generic_visit(node)

    def visit_For(self, node: ast.For) -> None:
        """Resolve for-loop iteration variables over task lists.

        Handles two patterns:
          for t in task_list:          -> t maps to all task IDs in that list
          for t, e in zip(l1, l2):     -> t maps to l1's tasks, e to l2's tasks
        """
        saved = {}
        mapped_vars: list[str] = []

        # Pattern 1: for t in task_list
        if isinstance(node.target, ast.Name) and isinstance(node.iter, ast.Name):
            list_name = node.iter.id
            if list_name in self._task_lists:
                var = node.target.id
                saved[var] = self._var_to_task.get(var)
                mapped_vars.append(var)
                # Map loop var to each task in the list (edges emitted per task)
                for tid in self._task_lists[list_name]:
                    self._var_to_task[var] = tid
                    for stmt in node.body:
                        self.visit(stmt)
                # Restore and skip generic_visit (already visited body per-task)
                for v in mapped_vars:
                    if saved[v] is None:
                        self._var_to_task.pop(v, None)
                    else:
                        self._var_to_task[v] = saved[v]
                return

        # Pattern 2: for t, e in zip(list1, list2)
        if (isinstance(node.target, ast.Tuple)
                and isinstance(node.iter, ast.Call)
                and isinstance(node.iter.func, ast.Name)
                and node.iter.func.id == "zip"):
            targets = node.target.elts
            zip_args = node.iter.args
            # Resolve each zip argument to a task list
            resolved_lists: list[list[str] | None] = []
            for arg in zip_args:
                if isinstance(arg, ast.Name) and arg.id in self._task_lists:
                    resolved_lists.append(self._task_lists[arg.id])
                else:
                    resolved_lists.append(None)

            # Only proceed if at least one list resolved
            if any(r is not None for r in resolved_lists):
                # Determine iteration count from the shortest resolved list
                lengths = [len(r) for r in resolved_lists if r is not None]
                n_iters = min(lengths) if lengths else 0

                for i in range(n_iters):
                    for j, tgt in enumerate(targets):
                        if isinstance(tgt, ast.Name) and j < len(resolved_lists) and resolved_lists[j]:
                            var = tgt.id
                            if var not in saved:
                                saved[var] = self._var_to_task.get(var)
                                mapped_vars.append(var)
                            self._var_to_task[var] = resolved_lists[j][i]

                    for stmt in node.body:
                        self.visit(stmt)

                # Restore
                for v in mapped_vars:
                    if saved[v] is None:
                        self._var_to_task.pop(v, None)
                    else:
                        self._var_to_task[v] = saved[v]
                return

        # Pattern 3: for <name>/(<names>) in <concrete iterable>
        # e.g. `for file_type in file_types_list:` where file_types_list resolves
        # to a list of strings, `for entry in <list-of-dicts>`, or
        # `for k, v in banners.items():`. Bind the loop var(s) to each concrete
        # value and re-visit the body so dynamically-formatted task_ids resolve.
        names = self._target_names(node.target)
        if names is not None:
            iterable = self._resolve_iterable(node.iter)
            if iterable is not _UNRESOLVED and self._unpackable(names, iterable):
                sentinel = object()
                saved_obj = {nm: self._var_obj.get(nm, sentinel) for nm in names}
                saved_tasks: dict[str, str | None] = {}
                touched_tasks: set[str] = set()
                tuple_target = not isinstance(node.target, ast.Name)
                # Pre-populate operator-accumulator lists across ALL iterations so
                # subscript wiring (`end_list[i-1] >> start_list[i]`, post-loop
                # `start_list[0]`) resolves to real task_ids during the loop.
                self._prepopulate_loop_accumulators(node, names, iterable, tuple_target)
                for value in iterable:
                    if tuple_target:
                        for nm, comp in zip(names, value):
                            self._var_obj[nm] = comp
                    else:
                        self._var_obj[names[0]] = value
                    for stmt in node.body:
                        self._bind_loop_assignment(stmt, saved_tasks, touched_tasks)
                        self.visit(stmt)
                    # Record per-iteration `<list>.append(<operator>)` so later
                    # wiring loops over the accumulator resolve to concrete edges.
                    for stmt in node.body:
                        self._track_loop_appends(stmt)
                # Restore loop var(s)
                for nm in names:
                    if saved_obj[nm] is sentinel:
                        self._var_obj.pop(nm, None)
                    else:
                        self._var_obj[nm] = saved_obj[nm]
                # Operator variables assigned in the loop body keep their LAST
                # iteration's task_id (Python scoping), so post-loop wiring such
                # as `... >> ingestion_task >> ...` resolves to the real final
                # task instead of a phantom node named after the variable.
                return

        # Default: visit normally
        self.generic_visit(node)

    @staticmethod
    def _target_names(target: ast.expr) -> list[str] | None:
        """Return the loop target variable name(s), or None if unsupported.

        Supports a single Name or a flat Tuple/List of Names (tuple unpacking).
        """
        if isinstance(target, ast.Name):
            return [target.id]
        if isinstance(target, (ast.Tuple, ast.List)):
            if target.elts and all(isinstance(e, ast.Name) for e in target.elts):
                return [e.id for e in target.elts]  # type: ignore[attr-defined]
        return None

    @staticmethod
    def _unpackable(names: list[str], iterable: list[Any]) -> bool:
        """For tuple-unpacking targets, verify every element unpacks cleanly."""
        if len(names) == 1:
            return True
        for value in iterable:
            if not (isinstance(value, (list, tuple)) and len(value) == len(names)):
                return False
        return True

    def _resolve_iterable(self, node: ast.expr) -> Any:
        """Resolve a for-loop / comprehension iterable to a concrete list.

        Accepts a list/tuple whose elements each resolve to a concrete value —
        scalars (str/int/float/bool) or containers (dict/list/tuple), the latter
        supporting `for entry in <list-of-dicts>` and `for k, v in <items>`.
        Also resolves `range(...)` calls. Returns _UNRESOLVED when the iterable
        cannot be statically determined (avoids leaking raw source expressions).
        """
        # range(start?, stop, step?)
        if (isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "range"):
            args = [self._resolve_value(a) for a in node.args]
            if any(a is _UNRESOLVED for a in args):
                return _UNRESOLVED
            if not args or not all(isinstance(a, int) for a in args):
                return _UNRESOLVED
            try:
                return list(range(*args))
            except (TypeError, ValueError):
                return _UNRESOLVED

        # enumerate(iterable[, start])
        if (isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "enumerate"
                and node.args):
            inner = self._resolve_iterable(node.args[0])
            if inner is _UNRESOLVED:
                return _UNRESOLVED
            start = 0
            if len(node.args) > 1:
                start = self._resolve_value(node.args[1])
                if not isinstance(start, int):
                    return _UNRESOLVED
            return [list(pair) for pair in enumerate(inner, start)]

        # zip(a, b, ...)
        if (isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "zip"
                and node.args):
            lists = [self._resolve_iterable(a) for a in node.args]
            if any(x is _UNRESOLVED for x in lists):
                return _UNRESOLVED
            return [list(pair) for pair in zip(*lists)]

        if isinstance(node, (ast.List, ast.Tuple)):
            out: list[Any] = []
            for elt in node.elts:
                v = self._resolve_value(elt)
                if v is _UNRESOLVED or not self._is_concrete_element(v):
                    return _UNRESOLVED
                out.append(v)
            return out if out else _UNRESOLVED
        val = self._resolve_value(node)
        if (isinstance(val, (list, tuple)) and val
                and all(self._is_concrete_element(x) for x in val)):
            return list(val)
        return _UNRESOLVED

    @staticmethod
    def _is_concrete_element(v: Any) -> bool:
        """A statically-resolved loop element: a scalar or a concrete container."""
        return isinstance(v, (str, int, float, bool, dict, list, tuple))

    def _resolve_comprehension(self, node: ast.expr) -> Any:
        """Resolve a list/set/generator/dict comprehension to a concrete value.

        Binds each generator target over its resolved iterable (honouring `if`
        filters) and evaluates the element expression. Returns _UNRESOLVED if any
        iterable, target, or element cannot be statically resolved.
        """
        is_dict = isinstance(node, ast.DictComp)
        results: list[Any] = []
        pairs: list[tuple[Any, Any]] = []
        generators = node.generators  # type: ignore[attr-defined]

        def rec(i: int) -> bool:
            if i == len(generators):
                if is_dict:
                    k = self._resolve_value(node.key)  # type: ignore[attr-defined]
                    if k is _UNRESOLVED or not isinstance(k, (str, int, float, bool)):
                        return False
                    v = self._resolve_value(node.value)  # type: ignore[attr-defined]
                    pairs.append((k, v if v is not _UNRESOLVED else unparse(node.value)))  # type: ignore[attr-defined]
                else:
                    v = self._resolve_value(node.elt)  # type: ignore[attr-defined]
                    if v is _UNRESOLVED:
                        return False
                    results.append(v)
                return True
            gen = generators[i]
            if getattr(gen, "is_async", 0):
                return False
            names = self._target_names(gen.target)
            if names is None:
                return False
            iterable = self._resolve_iterable(gen.iter)
            if iterable is _UNRESOLVED or not self._unpackable(names, iterable):
                return False
            tuple_target = not isinstance(gen.target, ast.Name)
            sentinel = object()
            for value in iterable:
                saved = {nm: self._var_obj.get(nm, sentinel) for nm in names}
                try:
                    if tuple_target:
                        for nm, comp in zip(names, value):
                            self._var_obj[nm] = comp
                    else:
                        self._var_obj[names[0]] = value
                    keep = True
                    for cond in gen.ifs:
                        cv = self._resolve_value(cond)
                        if cv is _UNRESOLVED:
                            return False
                        if not cv:
                            keep = False
                            break
                    if keep and not rec(i + 1):
                        return False
                finally:
                    for nm in names:
                        if saved[nm] is sentinel:
                            self._var_obj.pop(nm, None)
                        else:
                            self._var_obj[nm] = saved[nm]
            return True

        if not rec(0):
            return _UNRESOLVED
        if is_dict:
            return {k: v for k, v in pairs}
        return results


    def _bind_loop_assignment(
        self,
        stmt: ast.stmt,
        saved_tasks: dict[str, str | None],
        touched_tasks: set[str],
    ) -> None:
        """Bind a single loop-body assignment so later statements resolve.

        Updates `_var_obj` for value assignments and `_var_to_task` for operator
        instantiations (so `>>` edges referencing the operator var resolve to the
        concrete, per-iteration task_id). Recurses into the taken branch of `if`
        statements and into `with` bodies to bind nested assignments.
        """
        if isinstance(stmt, ast.If):
            cond = self._resolve_value(stmt.test)
            if cond is _UNRESOLVED:
                return
            for inner in (stmt.body if cond else stmt.orelse):
                self._bind_loop_assignment(inner, saved_tasks, touched_tasks)
            return
        if isinstance(stmt, ast.With):
            for inner in stmt.body:
                self._bind_loop_assignment(inner, saved_tasks, touched_tasks)
            return
        if not (isinstance(stmt, ast.Assign)
                and len(stmt.targets) == 1
                and isinstance(stmt.targets[0], ast.Name)):
            return
        name = stmt.targets[0].id
        value = self._resolve_value(stmt.value)
        if value is not _UNRESOLVED:
            self._var_obj[name] = value
        if isinstance(stmt.value, ast.Call):
            tid, _dyn = self._call_task_id(stmt.value)
            if tid:
                if name not in saved_tasks:
                    saved_tasks[name] = self._var_to_task.get(name)
                    touched_tasks.add(name)
                self._var_to_task[name] = tid
                callable_kw = self._kwarg(stmt.value, "python_callable")
                if isinstance(callable_kw, ast.Name):
                    self._callable_to_task[callable_kw.id] = tid

    def _prepopulate_loop_accumulators(
        self, node: ast.For, names: list[str], iterable: list[Any], tuple_target: bool
    ) -> None:
        """Fully populate operator-accumulator lists across ALL loop iterations.

        Some DAGs wire groups via subscript into per-iteration accumulators
        (`start_list.append(op)` then `end_list[i-1] >> start_list[i]`). A
        lightweight assignment+append scan up front — before the body is
        visited — lets those subscripts resolve to real task_ids during the loop
        (index `i` is present) instead of collapsing to phantom nodes. Runs no
        edge/task recording; the main visit pass does that.
        """
        sentinel = object()
        saved_obj = {nm: self._var_obj.get(nm, sentinel) for nm in names}
        for value in iterable:
            if tuple_target:
                for nm, comp in zip(names, value):
                    self._var_obj[nm] = comp
            else:
                self._var_obj[names[0]] = value
            local_ops: dict[str, str] = {}
            for stmt in node.body:
                if (isinstance(stmt, ast.Assign)
                        and len(stmt.targets) == 1
                        and isinstance(stmt.targets[0], ast.Name)
                        and isinstance(stmt.value, ast.Call)):
                    tid, _dyn = self._call_task_id(stmt.value)
                    if tid and "{" not in tid:
                        local_ops[stmt.targets[0].id] = tid
                elif (isinstance(stmt, ast.Expr)
                        and isinstance(stmt.value, ast.Call)
                        and isinstance(stmt.value.func, ast.Attribute)
                        and stmt.value.func.attr == "append"
                        and isinstance(stmt.value.func.value, ast.Name)
                        and stmt.value.args
                        and isinstance(stmt.value.args[0], ast.Name)):
                    var = stmt.value.args[0].id
                    if var in local_ops:
                        lst = self._task_lists.setdefault(stmt.value.func.value.id, [])
                        if local_ops[var] not in lst:
                            lst.append(local_ops[var])
        for nm in names:
            if saved_obj[nm] is sentinel:
                self._var_obj.pop(nm, None)
            else:
                self._var_obj[nm] = saved_obj[nm]

    def _track_loop_appends(self, stmt: ast.stmt) -> None:
        """Record `<list>.append(<operator_var>)` inside a dynamic loop.

        Accumulator lists filled per-iteration (`tasks.append(task)`) must resolve
        to the concrete per-iteration task_ids so later wiring loops
        (`for t in tasks: start >> t`, `zip(tasks, exec_tasks)`) emit real edges.
        Recurses into the taken branch of `if`/`with` (e.g. `if not only_all:`).
        Called after the iteration body is visited, so `_var_to_task` is current.
        """
        if isinstance(stmt, ast.If):
            cond = self._resolve_value(stmt.test)
            if cond is _UNRESOLVED:
                return
            for inner in (stmt.body if cond else stmt.orelse):
                self._track_loop_appends(inner)
            return
        if isinstance(stmt, ast.With):
            for inner in stmt.body:
                self._track_loop_appends(inner)
            return
        if (isinstance(stmt, ast.Expr)
                and isinstance(stmt.value, ast.Call)
                and isinstance(stmt.value.func, ast.Attribute)
                and stmt.value.func.attr == "append"
                and isinstance(stmt.value.func.value, ast.Name)
                and stmt.value.args):
            arg = stmt.value.args[0]
            if isinstance(arg, ast.Name) and arg.id in self._var_to_task:
                tid = self._var_to_task[arg.id]
                if "{" not in tid:
                    lst = self._task_lists.setdefault(stmt.value.func.value.id, [])
                    if tid not in lst:
                        lst.append(tid)

    def visit_Assign(self, node: ast.Assign) -> None:
        """Register task-list comprehensions so wiring over them resolves.

        `X = [factory(task_id=e["id"]) for e in cfg]` builds a list of task
        instances; record X -> [task_id, ...] in `_task_lists` so `X >> y` and
        `for t in X:` fan out to real edges instead of a phantom `X` node.
        """
        if (len(node.targets) == 1
                and isinstance(node.targets[0], ast.Name)
                and isinstance(node.value, (ast.ListComp, ast.GeneratorExp, ast.SetComp))):
            tids = self._comprehension_task_ids(node.value)
            if tids:
                lst = self._task_lists.setdefault(node.targets[0].id, [])
                for tid in tids:
                    if tid not in lst:
                        lst.append(tid)
        self.generic_visit(node)

    def _elt_call_task_id(self, call: ast.Call) -> str | None:
        """Resolve the concrete task_id of an operator/factory Call element."""
        name = self._call_name(call)
        if name in self._factories:
            _op_short, idx, param_name = self._factories[name]
            tnode = self._kwarg(call, param_name)
            if tnode is None and idx < len(call.args):
                tnode = call.args[idx]
            return self._resolve_str(tnode) if tnode is not None else None
        tid, _dyn = self._call_task_id(call)
        return tid

    def _comprehension_task_ids(self, node: ast.expr) -> list[str]:
        """Compute the concrete task_ids produced by a task-list comprehension."""
        elt = getattr(node, "elt", None)
        if not isinstance(elt, ast.Call):
            return []
        out: list[str] = []
        generators = node.generators  # type: ignore[attr-defined]

        def rec(i: int) -> None:
            if i == len(generators):
                tid = self._elt_call_task_id(elt)
                if tid and "{" not in tid:
                    out.append(tid)
                return
            gen = generators[i]
            names = self._target_names(gen.target)
            iterable = self._resolve_iterable(gen.iter) if names is not None else _UNRESOLVED
            if names is None or iterable is _UNRESOLVED or not self._unpackable(names, iterable):
                return
            tuple_target = not isinstance(gen.target, ast.Name)
            sentinel = object()
            for value in iterable:
                saved = {nm: self._var_obj.get(nm, sentinel) for nm in names}
                try:
                    if tuple_target:
                        for nm, comp in zip(names, value):
                            self._var_obj[nm] = comp
                    else:
                        self._var_obj[names[0]] = value
                    keep = True
                    for cond in gen.ifs:
                        cv = self._resolve_value(cond)
                        if cv is not _UNRESOLVED and not cv:
                            keep = False
                            break
                    if keep:
                        rec(i + 1)
                finally:
                    for nm in names:
                        if saved[nm] is sentinel:
                            self._var_obj.pop(nm, None)
                        else:
                            self._var_obj[nm] = saved[nm]

        rec(0)
        return out

    def visit_If(self, node: ast.If) -> None:
        """Evaluate if/elif/else conditions and only visit the resolved branch."""
        cond_val = self._resolve_value(node.test)
        if cond_val is _UNRESOLVED:
            # Cannot resolve — visit all branches (original behaviour)
            for child in ast.iter_child_nodes(node):
                self.visit(child)
            return
        if cond_val:
            # Condition is true — visit only the if body
            for stmt in node.body:
                self.visit(stmt)
        else:
            # Condition is false — check elif/else
            if node.orelse:
                for stmt in node.orelse:
                    self.visit(stmt)

    # -- DAG metadata ------------------------------------------------------- #

    def _record_dag(self, node: ast.Call) -> None:
        dag_id = None
        schedule = None
        tags = None

        for kw in node.keywords:
            if kw.arg == "dag_id":
                dag_id = self._resolve_str(kw.value)
            elif kw.arg in ("schedule_interval", "schedule"):
                schedule = self._resolve_str(kw.value) or unparse(kw.value)
            elif kw.arg == "tags" and isinstance(kw.value, ast.List):
                tags = [literal_str(e) for e in kw.value.elts if literal_str(e)]

        if dag_id is None and node.args:
            dag_id = self._resolve_str(node.args[0])

        if dag_id:
            self.dags.append(
                {"dag_id": dag_id, "schedule_interval": schedule, "tags": tags or []}
            )

    # -- task action -------------------------------------------------------- #

    def _extract_action(self, node: ast.Call, op_short: str) -> dict[str, Any] | None:
        """What does this task do? Focus on Databricks JAR/notebook and dbt jobs."""
        if "Databricks" in op_short:
            return self._databricks_action(node)
        if op_short == "DbtCloudRunJobOperator":
            job_id = self._resolve_value(self._kwarg(node, "job_id"))
            return {"type": "dbt_cloud_job", "job_id": _clean(job_id)}
        return None

    def _databricks_action(self, node: ast.Call) -> dict[str, Any]:
        spec: dict[str, Any] = {"type": "databricks"}

        def absorb_spec(payload: Any) -> None:
            if not isinstance(payload, dict):
                return
            sjt = payload.get("spark_jar_task")
            if isinstance(sjt, dict):
                mc = sjt.get("main_class_name")
                if _is_class_name(mc):
                    spec.setdefault("main_class", mc)
                if sjt.get("parameters") is not None:
                    spec.setdefault("parameters", sjt.get("parameters"))
            nb = payload.get("notebook_task")
            if isinstance(nb, dict):
                path = _clean_detail(nb.get("notebook_path"))
                if path is not None:
                    spec.setdefault("notebook_path", path)
            spt = payload.get("spark_python_task")
            if isinstance(spt, dict):
                pf = _clean_detail(spt.get("python_file"))
                if pf is not None:
                    spec.setdefault("python_file", pf)
            pw = payload.get("python_wheel_task")
            if isinstance(pw, dict):
                pkg = _clean_detail(pw.get("package_name"))
                ep = _clean_detail(pw.get("entry_point"))
                if pkg is not None:
                    spec.setdefault("package_name", pkg)
                if ep is not None:
                    spec.setdefault("entry_point", ep)
                if pw.get("parameters") is not None:
                    spec.setdefault("parameters", pw.get("parameters"))
            jar = _clean_detail(_extract_jar(payload.get("libraries")))
            if jar is not None:
                spec.setdefault("jar", jar)

        # Form A: json={...nested...} or json=build_payload(...)
        json_kw = self._kwarg(node, "json")
        if json_kw is not None:
            payload = self._resolve_value(json_kw)
            if not isinstance(payload, dict) and isinstance(json_kw, ast.Call):
                payload = self._resolve_json_builder_call(json_kw)
            absorb_spec(payload)

        # Form B: direct kwargs spark_jar_task=..., libraries=..., etc.
        for key in ("spark_jar_task", "notebook_task", "spark_python_task",
                    "python_wheel_task"):
            kw = self._kwarg(node, key)
            if kw is not None:
                absorb_spec({key: self._resolve_value(kw)})
        libs = self._kwarg(node, "libraries")
        if libs is not None:
            jar = _clean_detail(_extract_jar(self._resolve_value(libs)))
            if jar is not None:
                spec.setdefault("jar", jar)

        spec.setdefault("main_class", None)
        spec.setdefault("jar", None)
        # sanitize unresolved sentinels that may have leaked into nested values
        return {k: _clean(v) for k, v in spec.items()}

    def _resolve_json_builder_call(self, call: ast.Call) -> Any:
        """Resolve `builder(...)` where builder returns a dict literal.

        Binds resolvable call args to the builder's params, then statically
        resolves the returned dict so constant fields (e.g. `main_class_name`)
        and module-level Variables (e.g. jar paths) are recovered. Params that
        don't resolve stay unresolved and are sanitized away by the caller.
        """
        name = (self._call_name(call) or "").split(".")[-1]
        fn = self._json_builders.get(name)
        if fn is None:
            return _UNRESOLVED
        ret = next((s.value for s in ast.walk(fn)
                    if isinstance(s, ast.Return) and isinstance(s.value, ast.Dict)), None)
        if ret is None:
            return _UNRESOLVED
        params = list(fn.args.posonlyargs) + list(fn.args.args)
        bound: dict[str, Any] = {}
        for i, arg in enumerate(call.args):
            if i < len(params) and params[i].arg:
                bound[params[i].arg] = self._resolve_value(arg)
        for kw in call.keywords:
            if kw.arg:
                bound[kw.arg] = self._resolve_value(kw.value)
        sentinel = object()
        saved = {p: self._var_obj.get(p, sentinel) for p in bound}
        for p, v in bound.items():
            if v is _UNRESOLVED:
                self._var_obj.pop(p, None)
            else:
                self._var_obj[p] = v
        try:
            return self._resolve_value(ret)
        finally:
            for p, prev in saved.items():
                if prev is sentinel:
                    self._var_obj.pop(p, None)
                else:
                    self._var_obj[p] = prev

    # -- cross-DAG refs ----------------------------------------------------- #

    def _record_cross_ref(self, node: ast.Call, op_name: str | None, task_id: str) -> None:
        short = (op_name or "").split(".")[-1]

        if short in EXTERNAL_SENSOR_NAMES:
            ext_dag = self._kwarg(node, "external_dag_id")
            ext_task = self._kwarg(node, "external_task_id")
            resolved = self._resolve_str(ext_dag) if ext_dag else None
            self.cross_refs.append({
                "task_id": task_id,
                "mechanism": short,
                "direction": "upstream",
                "target_dag": resolved,
                "target_task": self._resolve_str(ext_task) if ext_task else None,
                "raw_expr": unparse(ext_dag),
                "resolved": resolved is not None,
            })

        elif short in TRIGGER_OPERATOR_NAMES:
            trig_dag = self._kwarg(node, "trigger_dag_id")
            resolved = self._resolve_str(trig_dag) if trig_dag else None
            self.cross_refs.append({
                "task_id": task_id,
                "mechanism": short,
                "direction": "downstream",
                "target_dag": resolved,
                "target_task": None,
                "raw_expr": unparse(trig_dag),
                "resolved": resolved is not None,
            })

        elif short in self._custom_sensors:
            # Custom sensor class with a dag_id-like parameter (e.g. ProductMasterSensor)
            info = self._custom_sensors[short]
            dag_id_param = info["dag_id_param"]
            task_id_param = info.get("task_id_param")

            # Try kwarg at instantiation, fall back to class default
            ext_dag_node = self._kwarg(node, dag_id_param)
            if ext_dag_node is not None:
                resolved = self._resolve_str(ext_dag_node)
            else:
                resolved = info.get("default_dag_id")

            ext_task_node = self._kwarg(node, task_id_param) if task_id_param else None
            if ext_task_node is not None:
                resolved_task = self._resolve_str(ext_task_node)
            else:
                resolved_task = info.get("default_task_id")

            self.cross_refs.append({
                "task_id": task_id,
                "mechanism": "CustomSensor",
                "direction": "upstream",
                "target_dag": resolved,
                "target_task": resolved_task,
                "raw_expr": unparse(ext_dag_node) if ext_dag_node else resolved,
                "resolved": resolved is not None,
            })

    # -- dependency builders ------------------------------------------------ #

    def _record_chain(self, args: list[ast.expr]) -> None:
        groups = [self._operand_to_ids(a) for a in args]
        for left, right in zip(groups, groups[1:]):
            self._link_groups(left, right)

    def _record_set_method(self, node: ast.Call) -> None:
        assert isinstance(node.func, ast.Attribute)
        left = self._operand_to_ids(node.func.value)
        if not node.args:
            return
        right = self._operand_to_ids(node.args[0])
        if node.func.attr == "set_downstream":
            self._link_groups(left, right)
        else:
            self._link_groups(right, left)

    def _emit_chain_edges(self, chain: list[list[str | None]]) -> None:
        for left, right in zip(chain, chain[1:]):
            self._link_groups(left, right)

    def _link_groups(self, left: list[str | None], right: list[str | None]) -> None:
        if len(left) == len(right) and len(left) > 1:
            pairs = zip(left, right)
        else:
            pairs = ((u, d) for u in left for d in right)
        for up, down in pairs:
            if up and down:
                self.intra_edges.add((up, down))

    def _flatten_bitshift(self, node: ast.expr) -> list[list[str | None]] | None:
        if isinstance(node, ast.BinOp) and isinstance(node.op, (ast.RShift, ast.LShift)):
            left = self._flatten_bitshift(node.left)
            right = self._flatten_bitshift(node.right)
            if left is None or right is None:
                return None
            return (left + right) if isinstance(node.op, ast.RShift) else (right + left)
        ids = self._operand_to_ids(node)
        return [ids] if ids else None

    def _operand_to_ids(self, node: ast.expr) -> list[str | None]:
        if isinstance(node, ast.Name):
            # If it's a known task list, expand to all tasks in the list
            if node.id in self._task_lists:
                return list(self._task_lists[node.id])
            return [self._var_to_task.get(node.id, node.id)]
        if isinstance(node, (ast.List, ast.Tuple, ast.Set)):
            out: list[str | None] = []
            for elt in node.elts:
                out.extend(self._operand_to_ids(elt))
            return out
        if isinstance(node, ast.Call):
            tid, _dyn = self._call_task_id(node)
            return [tid] if tid else [None]
        if isinstance(node, ast.Subscript):
            tid = self._subscript_task_id(node)
            return [tid] if tid else [None]
        if isinstance(node, ast.Attribute):
            return [node.attr]
        return [None]

    def _subscript_task_id(self, node: ast.Subscript) -> str | None:
        """Resolve `<accumulator>[index]` to a concrete task_id.

        Handles operator-accumulator lists wired via subscript, e.g.
        `start_list[0]`, `end_list[i - 1]`, `end_list[len(end_list) - 1]`.
        Temporarily binds every known task-list to its concrete task_id list so
        both `len(...)` and the index expression resolve against real ids.
        """
        base = node.value
        if not (isinstance(base, ast.Name) and base.id in self._task_lists):
            return None
        sentinel = object()
        saved = {name: self._var_obj.get(name, sentinel) for name in self._task_lists}
        for name, ids in self._task_lists.items():
            self._var_obj[name] = list(ids)
        try:
            val = self._resolve_value(node)
        finally:
            for name, prev in saved.items():
                if prev is sentinel:
                    self._var_obj.pop(name, None)
                else:
                    self._var_obj[name] = prev
        return val if isinstance(val, str) and val and "{" not in val else None

    # -- value resolution --------------------------------------------------- #

    def _resolve_value(self, node: ast.expr | None) -> Any:
        """Resolve an AST expression to a concrete python object, or _UNRESOLVED."""
        if node is None:
            return _UNRESOLVED
        if isinstance(node, ast.Constant):
            return node.value
        if isinstance(node, ast.JoinedStr):
            return self._resolve_joinedstr(node)
        if isinstance(node, ast.Name):
            if node.id in ("True", "False"):
                return node.id == "True"
            return self._var_obj.get(node.id, _UNRESOLVED)
        if isinstance(node, (ast.List, ast.Tuple)):
            out = []
            for elt in node.elts:
                v = self._resolve_value(elt)
                if v is _UNRESOLVED:
                    if self._strict_resolve:
                        return _UNRESOLVED
                    v = unparse(elt)
                out.append(v)
            return out
        if isinstance(node, ast.Dict):
            out: dict[Any, Any] = {}
            for k, v in zip(node.keys, node.values):
                kk = self._resolve_value(k) if k is not None else _UNRESOLVED
                if kk is _UNRESOLVED or not isinstance(kk, (str, int, float, bool)):
                    continue
                vv = self._resolve_value(v)
                if vv is _UNRESOLVED:
                    if self._strict_resolve:
                        return _UNRESOLVED
                    vv = unparse(v)
                out[kk] = vv
            return out
        if isinstance(node, ast.Subscript):
            base = self._resolve_value(node.value)
            if base is _UNRESOLVED:
                return _UNRESOLVED
            sl = node.slice
            if isinstance(sl, ast.Index):  # py3.8 compatibility
                sl = sl.value  # type: ignore[attr-defined]
            # Slice subscript, e.g. x[:-1], x[1:], x[::2]
            if isinstance(sl, ast.Slice):
                def _bound(p: ast.expr | None) -> Any:
                    if p is None:
                        return None
                    return self._resolve_value(p)
                lo, up, st = _bound(sl.lower), _bound(sl.upper), _bound(sl.step)
                if _UNRESOLVED in (lo, up, st):
                    return _UNRESOLVED
                try:
                    return base[slice(lo, up, st)]
                except (TypeError, ValueError):
                    return _UNRESOLVED
            # Index subscript, e.g. d["key"], lst[0]
            key = self._resolve_value(sl)
            if key is not _UNRESOLVED:
                try:
                    return base[key]
                except (KeyError, IndexError, TypeError):
                    return _UNRESOLVED
            return _UNRESOLVED
        if isinstance(node, ast.Call):
            return self._resolve_call(node)
        if isinstance(node, ast.IfExp):
            test = self._resolve_value(node.test)
            if test is _UNRESOLVED:
                return _UNRESOLVED
            return self._resolve_value(node.body if test else node.orelse)
        if isinstance(node, (ast.ListComp, ast.SetComp, ast.GeneratorExp, ast.DictComp)):
            return self._resolve_comprehension(node)
        if isinstance(node, ast.Compare):
            return self._resolve_compare(node)
        if isinstance(node, ast.BoolOp):
            return self._resolve_boolop(node)
        if isinstance(node, ast.UnaryOp):
            return self._resolve_unaryop(node)
        if isinstance(node, ast.BinOp):
            return self._resolve_binop(node)
        return _UNRESOLVED

    def _resolve_call(self, node: ast.Call) -> Any:
        func = node.func
        # User-defined dict/json builder (e.g. `create_spark_config(...)`), so
        # `config = build(...)` then `json=config` resolves the same as inline.
        builder_name = (self._call_name(node) or "").split(".")[-1]
        if builder_name in self._json_builders:
            return self._resolve_json_builder_call(node)
        if isinstance(func, ast.Attribute):
            owner = func.value
            attr = func.attr

            # Variable.get("X"[, deserialize_json=True])
            if isinstance(owner, ast.Name) and owner.id == "Variable" and attr == "get":
                if node.args:
                    key = self._resolve_value(node.args[0])
                    if isinstance(key, str):
                        return self.var_json.get(key, _UNRESOLVED)
                return _UNRESOLVED

            # dict.get("key"[, default])
            if attr == "get":
                base = self._resolve_value(owner)
                if isinstance(base, dict) and node.args:
                    key = self._resolve_value(node.args[0])
                    if isinstance(key, str):
                        if len(node.args) > 1:
                            default = self._resolve_value(node.args[1])
                            default = None if default is _UNRESOLVED else default
                        else:
                            default = None
                        return base.get(key, default)
                return _UNRESOLVED

            # os.path.split/basename/dirname/join/splitext (before str.* methods)
            if (isinstance(owner, ast.Attribute) and owner.attr == "path"
                    and attr in ("split", "basename", "dirname", "join", "splitext")):
                args = [self._resolve_value(a) for a in node.args]
                if any(a is _UNRESOLVED for a in args) or not all(isinstance(a, str) for a in args):
                    return _UNRESOLVED
                try:
                    if attr == "split":
                        return list(os.path.split(args[0]))
                    if attr == "basename":
                        return os.path.basename(args[0])
                    if attr == "dirname":
                        return os.path.dirname(args[0])
                    if attr == "splitext":
                        return list(os.path.splitext(args[0]))
                    return os.path.join(*args)
                except (TypeError, ValueError):
                    return _UNRESOLVED

            # str.split(sep) / str.split()
            if attr == "split":
                base = self._resolve_value(owner)
                if isinstance(base, str):
                    if not node.args:
                        return base.split()
                    sep = self._resolve_value(node.args[0])
                    if isinstance(sep, str):
                        return base.split(sep)
                return _UNRESOLVED

            # str.join(iterable)
            if attr == "join" and node.args:
                base = self._resolve_value(owner)
                items = self._resolve_value(node.args[0])
                if (isinstance(base, str) and isinstance(items, (list, tuple))
                        and all(isinstance(x, str) for x in items)):
                    return base.join(items)
                return _UNRESOLVED

            if attr == "replace":
                base = self._resolve_value(owner)
                if isinstance(base, str) and len(node.args) >= 2:
                    old = self._resolve_value(node.args[0])
                    new = self._resolve_value(node.args[1])
                    if isinstance(old, str) and isinstance(new, str):
                        return base.replace(old, new)
                return _UNRESOLVED

            # str.strip()/lstrip()/rstrip()
            if attr in ("strip", "lstrip", "rstrip"):
                base = self._resolve_value(owner)
                if isinstance(base, str):
                    chars = self._resolve_value(node.args[0]) if node.args else None
                    if chars is _UNRESOLVED:
                        return _UNRESOLVED
                    return getattr(base, attr)(chars)
                return _UNRESOLVED

            # dict.keys() / dict.values() / dict.items()
            if attr in ("keys", "values", "items") and not node.args:
                base = self._resolve_value(owner)
                if isinstance(base, dict):
                    if attr == "keys":
                        return list(base.keys())
                    if attr == "values":
                        return list(base.values())
                    return list(base.items())
                return _UNRESOLVED

            # json.loads(x) — x may already be a deserialized dict/list in the store
            if attr == "loads" and node.args:
                v = self._resolve_value(node.args[0])
                if isinstance(v, (dict, list)):
                    return v
                if isinstance(v, str):
                    try:
                        return json.loads(v)
                    except (ValueError, TypeError):
                        return _UNRESOLVED
                return _UNRESOLVED

            # "<template>".format(*args, **kwargs) — general, incl. "{}" and "{0}"
            if attr == "format":
                base = self._resolve_value(owner)
                if isinstance(base, str):
                    args: list[Any] = []
                    for a in node.args:
                        v = self._resolve_value(a)
                        if v is _UNRESOLVED:
                            return _UNRESOLVED
                        args.append(v)
                    kwargs: dict[str, Any] = {}
                    for kw in node.keywords:
                        if kw.arg is None:
                            return _UNRESOLVED
                        v = self._resolve_value(kw.value)
                        if v is _UNRESOLVED:
                            return _UNRESOLVED
                        kwargs[kw.arg] = v
                    try:
                        return base.format(*args, **kwargs)
                    except (IndexError, KeyError, ValueError):
                        return _UNRESOLVED
                return _UNRESOLVED

        # int(x), str(x), float(x) builtins
        if isinstance(func, ast.Name) and func.id in ("int", "str", "float") and node.args:
            v = self._resolve_value(node.args[0])
            if v is _UNRESOLVED:
                return _UNRESOLVED
            try:
                return {"int": int, "str": str, "float": float}[func.id](v)
            except (ValueError, TypeError):
                return _UNRESOLVED

        # format(value[, spec]) builtin
        if isinstance(func, ast.Name) and func.id == "format" and node.args:
            v = self._resolve_value(node.args[0])
            if v is _UNRESOLVED:
                return _UNRESOLVED
            spec: Any = ""
            if len(node.args) > 1:
                spec = self._resolve_value(node.args[1])
                if spec is _UNRESOLVED or not isinstance(spec, str):
                    return _UNRESOLVED
            try:
                return format(v, spec)
            except (ValueError, TypeError):
                return _UNRESOLVED

        # len(x) builtin
        if isinstance(func, ast.Name) and func.id == "len" and node.args:
            v = self._resolve_value(node.args[0])
            if v is _UNRESOLVED:
                return _UNRESOLVED
            try:
                return len(v)
            except TypeError:
                return _UNRESOLVED

        # loads(x) — bare json.loads imported as `from json import loads`
        if isinstance(func, ast.Name) and func.id == "loads" and node.args:
            v = self._resolve_value(node.args[0])
            if isinstance(v, (dict, list)):
                return v
            if isinstance(v, str):
                try:
                    return json.loads(v)
                except (ValueError, TypeError):
                    return _UNRESOLVED
            return _UNRESOLVED

        # isinstance(x, type_or_tuple)
        if isinstance(func, ast.Name) and func.id == "isinstance" and len(node.args) == 2:
            v = self._resolve_value(node.args[0])
            if v is _UNRESOLVED:
                return _UNRESOLVED
            types = self._resolve_type_arg(node.args[1])
            if types is None:
                return _UNRESOLVED
            return isinstance(v, types)

        return _UNRESOLVED

    @staticmethod
    def _resolve_type_arg(node: ast.expr) -> Any:
        """Map a type name (or tuple of names) to Python types for isinstance()."""
        type_map = {
            "list": list, "dict": dict, "str": str, "int": int,
            "float": float, "bool": bool, "tuple": tuple, "set": set,
        }
        if isinstance(node, ast.Name) and node.id in type_map:
            return type_map[node.id]
        if isinstance(node, ast.Tuple):
            out = []
            for e in node.elts:
                if isinstance(e, ast.Name) and e.id in type_map:
                    out.append(type_map[e.id])
                else:
                    return None
            return tuple(out) if out else None
        return None

    def _resolve_compare(self, node: ast.Compare) -> Any:
        """Resolve comparison expressions like `int(x) == 0`."""
        left = self._resolve_value(node.left)
        if left is _UNRESOLVED:
            return _UNRESOLVED
        for op, comparator in zip(node.ops, node.comparators):
            right = self._resolve_value(comparator)
            if right is _UNRESOLVED:
                return _UNRESOLVED
            try:
                if isinstance(op, ast.Eq):
                    result = (left == right)
                elif isinstance(op, ast.NotEq):
                    result = (left != right)
                elif isinstance(op, ast.Lt):
                    result = (left < right)
                elif isinstance(op, ast.LtE):
                    result = (left <= right)
                elif isinstance(op, ast.Gt):
                    result = (left > right)
                elif isinstance(op, ast.GtE):
                    result = (left >= right)
                elif isinstance(op, ast.In):
                    result = (left in right)
                elif isinstance(op, ast.NotIn):
                    result = (left not in right)
                else:
                    return _UNRESOLVED
                if not result:
                    return False
                left = right
            except TypeError:
                return _UNRESOLVED
        return True

    def _resolve_boolop(self, node: ast.BoolOp) -> Any:
        """Resolve boolean operations like `x and y`, `x or y`."""
        if isinstance(node.op, ast.And):
            for val in node.values:
                v = self._resolve_value(val)
                if v is _UNRESOLVED:
                    return _UNRESOLVED
                if not v:
                    return v
            return v
        elif isinstance(node.op, ast.Or):
            for val in node.values:
                v = self._resolve_value(val)
                if v is _UNRESOLVED:
                    return _UNRESOLVED
                if v:
                    return v
            return v
        return _UNRESOLVED

    def _resolve_joinedstr(self, node: ast.JoinedStr) -> Any:
        """Resolve an f-string to a concrete string when every part resolves."""
        parts: list[str] = []
        for value in node.values:
            if isinstance(value, ast.Constant):
                parts.append(str(value.value))
            elif isinstance(value, ast.FormattedValue):
                v = self._resolve_value(value.value)
                if v is _UNRESOLVED:
                    return _UNRESOLVED
                if value.conversion == 114:      # !r
                    v = repr(v)
                elif value.conversion == 97:     # !a
                    v = ascii(v)
                elif value.conversion == 115:    # !s
                    v = str(v)
                spec = ""
                if value.format_spec is not None:
                    spec = self._resolve_value(value.format_spec)
                    if spec is _UNRESOLVED or not isinstance(spec, str):
                        return _UNRESOLVED
                try:
                    parts.append(format(v, spec))
                except (ValueError, TypeError):
                    return _UNRESOLVED
            else:
                return _UNRESOLVED
        return "".join(parts)

    def _resolve_binop(self, node: ast.BinOp) -> Any:
        """Resolve binary operations used in task_id construction.

        Supports str/number `+` (concatenation), `%` (old-style formatting),
        and `*` (repetition/multiplication). Used for task_ids like
        `'ingestion_{}'.format(t) + '_gen2'` or `'prefix_' + i`.
        """
        left = self._resolve_value(node.left)
        if left is _UNRESOLVED:
            return _UNRESOLVED
        right = self._resolve_value(node.right)
        if right is _UNRESOLVED:
            return _UNRESOLVED
        try:
            if isinstance(node.op, ast.Add):
                if isinstance(left, str) and isinstance(right, str):
                    return left + right
                if isinstance(left, (int, float)) and isinstance(right, (int, float)):
                    return left + right
                if isinstance(left, list) and isinstance(right, list):
                    return left + right
                return _UNRESOLVED
            if isinstance(node.op, ast.Mod):
                if isinstance(left, str):
                    return left % right
                return _UNRESOLVED
            if isinstance(node.op, ast.Mult):
                if isinstance(left, (str, int, float)) and isinstance(right, (str, int, float)):
                    return left * right
                return _UNRESOLVED
            if isinstance(node.op, (ast.Sub, ast.Div, ast.FloorDiv, ast.Pow)):
                if isinstance(left, (int, float)) and isinstance(right, (int, float)):
                    if isinstance(node.op, ast.Sub):
                        return left - right
                    if isinstance(node.op, ast.Div):
                        return left / right
                    if isinstance(node.op, ast.FloorDiv):
                        return left // right
                    return left ** right
                return _UNRESOLVED
        except (TypeError, ValueError, KeyError):
            return _UNRESOLVED
        return _UNRESOLVED

    def _resolve_unaryop(self, node: ast.UnaryOp) -> Any:
        """Resolve unary operations like `not x`."""
        operand = self._resolve_value(node.operand)
        if operand is _UNRESOLVED:
            return _UNRESOLVED
        if isinstance(node.op, ast.Not):
            return not operand
        if isinstance(node.op, ast.USub):
            try:
                return -operand
            except TypeError:
                return _UNRESOLVED
        if isinstance(node.op, ast.UAdd):
            try:
                return +operand
            except TypeError:
                return _UNRESOLVED
        return _UNRESOLVED

    def _resolve_str(self, node: ast.expr | None) -> str | None:
        v = self._resolve_value(node)
        return v if isinstance(v, str) else None

    # -- low-level helpers -------------------------------------------------- #

    def _call_name(self, node: ast.Call) -> str | None:
        if isinstance(node.func, ast.Name):
            return node.func.id
        if isinstance(node.func, ast.Attribute):
            parts: list[str] = []
            cur: ast.expr = node.func
            while isinstance(cur, ast.Attribute):
                parts.append(cur.attr)
                cur = cur.value
            if isinstance(cur, ast.Name):
                parts.append(cur.id)
            return ".".join(reversed(parts))
        return None

    def _call_task_id(self, node: ast.Call) -> tuple[str | None, bool]:
        """Return (task_id, is_dynamic). Dynamic = f-string / format template."""
        kw = self._kwarg(node, "task_id")
        if kw is None:
            return None, False
        s = self._resolve_str(kw)
        if s is not None:
            return s, False
        template = self._fstring_template(kw)
        if template is not None:
            return template, True
        return None, False

    @staticmethod
    def _fstring_template(node: ast.expr) -> str | None:
        """Render an f-string / JoinedStr as a template like 'dom_{group}_run'."""
        if not isinstance(node, ast.JoinedStr):
            return None
        parts: list[str] = []
        for value in node.values:
            if isinstance(value, ast.Constant) and isinstance(value.value, str):
                parts.append(value.value)
            elif isinstance(value, ast.FormattedValue):
                parts.append("{" + (unparse(value.value) or "?") + "}")
        return "".join(parts) if parts else None

    @staticmethod
    def _kwarg(node: ast.Call, name: str) -> ast.expr | None:
        for kw in node.keywords:
            if kw.arg == name:
                return kw.value
        return None


# --------------------------------------------------------------------------- #
# Graph assembly
# --------------------------------------------------------------------------- #

def build_lineage(dag_dir: str, var_dir: str) -> dict[str, Any]:
    dag_path = Path(dag_dir)
    if not dag_path.exists():
        raise FileNotFoundError(f"DAG directory not found: {dag_dir}")

    var_json = load_variable_store(var_dir)
    py_files = sorted(dag_path.glob("*.py"))

    dags: dict[str, dict[str, Any]] = {}
    errors: list[dict[str, str]] = []
    inter_edges: list[dict[str, Any]] = []
    unresolved: list[dict[str, Any]] = []
    defined_dag_ids: set[str] = set()
    referenced_dag_ids: set[str] = set()

    # variable_name -> list of producer dag_ids
    var_producers: dict[str, list[str]] = {}
    # dag_id -> consumed store-time variables
    dag_consumed: dict[str, list[str]] = {}
    # variable_name -> task_id in producer DAG that calls Variable.set()
    var_producer_tasks: dict[str, str | None] = {}
    # (dag_id, variable_name) -> task_id in consumer DAG that reads the variable
    var_consumer_tasks: dict[tuple[str, str], str | None] = {}

    for fp in py_files:
        result = FileLineageExtractor(str(fp), var_json).extract()
        if "error" in result:
            errors.append({"file": result["file"], "error": result["error"]})
            continue

        if not result["dags"]:
            continue

        for dag_meta in result["dags"]:
            dag_id = dag_meta["dag_id"]
            defined_dag_ids.add(dag_id)

            cross_task_ids = {c["task_id"] for c in result["cross_refs"]}
            tasks = [
                {
                    "task_id": tid,
                    "operator": info["operator"],
                    "action": info.get("action"),
                    "dynamic": info.get("dynamic", False),
                    "is_cross_dag": tid in cross_task_ids,
                }
                for tid, info in sorted(result["tasks"].items())
            ]

            # External-sensor (upstream) and trigger (downstream) edges
            for cref in result["cross_refs"]:
                if cref["target_dag"]:
                    referenced_dag_ids.add(cref["target_dag"])
                    if cref["direction"] == "upstream":
                        inter_edges.append({
                            "from_dag": cref["target_dag"],
                            "to_dag": dag_id,
                            "mechanism": cref["mechanism"],
                            "via_task": cref["task_id"],
                            "from_task": cref["target_task"],
                        })
                    else:
                        inter_edges.append({
                            "from_dag": dag_id,
                            "to_dag": cref["target_dag"],
                            "mechanism": cref["mechanism"],
                            "via_task": cref["task_id"],
                            "from_task": None,
                        })
                else:
                    unresolved.append({
                        "dag_id": dag_id,
                        "via_task": cref["task_id"],
                        "mechanism": cref["mechanism"],
                        "raw_expr": cref["raw_expr"],
                    })

            for var in result["produced_vars"]:
                var_producers.setdefault(var, []).append(dag_id)
                # Track which task in this DAG produces the variable
                task_id_for_var = result.get("produced_var_tasks", {}).get(var)
                if task_id_for_var:
                    var_producer_tasks[var] = task_id_for_var
            dag_consumed[dag_id] = result["consumed_vars"]
            # Track which task in this DAG consumes each variable
            for var in result["consumed_vars"]:
                task_id_for_var = result.get("consumed_var_tasks", {}).get(var)
                if task_id_for_var:
                    var_consumer_tasks[(dag_id, var)] = task_id_for_var

            dags[dag_id] = {
                "dag_id": dag_id,
                "file": result["file"],
                "schedule_interval": dag_meta["schedule_interval"],
                "tags": dag_meta["tags"],
                "task_count": len(tasks),
                "tasks": tasks,
                "intra_dag_lineage": [
                    {"upstream": u, "downstream": d} for u, d in result["intra_edges"]
                ],
                "produces_variables": result["produced_vars"],
                "consumes_variables": result["consumed_vars"],
                "inter_dag_dependencies": {"upstream_dags": [], "downstream_dags": []},
            }

    # ExecutionTime / CompletionTime store-time variable edges (producer -> consumer)
    for consumer_dag, variables in dag_consumed.items():
        for var in variables:
            for producer_dag in var_producers.get(var, []):
                if producer_dag != consumer_dag:
                    inter_edges.append({
                        "from_dag": producer_dag,
                        "to_dag": consumer_dag,
                        "mechanism": "execution_time_variable",
                        "via_variable": var,
                        "via_task": var_consumer_tasks.get((consumer_dag, var)),
                        "from_task": var_producer_tasks.get(var),
                    })

    # Deduplicate edges
    inter_edges = _dedupe_edges(inter_edges)

    # Populate per-DAG upstream/downstream from the global edge list
    for edge in inter_edges:
        if edge["to_dag"] in dags:
            dags[edge["to_dag"]]["inter_dag_dependencies"]["upstream_dags"].append(edge)
        if edge["from_dag"] in dags:
            dags[edge["from_dag"]]["inter_dag_dependencies"]["downstream_dags"].append(edge)

    external_only = sorted(referenced_dag_ids - defined_dag_ids)
    critical_chains = compute_critical_chains(inter_edges)

    summary = {
        "schema_version": SCHEMA_VERSION,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "dag_dir": dag_dir,
        "var_dir": var_dir,
        "variables_loaded": len(var_json),
        "total_files_scanned": len(py_files),
        "total_dags": len(dags),
        "total_tasks": sum(d["task_count"] for d in dags.values()),
        "total_intra_dag_edges": sum(len(d["intra_dag_lineage"]) for d in dags.values()),
        "total_inter_dag_edges": len(inter_edges),
        "inter_dag_edges_by_mechanism": _count_by_mechanism(inter_edges),
        "databricks_jar_tasks": _count_databricks_jar_tasks(dags),
        "external_dags_referenced": len(external_only),
        "unresolved_external_refs": len(unresolved),
        "files_with_errors": len(errors),
    }

    return {
        "summary": summary,
        "dags": dags,
        "inter_dag_graph": {
            "nodes": sorted(defined_dag_ids | referenced_dag_ids),
            "defined_dags": sorted(defined_dag_ids),
            "external_dags": external_only,
            "edges": inter_edges,
        },
        "critical_chains": critical_chains,
        "unresolved_references": unresolved,
        "errors": errors,
    }


def _dedupe_edges(edges: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen: set[tuple] = set()
    out: list[dict[str, Any]] = []
    for e in edges:
        key = (e["from_dag"], e["to_dag"], e["mechanism"],
               e.get("via_task"), e.get("via_variable"))
        if key not in seen:
            seen.add(key)
            out.append(e)
    return out


def _count_by_mechanism(edges: list[dict[str, Any]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for e in edges:
        counts[e["mechanism"]] = counts.get(e["mechanism"], 0) + 1
    return counts


def _count_databricks_jar_tasks(dags: dict[str, Any]) -> int:
    total = 0
    for d in dags.values():
        for t in d["tasks"]:
            action = t.get("action")
            if action and action.get("type") == "databricks" and action.get("main_class"):
                total += 1
    return total


def compute_critical_chains(inter_edges: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Derive cross-DAG dependency chains (longest paths) from the inter-DAG graph."""
    adj: dict[str, list[str]] = {}
    nodes: set[str] = set()
    for e in inter_edges:
        adj.setdefault(e["from_dag"], []).append(e["to_dag"])
        nodes.add(e["from_dag"])
        nodes.add(e["to_dag"])

    has_incoming = {e["to_dag"] for e in inter_edges}
    roots = sorted(n for n in nodes if n not in has_incoming) or sorted(nodes)

    paths: list[list[str]] = []

    def dfs(node: str, path: list[str], seen: set[str]) -> None:
        children = [c for c in adj.get(node, []) if c not in seen]
        if not children:
            if len(path) >= 2:
                paths.append(list(path))
            return
        for child in children:
            dfs(child, path + [child], seen | {child})

    for root in roots:
        dfs(root, [root], {root})

    paths.sort(key=len, reverse=True)
    return [{"length": len(p), "hops": len(p) - 1, "dags": p} for p in paths[:50]]


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #

def print_summary(report: dict[str, Any]) -> None:
    s = report["summary"]
    print("\n" + "=" * 64)
    print("DAG LINEAGE EXTRACTION REPORT  (schema v%s)" % s["schema_version"])
    print("=" * 64)
    print(f"  Variables loaded .......... {s['variables_loaded']}")
    print(f"  Files scanned ............. {s['total_files_scanned']}")
    print(f"  DAGs defined .............. {s['total_dags']}")
    print(f"  Total tasks ............... {s['total_tasks']}")
    print(f"  Databricks JAR tasks ...... {s['databricks_jar_tasks']}")
    print(f"  Intra-DAG edges ........... {s['total_intra_dag_edges']}")
    print(f"  Inter-DAG edges ........... {s['total_inter_dag_edges']}")
    for mech, count in sorted(s["inter_dag_edges_by_mechanism"].items()):
        print(f"      - {mech} ........ {count}")
    print(f"  External DAGs referenced .. {s['external_dags_referenced']}")
    print(f"  Unresolved cross-refs ..... {s['unresolved_external_refs']}")
    print(f"  Files with errors ......... {s['files_with_errors']}")
    print("=" * 64)

    chains = report["critical_chains"]
    if chains:
        print("\nCRITICAL CROSS-DAG CHAINS (longest first):")
        for c in chains[:10]:
            print(f"  ({c['hops']} hops)  " + "  ->  ".join(c["dags"]))

    print()


def main() -> None:
    here = os.path.dirname(os.path.abspath(__file__))
    parser = argparse.ArgumentParser(
        description="Extract DAG skeleton + action + cross-DAG lineage from Airflow DAG files"
    )
    parser.add_argument("--dag-dir", default=os.path.join(here, "dags"),
                        help="Path to the dags/ directory (default: ./dags/)")
    parser.add_argument("--var-dir", default=os.path.join(here, "variables"),
                        help="Path to the variables/ JSON store (default: ./variables/)")
    parser.add_argument("--output", default=os.path.join(here, "dag_lineage.json"),
                        help="Output JSON path (default: dag_lineage.json)")
    parser.add_argument("--quiet", action="store_true", help="Only write JSON, no console summary")
    args = parser.parse_args()

    report = build_lineage(args.dag_dir, args.var_dir)

    out = Path(args.output)
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Lineage report written to: {out.resolve()}")

    if not args.quiet:
        print_summary(report)


if __name__ == "__main__":
    main()
