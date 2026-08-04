"""
Export DAG details from dag_lineage.json into two Excel workbooks:
  1. dag_overview.xlsx            – one row per DAG with aggregated task/operator/dependency info
  2. databricks_tasks_detail.xlsx – one row per Databricks task with full action properties
"""

import json
from pathlib import Path

import pandas as pd

SCRIPT_DIR = Path(__file__).resolve().parent
INPUT_FILE = SCRIPT_DIR / "dag_lineage.json"
OUTPUT_DIR = SCRIPT_DIR / ".." / "output"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

OVERVIEW_FILE = OUTPUT_DIR / "dag_overview.xlsx"
DATABRICKS_FILE = OUTPUT_DIR / "databricks_tasks.xlsx"


def load_data() -> dict:
    with open(INPUT_FILE, "r", encoding="utf-8") as f:
        return json.load(f)


def build_dag_overview(dags: dict) -> pd.DataFrame:
    """One row per DAG with aggregated tasks, operators, and inter-DAG dependencies."""
    rows = []
    for dag_id, dag_info in dags.items():
        task_names = [t["task_id"] for t in dag_info["tasks"]]
        operators = sorted(set(t["operator"] for t in dag_info["tasks"]))

        inter = dag_info.get("inter_dag_dependencies", {})
        upstream_dags = sorted(set(
            d if isinstance(d, str) else d.get("dag_id", str(d))
            for d in inter.get("upstream_dags", [])
        ))
        downstream_dags = sorted(set(
            d if isinstance(d, str) else d.get("dag_id", str(d))
            for d in inter.get("downstream_dags", [])
        ))

        rows.append(
            {
                "dag_id": dag_id,
                "task_names": ", ".join(task_names),
                "operators": ", ".join(operators),
                "upstream_dag_ids": ", ".join(upstream_dags),
                "downstream_dag_ids": ", ".join(downstream_dags),
            }
        )
    return pd.DataFrame(rows)


def _backend(operator: str, action: dict) -> str:
    """Classify what a Databricks task actually runs (for migration triage)."""
    if operator in ("DatabricksCreateClusterOperator", "DatabricksTerminateClusterOperator"):
        return "cluster_lifecycle"
    if action.get("main_class"):
        return "spark_jar"
    if action.get("python_file"):
        return "spark_python"
    if action.get("package_name") or action.get("entry_point"):
        return "python_wheel"
    if action.get("notebook_path"):
        return "notebook"
    return "UNRESOLVED"


def build_databricks_detail(dags: dict) -> pd.DataFrame:
    """One row per Databricks task with action properties and raw parameters."""
    rows = []
    for dag_id, dag_info in dags.items():
        for task in dag_info["tasks"]:
            action = task.get("action")
            if not action or action.get("type") != "databricks":
                continue

            params = action.get("parameters") or []

            rows.append(
                {
                    "dag_id": dag_id,
                    "task_id": task["task_id"],
                    "operator": task["operator"],
                    "main_class": action.get("main_class"),
                    "jar_path": action.get("jar"),
                    "notebook_path": action.get("notebook_path"),
                    "python_file": action.get("python_file"),
                    "package_name": action.get("package_name"),
                    "entry_point": action.get("entry_point"),
                    "backend": _backend(task["operator"], action),
                    "is_dynamic": task.get("dynamic", False),
                    "parameters": json.dumps(params) if params else None,
                }
            )

    return pd.DataFrame(rows)


def main():
    print(f"Loading {INPUT_FILE} ...")
    data = load_data()
    dags = data["dags"]
    print(f"  {len(dags)} DAGs loaded.\n")

    # --- Workbook 1: DAG Overview ---
    print("Building DAG overview ...")
    df_overview = build_dag_overview(dags)
    with pd.ExcelWriter(OVERVIEW_FILE, engine="openpyxl") as writer:
        df_overview.to_excel(writer, sheet_name="DAG Overview", index=False)
    print(f"  Written: {OVERVIEW_FILE}")
    print(f"  Rows: {len(df_overview)}\n")

    # --- Workbook 2: Databricks Tasks Detail ---
    print("Building Databricks tasks detail ...")
    df_dbx = build_databricks_detail(dags)
    with pd.ExcelWriter(DATABRICKS_FILE, engine="openpyxl") as writer:
        df_dbx.to_excel(writer, sheet_name="Databricks Tasks", index=False)
    print(f"  Written: {DATABRICKS_FILE}")
    print(f"  Rows: {len(df_dbx)}\n")

    print("Done.")


if __name__ == "__main__":
    main()
