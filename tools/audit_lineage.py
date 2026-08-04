"""
Audit the integrity of tools/dag_lineage.json.

Validates both TASK NODES and DEPENDENCY EDGES so a "correct task count" can never
hide a broken graph. Exits non-zero if any hard-integrity check fails.

Checks:
  1. Phantom edges      — an edge endpoint that is not a real task in the DAG.
  2. Dynamic orphans    — a dynamically-generated task with no up/down edges.
  3. Brace edges        — an edge endpoint still containing an unresolved `{`/`}`.
  4. Self-loop edges    — task depends on itself.
  5. Empty multi-DAGs   — a DAG that parsed but recorded zero tasks.
  6. Bogus task_ids     — a task_id containing source-like characters `()[]{} `.

Also reports STATIC orphans (tasks the DAG author never wired in the source). These
are NOT extractor failures — they are surfaced for DAG-owner review.

Usage:
    python tools/audit_lineage.py [--json tools/dag_lineage.json] [--list-orphans]
"""

import argparse
import json
import re
import sys
from pathlib import Path

BOGUS_TASK_ID = re.compile(r"[()\[\]{} ]")


def load(json_path: Path) -> dict:
    with open(json_path, "r", encoding="utf-8") as f:
        return json.load(f)["dags"]


def audit(dags: dict, list_orphans: bool = False) -> int:
    phantom_edges = []
    brace_edges = []
    self_loops = []
    dynamic_orphans = []
    static_orphans = []
    empty_dags = []
    bogus_task_ids = []

    for dag_id, dag in dags.items():
        tasks = dag["tasks"]
        task_ids = {t["task_id"] for t in tasks}
        edges = dag["intra_dag_lineage"]

        if not tasks:
            empty_dags.append(dag_id)

        for t in tasks:
            if BOGUS_TASK_ID.search(t["task_id"]):
                bogus_task_ids.append((dag_id, t["task_id"]))

        connected = set()
        for e in edges:
            up, down = e["upstream"], e["downstream"]
            connected.add(up)
            connected.add(down)
            if up not in task_ids or down not in task_ids:
                phantom_edges.append((dag_id, up, down))
            if "{" in up or "}" in up or "{" in down or "}" in down:
                brace_edges.append((dag_id, up, down))
            if up == down:
                self_loops.append((dag_id, up))

        # Orphans only matter in multi-task DAGs (a 1-task DAG has no edges).
        if len(tasks) > 1:
            for t in tasks:
                if t["task_id"] not in connected:
                    if t.get("dynamic"):
                        dynamic_orphans.append((dag_id, t["task_id"], t["operator"]))
                    else:
                        static_orphans.append((dag_id, t["task_id"], t["operator"]))

    total_tasks = sum(len(v["tasks"]) for v in dags.values())
    total_edges = sum(len(v["intra_dag_lineage"]) for v in dags.values())

    print(f"DAGs .................. {len(dags)}")
    print(f"Total tasks ........... {total_tasks}")
    print(f"Total intra-DAG edges . {total_edges}")
    print("-" * 48)
    print(f"Phantom edges ......... {len(phantom_edges)}   (must be 0)")
    print(f"Dynamic orphans ....... {len(dynamic_orphans)}   (must be 0)")
    print(f"Brace edges ........... {len(brace_edges)}   (must be 0)")
    print(f"Self-loop edges ....... {len(self_loops)}   (must be 0)")
    print(f"Empty multi-DAGs ...... {len(empty_dags)}   (must be 0)")
    print(f"Bogus task_ids ........ {len(bogus_task_ids)}   (must be 0)")
    print(f"Static orphans ........ {len(static_orphans)}   (DAG-source review, not a bug)")

    hard_failures = (
        phantom_edges + brace_edges + self_loops + dynamic_orphans
        + empty_dags + bogus_task_ids
    )

    for label, items in (
        ("PHANTOM EDGES", phantom_edges),
        ("DYNAMIC ORPHANS", dynamic_orphans),
        ("BRACE EDGES", brace_edges),
        ("SELF-LOOPS", self_loops),
        ("BOGUS TASK_IDS", bogus_task_ids),
    ):
        if items:
            print(f"\n!! {label}:")
            for it in items[:50]:
                print("   ", it)

    if list_orphans and static_orphans:
        print("\nSTATIC ORPHANS (unwired in DAG source — for owner review):")
        for it in static_orphans:
            print("   ", it)

    if hard_failures:
        print("\nRESULT: FAIL")
        return 1
    print("\nRESULT: PASS")
    return 0


def main() -> int:
    here = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description="Audit dag_lineage.json integrity.")
    parser.add_argument("--json", default=str(here / "dag_lineage.json"))
    parser.add_argument("--list-orphans", action="store_true",
                        help="list every static orphan (unwired-in-source tasks)")
    args = parser.parse_args()
    return audit(load(Path(args.json)), list_orphans=args.list_orphans)


if __name__ == "__main__":
    sys.exit(main())
