"""
DAG Lineage Query Tool
======================
Query the lineage graph produced by dag_extractor.py (dag_lineage.json).

Run `python dag_query.py --help` to see all sub-commands, or
`python dag_query.py <command> --help` for a specific command.

QUICK REFERENCE
---------------
  summary                      Overall graph statistics
  show       <dag>             Everything about one DAG (tasks, intra + inter lineage)
  tasks      <dag>             List the tasks of a DAG
  intra      <dag>             Task-to-task lineage of a DAG (optionally as a tree)

  upstream   <dag> [--all]     DAGs this DAG depends on (direct, or transitive with --all)
  downstream <dag> [--all]     DAGs impacted by this DAG (blast radius with --all)
  neighbors  <dag>             Direct upstream + downstream DAGs
  path       <from> <to>       Shortest cross-DAG path(s) between two DAGs
  impact     <dag>             Full blast radius (transitive downstream) + counts
  depends    <dag>             Full dependency set (transitive upstream) + counts

  roots                        DAGs with no upstream DAG (pipeline entry points)
  leaves                       DAGs with no downstream DAG (pipeline terminals)
  orphans                      DAGs with no cross-DAG dependencies at all
  hubs        [--top N]        Most-connected DAGs (in+out degree)
  chains      [--top N]        Longest critical cross-DAG chains
  cycles                       Detect cycles in the inter-DAG graph

  tag         <tag>            DAGs carrying a tag
  schedule    <substr>         DAGs whose schedule matches a substring/regex
  find-dag    <substr>         DAGs whose id matches a substring/regex
  find-task   <substr>         DAGs containing a task whose id matches
  operator    <name>           Tasks/DAGs using a given operator/sensor
  mechanism   <name>           Inter-DAG edges by mechanism (ExternalTaskSensor / TriggerDagRunOperator)

  external                     External DAGs referenced but not defined in repo
  unresolved                   Cross-DAG refs with dynamic (unresolved) dag_ids
  errors                       Files that failed to parse

  export-mermaid <dag> [--depth N]   Mermaid diagram of a DAG's inter-DAG neighborhood
  export-dot     [--out f.dot]       Graphviz DOT of the whole inter-DAG graph
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import defaultdict, deque
from pathlib import Path
from typing import Any, Iterable


# --------------------------------------------------------------------------- #
# Loading + graph helpers
# --------------------------------------------------------------------------- #

class LineageGraph:
    def __init__(self, data: dict[str, Any]):
        self.data = data
        self.dags: dict[str, Any] = data["dags"]
        self.edges: list[dict[str, Any]] = data["inter_dag_graph"]["edges"]
        self.defined: set[str] = set(data["inter_dag_graph"]["defined_dags"])
        self.external: list[str] = data["inter_dag_graph"]["external_dags"]

        # Adjacency (upstream -> downstream) and reverse
        self.out: dict[str, set[str]] = defaultdict(set)
        self.inc: dict[str, set[str]] = defaultdict(set)
        # Keep edge metadata keyed by (from, to)
        self.edge_meta: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for e in self.edges:
            self.out[e["from_dag"]].add(e["to_dag"])
            self.inc[e["to_dag"]].add(e["from_dag"])
            self.edge_meta[(e["from_dag"], e["to_dag"])].append(e)

    # ---- classmethod loader ---- #
    @classmethod
    def load(cls, path: str) -> "LineageGraph":
        p = Path(path)
        if not p.exists():
            sys.exit(f"Lineage file not found: {path}\nRun: python dag_extractor.py")
        return cls(json.loads(p.read_text(encoding="utf-8")))

    # ---- graph queries ---- #
    def all_nodes(self) -> set[str]:
        return set(self.data["inter_dag_graph"]["nodes"])

    def direct_upstream(self, dag: str) -> set[str]:
        return set(self.inc.get(dag, set()))

    def direct_downstream(self, dag: str) -> set[str]:
        return set(self.out.get(dag, set()))

    def transitive(self, dag: str, adj: dict[str, set[str]]) -> set[str]:
        seen: set[str] = set()
        q = deque(adj.get(dag, set()))
        while q:
            n = q.popleft()
            if n in seen:
                continue
            seen.add(n)
            q.extend(adj.get(n, set()) - seen)
        return seen

    def transitive_down(self, dag: str) -> set[str]:
        return self.transitive(dag, self.out)

    def transitive_up(self, dag: str) -> set[str]:
        return self.transitive(dag, self.inc)

    def shortest_paths(self, src: str, dst: str) -> list[list[str]]:
        """All shortest paths from src to dst over upstream->downstream edges."""
        if src == dst:
            return [[src]]
        # BFS tracking predecessors at the shortest level
        dist = {src: 0}
        preds: dict[str, list[str]] = defaultdict(list)
        q = deque([src])
        while q:
            n = q.popleft()
            for m in self.out.get(n, set()):
                if m not in dist:
                    dist[m] = dist[n] + 1
                    preds[m].append(n)
                    q.append(m)
                elif dist[m] == dist[n] + 1:
                    preds[m].append(n)
        if dst not in dist:
            return []
        # Reconstruct
        paths: list[list[str]] = []

        def build(node: str, acc: list[str]) -> None:
            if node == src:
                paths.append([src] + acc[::-1])
                return
            for p in preds[node]:
                build(p, acc + [node])

        build(dst, [])
        return paths

    def detect_cycles(self) -> list[list[str]]:
        """Return simple cycles found via DFS (each cycle once, best-effort)."""
        color: dict[str, int] = {}  # 0=unseen,1=in-stack,2=done
        stack: list[str] = []
        cycles: list[list[str]] = []
        seen_sigs: set[frozenset] = set()

        def dfs(u: str) -> None:
            color[u] = 1
            stack.append(u)
            for v in sorted(self.out.get(u, set())):
                if color.get(v, 0) == 0:
                    dfs(v)
                elif color.get(v) == 1 and v in stack:
                    cycle = stack[stack.index(v):] + [v]
                    sig = frozenset(cycle)
                    if sig not in seen_sigs:
                        seen_sigs.add(sig)
                        cycles.append(cycle)
            stack.pop()
            color[u] = 2

        for node in sorted(self.all_nodes()):
            if color.get(node, 0) == 0:
                dfs(node)
        return cycles


# --------------------------------------------------------------------------- #
# Output helpers
# --------------------------------------------------------------------------- #

def emit(obj: Any, as_json: bool) -> None:
    if as_json:
        print(json.dumps(obj, indent=2, ensure_ascii=False))
        return
    _pretty(obj)


def _pretty(obj: Any, indent: int = 0) -> None:
    pad = "  " * indent
    if isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(v, (dict, list)):
                print(f"{pad}{k}:")
                _pretty(v, indent + 1)
            else:
                print(f"{pad}{k}: {v}")
    elif isinstance(obj, list):
        if not obj:
            print(f"{pad}(none)")
        for item in obj:
            if isinstance(item, (dict, list)):
                _pretty(item, indent)
                print()
            else:
                print(f"{pad}- {item}")
    else:
        print(f"{pad}{obj}")


def require_dag(g: LineageGraph, dag: str) -> None:
    if dag not in g.dags and dag not in g.all_nodes():
        # offer suggestions
        cands = [d for d in g.dags if dag.lower() in d.lower()][:8]
        msg = f"DAG not found: {dag}"
        if cands:
            msg += "\nDid you mean:\n  " + "\n  ".join(cands)
        sys.exit(msg)


# --------------------------------------------------------------------------- #
# Commands
# --------------------------------------------------------------------------- #

def cmd_summary(g: LineageGraph, a: argparse.Namespace) -> None:
    emit(g.data["summary"], a.json)


def cmd_show(g: LineageGraph, a: argparse.Namespace) -> None:
    require_dag(g, a.dag)
    d = g.dags.get(a.dag)
    if not d:
        sys.exit(f"{a.dag} is an external DAG (not defined in repo).")
    out = {
        "dag_id": d["dag_id"],
        "file": d["file"],
        "schedule_interval": d["schedule_interval"],
        "tags": d["tags"],
        "task_count": d["task_count"],
        "direct_upstream_dags": sorted(g.direct_upstream(a.dag)),
        "direct_downstream_dags": sorted(g.direct_downstream(a.dag)),
        "tasks": [t["task_id"] for t in d["tasks"]],
        "intra_dag_lineage": d["intra_dag_lineage"],
        "inter_dag_dependencies": d["inter_dag_dependencies"],
    }
    emit(out, a.json)


def cmd_tasks(g: LineageGraph, a: argparse.Namespace) -> None:
    require_dag(g, a.dag)
    d = g.dags.get(a.dag)
    if not d:
        sys.exit(f"{a.dag} is an external DAG (no task info).")
    emit([{"task_id": t["task_id"], "operator": t["operator"],
           "is_cross_dag": t["is_cross_dag"]} for t in d["tasks"]], a.json)


def cmd_intra(g: LineageGraph, a: argparse.Namespace) -> None:
    require_dag(g, a.dag)
    d = g.dags.get(a.dag)
    if not d:
        sys.exit(f"{a.dag} is an external DAG (no task info).")
    if a.json:
        emit(d["intra_dag_lineage"], True)
        return
    for edge in d["intra_dag_lineage"]:
        print(f"  {edge['upstream']}  >>  {edge['downstream']}")
    if not d["intra_dag_lineage"]:
        print("  (no intra-DAG edges)")


def cmd_upstream(g: LineageGraph, a: argparse.Namespace) -> None:
    require_dag(g, a.dag)
    res = sorted(g.transitive_up(a.dag) if a.all else g.direct_upstream(a.dag))
    emit({"dag": a.dag, "scope": "transitive" if a.all else "direct",
          "upstream_dags": res, "count": len(res)}, a.json)


def cmd_downstream(g: LineageGraph, a: argparse.Namespace) -> None:
    require_dag(g, a.dag)
    res = sorted(g.transitive_down(a.dag) if a.all else g.direct_downstream(a.dag))
    emit({"dag": a.dag, "scope": "transitive" if a.all else "direct",
          "downstream_dags": res, "count": len(res)}, a.json)


def cmd_neighbors(g: LineageGraph, a: argparse.Namespace) -> None:
    require_dag(g, a.dag)
    emit({"dag": a.dag,
          "upstream": sorted(g.direct_upstream(a.dag)),
          "downstream": sorted(g.direct_downstream(a.dag))}, a.json)


def cmd_impact(g: LineageGraph, a: argparse.Namespace) -> None:
    require_dag(g, a.dag)
    down = sorted(g.transitive_down(a.dag))
    emit({"dag": a.dag, "blast_radius_count": len(down),
          "direct_downstream": sorted(g.direct_downstream(a.dag)),
          "all_downstream": down}, a.json)


def cmd_depends(g: LineageGraph, a: argparse.Namespace) -> None:
    require_dag(g, a.dag)
    up = sorted(g.transitive_up(a.dag))
    emit({"dag": a.dag, "dependency_count": len(up),
          "direct_upstream": sorted(g.direct_upstream(a.dag)),
          "all_upstream": up}, a.json)


def cmd_path(g: LineageGraph, a: argparse.Namespace) -> None:
    require_dag(g, a.src)
    require_dag(g, a.dst)
    paths = g.shortest_paths(a.src, a.dst)
    if not paths:
        # try reverse direction as a hint
        rev = g.shortest_paths(a.dst, a.src)
        out = {"from": a.src, "to": a.dst, "paths": [],
               "note": "no upstream->downstream path found"}
        if rev:
            out["reverse_path_exists"] = True
        emit(out, a.json)
        return
    if a.json:
        emit({"from": a.src, "to": a.dst, "paths": paths}, True)
        return
    for p in paths:
        print("  " + "  ->  ".join(p))


def cmd_roots(g: LineageGraph, a: argparse.Namespace) -> None:
    # Defined DAGs that have downstream but no upstream (true pipeline entry points)
    res = sorted(n for n in g.all_nodes()
                 if not g.direct_upstream(n) and g.direct_downstream(n))
    emit({"root_dags": res, "count": len(res)}, a.json)


def cmd_leaves(g: LineageGraph, a: argparse.Namespace) -> None:
    res = sorted(n for n in g.all_nodes()
                 if g.direct_upstream(n) and not g.direct_downstream(n))
    emit({"leaf_dags": res, "count": len(res)}, a.json)


def cmd_orphans(g: LineageGraph, a: argparse.Namespace) -> None:
    connected = {e["from_dag"] for e in g.edges} | {e["to_dag"] for e in g.edges}
    res = sorted(d for d in g.dags if d not in connected)
    emit({"orphan_dags": res, "count": len(res),
          "note": "DAGs with no inter-DAG dependencies (intra-DAG only)"}, a.json)


def cmd_hubs(g: LineageGraph, a: argparse.Namespace) -> None:
    rows = []
    for n in g.all_nodes():
        up = len(g.direct_upstream(n))
        down = len(g.direct_downstream(n))
        if up + down:
            rows.append({"dag": n, "in": up, "out": down, "degree": up + down})
    rows.sort(key=lambda r: (-r["degree"], r["dag"]))
    emit(rows[: a.top], a.json)


def cmd_chains(g: LineageGraph, a: argparse.Namespace) -> None:
    chains = g.data["critical_chains"][: a.top]
    if a.json:
        emit(chains, True)
        return
    for c in chains:
        print(f"  ({c['hops']} hops)  " + "  ->  ".join(c["dags"]))
    if not chains:
        print("  (none)")


def cmd_cycles(g: LineageGraph, a: argparse.Namespace) -> None:
    cycles = g.detect_cycles()
    if a.json:
        emit({"cycles": cycles, "count": len(cycles)}, True)
        return
    if not cycles:
        print("  No cycles detected in the inter-DAG graph.")
        return
    for c in cycles:
        print("  " + "  ->  ".join(c))


def cmd_tag(g: LineageGraph, a: argparse.Namespace) -> None:
    res = sorted(d for d, v in g.dags.items()
                 if any(a.tag.lower() == t.lower() for t in v["tags"]))
    emit({"tag": a.tag, "dags": res, "count": len(res)}, a.json)


def cmd_schedule(g: LineageGraph, a: argparse.Namespace) -> None:
    rx = re.compile(a.pattern, re.I)
    matches = [{"dag": d, "schedule": v["schedule_interval"]}
               for d, v in sorted(g.dags.items())
               if v["schedule_interval"] and rx.search(str(v["schedule_interval"]))]
    emit({"pattern": a.pattern, "matches": matches, "count": len(matches)}, a.json)


def cmd_find_dag(g: LineageGraph, a: argparse.Namespace) -> None:
    rx = re.compile(a.pattern, re.I)
    res = sorted(d for d in g.dags if rx.search(d))
    emit({"pattern": a.pattern, "dags": res, "count": len(res)}, a.json)


def cmd_find_task(g: LineageGraph, a: argparse.Namespace) -> None:
    rx = re.compile(a.pattern, re.I)
    hits = []
    for d, v in sorted(g.dags.items()):
        matched = [t["task_id"] for t in v["tasks"] if rx.search(t["task_id"])]
        if matched:
            hits.append({"dag": d, "tasks": matched})
    emit({"pattern": a.pattern, "matches": hits, "count": len(hits)}, a.json)


def cmd_operator(g: LineageGraph, a: argparse.Namespace) -> None:
    name = a.name.lower()
    hits = []
    for d, v in sorted(g.dags.items()):
        matched = [t["task_id"] for t in v["tasks"]
                   if name in t["operator"].lower()]
        if matched:
            hits.append({"dag": d, "tasks": matched})
    emit({"operator": a.name, "matches": hits,
          "dag_count": len(hits),
          "task_count": sum(len(h["tasks"]) for h in hits)}, a.json)


def cmd_mechanism(g: LineageGraph, a: argparse.Namespace) -> None:
    name = a.name.lower()
    res = [e for e in g.edges if name in e["mechanism"].lower()]
    if a.json:
        emit({"mechanism": a.name, "edges": res, "count": len(res)}, True)
        return
    for e in res:
        via = e.get("via_task") or e.get("via_variable") or "?"
        print(f"  {e['from_dag']}  ->  {e['to_dag']}   [{e['mechanism']} via {via}]")
    if not res:
        print("  (none)")


def cmd_external(g: LineageGraph, a: argparse.Namespace) -> None:
    emit({"external_dags": g.external, "count": len(g.external),
          "note": "referenced via cross-DAG operators but not defined in repo"}, a.json)


def cmd_unresolved(g: LineageGraph, a: argparse.Namespace) -> None:
    refs = g.data["unresolved_references"]
    if a.json:
        emit(refs, True)
        return
    for r in refs:
        print(f"  {r['dag_id']} :: {r['via_task']} ({r['mechanism']}) -> {r['raw_expr']}")
    if not refs:
        print("  (none)")


def cmd_errors(g: LineageGraph, a: argparse.Namespace) -> None:
    emit(g.data["errors"], a.json)


def cmd_export_mermaid(g: LineageGraph, a: argparse.Namespace) -> None:
    require_dag(g, a.dag)
    # Collect neighborhood up to depth in both directions
    nodes = {a.dag}
    frontier_down = {a.dag}
    frontier_up = {a.dag}
    for _ in range(a.depth):
        nd = set().union(*(g.direct_downstream(n) for n in frontier_down)) if frontier_down else set()
        nu = set().union(*(g.direct_upstream(n) for n in frontier_up)) if frontier_up else set()
        frontier_down, frontier_up = nd - nodes, nu - nodes
        nodes |= nd | nu

    def nid(name: str) -> str:
        return "n_" + re.sub(r"\W", "_", name)

    lines = ["graph LR"]
    for n in sorted(nodes):
        shape = f'{nid(n)}["{n}"]'
        lines.append(f"  {shape}")
    for e in g.edges:
        if e["from_dag"] in nodes and e["to_dag"] in nodes:
            lines.append(f'  {nid(e["from_dag"])} -->|{e["mechanism"]}| {nid(e["to_dag"])}')
    # highlight focus node
    lines.append(f"  style {nid(a.dag)} fill:#ffd,stroke:#333,stroke-width:2px")
    print("\n".join(lines))


def cmd_export_dot(g: LineageGraph, a: argparse.Namespace) -> None:
    lines = ["digraph dag_lineage {", "  rankdir=LR;", '  node [shape=box];']
    for e in g.edges:
        lines.append(f'  "{e["from_dag"]}" -> "{e["to_dag"]}";')
    lines.append("}")
    dot = "\n".join(lines)
    if a.out:
        Path(a.out).write_text(dot, encoding="utf-8")
        print(f"DOT written to {a.out}")
    else:
        print(dot)


# --------------------------------------------------------------------------- #
# CLI wiring
# --------------------------------------------------------------------------- #

def build_parser() -> argparse.ArgumentParser:
    # Common flags usable both before AND after the sub-command.
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--file", default="dag_lineage.json", help="Lineage JSON file")
    common.add_argument("--json", action="store_true", help="Emit raw JSON output")

    p = argparse.ArgumentParser(
        description="Query the DAG lineage graph (dag_lineage.json)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
        parents=[common],
    )
    sub = p.add_subparsers(dest="command", required=True)

    def add(name: str, fn, *args):
        sp = sub.add_parser(name, parents=[common])
        for arg in args:
            sp.add_argument(*arg[0], **arg[1])
        sp.set_defaults(func=fn)
        return sp

    A = lambda *names, **kw: (names, kw)  # noqa: E731

    add("summary", cmd_summary)
    add("show", cmd_show, A("dag"))
    add("tasks", cmd_tasks, A("dag"))
    add("intra", cmd_intra, A("dag"))
    add("upstream", cmd_upstream, A("dag"), A("--all", action="store_true"))
    add("downstream", cmd_downstream, A("dag"), A("--all", action="store_true"))
    add("neighbors", cmd_neighbors, A("dag"))
    add("impact", cmd_impact, A("dag"))
    add("depends", cmd_depends, A("dag"))
    add("path", cmd_path, A("src"), A("dst"))
    add("roots", cmd_roots)
    add("leaves", cmd_leaves)
    add("orphans", cmd_orphans)
    add("hubs", cmd_hubs, A("--top", type=int, default=20))
    add("chains", cmd_chains, A("--top", type=int, default=20))
    add("cycles", cmd_cycles)
    add("tag", cmd_tag, A("tag"))
    add("schedule", cmd_schedule, A("pattern"))
    add("find-dag", cmd_find_dag, A("pattern"))
    add("find-task", cmd_find_task, A("pattern"))
    add("operator", cmd_operator, A("name"))
    add("mechanism", cmd_mechanism, A("name"))
    add("external", cmd_external)
    add("unresolved", cmd_unresolved)
    add("errors", cmd_errors)
    add("export-mermaid", cmd_export_mermaid, A("dag"), A("--depth", type=int, default=1))
    add("export-dot", cmd_export_dot, A("--out", default=None))
    return p


def main() -> None:
    args = build_parser().parse_args()
    g = LineageGraph.load(args.file)
    args.func(g, args)


if __name__ == "__main__":
    main()
