#!/usr/bin/env python3
"""Draw an Airflow DAG's task lineage from ``dag_lineage.json`` using Dagre-D3.

Reads the lineage produced by ``dag_extractor.py`` and writes a self-contained
HTML file modeled after Airflow's native graph view. On top of the intra-DAG
task graph it overlays the *external DAG family*: every upstream and downstream
DAG, drawn once, with each edge anchored to the exact task it depends on and
labeled with the mechanism that creates the dependency (ExternalTaskSensor,
TriggerDagRunOperator, or an execution-time Airflow Variable).

Examples
--------
    python tools/dag_visualizer.py process_inventory_daily            # full family
    python tools/dag_visualizer.py process_inventory_daily -u         # upstream only
    python tools/dag_visualizer.py process_inventory_daily -o out.html
"""
from __future__ import annotations

import argparse
import html
import json
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any


# --------------------------------------------------------------------------- #
# Styling
# --------------------------------------------------------------------------- #

@dataclass(frozen=True)
class NodeStyle:
    color: str
    label: str
    shape: str = "rect"


# Visual style per task "kind" (matches Airflow's operator categories).
KIND_STYLE: dict[str, NodeStyle] = {
    "databricks": NodeStyle("#ff7043", "Databricks (Spark JAR)"),
    "dbt_cloud_job": NodeStyle("#26a69a", "dbt Cloud job"),
    "sensor": NodeStyle("#42a5f5", "Sensor (wait)"),
    "trigger": NodeStyle("#ab47bc", "Trigger DAG run"),
    "python": NodeStyle("#ffca28", "Python / other"),
    "unknown": NodeStyle("#cfd8dc", "Unknown"),
    "dag": NodeStyle("#90a4ae", "External DAG", "rect"),
}

# Visual style + friendly label per cross-DAG dependency mechanism.
MECH_STYLE: dict[str, tuple[str, str]] = {
    "ExternalTaskSensor": ("#42a5f5", "waits for (sensor)"),
    "ExternalTaskMarker": ("#42a5f5", "marker"),
    "TriggerDagRunOperator": ("#ab47bc", "triggers"),
    "execution_time_variable": ("#26a69a", "via Variable"),
}

INTRA_EDGE_COLOR = "#8fb1d7"
MIXED_EDGE_COLOR = "#78909c"

# Pinned (reproducible) library versions instead of a floating "latest".
D3_SRC = "https://cdn.jsdelivr.net/npm/d3@5.16.0/dist/d3.min.js"
DAGRE_SRC = "https://cdn.jsdelivr.net/npm/dagre-d3@0.6.4/dist/dagre-d3.min.js"


def task_kind(task: dict) -> str:
    """Classify a task into one of the KIND_STYLE buckets."""
    action = task.get("action") or {}
    atype = action.get("type")
    if atype == "databricks":
        return "databricks"
    if atype == "dbt_cloud_job":
        return "dbt_cloud_job"
    operator = (task.get("operator") or "").lower()
    if "sensor" in operator:
        return "sensor"
    if "triggerdagrun" in operator:
        return "trigger"
    if operator:
        return "python"
    return "unknown"


# --------------------------------------------------------------------------- #
# Loading
# --------------------------------------------------------------------------- #

def _default_json_path() -> str:
    """Locate dag_lineage.json relative to the script or the repo root."""
    here = Path(__file__).resolve().parent
    for candidate in (here / "dag_lineage.json", here.parent / "dag_lineage.json"):
        if candidate.exists():
            return str(candidate)
    return "dag_lineage.json"


def load_lineage(path: str) -> dict[str, Any]:
    """Load and validate the lineage document, exiting cleanly on failure."""
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
    except FileNotFoundError:
        sys.exit(f"ERROR: lineage file not found: {path}")
    except json.JSONDecodeError as exc:
        sys.exit(f"ERROR: could not parse lineage JSON ({path}): {exc}")
    if not isinstance(data, dict) or "dags" not in data:
        sys.exit(f"ERROR: '{path}' is not a valid lineage document (missing 'dags').")
    return data


# --------------------------------------------------------------------------- #
# Graph model
# --------------------------------------------------------------------------- #

def _esc(value: Any) -> str:
    """HTML-escape a value for safe injection into tooltip markup."""
    return html.escape(str(value if value is not None else "-"))


def _task_tooltip(task: dict, kind: str) -> str:
    lines = [
        f"<b>Task:</b> {_esc(task.get('task_id'))}",
        f"<b>Operator:</b> {_esc(task.get('operator'))}",
        f"<b>Kind:</b> {_esc(KIND_STYLE[kind].label)}",
    ]
    action = task.get("action") or {}
    if action:
        lines.append(f"<b>Action:</b> {_esc(action.get('type'))}")
        if action.get("main_class"):
            lines.append(f"<b>Main class:</b> {_esc(action.get('main_class'))}")
        if action.get("jar"):
            lines.append(f"<b>Jar:</b> {_esc(action.get('jar'))}")
        if action.get("job_id"):
            lines.append(f"<b>dbt job:</b> {_esc(action.get('job_id'))}")
    if task.get("is_cross_dag"):
        lines.append("<b>Cross-DAG:</b> yes")
    return "<br>".join(lines)


def _ext_tooltip(name: str, info: dict[str, Any]) -> str:
    direction = " &amp; ".join(sorted(info["dir"]))
    lines = [
        f"<b>External DAG:</b> {_esc(name)}",
        f"<b>Direction:</b> {_esc(direction)}",
    ]
    mechs = sorted(MECH_STYLE.get(m, (None, m))[1] for m in info["mechs"])
    if mechs:
        lines.append(f"<b>Mechanism:</b> {_esc(', '.join(mechs))}")
    if info["tasks"]:
        lines.append(f"<b>Connects via task:</b> {_esc(', '.join(sorted(info['tasks'])))}")
    if info["vars"]:
        lines.append(f"<b>Variable(s):</b> {_esc(', '.join(sorted(info['vars'])))}")
    return "<br>".join(lines)


def build_graph(entry: dict, show_up: bool, show_down: bool) -> tuple[list[dict], list[dict]]:
    """Build the node/edge lists for one DAG plus its external family.

    Edges are aggregated per (source, target): an external DAG reached through
    several mechanisms yields a single edge whose label lists them all. A
    precise (task-anchored) edge always wins over a dag-level (dashed) one.
    """
    tasks = entry.get("tasks", [])
    task_ids = {t["task_id"] for t in tasks}

    nodes: list[dict] = []
    node_ids: set[str] = set()

    for t in tasks:
        tid = t["task_id"]
        kind = task_kind(t)
        nodes.append({
            "id": tid,
            "label": _sanitize_dagre_label(tid),
            "color": KIND_STYLE[kind].color,
            "shape": "rect",
            "tooltip": _task_tooltip(t, kind),
        })
        node_ids.add(tid)

    # (source, target) -> {"mechs": set, "dashed": bool}
    edge_map: dict[tuple[str, str], dict[str, Any]] = {}

    def add_edge(src: str, tgt: str, mech: str | None, dashed: bool) -> None:
        meta = edge_map.setdefault((src, tgt), {"mechs": set(), "dashed": dashed})
        if mech:
            meta["mechs"].add(mech)
        # A solid (precise) edge overrides a dashed (dag-level) one.
        meta["dashed"] = meta["dashed"] and dashed

    intra = entry.get("intra_dag_lineage", [])
    for e in intra:
        u, d = e.get("upstream"), e.get("downstream")
        if u and d:
            add_edge(u, d, None, False)

    has_in = {e["downstream"] for e in intra if e.get("downstream")}
    has_out = {e["upstream"] for e in intra if e.get("upstream")}
    roots = sorted(tid for tid in task_ids if tid not in has_in) or sorted(task_ids)
    leaves = sorted(tid for tid in task_ids if tid not in has_out) or sorted(task_ids)

    dep = entry.get("inter_dag_dependencies", {})
    ext: dict[str, dict[str, Any]] = {}

    def reg_ext(name: str, direction: str, mech: str | None,
                var: str | None, anchor: str | None) -> None:
        info = ext.setdefault(name, {"dir": set(), "mechs": set(), "vars": set(), "tasks": set()})
        info["dir"].add(direction)
        if mech:
            info["mechs"].add(mech)
        if var:
            info["vars"].add(var)
        if anchor:
            info["tasks"].add(anchor)

    if show_up:
        for e in dep.get("upstream_dags", []):
            name = e.get("from_dag")
            if not name:
                continue
            eid = f"dag::{name}"
            mech, var = e.get("mechanism"), e.get("via_variable")
            via, frm = e.get("via_task"), e.get("from_task")
            anchor = via if via in task_ids else (frm if frm in task_ids else None)
            if anchor:
                add_edge(eid, anchor, mech, False)
            else:  # dag-level gate (trigger / variable): blocks the DAG start
                for r in roots:
                    add_edge(eid, r, mech, True)
            reg_ext(name, "upstream", mech, var, anchor)

    if show_down:
        for e in dep.get("downstream_dags", []):
            name = e.get("to_dag")
            if not name:
                continue
            eid = f"dag::{name}"
            mech, var = e.get("mechanism"), e.get("via_variable")
            via, frm = e.get("via_task"), e.get("from_task")
            anchor = frm if frm in task_ids else (via if via in task_ids else None)
            if anchor:
                add_edge(anchor, eid, mech, False)
            else:  # dag-level: the whole DAG completing unblocks the consumer
                for lf in leaves:
                    add_edge(lf, eid, mech, True)
            reg_ext(name, "downstream", mech, var, anchor)

    for name, info in sorted(ext.items()):
        eid = f"dag::{name}"
        if eid in node_ids:
            continue
        nodes.append({
            "id": eid,
            "label": _sanitize_dagre_label(f"DAG\n{name}"),
            "color": KIND_STYLE["dag"].color,
            "shape": "rect",
            "tooltip": _ext_tooltip(name, info),
        })
        node_ids.add(eid)

    edges: list[dict] = []
    for (src, tgt), meta in edge_map.items():
        # Skip edges referencing nodes that don't exist (e.g. unresolved loop
        # variables from the extractor) — dagre-d3 crashes on dangling edges.
        if src not in node_ids or tgt not in node_ids:
            continue
        mechs = meta["mechs"]
        if not mechs:
            color, label = INTRA_EDGE_COLOR, ""
        elif len(mechs) == 1:
            mech = next(iter(mechs))
            color, label = MECH_STYLE.get(mech, (MIXED_EDGE_COLOR, mech))
        else:
            color = MIXED_EDGE_COLOR
            label = ", ".join(sorted(MECH_STYLE.get(m, (None, m))[1] for m in mechs))
        edges.append({
            "source": src, "target": tgt,
            "label": label, "color": color, "dashed": meta["dashed"],
        })
    return nodes, edges


# --------------------------------------------------------------------------- #
# Rendering
# --------------------------------------------------------------------------- #

def _legend_html() -> str:
    chips = []
    for kind in ("databricks", "dbt_cloud_job", "sensor", "trigger", "python", "dag"):
        st = KIND_STYLE[kind]
        shape = "border-radius:50%;" if st.shape == "ellipse" else "border-radius:3px;"
        chips.append(
            f'<span class="chip"><span class="swatch" style="background:{st.color};{shape}"></span>'
            f"{_esc(st.label)}</span>"
        )
    for mech, (color, label) in MECH_STYLE.items():
        chips.append(
            f'<span class="chip"><span class="line" style="background:{color};"></span>'
            f"{_esc(label)}</span>"
        )
    chips.append(
        '<span class="chip"><span class="line dashed"></span>dag-level gate</span>'
    )
    return "".join(chips)


def _js_json(obj: Any) -> str:
    """Serialize to JSON safe to embed inside a <script> element."""
    return json.dumps(obj).replace("</", "<\\/")


def _sanitize_dagre_label(label: str) -> str:
    """Escape curly braces which dagre-d3 treats as record label delimiters."""
    return label.replace("{", "\\{").replace("}", "\\}")


def render_html(dag_id: str, entry: dict, nodes: list[dict], edges: list[dict]) -> str:
    n_up = len(entry.get("inter_dag_dependencies", {}).get("upstream_dags", []))
    n_down = len(entry.get("inter_dag_dependencies", {}).get("downstream_dags", []))
    ext_up = len({e["from_dag"] for e in entry.get("inter_dag_dependencies", {}).get("upstream_dags", []) if e.get("from_dag")})
    ext_down = len({e["to_dag"] for e in entry.get("inter_dag_dependencies", {}).get("downstream_dags", []) if e.get("to_dag")})
    subtitle = (
        f"{entry.get('task_count', len(entry.get('tasks', [])))} tasks &middot; "
        f"{len(entry.get('intra_dag_lineage', []))} task edges &middot; "
        f"{ext_up} upstream DAGs ({n_up} links) &middot; "
        f"{ext_down} downstream DAGs ({n_down} links) &middot; "
        f"schedule {_esc(entry.get('schedule_interval') or '-')}"
    )
    return HTML_TEMPLATE.format(
        d3_src=D3_SRC,
        dagre_src=DAGRE_SRC,
        title=_esc(dag_id),
        subtitle=subtitle,
        legend=_legend_html(),
        nodes=_js_json(nodes),
        edges=_js_json(edges),
    )


HTML_TEMPLATE = """<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <title>DAG Lineage &mdash; {title}</title>
  <script src="{d3_src}"></script>
  <script src="{dagre_src}"></script>
  <style>
    body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; background: #fafafa; margin: 0; padding: 0; }}
    header {{ padding: 12px 24px; background: #fff; border-bottom: 1px solid #e2e8f0; box-shadow: 0 1px 2px rgba(0,0,0,0.05); }}
    h1 {{ margin: 0; font-size: 20px; font-weight: 600; color: #1a202c; }}
    .subtitle {{ margin-top: 4px; font-size: 12px; color: #718096; }}
    .legend {{ display: flex; flex-wrap: wrap; gap: 14px; padding: 10px 24px; background: #fff; border-bottom: 1px solid #e2e8f0; font-size: 12px; color: #2d3748; }}
    .chip {{ display: inline-flex; align-items: center; gap: 6px; }}
    .swatch {{ width: 13px; height: 13px; display: inline-block; border: 1px solid #4a5568; }}
    .line {{ width: 20px; height: 3px; display: inline-block; border-radius: 2px; }}
    .line.dashed {{ background: repeating-linear-gradient(90deg, #78909c 0 4px, transparent 4px 8px); height: 3px; }}
    svg {{ border: 1px solid #e2e8f0; background: white; margin: 20px auto; display: block; border-radius: 8px; box-shadow: 0 4px 6px rgba(0,0,0,0.05); }}

    .node rect, .node ellipse {{ stroke: #4a5568; fill: #fff; stroke-width: 1px; }}
    .node:hover rect, .node:hover ellipse {{ stroke-width: 2px; filter: brightness(0.9); cursor: pointer; }}
    .node text {{ font-weight: 500; font-size: 13px; fill: #1a202c; }}
    .edgePath path {{ fill: none; opacity: 0.85; }}
    .edgeLabel text {{ fill: #4a5568; font-size: 11px; }}

    .tooltip {{
      position: absolute; text-align: left; padding: 10px; font: 12px monospace; line-height: 1.5;
      background: rgba(45, 55, 72, 0.96); color: #e2e8f0; border: 0; border-radius: 6px;
      pointer-events: none; opacity: 0; z-index: 10; min-width: 240px; max-width: 480px;
      box-shadow: 0 4px 12px rgba(0,0,0,0.15); word-break: break-word;
    }}
    .tooltip b {{ color: #fed7aa; }}
  </style>
</head>
<body>
  <header>
    <h1>{title}</h1>
    <div class="subtitle">{subtitle}</div>
  </header>
  <div class="legend">{legend}</div>
  <div id="tooltip" class="tooltip"></div>
  <svg width="100%" height="820"><g/></svg>

  <script>
    var g = new dagreD3.graphlib.Graph().setGraph({{
      rankdir: 'LR', edgesep: 30, ranksep: 110, nodesep: 35, marginx: 40, marginy: 40
    }});

    var nodes = {nodes};
    var edges = {edges};

    nodes.forEach(function(n) {{
      g.setNode(n.id, {{
        label: n.label,
        shape: n.shape || 'rect',
        rx: 5, ry: 5,
        style: "fill: " + n.color + ";",
        description: n.tooltip
      }});
    }});

    edges.forEach(function(e) {{
      g.setEdge(e.source, e.target, {{
        label: e.label || "",
        labelStyle: "font-size:11px; fill:#4a5568;",
        curve: d3.curveBasis,
        style: "stroke:" + e.color + "; stroke-width:2px; fill:none;" + (e.dashed ? " stroke-dasharray:5,4;" : ""),
        arrowhead: 'vee',
        arrowheadStyle: "fill:" + e.color + ";"
      }});
    }});

    var svg = d3.select("svg");
    var inner = svg.select("g");
    var render = new dagreD3.render();

    var zoom = d3.zoom().on("zoom", function() {{ inner.attr("transform", d3.event.transform); }});
    svg.call(zoom);
    render(inner, g);
    svg.call(zoom.transform, d3.zoomIdentity.translate(20, 20).scale(0.85));

    var tooltip = d3.select("#tooltip");
    inner.selectAll("g.node")
      .on("mouseover", function(v) {{
        tooltip.transition().duration(200).style("opacity", .95);
        tooltip.html(g.node(v).description)
               .style("left", (d3.event.pageX + 15) + "px")
               .style("top", (d3.event.pageY - 28) + "px");
      }})
      .on("mouseout", function() {{
        tooltip.transition().duration(400).style("opacity", 0);
      }});
  </script>
</body>
</html>
"""


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #

def main() -> None:
    p = argparse.ArgumentParser(
        description="Render an Airflow-style graph of a DAG and its external DAG family.")
    p.add_argument("dag_id", help="the exact dag_id to render")
    p.add_argument("-j", "--json", default=None, help="path to dag_lineage.json")
    p.add_argument("-u", "--upstream", action="store_true", help="include upstream DAGs only")
    p.add_argument("-d", "--downstream", action="store_true", help="include downstream DAGs only")
    p.add_argument("-n", "--neighbors", action="store_true",
                   help="include both upstream and downstream DAGs (default)")
    p.add_argument("-o", "--output", default=None, help="write HTML here instead of stdout")
    args = p.parse_args()

    data = load_lineage(args.json or _default_json_path())
    dags = data.get("dags", {})
    if args.dag_id not in dags:
        sys.exit(f"ERROR: DAG '{args.dag_id}' not found in lineage.")
    entry = dags[args.dag_id]

    # Default (no scope flag) shows the whole family: upstream + downstream.
    explicit = args.upstream or args.downstream or args.neighbors
    show_up = args.upstream or args.neighbors or not explicit
    show_down = args.downstream or args.neighbors or not explicit

    nodes, edges = build_graph(entry, show_up, show_down)
    html_out = render_html(args.dag_id, entry, nodes, edges)

    # Store all outputs in a specific folder under the dag_name
    out_dir = Path("output") / args.dag_id
    out_dir.mkdir(parents=True, exist_ok=True)
    
    if args.output:
        out_file = out_dir / Path(args.output).name
    else:
        out_file = out_dir / f"{args.dag_id}.html"

    out_file.write_text(html_out, encoding="utf-8")
    print(f"Wrote {out_file} ({len(nodes)} nodes, {len(edges)} edges)", file=sys.stderr)


if __name__ == "__main__":
    main()
