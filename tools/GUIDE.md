# DAG Lineage Tools — Quick Guide

All tools live in `tools/`. Run from that directory.

---

## Setup (one-time)

```bash
# Extract lineage from DAG files (produces dag_lineage.json)
python dag_extractor.py
```

---

## Query CLI (`dag_query.py`)

### Explore a DAG

| Command | What it does |
|---------|--------------|
| `python dag_query.py show <dag>` | Full info: tasks, schedule, upstream/downstream |
| `python dag_query.py tasks <dag>` | List tasks and operators |
| `python dag_query.py intra <dag>` | Task-to-task execution order |

### Trace dependencies

| Command | What it does |
|---------|--------------|
| `python dag_query.py upstream <dag> --all` | Everything this DAG waits for (transitive) |
| `python dag_query.py downstream <dag> --all` | Everything triggered after this DAG (transitive) |
| `python dag_query.py impact <dag>` | Blast radius — all downstream DAGs affected |
| `python dag_query.py depends <dag>` | Full dependency chain upstream |
| `python dag_query.py path <from> <to>` | Shortest route between two DAGs |

### See the big picture

| Command | What it does |
|---------|--------------|
| `python dag_query.py ecosystem` | **Full ecosystem** — all families, lineage trees, edges |
| `python dag_query.py ecosystem --no-orphans` | Same but skip isolated DAGs |
| `python dag_query.py ecosystem --no-edges` | Same but skip edge detail list |
| `python dag_query.py summary` | High-level stats (counts, chains) |
| `python dag_query.py roots` | Pipeline entry points (no upstream) |
| `python dag_query.py leaves` | Pipeline terminals (no downstream) |
| `python dag_query.py orphans` | DAGs with zero inter-DAG links |
| `python dag_query.py hubs --top 10` | Most-connected DAGs |
| `python dag_query.py chains --top 10` | Longest dependency chains |
| `python dag_query.py cycles` | Detect circular dependencies |

### Search & filter

| Command | What it does |
|---------|--------------|
| `python dag_query.py find-dag <pattern>` | DAGs matching a name pattern |
| `python dag_query.py find-task <pattern>` | DAGs containing a matching task |
| `python dag_query.py operator <name>` | DAGs using a specific operator DatabricksSubmitRunOperator |
| `python dag_query.py tag <tag>` | DAGs with a given tag |
| `python dag_query.py schedule <pattern>` | DAGs matching a schedule pattern |
| `python dag_query.py mechanism <name>` | Edges by type (ExternalTaskSensor, etc.) |

### Other

| Command | What it does |
|---------|--------------|
| `python dag_query.py external` | DAGs referenced but not in repo |
| `python dag_query.py unresolved` | Cross-DAG refs with dynamic IDs |
| `python dag_query.py errors` | Files that failed to parse |
| `python dag_query.py export-mermaid <dag> --depth 2` | Mermaid diagram of neighborhood |
| `python dag_query.py export-dot --out graph.dot` | Graphviz DOT of all edges |

> Add `--json` to any command for machine-readable output.

---

## Visualizer (`dag_visualizer.py`)

### Single DAG view

```bash
# Full family (upstream + downstream)
python dag_visualizer.py process_inventory_daily -o

# Upstream only
python dag_visualizer.py process_inventory_daily -u -o

# Downstream only
python dag_visualizer.py process_inventory_daily -d -o
```

Output goes to `output/<dag_id>/<dag_id>.html`. Add `-o` to auto-open in browser.

### Ecosystem view (all DAGs)

```bash
# Render complete ecosystem — all DAGs, all families, all edges
python dag_visualizer.py --ecosystem -o
```

Output: `output/_ecosystem/ecosystem.html`

Features: family filter dropdown, live search, zoom/pan, hover tooltips with schedule & connection counts.

---

## Color legend (in visualizations)

| Color | Meaning |
|-------|---------|
| Orange | Databricks / Spark |
| Teal | dbt Cloud |
| Blue | Sensors (wait) |
| Purple | Trigger DAG run |
| Yellow | Python / other |
| Grey | External DAG |

Edge styles: **solid** = task-anchored dependency, **dashed** = DAG-level gate.
