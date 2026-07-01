# DAG Inspection & Lineage Tools Guide

This guide is designed for the Data & Analytics Engineering team at Foot Locker to help you statically inspect, query, and visualize Apache Airflow DAG structures, task actions (Databricks JAR/Notebook, dbt jobs), and cross-DAG dependencies.

All tools are located inside the `tools/` directory.

---

## 🏛️ Tool Overview & Flow

The codebase works in a three-stage pipeline to inspect the Airflow ecosystem without running an Airflow server:

```mermaid
graph TD
    A[dags/*.py] -->|1. Extract| B(tools/dag_extractor.py)
    C[variables/*.json] -->|Read Variable JSON| B
    B -->|Produces| D[tools/dag_lineage.json]
    D -->|2. Query CLI| E(tools/dag_query.py)
    D -->|3. Visualize HTML| F(tools/dag_visualizer.py)
    F -->|Saves| G[output/&lt;dag_id&gt;/&lt;dag_id&gt;.html]
```

1. **Extraction**: `dag_extractor.py` statically parses ASTs and compiles metadata into `dag_lineage.json`.
2. **Querying**: `dag_query.py` acts as a fast command-line analyzer to query blast radius, cycles, tags, or paths.
3. **Visualization**: `dag_visualizer.py` generates interactive D3/Dagre HTML dependency charts organized into dedicated folders.

---

## 1. Lineage Extractor (`dag_extractor.py`)

Statically parses every Airflow DAG file using Python Abstract Syntax Trees (AST) to construct a complete, re-drawable lineage graph.

### What it extracts:
- **DAG Skeletons**: Tasks, operators, and task-to-task execution flow (`>>`, `<<`, `set_downstream`, `chain()`, etc.).
- **Task Actions**: Spark JAR files, Main Classes, Job Params for Databricks tasks, and Job IDs for dbt Cloud jobs.
- **Cross-DAG Lineage**: Inter-DAG coordinates mapped from `ExternalTaskSensor`, `TriggerDagRunOperator`, and shared execution time Variables tracked under `variables/*.json`.

### Commands
```bash
# Standard extraction (writes tools/dag_lineage.json)
python tools/dag_extractor.py

# Custom directory or output pathways
python tools/dag_extractor.py --dag-dir dags/ --var-dir variables/ --output tools/dag_lineage.json

# Only output files silently (no stdout tables)
python tools/dag_extractor.py --quiet
```

---

## 2. Lineage Query CLI (`dag_query.py`)

A rich CLI providing instant graph-theoretic stats, search interfaces, shortest path finders, and blast radius analyses on `tools/dag_lineage.json`.

### General CLI usage:
```bash
# Summary list of parsed DAGs, tasks, and lineage sizes
python tools/dag_query.py summary

# Detail check of a specific DAG, its tasks, and direct upstream/downstream links
python tools/dag_query.py show process_inventory_daily
```

### Impact & Blast Radius Queries (Critical for Migration & Deployment)
```bash
# See ALL direct + transitive downstream DAGs impacted by a change to a DAG (blast radius)
python tools/dag_query.py impact process_inventory_daily

# See ALL direct + transitive upstream DAGs this DAG depends on (critical path)
python tools/dag_query.py depends process_inventory_daily

# Trace the sequence of dependencies connecting two DAGs
python tools/dag_query.py path ingestion_adobe_hourly_us process_inventory_daily
```

### Structural Auditing Commands
```bash
# Find pipelines that are entry points (no upstream DAGs)
python tools/dag_query.py roots

# Find pipeline terminal endpoints (no downstream DAGs)
python tools/dag_query.py leaves

# Pinpoint cycles in the cross-DAG dependencies (should be empty for DAGs)
python tools/dag_query.py cycles

# Discover most-connected pipeline "hubs" (top in+out degree)
python tools/dag_query.py hubs --top 10
```

### Filtering & Finding Scripts
```bash
# Search for DAGs whose IDs match a regex/substring
python tools/dag_query.py find-dag "daily"

# Search for any DAG containing a task whose ID matches a substring
python tools/dag_query.py find-task "slack"

# Find all DAGs or tasks utilizing a specific Operator (e.g., DatabricksSubmitRunOperator)
python tools/dag_query.py operator "DatabricksSubmitRunOperator"
```

---

## 3. DAG Interactive Visualizer (`dag_visualizer.py`)

Translates the lineage data into a rich, self-contained HTML page modeled on Airflow's native graph view. It overlays the *external DAG family* on top of standard intra-DAG dependencies.

### Features:
- Fully interactive (zooms, pans, and hovers show detailed task tooltips).
- Automatically aggregates and anchors cross-DAG triggers and sensors to the precise tasks initiating them.
- **Dedicated Folders**: Saves everything in a clean structure under `output/<dag_name>/`.

### Commands
```bash
# Render full context family (both upstream and downstream neighbors)
python tools/dag_visualizer.py process_inventory_daily
# Saves rendering to: output/process_inventory_daily/process_inventory_daily.html

# Render upstream-only connections
python tools/dag_visualizer.py process_inventory_daily -u
# Saves rendering to: output/process_inventory_daily/process_inventory_daily.html

# Render with a customized output filename inside the DAG's folder structure
python tools/dag_visualizer.py process_inventory_daily -o graph.html
# Saves rendering to: output/process_inventory_daily/graph.html
```

---

## 🔑 Quick Reference: Visual Legend

In the visual graphs:
- **Databricks Orange Swatch** (`#ff7043`): Databricks / Spark tasks.
- **dbt Green Swatch** (`#26a69a`): dbt transformations.
- **Sensor Blue Swatch** (`#42a5f5`): Waiting sensors (`ExternalTaskSensor`).
- **Trigger Purple Swatch** (`#ab47bc`): Trigger operators (`TriggerDagRunOperator`).
- **Dashed Edge**: DAG-level dependency blocks (affects scheduling sequence, not individual tasks).
- **Solid Edge**: Dedicated, task-anchored dependency block.
