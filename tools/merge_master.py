"""Merge manual working sheets into the master pipeline workbook.

Repo source of truth = 'Pipeline mapping 2' (pm2): full 2974-task coverage from the
bug-fixed dag_extractor + Locate_N_Clone, carrying repo/confidence/status. Validated to
agree with the teammate's manual IngestionDags-2 links on 678/678 overlapping tasks, so
the redundant id2 scala-repo columns are intentionally NOT carried.

Joins (master rows are the spine and are never modified; only new columns are added):
  - Extra Dags        -> 'Airflow Overview'            key = dag_id
  - Pipeline mapping 2 -> 'Databricks_Tasks_Overview'   key = (dag_id, task_id)
  - IngestionDags-2    -> 'Databricks_Tasks_Overview'   key = (dag_id, task_id)
  - IngestionDags-1    -> 'Databricks_Tasks_Overview'   key = (DAG, Task)
External stage mappings is carried as a reference (dimension) sheet, not joined.
Column names use one flat snake_case convention (no source prefixes). 'Merge Legend'
documents every added column and its origin.

Output is a new file; Master_Sheet_Pipelines.xlsx is never modified.
"""
import os
import openpyxl

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(ROOT, "output", "Currently_working_on.xlsx")
MASTER = os.path.join(ROOT, "output", "Master_Sheet_Pipelines.xlsx")
OUT = os.path.join(ROOT, "output", "Master_Sheet_Pipelines_MERGED.xlsx")


def clean(v):
    if v is None:
        return None
    if isinstance(v, str):
        s = v.strip()
        return None if s in ("", "#N/A", "#n/a", "N/A") else s
    return v


def load_sheet(wb, name):
    """(headers, rows) with header width = contiguous non-empty header run.

    Trims phantom columns (e.g. IngestionDags-2's inflated dimension and its
    unnamed #N/A junk column) without touching real data.
    """
    ws = wb[name]
    headers, rows = None, []
    for i, r in enumerate(ws.iter_rows(values_only=True)):
        if i == 0:
            width = 0
            for h in r:
                if h in (None, ""):
                    break
                width += 1
            headers = [str(r[c]).strip() for c in range(width)]
            continue
        rows.append([r[c] if c < len(r) else None for c in range(len(headers))])
    return headers, rows


def build_lookup(headers, rows, key_cols, want_cols):
    """key -> {out_name: value}; duplicate keys folded by first-non-empty per field."""
    im = {h: i for i, h in enumerate(headers)}
    kidx = [im[k] for k in key_cols]
    out, dup = {}, 0
    for row in rows:
        key = tuple(clean(row[i]) for i in kidx)
        if all(k is None for k in key):
            continue
        rec = out.get(key)
        if rec is None:
            rec = {}
            out[key] = rec
        else:
            dup += 1
        for src, dst in want_cols.items():
            if src not in im:
                continue
            val = clean(row[im[src]])
            if val is not None and rec.get(dst) in (None, ""):
                rec[dst] = val
    return out, dup


# ---------------------------------------------------------------- load sources
srcwb = openpyxl.load_workbook(SRC, read_only=True, data_only=True)

ed_h, ed_r = load_sheet(srcwb, "Extra Dags")
extra_dags, ed_dup = build_lookup(ed_h, ed_r, ["dag_id"], {
    "State": "state", "category": "category", "task_count": "task_count",
})

pm2_h, pm2_r = load_sheet(srcwb, "Pipeline mapping 2")
pm2, pm2_dup = build_lookup(pm2_h, pm2_r, ["dag_id", "task_id"], {
    "Repo": "repo", "Repo Link": "repo_link",
    "Confidence": "repo_confidence", "Status": "repo_status",
})

id2_h, id2_r = load_sheet(srcwb, "IngestionDags-2")
id2, id2_dup = build_lookup(id2_h, id2_r, ["dag_id", "task_id"], {
    "Source Path": "source_path", "Archivepath": "archive_path",
    "Tag(Eur/NA)": "region_tag", "Inventory": "inventory",
    "sf_databases": "sf_databases", "sf_schemas": "sf_schemas", "sf_scopes": "sf_scopes",
})

id1_h, id1_r = load_sheet(srcwb, "IngestionDags-1")
id1, id1_dup = build_lookup(id1_h, id1_r, ["DAG", "Task"], {
    "SourcePath": "landing_source_path", "External stage": "external_stage",
    "Externaltable": "external_table", "FILE_FORMAT_TYPE": "file_format",
    "QA Result": "ingestion_qa", "Comments": "comments", "Updated by": "updated_by",
})

# External stage mappings: dimension table (Externaltable idx0, External stage idx5)
es_ws = srcwb["External stage mappings"]
es_rows = []
for r in es_ws.iter_rows(values_only=True):
    et = clean(r[0]) if len(r) > 0 else None
    stg = clean(r[5]) if len(r) > 5 else None
    if et is None and stg is None:
        continue
    es_rows.append((et, stg))
srcwb.close()

# ---------------------------------------------------- column plans (final names)
DAG_COLS = ["state", "category", "task_count"]
TASK_COLS = [
    "repo", "repo_link", "repo_confidence", "repo_status",
    "source_path", "archive_path", "region_tag", "inventory",
    "sf_databases", "sf_schemas", "sf_scopes",
    "landing_source_path", "external_stage", "external_table",
    "file_format", "ingestion_qa", "comments", "updated_by",
]

# ------------------------------------------------------------- enrich the master
mwb = openpyxl.load_workbook(MASTER)


def header_index(ws):
    return {ws.cell(row=1, column=c).value: c for c in range(1, ws.max_column + 1)}


# ---- Airflow Overview (DAG-level)
aw = mwb["Airflow Overview"]
aw_hi = header_index(aw)
start = aw.max_column + 1
for j, name in enumerate(DAG_COLS):
    aw.cell(row=1, column=start + j, value=name)
dag_col = aw_hi["dag_id"]
dag_cov = 0
for row in range(2, aw.max_row + 1):
    rec = extra_dags.get((clean(aw.cell(row=row, column=dag_col).value),))
    if not rec:
        continue
    dag_cov += 1
    for j, name in enumerate(DAG_COLS):
        if name in rec:
            aw.cell(row=row, column=start + j, value=rec[name])

# ---- Databricks_Tasks_Overview (task-level)
tw = mwb["Databricks_Tasks_Overview"]
tw_hi = header_index(tw)
tstart = tw.max_column + 1
for j, name in enumerate(TASK_COLS):
    tw.cell(row=1, column=tstart + j, value=name)
dcol, tcol = tw_hi["dag_id"], tw_hi["task_id"]
cov = {c: 0 for c in ("pm2", "id2", "id1")}
for row in range(2, tw.max_row + 1):
    key = (clean(tw.cell(row=row, column=dcol).value),
           clean(tw.cell(row=row, column=tcol).value))
    merged = {}
    if key in pm2:
        merged.update(pm2[key]); cov["pm2"] += 1
    if key in id2:
        merged.update(id2[key]); cov["id2"] += 1
    if key in id1:
        merged.update(id1[key]); cov["id1"] += 1
    for j, name in enumerate(TASK_COLS):
        if name in merged:
            tw.cell(row=row, column=tstart + j, value=merged[name])

# ---- reference sheet: External stage mappings
if "External stage mappings" in mwb.sheetnames:
    del mwb["External stage mappings"]
esw = mwb.create_sheet("External stage mappings")
esw.append(["external_table", "external_stage"])
for et, stg in es_rows:
    esw.append([et, stg])

# ---- Merge Legend sheet
if "Merge Legend" in mwb.sheetnames:
    del mwb["Merge Legend"]
lg = mwb.create_sheet("Merge Legend")
lg.append(["Column", "Target sheet", "Source sheet", "Source column", "Join key"])
legend = [
    ("state", "Airflow Overview", "Extra Dags", "State", "dag_id"),
    ("category", "Airflow Overview", "Extra Dags", "category", "dag_id"),
    ("task_count", "Airflow Overview", "Extra Dags", "task_count", "dag_id"),
    ("repo", "Databricks_Tasks_Overview", "Pipeline mapping 2", "Repo", "dag_id+task_id"),
    ("repo_link", "Databricks_Tasks_Overview", "Pipeline mapping 2", "Repo Link", "dag_id+task_id"),
    ("repo_confidence", "Databricks_Tasks_Overview", "Pipeline mapping 2", "Confidence", "dag_id+task_id"),
    ("repo_status", "Databricks_Tasks_Overview", "Pipeline mapping 2", "Status", "dag_id+task_id"),
    ("source_path", "Databricks_Tasks_Overview", "IngestionDags-2", "Source Path", "dag_id+task_id"),
    ("archive_path", "Databricks_Tasks_Overview", "IngestionDags-2", "Archivepath", "dag_id+task_id"),
    ("region_tag", "Databricks_Tasks_Overview", "IngestionDags-2", "Tag(Eur/NA)", "dag_id+task_id"),
    ("inventory", "Databricks_Tasks_Overview", "IngestionDags-2", "Inventory", "dag_id+task_id"),
    ("sf_databases", "Databricks_Tasks_Overview", "IngestionDags-2", "sf_databases", "dag_id+task_id"),
    ("sf_schemas", "Databricks_Tasks_Overview", "IngestionDags-2", "sf_schemas", "dag_id+task_id"),
    ("sf_scopes", "Databricks_Tasks_Overview", "IngestionDags-2", "sf_scopes", "dag_id+task_id"),
    ("landing_source_path", "Databricks_Tasks_Overview", "IngestionDags-1", "SourcePath", "DAG+Task"),
    ("external_stage", "Databricks_Tasks_Overview", "IngestionDags-1", "External stage", "DAG+Task"),
    ("external_table", "Databricks_Tasks_Overview", "IngestionDags-1", "Externaltable", "DAG+Task"),
    ("file_format", "Databricks_Tasks_Overview", "IngestionDags-1", "FILE_FORMAT_TYPE", "DAG+Task"),
    ("ingestion_qa", "Databricks_Tasks_Overview", "IngestionDags-1", "QA Result", "DAG+Task"),
    ("comments", "Databricks_Tasks_Overview", "IngestionDags-1", "Comments", "DAG+Task"),
    ("updated_by", "Databricks_Tasks_Overview", "IngestionDags-1", "Updated by", "DAG+Task"),
]
for r in legend:
    lg.append(list(r))
lg.append([])
lg.append(["--- Notes ---"])
lg.append(["Repo source", "Pipeline mapping 2 (pm2): full coverage; 678/678 agreement with IngestionDags-2 scala repos"])
lg.append(["Dropped as redundant", "id2 scala_repo_from_class/jar, scala_class_file (superseded by pm2), repo_agreement"])
lg.append([])
lg.append(["--- Merge stats ---"])
lg.append(["Airflow Overview rows", aw.max_row - 1])
lg.append(["  enriched from Extra Dags", dag_cov])
lg.append(["Databricks_Tasks_Overview rows", tw.max_row - 1])
lg.append(["  matched to Pipeline mapping 2", cov["pm2"]])
lg.append(["  matched to IngestionDags-2", cov["id2"]])
lg.append(["  matched to IngestionDags-1", cov["id1"]])
lg.append(["duplicate source keys folded (pm2/id2/id1/extra)",
           f"{pm2_dup}/{id2_dup}/{id1_dup}/{ed_dup}"])

mwb.save(OUT)

print("WROTE", OUT)
print(f"Airflow Overview: {aw.max_row-1} rows, {dag_cov} enriched from Extra Dags")
print(f"Databricks_Tasks_Overview: {tw.max_row-1} rows | pm2={cov['pm2']} id2={cov['id2']} id1={cov['id1']}")
print(f"task columns now: {tw.max_column}")
print("dupes folded pm2/id2/id1/extra:", pm2_dup, id2_dup, id1_dup, ed_dup)
print("External stage mappings reference rows:", len(es_rows))
