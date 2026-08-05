"""Fast, accurate Excel inspector.

Why the old approach was slow/garbage:
 - read_only + ws.cell(r,c) re-parses per access (minutes on big sheets)
 - ws.max_row/max_column trust the (often inflated) <dimension> tag -> phantom Nones
Fix: single streaming pass with iter_rows(values_only=True), then trim in Python.
"""
import os
import openpyxl

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FILES = [
    ("Master", os.path.join(ROOT, "output", "Master_Sheet_Pipelines.xlsx")),
    ("Working", os.path.join(ROOT, "output", "Currently_working_on.xlsx")),
    ("dag_overview", os.path.join(ROOT, "output", "dag_overview.xlsx")),
    ("databricks_tasks", os.path.join(ROOT, "output", "databricks_tasks.xlsx")),
]
MAX_SCAN = 5000  # hard cap of rows to read per sheet

out = []
def p(*a):
    out.append(" ".join("" if x is None else str(x) for x in a))

def trim(rows):
    """Drop fully-empty trailing rows and columns."""
    # trailing empty rows
    while rows and all(v in (None, "") for v in rows[-1]):
        rows.pop()
    if not rows:
        return rows, 0
    width = max(len(r) for r in rows)
    # real last column = max col index with any non-empty value
    last_col = 0
    for r in rows:
        for i, v in enumerate(r):
            if v not in (None, ""):
                last_col = max(last_col, i + 1)
    rows = [list(r[:last_col]) + [None] * (last_col - len(r[:last_col])) for r in rows]
    return rows, last_col

def dump(name, ws):
    rows = []
    for i, r in enumerate(ws.iter_rows(values_only=True)):
        rows.append(list(r))
        if i + 1 >= MAX_SCAN:
            break
    rows, ncol = trim(rows)
    if not rows:
        p(f"  SHEET {ws.title!r}: EMPTY")
        return
    header = rows[0]
    data = rows[1:]
    # non-empty data rows
    ne_rows = [r for r in data if any(v not in (None, "") for v in r)]
    p(f"  SHEET {ws.title!r}: cols={ncol} data_rows={len(ne_rows)}")
    p(f"    HEADERS: {[h for h in header]}")
    for r in ne_rows[:2]:
        cells = [(str(v)[:40] + '…') if isinstance(v, str) and len(str(v)) > 40 else v for v in r]
        p(f"    SAMPLE: {cells}")
    # per-column fill count
    fills = []
    for c in range(ncol):
        f = sum(1 for r in ne_rows if r[c] not in (None, ""))
        fills.append(f)
    p(f"    FILL: {list(zip([str(h) for h in header], fills))}")
    p("")

for name, path in FILES:
    p("=" * 90)
    if not os.path.exists(path):
        p("MISSING:", path)
        continue
    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    p("FILE:", name, os.path.basename(path), "| SHEETS:", wb.sheetnames)
    for ws in wb.worksheets:
        dump(name, ws)
    wb.close()

txt = "\n".join(out)
with open(os.path.join(ROOT, "tools", "_inspect.txt"), "w", encoding="utf-8") as f:
    f.write(txt)
print(txt)
