"""Glue: load inputs, run the pipeline, build the report, save it."""
import json
import os
import time

from . import detect
from .pipeline import ingest


def build(data_dir="data", out_path="out/results.json", workers=4):
    cells = detect.load_cells(os.path.join(data_dir, "cells.csv"))
    windows = detect.load_maintenance(os.path.join(data_dir, "maintenance.csv"))
    ing = ingest(os.path.join(data_dir, "kpi_5min.csv"), workers)
    t = time.perf_counter()
    report = detect.build_report(ing, cells, windows)
    report["ingest"]["detect_seconds"] = round(time.perf_counter() - t, 3)
    os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
    tmp = out_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(report, f, separators=(",", ":"))
    os.replace(tmp, out_path)
    return report


def bench(data_dir="data", worker_counts=(1, 2, 4), repeats=3, out_path="out/bench.md"):
    path = os.path.join(data_dir, "kpi_5min.csv")
    rows = []
    for w in worker_counts:
        best = None
        for _ in range(repeats):
            r = ingest(path, w)
            if best is None or r["seconds"] < best["seconds"]:
                best = r
        rows.append((w, best["rows_read"], best["seconds"], best["rows_per_sec"]))
    base = rows[0][3]
    lines = ["| workers | rows | seconds (best of %d) | rows/sec | speed-up |" % repeats,
             "|---|---|---|---|---|"]
    for w, n, s, rps in rows:
        lines.append("| %d | %d | %.2f | %s | %.2fx |" % (w, n, s, format(round(rps), ","), rps / base))
    text = "\n".join(lines)
    os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
    with open(out_path, "w") as f:
        f.write(text + "\n")
    return text
