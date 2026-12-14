"""Glue: load inputs, run the pipeline, build the report, save it."""
import json
import os
<<<<<<< HEAD
import pickle
import shutil
=======
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
import time

from . import detect
from .pipeline import ingest


<<<<<<< HEAD
def _state_path(out_path):
    return os.path.join(os.path.dirname(out_path) or ".", "state.pkl")


def _finish(ing, data_dir, out_path):
    """Detection + saving. Cheap compared with reading the feed, so it is re-run after every change."""
    cells = detect.load_cells(os.path.join(data_dir, "cells.csv"))
    windows = detect.load_maintenance(os.path.join(data_dir, "maintenance.csv"))
=======
def build(data_dir="data", out_path="out/results.json", workers=4):
    cells = detect.load_cells(os.path.join(data_dir, "cells.csv"))
    windows = detect.load_maintenance(os.path.join(data_dir, "maintenance.csv"))
    ing = ingest(os.path.join(data_dir, "kpi_5min.csv"), workers)
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
    t = time.perf_counter()
    report = detect.build_report(ing, cells, windows)
    report["ingest"]["detect_seconds"] = round(time.perf_counter() - t, 3)
    os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
<<<<<<< HEAD
    with open(_state_path(out_path) + ".tmp", "wb") as f:       # the cleaned per-cell tables
        pickle.dump(ing["state"], f, protocol=pickle.HIGHEST_PROTOCOL)
    os.replace(_state_path(out_path) + ".tmp", _state_path(out_path))
    with open(out_path + ".tmp", "w", encoding="utf-8") as f:
        json.dump(report, f, separators=(",", ":"))
    os.replace(out_path + ".tmp", out_path)
    return report


def build(data_dir="data", out_path="out/results.json", workers=4):
    """Read the whole feed once."""
    ing = ingest(os.path.join(data_dir, "kpi_5min.csv"), workers, keep_state=True)
    return _finish(ing, data_dir, out_path)


def update(late_path, data_dir="data", out_path="out/results.json", workers=4):
    """Apply late rows to the saved tables. The original 278k-row file is NOT read again.
    R1 still decides every duplicate: the highest ingest_seq wins."""
    sp = _state_path(out_path)
    if not os.path.exists(sp):
        raise SystemExit("No saved state. Run: python -m noc build   (once, on the original feed)")
    with open(sp, "rb") as f:
        state = pickle.load(f)
    if os.path.exists(out_path):                                  # keep the 'before' picture for comparison
        shutil.copyfile(out_path, os.path.join(os.path.dirname(out_path) or ".", "results_before.json"))
    ing = ingest(late_path, workers, state=state, keep_state=True)
    return _finish(ing, data_dir, out_path)


=======
    tmp = out_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(report, f, separators=(",", ":"))
    os.replace(tmp, out_path)
    return report


>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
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
