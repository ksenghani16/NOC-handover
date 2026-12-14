"""Streaming ingest with worker processes.

The main process reads kpi_5min.csv ONE LINE AT A TIME (never the whole file),
peeks only at the cell_id field, and sends batches of raw lines to the worker that
owns that cell (crc32(cell_id) % workers).  Because one worker owns all rows of a
cell, it can apply R1 (duplicates), R2 (late rows) and R3 (traffic) on its own.

A worker keeps, per cell, only a 576-slot table (the latest row per interval),
so memory is O(cells x intervals), not O(file).
"""
import csv
import multiprocessing as mp
import queue
import time
import traceback
import zlib

from .config import BATCH_LINES, N_SLOTS, QUEUE_DEPTH, REQUIRED_COLUMNS
from .timeutil import slot_of


def owner(cell_id_bytes, n_workers):
    return zlib.crc32(cell_id_bytes) % n_workers


def _to_int(text):
    try:
        return int(text)
    except ValueError:
        return int(float(text))


<<<<<<< HEAD
def _consume(inq, col, table):
    i_seq, i_ts, i_cell, i_dl, i_prb, i_rrc, i_drop, i_att, i_av = (col[c] for c in REQUIRED_COLUMNS)
    need = max(col[c] for c in REQUIRED_COLUMNS) + 1
    # table: cell_id -> [None | row tuple] * 576   (may start non-empty when we are applying late rows)
=======
def _consume(inq, col):
    i_seq, i_ts, i_cell, i_dl, i_prb, i_rrc, i_drop, i_att, i_av = (col[c] for c in REQUIRED_COLUMNS)
    need = max(col[c] for c in REQUIRED_COLUMNS) + 1
    table = {}                       # cell_id -> [None | row tuple] * 576
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
    st = {"rows_seen": 0, "rows_bad": 0, "rows_bad_ts": 0, "rows_valid": 0}

    while True:
        batch = inq.get()
        if batch is None:
            break
        for row in csv.reader(line.decode("utf-8", "replace") for line in batch):
            if not row:
                continue
            st["rows_seen"] += 1
            if len(row) < need:
                st["rows_bad"] += 1
                continue
            slot = slot_of(row[i_ts])
            if slot < 0:
                st["rows_bad_ts"] += 1
                continue
            try:
                seq = _to_int(row[i_seq])
                dl = _to_int(row[i_dl])
                av = _to_int(row[i_av])
                rrc = float(row[i_rrc]) if row[i_rrc] != "" else None
                drops = _to_int(row[i_drop]) if row[i_drop] != "" else 0
                att = _to_int(row[i_att]) if row[i_att] != "" else 0
                prb = float(row[i_prb]) if row[i_prb] != "" else None
            except ValueError:
                st["rows_bad"] += 1
                continue
            if dl < 0 or not 0 <= av <= 300:
                st["rows_bad"] += 1
                continue
            if prb is not None and prb != prb:      # NaN
                prb = None
            cid = row[i_cell]
            slots = table.get(cid)
            if slots is None:
                slots = table[cid] = [None] * N_SLOTS
            st["rows_valid"] += 1
            cur = slots[slot]
            if cur is None or seq > cur[0]:         # R1: highest ingest_seq wins
                slots[slot] = (seq, dl, prb, rrc, drops, att, av)

    # ---- finalise: walk each cell in TIME order (R2), then apply R3 ----------
    out = {}
    distinct = 0
    for cid, slots in table.items():
        vol = [0] * N_SLOTS
        avail = [None] * N_SLOTS
        prb = [None] * N_SLOTS
        rrc = [None] * N_SLOTS
        prev = None
        restarts = 0
        first_slot = None
        drops_total = att_total = 0
        for s, t in enumerate(slots):
            if t is None:
                continue
            distinct += 1
            _, dl, p, r, dr, at, av = t
            if prev is None:
                v = 0                               # R3: first reading counts as zero
                first_slot = s
            elif dl >= prev:
                v = dl - prev
            else:
                v = dl                              # R3: counter went down -> restart
                restarts += 1
            prev = dl
            vol[s] = v
            avail[s] = av
            prb[s] = p
            rrc[s] = r
            drops_total += dr
            att_total += at
        out[cid] = {"vol": vol, "avail": avail, "prb_raw": prb, "rrc": rrc,
                    "restarts": restarts, "first_slot": first_slot,
                    "drops": drops_total, "attempts": att_total}
    st["distinct"] = distinct
<<<<<<< HEAD
    return out, st, table


def _worker(wid, inq, outq, col, table, keep):
    try:
        cells, st, table = _consume(inq, col, table)
        outq.put(("ok", wid, cells, st, table if keep else None))
    except Exception:
        outq.put(("error", wid, traceback.format_exc(), None, None))
=======
    return out, st


def _worker(wid, inq, outq, col):
    try:
        cells, st = _consume(inq, col)
        outq.put(("ok", wid, cells, st))
    except Exception:
        outq.put(("error", wid, traceback.format_exc(), None))
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc


def _put(q, item, procs):
    while True:
        try:
            q.put(item, timeout=1)
            return
        except queue.Full:
            if any(not p.is_alive() for p in procs):
                raise RuntimeError("a worker died while the feed was being read")


<<<<<<< HEAD
def ingest(kpi_path, workers=4, state=None, keep_state=False):
    """Stream the file through `workers` processes. Returns dict with per-cell arrays + stats.

    state      : result of an earlier ingest(..., keep_state=True). The new rows are merged INTO it
                 (R1 still decides every duplicate), so late rows never need the old file again.
    keep_state : also return the per-cell tables so they can be saved and reused."""
=======
def ingest(kpi_path, workers=4):
    """Stream the file through `workers` processes. Returns dict with per-cell arrays + stats."""
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
    workers = max(1, int(workers))
    t0 = time.perf_counter()
    ctx = mp.get_context()
    inqs = [ctx.Queue(QUEUE_DEPTH) for _ in range(workers)]
    outq = ctx.Queue()

    with open(kpi_path, "rb") as f:
        header = f.readline().decode("utf-8-sig").strip().split(",")
        missing = [c for c in REQUIRED_COLUMNS if c not in header]
        if missing:
            raise ValueError("kpi file is missing columns: %s" % missing)
        col = {name: i for i, name in enumerate(header)}
        cell_i = col["cell_id"]

<<<<<<< HEAD
        tables = [{} for _ in range(workers)]
        if state:
            for cid, slots in state["tables"].items():
                tables[owner(cid.encode(), workers)][cid] = slots
        procs = [ctx.Process(target=_worker, args=(w, inqs[w], outq, col, tables[w], keep_state), daemon=True)
=======
        procs = [ctx.Process(target=_worker, args=(w, inqs[w], outq, col), daemon=True)
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
                 for w in range(workers)]
        for p in procs:
            p.start()

        pending = [[] for _ in range(workers)]
        route = {}
        rows_read = 0
        for line in f:                                # one line at a time
            if len(line) < 3:
                continue
            key = line.split(b",", cell_i + 1)[cell_i]
            w = route.get(key)
            if w is None:
                w = route[key] = owner(key, workers)
            rows_read += 1
            buf = pending[w]
            buf.append(line)
            if len(buf) >= BATCH_LINES:
                _put(inqs[w], buf, procs)
                pending[w] = []
        for w in range(workers):
            if pending[w]:
                _put(inqs[w], pending[w], procs)
            _put(inqs[w], None, procs)                # end-of-feed marker

    cells = {}
<<<<<<< HEAD
    merged_tables = {}
    stats = {"rows_seen": 0, "rows_bad": 0, "rows_bad_ts": 0, "rows_valid": 0, "distinct": 0}
    for _ in range(workers):
        kind, wid, payload, st, tbl = outq.get()
=======
    stats = {"rows_seen": 0, "rows_bad": 0, "rows_bad_ts": 0, "rows_valid": 0, "distinct": 0}
    for _ in range(workers):
        kind, wid, payload, st = outq.get()
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
        if kind == "error":
            for p in procs:
                p.terminate()
            raise RuntimeError("worker %d failed:\n%s" % (wid, payload))
        cells.update(payload)
<<<<<<< HEAD
        if tbl is not None:
            merged_tables.update(tbl)
=======
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
        for k in stats:
            stats[k] += st[k]
    for p in procs:
        p.join()
    seconds = time.perf_counter() - t0
    if stats["rows_seen"] != rows_read:
        raise RuntimeError("row count mismatch: routed %d, workers saw %d" % (rows_read, stats["rows_seen"]))
<<<<<<< HEAD
    rows_this_run = rows_read
    result = {"cells": cells, "stats": dict(stats), "rows_read": rows_read, "rows_this_run": rows_this_run,
              "seconds": seconds, "workers": workers,
              "rows_per_sec": rows_this_run / seconds if seconds else 0.0}
    if state:                                   # totals over the original feed + everything added later
        for k in ("rows_seen", "rows_bad", "rows_bad_ts", "rows_valid"):
            result["stats"][k] += state["stats"][k]
        result["rows_read"] += state["rows_read"]
    if keep_state:
        result["state"] = {"tables": merged_tables, "rows_read": result["rows_read"],
                           "stats": {k: result["stats"][k] for k in ("rows_seen", "rows_bad", "rows_bad_ts", "rows_valid")}}
    return result
=======
    return {"cells": cells, "stats": stats, "rows_read": rows_read,
            "seconds": seconds, "workers": workers,
            "rows_per_sec": rows_read / seconds if seconds else 0.0}
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
