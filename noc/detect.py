"""Turns the cleaned per-cell tables into the handover report:
incidents (R5/R6), traffic totals (R3), PRB averages (R7), sleeping cells."""
import csv
import math
from collections import defaultdict
from datetime import datetime, timezone
from statistics import median

from . import config as C
from .timeutil import ist_str, utc_iso

N = C.N_SLOTS


# ---------------------------------------------------------------- inputs ---
def _parse_utc(text):
    return datetime.strptime(text.strip(), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def _slot_float(dt_utc):
    return (dt_utc - C.FEED_START).total_seconds() / C.SLOT_SECONDS


def load_cells(path):
    rows = []
    with open(path, newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            dec = (r.get("decommissioned_at") or "").strip()
            r["limit"] = N                       # slots >= limit are "decommissioned"
            if dec:
                r["limit"] = min(N, max(0, math.ceil(_slot_float(_parse_utc(dec)))))
            r["sector"] = int(r["cell_id"].rsplit("-", 1)[1])
            rows.append(r)
    rows.sort(key=lambda r: (r["site_id"], r["sector"]))
    return rows


def load_maintenance(path):
    out = []
    with open(path, newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            def to_slot(txt):
                for fmt in ("%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M:%S"):
                    try:
                        naive = datetime.strptime(txt.strip(), fmt)
                        break
                    except ValueError:
                        naive = None
                if naive is None:
                    raise ValueError("bad maintenance time: %r" % txt)
                return _slot_float(naive.replace(tzinfo=timezone.utc) - C.IST_OFFSET)   # IST -> UTC
            out.append({"ticket": r["ticket"], "site_id": r["site_id"], "activity": r["activity"],
                        "start_ist": r["start_ist"], "end_ist": r["end_ist"],
                        "start": to_slot(r["start_ist"]), "end": to_slot(r["end_ist"])})
    return out


# ------------------------------------------------------------- incidents ---
def down_runs(avail, limit):
    """R4/R5: runs of >= 2 consecutive intervals with avail_sec == 0.
    A missing row (None) is NOT down, so it ends a run."""
    runs, start = [], None
    for i in range(limit):
        if avail[i] == 0:
            if start is None:
                start = i
        else:
            if start is not None and i - start >= C.MIN_INCIDENT_RUN:
                runs.append((start, i))
            start = None
    if start is not None and limit - start >= C.MIN_INCIDENT_RUN:
        runs.append((start, limit))
    return runs


def merge_site_runs(runs):
    """R5: runs on the same site that overlap in time are ONE incident."""
    runs = sorted(runs, key=lambda r: (r[1], r[2], r[0]))     # runs are (cell, start, end): sort by start
    merged, cur = [], None
    for cid, s, e in runs:
        if cur is not None and (s < cur["end"] or (C.MERGE_TOUCHING and s == cur["end"])):
            cur["end"] = max(cur["end"], e)
            cur["runs"].append((cid, s, e))
        else:
            cur = {"start": s, "end": e, "runs": [(cid, s, e)]}
            merged.append(cur)
    return merged


def classify(inc, windows_for_site):
    """R6: planned only if the WHOLE incident [start, end) is inside one window."""
    for w in windows_for_site:
        if w["start"] <= inc["start"] and inc["end"] <= w["end"]:
            return True, w["ticket"], None
    for w in windows_for_site:
        if inc["start"] < w["end"] and w["start"] < inc["end"]:
            return False, None, w["ticket"]          # touches a window but is not fully inside
    return False, None, None


# --------------------------------------------------------- sleeping cells ---
def _baseline(vol, avail, first_slot, s1):
    """Day-1 'normal level' for day-1 slot s1: median of s1-1 .. s1+1 (present rows only,
    and never the cell's very first reading, which R3 forces to zero)."""
    h = C.SLEEP_BASELINE_HALF_WINDOW
    vals = [vol[t] for t in range(max(0, s1 - h), min(C.DAY2_START, s1 + h + 1))
            if avail[t] is not None and t != first_slot]
    return median(vals) if vals else None


def sleeping_runs(vol, avail, first_slot, limit):
    """Day-2 stretches where the cell says it is up (avail_sec > 0) but carries (almost) nothing
    although the SAME time on day 1 was busy.  A missing row neither extends nor breaks a stretch."""
    runs, start, last, count = [], None, None, 0
    for s in range(C.DAY2_START, limit):
        a = avail[s]
        if a is None:
            continue
        b = _baseline(vol, avail, first_slot, s - C.DAY2_START)
        sus = (a > 0 and b is not None and b >= C.SLEEP_BASELINE_MIN_BYTES
               and vol[s] <= C.SLEEP_QUIET_FRACTION * b)
        if sus:
            if start is None:
                start, count = s, 0
            last = s
            count += 1
        else:
            if start is not None and count >= C.SLEEP_MIN_RUN:
                runs.append((start, last + 1, count))
            start, count = None, 0
    if start is not None and count >= C.SLEEP_MIN_RUN:
        runs.append((start, last + 1, count))
    return runs


def _mean(vals):
    vals = [v for v in vals if v is not None]
    return sum(vals) / len(vals) if vals else None


def _r(x, nd=2):
    return None if x is None else round(x, nd)


# ----------------------------------------------------------------- report ---
def build_report(ing, cells, windows):
    arrays = ing["cells"]
    meta = {c["cell_id"]: c for c in cells}
    empty = {"vol": [0] * N, "avail": [None] * N, "prb_raw": [None] * N, "rrc": [None] * N,
             "restarts": 0, "first_slot": None, "drops": 0, "attempts": 0}

    # --- dictionary check: decide PRB scale from the DATA, per vendor (data wins) -------------
    vstat = defaultdict(lambda: {"n": 0, "sum": 0.0, "max": None, "min": None})
    for cid, a in arrays.items():
        if cid not in meta:
            continue
        vs = vstat[meta[cid]["vendor"]]
        for p in a["prb_raw"]:
            if p is None:
                continue
            vs["n"] += 1
            vs["sum"] += p
            vs["max"] = p if vs["max"] is None else max(vs["max"], p)
            vs["min"] = p if vs["min"] is None else min(vs["min"], p)
    scale = {v: (100.0 if s["n"] and s["max"] <= 1.0 else 1.0) for v, s in vstat.items()}
    dict_check = {v: {"readings": s["n"],
                      "raw_mean": _r(s["sum"] / s["n"] if s["n"] else None, 4),
                      "raw_max": s["max"], "raw_min": s["min"],
                      "looks_like": "ratio 0-1" if scale[v] == 100.0 else "percentage 0-100",
                      "scaled_by": scale[v]} for v, s in sorted(vstat.items())}
    dict_check["_dictionary_says"] = "ALPHA and CHARLIE send a percentage; BRAVO sends a ratio"
    dict_check["_data_says"] = ", ".join("%s sends a %s" % (v, d["looks_like"])
                                         for v, d in sorted(dict_check.items()) if not v.startswith("_"))

    # --- per cell tables ------------------------------------------------------------------------
    states, detail = {}, {}
    site_runs = defaultdict(list)
    isolated_down = 0
    prb_sum = defaultdict(float)
    prb_n = defaultdict(int)
    prb_invalid = 0
    net_vol = [0] * N
    down_per_slot = [0] * N
    totals = {"bytes": 0, "d1": 0, "d2": 0, "restarts": 0, "present": 0, "expected": 0,
              "down_intervals": 0, "cells_with_down": 0}
    vendor_bytes = defaultdict(int)

    for c in cells:
        cid, vendor, limit = c["cell_id"], c["vendor"], c["limit"]
        a = arrays.get(cid, empty)
        avail, vol, rrc = a["avail"], a["vol"], a["rrc"]
        k = scale.get(vendor, 1.0)
        prb = []
        for p in a["prb_raw"]:
            if p is None:
                prb.append(None)
                continue
            p *= k
            if 0 <= p <= 100.0000001:
                prb.append(p)
                prb_sum[vendor] += p
                prb_n[vendor] += 1
            else:
                prb.append(None)
                prb_invalid += 1                    # R7: outside 0..100 is not a valid percentage
        st = []
        any_down = False
        for s in range(N):
            if s >= limit:
                st.append("X")                      # decommissioned: silence is expected
            elif avail[s] is None:
                st.append("M")                      # missing row: not an outage
            elif avail[s] == 0:
                st.append("d")                      # down interval (upgraded to D/P if in an incident)
                down_per_slot[s] += 1
                totals["down_intervals"] += 1
                any_down = True
            else:
                st.append(".")
        totals["cells_with_down"] += any_down
        states[cid] = st
        for s, r in down_runs(avail, limit):
            site_runs[c["site_id"]].append((cid, s, r))
        v_sum = sum(vol)
        totals["bytes"] += v_sum
        totals["d1"] += sum(vol[:C.DAY2_START])
        totals["d2"] += sum(vol[C.DAY2_START:])
        totals["restarts"] += a["restarts"]
        totals["present"] += sum(1 for x in avail[:limit] if x is not None)
        totals["expected"] += limit
        vendor_bytes[vendor] += v_sum
        for s in range(N):
            net_vol[s] += vol[s]
        detail[cid] = {"vol": vol, "avail": avail, "rrc": rrc, "prb": [_r(p, 2) for p in prb],
                       "first_slot": a["first_slot"]}

    # --- incidents ------------------------------------------------------------------------------
    win_by_site = defaultdict(list)
    for w in windows:
        win_by_site[w["site_id"]].append(w)
    incidents = []
    for site, runs in site_runs.items():
        for inc in merge_site_runs(runs):
            planned, ticket, touching = classify(inc, win_by_site.get(site, []))
            cells_in = sorted({r[0] for r in inc["runs"]})
            incidents.append({
                "site_id": site, "cluster": meta[cells_in[0]]["cluster"],
                "vendor": meta[cells_in[0]]["vendor"],
                "cells": cells_in, "start": inc["start"], "end": inc["end"],
                "start_utc": utc_iso(inc["start"]), "end_utc": utc_iso(inc["end"]),
                "start_ist": ist_str(inc["start"]), "end_ist": ist_str(inc["end"]),
                "duration_min": (inc["end"] - inc["start"]) * 5,
                "down_cell_intervals": sum(e - s for _, s, e in inc["runs"]),
                "planned": planned, "ticket": ticket, "partly_in_window": touching,
                "cell_runs": [{"cell": cid, "start": s, "end": e} for cid, s, e in inc["runs"]],
            })
    incidents.sort(key=lambda i: (i["start"], i["site_id"]))
    for n, inc in enumerate(incidents, 1):
        inc["id"] = "INC-%03d" % n
        mark = "P" if inc["planned"] else "D"
        for r in inc["cell_runs"]:
            for s in range(r["start"], r["end"]):
                states[r["cell"]][s] = mark
    isolated_down = sum(row.count("d") for row in states.values())

    # --- approved windows: did the work happen? -------------------------------------------------
    maint = []
    for w in windows:
        inside = [i["id"] for i in incidents if i["site_id"] == w["site_id"]
                  and w["start"] <= i["start"] and i["end"] <= w["end"]]
        down_in = 0
        for c in cells:
            if c["site_id"] != w["site_id"]:
                continue
            lo, hi = max(0, math.ceil(w["start"])), min(N, math.floor(w["end"]))
            down_in += sum(1 for s in range(lo, hi) if states[c["cell_id"]][s] in ("D", "P", "d"))
        maint.append({"ticket": w["ticket"], "site_id": w["site_id"], "activity": w["activity"],
                      "start_ist": w["start_ist"], "end_ist": w["end_ist"],
                      "start_utc": utc_iso(math.ceil(w["start"])), "end_utc": utc_iso(math.floor(w["end"])),
                      "down_cell_intervals_inside": down_in, "incidents_inside": inside,
                      "work_seen": down_in > 0})

    # --- sleeping cells -------------------------------------------------------------------------
    sleeping = []
    for c in cells:
        cid = c["cell_id"]
        a = arrays.get(cid)
        if not a:
            continue
        runs = sleeping_runs(a["vol"], a["avail"], a["first_slot"], c["limit"])
        if not runs:
            continue
        s0, s1, cnt = max(runs, key=lambda r: r[2])
        d = detail[cid]
        idx2 = [s for s in range(s0, s1) if d["avail"][s] is not None]
        idx1 = [s - C.DAY2_START for s in idx2
                if d["avail"][s - C.DAY2_START] is not None and s - C.DAY2_START != d["first_slot"]]
        sleeping.append({
            "cell_id": cid, "site_id": c["site_id"], "vendor": c["vendor"], "band_mhz": c["band_mhz"],
            "cluster": c["cluster"],
            "start": s0, "end": s1, "intervals": s1 - s0, "intervals_observed": cnt,
            "minutes": (s1 - s0) * 5,
            "start_utc": utc_iso(s0), "end_utc": utc_iso(s1),
            "start_ist": ist_str(s0), "end_ist": ist_str(s1),
            "all_runs": [{"start": a_, "end": b_, "intervals_observed": n_} for a_, b_, n_ in runs],
            "evidence": {
                "day1_mb_per_5min_same_window": _r(_mean([d["vol"][t] for t in idx1]) / 1e6 if idx1 else None),
                "day2_mb_per_5min": _r(_mean([d["vol"][s] for s in idx2]) / 1e6 if idx2 else None),
                "avail_sec_day2_mean": _r(_mean([d["avail"][s] for s in idx2]), 1),
                "users_day1_mean": _r(_mean([d["rrc"][t] for t in idx1]), 1),
                "users_day2_mean": _r(_mean([d["rrc"][s] for s in idx2]), 1),
                "prb_day1_mean": _r(_mean([d["prb"][t] for t in idx1]), 2),
                "prb_day2_mean": _r(_mean([d["prb"][s] for s in idx2]), 2),
                "rule": "available (avail_sec > 0) but day-2 traffic <= %d%% of the day-1 level at the same "
                        "time of day, for >= %d intervals in a row, with a busy day-1 level (>= %d MB per 5 min)"
                        % (round(C.SLEEP_QUIET_FRACTION * 100), C.SLEEP_MIN_RUN, C.SLEEP_BASELINE_MIN_BYTES // 10**6),
            },
            "series_mb": [round(v / 1e6, 1) for v in d["vol"]],
        })
    sleeping.sort(key=lambda x: (-x["intervals"], x["cell_id"]))

    # --- numbers for the Answers page -----------------------------------------------------------
    unplanned = [i for i in incidents if not i["planned"]]
    longest = max(unplanned, key=lambda i: i["duration_min"]) if unplanned else None
    prb_all_n = sum(prb_n.values())
    answers = {
        "rows_in_file": ing["rows_read"],
        "rows_rejected_as_malformed": ing["stats"]["rows_bad"] + ing["stats"]["rows_bad_ts"],
        "duplicate_rows_dropped": ing["stats"]["rows_valid"] - ing["stats"]["distinct"],
        "readings_kept_after_dedupe": ing["stats"]["distinct"],
        "missing_intervals_excluding_decommissioned": totals["expected"] - totals["present"],
        "counter_restarts": totals["restarts"],
        "total_traffic_bytes": totals["bytes"],
        "total_traffic_gb": round(totals["bytes"] / 1e9, 3),
        "day1_traffic_gb": round(totals["d1"] / 1e9, 3),
        "day2_traffic_gb": round(totals["d2"] / 1e9, 3),
        "traffic_gb_by_vendor": {v: round(b / 1e9, 3) for v, b in sorted(vendor_bytes.items())},
        "down_cell_intervals": totals["down_intervals"],
        "cells_with_any_down_interval": totals["cells_with_down"],
        "isolated_down_intervals_not_incidents": isolated_down,
        "incidents_total": len(incidents),
        "incidents_unplanned": len(unplanned),
        "incidents_planned": len(incidents) - len(unplanned),
        "unplanned_down_cell_intervals": sum(i["down_cell_intervals"] for i in unplanned),
        "longest_unplanned_incident": None if not longest else {
            "id": longest["id"], "site_id": longest["site_id"], "minutes": longest["duration_min"],
            "start_ist": longest["start_ist"]},
        "mean_prb_percent_all_readings": _r(sum(prb_sum.values()) / prb_all_n if prb_all_n else None, 3),
        "mean_prb_percent_by_vendor": {v: _r(prb_sum[v] / prb_n[v] if prb_n[v] else None, 3) for v in sorted(prb_n)},
        "prb_readings_used": prb_all_n,
        "prb_readings_out_of_range_ignored": prb_invalid,
        "sleeping_cells": len(sleeping),
        "sleeping_cell_ids": [s["cell_id"] for s in sleeping],
        "decommissioned_cells": sum(1 for c in cells if c["limit"] < N),
        "peak_interval": None,
    }
    peak = max(range(N), key=lambda s: net_vol[s])
    answers["peak_interval"] = {"slot": peak, "start_ist": ist_str(peak), "gb": round(net_vol[peak] / 1e9, 3)}

    return {
        "handover_ref": C.HANDOVER_REF,
        "feed": {"start_utc": utc_iso(0), "end_utc": utc_iso(N), "n_slots": N,
                 "day2_start_slot": C.DAY2_START, "slot_seconds": C.SLOT_SECONDS},
        "ingest": {"workers": ing["workers"], "seconds": round(ing["seconds"], 3),
                   "rows_per_sec": round(ing["rows_per_sec"]), **ing["stats"]},
        "dictionary_check": dict_check,
        "answers": answers,
        "incidents": incidents,
        "sleeping": sleeping,
        "maintenance_check": maint,
        "down_per_slot": down_per_slot,
        "traffic_gb_per_slot": [round(v / 1e9, 3) for v in net_vol],
        "heatmap": {"cells": [{"id": c["cell_id"], "site": c["site_id"], "vendor": c["vendor"],
                               "cluster": c["cluster"], "band_mhz": c["band_mhz"]} for c in cells],
                    "states": ["".join(states[c["cell_id"]]) for c in cells]},
        "cell_detail": detail,
        "config": {k: getattr(C, k) for k in dir(C) if k.startswith(("SLEEP_", "MIN_INCIDENT", "MERGE_"))},
    }
