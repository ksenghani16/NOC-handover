"""Independent re-computation with pandas (different code path) to verify the pipeline's numbers.
<<<<<<< HEAD
Usage: python tools/crosscheck_pandas.py [data_dir] [out/results.json] [late_file]"""
=======
Usage: python tools/crosscheck_pandas.py [data_dir] [out/results.json]"""
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
import json
import sys

import numpy as np
import pandas as pd

data = sys.argv[1] if len(sys.argv) > 1 else "data"
res = json.load(open(sys.argv[2] if len(sys.argv) > 2 else "out/results.json"))
A = res["answers"]

<<<<<<< HEAD
sys.path.insert(0, ".")
from noc import config as C                      # the same rule value the pipeline used

k = pd.read_csv(f"{data}/kpi_5min.csv")
if len(sys.argv) > 3:                            # optional: late rows file, e.g. data/kpi_late.csv
    k = pd.concat([k, pd.read_csv(sys.argv[3])], ignore_index=True)
=======
k = pd.read_csv(f"{data}/kpi_5min.csv")
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
cells = pd.read_csv(f"{data}/cells.csv")
mw = pd.read_csv(f"{data}/maintenance.csv")
t0 = pd.Timestamp("2026-12-07T00:00:00Z")
k["slot"] = ((pd.to_datetime(k.ts) - t0).dt.total_seconds() // 300).astype(int)

# R1: highest ingest_seq per (cell, slot)
d = k.sort_values("ingest_seq").groupby(["cell_id", "slot"], as_index=False).last()
d = d.sort_values(["cell_id", "slot"])                       # R2: time order
prev = d.groupby("cell_id").dl_bytes_total.shift()
first = prev.isna()
vol = np.where(first, 0, np.where(d.dl_bytes_total >= prev, d.dl_bytes_total - prev, d.dl_bytes_total))  # R3
d["vol"] = vol
restarts = int(((~first) & (d.dl_bytes_total < prev)).sum())

def check(name, mine, theirs):
    print(("OK  " if mine == theirs else "DIFF"), name, mine, theirs)

check("readings kept", int(len(d)), A["readings_kept_after_dedupe"])
check("duplicates dropped", int(len(k) - len(d)), A["duplicate_rows_dropped"])
check("restarts", restarts, A["counter_restarts"])
check("total bytes", int(d.vol.sum()), A["total_traffic_bytes"])
check("down intervals", int((d.avail_sec == 0).sum()), A["down_cell_intervals"])

# R4/R5: runs of >=2 consecutive slots with avail==0 per cell (a missing slot breaks the run)
runs = []
for cid, g in d[d.avail_sec == 0].groupby("cell_id"):
    s = g.slot.values
    br = np.where(np.diff(s) != 1)[0] + 1
    for part in np.split(s, br):
<<<<<<< HEAD
        if len(part) >= C.MIN_INCIDENT_RUN:
=======
        if len(part) >= 2:
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
            runs.append((cid.rsplit("-", 1)[0], int(part[0]), int(part[-1]) + 1))
# merge per site (overlap = strictly intersecting)
runs.sort()
inc = []
for site, st, en in runs:
    if inc and inc[-1][0] == site and st < inc[-1][2]:
        inc[-1][2] = max(inc[-1][2], en)
    else:
        inc.append([site, st, en])
# runs are sorted by (site, start) so the merge above is valid
mw["s"] = (pd.to_datetime(mw.start_ist) - pd.Timedelta(hours=5, minutes=30) - t0.tz_localize(None)).dt.total_seconds() / 300
mw["e"] = (pd.to_datetime(mw.end_ist) - pd.Timedelta(hours=5, minutes=30) - t0.tz_localize(None)).dt.total_seconds() / 300
planned = sum(1 for site, st, en in inc
              if ((mw.site_id == site) & (mw.s <= st) & (en <= mw.e)).any())
check("incidents", len(inc), A["incidents_total"])
check("planned", planned, A["incidents_planned"])
check("unplanned", len(inc) - planned, A["incidents_unplanned"])
