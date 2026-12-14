import argparse
import json
import multiprocessing as mp
import os
import sys

from . import app
from .server import serve


def main():
    ap = argparse.ArgumentParser(prog="python -m noc", description="Night shift handover pipeline + console")
    sub = ap.add_subparsers(dest="cmd", required=True)
<<<<<<< HEAD
    for name in ("build", "run", "bench", "serve", "update"):
        p = sub.add_parser(name)
        p.add_argument("--data", default="data", help="folder with kpi_5min.csv, cells.csv, maintenance.csv")
        p.add_argument("--out", default="out/results.json")
        if name in ("build", "run", "update"):
            p.add_argument("--workers", type=int, default=min(4, mp.cpu_count()))
        if name == "update":
            p.add_argument("--late", required=True, help="late rows file, e.g. data/kpi_late.csv")
            p.add_argument("--serve", action="store_true", help="start the console afterwards")
=======
    for name in ("build", "run", "bench", "serve"):
        p = sub.add_parser(name)
        p.add_argument("--data", default="data", help="folder with kpi_5min.csv, cells.csv, maintenance.csv")
        p.add_argument("--out", default="out/results.json")
        if name in ("build", "run"):
            p.add_argument("--workers", type=int, default=min(4, mp.cpu_count()))
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
        if name in ("serve", "run"):
            p.add_argument("--port", type=int, default=8000)
            p.add_argument("--host", default="127.0.0.1")
    a = ap.parse_args()

    if a.cmd == "bench":
        print(app.bench(a.data, (1, 2, 4)))
        return
<<<<<<< HEAD
    if a.cmd == "update":
        before = None
        if os.path.exists(a.out):
            with open(a.out, encoding="utf-8") as f:
                before = json.load(f)["answers"]
        r = app.update(a.late, a.data, a.out, a.workers)
        i = r["ingest"]
        print("Applied late rows from %s in %.2fs (the original feed was not read again). Wrote %s" % (a.late, i["seconds"], a.out))
        for k, v in r["answers"].items():
            old = "" if before is None or before.get(k) == v else "   (was %s)" % (before.get(k),)
            print("  %-45s %s%s" % (k, v, old))
        if not a.serve:
            return
    elif a.cmd in ("build", "run"):
=======
    if a.cmd in ("build", "run"):
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
        r = app.build(a.data, a.out, a.workers)
        i = r["ingest"]
        print("Read %s rows with %d worker(s) in %.2fs (%s rows/s). Wrote %s" %
              (format(i["rows_seen"], ","), i["workers"], i["seconds"], format(i["rows_per_sec"], ","), a.out))
        for k, v in r["answers"].items():
            print("  %-45s %s" % (k, v))
        if a.cmd == "build":
            return
    else:
        if not os.path.exists(a.out):
            sys.exit("No %s yet. Run: python -m noc build" % a.out)
        with open(a.out, encoding="utf-8") as f:
            r = json.load(f)
    serve(r, a.host, a.port)


if __name__ == "__main__":
    main()
