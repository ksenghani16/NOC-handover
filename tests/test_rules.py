"""Unit tests for rules R1-R7 and the sleeping-cell method, on tiny synthetic feeds.
Run:  python -m unittest discover -s tests -v"""
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from noc import config as C            # noqa: E402
from noc import detect                  # noqa: E402
from noc.pipeline import ingest         # noqa: E402
from noc.timeutil import utc_iso        # noqa: E402

HEADER = "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n"


class Feed:
    """Builds a throw-away data folder."""

    def __init__(self):
        self.rows, self.seq = [], 1000
        self.cells = [("S1-1", "S1", "ALPHA"), ("S1-2", "S1", "ALPHA"), ("S1-3", "S1", "ALPHA"),
                      ("S2-1", "S2", "CHARLIE"), ("S3-1", "S3", "BRAVO")]
        self.windows = []

    def add(self, cell, slot, dl, avail=300, prb="10", rrc=5, seq=None):
        self.seq += 1
        self.rows.append("%d,%s,%s,%d,%s,%s,0,1,%d" % (seq or self.seq, utc_iso(slot), cell, dl, prb, rrc, avail))

    def run(self, workers=2):
        d = tempfile.mkdtemp()
        with open(os.path.join(d, "kpi_5min.csv"), "w") as f:
            f.write(HEADER + "\n".join(self.rows) + "\n")
        with open(os.path.join(d, "cells.csv"), "w") as f:
            f.write("cell_id,site_id,cluster,vendor,band_mhz,status,decommissioned_at\n")
            for cid, site, v in self.cells:
                f.write("%s,%s,CL-01,%s,700,active,\n" % (cid, site, v))
        with open(os.path.join(d, "maintenance.csv"), "w") as f:
            f.write("ticket,site_id,activity,start_ist,end_ist\n")
            for t, site, a, b in self.windows:
                f.write("%s,%s,test,%s,%s\n" % (t, site, a, b))
        cells = detect.load_cells(os.path.join(d, "cells.csv"))
        win = detect.load_maintenance(os.path.join(d, "maintenance.csv"))
        ing = ingest(os.path.join(d, "kpi_5min.csv"), workers)
        return ing, detect.build_report(ing, cells, win)


class RuleTests(unittest.TestCase):
    def test_r1_highest_ingest_seq_wins_even_if_listed_first(self):
        f = Feed()
        f.add("S1-1", 0, 100, seq=1)
        f.add("S1-1", 1, 500, seq=50)       # higher seq, appears first
        f.add("S1-1", 1, 300, seq=40)       # lower seq: must be ignored
        ing, rep = f.run()
        v = ing["cells"]["S1-1"]["vol"]
        self.assertEqual(v[1], 400)         # 500 - 100
        self.assertEqual(rep["answers"]["duplicate_rows_dropped"], 1)

    def test_r2_late_row_is_used_in_time_order(self):
        f = Feed()
        f.add("S1-1", 0, 100)
        f.add("S1-1", 1, 200)
        f.add("S1-1", 3, 400)
        f.add("S1-1", 2, 250)               # arrives late
        ing, _ = f.run()
        self.assertEqual(ing["cells"]["S1-1"]["vol"][:4], [0, 100, 50, 150])

    def test_r3_first_zero_restart_and_equal(self):
        f = Feed()
        for slot, dl in enumerate([1000, 1500, 1500, 200, 260]):
            f.add("S1-1", slot, dl)
        ing, rep = f.run()
        self.assertEqual(ing["cells"]["S1-1"]["vol"][:5], [0, 500, 0, 200, 60])
        self.assertEqual(rep["answers"]["counter_restarts"], 1)
        self.assertEqual(rep["answers"]["total_traffic_bytes"], 760)

    def test_r3_gap_uses_previous_reading_not_previous_slot(self):
        f = Feed()
        f.add("S1-1", 0, 100)
        f.add("S1-1", 4, 700)               # slots 1-3 missing
        ing, _ = f.run()
        self.assertEqual(ing["cells"]["S1-1"]["vol"][4], 600)

    def test_r4_r5_missing_is_not_down_and_single_down_is_not_incident(self):
        f = Feed()
        for s in (5, 6):
            f.add("S1-1", s, 0, avail=0)    # 2 down in a row -> incident
        # slot 7 missing
        f.add("S1-1", 8, 0, avail=0)        # isolated down
        f.add("S1-1", 20, 0, avail=0)       # single down
        _, rep = f.run()
        self.assertEqual(len(rep["incidents"]), 1)
        self.assertEqual((rep["incidents"][0]["start"], rep["incidents"][0]["end"]), (5, 7))
        self.assertEqual(rep["answers"]["isolated_down_intervals_not_incidents"], 2)

    def test_r5_same_site_overlap_merges_but_touching_and_other_sites_do_not(self):
        f = Feed()
        for s in range(10, 14):
            f.add("S1-1", s, 0, avail=0)    # 10-13
        for s in range(12, 16):
            f.add("S1-2", s, 0, avail=0)    # 12-15 overlaps -> same incident
        for s in range(14, 16):
            f.add("S1-3", s, 0, avail=0)    # 14-15 also overlaps
        for s in range(30, 32):
            f.add("S1-1", s, 0, avail=0)    # 30-31
        for s in range(32, 34):
            f.add("S1-2", s, 0, avail=0)    # 32-33 touches only -> separate
        for s in range(12, 14):
            f.add("S2-1", s, 0, avail=0)    # different site -> separate
        _, rep = f.run()
        spans = sorted((i["site_id"], i["start"], i["end"]) for i in rep["incidents"])
        self.assertEqual(spans, [("S1", 10, 16), ("S1", 30, 32), ("S1", 32, 34), ("S2", 12, 14)])
        self.assertEqual(rep["incidents"][0]["cells"], ["S1-1", "S1-2", "S1-3"])

    def test_r6_planned_only_if_fully_inside_window_ist_converted(self):
        f = Feed()
        # window 05:30-06:30 IST on 7 Dec = 00:00-01:00 UTC = slots 0..12
        f.windows = [("T1", "S1", "2026-12-07 05:30", "2026-12-07 06:30")]
        for s in (2, 3, 4):
            f.add("S1-1", s, 0, avail=0)    # inside -> planned
        for s in (11, 12, 13):
            f.add("S1-2", s, 0, avail=0)    # 11-13 crosses the window end (12) -> unplanned
        for s in (3, 4):
            f.add("S2-1", s, 0, avail=0)    # inside the time but wrong site -> unplanned
        _, rep = f.run()
        by = {(i["site_id"], i["start"]): i for i in rep["incidents"]}
        self.assertTrue(by[("S1", 2)]["planned"])
        self.assertEqual(by[("S1", 2)]["ticket"], "T1")
        self.assertFalse(by[("S1", 11)]["planned"])
        self.assertEqual(by[("S1", 11)]["partly_in_window"], "T1")
        self.assertFalse(by[("S2", 3)]["planned"])

    def test_r7_prb_vendor_scale_detected_from_data_and_empty_ignored(self):
        f = Feed()
        f.add("S1-1", 0, 0, prb="20")
        f.add("S1-1", 1, 0, prb="")         # empty: left out
        f.add("S1-1", 2, 0, prb="40")
        f.add("S2-1", 0, 0, prb="0.5")      # CHARLIE ratio -> 50 %
        f.add("S2-1", 1, 0, prb="0.7")      # -> 70 %
        _, rep = f.run()
        a = rep["answers"]
        self.assertEqual(a["mean_prb_percent_by_vendor"]["ALPHA"], 30.0)
        self.assertEqual(a["mean_prb_percent_by_vendor"]["CHARLIE"], 60.0)
        self.assertEqual(rep["dictionary_check"]["CHARLIE"]["looks_like"], "ratio 0-1")

    def test_same_result_with_1_and_4_workers(self):
        f = Feed()
        for s in range(0, 40):
            for cid, _, _ in f.cells:
                f.add(cid, s, s * 1000, avail=0 if 10 <= s < 13 and cid.startswith("S1") else 300)
        _, r1 = f.run(1)
        _, r4 = f.run(4)
        self.assertEqual(r1["answers"], r4["answers"])
        self.assertEqual(r1["incidents"], r4["incidents"])


class SleepingTests(unittest.TestCase):
    def _feed(self):
        f = Feed()
        for cid in ("S1-1", "S1-2", "S2-1"):
            c1 = 0
            for s in range(C.N_SLOTS):
                c1 += 200_000_000                       # busy: 200 MB per interval all day
                f.add(cid, s, c1, rrc=40)
        return f

    def test_flags_cell_that_goes_silent_on_day2_only(self):
        f = self._feed()
        f.rows = [r for r in f.rows if not (",S1-1," in r)]
        c = 0
        for s in range(C.N_SLOTS):
            if not 330 <= s < 360:                      # silent for 30 intervals on day 2
                c += 200_000_000
            f.add("S1-1", s, c, rrc=0 if 330 <= s < 360 else 40)
        _, rep = f.run()
        self.assertEqual([x["cell_id"] for x in rep["sleeping"]], ["S1-1"])
        s = rep["sleeping"][0]
        self.assertEqual((s["start"], s["end"]), (330, 360))
        self.assertAlmostEqual(s["evidence"]["day1_mb_per_5min_same_window"], 200.0)

    def test_cell_quiet_at_the_same_time_every_day_is_not_sleeping(self):
        f = self._feed()
        f.rows = [r for r in f.rows if not (",S1-2," in r)]
        c = 0
        for s in range(C.N_SLOTS):
            if not (100 <= s % 288 < 140):              # quiet at same time of day on both days
                c += 200_000_000
            f.add("S1-2", s, c)
        _, rep = f.run()
        self.assertEqual(rep["sleeping"], [])

    def test_down_cell_is_not_sleeping(self):
        f = self._feed()
        f.rows = [r for r in f.rows if not (",S2-1," in r)]
        c = 0
        for s in range(C.N_SLOTS):
            down = 330 <= s < 360
            if not down:
                c += 200_000_000
            f.add("S2-1", s, c, avail=0 if down else 300)
        _, rep = f.run()
        self.assertEqual(rep["sleeping"], [])           # that is an incident, not a sleeping cell
        self.assertEqual(len(rep["incidents"]), 1)


if __name__ == "__main__":
    unittest.main()
