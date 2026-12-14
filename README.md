Receipt: DGP1.eyJ2IjoxLCJyIjoiMjMxMTA0IiwibiI6IktodXNoaSBTZW5naGFuaSIsInMiOjE3OTcyMjcyNjQ1NjgsImEiOnsiYTIiOiI2Nyw1MDcuODg4IEdCIiwiYTMiOiIyNCIsImE0IjoiNDIuMDkgJSIsImExIjoiMjczMDM3IiwiYTUiOiJNSDI4MTItMSwgTUg3MjYwLTEsIE1IMjExMS0zLCBNSDE0NjYtMywgTUg0MDIwLTEiLCJhNiI6IjY3NTIwLjI1IiwiYTciOiIyMiJ9LCJ0Ijp7ImEyIjpbMzQ2MzAxNywzNDYzMDE3XSwiYTMiOlszNDg0MzcxLDM1Njk0NTZdLCJhNCI6WzM0OTc3MzMsMzQ5NzczM10sImExIjpbMzU1MzQ3MiwzNTUzNDcyXSwiYTUiOlszNTg5MjYyLDM1ODkyNjJdLCJhNiI6WzU5NDg3NjMsNTk0ODc2M10sImE3IjpbNTk2NjE3Nyw1OTY2MTc3XX0sImNyIjo0ODU4MTM5LCJnIjo5NDgxNzk3fQ.1pa4zc4

# Night shift handover

Streaming pipeline + detection + web console for the DigiPlus IT campus assessment (reference `NOC-8493`).
Pure Python standard library: no `pip install`, no database, no login. Run on Windows (my laptop) and on Linux with Python 3.12 (needs 3.9+).

## Run it

```bash
# 1. put the three files you downloaded into ./data  (kpi_5min.csv, cells.csv, maintenance.csv)
# 2. read the feed, detect, and open the console:
python -m noc run --workers 4          # then open http://127.0.0.1:8000/

# or in two steps
python -m noc build --workers 4        # writes out/results.json and prints every number
python -m noc serve --port 8000

<<<<<<< HEAD
python -m noc update --late data/kpi_late.csv   # apply late rows to the saved tables (original file NOT re-read)
=======
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
python -m noc bench                    # rows/sec with 1, 2 and 4 workers  (writes out/bench.md)
python -m unittest discover -s tests   # rule tests on tiny synthetic feeds
python tools/crosscheck_pandas.py      # optional: independent pandas re-computation (needs pandas)
```

The data files are not committed (`.gitignore`).

## How it works

| Step | Where | What |
|---|---|---|
| Stream | `noc/pipeline.py` | Main process reads the CSV **one line at a time**, looks only at the `cell_id` field, and sends batches of raw lines to the worker that owns that cell (`crc32(cell_id) % workers`). Queues are bounded, so a slow worker slows the reader instead of filling memory. |
| Clean | worker | Keeps the row with the **highest `ingest_seq`** per (cell, interval) (R1). Late rows are fine because rows are placed by their timestamp, not by arrival (R2). Then walks each cell **in time order** and computes traffic (R3): first reading = 0, lower than previous = restart so volume = reading, otherwise the difference to the previous reading that exists (also across gaps). |
<<<<<<< HEAD
| Detect | `noc/detect.py` | Down = `avail_sec == 0` only (R4). Incident = `MIN_INCIDENT_RUN` (now 3, see the change request below) or more consecutive down intervals on a cell; a missing row ends a run (R5). Runs on the same site that overlap in time become one incident. Planned = whole incident inside a maintenance window of that site, windows converted IST to UTC (R6). PRB averaged over non-empty readings (R7). |
=======
| Detect | `noc/detect.py` | Down = `avail_sec == 0` only (R4). Incident = 2+ consecutive down intervals on a cell; a missing row ends a run (R5). Runs on the same site that overlap in time become one incident. Planned = whole incident inside a maintenance window of that site, windows converted IST to UTC (R6). PRB averaged over non-empty readings (R7). |
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
| Serve | `noc/server.py` | JSON API + one static page. Every JSON document (including errors) has top-level `"handover_ref": "NOC-8493"`. |

Memory: workers keep a 576-slot table per cell (about 276k small tuples in total), not the file.
Decommissioned cells: intervals at or after `decommissioned_at` are shown as "decommissioned", not missing, and are never sleeping or down.

### API

`GET /api/summary` · `/api/answers` · `/api/incidents[?planned=true|false&site=MH1234]` · `/api/sleeping` · `/api/heatmap` · `/api/cell/<cell_id>` · `/api/health`

## What was wrong in the data dictionary

The dictionary says **BRAVO** sends PRB as a 0 to 1 ratio. The data says **CHARLIE** does (CHARLIE max 0.995, mean 0.42; ALPHA and BRAVO max 99.5, mean 42).
The code does not hard-code a vendor: it looks at each vendor's readings and multiplies by 100 only for a vendor whose maximum is at most 1. The check is printed in the console and in `/api/summary` (`dictionary_check`).

## Sleeping cells: my method

A cell is a sleeping suspect when, on day 2, for **at least 6 intervals (30 min)**:
1. it says it is up (`avail_sec > 0`), and
2. its traffic is at most **2 %** of its own day-1 level at the same time of day, and
3. that day-1 level was busy: the median of the same slot and its two neighbours on day 1 is at least **25 MB per 5 minutes**.

Why: many cells are quiet every night (zero traffic at the same hours on both days). Comparing with the same time yesterday removes them, and the "busy before" condition removes cells that are always near zero. Down intervals are excluded by condition 1 (that is an incident, not a sleeping cell). A missing row neither extends nor breaks a stretch. The cell's first reading (forced to 0 by R3) is never used as a baseline.
Evidence shown per suspect: traffic and users and PRB, day 1 vs day 2 in the same window, availability, and the 48 h traffic curve. Thresholds are in `noc/config.py`.

## Throughput

Measured on my Windows laptop with `python -m noc bench` (best of 3, 278,522 rows):

| workers | rows | seconds | rows/sec | speed-up |
|---|---|---|---|---|
| 1 | 278,522 | 1.06 | 262,055 | 1.00x |
| 2 | 278,522 | 0.59 | 469,886 | 1.79x |
| 4 | 278,522 | 0.42 | 655,385 | 2.50x |

A normal `python -m noc run --workers 4` read the whole feed in about 0.57 s (about 490,000 rows/sec).

Note: "1 worker" still has the reader process plus one worker process. The reader only splits each line once to find the cell, and the parsing is done in the workers. The speed-up is below 4x because the reader process is still one process and the results have to be merged at the end.

<<<<<<< HEAD
## Change request: late rows and the 3-interval rule

1. **Late rows** (`kpi_late.csv`, 99 rows, all more than 2 h late): `python -m noc build` saves the cleaned per-cell tables (`out/state.pkl`). `python -m noc update --late data/kpi_late.csv` streams only the late file through the same workers into those tables, so the 278k-row original is not read again (about 0.5 s instead of re-reading everything). R1 still decides each duplicate: the highest `ingest_seq` wins, so a late row replaces a reading only if it has a higher sequence number, and a lower one is ignored. 24 late rows replaced existing readings and 75 filled gaps.
2. **New rule**: incidents need 3 down intervals in a row. One line, `MIN_INCIDENT_RUN = 3` in `noc/config.py`; detection is re-run from the saved tables.
3. **Checks**: the update gives exactly the same answers as re-running everything on original + late rows (tested in `tests/test_rules.py`), and `python tools/crosscheck_pandas.py data out/results.json data/kpi_late.csv` re-computes the numbers independently with pandas.

Result after the change: total traffic 67,520.248 GB and 22 unplanned incidents (30 incidents in total, 8 planned).

=======
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
## How a change is handled

Rules and numbers are kept apart so a change does not mean starting again:
- thresholds and switches are in `noc/config.py` (incident length, merging, sleeping-cell limits);
- traffic rules (R3) are in the finalise step of `noc/pipeline.py`;
- incident, planned and sleeping rules are in `noc/detect.py` (`down_runs`, `merge_site_runs`, `classify`, `sleeping_runs`);
- `python -m unittest discover -s tests` re-checks every rule, and `python -m noc build` reprints all numbers.

## What I cut

- Results are computed at the end of the stream, not incrementally (the 2-hour late-row limit would allow finalising old intervals early; I did not need it for 48 h of data).
- No auto-refresh and no live feed: the console shows the result of the last `build`.
- Sorting in the incident table is basic; no pagination (32 incidents).
- No authentication, as asked.

## Judgement calls (worth knowing)

- "Overlap" for incidents on one site means the time ranges intersect; incidents that only touch end-to-start stay separate (`MERGE_TOUCHING` in `config.py`; on this dataset the answer is the same either way).
<<<<<<< HEAD
- A single missing row between two down intervals splits them (R4: missing is not down). No such pattern occurs in this dataset, before or after the late rows.
=======
- A single missing row between two down intervals splits them (R4: missing is not down). No such pattern occurs in this dataset.
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
- An incident that starts inside a window but ends after it is **unplanned** (R6 says fully inside); the console notes which ticket it partly overlaps.
- Two approved windows show no down intervals at all (the work did not happen); the console lists this.

## AI tools

I used an AI assistant to help write and review the code and tests, then read and ran all of it. I can explain every module.
