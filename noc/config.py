"""All tunable constants live here, so a live change is a one-line edit."""
from datetime import datetime, timedelta, timezone

HANDOVER_REF = "NOC-8493"          # must be on every JSON document the API returns

# ---- the feed ------------------------------------------------------------
FEED_START = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)
SLOT_SECONDS = 300                 # one interval = 5 minutes
N_SLOTS = 576                      # 48 h * 12
DAY2_START = 288                   # day 2 starts at interval 288
IST_OFFSET = timedelta(hours=5, minutes=30)

REQUIRED_COLUMNS = [
    "ingest_seq", "ts", "cell_id", "dl_bytes_total", "prb_util",
    "rrc_conn", "drop_calls", "call_attempts", "avail_sec",
]

# ---- rules ---------------------------------------------------------------
<<<<<<< HEAD
MIN_INCIDENT_RUN = 3               # R5 (changed by the change request): 3+ down intervals in a row
=======
MIN_INCIDENT_RUN = 2               # R5: 2+ down intervals in a row
>>>>>>> c80d178a225d27429b1db0e15ca69f30575e12bc
MERGE_TOUCHING = False             # R5: back-to-back (not overlapping) incidents stay separate

# ---- sleeping cells (our own method, see README) -------------------------
SLEEP_MIN_RUN = 6                  # at least 6 intervals (30 min) of silence
SLEEP_BASELINE_HALF_WINDOW = 1     # baseline = median of day-1 slots t-1, t, t+1
SLEEP_BASELINE_MIN_BYTES = 25_000_000   # day-1 level must be "normally busy" (per 5 min)
SLEEP_QUIET_FRACTION = 0.02        # "no traffic" = at most 2 % of the day-1 level

# ---- streaming pipeline --------------------------------------------------
BATCH_LINES = 4000                 # raw lines per message to a worker
QUEUE_DEPTH = 32                   # max queued batches per worker (back-pressure)
