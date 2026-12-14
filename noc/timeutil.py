"""Interval index <-> time helpers. Interval 0 starts at FEED_START."""
from datetime import datetime, timedelta, timezone

from .config import FEED_START, IST_OFFSET, N_SLOTS, SLOT_SECONDS

_cache = {}


def slot_of(ts):
    """'2026-12-07T00:05:00Z' -> 1.  Returns -1 for bad / off-grid / out-of-feed times.
    Only ~576 distinct strings occur, so results are cached."""
    s = _cache.get(ts)
    if s is None:
        try:
            dt = datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
            secs = (dt - FEED_START).total_seconds()
            s = int(secs // SLOT_SECONDS) if secs % SLOT_SECONDS == 0 else -1
            if not 0 <= s < N_SLOTS:
                s = -1
        except ValueError:
            s = -1
        _cache[ts] = s
    return s


def slot_dt(slot):
    return FEED_START + timedelta(seconds=SLOT_SECONDS * slot)


def utc_iso(slot):
    return slot_dt(slot).strftime("%Y-%m-%dT%H:%M:%SZ")


def ist_str(slot):
    return (slot_dt(slot) + IST_OFFSET).strftime("%Y-%m-%d %H:%M")
