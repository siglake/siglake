#!/usr/bin/env python3
"""The files of a table's late rows, by what they hold, and what a question about one day opens.

    late_lanes.py <table location> [<table location> ...]

A file is one of four kinds by its name and the times of its rows, as the
merges tell them apart: the rows that came on time (`own`), the late rows of
one UTC day (`day`), the late rows of several days (`mixed`), and the late
rows of the days a fold gave no files of their own (`thin`).

Prints one JSON line a table:

    files, rows                    the table's
    own, day, mixed, thin          the files and rows of each kind
    days_with_late_files           the days that have late rows in files of their own
    most_late_files_a_day          the most such files one day has
    mixed_spans_days               the days each file of late rows of several days spans:
                                   the least, the middle one and the most
    a_day_opens                    for the days the rows that came on time are of, the files
                                   whose rows' times cover any of the day: the middle day's
                                   count and the most, for all files and for late files alone
"""
import json
import os
import statistics
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import table_files  # noqa: E402

DAY = 86_400_000_000_000


def kind(f):
    name = f["path"].rsplit("/", 1)[-1]
    if not name.startswith("late-"):
        return "own"
    if name.startswith("late-thin-"):
        return "thin"
    return "day" if f["min_ts_ns"] // DAY == f["max_ts_ns"] // DAY else "mixed"


for location in sys.argv[1:]:
    doc = table_files.whole(location)
    files = [f for m in doc["manifests"] for f in m["files"]]
    by = {k: [f for f in files if kind(f) == k] for k in ("own", "day", "mixed", "thin")}
    out = {"table": location.rstrip("/"), "files": len(files), "rows": sum(f["rows"] for f in files)}
    for k, of in by.items():
        out[k] = {"files": len(of), "rows": sum(f["rows"] for f in of)}
    a_day = {}
    for f in by["day"]:
        a_day[f["min_ts_ns"] // DAY] = a_day.get(f["min_ts_ns"] // DAY, 0) + 1
    out["days_with_late_files"] = len(a_day)
    out["most_late_files_a_day"] = max(a_day.values(), default=0)
    spans = sorted(f["max_ts_ns"] // DAY - f["min_ts_ns"] // DAY + 1 for f in by["mixed"])
    out["mixed_spans_days"] = [spans[0], spans[len(spans) // 2], spans[-1]] if spans else []
    if by["own"]:
        # The days nearly all the rows are of: those the files of rows that
        # came on time begin in.
        days = sorted({f["min_ts_ns"] // DAY for f in by["own"]})
        late = [f for f in files if kind(f) != "own"]

        def covering(of, day):
            return sum(1 for f in of if f["min_ts_ns"] // DAY <= day <= f["max_ts_ns"] // DAY)

        opened = [covering(files, day) for day in days]
        opened_late = [covering(late, day) for day in days]
        out["a_day_opens"] = {
            "days": len(days),
            "files_middle": statistics.median(opened),
            "files_most": max(opened),
            "late_files_middle": statistics.median(opened_late),
            "late_files_most": max(opened_late),
        }
    print(json.dumps(out))
