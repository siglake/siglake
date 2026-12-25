"""The cases of "a long value over a part of a request's rows", one JSON object a line, for `late.py PROGRAMS OUT --again FILE`.

    python3 partcases.py fields|sizes|several|each > cases.jsonl
"""
import json
import sys

B = {"signal": "logs", "where": "a scope's name", "text": "same", "size": 1 << 20, "rows": 1 << 20, "times": 1, "days": 1, "share": 0.0499, "back": 0}
SAID = ("a scope's name", "a scope's version", "a scope's schema", "a resource's schema", "a service's name", "a resource's attribute", "a scope's attribute")
OF_A_METRIC = ("a metric's name", "a metric's description", "a metric's unit")


def cases(which):
    if which == "fields":  # 1 MiB over 52,323 of 1,048,576 rows
        for sig in ("logs", "traces", "gauge"):
            for where in SAID + (OF_A_METRIC if sig == "gauge" else ()):
                yield dict(B, signal=sig, where=where)
        yield dict(B, back=3, days=2)
        yield dict(B, back=3, days=2, where="a resource's schema")
    if which == "all":  # each field of each kind of row over a part of them, and two fields over all
        for sig in ("logs", "traces", "events", "gauge", "histogram", "exponential", "summary"):
            for where in SAID + (OF_A_METRIC if sig not in ("logs", "traces", "events") else ()):
                yield dict(B, signal=sig, where=where)
            for where in ("a scope's name", "a resource's schema"):
                yield dict(B, signal=sig, where=where, apart=False, rows=100_000, share=0.5)
    if which == "sizes":  # a name's length and how many rows have it, by halves
        for rows in (943_718, 471_859, 235_929, 117_964, 58_982, 29_491):
            for size in (200, 400, 800, 1600, 3200, 6400, 12_800, 25_600, 51_200):
                if 180e6 < size * rows < 3e9:
                    yield dict(B, size=size, share=rows / (1 << 20))
    if which == "several":  # small requests, close together
        for size, times in ((200, 8), (400, 8), (800, 8), (1600, 8), (200, 24), (50, 24)):
            yield dict(B, size=size, share=0.9, times=times)
    if which == "each":  # for a server of many workers
        for size in (1 << 20, 100_000, 20_000):
            yield dict(B, size=size)
            yield dict(B, size=size, times=16)


for case in cases(sys.argv[1]):
    print(json.dumps(case))
