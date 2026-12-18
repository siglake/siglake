#!/usr/bin/env python3
"""eks_measures_node.py: the part of scripts/eks_measures.sh that is run ON
a test node, outside the cluster, through the readers' load balancer.

  asks <query host:port> <token> <table> <at once> <seconds> [<questions file>]
      So many askers for so long, each asking the questions of the file in
      turn (the hard corpus's 57 unless told) of the table, each from where
      the one before it began plus one. An asker makes its connection anew
      every eight questions: the load balancer picks a pod for a
      connection, so a pod that is added is asked only by connections made
      after it. Prints one JSON line: the questions answered and refused,
      by the status and kind of each refusal, and by stretches of thirty
      seconds how many were answered and how long the middle one and the
      slowest in a hundred took.
"""
import http.client
import json
import sys
import threading
import time

what = sys.argv[1]
assert what == "asks", what
target, token, table, at_once, seconds = sys.argv[2], sys.argv[3], sys.argv[4], int(sys.argv[5]), float(sys.argv[6])
path = sys.argv[7] if len(sys.argv) > 7 else "bench/corpus-questions/hard1/queries.json"
questions = [q["sql"].replace(" FROM hippo", f" FROM {table}") for q in json.load(open(path))]
assert all(f" FROM {table}" in q for q in questions)
host, port = target.rsplit(":", 1)
EVERY, STRETCH = 8, 30
started = time.time()
lock = threading.Lock()
answered = []  # (seconds since the start, seconds it took)
refused = {}


def asker(k):
    connection, asked, n = None, 0, k * 7
    while time.time() - started < seconds:
        if connection is None or asked >= EVERY:
            if connection is not None:
                connection.close()
            connection, asked = http.client.HTTPConnection(host, int(port), timeout=120), 0
        sql = questions[n % len(questions)]
        n += 1
        asked += 1
        began = time.time()
        try:
            connection.request("POST", "/api/v1/sql", body=json.dumps({"query": sql}), headers={"content-type": "application/json", "authorization": f"Bearer {token}"})
            reply = connection.getresponse()
            body = reply.read()
            took = time.time() - began
            if reply.status == 200:
                with lock:
                    answered.append((began - started, took))
                continue
            try:
                kind = json.loads(body).get("kind")
            except ValueError:
                kind = "unread"
            key = f"{reply.status} {kind}"
        except OSError as err:
            key = type(err).__name__
            connection.close()
            connection = None
        with lock:
            refused[key] = refused.get(key, 0) + 1
        time.sleep(0.2)
    if connection is not None:
        connection.close()


threads = [threading.Thread(target=asker, args=(k,)) for k in range(at_once)]
for thread in threads:
    thread.start()
for thread in threads:
    thread.join()
lasted = time.time() - started


def of(values, share):
    values = sorted(values)
    return round(values[min(len(values) - 1, int(len(values) * share))] * 1000, 1) if values else None


stretches = []
for s in range(int(seconds // STRETCH) + 1):
    took = [t for at, t in answered if s * STRETCH <= at < (s + 1) * STRETCH]
    if took:
        stretches.append({"from_s": s * STRETCH, "answered": len(took), "ms_p50": of(took, 0.5), "ms_p99": of(took, 0.99)})
print(json.dumps({"table": table, "at_once": at_once, "seconds": round(lasted, 1), "began_unix": round(started, 1), "questions": len(questions),
                  "answered": len(answered), "answered_per_s": round(len(answered) / lasted, 1), "refused": refused,
                  "ms_p50": of([t for _, t in answered], 0.5), "ms_p99": of([t for _, t in answered], 0.99), "stretches": stretches}))
