#!/usr/bin/env python3
"""questions_at_once.py <label> <table> [--queries file] [--levels 1,2,4,...]
                        [--seconds 30] [--server-args "..."]

Run ON a node: what a reader does with many questions at once. One reader of
the table is started and asked every question of the file once, in turn, so
that it holds what a reader in use holds. Then, for each level N, N askers
ask without pause for --seconds, each going round the questions from a place
of its own, while the reader's memory, its processor time and its own count
of questions under way are read every second.

A line a level is appended to <out>/questions-at-once.jsonl: the questions
answered a second, how long an answer took (median, 90th and 99th percentile,
longest), what was not answered and how it was told (status and kind), the
most the reader held, the processors it used, and the most its questions
held together by its own count.
"""
import argparse
import http.client
import json
import os
import subprocess
import threading
import time
import urllib.request

p = argparse.ArgumentParser()
p.add_argument("label")
p.add_argument("table")
p.add_argument("--queries", default="bench/corpus-questions/hard1/queries.json")
p.add_argument("--levels", default="1,2,4,8,16,32,64,128")
p.add_argument("--seconds", type=float, default=30)
p.add_argument("--binary", default=os.environ.get("SIGLAKE_BIN", "/data/target/release/siglake"), help="the program `siglake`: its `query` command starts the reader's program, siglake-query, from beside it")
p.add_argument("--server-args", default="")
p.add_argument("--port", type=int, default=7291)
p.add_argument("--out", default="/data/results")
a = p.parse_args()

HOST = "127.0.0.1"
questions = [q["sql"] for q in json.load(open(a.queries))]
env = {k: v for k, v in os.environ.items() if k != "SIGLAKE_CATALOG"}
log = open(f"{a.out}/questions-at-once.{a.label}.reader.log", "w")
reader = subprocess.Popen([a.binary, "query", "--table", f"hippo={a.table}", "--listen", f"{HOST}:{a.port}"] + a.server_args.split(), stdout=log, stderr=log, env=env)


def get(path):
    with urllib.request.urlopen(f"http://{HOST}:{a.port}{path}", timeout=10) as reply:
        return reply.read().decode()


def metric(text, name):
    for line in text.splitlines():
        if line.startswith(name + " "):
            return float(line.split()[1])
    return None


def ask(connection, sql):
    """(status, kind or None, seconds, the connection to go on with)."""
    started = time.time()
    try:
        connection.request("POST", "/api/v1/sql", body=json.dumps({"query": sql}), headers={"content-type": "application/json"})
        reply = connection.getresponse()
        body = reply.read()
        kind = None
        if reply.status != 200:
            try:
                kind = json.loads(body).get("kind")
            except ValueError:
                kind = "unread"
        return reply.status, kind, time.time() - started, connection
    except OSError as err:
        connection.close()
        return 0, type(err).__name__, time.time() - started, http.client.HTTPConnection(HOST, a.port, timeout=600)


def rss_bytes():
    with open(f"/proc/{reader.pid}/status") as file:
        for line in file:
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    return 0


def cpu_seconds():
    with open(f"/proc/{reader.pid}/stat") as file:
        fields = file.read().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def percentile(sorted_values, share):
    return sorted_values[min(len(sorted_values) - 1, int(len(sorted_values) * share))] if sorted_values else None


try:
    until = time.time() + 120
    while True:
        try:
            if get("/readyz").strip() == "ok":
                break
        except OSError:
            pass
        assert time.time() < until and reader.poll() is None, "the reader did not say it was ready"
        time.sleep(0.1)
    version = subprocess.run([a.binary, "--version"], stdout=subprocess.PIPE).stdout.decode().strip()
    # Every question once, in turn: what a reader in use holds.
    connection = http.client.HTTPConnection(HOST, a.port, timeout=600)
    started = time.time()
    for sql in questions:
        status, kind, _, connection = ask(connection, sql)
        assert status == 200, (status, kind, sql)
    connection.close()
    print(f"{a.label}: every question once in {time.time() - started:.1f} s; the reader holds {rss_bytes() / 2**30:.1f} GiB", flush=True)

    for level in [int(n) for n in a.levels.split(",")]:
        stop = threading.Event()
        taken = [[] for _ in range(level)]
        not_answered = [{} for _ in range(level)]

        def asker(k):
            connection = http.client.HTTPConnection(HOST, a.port, timeout=600)
            at = (k * 7) % len(questions)
            while not stop.is_set():
                status, kind, seconds, connection = ask(connection, questions[at])
                at = (at + 1) % len(questions)
                if status == 200:
                    taken[k].append(seconds)
                else:
                    why = f"{status} {kind}"
                    not_answered[k][why] = not_answered[k].get(why, 0) + 1
                    # What is told to come back waits a moment, as a client would.
                    time.sleep(0.05)
            connection.close()

        samples = []

        def sampler():
            while not stop.is_set():
                try:
                    text = get("/metrics")
                    samples.append((rss_bytes(), metric(text, "siglake_query_questions_under_way"), metric(text, "siglake_query_questions_memory_bytes")))
                except OSError:
                    pass
                stop.wait(1.0)

        cpu_before, began = cpu_seconds(), time.time()
        threads = [threading.Thread(target=asker, args=(k,)) for k in range(level)] + [threading.Thread(target=sampler)]
        for thread in threads:
            thread.start()
        time.sleep(a.seconds)
        stop.set()
        for thread in threads:
            thread.join()
        lasted = time.time() - began
        cpu = cpu_seconds() - cpu_before
        answers = sorted(seconds for per in taken for seconds in per)
        refused = {}
        for per in not_answered:
            for why, n in per.items():
                refused[why] = refused.get(why, 0) + n
        text = get("/metrics")
        line = {
            "label": a.label, "table": a.table, "program": version, "server_args": a.server_args, "questions": len(questions),
            "at_once": level, "seconds": round(lasted, 1), "answered": len(answers), "answered_per_s": round(len(answers) / lasted, 1),
            "ms_p50": round(1000 * percentile(answers, 0.5), 1) if answers else None, "ms_p90": round(1000 * percentile(answers, 0.9), 1) if answers else None,
            "ms_p99": round(1000 * percentile(answers, 0.99), 1) if answers else None, "ms_max": round(1000 * answers[-1], 1) if answers else None,
            "not_answered": refused, "reader_rss_bytes_most": max((s[0] for s in samples), default=None),
            "under_way_most": max((s[1] or 0 for s in samples), default=None), "questions_held_bytes_most": max((s[2] or 0 for s in samples), default=None),
            "questions_held_peak_bytes": metric(text, "siglake_query_questions_memory_peak_bytes"), "processors_used": round(cpu / lasted, 1),
        }
        with open(f"{a.out}/questions-at-once.jsonl", "a") as file:
            file.write(json.dumps(line) + "\n")
        print(json.dumps(line), flush=True)
        assert reader.poll() is None, "the reader ended"
finally:
    reader.terminate()
    try:
        reader.wait(timeout=30)
    except subprocess.TimeoutExpired:
        reader.kill()
print(f"QUESTIONS-AT-ONCE-DONE {a.label}", flush=True)
