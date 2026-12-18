#!/usr/bin/env python3
"""reader_bounded.py <label> <table's location, or its name in the catalog> <askers> <seconds> [-- <reader arguments>]: on a node.

A reader just started in a control group that may hold so much memory and no
more (LIMIT, 8G unless told: what the manifests give a reader's container;
"none" for no group), then asked the hard corpus's questions without pause by
so many askers (scripts/eks_measures_node.py asks). A group past its limit
has its process killed, as a container under Kubernetes is: the check is
that the reader is not, and says what it did instead.

Every 100 ms: what the group holds (memory.current) and of what kinds
(the process's own pages, pages of files, the kernel's, of which sockets'),
the process's own memory, the bytes its allocator counts live and taken from
the machine, the questions under way and what the reader counts them as
holding.

One line to /data/results/reader-bounded.jsonl and to standard output: the
group's limit and the most it held, how often it stood at the limit (the
kernel then takes back what it can before it kills), how often its process
was killed for memory, whether the reader ended by itself, what the reader said it lets
questions hold, the questions answered, those given up for memory (507) and
those refused or failed otherwise, and how long the answers took.

READER names the program (the node's build unless told), HEAP a size in
bytes from which the places that allocate are remembered (not unless told),
GIVEN what else the reader finds in its environment ("NAME=value ..."):
for a table named as the catalog has it (workspace.table), SIGLAKE_CATALOG
and what it needs; the reader is then told no table and finds it at the
first question, as the readers of several tables do,
QUESTIONS a file of questions other than the hard corpus's,
TOKEN the token everything is asked with, of a reader given tokens
(`-- --tokens <file>`): one that may ask of every workspace, which the
reader's `/stats` and `/heap` are for as well as the questions.
"""
import re
import http.client, json, os, signal, subprocess, sys, threading, time

args = sys.argv[1:]
extra = []
if "--" in args:
    extra = args[args.index("--") + 1:]
    args = args[:args.index("--")]
label, location, askers, seconds = args[0], args[1], int(args[2]), float(args[3])
reader = os.environ.get("READER") or os.environ.get("SIGLAKE_BIN", "/data/target/release/siglake")
limit = os.environ.get("LIMIT", "8G")
token = os.environ.get("TOKEN", "none")
port = 7293
unit = f"siglake-reader-{label}"
group = f"/sys/fs/cgroup/system.slice/{unit}.scope"
log_path = f"/data/results/reader-bounded.{label}.log"
log = open(log_path, "w")
# A table's location, or its name in the catalog: the reader is then told no table and finds it at the first
# question that names it, as the readers of several tables do (deploy/k8s/components/tables).
named = not location.startswith("s3://")
table = location if named else "hippo"
command = [reader, "query"] + ([] if named else ["--table", f"hippo={location}"]) + ["--region", "us-west-2", "--listen", f"127.0.0.1:{port}"] + extra
# What the reader is started with in its environment.
given = dict(pair.split("=", 1) for pair in os.environ.get("GIVEN", "").split())
if os.environ.get("HEAP"):
    given["SIGLAKE_HEAP_SITES"] = os.environ["HEAP"]
if limit != "none":
    under = ["sudo", "systemd-run", "--scope", "--quiet", "--collect", f"--unit={unit}", "-p", f"MemoryMax={limit}", "-p", "MemorySwapMax=0", f"--uid={os.getuid()}", f"--gid={os.getgid()}"]
    under += [f"--setenv={name}={value}" for name, value in given.items()]
    process = subprocess.Popen(under + command, stdout=log, stderr=subprocess.STDOUT)
else:
    process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, env=dict(os.environ, **given))


def get(what):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    connection.request("GET", what, headers={"authorization": f"Bearer {token}"})
    reply = connection.getresponse()
    return reply.status, reply.read().decode()


def of_group(name):
    try:
        return open(f"{group}/{name}").read()
    except OSError:
        return ""


began = time.time()
while True:
    try:
        if get("/readyz")[0] == 200:
            break
    except OSError:
        pass
    assert process.poll() is None and time.time() - began < 120, "the reader did not start"
    time.sleep(0.05)
# The reader itself: the group's one process, or the one started.
pids = [int(p) for p in of_group("cgroup.procs").split()] if limit != "none" else [process.pid]
assert len(pids) == 1, pids
pid = pids[0]


def own():
    try:
        for line in open(f"/proc/{pid}/status"):
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    except OSError:
        return None


def metric(text, name):
    for line in text.splitlines():
        if line.startswith(name + " "):
            return float(line.split()[1])


samples, over = [], threading.Event()
# What the group held at its fullest sample, and all that it says of it.
fullest = [0, ""]
places = [0, ""]


def watch():
    while not over.is_set():
        try:
            stats = json.loads(get("/stats")[1])
            text = get("/metrics")[1]
            held = of_group("memory.current").strip()
            whole = of_group("memory.stat")
            parts = dict(line.split() for line in whole.splitlines())
            if held and int(held) > fullest[0]:
                fullest[0], fullest[1] = int(held), whole
            # With the places remembered: those that held the most when the most was live.
            if os.environ.get("HEAP") and (stats.get("heap_live_bytes") or 0) > places[0]:
                places[0], places[1] = stats["heap_live_bytes"], get("/heap")[1]
            samples.append({"s": round(time.time() - began, 2), "group": int(held) if held else None, "own": own(), "live": stats.get("heap_live_bytes"), "committed": stats.get("heap_committed_bytes"),
                            "parts": {name: int(parts[name]) for name in ("anon", "file", "kernel", "sock") if name in parts},
                            "under_way": metric(text, "siglake_query_questions_under_way"), "counted": metric(text, "siglake_query_questions_memory_bytes"),
                            "scans": metric(text, "siglake_query_scans_memory_bytes")})
        except (OSError, ValueError):
            pass
        time.sleep(0.1)


# FIRST=1: one question is asked and answered before the askers begin, so that they do not meet a reader that
# has not yet found or read its table.
if os.environ.get("FIRST"):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=120)
    connection.request("POST", "/api/v1/sql", body=json.dumps({"query": f"SELECT count(*) FROM {table}"}), headers={"content-type": "application/json", "authorization": f"Bearer {token}"})
    reply = connection.getresponse()
    print("first:", reply.status, reply.read()[:200], file=sys.stderr)
watcher = threading.Thread(target=watch)
watcher.start()
asks = ["asks", f"127.0.0.1:{port}", token, table, str(askers), str(seconds)] + ([os.environ["QUESTIONS"]] if os.environ.get("QUESTIONS") else [])
asked = subprocess.run([sys.executable, os.path.join(os.path.dirname(os.path.abspath(__file__)), "eks_measures_node.py")] + asks, capture_output=True, text=True)
over.set()
watcher.join()
ended = process.poll()
try:
    final = get("/metrics")[1]
except OSError:
    final = ""
events = dict(line.split() for line in of_group("memory.events").splitlines())
peak = of_group("memory.peak").strip()
try:
    os.kill(pid, signal.SIGTERM)
except OSError:
    pass
try:
    process.wait(timeout=90)
except subprocess.TimeoutExpired:
    process.kill()
log.close()
said = [line.strip() for line in open(log_path, errors="replace") if "may hold" in line or "answered at once" in line]
said = [line for line in said if not line.startswith("first:")]
answers = json.loads(asked.stdout.strip().splitlines()[-1]) if asked.stdout.strip() else {"error": asked.stderr[-300:]}
refused = answers.get("refused") or {}
gib = lambda b: None if b is None else round(b / 2**30, 2)
most = lambda key: max((s for s in samples if s[key] is not None), key=lambda s: s[key], default=None)
top = most("group") or most("own")
out = {
    "label": label, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "table": location, "askers": askers, "seconds": seconds, "reader": reader, "reader_arguments": extra,
    # A catalog's address is recorded without its password.
    "reader_given": {name: re.sub(r"(://[^:/@]+):[^@]+@", r"\1:***@", value) for name, value in given.items()},
    "limit": limit, "group_held_most_gib": gib(int(peak)) if peak else None, "killed_for_memory": int(events.get("oom_kill", 0)) if events else None,
    "times_at_the_limit": int(events.get("max", 0)) if events else None,
    "reader_ended_by_itself": ended, "reader_said": said,
    "at_the_most": top and {"s": top["s"], "group_gib": gib(top["group"]), "own_gib": gib(top["own"]), "live_gib": gib(top["live"]), "committed_gib": gib(top["committed"]),
                            "questions_under_way": top["under_way"], "counted_for_questions_gib": gib(top["counted"]),
                            "of_the_group_gib": {name: gib(held) for name, held in top["parts"].items()}},
    "counted_for_questions_most_gib": (most("counted") or {}).get("counted") and gib(most("counted")["counted"]),
    "questions_under_way_most": (most("under_way") or {}).get("under_way"),
    "scans_room_gib": {name: (lambda held: None if held is None else gib(held))(metric(final, f"siglake_query_scans_memory_{name}_bytes")) for name in ("limit", "peak")},
    "scans_waited": {"row_groups": metric(final, "siglake_query_scans_waited_row_groups"), "s": metric(final, "siglake_query_scans_waited_s")},
    "refused_past_full": {"times": metric(final, "siglake_query_memory_full_refusals"),
                          "past_gib": (lambda full: None if full is None else gib(full))(metric(final, "siglake_query_memory_full_bytes"))},
    "scans_eased": {"row_groups": metric(final, "siglake_query_scans_eased_row_groups"), "s": metric(final, "siglake_query_scans_eased_s"),
                    "past_gib": (lambda high: None if high is None else gib(high))(metric(final, "siglake_query_memory_high_bytes"))},
    "at_the_end": samples and {"group_gib": gib(samples[-1]["group"]), "own_gib": gib(samples[-1]["own"]), "live_gib": gib(samples[-1]["live"])},
    "samples": len(samples),
    "answered": answers.get("answered"), "answered_per_s": answers.get("answered_per_s"),
    "given_up_for_memory": refused.get("507 memory", 0), "refused_or_failed_otherwise": {k: v for k, v in refused.items() if k != "507 memory"},
    "reader_counts": {name: metric(final, f"siglake_query_{name}") for name in ("questions", "questions_out_of_memory", "questions_refused", "questions_failed")},
    "ms_p50": answers.get("ms_p50"), "ms_p99": answers.get("ms_p99"),
}
out["same"] = bool(ended is None and not out["killed_for_memory"] and answers.get("answered") and not out["refused_or_failed_otherwise"])
json.dump(samples, open(f"/data/results/reader-bounded.{label}.samples.json", "w"))
open(f"/data/results/reader-bounded.{label}.stat", "w").write(fullest[1])
if places[1]:
    open(f"/data/results/reader-bounded.{label}.heap", "w").write(places[1])
with open("/data/results/reader-bounded.jsonl", "a") as results:
    results.write(json.dumps(out) + "\n")
print(json.dumps(out))
