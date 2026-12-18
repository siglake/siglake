#!/usr/bin/env python3
"""Names for what `GET /heap` lists: the places whose live blocks hold the most.

    heap_sites.py <http://host:port/heap or a file of its answer> <the program's file> [places]

A server started with SIGLAKE_HEAP_SITES=<bytes> remembers every allocation
of at least so many bytes with the calls that led to it. Its answer gives
each call as where it stands in the program's file; `addr2line` puts a
function and a line to each, the inlined ones too. The calls of the
allocator and of the standard library's containers are left out, so that
what is read is who asked.

A reader that has tokens answers `/heap` to one that may ask of every
workspace: TOKEN=<that token>.
"""
import os
import subprocess
import sys
import urllib.request

source, program = sys.argv[1], sys.argv[2]
most = int(sys.argv[3]) if len(sys.argv) > 3 else 25
bearing = {"authorization": f"Bearer {os.environ['TOKEN']}"} if os.environ.get("TOKEN") else {}
text = urllib.request.urlopen(urllib.request.Request(source, headers=bearing), timeout=60).read().decode() if source.startswith("http") else open(source).read()
lines = text.splitlines()
print(lines[0])
places = []
for line in lines[1:1 + most]:
    parts = line.split(" ")
    places.append((int(parts[0]), int(parts[1]), parts[2:]))
calls = sorted({call for _, _, of in places for call in of if call != "-"})
names = {}
if calls:
    said = subprocess.run(["addr2line", "-e", program, "-a", "-f", "-C", "-i"] + ["0x" + call for call in calls], capture_output=True, text=True, check=True).stdout.splitlines()
    at = None
    for n, line in enumerate(said):
        if line.startswith("0x"):
            at = format(int(line, 16), "x")
            names[at] = []
            fresh = True
        elif fresh:
            # A function, then on the next line its file and line.
            where = said[n + 1].rsplit("/", 1)[-1].split(" ")[0] if n + 1 < len(said) else ""
            names[at].append((line, where))
            fresh = False
        else:
            fresh = True

# Whose calls say nothing of who asked.
QUIET = ("alloc::", "core::", "std::", "<alloc::", "<core::", "<std::", "__rust", "siglake::heap::", "<siglake::heap::", "hashbrown::", "<hashbrown::", "mi_", "_mi_", "??")
for held, blocks, of in places:
    print(f"\n{held / 2**20:10.1f} MiB in {blocks} blocks")
    shown = 0
    for call in of:
        for name, where in names.get(call, []):
            if name.startswith(QUIET):
                continue
            print(f"    {name[:150]}  ({where})")
            shown += 1
        if shown >= 14:
            break
