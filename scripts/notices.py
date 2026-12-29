#!/usr/bin/env python3
"""notices.py [--target <triple>] <out file> <Cargo.toml>...
notices.py --licences [--target <triple>] <Cargo.toml>...

The notices of the crates that are built into a program, for whoever is given the program without its source:
THIRD-PARTY-NOTICES.txt in the image and in a release's archives. For the program or the programs of the
manifests named, by their lock files and for this machine's own kind unless --target names another.

What is in a program is what cargo builds into it there: its ordinary dependencies and theirs, with the features
a release has, which are the ones it has unless told (`cargo tree`). What is needed only to build it or to test it
is not in it: build scripts, macros and tests, and what those alone depend on or ask of another crate. Of each
crate every file of its source is taken that is named as a licence, a copyright or a notice, wherever it is
among them, since a crate that brings a library in C brings that one's licence beside it; but for its tests,
its examples and its pictures. A text many crates have is written once, with their names. A crate that brings no
such file is given the standard text of a licence it says it is under, as the compiler has them
(share/doc/rust/licenses), and the names of its authors. The first line says how many crates there are, and the
last says it again, so that whoever has the file sees that it is whole (scripts/licences_check.sh).

It ends with 1, and the names, when there is a crate for which there is neither, so that nothing is released
without; a step of the checks runs it, so that this is seen with the change that brings the crate.

--licences lists what the crates say they are under, with how many crates say each, and by name those that
cannot be had under permissive ones alone.

Nothing is asked of but cargo and the crates' sources as it unpacked them: those are what the lock files have
the checksums of, and what the program is built from.
"""
import json
import os
import re
import subprocess
import sys

NAMED = re.compile(r"^(licen[cs]e|copying|copyright|notice|unlicense)s?([-._].*)?$", re.I)
# A source file may be named so too.
SOURCE = re.compile(r"\.(rs|c|h|cc|cpp|py|go|js|toml|json|html|sh)$", re.I)
# What a crate's source has beside what is built of it.
NOT_BUILT = {"tests", "test", "benches", "examples", "assets", "fuzz"}
PERMISSIVE = {
    "0BSD", "Apache-2.0", "Apache-2.0 WITH LLVM-exception", "BSD-1-Clause", "BSD-2-Clause", "BSD-3-Clause", "BSL-1.0", "CC0-1.0", "ISC", "MIT",
    "MIT-0", "NCSA", "Unicode-3.0", "Unicode-DFS-2016", "Unlicense", "Zlib", "bzip2-1.0.6",
}
# The standard text the compiler has none of and a crate needs (alloc-stdlib).
BSD_3_CLAUSE = """\
Copyright (c) <year> <owner>.

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are met:

1. Redistributions of source code must retain the above copyright notice, this
list of conditions and the following disclaimer.

2. Redistributions in binary form must reproduce the above copyright notice,
this list of conditions and the following disclaimer in the documentation
and/or other materials provided with the distribution.

3. Neither the name of the copyright holder nor the names of its contributors
may be used to endorse or promote products derived from this software without
specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
"""


def ways(expression):
    """The ways an SPDX expression can be met, each a set of licences: `A OR (B AND C)` is [{A}, {B, C}]. A crate
    of before there were expressions has `A/B` for `A OR B`. A way that asks for more than another is not one."""
    words = re.findall(r"[()]|[^\s()]+", expression.replace("/", " OR "))

    def either(at):
        met, at = both(at)
        while at < len(words) and words[at].upper() == "OR":
            more, at = both(at + 1)
            met = met + more
        return met, at

    def both(at):
        met, at = one(at)
        while at < len(words) and words[at].upper() == "AND":
            more, at = one(at + 1)
            met = [first | second for first in met for second in more]
        return met, at

    def one(at):
        if words[at] == "(":
            met, at = either(at + 1)
            assert words[at] == ")", expression
            return met, at + 1
        if at + 2 < len(words) and words[at + 1].upper() == "WITH":
            return [{f"{words[at]} WITH {words[at + 2]}"}], at + 3
        return [{words[at]}], at + 1

    met, at = either(0)
    assert at == len(words), expression
    return [way for at, way in enumerate(met) if not any(less < way or (less == way and before < at) for before, less in enumerate(met))]


def built_in(manifest, target):
    """The crates in the program of `manifest`, and what it is called."""
    def said(what, *more):
        return subprocess.run(["cargo", what, "--locked", "--manifest-path", manifest, *more], check=True, stdout=subprocess.PIPE, text=True).stdout

    # What the crates say of themselves; of a dependency's features this has those that a test asks for too.
    known = json.loads(said("metadata", "--format-version", "1", "--filter-platform", target))
    # The dependencies as a build has them, one a line: `name v1.2.3`, and more behind it.
    tree = said("tree", "--target", target, "--edges", "normal,no-proc-macro", "--prefix", "none", "--format", "{p}")
    seen = {tuple(line.split()[:2]) for line in tree.splitlines() if line}
    crates = [crate for crate in known["packages"] if (crate["name"], f"v{crate['version']}") in seen]
    assert len(crates) == len(seen), "cargo tree names a crate that cargo metadata does not, or one of two places"
    [root] = [crate for crate in crates if crate["id"] == known["resolve"]["root"]]
    # One without a source is siglake's own.
    return root["name"], [crate for crate in crates if crate["source"]]


def texts_of(crate):
    """The files of `crate` that say how it may be used, by their place in it."""
    home = os.path.dirname(crate["manifest_path"])
    found = {}
    for place, below, names in os.walk(home):
        below[:] = sorted(set(below) - NOT_BUILT)
        for name in sorted(names):
            path = os.path.join(place, name)
            within = os.path.relpath(path, home)
            if (NAMED.match(name) and not SOURCE.search(name)) or within == os.path.normpath(crate["license_file"] or "-"):
                text = open(path, encoding="utf-8", errors="replace").read()
                # A name alone, as a link that was packed as a file has it, is no text.
                if len(text.split()) > 3:
                    found[within] = text
    return found


def standard(crate, texts):
    """The standard texts of the first way `crate` can be had that `texts` has whole, or none."""
    for way in ways(crate["license"] or "none"):
        names = sorted({name for one in way for name in one.split(" WITH ")})
        if all(name in texts for name in names):
            return names
    return None


def main():
    args, target, listing = sys.argv[1:], None, False
    if "--licences" in args:
        args.remove("--licences")
        listing = True
    if "--target" in args:
        at = args.index("--target")
        target = args[at + 1]
        del args[at : at + 2]
    if any(arg.startswith("-") for arg in args) or len(args) < (1 if listing else 2):
        print(__doc__.split("\n\n")[0], file=sys.stderr)
        sys.exit(2)
    out, manifests = (None, args) if listing else (args[0], args[1:])
    compiler = subprocess.run(["rustc", "-vV"], check=True, stdout=subprocess.PIPE, text=True).stdout
    target = target or re.search(r"^host: (.+)$", compiler, re.M).group(1)
    programs, crates = [], {}
    for manifest in manifests:
        name, those = built_in(manifest, target)
        programs.append(name)
        crates.update({crate["id"]: crate for crate in those})
    crates = sorted(crates.values(), key=lambda crate: (crate["name"], crate["version"]))
    if listing:
        counts, others = {}, []
        for crate in crates:
            said = " OR ".join(sorted(" AND ".join(sorted(way)) for way in ways(crate["license"]))) if crate["license"] else f"the file {crate['license_file']}"
            counts[said] = counts.get(said, 0) + 1
            if not crate["license"] or not any(way <= PERMISSIVE for way in ways(crate["license"])):
                others.append(f"{crate['name']} {crate['version']}: {said}")
        for said, count in sorted(counts.items(), key=lambda one: (-one[1], one[0])):
            print(f"{count:5}  {said}")
        print(f"{len(crates):5}  crates in {' and '.join(programs)} for {target}")
        print("\n".join(["Not to be had under permissive ones alone:", *others]) if others else "Each can be had under permissive ones alone.")
        return

    home = subprocess.run(["rustc", "--print", "sysroot"], check=True, stdout=subprocess.PIPE, text=True).stdout.strip()
    texts = {"BSD-3-Clause": BSD_3_CLAUSE}
    for name in sorted(os.listdir(os.path.join(home, "share/doc/rust/licenses"))):
        texts[os.path.splitext(name)[0]] = open(os.path.join(home, "share/doc/rust/licenses", name), encoding="utf-8").read()
    # Each different text, by its words alone, with the crates it is of.
    written, without, by_standard = {}, [], 0
    for crate in crates:
        called = f"{crate['name']} {crate['version']}"
        found = texts_of(crate)
        if not found:
            names = standard(crate, texts)
            if names is None:
                without.append(f"{called}, under {crate['license'] or crate['license_file'] or 'no licence it names'}")
                continue
            by = f" by {', '.join(crate['authors'])}" if crate["authors"] else ""
            called += f"{by} (it brings no text: this is the standard one)"
            found = {name: texts[name] for name in names}
            by_standard += 1
        for within, text in found.items():
            of = written.setdefault(" ".join(text.split()), (text, []))[1]
            called_here = called if os.path.dirname(within) == "" else f"{called}, {within}"
            if called_here not in of:
                of.append(called_here)
    if without:
        print("no text of a licence for: " + "; ".join(without), file=sys.stderr)
        sys.exit(1)
    line = "=" * 78
    parts = [
        f"The crates built into {' and '.join(programs)}, for {target}: {len(crates)} of them, each\n"
        "under its own licence. First each with its version, what it says it is under and\n"
        "where it is from; then each text that comes with them, once, with the crates it\n"
        "is of. Made with the program from its lock file, by scripts/notices.py of its\n"
        "source. The Rust standard library is in the program too: Copyright (c) The Rust\n"
        "Project Contributors, under MIT or Apache-2.0, whose texts are below; what is\n"
        "built into that is named in the compiler's share/doc/rust/COPYRIGHT-library.html.\n"
        + ("The library in C that zstd-sys brings is offered under either of two of the\ntexts below: the BSD licence (zstd/LICENSE) or the GPL version 2 (zstd/COPYING).\n" if any(crate["name"] == "zstd-sys" for crate in crates) else "")
        + ("It is linked with musl: Copyright (c) 2005-2020 Rich Felker, et al., under MIT.\n" if target.endswith("-musl") else ""),
        "".join(f"{crate['name']} {crate['version']}: {crate['license'] or 'see its text'}: {crate['repository'] or 'https://crates.io/crates/' + crate['name']}\n" for crate in crates),
    ]
    for text, of in written.values():
        parts.append(f"{line}\n{chr(10).join(of)}\n{line}\n\n{text.strip()}\n")
    parts.append(f"{line}\nThe end of the notices of {len(crates)} crates.\n")
    with open(out, "w", encoding="utf-8") as file:
        file.write("\n".join(parts))
    print(f"{out}: {len(crates)} crates in {' and '.join(programs)} for {target}, {len(written)} different texts ({by_standard} crates have a standard one), {os.path.getsize(out) >> 10} KiB")


if __name__ == "__main__":
    main()
