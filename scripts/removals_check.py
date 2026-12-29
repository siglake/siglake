#!/usr/bin/env python3
"""removals_check.py [<file or directory> ...]: every removal in the repository's own scripts is guarded.

A path with a value in it is another path where the value is empty: of "$DIR"/* there is left all the machine has.
So in every `rm`, with any flags and for one file as for a tree, and in every `aws s3 rm` and `gcloud storage
rm`, each value the shell puts into what is removed is written ${NAME:?}, or ${1:?} for an argument: where it is
unset or empty the script ends there and removes nothing. That goes for a loop's variable, a counter and each
part of a path too. Nothing else counts: not "$NAME", ${NAME}, ${NAME?}, ${NAME:-x} or ${NAME:=x}, and not
$(...), whose value is given a name on a line of its own first.

    scripts/removals_check.py                 the scripts git has here, those not added yet among them
    scripts/removals_check.py <path> ...      these files, and what is under these directories

Read are shell scripts, workflows and other YAML, and Dockerfiles. A removal that is not guarded is said with
its file, its line and what is not guarded in it. Exit status 0 when every one is guarded, 1 when one is not,
2 when this script misreads one of its own cases (CASES, tried first each time) or finds nothing to read.

Not looked at, and so to be written with as much care: what a Python script removes; `find -delete`; the names
another command hands to `rm`, as `xargs` does; `rmdir` and `unlink`; `aws s3 rb`, `aws s3api delete-object` and
`delete-objects`, and `--delete` of `aws s3 sync` or `rsync`; and an `rm` that is not written as one, but in quotes
("rm") or by a variable (RM="rm -rf"; $RM ...). `docker rm`, `git rm` and their like remove no path and are passed
over, and with them an `rm` told without quotes to a machine called git, docker or podman (ssh docker rm ...).
The word is taken for a removal wherever a command may begin, in the text of an `echo` or a `grep` as well:
such a text is written otherwise.
"""
import os, pathlib, re, subprocess, sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
# What comes before an `rm` that removes a container, an image or a tracked file, and no path.
# With options of its own, and each one's value, in between; but not where it is the name of who is to run it.
# An option and its value are words without quotes or with whole quoted parts: never the quote that opens a
# command, joined to the option or after it.
OF_ANOTHER = re.compile(r'''(?:^|(?<!-u)\s)(?:git|docker|podman)(?:\s+(?:-(?:[^\s"']|"[^"]*"|'[^']*')+(?:\s+(?:[^\s"'-]|"[^"]*"|'[^']*')[^\s"']*)?|builder|buildx|compose|config|container|context|image|manifest|network|plugin|secret|service|stack|volume))*$''')
RM = re.compile(r"(?:\S*/|\\)?rm")
GUARDED = re.compile(r"(?:[A-Za-z_]\w*|[0-9]+|[@*])(?:\[[^\]]*\])?:\?")
NAME = re.compile(r"[A-Za-z_]\w*|[0-9@*#?!-]")
ENDS = ";&|()\n"

# Lines, and what of each is not guarded. REMOVE stands for rm, so that whoever looks for removals in this
# file, as another check may, does not find these.
CASES = [
    ('REMOVE -rf "${DIR:?}/wal"', []),
    ('REMOVE -f ${R:?}/a.${1:?}.* "${FILES[@]:?}"', []),
    ("REMOVE -rf /var/lib/apt/lists/* && echo $DONE", []),
    ('REMOVE -f "${A:?a directory}" > "$LOG" 2>&1 || echo "$A"', []),
    ("REMOVE -f /tmp/x.$$ '$HOME'", []),
    ("# REMOVE -rf $DIR", []),
    ('REMOVE -rf "${DIR:?}" # and not $HOME', []),
    ('sudo docker REMOVE -f "$L" ; docker manifest REMOVE "$I"; git REMOVE "$F"', []),
    ('docker run --rm "$IMAGE" --version', []),
    ('ssh "$HOST" "REMOVE -rf ${DIR:?}" "$MORE"', []),
    ('ssh "$HOST" "REMOVE -rf \\"${DIR:?}\\"" && echo "$MORE"', []),
    ('docker --host "$HOST" compose REMOVE "$C"; git -C "$DIR" REMOVE "$F"', []),
    ('REMOVE -rf "$DIR"', ["$DIR"]),
    ("REMOVE $1", ["$1"]),
    ('REMOVE -f "${A:?}" "${B}"', ["${B}"]),
    ('REMOVE -rf "${A:?}/${B:-x}/${C:=x}/${D?}"', ["${B:-x}", "${C:=x}", "${D?}"]),
    ('REMOVE -f "$(cat list)" `cat list`', ["$(cat list)", "`cat list`"]),
    ("REMOVE -f \\\n  \"$A\"", ["$A"]),
    ('if true; then /bin/REMOVE -f "$A"; fi', ["$A"]),
    ('aws s3 REMOVE --recursive "$T/" || echo no', ["$T"]),
    ('gcloud storage REMOVE "${T}"', ["${T}"]),
    ('ssh "$HOST" "REMOVE -rf $DIR/\\$SUB"', ["$DIR", "$SUB"]),
    ('ssh "$HOST" "REMOVE -rf \'$DIR\'"', ["$DIR"]),
    ('ssh "$HOST" "REMOVE -rf \\"$DIR\\"" && echo "$MORE"', ["$DIR"]),
    ("ssh host 'REMOVE -rf \"$DIR\"'; echo $X", ["$DIR"]),
    ('SAID="$(cd /x && REMOVE -rf "$DIR" 2>&1)"; echo "$SAID"', ["$DIR"]),
    ("REMOVE -f $'a b' $DIR", ["$DIR"]),
    ('sudo -u git REMOVE -rf "$DIR"', ["$DIR"]),
    ('su - git -c "REMOVE -rf $DIR"', ["$DIR"]),
    ('su - git --command="REMOVE -rf $DIR"', ["$DIR"]),
    ('docker exec "$C" REMOVE -rf "$DIR"', ["$DIR"]),
    ("run: REMOVE -rf ${{ matrix.arch }}", ["${{ matrix.arch }}"]),
    ('REMOVE > "$LOG" -f "$A"', ["$A"]),
]


def closed(text, at, opens, closes):
    """Past the end of what is opened at `at`."""
    depth = 0
    while at < len(text):
        if text[at] == "\\":
            at += 1
        elif text[at] == opens:
            depth += 1
        elif text[at] == closes:
            depth -= 1
            if depth == 0:
                return at + 1
        at += 1
    return at


def removed(text, at, within):
    """What of the removal whose `rm` ends at `at` is not guarded, and where the removal ends. `within` is
    the quote the whole command stands in, as one told to another shell does, or None."""
    bare, quote, into = [], None, False
    while at < len(text):
        c = text[at]
        if c == within or (quote is None and (c in ENDS or c == "#" and text[at - 1] in " \t")):
            break
        if c == "\\":
            # In a double quote around the command a \$ is the other shell's $, and a \" its quote and not the end.
            at += 1 if within == '"' and text[at + 1:at + 2] in ("$", "`") else 2
            continue
        # In a double quote around the command a ' keeps nothing from this shell.
        read = quote != "'" or within == '"'
        if read and c == "$":
            following = text[at + 1:at + 2]
            named = NAME.match(text, at + 1)
            if following == "{":
                end = closed(text, at + 1, "{", "}")
                fine = GUARDED.match(text, at + 2)
            elif following == "(":
                end, fine = closed(text, at + 1, "(", ")"), False
            elif named:
                end, fine = named.end(), False
            else:
                # $$, the script's own number, which is never empty, or a $ that stands for itself, as before a quote.
                end, fine = at + (2 if following == "$" else 1), True
            if not fine and not into:
                bare.append(text[at:end])
            at = end
            continue
        if read and c == "`":
            end = text.find("`", at + 1) + 1 or len(text)
            if not into:
                bare.append(text[at:end])
            at = end
            continue
        if quote is None and c in "<>":
            # Where what it writes goes is not removed: the next word is passed over.
            at = re.compile(r"[<>&|]*[ \t]*").match(text, at).end()
            into = True
            continue
        if quote is None and c in "'\"":
            quote = c
        elif c == quote:
            quote = None
        elif quote is None and c in " \t":
            into = False
        at += 1
    return bare, at


def removals(text):
    """Each removal of a script: its line, its text and what of it is not guarded."""
    line, at, quote, start = 1, 0, None, 0
    while at < len(text):
        c = text[at]
        if c == "\n":
            # A quote is not carried from line to line: an apostrophe in a text would turn all that follows.
            line, quote, start = line + 1, None, at + 1
        elif c == "\\" and quote != "'" and text[at + 1:at + 2] != "r":
            line += text[at + 1:at + 2] == "\n"
            at += 1
        elif c == "#" and quote is None and (at == start or text[at - 1] in " \t"):
            at = text.find("\n", at)
            if at < 0:
                return
            continue
        elif at == start or text[at - 1] in " \t;&|(`'\"{!":
            word = re.compile(r"[^\s;&|()<>`'\"]+").match(text, at)
            if word and RM.fullmatch(word.group()) and text[word.end():word.end() + 1] in ("", " ", "\t", "\\", "\n"):
                before = re.split(r"[;&|(`]", text[start:at])[-1].rstrip()
                # What stands in "$( )" is this shell's own, with quotes of its own.
                own = quote == '"' and len(re.findall(r"(?<!\\)\$\(", text[start:at])) > text[start:at].count(")")
                bare, end = removed(text, word.end(), None if own else quote)
                if not OF_ANOTHER.search(before):
                    yield line, " ".join(text[at:end].replace("\\\n", " ").split()), bare
                line += text.count("\n", at, end)
                at = end
                continue
        if c in "'\"":
            quote = c if quote is None else None if quote == c else quote
        at += 1


def is_script(path):
    if path.suffix in (".sh", ".bash", ".yml", ".yaml") or path.name.startswith("Dockerfile"):
        return True
    if path.suffix:
        return False
    with open(path, "rb") as f:
        return re.match(rb"#!.*\b(ba|da|k|z)?sh\b", f.readline(200)) is not None


def files(asked):
    if not asked:
        listed = subprocess.run(["git", "-C", str(ROOT), "ls-files", "-z", "--cached", "--others", "--exclude-standard"], stdout=subprocess.PIPE)
        if listed.returncode:
            sys.exit("removals_check: git does not list this tree: name the files and directories to read")
        found = {ROOT / os.fsdecode(name) for name in listed.stdout.split(b"\0") if name}
    else:
        found = set()
        for path in map(pathlib.Path, asked):
            found.update(path.rglob("*") if path.is_dir() else [path])
    return sorted(path for path in found if path.is_file() and not path.is_symlink() and is_script(path))


def main():
    for text, expected in CASES:
        text = text.replace("REMOVE", "rm")
        found = [part for _, _, bare in removals(text) for part in bare]
        if found != expected:
            print(f"removals_check: misread {text!r}: {found} and not {expected}")
            return 2
    scripts, seen, wrong = files(sys.argv[1:]), 0, 0
    for path in scripts:
        for line, said, bare in removals(path.read_text(errors="replace")):
            seen += 1
            if bare:
                wrong += 1
                print(f"{os.path.relpath(path, ROOT) if path.is_relative_to(ROOT) else path}:{line}: not guarded as ${{NAME:?}}: {', '.join(bare)}\n    {said}")
    print(f"removals_check: {seen} removals in {len(scripts)} scripts, {wrong} not guarded")
    return 2 if not scripts else 1 if wrong else 0


if __name__ == "__main__":
    if any(arg in ("-h", "--help") for arg in sys.argv[1:]):
        print(__doc__)
        sys.exit(0)
    sys.exit(main())
