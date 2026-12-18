#!/usr/bin/env python3
"""What a word is where letters and digits of any script make words, by
Unicode's own tables and by code that shares none with siglake.

A word is a run of characters that Unicode has as Alphabetic or gives one of
the general categories Nd, Nl and No, and it is lowercased a character at a
time. That is `char::is_alphanumeric` and `char::to_lowercase` of the Rust
the programs are built with, and what Quickwit's default tokenizer splits on
and lowercases by.

The characters are listed in word_characters.txt beside this file, as ranges
of code points. It is made from two files of one version of Unicode, fetched
from unicode.org:

    any_script.py make <version, as 17.0.0> [<directory holding the two files>]

    DerivedCoreProperties.txt              the lines that say Alphabetic
    extracted/DerivedGeneralCategory.txt   the lines that say Nd, Nl or No

The version is to be the one the programs' Rust has (`char::UNICODE_VERSION`).
A character is lowercased by this Python's own tables, which may be of an
older version of Unicode: they differ for letters that version did not have.

    any_script.py words <text>     the words of the text, a line each
"""
import os
import re
import sys
import urllib.request

TABLE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "word_characters.txt")
_word = None


def ranges():
    """The ranges of code points that are of a word, in order."""
    out = []
    with open(TABLE) as f:
        for line in f:
            line = line.split("#", 1)[0].strip()
            if not line:
                continue
            first, _, last = line.partition("..")
            out.append((int(first, 16), int(last or first, 16)))
    return out


def word_re():
    """A pattern that matches one word."""
    global _word
    if _word is None:
        parts = []
        for first, last in ranges():
            parts.append("\\U%08x" % first if first == last else "\\U%08x-\\U%08x" % (first, last))
        _word = re.compile("[" + "".join(parts) + "]+")
    return _word


def lowered(word):
    """The word with each character lowercased on its own: a capital sigma
    at a word's end becomes the sigma it becomes anywhere else."""
    return word.lower() if word.isascii() else "".join(c.lower() for c in word)


def words(text):
    """The words of the text in order, lowercase."""
    return [lowered(word) for word in word_re().findall(text)]


def make(version, directory=None):
    def lines(name):
        if directory:
            with open(os.path.join(directory, os.path.basename(name)), encoding="utf-8") as f:
                return f.read().splitlines()
        with urllib.request.urlopen(f"https://www.unicode.org/Public/{version}/ucd/{name}") as reply:
            return reply.read().decode("utf-8").splitlines()

    held = []
    for name, wanted in (("DerivedCoreProperties.txt", {"Alphabetic"}), ("extracted/DerivedGeneralCategory.txt", {"Nd", "Nl", "No"})):
        said = lines(name)
        assert version in said[0], (name, said[0])
        for line in said:
            fields = line.split("#", 1)[0].split(";")
            if len(fields) < 2 or fields[1].strip() not in wanted:
                continue
            first, _, last = fields[0].strip().partition("..")
            held.append((int(first, 16), int(last or first, 16)))
    held.sort()
    joined = []
    for first, last in held:
        if joined and first <= joined[-1][1] + 1:
            joined[-1][1] = max(joined[-1][1], last)
        else:
            joined.append([first, last])
    with open(TABLE, "w") as f:
        f.write(f"# The characters of a word: Alphabetic, or of general category Nd, Nl or No.\n")
        f.write(f"# Unicode {version}: DerivedCoreProperties.txt and extracted/DerivedGeneralCategory.txt\n")
        f.write(f"# of https://www.unicode.org/Public/{version}/ucd/, by scripts/any_script.py make.\n")
        f.write(f"# The data files are copyright Unicode, Inc. and used under the Unicode License v3,\n")
        f.write(f"# https://www.unicode.org/license.txt\n")
        f.write(f"# {len(joined)} ranges, {sum(last - first + 1 for first, last in joined)} characters.\n")
        for first, last in joined:
            f.write("%04X\n" % first if first == last else "%04X..%04X\n" % (first, last))
    print(f"{TABLE}: {len(joined)} ranges, {sum(last - first + 1 for first, last in joined)} characters of Unicode {version}")


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "make":
        make(sys.argv[2], sys.argv[3] if len(sys.argv) > 3 else None)
    elif len(sys.argv) == 3 and sys.argv[1] == "words":
        print("\n".join(words(sys.argv[2])))
    else:
        sys.exit(__doc__)
