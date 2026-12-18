#!/usr/bin/env python3
"""Check the indexes of data files against the rows they describe.

Reads a data file with pyarrow, recomputes every index from the column values
in plain Python, and compares with what the writer stored: the footer keys and,
for the inverted index, the Puffin file beside the data file, in any of its
layouts (`KIDX`, or the segmented `KIDS` versions 2 to 4, the last of which
also says where each word stands in its row). It shares no code with the
writer.

Of the attributes an index holds as terms (a map's key with the value under
it), each is checked to list rows that hold it and no other: every such row
in a file a worker or a fold wrote, and in a file a merge wrote those of the
sources that had it as a term. Which attributes are terms, and the rows
listed among the file's keys instead, are not checked here.

    verify_index.py <table location> [files to check, default 1]

Prints one JSON line per file and exits non-zero if any check fails.
"""
import array
import base64
import collections
import decimal
import json
import math
import re
import sys
import time
import zlib

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.fs as pafs
import pyarrow.parquet as pq

import any_script

MINUTE_NS = 60_000_000_000
GROUP_CAP = 1024
ASCII_LOWER = {c: c + 32 for c in range(ord("A"), ord("Z") + 1)}
SPLIT = re.compile(r"[^A-Za-z0-9]")
MASK = (1 << 64) - 1


# Segmented index blobs and the format each names in its properties.
SEGMENTED = {"siglake-inverted-seg-v2": "seg2", "siglake-inverted-seg-v3": "seg3", "siglake-inverted-seg-v4": "seg4"}
# The one whose terms are every word of a row, however short, with positions.
WITH_POSITIONS = "siglake-inverted-seg-v4"
# What an index lists the rows of each minute under, beside the columns whose
# values it holds.
MINUTE_FIELD = "timestamp/minute"
# And of each severity number: 0 to 24 under two digits, any below under "<"
# and any above under ">".
SEVERITY_FIELD = "severity_number/level"
# How the name of a file that a merge wrote begins.
MERGED = ("m-", "late-m-", "late-thin-m-")
# The maps whose entries an index may hold as attributes. Beside each
# stand three of the values that were sent as whole numbers, decimals and
# booleans (<map>_int, <map>_double, <map>_bool), whose attributes are in
# the index under the map of their type's own name and the value's text.
ATTRIBUTE_MAPS = ("log_attributes", "resource_attributes", "scope_attributes", "span_attributes", "point_attributes")


def decimal_text(value):
    """A decimal as the writer writes it: the shortest digits that read back
    as the same number, with a decimal point or an exponent."""
    if value != value:
        return "NaN"
    if value in (float("inf"), float("-inf")):
        return "inf" if value > 0 else "-inf"
    sign = "-" if str(value).startswith("-") else ""
    if value == 0:
        return sign + "0.0"
    _, digits, exponent = decimal.Decimal(repr(abs(value))).as_tuple()
    digits = "".join(str(d) for d in digits)
    stripped = digits.rstrip("0")
    k = exponent + len(digits) - len(stripped)
    m, kk = stripped, len(stripped) + k
    if 0 <= k and kk <= 16:
        return sign + m + "0" * k + ".0"
    if 0 < kk <= 16:
        return sign + m[:kk] + "." + m[kk:]
    if -5 < kk <= 0:
        return sign + "0." + "0" * -kk + m
    if len(m) == 1:
        return sign + m + "e" + str(kk - 1)
    return sign + m[0] + "." + m[1:] + "e" + str(kk - 1)


# The column whose words a table's index holds: a log record's body, an
# event's raw text, a span's name, a metric's name.
TEXT_COLUMNS = ("body", "raw", "span_name", "metric_name")


def attribute_text(value):
    """The text an attribute's value is in the index under."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return decimal_text(value)
    return value


def fnv1a(data, seed):
    h = seed
    for b in data:
        h = ((h ^ b) * 0x100000001B3) & MASK
    return h


def bloom_bytes(grams):
    """The writer's bloom for this set of strings, rebuilt from its definition."""
    n = max(len(grams), 1)
    ln2 = math.log(2)
    m_bits = max(math.ceil(-n * math.log(0.01) / (ln2 * ln2)), 64)
    size = (m_bits + 7) // 8
    k = int(min(max(math.floor(size * 8 / n * ln2 + 0.5), 1), 16))
    bits = bytearray(size)
    nbits = size * 8
    for gram in grams:
        data = gram.encode()
        h1 = fnv1a(data, 0xCBF29CE484222325)
        h2 = fnv1a(data, 0x10000000000001B3) | 1
        for i in range(k):
            bit = ((h1 + i * h2) & MASK) % nbits
            bits[bit >> 3] |= 1 << (bit & 7)
    return b"LKBF" + bytes([1, k]) + bytes(bits)


def trigrams(bodies):
    grams = set()
    for body in bodies:
        s = body.translate(ASCII_LOWER)
        grams.update(s[i:i + 3] for i in range(len(s) - 2))
    return grams


def chars_of(term):
    """Which characters a word holds, a bit for each: the letters whatever
    their case, the digits, and one bit for any other byte."""
    held = 0
    for b in term:
        if 97 <= b <= 122:
            held |= 1 << (b - 97)
        elif 65 <= b <= 90:
            held |= 1 << (b - 65)
        elif 48 <= b <= 57:
            held |= 1 << (26 + b - 48)
        else:
            held |= 1 << 36
    return held


# Whether the last index decoded says which characters the words of each of
# its dictionary blocks hold, and says it rightly.
CHARACTER_TABLE = None


class Cursor:
    def __init__(self, buf):
        self.buf, self.pos = buf, 0

    def uvarint(self):
        value = shift = 0
        while True:
            b = self.buf[self.pos]
            self.pos += 1
            value |= (b & 0x7F) << shift
            if b < 0x80:
                return value
            shift += 7

    def take(self, n):
        out = self.buf[self.pos:self.pos + n]
        self.pos += n
        return out


def zstd_frame(data):
    """Decompress one zstd frame, or several end to end, taking the size from
    the frames themselves."""
    return pa.CompressedInputStream(pa.BufferReader(data), "zstd").read()


def decode_group_counts(blob):
    raw = base64.b64decode(blob)
    assert raw[:5] == b"LGCF\x01", raw[:6]
    body = zstd_frame(raw[6:]) if raw[5] == 1 else raw[6:]
    cur = Cursor(body)
    columns = {}
    for _ in range(cur.uvarint()):
        name = cur.take(cur.uvarint()).decode()
        nulls = cur.uvarint()
        values, previous = {}, b""
        for _ in range(cur.uvarint()):
            shared = cur.uvarint()
            previous = previous[:shared] + cur.take(cur.uvarint())
            values[previous.decode()] = cur.uvarint()
        columns[name] = (values, nulls)
    assert cur.pos == len(body)
    return columns


def decode_inverted(blob):
    assert blob[:5] == b"KIDX\x01", blob[:5]
    cur = Cursor(blob)
    cur.pos = 5
    rows, terms = cur.uvarint(), cur.uvarint()
    index = {}
    for _ in range(terms):
        term = cur.take(cur.uvarint()).decode()
        row, postings = 0, []
        for _ in range(cur.uvarint()):
            row += cur.uvarint()
            postings.append(row)
        index[term] = postings
    assert cur.pos == len(blob)
    return rows, index


def decode_segmented(blob):
    """Every term of a segmented index and the rows holding it, read the way
    its directory says to. Returns the rows it covers, the rows of each group,
    and the terms with file row ordinals.

    Version 2 is siglake 0.5's layout. Version 3 is siglake's: a term whose
    postings are long keeps them in a frame of its own, as differences or as
    a bitmap of the row group, and each dictionary block is followed by the
    short postings of its terms. Version 4 adds each term's positions after
    a row group's dictionary: long ones in frames of their own, then a frame
    of short ones per dictionary block. They are returned last, each word as
    its row times 2^32 plus its position, or None before version 4."""
    global CHARACTER_TABLE
    version = blob[4]
    assert blob[:4] == b"KIDS" and version in (2, 3, 4), blob[:5]
    v3, v4 = version >= 3, version == 4
    block_chars = []
    positions = collections.defaultdict(lambda: array.array("Q")) if v4 else None
    trailer = blob[-25:]
    dir_offset = int.from_bytes(trailer[0:8], "little")
    dir_len = int.from_bytes(trailer[8:16], "little")
    assert trailer[20] == version and trailer[21:] == b"KIDS", trailer
    assert dir_offset + dir_len + 25 == len(blob)
    directory = blob[dir_offset:dir_offset + dir_len]
    assert zlib.crc32(directory) == int.from_bytes(trailer[16:20], "little"), "directory checksum"
    cur = Cursor(directory)
    rows, groups = cur.uvarint(), cur.uvarint()
    index, group_rows, at = collections.defaultdict(list), [], 5
    # Values of columns whose postings are short: how many stand alone and
    # how many share their block's, and the most values a row group has. The
    # directory's flags say afterwards which of the two they should do.
    short_values_alone, short_values_shared, most_values = 0, 0, 0
    for _ in range(groups):
        first_row, n_rows = cur.uvarint(), cur.uvarint()
        dict_offset, dict_len = cur.uvarint(), cur.uvarint()
        postings_offset, postings_len = cur.uvarint(), cur.uvarint()
        # The sections lie end to end from the header to the directory.
        assert first_row == sum(group_rows)
        if v3:
            large_offset, large_len = cur.uvarint(), cur.uvarint()
            assert large_offset == at and dict_offset == at + large_len
            assert (postings_offset, postings_len) == (dict_offset, dict_len)
        else:
            assert postings_offset == at and dict_offset == at + postings_len
        at = dict_offset + dict_len
        if v4:
            long_positions_offset, long_positions_len = cur.uvarint(), cur.uvarint()
            short_positions_offset, short_positions_len = cur.uvarint(), cur.uvarint()
            assert long_positions_offset == at and short_positions_offset == at + long_positions_len
            at = short_positions_offset + short_positions_len
        group_rows.append(n_rows)
        previous_term, covered, large_at = None, 0, 0
        positions_covered, long_positions_at = 0, 0
        group_values = 0
        for _ in range(cur.uvarint()):
            first_term = cur.take(cur.uvarint()).decode()
            offset, length, raw_len = cur.uvarint(), cur.uvarint(), cur.uvarint()
            span_offset, span_len, span_raw = cur.uvarint(), cur.uvarint(), cur.uvarint()
            if v3:
                own_offset, own_len = cur.uvarint(), cur.uvarint()
                # A block, then its short postings; long ones in block order.
                assert offset == covered and span_offset == offset + length and own_offset == large_at
                covered, large_at = span_offset + span_len, own_offset + own_len
            if v4:
                shared_offset, shared_len, shared_raw = cur.uvarint(), cur.uvarint(), cur.uvarint()
                own_positions_offset, own_positions_len = cur.uvarint(), cur.uvarint()
                # Short positions in block order, and long ones.
                assert shared_offset == positions_covered and own_positions_offset == long_positions_at
                positions_covered, long_positions_at = shared_offset + shared_len, own_positions_offset + own_positions_len
            span_crc = int.from_bytes(cur.take(4), "little")
            block_crc = int.from_bytes(cur.take(4), "little")
            if v4:
                shared_crc = int.from_bytes(cur.take(4), "little")
                shared_positions = zstd_frame(blob[short_positions_offset + shared_offset:short_positions_offset + shared_offset + shared_len])
                assert len(shared_positions) == shared_raw and zlib.crc32(shared_positions) == shared_crc, "positions"
                shared_positions = Cursor(shared_positions)
                own_positions_at = long_positions_offset + own_positions_offset
            block = zstd_frame(blob[dict_offset + offset:dict_offset + offset + length])
            assert len(block) == raw_len and zlib.crc32(block) == block_crc, "dictionary block"
            span = zstd_frame(blob[postings_offset + span_offset:postings_offset + span_offset + span_len])
            assert len(span) == span_raw and zlib.crc32(span) == span_crc, "postings"
            entries, postings, term = Cursor(block), Cursor(span), b""
            own_at = large_offset + own_offset if v3 else 0
            block_chars.append(0)
            for i in range(entries.uvarint()):
                shared = entries.uvarint()
                term = term[:shared] + entries.take(entries.uvarint())
                count, size = entries.uvarint(), entries.uvarint()
                text = term.decode()
                if term[:1] not in (b"\x00", b"\x01"):
                    block_chars[-1] |= chars_of(term)
                assert i > 0 or text == first_term
                assert previous_term is None or term > previous_term, "terms ascend"
                previous_term = term
                own = v3 and size & 1 == 1
                if v3:
                    size >>= 1
                    if term[:1] == b"\x00":
                        group_values += 1
                        most_values = max(most_values, group_values)
                    if term[:1] == b"\x00" and size < 512:
                        short_values_alone += own
                        short_values_shared += not own
                    elif term[:1] == b"\x01":
                        # An attribute of a row: its rows are with its
                        # block's however many they are.
                        assert not own, "an attribute's postings do not stand alone"
                    else:
                        assert own == (size >= 512), "long postings stand alone"
                if own:
                    encoding, stored = entries.take(1)[0], entries.uvarint()
                    crc = int.from_bytes(entries.take(4), "little")
                    raw = zstd_frame(blob[own_at:own_at + stored])
                    own_at += stored
                    assert zlib.crc32(raw) == crc, "a term's postings"
                    if encoding == 1:
                        assert len(raw) == (n_rows + 7) // 8 and size > len(raw), "a bitmap is the shorter"
                        found = [first_row + 8 * at_byte + bit for at_byte, byte in enumerate(raw) if byte for bit in range(8) if byte >> bit & 1]
                        assert len(found) == count and found[-1] < first_row + n_rows
                        source = None
                    else:
                        assert encoding == 0 and len(raw) == size and size <= (n_rows + 7) // 8
                        source = Cursor(raw)
                else:
                    source = postings
                if source is not None:
                    end, row, found = source.pos + size, first_row, []
                    for n in range(count):
                        delta = source.uvarint()
                        assert n == 0 or delta > 0
                        row += delta
                        assert row < first_row + n_rows
                        found.append(row)
                    assert source.pos == end
                index[text].extend(found)
                if not v4:
                    continue
                # The term's positions: one number per word, row after row.
                size = entries.uvarint()
                if term[:1] in (b"\x00", b"\x01"):
                    # A column's value stands nowhere in the text, nor does
                    # an attribute.
                    assert size == 0, "a value has no positions"
                    continue
                own, size = size & 1 == 1, size >> 1
                assert own == (size >= 512), "long positions stand alone"
                if own:
                    stored = entries.uvarint()
                    crc = int.from_bytes(entries.take(4), "little")
                    raw = zstd_frame(blob[own_positions_at:own_positions_at + stored])
                    own_positions_at += stored
                    assert len(raw) == size and zlib.crc32(raw) == crc, "a term's positions"
                else:
                    raw = shared_positions.take(size)
                    assert len(raw) == size
                words, pos, nth, last = positions[text], 0, -1, -1
                while pos < len(raw):
                    value = shift = 0
                    while True:
                        b = raw[pos]
                        pos += 1
                        value |= (b & 0x7F) << shift
                        if b < 0x80:
                            break
                        shift += 7
                    if value & 1:
                        # The term's first word in its next row.
                        nth, last = nth + 1, -1
                    assert 0 <= nth < count and value >> 1 > last, "positions ascend within each row of the term"
                    last = value >> 1
                    words.append(found[nth] << 32 | last)
                assert nth == count - 1, "positions for each row of the term"
            assert entries.pos == len(block) and postings.pos == len(span)
            assert not v3 or own_at == large_offset + own_offset + own_len
            assert not v4 or (shared_positions.pos == len(shared_positions.buf) and own_positions_at == long_positions_offset + own_positions_offset + own_positions_len)
        assert not v3 or (covered == dict_len and large_at == large_len)
        assert not v4 or (positions_covered == short_positions_len and long_positions_at == long_positions_len)
    # After the groups, sections added without a new version: a tag, a
    # length, that many bytes. Section 1 has a number for each block.
    CHARACTER_TABLE = None
    flags = 0
    while cur.pos < len(directory):
        tag, length = cur.uvarint(), cur.uvarint()
        section = Cursor(cur.take(length))
        if tag == 1:
            held = [section.uvarint() for _ in block_chars]
            assert section.pos == len(section.buf), "a number for each block"
            assert held == block_chars, "the characters of each block's words"
            CHARACTER_TABLE = True
        elif tag == 3:
            flags = section.uvarint()
            assert section.pos == len(section.buf), "one number of flags"
    # Section 3, bit 1: every value of a column keeps its rows apart, however
    # few. An index written before that says nothing, and keeps none apart.
    if flags & 1:
        assert short_values_shared == 0, "every value of a column stands alone"
    else:
        assert short_values_alone == 0 or most_values > 4096, "short postings share their block's"
    assert cur.pos == len(directory) and sum(group_rows) == rows and at == dir_offset
    return rows, group_rows, dict(index), dir_len + 25, positions


def read_puffin(fs, path, data_file=None):
    """The blob of an index file: its type, its bytes, the file's size, and
    the columns whose values it says are terms.

    A file that holds the index of every data file of a commit is asked for
    the blob of one data file, which is how siglake 0.5's reader finds it."""
    with fs.open_input_file(path) as f:
        size = f.size()
        tail = f.read_at(12, size - 12)
        assert tail[-4:] == b"PFA1"
        footer_len = int.from_bytes(tail[:4], "little")
        footer = json.loads(f.read_at(footer_len, size - 12 - footer_len))
        if data_file is None:
            blob = footer["blobs"][0]
        else:
            blob = next(b for b in footer["blobs"] if b["properties"].get("data_file") == data_file)
            # What siglake 0.5's reader needs to accept the blob.
            assert blob["properties"]["tokenizer"] == "default" and blob["properties"]["column"] in TEXT_COLUMNS, blob
            assert blob["type"] != "siglake-inverted-v1" or (blob["properties"]["format"] == "v1" and int(blob["properties"]["row_group_size"]) > 0), blob
        payload = f.read_at(blob["length"], blob["offset"])
    # What this data file's index takes in the store.
    stored = size if data_file is None else blob["length"]
    if blob["type"] in SEGMENTED:
        # Compressed block by block inside, so stored as it is.
        assert "compression-codec" not in blob and blob["properties"]["format"] == SEGMENTED[blob["type"]], blob
        # Words of ASCII letters and digits, as the releases up to
        # 0.1.0-test.6 wrote them, or of letters and digits of any script.
        ascii_words = "words" if blob["type"] == WITH_POSITIONS else "default"
        any_script_words = "any-script-words" if blob["type"] == WITH_POSITIONS else "any-script"
        assert blob["properties"]["tokenizer"] in (ascii_words, any_script_words) and blob["properties"]["column"] in TEXT_COLUMNS, blob
        assert int(blob["properties"]["crc32"], 16) == zlib.crc32(payload), "blob checksum"
        return blob["type"], payload, stored, [name for name in blob["properties"].get("fields", "").split(",") if name], blob["properties"]["tokenizer"] == any_script_words
    assert blob["type"] == "siglake-inverted-v1" and blob["compression-codec"] == "zstd", blob
    raw = zstd_frame(payload)
    assert len(raw) == int(blob["properties"]["raw-bytes"]), (len(raw), blob["properties"])
    return blob["type"], raw, stored, [], False


def words_of(body, wide=False):
    """The words of one row in order, lowercase: runs of ASCII letters and
    digits, or with `wide` of letters and digits of any script as Unicode's
    own tables have them (any_script.py). Text that is ASCII has the same
    words either way."""
    if wide and not body.isascii():
        return any_script.words(body)
    return [p.translate(ASCII_LOWER) for p in SPLIT.split(body) if p]


def terms_of(body, limit=None, shortest=3, wide=False):
    """The terms of one row: its words of at least three bytes, or
    `shortest`; the first `limit` of them if given."""
    if wide and not body.isascii():
        return {t for t in any_script.words(body) if len(t) >= shortest or len(t.encode()) >= shortest}
    terms = [p for p in SPLIT.split(body) if len(p) >= shortest][:limit]
    return {t.translate(ASCII_LOWER) for t in terms}


def check_file(fs, root, path, statistics=None):
    started = time.time()
    with fs.open_input_file(path) as f:
        file = pq.ParquetFile(f)
        kv = {k.decode(): v.decode() for k, v in (file.metadata.metadata or {}).items()}
        # siglake 0.5's events table, or a table with a column per OTLP field:
        # of log records, of spans or of data points. Each has a column of
        # text whose words are indexed, and columns whose values are counted.
        names = file.schema_arrow.names
        events = "raw" in names
        text = "raw" if events else "span_name" if "span_name" in names else "metric_name" if "metric_name" in names else "body"
        counted_names = ["host", "source", "sourcetype", "index"] if events else ["service_name", "severity_text" if text == "body" else text]
        counted_columns = counted_names if events else [name for name in counted_names if name != text] + ["resource_attributes"]
        group_rows = [file.metadata.row_group(i).num_rows for i in range(file.metadata.num_row_groups)]
        # A row group at a time: pyarrow cannot read the map column of a
        # merged file, of ten million rows, in one piece.
        columns = ["timestamp_ns", text, *counted_columns]
        table = pa.concat_tables([file.read_row_group(i, columns=columns) for i in range(len(group_rows))])
    rows = table.num_rows
    out = {"file": path.rsplit("/", 1)[-1], "rows": rows, "row_groups": len(group_rows), "checks": {}}
    out["body_bytes_per_row"] = round(pc.sum(pc.binary_length(table.column(text))).as_py() / max(rows, 1), 1)
    checks = out["checks"]

    if "siglake.time_buckets.v1" in kv:
        stored = json.loads(kv["siglake.time_buckets.v1"])
        counted = collections.Counter(ts // MINUTE_NS * MINUTE_NS for ts in table.column("timestamp_ns").to_pylist())
        checks["time_buckets"] = (
            stored["base_ns"] == MINUTE_NS and stored["nulls"] == 0 and {int(k): v for k, v in stored["buckets"].items()} == dict(counted)
        )
        out["time_buckets"] = len(counted)

    if "siglake.group_counts.v1" in kv:
        stored = decode_group_counts(kv["siglake.group_counts.v1"])
        expected = {name: table.column(name) for name in counted_names}
        if not events:
            expected["host.name"] = pc.map_lookup(table.column("resource_attributes"), "host.name", "first")
        ok, detail = True, {}
        for name, column in expected.items():
            counted = {v["values"]: v["counts"] for v in pc.value_counts(column).to_pylist() if v["values"] is not None}
            nulls = column.null_count
            if len(counted) > GROUP_CAP:
                # Too many distinct values: the column must be left out, not truncated.
                ok &= name not in stored
                detail[name] = f"{len(counted)} values, left out"
            else:
                ok &= stored.get(name) == (counted, nulls)
                detail[name] = f"{len(counted)} values"
        ok &= set(stored) <= set(expected)
        checks["group_counts"] = ok
        out["group_counts"] = detail

    bodies = None
    if "siglake.raw_trigram_bloom.v1" in kv:
        bodies = table.column(text).to_pylist()
        grams = trigrams(bodies)
        checks["trigram_bloom"] = bytes.fromhex(kv["siglake.raw_trigram_bloom.v1"]) == bloom_bytes(grams)
        listed = bytes.fromhex(kv["siglake.raw_trigram_rowgroup_blooms.v1"])
        expected = b"LKBL\x01" + len(group_rows).to_bytes(4, "little")
        start = 0
        for n in group_rows:
            bloom = bloom_bytes(trigrams(bodies[start:start + n]))
            expected += len(bloom).to_bytes(4, "little") + bloom
            start += n
        checks["trigram_rowgroup_blooms"] = listed == expected
        out["trigrams"] = len(grams)

    blob = kind = None
    fields = []
    wide = False
    if "siglake.inverted_index.v1" in kv:
        blob, kind = bytes.fromhex(kv["siglake.inverted_index.v1"]), "siglake-inverted-v1"
        out["inverted_in"] = "footer"
    else:
        sidecar = f"{root}/index/{out['file'].removesuffix('.parquet')}.puffin"
        listed = (statistics or {}).get(path.lstrip("/"))
        if fs.get_file_info(sidecar).type == pafs.FileType.File:
            kind, blob, out["sidecar_bytes"], fields, wide = read_puffin(fs, sidecar)
            out["inverted_in"] = "sidecar"
        elif listed:
            # One file per commit, named in the table's statistics.
            kind, blob, out["sidecar_bytes"], fields, wide = read_puffin(fs, listed[0], listed[1])
            out["inverted_in"] = "statistics"
            checks["listed_in_statistics"] = listed[2] == kind
    if blob is not None or "siglake.raw_token_bloom.v1" in kv:
        if bodies is None:
            bodies = table.column(text).to_pylist()
    if kind == "siglake-inverted-v1":
        # siglake 0.5's layout: the first 64 terms of each row.
        expected = collections.defaultdict(list)
        for row, body in enumerate(bodies):
            for term in terms_of(body, 64):
                expected[term].append(row)
        stored_rows, stored = decode_inverted(blob)
        checks["inverted_index"] = stored_rows == rows and stored == dict(expected)
        out["terms"] = len(stored)
        out["postings"] = sum(len(p) for p in stored.values())
        out["inverted_raw_bytes"] = len(blob)
    elif kind in SEGMENTED:
        # The segmented layout: every term of each row.
        # With positions every word is a term, however short.
        with_positions = kind == WITH_POSITIONS
        out["words_of"] = "any script" if wide else "ASCII"
        if wide:
            out["rows_not_ascii"] = sum(1 for body in bodies if not body.isascii())
        expected = collections.defaultdict(list)
        for row, body in enumerate(bodies):
            for term in terms_of(body, shortest=1 if with_positions else 3, wide=wide):
                expected[term].append(row)
        stored_rows, stored_groups, stored, directory_bytes, stored_words = decode_segmented(blob)
        # Siglake's layouts say which characters each block's words hold;
        # tables written before 13 December 2026 do not.
        out["character_table"] = CHARACTER_TABLE
        # Terms that begin with a zero byte are values of columns: the ones
        # the index file names, every row under one term of each. A value
        # longer than 1,024 bytes is under the column's term for the rest.
        stored_values = {term: found for term, found in stored.items() if term.startswith("\x00")}
        # Terms that begin with a one byte are attributes: a map's name, a
        # key and the value under it, and rows that hold that. Which
        # attributes are terms, and which are listed among the file's keys
        # instead, is the writer's to say and is not checked here. In a
        # file a worker or a fold wrote an attribute is wholly the one or
        # the other, so a term is to list every row that holds it and no
        # other. A merge keeps what each of its sources chose: the rows of
        # one source may be under the term and those of another among the
        # keys, so there a term is to list rows that hold it and no other,
        # and the rows it leaves out are counted, not looked for.
        stored_attributes = {term: found for term, found in stored.items() if term.startswith("\x01")}
        stored = {term: found for term, found in stored.items() if not term.startswith(("\x00", "\x01"))}
        if stored_attributes:
            held = collections.defaultdict(list)
            for name in sorted({term[1:].split("\x00", 1)[0] for term in stored_attributes}):
                row = 0
                with fs.open_input_file(path) as f:
                    file = pq.ParquetFile(f)
                    # A row group at a time: the maps of a large file are
                    # more than one array holds.
                    for group in range(file.num_row_groups):
                        for entries in file.read_row_group(group, columns=[name]).column(name).to_pylist():
                            seen = set()
                            for key, value in entries or ():
                                # A key met twice in a row counts once, as it is first met.
                                if key in seen:
                                    continue
                                seen.add(key)
                                term = "\x01" + name + "\x00" + key + "\x00" + attribute_text(value)
                                if term in stored_attributes:
                                    held[term].append(row)
                            row += 1
            listed = sum(len(found) for found in stored_attributes.values())
            if out["file"].startswith(MERGED):
                checks["attribute_terms"] = all(found == sorted(set(found)) and set(found) <= set(held[term]) for term, found in stored_attributes.items())
                out["attribute_rows_left_to_the_keys"] = sum(len(held[term]) for term in stored_attributes) - listed
            else:
                checks["attribute_terms"] = stored_attributes == dict(held)
            out["attribute_terms"] = len(stored_attributes)
            out["attribute_rows"] = listed
        fields = [name for name in fields if name not in ATTRIBUTE_MAPS]
        if fields or stored_values:
            expected_values = collections.defaultdict(list)
            for name in fields:
                if name == MINUTE_FIELD:
                    # Not a column: every row is under the minute of its time,
                    # counted from 1970 and written as ten digits.
                    with fs.open_input_file(path) as f:
                        times = pq.ParquetFile(f).read(columns=["timestamp"]).column("timestamp").cast(pa.int64()).to_pylist()
                    values = ["%010d" % (t // 60_000_000) for t in times]
                elif name == SEVERITY_FIELD:
                    with fs.open_input_file(path) as f:
                        numbers = pq.ParquetFile(f).read(columns=["severity_number"]).column("severity_number").to_pylist()
                    values = ["<" if n < 0 else ">" if n > 24 else "%02d" % n for n in numbers]
                else:
                    with fs.open_input_file(path) as f:
                        values = pq.ParquetFile(f).read(columns=[name]).column(name).to_pylist()
                for row, value in enumerate(values):
                    long = len(value.encode()) > 1024
                    expected_values["\x00" + name + ("\x01" if long else "\x00" + value)].append(row)
            checks["column_values"] = stored_values == dict(expected_values)
            out["value_terms"] = len(stored_values)
            out["value_columns"] = fields
        if with_positions:
            # Each word of each row: which term it is and how many words of
            # the row come before it.
            expected_words = collections.defaultdict(lambda: array.array("Q"))
            for row, body in enumerate(bodies):
                for position, word in enumerate(words_of(body, wide)):
                    expected_words[word].append(row << 32 | position)
            checks["positions"] = dict(stored_words) == dict(expected_words)
            out["words"] = sum(len(w) for w in stored_words.values())
        # A file a worker wrote has an index group for each row group; a
        # merged file has one over all its rows.
        merged = out["file"].startswith(MERGED)
        checks["segmented_index"] = stored_rows == rows and stored_groups == ([rows] if merged else group_rows) and stored == dict(expected)
        out["index_groups"] = len(stored_groups)
        out["terms"] = len(stored)
        out["postings"] = sum(len(p) for p in stored.values())
        out["directory_bytes"] = directory_bytes
        out["rows_over_64_terms"] = sum(1 for body in bodies if len([p for p in words_of(body, wide) if len(p.encode()) >= 3]) > 64)

    if "siglake.raw_token_bloom.v1" in kv:
        # Every term of every row, whatever the index beside it holds.
        terms = set()
        for body in bodies:
            terms |= terms_of(body)
        stored = bytes.fromhex(kv["siglake.raw_token_bloom.v1"])
        checks["term_bloom"] = stored == bloom_bytes(terms)
        out["term_bloom_bytes"] = len(stored)
        out["distinct_terms"] = len(terms)

    out["footer_keys"] = sorted(k for k in kv if k.startswith("siglake."))
    out["seconds"] = round(time.time() - started, 1)
    out["ok"] = bool(checks) and all(checks.values())
    return out


def main():
    location = sys.argv[1].rstrip("/")
    count = int(sys.argv[2]) if len(sys.argv) > 2 else 1
    fs, root = pafs.FileSystem.from_uri(location)
    # A third argument keeps only files whose name starts with it: "m-" for
    # the files a merge wrote.
    prefix = sys.argv[3] if len(sys.argv) > 3 else ""
    files = sorted(
        i.path
        for i in fs.get_file_info(pafs.FileSelector(f"{root}/data", recursive=True))
        if i.path.endswith(".parquet") and i.path.rsplit("/", 1)[-1].startswith(prefix)
    )
    # Spread the sample over the run instead of taking the first files written.
    step = max(len(files) // count, 1)
    # Index files the table's statistics list names, by data file: the file,
    # the data file's name as the table writes it, and the blob's type.
    statistics = {}
    try:
        with fs.open_input_file(f"{root}/metadata/version-hint.text") as f:
            version = int(f.read().decode().strip())
        with fs.open_input_file(f"{root}/metadata/v{version}.metadata.json") as f:
            metadata = json.loads(f.read())
        for entry in metadata.get("statistics", []):
            for blob in entry["blob-metadata"]:
                url = blob["properties"]["data_file"]
                statistics[url.split("://", 1)[-1].lstrip("/") if "://" in url else url] = (entry["statistics-path"].split("://", 1)[-1], url, blob["type"])
    except FileNotFoundError:
        pass
    ok = True
    for path in files[::step][:count]:
        result = check_file(fs, root, path, {k: v for k, v in statistics.items() if k == path.lstrip("/")})
        if statistics:
            result["statistics_entries"] = len(statistics)
        result["location"] = location
        ok &= result["ok"]
        print(json.dumps(result), flush=True)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
