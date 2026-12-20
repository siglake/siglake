#!/usr/bin/env python3
"""log_guard_check.py: what scripts/log_guard_check.sh needs of a log's bytes.

  send <address> <rows> [<rows> ...]   one OTLP/HTTP request of log records for each number, each answered 200
  frames <segment file>                the frames of the file as JSON: [{"at", "len", "whole"}], and its length
  cut <segment file> <frame> <bytes>   end the file <bytes> into the frame of that number (from 0)
  flip <segment file> <frame>          make one byte in the body of that frame another
  nothing <segment file> <from> <to>   make the bytes from the middle of one frame to the middle of another nothing
  within <segment file> <frame>        end the file, after the frames before that number, in the middle of a request
                                       sent plain whose bytes hold that frame whole, as it is in the file
  says <segment file> <frame>          make one byte in the body of that frame another, and put after the frame one
                                       that is whole by its checksum and whose body is the header of a zstd frame
                                       that says it holds 2^62 bytes

A frame is [u32 length][u32 crc32][u8 encoding][body], with sixteen bytes after the body where the encoding's
high bit says so (src/wal.rs).
"""
import json
import struct
import sys
import urllib.request
import zlib


def varint(n):
    out = b""
    while n >= 0x80:
        out += bytes([n & 0x7F | 0x80])
        n >>= 7
    return out + bytes([n])


def field(number, body):
    return bytes([number << 3 | 2]) + varint(len(body)) + body


def request(rows):
    """An ExportLogsServiceRequest of `rows` log records, no two requests alike."""
    records = b"".join(field(2, field(5, field(1, f"request of {rows} rows, row {n}".encode()))) for n in range(rows))
    return field(1, field(2, records))


def frames(data):
    found, at = [], 0
    while at + 9 <= len(data):
        length, crc, said = struct.unpack_from("<IIB", data, at)
        whole = at + 9 + length + (16 if said & 0x80 else 0)
        if length == 0 or whole > len(data) or zlib.crc32(data[at + 9:whole]) != crc:
            break
        found.append({"at": at, "len": length, "whole": whole})
        at = whole
    return found


def main():
    what, args = sys.argv[1], sys.argv[2:]
    if what == "send":
        for rows in args[1:]:
            asked = urllib.request.Request(f"http://{args[0]}/v1/logs", data=request(int(rows)), headers={"content-type": "application/x-protobuf"})
            with urllib.request.urlopen(asked, timeout=10) as answer:
                if answer.status != 200:
                    sys.exit(f"a request of {rows} rows was answered {answer.status}")
        return
    path = args[0]
    with open(path, "rb") as file:
        data = bytearray(file.read())
    found = frames(bytes(data))
    if what == "frames":
        print(json.dumps({"frames": found, "bytes": len(data)}))
        return
    if what == "cut":
        frame = found[int(args[1])]
        data = data[: frame["at"] + int(args[2])]
    elif what == "flip":
        frame = found[int(args[1])]
        data[frame["at"] + 9 + frame["len"] // 2] ^= 0x04
    elif what == "nothing":
        first, last = found[int(args[1])], found[int(args[2])]
        start, end = (first["at"] + first["whole"]) // 2, (last["at"] + last["whole"]) // 2
        data[start:end] = bytes(end - start)
    elif what == "within":
        frame = found[int(args[1])]
        inner = bytes(data[frame["at"]:frame["whole"]])
        # What a server had written of the request when it was stopped: its header, which says a body longer
        # than what follows, and of the body a beginning as a request has one, the frame, and some more.
        written = b"\x0a\x05plain" + bytes(n * 37 % 251 for n in range(300)) + inner + bytes(n * 91 % 251 for n in range(200))
        data = data[: frame["at"]] + struct.pack("<IIB", len(written) + 700, 0x5EED5EED, 0) + written
    elif what == "says":
        frame = found[int(args[1])]
        data[frame["at"] + 9 + frame["len"] // 2] ^= 0x04
        # The magic of a zstd frame, a descriptor of one segment with eight bytes of size, the size, and no more.
        body = bytes([0x28, 0xB5, 0x2F, 0xFD, 0xE0]) + struct.pack("<Q", 1 << 62) + bytes(24)
        data[frame["whole"]:frame["whole"]] = struct.pack("<IIB", len(body), zlib.crc32(body), 2) + body
    else:
        sys.exit(f"no such thing to do: {what}")
    with open(path, "wb") as file:
        file.write(data)


if __name__ == "__main__":
    main()
