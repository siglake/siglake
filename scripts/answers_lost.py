#!/usr/bin/env python3
"""answers_lost.py <port> <server host:port> <state.json> [<every> [<most>]]

A way to a server on which answers are lost, for scripts/senders_check.sh.

It listens on <port>, passes each HTTP request on to the server and the
server's answer back. Of the requests whose body it has not seen before it
picks every <every>th (4), <most> times at the most (8): such a request is
passed on like the rest, and once the server has answered, the sender's
connection is closed with nothing said on it. The sender then knows as much
as one whose server was killed between taking a request and answering it:
nothing. It sends the request again.

<state.json> is written after each of those and says, for every request
whose answer was taken away, whether it came again, whether its bytes were
then the same (as they arrived, and decompressed) and how the server
answered it the second time.
"""
import asyncio
import gzip
import hashlib
import json
import os
import sys

PORT, SERVER, STATE = int(sys.argv[1]), sys.argv[2], sys.argv[3]
EVERY = int(sys.argv[4]) if len(sys.argv) > 4 else 4
MOST = int(sys.argv[5]) if len(sys.argv) > 5 else 8
HOST, _, SERVER_PORT = SERVER.rpartition(":")
# What the server says of a request it took before, inside its answer.
TAKEN_BEFORE = b"this request was taken before and is not taken again"

seen = set()  # of the bodies, decompressed
lost = {}  # a body's digest, decompressed -> what became of it
state = {"passed_on": 0, "new_bodies": 0, "answers_taken_away": 0, "came_again": 0, "requests": []}


def keep():
    state["requests"] = list(lost.values())
    with open(STATE + ".part", "w") as file:
        json.dump(state, file)
    os.replace(STATE + ".part", STATE)


async def message(reader):
    """One HTTP/1.1 message's first line, header lines and body."""
    head = await reader.readuntil(b"\r\n\r\n")
    first, *lines = head[:-4].split(b"\r\n")
    said = {}
    for line in lines:
        name, _, value = line.partition(b":")
        said[name.strip().lower()] = value.strip()
    if b"chunked" in said.get(b"transfer-encoding", b"").lower():
        body = b""
        while True:
            size = int((await reader.readline()).split(b";")[0].strip() or b"0", 16)
            if size == 0:
                while (await reader.readline()) not in (b"\r\n", b"\n", b""):
                    pass
                break
            body += await reader.readexactly(size)
            await reader.readexactly(2)
    else:
        body = await reader.readexactly(int(said.get(b"content-length", b"0")))
    return first, lines, said, body


async def asked(first, lines, body):
    """The server's answer to the request, whole: its first line, header lines and body."""
    reader, writer = await asyncio.open_connection(HOST, int(SERVER_PORT))
    kept = [line for line in lines if line.partition(b":")[0].strip().lower() not in (b"connection", b"content-length", b"transfer-encoding", b"expect")]
    writer.write(b"\r\n".join([first, *kept, b"content-length: %d" % len(body), b"connection: close"]) + b"\r\n\r\n" + body)
    await writer.drain()
    answer = await message(reader)
    writer.close()
    return answer


async def sender(reader, writer):
    try:
        while True:
            first, lines, said, body = await message(reader)
            answer_first, answer_lines, _, answer_body = await asked(first, lines, body)
            state["passed_on"] += 1
            take_away = False
            if first.startswith(b"POST ") and body:
                plain = body
                if said.get(b"content-encoding", b"").lower() == b"gzip":
                    try:
                        plain = gzip.decompress(body)
                    except (OSError, EOFError):
                        pass
                digest, arrived = hashlib.sha256(plain).hexdigest(), hashlib.sha256(body).hexdigest()
                if digest in lost and not lost[digest]["came_again"]:
                    lost[digest].update({"came_again": True, "same_as_it_arrived": arrived == lost[digest]["arrived"], "same_decompressed": True,
                                         "answered": int(answer_first.split()[1]), "told_taken_before": TAKEN_BEFORE in answer_body})
                    del lost[digest]["arrived"]
                    state["came_again"] += 1
                    keep()
                elif digest not in seen:
                    seen.add(digest)
                    state["new_bodies"] += 1
                    if state["new_bodies"] % EVERY == 0 and state["answers_taken_away"] < MOST:
                        take_away = True
                        lost[digest] = {"path": first.split()[1].decode(), "bytes": len(body), "first_answered": int(answer_first.split()[1]), "arrived": arrived, "came_again": False}
                        state["answers_taken_away"] += 1
                        keep()
            if take_away:
                break
            kept = [line for line in answer_lines if line.partition(b":")[0].strip().lower() not in (b"connection", b"content-length", b"transfer-encoding")]
            writer.write(b"\r\n".join([answer_first, *kept, b"content-length: %d" % len(answer_body), b"connection: close"]) + b"\r\n\r\n" + answer_body)
            await writer.drain()
            break
    except (asyncio.IncompleteReadError, ConnectionError, OSError):
        pass
    finally:
        writer.close()


async def main():
    keep()
    server = await asyncio.start_server(sender, "0.0.0.0", PORT)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
