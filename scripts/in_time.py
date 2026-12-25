#!/usr/bin/env python3
"""in_time.py [--test-secs N] [--secs N] <command> [<argument> ...]: run a command that runs tests, and
end it when a test hangs.

    scripts/in_time.py cargo test --release --locked

What the command writes is passed on as it comes, each stream as itself, and its exit status is this
program's. There are two limits:

    --test-secs N   how long one test may run: 300 where it is not given. The harness of Rust's tests says
                    of a test that it "has been running for over 60 seconds"; a test it said so of, and has
                    not said the end of N seconds after the test began, is taken to hang. (So the harness
                    is to write as it does by itself: not --quiet, and not another format. With one test
                    thread it says no such thing, and only --secs holds.)
    --secs N        how long the whole command may run, whatever it says: 900 where it is not given.

Past either, everything the command started is ended, the tests that were running are named, and the exit
status is 124. The command and what it starts are a process group of their own, so a program a test started
ends with them.

A program a test left running, which holds the command's output open after the command itself has ended,
is ended too and named. The exit status is then the command's own.

Build before the limit begins, since a build is no test:

    cargo test --release --locked --no-run && scripts/in_time.py cargo test --release --locked
"""
import argparse, os, re, selectors, signal, subprocess, sys, time

# The harness's own words (library/test in the Rust source): a test that began a minute ago, a test's end,
# and the two lines that open and close the tests of one program.
STILL = re.compile(rb'^test (.+) has been running for over (\d+) seconds\s*$')
ENDED = re.compile(rb'^test (.+?)( - should panic| - compile fail| - compile)? \.\.\. \S')
PROGRAM = re.compile(rb'^(running \d+ tests?|test result: )')
# How long what the command started is given to end when asked, and how long after the command's end its
# output is still read.
ASKED, AFTER = 5.0, 2.0


def main():
    parser = argparse.ArgumentParser(usage='in_time.py [--test-secs N] [--secs N] <command> [<argument> ...]', description='Run a command that runs tests, and end it when a test hangs.')
    parser.add_argument('--test-secs', type=float, default=300.0, help='how long one test may run (300)')
    parser.add_argument('--secs', type=float, default=900.0, help='how long the whole command may run (900)')
    parser.add_argument('command', nargs=argparse.REMAINDER)
    asked = parser.parse_args()
    command = asked.command[1:] if asked.command[:1] == ['--'] else asked.command
    if not command:
        parser.error('no command to run')
    try:
        child = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True)
    except OSError as err:
        sys.exit(f'in_time: {command[0]} could not be started: {err}')
    began = time.monotonic()
    told = []
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, lambda number, _frame: told.append(number))

    reads = selectors.DefaultSelector()
    for pipe, to in ((child.stdout, sys.stdout.buffer), (child.stderr, sys.stderr.buffer)):
        os.set_blocking(pipe.fileno(), False)
        reads.register(pipe, selectors.EVENT_READ, [to, b''])
    # Each test the harness has said is still running, and when it is taken to hang.
    running = {}

    def line(text, now):
        still = STILL.match(text)
        if still:
            running.setdefault(still.group(1).decode(errors='replace'), now - float(still.group(2)) + asked.test_secs)
        elif PROGRAM.match(text):
            running.clear()
        else:
            ended = ENDED.match(text)
            if ended:
                running.pop(ended.group(1).decode(errors='replace'), None)

    def read(timeout):
        """Pass on what has come. False once both streams are closed."""
        for key, _ in reads.select(timeout):
            to, rest = key.data
            try:
                some = os.read(key.fileobj.fileno(), 65536)
            except BlockingIOError:
                continue
            if not some:
                reads.unregister(key.fileobj)
                continue
            to.write(some)
            to.flush()
            *whole, key.data[1] = (rest + some).split(b'\n')
            for text in whole:
                line(text, time.monotonic())
        return bool(reads.get_map())

    def others():
        """The programs of the command's group that are still there, as ps names them."""
        try:
            listed = subprocess.run(['ps', '-A', '-o', 'pgid=', '-o', 'pid=', '-o', 'args='], capture_output=True, text=True, timeout=10).stdout
        except (OSError, subprocess.SubprocessError):
            return []
        rows = (row.split(None, 2) for row in listed.splitlines())
        return [f'{row[1]} {row[2]}' for row in rows if len(row) == 3 and row[0] == str(child.pid) and row[1] != str(child.pid)]

    def end():
        """End the command and everything it started: asked first, then not asked."""
        for sig in (signal.SIGTERM, signal.SIGKILL):
            try:
                os.killpg(child.pid, sig)
            except (ProcessLookupError, PermissionError):
                break
            until = time.monotonic() + ASKED
            while time.monotonic() < until and (child.poll() is None or others()):
                read(0.1)
        child.wait()

    def say(words):
        sys.stdout.flush()
        print(f'in_time: {words}', file=sys.stderr, flush=True)

    while True:
        now = time.monotonic()
        if told:
            say(f'told to end (signal {told[0]}): ending {command[0]} and what it started')
            end()
            return 128 + told[0]
        over = sorted(name for name, at in running.items() if now >= at)
        if over or now - began >= asked.secs:
            if over:
                say(f'{len(over)} test{"s" if len(over) > 1 else ""} ran for over {asked.test_secs:g} s (--test-secs) and {"are" if len(over) > 1 else "is"} taken to hang:')
            else:
                say(f'{command[0]} ran for over {asked.secs:g} s (--secs) and is ended.' + (' The tests the harness said were still running:' if running else ' The harness had said of no test that it was still running.'))
            for name in over or sorted(running):
                say(f'    {name}')
            left = others()
            end()
            if left:
                say('ended with it, what it had started:')
                for row in left:
                    say(f'    {row}')
            return 124
        if child.poll() is not None:
            # The command has ended. What is left of its output is read; a stream still open after that is
            # held by a program the command left running.
            until = time.monotonic() + AFTER
            while read(0.1) and time.monotonic() < until:
                pass
            # (Asked twice, a moment apart: a program that is on its way out is not one left running.)
            left = others()
            if left:
                time.sleep(0.3)
                left = [row for row in others() if row in left]
            if left:
                say(f'{command[0]} ended and left these running, which are ended now:')
                for row in left:
                    say(f'    {row}')
                end()
            return child.returncode if child.returncode >= 0 else 128 - child.returncode
        nearest = min([began + asked.secs] + list(running.values()))
        if reads.get_map():
            read(max(0.0, min(0.5, nearest - now)))
        else:
            # Both streams are closed: the command is at its end, or goes on in silence.
            time.sleep(0.02)


if __name__ == '__main__':
    sys.exit(main())
