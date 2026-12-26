#!/usr/bin/env python3
"""in_time_check.py: scripts/in_time.py tried against commands that write what the harness of Rust's tests
writes, and hang, or do not. Needs nothing built and takes about a quarter of a minute. Exit status 0 when
every case held; each case says what it tried."""
import os, signal, subprocess, sys, time

IN_TIME = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'in_time.py')
failed = []


def tried(*limits, script, within, tell=None):
    """Run `sh -c script` under in_time.py with `limits`; returns its status, both streams and the seconds
    it took. `tell` is a signal sent to in_time.py itself after a second."""
    began = time.monotonic()
    run = subprocess.Popen([sys.executable, IN_TIME, *limits, 'sh', '-c', script], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if tell:
        time.sleep(1.0)
        run.send_signal(tell)
    try:
        out, err = run.communicate(timeout=within)
    except subprocess.TimeoutExpired:
        run.kill()
        out, err = run.communicate()
        return None, out, err, time.monotonic() - began
    return run.returncode, out, err, time.monotonic() - began


def gone(pid):
    """Whether no program has this number any more (one that has ended and is not yet collected is gone)."""
    try:
        state = subprocess.run(['ps', '-o', 'stat=', '-p', str(pid)], capture_output=True, text=True).stdout.strip()
    except OSError:
        return False
    return state == '' or state.startswith('Z')


def helper(out):
    """The number of the helper a script started, which it writes as `helper <pid>`."""
    for row in out.splitlines():
        if row.startswith('helper '):
            return int(row.split()[1])
    return None


def holds(name, held, said):
    print(('ok      ' if held else 'FAILED  ') + name + ('' if held else f'\n        {said}'), flush=True)
    if not held:
        failed.append(name)


# 1. A command that ends by itself: what it wrote on each stream, and its own status.
status, out, err, _ = tried(script='echo "test a::quick ... ok"; echo building >&2; exit 3', within=30)
holds('a command that ends is passed on whole, each stream as itself, with its own status', (status, out, err) == (3, 'test a::quick ... ok\n', 'building\n'), (status, out, err))

# 2. A test that hangs, with a helper of its own: ended a second after its time, named, the helper with it.
HANGS = ('sleep 300 & echo "helper $!"; echo "test a::slow has been running for over 60 seconds"; echo "test a::slow ... ok"; '
         'echo "test b::hangs has been running for over 60 seconds"; sleep 300')
status, out, err, took = tried('--test-secs', '61', script=HANGS, within=30)
pid = helper(out)
holds('a test still running past its time ends the command with status 124', status == 124 and took < 15, (status, took, err))
holds('the test that hangs is named, and no test that ended', 'b::hangs' in err and 'a::slow' not in err, err)
holds('what the command had started is ended with it', pid is not None and gone(pid), (pid, err))

# 3. A slow test that ends in time is no hang: the command goes on past the test's time to its own end.
SLOW = 'echo "test c::slow has been running for over 60 seconds"; sleep 1; echo "test c::slow ... ok"; sleep 4; echo "test result: ok. 1 passed"; exit 0'
status, out, err, took = tried('--test-secs', '63', script=SLOW, within=30)
holds('a slow test whose end the harness says is not taken to hang', status == 0 and took >= 5 and err == '', (status, took, err))

# 4. So is a test of a program whose tests are over, though nothing said the end of the test by name.
NEXT = 'echo "test d::slow has been running for over 60 seconds"; echo "test result: ok. 1 passed"; echo "running 2 tests"; sleep 3; exit 0'
status, out, err, took = tried('--test-secs', '61', script=NEXT, within=30)
holds('a program\'s tests being over, none of them is still running', status == 0 and took >= 3 and err == '', (status, took, err))

# 5. A test that should panic, and one of a document, whose names the harness writes with more words.
NAMES = ('echo "test e::refuses has been running for over 60 seconds"; echo "test src/lib.rs - e::shown (line 7) has been running for over 60 seconds"; sleep 1; '
         'echo "test e::refuses - should panic ... ok"; echo "test src/lib.rs - e::shown (line 7) ... ok"; sleep 3; exit 0')
status, out, err, took = tried('--test-secs', '63', script=NAMES, within=30)
holds('the end of a test that should panic, and of a test in a document, is read as its end', status == 0 and err == '', (status, took, err))

# 6. A command that says nothing and does not end: the whole command's limit.
status, out, err, took = tried('--secs', '2', script='sleep 300 & echo "helper $!"; sleep 300', within=30)
pid = helper(out)
holds('a command that runs past the whole limit is ended with status 124', status == 124 and 2 <= took < 15, (status, took, err))
holds('and what it had started is ended and named', pid is not None and gone(pid) and 'sleep 300' in err, (pid, err))

# 7. A helper left running holds the output open after the command has ended.
LEFT = 'sleep 300 & echo "helper $!"; echo "test result: ok. 1 passed"; exit 0'
status, out, err, took = tried(script=LEFT, within=30)
pid = helper(out)
holds('a helper left running does not hold the run open: the command\'s own status, soon', status == 0 and took < 15, (status, took, err))
holds('the helper is ended and named', pid is not None and gone(pid) and 'left these running' in err and 'sleep 300' in err, (pid, err))

# 8. Told to end, it ends what it runs.
status, out, err, took = tried(script='sleep 300 & echo "helper $!"; sleep 300', within=30, tell=signal.SIGTERM)
pid = helper(out)
holds('told to end, it ends the command and what the command started', status == 128 + signal.SIGTERM and took < 15 and pid is not None and gone(pid), (status, took, pid, err))

print(f'{len(failed)} failed' if failed else 'every case held', flush=True)
sys.exit(1 if failed else 0)
