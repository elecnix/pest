#!/usr/bin/env python3
"""Crash test: kill the server with SIGKILL at random moments while sessions work, and check what survived.

Each session gets STEPS prompts, one after the other. Each prompt makes the model call bash with a command that
sleeps, then appends one marker line to a file. When every session is done, each marker must be in its file
exactly once: a call that ran twice, or never, fails the test. Every journal must also end idle.
"""

import argparse
import os
import random
import signal
import subprocess
import sys
import threading
import time


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--agent", required=True)
    parser.add_argument("--state", required=True)
    parser.add_argument("--work", required=True)
    parser.add_argument("--url", default="http://127.0.0.1:18434/v1")
    parser.add_argument("--sessions", type=int, default=40)
    parser.add_argument("--steps", type=int, default=3)
    parser.add_argument("--kills", type=int, default=15)
    parser.add_argument("--seed", type=int, default=1)
    options = parser.parse_args()
    random.seed(options.seed)
    os.makedirs(options.work, exist_ok=True)

    def agent(*args, check=True):
        return subprocess.run([options.agent, *args, "--state", options.state], capture_output=True, text=True, check=check)

    server = {"process": None}
    log = open(os.path.join(options.state + ".serve.log"), "a")

    def start():
        server["process"] = subprocess.Popen([options.agent, "serve", "--state", options.state], stdin=subprocess.DEVNULL, stdout=log, stderr=log)

    os.makedirs(options.state, exist_ok=True)
    start()
    sessions = []
    for i in range(options.sessions):
        api = ["responses", "messages"][i % 2]
        stream = ["true", "false"][(i // 2) % 2]
        sid = agent("new", "--name", "chaos-%d" % i, "--api", api, "--model", "mock", "--base-url", options.url,
                    "--stream", stream, "--cwd", options.work).stdout.strip()
        sessions.append(sid)

    failures = []

    def drive(sid):
        marks = os.path.join(options.work, "marks-" + sid)
        for step in range(1, options.steps + 1):
            agent("prompt", sid, "bash: sleep 0.%d; echo %s-%d >> %s" % (random.randint(1, 6), sid, step, marks))
            result = agent("wait", sid, "--timeout", "300", check=False)
            if result.returncode != 0:
                failures.append("%s step %d: wait failed: %s" % (sid, step, result.stderr.strip()))
                return

    drivers = [threading.Thread(target=drive, args=(sid,)) for sid in sessions]
    for d in drivers:
        d.start()
    for k in range(options.kills):
        time.sleep(random.uniform(0.2, 1.5))
        server["process"].send_signal(signal.SIGKILL)
        server["process"].wait()
        start()
        sys.stderr.write("chaos: kill %d\n" % (k + 1))
    for d in drivers:
        d.join()
    server["process"].send_signal(signal.SIGKILL)
    server["process"].wait()

    for sid in sessions:
        marks = os.path.join(options.work, "marks-" + sid)
        lines = open(marks).read().split() if os.path.exists(marks) else []
        expected = ["%s-%d" % (sid, s) for s in range(1, options.steps + 1)]
        if sorted(lines) != expected:
            failures.append("%s: marks %s, expected %s" % (sid, lines, expected))
        shown = agent("show", sid).stdout
        if not shown.rstrip().endswith("next: Idle"):
            failures.append("%s: not idle: %s" % (sid, shown.rstrip().splitlines()[-1]))
    print("%d sessions, %d steps each, %d kills: %d failures" % (len(sessions), options.steps, options.kills, len(failures)))
    for f in failures:
        print("  " + f)
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
