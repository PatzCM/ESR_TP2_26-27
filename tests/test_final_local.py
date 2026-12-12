#!/usr/bin/env python3
"""Final scenario (2 servers x 2 streams, 5 clients) on ONE machine, no CORE.

Same overlay (Mixed_testing/cenarioF.json: 20 nodes) and the same roles as
tools/core_final_2x2.sh, but every node runs on 127.0.0.1 with its own port:

    S1 = n16 (bootstrapper): n16/video1 = movie,  n16/video2 = movie2
    S2 = n20               : n20/video1 = movie2, n20/video2 = movie
    n17 -> n16/video1   n18 -> n16/video2   n19 -> n20/video1
    n22 -> n20/video2   n23 -> n16/video1   (same stream as n17: replication)

After 25 s (routes settle), it measures frames/s for 10 s, kills one node
(kill -9, no LEAVE; default n9), and checks every second how long each client
goes without video. Then it measures frames/s again.

There are no link delays here (localhost), so routes follow the hop count, and
the times measure only the protocol timers (HELLO 6 s, ANNOUNCE 5 s, ...).
For the real numbers, run tools/core_final_2x2.sh in CORE.

    python3 tests/test_final_local.py            (kills n9, ~75 s)
    python3 tests/test_final_local.py n5         (kills another node)
"""
import json
import os
import re
import subprocess
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONFIG = os.path.join(ROOT, "Mixed_testing", "cenarioF.json")
VIDEOS = os.path.join(ROOT, "streaming", "videos")
V1, V2 = os.path.join(VIDEOS, "movie.Mjpeg"), os.path.join(VIDEOS, "movie2.Mjpeg")
BASE = 5400
BOOT = "n16"
SERVE = {"n16": ["video1=" + V1, "video2=" + V2],
         "n20": ["video1=" + V2, "video2=" + V1]}
WATCH = {"n17": "n16/video1", "n18": "n16/video2", "n19": "n20/video1",
         "n22": "n20/video2", "n23": "n16/video1"}
# ott.py numbers a server's streams in name order (video1 -> 1, video2 -> 2)
EXPECTED = {c: "%s/%s" % (w.split("/")[0], w[-1]) for c, w in WATCH.items()}
SETTLE, MEASURE, WATCH_FAIL = 25, 10, 30
FRAME_LINE = re.compile(r"^(\S+/\d+) frame ")


def count(path):
    """{"n16/1": frames, ...} seen in a client's log so far."""
    seen = {}
    with open(path, errors="replace") as f:
        for line in f:
            m = FRAME_LINE.match(line)
            if m:
                seen[m.group(1)] = seen.get(m.group(1), 0) + 1
    return seen


def main():
    victim = sys.argv[1] if len(sys.argv) > 1 else "n9"
    if not os.path.isfile(V2):
        sys.exit("streaming/videos/movie2.Mjpeg missing: run python3 tools/make_video2.py")
    cfg = json.load(open(CONFIG))
    names = sorted(cfg["nodes"], key=lambda n: (n != BOOT, int(n[1:])))
    if victim not in names or victim in SERVE:
        sys.exit("pick a relay or client node to kill, e.g. n9")
    port = {n: BASE + i for i, n in enumerate(names)}

    tmp = tempfile.mkdtemp(prefix="ott-final-")
    topo = os.path.join(tmp, "topo.json")
    with open(topo, "w") as f:
        json.dump({"min_degree": cfg["min_degree"], "links": cfg["links"],
                   "nodes": {n: {"ip": "127.0.0.1", "port": port[n]} for n in names}}, f)

    procs, logs = {}, {}
    for n in names:
        cmd = [sys.executable, "-u", os.path.join(ROOT, "ott.py"), "--id", n, "--port", str(port[n])]
        cmd += ["--config", topo] if n == BOOT else ["--bootstrapper", "127.0.0.1:%d" % port[BOOT]]
        for item in SERVE.get(n, []):
            cmd += ["--serve", item]
        if n in WATCH:
            cmd += ["--watch", WATCH[n], "--no-gui"]
        logs[n] = os.path.join(tmp, n + ".log")
        procs[n] = subprocess.Popen(cmd, stdout=open(logs[n], "w"), stderr=subprocess.STDOUT,
                                    stdin=subprocess.DEVNULL)
        if n == BOOT:
            time.sleep(1)                           # bootstrapper first

    def frames(c):
        return count(logs[c]).get(EXPECTED[c], 0)

    try:
        time.sleep(SETTLE)
        a = {c: frames(c) for c in WATCH}
        time.sleep(MEASURE)
        b = {c: frames(c) for c in WATCH}
        fps_before = {c: (b[c] - a[c]) / MEASURE for c in WATCH}

        last, gap, maxgap = dict(b), {c: 0 for c in WATCH}, {c: 0 for c in WATCH}
        procs[victim].kill()
        for _ in range(WATCH_FAIL):
            time.sleep(1)
            for c in WATCH:
                now = frames(c)
                gap[c] = gap[c] + 1 if now == last[c] else 0
                maxgap[c] = max(maxgap[c], gap[c])
                last[c] = now
        c0 = {c: frames(c) for c in WATCH}
        time.sleep(5)
        fps_after = {c: (frames(c) - c0[c]) / 5 for c in WATCH}
        seen = {c: sorted(count(logs[c])) for c in WATCH}
    finally:
        for p in procs.values():
            p.terminate()
        for p in procs.values():
            try:
                p.wait(3)
            except subprocess.TimeoutExpired:
                p.kill()

    print("client  watches      fps before  longest gap after killing %-4s  fps after  streams seen"
          % victim)
    for c in WATCH:
        print("%-6s  %-11s  %10.1f  %31d s  %9.1f  %s"
              % (c, WATCH[c], fps_before[c], maxgap[c], fps_after[c], ", ".join(seen[c]) or "-"))

    fps_ok = 20 * 0.7                               # allow 30% below 20 fps
    checks = {
        "every client plays its own stream at ~20 frames/s":
            all(fps_before[c] >= fps_ok for c in WATCH),
        "no client receives a stream it did not ask for":
            all(set(seen[c]) <= {EXPECTED[c]} for c in WATCH),
        "every client plays again after %s dies" % victim:
            all(fps_after[c] >= fps_ok and gap[c] == 0 for c in WATCH if c != victim),
    }
    for name, ok in checks.items():
        print("%s  %s" % ("OK  " if ok else "FAIL", name))
    print("logs: %s" % tmp)
    sys.exit(0 if all(checks.values()) else 1)


if __name__ == "__main__":
    main()
