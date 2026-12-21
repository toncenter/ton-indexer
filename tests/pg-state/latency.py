"""Validate a one-MC-at-a-time replay and report worker-side latency in milliseconds."""
import csv
import json
import math
from pathlib import Path
import re
import statistics
import sys


def measurements(path, first, last):
    hashes = [line.split("|") for line in (path / "blocks.txt").read_text().splitlines()]
    if [int(n) for n, _ in hashes] != list(range(first, last + 1)):
        raise ValueError("unexpected MC range in history")
    events = {}
    with (path / "latency.log").open(errors="replace") as log:
        for line in log:
            match = re.search(r"@LIVE (\d+) (\w+) (\d+)", line)
            if not match:
                continue
            height, stage, timestamp = match.groups()
            seqno = int(height)
            stamps = events.setdefault(seqno, {})
            if stage in stamps or not first <= seqno <= last:
                raise ValueError(f"unexpected or repeated {stage} at MC {seqno}")
            stamps[stage] = int(timestamp)

    previous = 0
    for n, root in hashes:
        t = events[int(n)]
        if not (previous <= t["release"] <= t["fetch"] <= t["state_prepare"] <= t["state_write"]
                <= t["state_commit"] <= t["ready"] <= t["history_commit"] <= t["finalized"]
                and t["fetch"] <= t["history_prepare"] <= t["history_write"] <= t["wait"] <= t["ready"]):
            raise ValueError(f"invalid stage order or overlapping blocks at MC {n}")
        previous = t["finalized"]
        wait = t["ready"] - t["wait"]
        times = {
            "state_prepare": t["state_write"] - t["state_prepare"],
            "state_write": t["state_commit"] - t["state_write"],
            "state_total": t["state_commit"] - t["state_prepare"],
            "history_prepare": t["history_write"] - t["history_prepare"],
            "history_write": t["history_commit"] - t["history_write"] - wait,
            "wait_for_state": wait,
            "publish": t["finalized"] - t["history_commit"],
            "visible": t["finalized"] - t["release"],
        }
        yield {"seqno": int(n), "root_hash": root, **{k: v / 1000 for k, v in times.items()}}


def report(path, start, end, warmup):
    rows = list(measurements(path, start - warmup, end))[warmup:]
    with (path / "latency.csv").open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)
    summary = dict(first=start, last=end, warmup=warmup, count=len(rows), ms={})
    print(f"MC {start}..{end}, {len(rows)} samples, {warmup} warmup")
    print(f"{'milliseconds':20} {'p50':>10} {'p95':>10} {'p99':>10}")
    for key in rows[0]:
        if key in ("seqno", "root_hash"):
            continue
        data = sorted(row[key] for row in rows)
        stats = {f"p{q}": data[math.ceil(len(data) * q / 100) - 1] for q in (50, 95, 99)}
        summary["ms"][key] = stats
        print(f"{key:20}", " ".join(f"{v:10.3f}" for v in stats.values()))
    (path / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


def compare(before, after):
    if (before / "blocks.txt").read_bytes() != (after / "blocks.txt").read_bytes():
        raise ValueError("different MC ranges or root hashes (including warmup)")

    def read(path):
        with (path / "latency.csv").open() as source:
            return list(csv.DictReader(source))

    a, b = read(before), read(after)
    if not a or [x["seqno"] for x in a] != [x["seqno"] for x in b]:
        raise ValueError("different measurement ranges")
    print(f"{len(a)} matched MC blocks, {before.name} -> {after.name}")
    print(f"{'milliseconds':20} {'median delta':>13} {'faster':>10}")
    for key in a[0]:
        if key in ("seqno", "root_hash"):
            continue
        delta = [float(y[key]) - float(x[key]) for x, y in zip(a, b)]
        faster = sum(value < 0 for value in delta) / len(delta)
        print(f"{key:20} {statistics.median(delta):13.3f} {faster:10.1%}")


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "--compare":
        compare(Path(sys.argv[2]), Path(sys.argv[3]))
    elif len(sys.argv) == 5:
        report(Path(sys.argv[1]), *map(int, sys.argv[2:]))
    else:
        sys.exit("usage: latency.py OUT FIRST LAST WARMUP | --compare BEFORE AFTER")
