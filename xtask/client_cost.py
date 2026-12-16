"""Run a bounded client workload. Store one JSON object per verified run."""
import argparse
import hashlib
import itertools
import json
import math
import os
from pathlib import Path
import platform
import statistics
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
TARGET = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")).resolve()
# (record bytes, partitions, distribution, mode, codec, request bytes)
NORMAL = (100, 1, "balanced", "normal", "none", "default")
STRESS = (100, 32, "hot", "stress", "none", "default")
SLOW = (100, 32, "hot", "slow", "none", "default")
# Compressed requests: one 16 KiB record each, or 1 MiB batches of them.
COMPRESSED = [(16384, 1, "balanced", "normal", codec, request)
              for codec in ("lz4", "zstd") for request in ("16k", "1m")]
SAMPLES = {"default": 500, "16k": 500, "1m": 4096}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def percentiles(ns):
    ordered = sorted(ns)
    return {f"p{q}": ordered[math.ceil(q * len(ordered) / 100) - 1] / 1000
            for q in (50, 95, 99, 100)}


def summarize(data):
    n = data["offered"]
    samples = data["samples"]
    require(n == data["completed"] == data["verified"] == len(samples) and n in (500, 4096),
            "offered, delivered, stored and sampled totals must agree")
    offsets = set()
    queue, latency, admission, events = [], [], [], []
    for index, (ident, due, start, admitted, done, partition, offset) in enumerate(samples):
        require(index == ident and due == index * 10**9 // data["rate"],
                "missing or wrongly scheduled arrival")
        require(0 <= due <= start <= admitted <= done <= data["elapsed_ns"], "invalid timing")
        require(offset >= 0 and (partition, offset) not in offsets, "duplicate acknowledgement")
        offsets.add((partition, offset))
        events.extend([(start, 1), (done, -1)])
        queue.append(start - due)
        admission.append(admitted - start)
        latency.append(done - due)
    outstanding = peak = 0
    for _, delta in sorted(events):
        outstanding += delta
        peak = max(peak, outstanding)
    require(peak <= data["window"] == 64, "outstanding limit exceeded")
    for mode, reading in data.get("consume", {}).items():
        require(reading["completed"] == n, f"incomplete {mode} pass")
    return dict(peak_outstanding=peak, queue_us=percentiles(queue), enqueue_us=percentiles(admission),
                latency_us=percentiles(latency), achieved_rps=n * 1e9 / data["elapsed_ns"])


def controls():
    samples = [[i, i, i, i, i + 1, 0, i] for i in range(500)]
    data = dict(offered=500, verified=500, completed=500, samples=samples,
                elapsed_ns=500, rate=10**9, window=64)
    require(summarize(data)["latency_us"]["p99"] == .001, "percentile")
    for bad in [[[i, i, i, i, 500, 0, i] for i in range(500)], samples[:-1], samples[:-1] + [samples[0]],
                samples[:-1] + [[499, 499, 499, 499, 500, 0, 0]]]:
        try:
            summarize(dict(data, samples=bad))
        except ValueError:
            continue
        raise AssertionError("invalid run accepted")
    print("Sample integrity controls passed")


def command(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=["smoke", "matrix", "noise", "self-test"], default="smoke", nargs="?")
    suite = parser.parse_args().suite
    if suite == "self-test":
        controls()
        return
    subprocess.run(["cargo", "build", "--release", "--locked", "--example", "client_cost",
                    "--features", "test-broker,zstd"], check=True, cwd=ROOT)
    binary = TARGET / "release/examples/client_cost"
    manifest = dict(revision=command("git", "rev-parse", "HEAD"),
                    dirty=bool(command("git", "status", "--porcelain")),
                    executable_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                    compiler=command("rustc", "-Vv"), system=platform.platform(),
                    architecture=platform.machine(), cpus=os.cpu_count(), client_threads=1,
                    host_id=hashlib.sha256(platform.node().encode()).hexdigest()[:12],
                    broker="two loopback fake nodes, separate process", broker_workers=2,
                    logging="off", acks="all", idempotent=True,
                    sample_columns=["id", "scheduled_ns", "start_ns", "enqueued_ns",
                                    "completion_ns", "partition", "offset"])
    cases = [NORMAL, STRESS, SLOW]
    if suite == "matrix":
        cases = [(*c, "none", "default") for c in
                 itertools.product([100, 16384], [1, 32], ["balanced", "hot"], ["normal"])]
        cases += COMPRESSED + [STRESS, SLOW]
    if suite == "noise":
        cases = [NORMAL] * 20
    output = TARGET / f"client-cost-{suite}-{time.time_ns()}.jsonl"
    print(f"Raw measurements: {output}", flush=True)
    results = []
    start = time.monotonic()
    with output.open("x") as log:
        for i, case in enumerate(cases):
            config = dict(manifest, suite=suite, run=i, payload_bytes=case[0],
                          partitions=case[1], distribution=case[2], mode=case[3],
                          compression=case[4], request=case[5],
                          batch_size={"default": None, "16k": 16384, "1m": 1 << 20}[case[5]],
                          linger_ms=100 if case[5] == "1m" else 1,
                          delay_ms=20 if case == SLOW else 0)
            try:
                raw = subprocess.check_output([binary, *map(str, case)], timeout=120)
                data = json.loads(raw)
                require(data["rate"] == (5000 if case[3] == "normal" else 20000), "rate mismatch")
                require(data["offered"] == SAMPLES[case[5]], "sample count mismatch")
                if case[1:3] == (1, "balanced"):
                    require(set(data["consume"]) == {"poll", "recv", "identity", "copy", "typed",
                                                    "cold", "cancel", "seek"}, "missing consumer pass")
                summary = summarize(data)
                result = dict(config=config, **data, **summary)
                log.write(json.dumps(result, allow_nan=False) + "\n")
                log.flush()
            except Exception as error:
                log.write(json.dumps(dict(config=config, invalid=str(error))) + "\n")
                raise
            results.append(result)
            print(f"{i:2} {case} {data['completed']}/{data['offered']} "
                  f"{summary['achieved_rps']:.0f}/{data['rate']} records/s "
                  f"p99 {summary['latency_us']['p99']:.0f} µs, queue {summary['queue_us']['p99']:.0f} µs "
                  f"CPU {data['cpu_ns_per_record']/1000:.2f} µs/record, "
                  f"{data['records_per_batch']:.1f} records/batch", flush=True)
    print(f"Suite elapsed {time.monotonic()-start:.2f} s")
    if suite == "noise":
        for key in ["cpu_ns_per_record", "achieved_rps"]:
            changes = [abs(b[key] / a[key] - 1) for a, b in zip(results[::2], results[1::2])]
            print(f"{key} absolute pair drift: median {statistics.median(changes):.1%}, max {max(changes):.1%}")
    else:
        for key in ["queue_us", "latency_us"]:
            require(results[-1][key]["p99"] > results[-2][key]["p99"],
                    f"slow-node control inconclusive for {key}, inspect raw data")


if __name__ == "__main__":
    main()
