#!/usr/bin/env python3
"""Fail when a benchmark regresses against the recorded baseline.

# Why this exists

Run `just bench-baseline` on a known-good reference, then `just bench-check`
on the candidate using the same Criterion output directory. Both passes
must measure the same set of cases. The check compares fresh output against
the saved baseline and leaves that baseline intact.

The gate flags a mean slowdown above THRESHOLD when the 95% confidence
interval excludes zero. Host contention and in-process broker work can
shift an entire run. Reproduce a failure on a quiet machine before
attributing it to a change in the client.

The baseline carries a manifest: revision, dirty flag, toolchain, features,
host fingerprint and case list. A check refuses a dirty baseline, a baseline
of the candidate's own clean tree, a different case list, toolchain, feature
set or host: each of those makes the comparison meaningless.

Before timing anything, every mode runs the bench binaries with
`KRAFKA_GATE_CONTROLS=1`: each production shape is built with a planted
misconfiguration and its precondition must refuse it.

`calibrate` decides which cases may gate. Eleven consecutive runs of one
build give ten identical-build pairs; five runs with
`tests/plants/gate-slowdown.patch` applied in a scratch copy (15 % more
work per iteration) must each fail. A case is admitted when no pair fails,
the median absolute change is at most 3 % and the maximum at most 7 %, and
every planted run fails it. The rest are listed in DIAGNOSTIC: `check`
reports their change but does not fail on it. Calibration fails when its
classification disagrees with DIAGNOSTIC.

Run: python3 xtask/bench_check.py baseline
     python3 xtask/bench_check.py check
     python3 xtask/bench_check.py calibrate [pairs] [planted]
     python3 xtask/bench_check.py --self-test   # the planted-input controls
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# The benchmarks the gate runs: end-to-end send and consume paths against the
# fake broker. `zstd` for the Zstd shape's encoder.
BENCHES = ("send_path", "consume_path")
FEATURES = "test-broker,zstd"
BASELINE = "gate"
CRITERION_ARGS = ("--warm-up-time", "1", "--measurement-time", "5")
MANIFEST = "gate-manifest.json"
PLANT = ROOT / "tests" / "plants" / "gate-slowdown.patch"

# A mean slowdown beyond this fails the build.
#
# 10% is loose on purpose: the harness is a lock-bound in-memory broker on
# whatever machine runs it, so the noise floor is real. The gate exists to
# catch a real regression, not 3% drift.
THRESHOLD = 0.10

# Calibration bounds a case must meet to gate.
MEDIAN_DRIFT = 0.03
MAX_DRIFT = 0.07

# Cases whose identical-build drift exceeded the calibration bounds on the
# reference host: `check` reports their change and never fails on it.
DIAGNOSTIC: tuple[str, ...] = ()

# The pair whose per-record ratio is reported: `recv` against `poll` with a
# subscriber installed. A figure, never a verdict.
RATIO = ("consume_subscriber/recv", "consume_subscriber/poll")


def criterion_dir() -> Path:
    if home := os.environ.get("CRITERION_HOME"):
        return Path(home)
    target = os.environ.get("CARGO_TARGET_DIR")
    return (Path(target) if target else ROOT / "target") / "criterion"


def cargo_bench(extra: list[str], cwd: Path = ROOT, env: dict[str, str] | None = None,
                capture: bool = False) -> subprocess.CompletedProcess[str]:
    cmd = ["cargo", "bench", "--features", FEATURES]
    for bench in BENCHES:
        cmd += ["--bench", bench]
    return subprocess.run(cmd + extra, cwd=cwd, env=env, text=True,
                          capture_output=capture)


def run_benches(mode_flag: str, name: str = BASELINE, cwd: Path = ROOT,
                env: dict[str, str] | None = None) -> float:
    """Run the gated benchmarks; return the wall-clock time they started at."""
    # Criterion stamps files with the filesystem clock; a one-second margin
    # absorbs coarse mtime resolution without admitting an earlier run.
    started = time.time() - 1
    result = cargo_bench(["--", mode_flag, name, *CRITERION_ARGS], cwd=cwd, env=env)
    if result.returncode != 0:
        raise SystemExit(f"✗ cargo bench failed (exit {result.returncode})")
    return started


def run_controls(cwd: Path = ROOT, env: dict[str, str] | None = None) -> int:
    """Every shape's precondition must refuse its planted misconfiguration."""
    env = dict(env or os.environ, KRAFKA_GATE_CONTROLS="1")
    result = cargo_bench([], cwd=cwd, env=env, capture=True)
    refused = [line for line in result.stdout.splitlines() if line.startswith("✓ control")]
    missed = [line for line in result.stdout.splitlines() if line.startswith("✗ control")]
    if result.returncode != 0 or missed or not refused:
        print(result.stdout + result.stderr[-4000:], file=sys.stderr)
        print("✗ Shape controls: a precondition accepted a planted misconfiguration",
              file=sys.stderr)
        return 1
    print(f"✓ Shape controls: {len(refused)} planted misconfigurations refused")
    return 0


def fresh_cases(root: Path, since: float) -> set[str]:
    return {str(p.parent.parent.relative_to(root))
            for p in root.glob("**/new/benchmark.json") if p.stat().st_mtime >= since}


def _interval(path: Path) -> tuple[float, float, float] | None:
    try:
        mean = json.loads(path.read_text())["mean"]
        point = mean["point_estimate"]
        lower = mean["confidence_interval"]["lower_bound"]
        upper = mean["confidence_interval"]["upper_bound"]
    except (OSError, KeyError, TypeError, OverflowError, json.JSONDecodeError):
        return None
    if not all(type(v) in (float, int) and math.isfinite(v)
               for v in (point, lower, upper)) or lower > upper:
        return None
    return point, lower, upper


def changes(criterion: Path, since: float) -> tuple[dict[str, tuple[float, float, float]], list[str]]:
    """Change estimates written at or after `since`, and the cases without one."""
    found: dict[str, tuple[float, float, float]] = {}
    missing: list[str] = []
    for bench_json in sorted(criterion.glob("**/new/benchmark.json")):
        if bench_json.stat().st_mtime < since:
            continue
        case = bench_json.parent.parent
        name = str(case.relative_to(criterion))
        estimates = case / "change" / "estimates.json"
        interval = (_interval(estimates)
                    if estimates.is_file() and estimates.stat().st_mtime >= since else None)
        if interval is None:
            missing.append(name)
        else:
            found[name] = interval
    return found, missing


def regressed(point: float, lower: float) -> bool:
    # Regression only when the whole interval is on the slow side: a point
    # estimate above the threshold whose interval straddles zero is noise.
    return point > THRESHOLD and lower > 0


def judge(criterion: Path, since: float, diagnostic: tuple[str, ...] = DIAGNOSTIC) -> int:
    """Judge the measurements written at or after `since`."""
    found, missing = changes(criterion, since)
    if missing:
        print(
            f"✗ Missing or invalid comparison against baseline `{BASELINE}` for: "
            + ", ".join(missing)
            + "\n  Record one with `just bench-baseline` on a known-good commit.",
            file=sys.stderr,
        )
        return 1
    if not found:
        print("✗ This run produced no measurements.", file=sys.stderr)
        return 1

    regressions = []
    for name, (point, lower, upper) in sorted(found.items()):
        if name in diagnostic:
            print(f"  · {name}: {point:+.1%} (diagnostic, not gated)")
        elif regressed(point, lower):
            regressions.append((name, point, lower, upper))
        elif point < -THRESHOLD and upper < 0:
            print(f"  ↓ {name}: {point:+.1%} (faster)")

    gated = len(found) - len([n for n in found if n in diagnostic])
    if regressions:
        print(
            f"\n✗ Benchmark regression: {len(regressions)} of {gated} gated "
            f"measurements slower than baseline `{BASELINE}` by more than "
            f"{THRESHOLD:.0%}\n",
            file=sys.stderr,
        )
        for name, point, lower, upper in regressions:
            print(
                f"  - {name}: {point:+.1%} (95% CI {lower:+.1%} … {upper:+.1%})",
                file=sys.stderr,
            )
        print(
            "\nInspect host load and reproduce with the same build settings.\n"
            "`python3 xtask/bench_check.py calibrate` measures this host's noise.",
            file=sys.stderr,
        )
        return 1

    print(
        f"✓ Benchmark check: {gated} gated measurements, none slower than "
        f"{THRESHOLD:.0%} vs baseline `{BASELINE}`"
    )
    return 0


def report_ratio(criterion: Path) -> None:
    """Print recv/poll time per record with a subscriber, from the last run."""
    values = [_interval(criterion / case / "new" / "estimates.json") for case in RATIO]
    if all(values):
        print(f"  recv/poll per record with a subscriber: {values[0][0] / values[1][0]:.2f}×")


# ── Baseline identity ──────────────────────────────────────────────────────


def git(*args: str) -> str:
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()


def identity() -> dict[str, object]:
    host = "|".join([platform.node(), platform.machine(), platform.system(),
                     platform.release(), str(os.cpu_count())])
    return dict(
        revision=git("rev-parse", "HEAD"),
        dirty=bool(git("status", "--porcelain")),
        toolchain=subprocess.check_output(["rustc", "-V"], text=True).strip(),
        features=FEATURES,
        host=hashlib.sha256(host.encode()).hexdigest()[:12],
    )


def refusal(baseline: dict[str, object], candidate: dict[str, object]) -> str | None:
    """Why `candidate` must not be compared with `baseline`, if it must not."""
    if baseline.get("dirty") is not False:
        return "the baseline was recorded from a dirty tree"
    if baseline.get("revision") == candidate["revision"] and not candidate["dirty"]:
        return (f"the baseline was recorded from the candidate itself "
                f"({str(candidate['revision'])[:12]}); record it on a known-good revision")
    for key, what in (("toolchain", "toolchain"), ("features", "feature set"), ("host", "host")):
        if baseline.get(key) != candidate[key]:
            return f"the baseline was recorded with a different {what}: {baseline.get(key)}"
    return None


# ── Calibration ────────────────────────────────────────────────────────────


def classify(pairs: dict[str, list[float]], pair_failures: dict[str, int],
             planted: dict[str, list[bool]]) -> dict[str, str]:
    """Admit a case, or name why it stays diagnostic."""
    verdicts = {}
    for name, drift in sorted(pairs.items()):
        absolute = [abs(d) for d in drift]
        median, worst = statistics.median(absolute), max(absolute)
        caught = planted.get(name, [])
        if pair_failures.get(name, 0):
            verdicts[name] = f"diagnostic: {pair_failures[name]} identical-build pair(s) failed"
        elif median > MEDIAN_DRIFT or worst > MAX_DRIFT:
            verdicts[name] = f"diagnostic: drift median {median:.1%}, max {worst:.1%}"
        elif not caught or not all(caught):
            verdicts[name] = f"diagnostic: planted slowdown caught {sum(caught)} of {len(caught)}"
        else:
            verdicts[name] = f"admitted: drift median {median:.1%}, max {worst:.1%}"
    return verdicts


def planted_tree(tmp: Path) -> Path:
    """A scratch copy of the tree with the slowdown plant applied."""
    copy = tmp / "tree"
    shutil.copytree(ROOT, copy, ignore=shutil.ignore_patterns("target", ".git", ".claude", "fuzz"))
    subprocess.run(["patch", "-p1", "--forward", "--silent", "-i", str(PLANT)],
                   cwd=copy, check=True)
    return copy


def calibrate(pair_count: int, planted_count: int) -> int:
    target = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target"))
    home = target / "criterion-calibrate"
    shutil.rmtree(home, ignore_errors=True)
    env = dict(os.environ, CRITERION_HOME=str(home))
    if run_controls(env=env):
        return 1
    log_path = target / f"bench-calibration-{time.time_ns()}.jsonl"
    print(f"Raw calibration: {log_path}", flush=True)
    who = identity()
    pairs: dict[str, list[float]] = {}
    failures: dict[str, int] = {}
    planted: dict[str, list[bool]] = {}
    started = time.monotonic()
    with log_path.open("x") as log:
        def record(kind: str, index: int, since: float, wall: float) -> None:
            found, missing = changes(home, since)
            if missing:
                raise SystemExit(f"✗ {kind} run {index}: no comparison for {missing}")
            load = os.getloadavg()[0]
            for name, (point, lower, upper) in sorted(found.items()):
                failed = regressed(point, lower)
                if kind == "pair":
                    pairs.setdefault(name, []).append(point)
                    failures[name] = failures.get(name, 0) + failed
                else:
                    planted.setdefault(name, []).append(failed)
                log.write(json.dumps(dict(identity=who, kind=kind, run=index, case=name,
                                          change=point, lower=lower, upper=upper,
                                          failed=failed, load_1m=load)) + "\n")
            log.flush()
            print(f"  {kind} {index}: {len(found)} cases, {wall:.0f} s, load {load:.1f}, "
                  f"{sum(regressed(p, lo) for p, lo, _ in found.values())} failed", flush=True)

        for i in range(pair_count + 1):
            t0 = time.monotonic()
            since = run_benches("--save-baseline", "cal", env=env)
            if i:
                record("pair", i, since, time.monotonic() - t0)
        with tempfile.TemporaryDirectory(prefix="krafka-gate-plant-") as tmp:
            copy = planted_tree(Path(tmp))
            plant_env = dict(env, CARGO_TARGET_DIR=str(target / "gate-plant"))
            for i in range(1, planted_count + 1):
                t0 = time.monotonic()
                since = run_benches("--baseline", "cal", cwd=copy, env=plant_env)
                record("planted", i, since, time.monotonic() - t0)

    verdicts = classify(pairs, failures, planted)
    print(f"\nCalibration: {pair_count} pairs, {planted_count} planted runs, "
          f"{time.monotonic() - started:.0f} s, host {who['host']}")
    for name, verdict in verdicts.items():
        print(f"  {name}: {verdict}")
    report_ratio(home)
    diagnostic = sorted(n for n, v in verdicts.items() if not v.startswith("admitted"))
    if diagnostic != sorted(DIAGNOSTIC):
        print(f"\n✗ DIAGNOSTIC in xtask/bench_check.py disagrees with this calibration.\n"
              f"  This host classifies as diagnostic: {diagnostic}", file=sys.stderr)
        return 1
    print("✓ Calibration agrees with DIAGNOSTIC")
    return 0


# ── Self-test --------------------------------------------------------------


def _plant(criterion: Path, case: str, change: float | None, bench_age: float, change_age: float) -> None:
    """Write one case's criterion output; ages are seconds before now."""
    d = criterion / case
    (d / "new").mkdir(parents=True, exist_ok=True)
    bench = d / "new" / "benchmark.json"
    bench.write_text(json.dumps({"full_id": case}))
    now = time.time()
    os.utime(bench, (now - bench_age, now - bench_age))
    if change is not None:
        (d / "change").mkdir(parents=True, exist_ok=True)
        est = d / "change" / "estimates.json"
        ci = {"lower_bound": change - 0.02, "upper_bound": change + 0.02}
        est.write_text(json.dumps({"mean": {"point_estimate": change, "confidence_interval": ci}}))
        os.utime(est, (now - change_age, now - change_age))


def self_test() -> int:
    hour = 3600
    cases = [
        # (description, [(case, change, bench_age, change_age)], diagnostic, expected exit)
        ("nonfinite estimates fail", [("a/x", math.nan, 0, 0)], (), 1),
        ("unchanged run passes", [("a/x", 0.01, 0, 0)], (), 0),
        ("2x regression fails", [("a/x", 1.0, 0, 0)], (), 1),
        ("planted 15% slowdown fails", [("a/x", 0.15, 0, 0)], (), 1),
        ("a diagnostic case's regression is reported, not failed",
         [("a/x", 0.0, 0, 0), ("a/noisy", 1.0, 0, 0)], ("a/noisy",), 0),
        ("stale regression of a case not in the run is ignored",
         [("a/x", 0.0, 0, 0), ("gone/y", 1.0, hour, hour)], (), 0),
        ("measurement without a comparison fails", [("a/x", None, 0, 0)], (), 1),
        ("stale comparison beside a fresh measurement fails", [("a/x", 0.0, 0, hour)], (), 1),
        ("a run with no measurements fails", [("old/x", 0.0, hour, hour)], (), 1),
    ]
    failed = 0
    for desc, plants, diagnostic, expected in cases:
        with tempfile.TemporaryDirectory() as tmp:
            criterion = Path(tmp)
            for plant in plants:
                _plant(criterion, *plant)
            since = time.time() - 60
            devnull = open(os.devnull, "w")
            out, err = sys.stdout, sys.stderr
            sys.stdout = sys.stderr = devnull
            try:
                got = judge(criterion, since, diagnostic)
                expected_cases = {case for case, _, age, _ in plants if age == 0}
                if fresh_cases(criterion, since) != expected_cases:
                    got = -1
            finally:
                sys.stdout, sys.stderr = out, err
                devnull.close()
        ok = got == expected
        failed += not ok
        print(f"  {'✓' if ok else '✗'} {desc} (exit {got}, expected {expected})")

    # Baseline identity: each refusal names its reason; a real change passes.
    good = dict(revision="a" * 40, dirty=False, toolchain="rustc 1.95.0", features=FEATURES, host="h1")
    identities = [
        ("a clean candidate on the baseline's revision is refused", good, dict(good), "candidate itself"),
        ("a dirty baseline is refused", dict(good, dirty=True), dict(good, revision="b" * 40), "dirty"),
        ("another toolchain is refused", good, dict(good, revision="b" * 40, toolchain="rustc 1.96.0"), "toolchain"),
        ("another feature set is refused", good, dict(good, revision="b" * 40, features="test-broker"), "feature set"),
        ("another host is refused", good, dict(good, revision="b" * 40, host="h2"), "host"),
        ("an edited tree on the baseline's revision is compared", good, dict(good, dirty=True), None),
        ("a later revision is compared", good, dict(good, revision="b" * 40), None),
    ]
    for desc, baseline, candidate, reason in identities:
        got = refusal(baseline, candidate)
        ok = (got is None) if reason is None else (got is not None and reason in got)
        failed += not ok
        print(f"  {'✓' if ok else '✗'} {desc} ({got or 'compared'})")

    # Calibration: each bound demotes a case on its own.
    verdicts = classify(
        pairs={"ok": [0.01, -0.02, 0.0], "wide": [0.01, 0.08, 0.0], "drift": [0.04, -0.04, 0.05],
               "failed": [0.01, 0.0, 0.0], "deaf": [0.0, 0.0, 0.0]},
        pair_failures={"failed": 1},
        planted={"ok": [True] * 5, "wide": [True] * 5, "drift": [True] * 5,
                 "failed": [True] * 5, "deaf": [True, True, False, True, True]},
    )
    for name, want in (("ok", "admitted"), ("wide", "max"), ("drift", "median"),
                       ("failed", "pair"), ("deaf", "planted")):
        ok = want in verdicts[name] and (want == "admitted") == verdicts[name].startswith("admitted")
        failed += not ok
        print(f"  {'✓' if ok else '✗'} calibration {name}: {verdicts[name]}")

    if failed:
        print(f"✗ bench_check self-test: {failed} control(s) misjudged", file=sys.stderr)
        return 1
    print("✓ bench_check self-test: every control judged correctly")
    return 0


def main(argv: list[str]) -> int:
    if argv == ["--self-test"]:
        return self_test()
    if argv == ["baseline"]:
        if run_controls():
            return 1
        who = identity()
        if who["dirty"]:
            print("✗ Refusing a baseline from a dirty tree: commit or stash first.", file=sys.stderr)
            return 1
        since = run_benches("--save-baseline")
        saved = fresh_cases(criterion_dir(), since)
        if not saved:
            print("No cases saved", file=sys.stderr)
            return 1
        manifest = dict(who, cases=sorted(saved), saved=time.strftime("%Y-%m-%dT%H:%M:%S%z"))
        (criterion_dir() / MANIFEST).write_text(json.dumps(manifest, indent=1))
        report_ratio(criterion_dir())
        print(f"✓ Saved baseline `{BASELINE}` for {', '.join(BENCHES)} at "
              f"{str(who['revision'])[:12]} in {criterion_dir()}")
        return 0
    if argv == ["check"]:
        path = criterion_dir() / MANIFEST
        if not path.is_file():
            print(f"✗ No baseline manifest in {criterion_dir()}. "
                  "Run just bench-baseline on a known-good revision.", file=sys.stderr)
            return 1
        manifest = json.loads(path.read_text())
        if reason := refusal(manifest, identity()):
            print(f"✗ Refusing to compare: {reason}.", file=sys.stderr)
            return 1
        if run_controls():
            return 1
        since = run_benches("--baseline")
        diff = set(manifest["cases"]) ^ fresh_cases(criterion_dir(), since)
        if diff:
            print(f"✗ Refusing to compare: benchmark cases changed: {sorted(diff)}. "
                  "Record a new baseline on a known-good revision.", file=sys.stderr)
            return 1
        report_ratio(criterion_dir())
        return judge(criterion_dir(), since)
    if argv and argv[0] == "calibrate" and len(argv) <= 3:
        counts = [int(a) for a in argv[1:]]
        return calibrate(*(counts + [10, 5][len(counts):]))
    print(__doc__.split("Run:", 1)[1].rstrip(), file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
