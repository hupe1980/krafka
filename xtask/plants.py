#!/usr/bin/env python3
"""The simulation and the cancel-safety harness find every defect planted back.

Each patch in tests/plants/ reverts one fix or breaks one guard. For each,
this applies the patch to a scratch copy of the tree, runs the test that must
catch it, and checks that the test fails the way PLANTS says. A simulation
plant must also replay: its first failing seed, run alone, reports the same
violations. The check fails when a patch no longer applies (regenerate it
against the current code), when the planted tree passes (the harness lost the
ability to find that defect), or when a seed does not replay.

Simulation plants, each a confirmed defect class: P1 (a failed batch's
sequence range reused), P3 (`flush()` returning before an earlier send has an
outcome), T1 (a commit after a failed send), T2 (an unanswered commit reported
as a definite failure), F2 (under TV1, no epoch bump after an unanswered
`EndTxn`), and a send-engine busy loop the simulation found.

Pattern-subscription plants: a matcher not anchored to the whole name, a
pattern never re-evaluated after subscribe, a replaced broker-side pattern
never cleared, a broker-side
pattern member that never joins, and a subscription changed during a join
that never reaches the coordinator, and one coordination connection shared by
every member on a handle.

Producer-overhead plants: the per-record `send` span back at `INFO`; a
batch's memory, flush/close count and gauge released before its callers
are answered, never on a failure path, twice after a split, or without its
memory; and the drop warning for a producer with nothing buffered. Encoded-batch
plant: a batch restamped after an epoch bump sent with the bytes encoded
under its old stamp.

Group-protocol plants: `GroupProtocol::Auto` deciding from the bootstrap
broker instead of the coordinator, ignoring `group.version`, and a member
whose coordinator lost the consumer protocol retrying instead of failing.

Operator-metrics plants: a sample counted one bucket too high, a recent
maximum that never rotates, lag series without their cap or ranked in
insertion order, an OpenTelemetry name in the default rendering, a lost
member reported as stable, and a producer fatal error cleared from health.

Fake-broker plant: a client API the fake broker no longer advertises.

The `lib` suite runs the crate's unit tests.

Consume-path plants: a fast-path `recv` that moves the position past the
whole buffer, hands out a record without its version check, runs with group
work due, or leaves the poll unrecorded; a header key copied into its own
allocation, headers with one key merged, and a null header value turned
empty.

Cancel-safety plants: the send path's drop guard not reporting a cancelled
send, an `enqueue` that appends before its last await, a consumer `poll` that
moves the position before returning, a share `poll` that takes records before
its last await, the pending `AddPartitionsToTxn` rollback removed, and a
dropped `commit`/`abort` leaving the transaction wedged.

The tree itself is never modified.

Run: python3 xtask/plants.py [plant ...]
     KRAFKA_SIM_SEEDS=0..400 python3 xtask/plants.py
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PATCHES = ROOT / "tests" / "plants"

DEFAULT_SEEDS = "0..200"


@dataclass(frozen=True)
class Plant:
    suite: str  # the test target
    test: str  # the test that must fail
    expect: str  # text its failure must contain
    seeds: str | None = None  # simulation seed range, when not the default
    features: str = "test-broker"  # cargo features the suite needs


PLANTS = {
    "abort-offset": Plant("simulation", "atomic_transform", "[atomic transform]", "0..4"),
    "p1": Plant("simulation", "idempotent_producer", "[lost acknowledged write]"),
    "p3": Plant("simulation", "concurrent_producer", "[flush/close completeness]"),
    "t1": Plant("simulation", "transactions_tv2", "[partial commit]"),
    "t2": Plant("simulation", "transactions_tv1", "[partial commit]"),
    "f2": Plant("simulation", "transactions_tv1", "[partial commit]"),
    # A busy loop stops the simulated clock and is caught by the wall-clock
    # limit; each failing seed costs the whole limit, so one seed.
    "spin": Plant("simulation", "concurrent_producer", "[flush/close completeness]", "8..9"),
    "send-obligation": Plant("cancel_safety", "producer_enqueue", "on_acknowledgement"),
    "enqueue-append": Plant("cancel_safety", "producer_enqueue", "enqueued: false"),
    "consumer-position": Plant("cancel_safety", "consumer_poll", "passed records not returned"),
    "share-poll": Plant("cancel_safety", "share_poll", "ShareConsumer::poll: the caller's next steps hang"),
    "pending-add": Plant("cancel_safety", "transactional_send", "hang"),
    "txn-ending": Plant("cancel_safety", "transactional_commit", "cannot commit in state Committing"),
    "pattern-anchor": Plant("simulation", "pattern_group_classic", "[only matching topics]"),
    "pattern-rematch": Plant("simulation", "pattern_group_classic", "[at-least-once]"),
    "regex-clear": Plant("topic_patterns", "switching_from_a_broker_pattern_to_names_clears_it", "only pat-a assigned after the switch"),
    "has-subscription": Plant("topic_patterns", "a_broker_pattern_is_sent_and_follows_new_topics", "pat-a assigned by the coordinator"),
    "shared-coordination": Plant("coordinator_connection", "a_parked_join_does_not_stall_another_member_on_the_same_handle", "behind group A's parked join"),
    "coordinator-move-rejoin": Plant("consumer_core", "a_classic_member_follows_a_moved_coordinator_without_rejoining", "no rejoin after the coordinator moved"),
    "stale-join": Plant("topic_patterns", "a_classic_subscription_changed_during_a_join_is_not_lost", "b to be assigned after the in-flight join"),
    "send-span-level": Plant("producer_overhead", "span_send_is_not_built_at_info", "no send span at info"),
    "settle-early": Plant("producer_overhead", "settle_flush_waits_for_every_caller", "flush returned before every caller was answered"),
    "settle-skipped": Plant("producer_overhead", "settle_on_every_failure_path", "flush did not return"),
    "settle-twice": Plant("producer_overhead", "settle_after_split", "split: released twice"),
    "settle-memory": Plant("producer_overhead", "settle_parked_sender_is_woken", "max_block elapsed"),
    "drop-warning": Plant("producer_overhead", "drop_warns_only_with_records_at_risk", "a producer that never sent"),
    "restamp-bytes": Plant("producer_pipeline", "a_restamped_batch_is_encoded_again", "reused bytes encoded under the old stamp"),
    "auto-bootstrap": Plant("consumer_core", "auto_chooses_the_consumer_protocol_where_the_coordinator_serves_it", "right: Consumer"),
    "auto-group-version": Plant("consumer_core", "auto_chooses_classic_without_a_finalized_group_version", "right: Classic"),
    "bucket-index": Plant("lib", "metrics::tests::samples_land_in_their_buckets", "samples in the wrong bucket"),
    "frozen-window": Plant("lib", "metrics::tests::the_recent_max_decays_within_two_windows", "the spike did not decay"),
    "lag-uncapped": Plant("lib", "metrics::tests::the_stalled_partition_is_named_under_the_cap", "more series than the cap"),
    "lag-insertion-order": Plant("lib", "metrics::tests::the_stalled_partition_is_named_under_the_cap", "the stalled partition is not named"),
    "otel-default": Plant("lib", "metrics::tests::the_default_rendering_has_no_opentelemetry_name", "an OpenTelemetry name in the default rendering"),
    "fake-coverage": Plant("lib", "testing::admin::tests::every_client_api_is_answered", "the fake broker answers none of the client's versions of [\"DescribeAcls\"]"),
    "stable-after-loss": Plant("consumer_core", "a_stalled_classic_member_leaves_and_rejoins", "health after the stall"),
    "fatal-cleared": Plant("operator_metrics", "a_producer_fatal_error_is_not_live", "the fatal error stays set"),
    "recv-batch-position": Plant("consumer_core", "recv_moves_the_position_one_record_at_a_time", "the position is past the returned record only"),
    "recv-version-check": Plant("consumer_core", "a_seek_during_a_typed_recv_discards_the_record_in_flight", "the record of the old position was handed out"),
    "recv-fast-liveness": Plant("consumer_core", "recv_after_a_stall_reports_the_loss_before_a_buffered_record", "the loss is reported before a record is returned"),
    "recv-no-note-poll": Plant("consumer_core", "a_member_served_from_the_buffer_does_not_expire", "the member stayed"),
    "recv-no-poll-age": Plant("consumer_core", "a_member_served_from_the_buffer_does_not_expire", "a recv from the buffer counts as a poll"),
    "header-key-string": Plant("record_decode_allocations", "header_keys_cost_no_allocation_and_point_into_the_fetch", "allocations per record for 16 headers", features="internal"),
    "header-merge": Plant("consumer_core", "headers_round_trip_with_order_duplicates_and_nulls", "left: ["),
    "header-null-empty": Plant("consumer_core", "headers_round_trip_with_order_duplicates_and_nulls", "left: ["),
    "auto-fallback": Plant("kip848_coordinator_move", "an_auto_member_fails_rather_than_switch_protocol_when_its_coordinator_loses_kip848", "never failed after its coordinator lost KIP-848"),
}

# Applied by `xtask/bench_check.py calibrate`, not by this script: 15 % more
# work per benchmark iteration, which the regression gate must catch.
CALIBRATION_ONLY = {"gate-slowdown"}


def cargo_test(copy: Path, env: dict[str, str], plant: Plant) -> subprocess.CompletedProcess[str]:
    target = ["--lib"] if plant.suite == "lib" else ["--test", plant.suite]
    return subprocess.run(
        ["cargo", "test", "--quiet", "--features", plant.features, *target,
         "--", "--exact", plant.test, "--nocapture"],
        cwd=copy,
        env=env,
        capture_output=True,
        text=True,
    )


def violations(output: str, seed: str) -> list[str]:
    """The violation lines a simulation reported for `seed`."""
    lines = output.splitlines()
    try:
        start = lines.index(f"seed {seed}:")
    except ValueError:
        return []
    found = []
    for line in lines[start + 1 :]:
        if not line.startswith("  ["):
            break
        found.append(line.strip())
    return found


def run_plant(name: str, target_dir: Path, seeds: str) -> str | None:
    """Return None when the plant is caught, else why not."""
    plant = PLANTS[name]
    patch = PATCHES / f"{name}.patch"
    with tempfile.TemporaryDirectory(prefix=f"krafka-plant-{name}-") as tmp:
        copy = Path(tmp) / "tree"
        shutil.copytree(
            ROOT,
            copy,
            ignore=shutil.ignore_patterns("target", ".git", ".claude", "fuzz"),
        )
        applied = subprocess.run(
            ["patch", "-p1", "--forward", "--silent", "-i", str(patch)],
            cwd=copy,
            capture_output=True,
            text=True,
        )
        if applied.returncode != 0:
            return f"{patch.name} no longer applies; regenerate it:\n{applied.stdout}{applied.stderr}"
        env = dict(os.environ)
        env["CARGO_TARGET_DIR"] = str(target_dir)
        # A plant is a defect, not polished code: its warnings must not stop
        # the build.
        env["RUSTFLAGS"] = "--cfg tokio_unstable"
        env.pop("KRAFKA_SIM_SEED", None)
        env["KRAFKA_SIM_SEEDS"] = plant.seeds or seeds
        result = cargo_test(copy, env, plant)
        output = result.stdout + result.stderr
        if result.returncode == 0:
            return f"{plant.suite}::{plant.test} passed with {name} planted"
        if plant.expect not in output:
            tail = "\n".join(output.splitlines()[-30:])
            return f"{plant.test} failed, but not with `{plant.expect}`:\n{tail}"
        if plant.suite != "simulation":
            print(f"✓ {name}: {plant.suite}::{plant.test} fails with `{plant.expect}`")
            return None
        failing = re.findall(r"^seed (\d+):", output, re.MULTILINE)
        first = failing[0]
        env.pop("KRAFKA_SIM_SEEDS")
        env["KRAFKA_SIM_SEED"] = first
        for _ in range(10 if name == "abort-offset" else 1):
            replay = cargo_test(copy, env, plant)
            if violations(replay.stdout + replay.stderr, first) != violations(output, first):
                return f"seed {first} does not replay to the same violations"
        print(
            f"✓ {name}: {plant.test} reports {plant.expect} for seeds {', '.join(failing)}; "
            f"seed {first} replays"
        )
        return None


def main() -> int:
    names = sys.argv[1:] or list(PLANTS)
    unknown = [n for n in names if n not in PLANTS]
    if unknown:
        print(f"unknown plant(s): {unknown}; known: {list(PLANTS)}", file=sys.stderr)
        return 2
    patches = {p.stem for p in PATCHES.glob("*.patch")}
    if strays := sorted(patches - set(PLANTS) - CALIBRATION_ONLY):
        print(f"patches without an entry in PLANTS: {strays}", file=sys.stderr)
        return 2
    seeds = os.environ.get("KRAFKA_SIM_SEEDS", DEFAULT_SEEDS)
    target_dir = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")) / "plants"
    failures = []
    for name in names:
        print(f"▶ {name}: {PLANTS[name].suite}::{PLANTS[name].test}")
        if problem := run_plant(name, target_dir, seeds):
            failures.append(f"✗ {name}: {problem}")
    if failures:
        print("\n".join(failures), file=sys.stderr)
        return 1
    print(f"✓ every planted defect is caught ({len(names)})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
