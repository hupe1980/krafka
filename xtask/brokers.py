"""Generate the operation matrix offline. Only --record starts Docker."""
from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
from datetime import date, datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / "site/content/docs/protocol.md"
RESULTS = ROOT / "xtask/broker-results.json"
CASES = ROOT / "tests/broker-cases.json"
COMMON = ROOT / "tests/support/broker_contract.rs"
BEGIN = "<!-- broker-evidence:begin -->"
END = "<!-- broker-evidence:end -->"
PLAIN = ("plaintext",)
SASL = ("sasl-ssl", "sasl-plaintext")


def targets():
    """Read the actual job pins. No second list of current versions."""
    ci = (ROOT / ".github/workflows/ci.yml").read_text()
    recipes = (ROOT / "justfile").read_text()
    pairs = re.findall(r'- kafka-version: "([\d.]+)"\s+kafka-image: "([\w/-]+)"', ci)
    versions = re.search(r'^sasl_versions := "([\d. ]+)"', recipes, re.M)
    redpanda = re.search(r"^FROM ([\w/.-]+:v[\d.]+)$",
                         (ROOT / "tests/redpanda/Dockerfile").read_text(), re.M)
    if not pairs or len(pairs) != ci.count("- kafka-version:") or not versions or not redpanda:
        raise ValueError("could not resolve Docker pins")
    for job in ("integration", "integration-sasl", "integration-redpanda"):
        if not re.search(rf"^ +- run: just {job}$", ci, re.M):
            raise ValueError(f"missing broker CI command for {job}")
    for version, image in pairs:
        yield f"{image}:{version}", "integration_tests", PLAIN
    for version in versions[1].split():
        yield f"apache/kafka:{version}", "sasl_integration_tests", SASL
    yield redpanda[1], "redpanda_integration_tests", PLAIN


def revision(binary):
    # Bind evidence to the assertions and the listener's harness.
    return hashlib.sha256(COMMON.read_bytes() + (ROOT / f"tests/{binary}.rs").read_bytes()).hexdigest()


def verify(outcome, expected):
    if expected not in ("supported", "unsupported") or outcome != expected:
        raise ValueError(f"expected share {expected}, observed {outcome}")


def parse(text, pin, modes, expected):
    rows = re.findall(r"KRAFKA_CASES (\S+) (\S+) (\S+)", text)
    if [(image, mode) for image, mode, _ in rows] != [(pin, m) for m in modes]:
        raise ValueError(f"incomplete or unexpected results for {pin} {modes}")
    if not re.search(r"^test result: ok\. 1 passed; 0 failed; 0 ignored;", text, re.M):
        raise ValueError("expected exactly one successful test")
    for _, _, outcome in rows:
        verify(outcome, expected)
    return rows


def record(pins, expectations):
    results = {}
    for pin, binary, modes in pins:
        print(f"Testing {pin} {modes}", flush=True)
        image, version = pin.rsplit(":", 1)
        env = dict(os.environ, KAFKA_IMAGE=image, KAFKA_VERSION=version,
                   REDPANDA_IMAGE_REF=pin, RUST_TEST_NOCAPTURE="1")
        run = subprocess.run(["just", "_docker-suite", binary, "broker_contract"],
                             cwd=ROOT, env=env, stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT, text=True)
        if run.returncode:
            print(run.stdout, file=sys.stderr)
            raise ValueError(f"{pin} did not complete")
        rows = parse(run.stdout, pin, modes, expectations[pin]["share"])
        for _, mode, share in rows:
            results[f"{pin} {mode}"] = dict(date=datetime.now(timezone.utc).date().isoformat(),
                                           revision=revision(binary), share=share)
    return results


def row(pin, binary, mode, expected, results):
    result = results.get(f"{pin} {mode}")
    if (not result or not result.get("share") or not result.get("date")
            or result.get("revision") != revision(binary)):
        return ["untested"] * 6 + ["—"]
    verify(result["share"], expected)
    day = date.fromisoformat(result["date"])
    return ["pass"] * 5 + [result["share"], day.isoformat()]


def table(pins, expectations, results):
    lines = ["| Image | Listener | Group join | Idempotent send | Read committed | Offset commit | Client ID | Share | UTC date |",
             "|---|---|---|---|---|---|---|---|---|"]
    for pin, binary, modes in pins:
        for mode in modes:
            cells = row(pin, binary, mode, expectations.get(pin, {}).get("share"), results)
            lines.append("| " + " | ".join([f"`{pin}`", mode.upper().replace("-", "_"), *cells]) + " |")
    return "\n".join(lines)


def self_test():
    pin, binary, modes = next(targets())
    ok = "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured;"
    for observed, expected in [("supported", "unsupported"), ("unsupported", "supported")]:
        marker = f"KRAFKA_CASES {pin} plaintext {observed}\n"
        for text, wanted in [(marker + ok, expected), (ok, observed),
                             (marker, observed), (marker * 2 + ok, observed)]:
            try:
                parse(text, pin, modes, wanted)
            except ValueError:
                continue
            raise ValueError("accepted wrong or incomplete case")
    key = f"{pin} plaintext"
    old = {key: dict(date="2026-01-01", revision=revision(binary), share="supported")}
    for image, mode in [(pin + "1", "plaintext"), (pin, "sasl-ssl"), ("cloud", "plaintext")]:
        if row(image, binary, mode, "supported", old)[0] != "untested":
            raise ValueError("reused evidence for a different deployment")
    if row(pin, binary, "plaintext", "supported", old)[0] != "pass":
        raise ValueError("lost valid evidence")
    for change in (dict(revision="old"), dict(share=None), dict(date=None)):
        stale = {key: {**old[key], **change}}
        if row(pin, binary, "plaintext", "supported", stale)[0] != "untested":
            raise ValueError("accepted stale or incomplete evidence")


def main(args):
    if args not in ([], ["--write"], ["--record"]):
        raise ValueError("usage: brokers.py [--write | --record]")
    self_test()
    pins = list(targets())
    manifest = json.loads(CASES.read_text())
    if manifest["schema"] != 1:
        raise ValueError("unrecognized broker contract schema")
    expected = manifest["expectations"]
    results = record(pins, expected) if args == ["--record"] else json.loads(RESULTS.read_text())
    doc = DOC.read_text()
    if doc.count(BEGIN) != 1 or doc.count(END) != 1:
        raise ValueError("missing or duplicate broker evidence markers")
    before, rest = doc.split(BEGIN)
    _, after = rest.split(END)
    updated = before + BEGIN + "\n" + table(pins, expected, results) + "\n" + END + after
    if args == ["--record"]:
        RESULTS.write_text(json.dumps(results, indent=2, sort_keys=True) + "\n")
    if args:
        DOC.write_text(updated)
    elif doc != updated:
        raise ValueError("stale broker matrix, run just gen-claims")
    print("✓ Broker evidence and negative controls checked")


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except (ValueError, KeyError, OSError) as exc:
        sys.exit(f"Broker evidence: {exc}")
