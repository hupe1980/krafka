#!/usr/bin/env python3
"""Record the ApiVersions a real broker advertises, for `FakeBroker::emulate`.

Starts each `apache/kafka:<version>` image in Docker, sends one ApiVersions v0
request, and rewrites that version's table in `src/testing/presets.rs` with the
answer, the image digest and today's date:

    python3 xtask/record_api_versions.py 3.9.0 4.0.0

A table is replaced only between its `// recorded <version> begin` and
`// recorded <version> end` markers, so a new release needs those markers and a
`KafkaVersion` variant first.
"""

from __future__ import annotations

import re
import socket
import struct
import subprocess
import sys
import time
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PRESETS = ROOT / "src/testing/presets.rs"


def api_versions(port: int, timeout: float = 120.0) -> list[tuple[int, int, int]]:
    """Ask the broker on `port` for ApiVersions v0, retrying while it starts."""
    deadline = time.time() + timeout
    client = b"krafka-recorder"
    request = struct.pack(">hhih", 18, 0, 1, len(client)) + client
    while True:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=5) as conn:
                conn.sendall(struct.pack(">i", len(request)) + request)
                (length,) = struct.unpack(">i", conn.recv(4, socket.MSG_WAITALL))
                data = conn.recv(length, socket.MSG_WAITALL)
            if len(data) != length:
                raise OSError("short response")
            break
        except OSError:
            if time.time() > deadline:
                raise
            time.sleep(1)
    _, error, count = struct.unpack(">ihi", data[:10])
    if error != 0:
        raise SystemExit(f"ApiVersions answered error {error}")
    rows = [struct.unpack(">hhh", data[10 + 6 * i : 16 + 6 * i]) for i in range(count)]
    return sorted(rows)


def record(version: str) -> tuple[str, list[tuple[int, int, int]]]:
    image = f"apache/kafka:{version}"
    subprocess.run(["docker", "pull", "-q", image], check=True, stdout=subprocess.DEVNULL)
    digest = subprocess.run(
        ["docker", "inspect", "--format", "{{index .RepoDigests 0}}", image],
        check=True, capture_output=True, text=True,
    ).stdout.strip()
    name = f"krafka-api-versions-{version}"
    subprocess.run(["docker", "rm", "-f", name], capture_output=True)
    subprocess.run(["docker", "run", "-d", "--name", name, "-p", "0:9092", image],
                   check=True, stdout=subprocess.DEVNULL)
    try:
        port = subprocess.run(["docker", "port", name, "9092"], check=True,
                              capture_output=True, text=True).stdout.split("\n")[0]
        return digest, api_versions(int(port.rsplit(":", 1)[1]))
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True)


def main(versions: list[str]) -> int:
    if not versions:
        print(__doc__)
        return 2
    text = PRESETS.read_text()
    for version in versions:
        digest, rows = record(version)
        body = "\n".join(f"    ({k}, {lo}, {hi})," for k, lo, hi in rows)
        block = (
            f"// recorded {version} begin\n"
            f"// {digest}, ApiVersions v0, {date.today().isoformat()}\n"
            f"{body}\n"
            f"// recorded {version} end"
        )
        pattern = re.compile(
            rf"// recorded {re.escape(version)} begin\n.*?// recorded {re.escape(version)} end",
            re.S,
        )
        if not pattern.search(text):
            print(f"no `// recorded {version} begin` marker in {PRESETS.relative_to(ROOT)}")
            return 1
        text = pattern.sub(lambda _: block, text)
        print(f"{version}: {len(rows)} APIs from {digest}")
    PRESETS.write_text(text)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
