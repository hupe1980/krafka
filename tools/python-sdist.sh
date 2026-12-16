#!/usr/bin/env bash
# Install the exact source archive to be uploaded, with only runtime dependencies, and run the
# examples against the installed package.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
if [[ $# == 0 ]]; then
    uv build "$root/python" --sdist --out-dir "$tmp"
    set -- "$tmp"/*.tar.gz
fi
[[ $# == 1 && -f "$1" ]] || { echo "expected one source archive" >&2; exit 1; }
uv venv --python 3.11 "$tmp/venv"
uv pip install --python "$tmp/venv/bin/python" "$1"
cd "$tmp"
venv/bin/python -I - "$root" <<'PY'
import importlib.metadata as md
import re
import sys
from pathlib import Path

import krafka

root = Path(sys.argv[1])
assert Path(krafka.__file__).resolve().is_relative_to(Path(sys.prefix).resolve())
version = re.search(r'^version = "(.+)"', (root / "Cargo.toml").read_text(), re.M)
assert version and krafka.__version__ == md.version("krafka") == version.group(1)
readme = (root / "python/README.md").read_text(encoding="utf-8")
assert readme.strip() in md.metadata("krafka").get_payload()
PY
for example in "$root"/python/examples/*.py; do
    echo "▶ $(basename "$example")"
    venv/bin/python -I "$example"
done
