#!/usr/bin/env bash
# The Python package: build it in place, lint, type-check, test, run the examples. Needs uv.
set -euo pipefail
cd "$(dirname "$0")/.."
for f in LICENSE-MIT LICENSE-APACHE; do
    cmp -s "$f" "python/licenses/$f" || { echo "python/licenses/$f differs from $f: copy it"; exit 1; }
done
cargo clippy --locked -p krafka-python --all-targets -- -D warnings
# KRAFKA_VENV: CI keeps it out of target/, which the Rust cache restores in part.
venv="${KRAFKA_VENV:-$PWD/target/python}"
uv venv -q --allow-existing --python 3.11 "$venv"
cd python
VIRTUAL_ENV="$venv" uv pip install -q --group pyproject.toml:dev
VIRTUAL_ENV="$venv" "$venv/bin/maturin" develop -q --uv --locked
"$venv/bin/ruff" format --check .
"$venv/bin/ruff" check .
"$venv/bin/mypy" krafka tests examples bench.py
"$venv/bin/python" -m mypy.stubtest krafka._native
"$venv/bin/pytest" -q
