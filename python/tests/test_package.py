"""The package: version, typing marker and examples."""

from __future__ import annotations

import runpy
from importlib import metadata
from pathlib import Path

import pytest

import krafka

EXAMPLES = sorted((Path(__file__).parent.parent / "examples").glob("*.py"))


def test_version_matches_the_distribution() -> None:
    assert krafka.__version__ == metadata.version("krafka")


def test_package_is_typed() -> None:
    assert (Path(krafka.__file__).parent / "py.typed").is_file()


@pytest.mark.parametrize("example", EXAMPLES, ids=[p.stem for p in EXAMPLES])
def test_example_runs(example: Path) -> None:
    runpy.run_path(str(example), run_name="__main__")
