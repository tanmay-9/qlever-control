from pathlib import Path

import pytest

# `tomllib` exists from Python 3.11 on, so this test is skipped on 3.10.
tomllib = pytest.importorskip("tomllib")

PYPROJECT = Path(__file__).parents[2] / "pyproject.toml"


def test_bin_extra_pins_the_same_version():
    # The `bin` extra must install the binaries of the same release, so a
    # version bump that forgets the pin fails here.
    with open(PYPROJECT, "rb") as file:
        project = tomllib.load(file)["project"]
    version = project["version"]
    assert project["optional-dependencies"]["bin"] == [
        f"qlever-bin=={version}"
    ]
