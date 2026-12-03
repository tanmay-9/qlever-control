from __future__ import annotations

import argparse
from configparser import RawConfigParser
from pathlib import Path

import pytest

from qlever import util
from qlever.commands.setup_config import SetupConfigCommand


def written_system(system: str | None) -> str:
    """
    Run `setup-config olympics` with the given `--system` and return the
    `SYSTEM` of the written Qleverfile.
    """
    args = argparse.Namespace(
        config_name="olympics",
        port=None,
        timeout=None,
        system=system,
        show=False,
        main_command_name="qlever",
    )
    assert SetupConfigCommand().execute(args)
    config = RawConfigParser()
    config.read_string(Path("Qleverfile").read_text())
    return config.get("runtime", "SYSTEM")


@pytest.mark.parametrize(
    "system, installed, expected",
    [
        (None, True, "native"),
        (None, False, "docker"),
        # An explicit `--system` always wins.
        ("docker", True, "docker"),
    ],
)
def test_setup_config_system(
    tmp_path, monkeypatch, system, installed, expected
):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("QLEVER_IS_RUNNING_IN_CONTAINER", raising=False)
    monkeypatch.setattr(util, "qlever_bin_installed", lambda: installed)
    assert written_system(system) == expected
