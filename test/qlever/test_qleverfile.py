import pytest

from qlever.qleverfile import Qleverfile


def default_system(main_command_name: str) -> str:
    all_args = Qleverfile.all_arguments(main_command_name)
    _, kwargs = all_args["runtime"]["system"]
    return kwargs["default"]


@pytest.mark.parametrize(
    "main_command_name, installed, expected",
    [
        ("qlever", True, "native"),
        ("qlever", False, "docker"),
        # The other engines of `qeval` do not use `qlever-bin`.
        ("qeval virtuoso", True, "docker"),
    ],
)
def test_default_system(monkeypatch, main_command_name, installed, expected):
    monkeypatch.setattr(
        "qlever.qleverfile.qlever_bin_installed", lambda: installed
    )
    assert default_system(main_command_name) == expected
