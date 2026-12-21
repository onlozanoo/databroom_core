"""``databroom gui`` opens Databroom GUI, a separate package, or says how to install it (1.0: the Streamlit
interface it used to open was retired)."""

import subprocess
import sys

import pytest
from typer.testing import CliRunner

from databroom.cli import commands
from databroom.cli.main import app

runner = CliRunner()


@pytest.fixture
def launches(monkeypatch):
    """The commands the CLI starts, instead of starting them."""
    calls = []
    monkeypatch.setattr(commands, "_gui_installed", lambda: True)

    def fake_run(args, **kwargs):
        calls.append(args)
        return subprocess.CompletedProcess(args, 0)

    monkeypatch.setattr(subprocess, "run", fake_run)
    return calls


def test_starts_databroom_gui_with_its_options(launches):
    result = runner.invoke(app, ["gui", "--port", "8599", "--no-browser"])
    assert result.exit_code == 0, result.output
    assert launches == [[sys.executable, "-m", "databroom_gui", "--port", "8599", "--no-browser"]]


def test_the_defaults_are_those_of_the_gui(launches):
    assert runner.invoke(app, ["gui"]).exit_code == 0
    assert launches == [[sys.executable, "-m", "databroom_gui"]]


def test_the_exit_code_of_the_gui_is_kept(monkeypatch):
    monkeypatch.setattr(commands, "_gui_installed", lambda: True)
    monkeypatch.setattr(subprocess, "run", lambda args, **kwargs: subprocess.CompletedProcess(args, 3))
    assert runner.invoke(app, ["gui"]).exit_code == 3


def test_without_the_gui_it_says_how_to_install_it(monkeypatch):
    monkeypatch.setattr(commands, "_gui_installed", lambda: False)
    started = []
    monkeypatch.setattr(subprocess, "run", lambda *args, **kwargs: started.append(args))
    result = runner.invoke(app, ["gui"])
    assert result.exit_code == 1
    assert 'pip install "databroom[gui]"' in result.output and "databroom-gui" in result.output
    assert started == []


@pytest.mark.parametrize("option", [["--max-upload-mb", "100"], ["--verbose"]])
def test_the_streamlit_options_are_gone(launches, option):
    assert runner.invoke(app, ["gui", *option]).exit_code == 2
    assert launches == []


def test_a_package_that_cannot_be_found_is_not_installed(monkeypatch):
    monkeypatch.setitem(sys.modules, "databroom_gui", None)  # find_spec raises ValueError for it
    assert commands._gui_installed() is False
