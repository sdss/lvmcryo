#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# @Author: José Sánchez-Gallego (gallegoj@uw.edu)
# @Date: 2026-12-26
# @Filename: test_cli.py
# @License: BSD 3-clause (http://www.opensource.org/licenses/BSD-3-Clause)

from __future__ import annotations

import pathlib

from typing import Any

import pytest
from typer.testing import CliRunner

from lvmcryo import __version__
from lvmcryo.__main__ import cli
from lvmcryo.config import Actions, ParameterOrigin


runner = CliRunner()


@pytest.fixture
def ln2_params(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Replaces the runner. Returns the parameters with which it was called."""

    params: dict[str, Any] = {}

    async def ln2_runner(**kwargs: Any) -> None:
        params.update(kwargs)

    monkeypatch.setattr("lvmcryo.runner.ln2_runner", ln2_runner)

    return params


def test_version():
    result = runner.invoke(cli, ["--version"])

    assert result.exit_code == 0
    assert result.stdout.strip() == f"lvmcryo {__version__}"


def test_list_profiles():
    result = runner.invoke(cli, ["list-profiles"])

    assert result.exit_code == 0
    assert "manual-fill" in result.stdout


def test_ln2_parameter_origin(
    ln2_params: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
):
    """The runner ignores the options that do not have the correct origin."""

    monkeypatch.setenv("LVMCRYO_NOTIFY", "1")

    result = runner.invoke(cli, ["ln2", "purge", "--dry-run"])
    assert result.exit_code == 0

    assert ln2_params["action"] == Actions.purge
    assert ln2_params["dry_run"] is True
    assert ln2_params["notify"] is True

    origin = ln2_params["__parameter_origin"]
    assert origin["action"] == ParameterOrigin.COMMAND_LINE
    assert origin["dry_run"] == ParameterOrigin.COMMAND_LINE
    assert origin["notify"] == ParameterOrigin.ENVVAR
    assert origin["cameras"] == ParameterOrigin.DEFAULT
    assert None not in origin.values()


def test_ln2_options_are_used(
    monkeypatch: pytest.MonkeyPatch,
    lockfile: pathlib.Path,
):
    """Checks the configuration with which the fill runs."""

    configs = []

    async def fill_runner(handler: Any, config: Any, *_: Any, **__: Any) -> None:
        configs.append(config)

    monkeypatch.setattr("lvmcryo.runner.fill_runner", fill_runner)

    args = ["ln2", "fill", "r1", "--dry-run", "--interactive", "no"]
    result = runner.invoke(cli, args)
    assert result.exit_code == 0, result.output

    assert configs[0].action == Actions.fill
    assert configs[0].cameras == ["r1"]
    assert configs[0].dry_run is True


@pytest.mark.parametrize("fails", [True, False])
def test_ion_exit_code(monkeypatch: pytest.MonkeyPatch, fails: bool):
    cameras: list[str] = []

    async def toggle_ion_pump(camera: str, on: bool) -> None:
        cameras.append(camera)
        if fails and camera == "r1":
            raise RuntimeError("Cannot connect to the ion pump.")

    monkeypatch.setattr("lvmopstools.devices.ion.toggle_ion_pump", toggle_ion_pump)

    result = runner.invoke(cli, ["ion", "--off", "r1", "b1"])
    assert result.exit_code == int(fails)
    assert cameras == ["r1", "b1"]


def test_clear_lock(lockfile: pathlib.Path):
    lockfile.touch()

    assert runner.invoke(cli, ["clear-lock", "--no-wait"]).exit_code == 0
    assert not lockfile.exists()
