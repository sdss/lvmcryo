#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# @Author: José Sánchez-Gallego (gallegoj@uw.edu)
# @Date: 2026-12-26
# @Filename: test_tools.py
# @License: BSD 3-clause (http://www.opensource.org/licenses/BSD-3-Clause)

from __future__ import annotations

import asyncio
import pathlib

import pytest

from lvmcryo.config import Config, InteractiveMode
from lvmcryo.handlers.thermistor import ThermistorMonitor
from lvmcryo.handlers.valve import ValveHandler
from lvmcryo.tools import render_template
from tests.conftest import ValveCommands


def test_render_template_from_file(tmp_path: pathlib.Path):
    template = tmp_path / "template.html"
    template.write_text("Camera {{ camera }}")

    assert render_template(file=template, render_data={"camera": "r1"}) == "Camera r1"


def test_config_paths_are_directories(tmp_path: pathlib.Path):
    config = Config(
        interactive=InteractiveMode.no,
        log_path=tmp_path,
        data_path=tmp_path,
    )

    assert config.log_path is not None
    assert config.log_path.parent == tmp_path
    assert config.log_path.suffix == ".log"

    assert config.data_path is not None
    assert config.data_path.parent == tmp_path
    assert config.data_path.suffix == ".parquet"


async def test_valve_handler_uses_outlet(valve_commands: ValveCommands):
    handler = ValveHandler("r1", actor="lvmnps.valve2", outlet="outlet1")
    await handler.finish()

    assert valve_commands == [("lvmnps.valve2", "outlet1", False)]


async def test_thermistor_monitor_error(monkeypatch: pytest.MonkeyPatch):
    """An immediate error must not block the event loop."""

    n_calls = 0

    async def read_thermistors():
        nonlocal n_calls
        n_calls += 1
        if n_calls > 100:
            # Yield to the event loop so that the test fails instead of hanging.
            await asyncio.sleep(10)
        raise RuntimeError("Cannot read thermistors.")

    monkeypatch.setattr(
        "lvmcryo.handlers.thermistor.read_thermistors", read_thermistors
    )

    monitor = ThermistorMonitor(interval=0.05)
    monitor.start()
    await asyncio.sleep(0.12)
    monitor.stop()

    assert 1 < n_calls < 5
