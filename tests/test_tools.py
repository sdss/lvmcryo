#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# @Author: José Sánchez-Gallego (gallegoj@uw.edu)
# @Date: 2026-12-26
# @Filename: test_tools.py
# @License: BSD 3-clause (http://www.opensource.org/licenses/BSD-3-Clause)

from __future__ import annotations

import asyncio
import io
import pathlib

import pytest
from rich.console import Console

from lvmcryo.config import Config, InteractiveMode
from lvmcryo.handlers.ln2 import LN2Handler
from lvmcryo.handlers.thermistor import ThermistorMonitor
from lvmcryo.handlers.valve import ValveHandler
from lvmcryo.tools import TimerProgressBar, render_template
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


@pytest.fixture
def terminal():
    return Console(file=io.StringIO(), force_terminal=True, width=100)


@pytest.mark.parametrize("clear", [True, False])
async def test_progress_bar_close(terminal: Console, clear: bool):
    progress_bar = TimerProgressBar(terminal)
    progress_bar.close()  # Not started. Must not fail.

    task_id = await progress_bar.add_timer(10, label="r1")
    await asyncio.sleep(0)
    await progress_bar.stop_timer(task_id)

    assert isinstance(terminal.file, io.StringIO)
    terminal.file.truncate(0)

    progress_bar.close(clear=clear)
    progress_bar.close(clear=clear)

    # If the bars are removed, the last thing written erases their line.
    output = terminal.file.getvalue()
    assert "Fill complete" in output
    assert output.endswith("\x1b[2K") is clear

    # The console can be used again for another progress bar.
    assert terminal._live_stack == []


async def test_progress_bar_single_refresh(
    terminal: Console,
    monkeypatch: pytest.MonkeyPatch,
):
    """The number of refreshes must not depend on the number of timers."""

    progress_bar = TimerProgressBar(terminal)

    n_refreshes = 0
    refresh = progress_bar.progress.live.refresh

    def count_refreshes():
        nonlocal n_refreshes
        n_refreshes += 1
        refresh()

    monkeypatch.setattr(progress_bar.progress.live, "refresh", count_refreshes)

    task_ids = [await progress_bar.add_timer(10, label=str(ii)) for ii in range(9)]

    n_refreshes = 0  # Ignore the refreshes when each bar is added.
    await asyncio.sleep(0)
    await asyncio.gather(*[progress_bar.stop_timer(task_id) for task_id in task_ids])
    progress_bar.close()

    assert n_refreshes <= 4


@pytest.mark.parametrize("failed", [True, False])
async def test_handler_clear_progress_bar(
    monkeypatch: pytest.MonkeyPatch,
    failed: bool,
):
    """Errors in the progress bar must not prevent the rest of the clean-up."""

    handler = LN2Handler(["r1"], interactive=True, alerts_route=None)
    handler.failed = failed

    calls: list[bool] = []

    def close(clear: bool = False):
        calls.append(clear)
        raise IndexError("pop from empty list")

    assert handler._progress_bar is not None
    monkeypatch.setattr(handler._progress_bar, "close", close)

    await handler.clear()

    assert calls == [failed]
    assert handler._alerts_monitor_task is None
