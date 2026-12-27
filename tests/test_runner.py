#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# @Author: José Sánchez-Gallego (gallegoj@uw.edu)
# @Date: 2026-12-26
# @Filename: test_runner.py
# @License: BSD 3-clause (http://www.opensource.org/licenses/BSD-3-Clause)

from __future__ import annotations

import datetime
import math
import pathlib

from typing import Any

import pytest

from lvmcryo.config import Config, InteractiveMode, NotificationLevel
from lvmcryo.handlers.ln2 import LN2Handler
from lvmcryo.notifier import Notifier
from lvmcryo.runner import clear_lock, ln2_runner, post_fill_tasks
from lvmcryo.validate import validate_fill
from tests.conftest import CAMERAS, ValveCommands


START = datetime.datetime(2026, 1, 1, 12, 0, tzinfo=datetime.UTC)

FILL_DATA_ROUTE = "http://lvm-hub/api/spectrographs/fills/measurements"


def get_fill_data(temperature_change: float) -> list[dict[str, Any]]:
    """Returns simulated measurements for 20 minutes, every 30 seconds."""

    data: list[dict[str, Any]] = []
    for step in range(41):
        time = START + datetime.timedelta(seconds=30 * step)
        row: dict[str, Any] = {"time": int(time.timestamp() * 1000)}
        for camera in CAMERAS:
            row[f"pressure_{camera}"] = 1e-6
            row[f"temp_{camera}_ln2"] = -180 + temperature_change * step / 40
            row[f"temp_{camera}_ccd"] = -110.0
            row[f"thermistor_{camera}"] = step > 20
        row["thermistor_supply"] = step > 10
        data.append(row)

    return data


@pytest.fixture
def handler() -> LN2Handler:
    """A handler for a fill that has finished."""

    handler = LN2Handler(["r1"], monitor_alerts=False)

    handler.event_times.start_time = START
    handler.event_times.fill_start = START
    handler.event_times.fill_complete = START + datetime.timedelta(minutes=10)
    handler.event_times.end_time = START + datetime.timedelta(minutes=10)

    for valve in handler.valve_handlers.values():
        valve.open_time = START
        valve.close_time = START + datetime.timedelta(minutes=5)

    return handler


async def test_ln2_runner(
    lockfile: pathlib.Path,
    sleeps: list[float],
    valve_commands: ValveCommands,
):
    await ln2_runner(
        cameras=["r1"],
        interactive="no",
        use_thermistors=False,
        purge_time=1,
        fill_time=1,
    )

    opened = [outlet for _, outlet, on in valve_commands if on]
    assert opened == ["purge", "r1"]

    # The last command to each valve must close it.
    last = {outlet: on for _, outlet, on in valve_commands}
    assert set(last) == {*CAMERAS, "purge"}
    assert not any(last.values())

    assert not lockfile.exists()


async def test_ln2_runner_positional_arguments(
    lockfile: pathlib.Path,
    sleeps: list[float],
    valve_commands: ValveCommands,
):
    await ln2_runner("purge", interactive="no", use_thermistors=False, purge_time=1)

    assert [outlet for _, outlet, on in valve_commands if on] == ["purge"]


@pytest.mark.parametrize("temperature_change, failed", [(-5, False), (5, True)])
async def test_post_fill(
    handler: LN2Handler,
    api: dict[str, Any],
    tmp_path: pathlib.Path,
    temperature_change: float,
    failed: bool,
):
    api["/api/spectrographs/fills/measurements"] = get_fill_data(temperature_change)
    data_path = tmp_path / "data.parquet"

    plots = await post_fill_tasks(
        handler,
        write_data=True,
        data_path=data_path,
        api_data_route=FILL_DATA_ROUTE,
    )

    assert data_path.exists()
    assert {"pressure_png", "temps_png", "thermistors_png"} < set(plots)
    assert all(path.exists() for path in plots.values())

    config = Config(interactive=InteractiveMode.no).model_copy(
        update={"data_path": data_path, "max_temperature_increase": 1}
    )
    validation_failed, error = validate_fill(handler, config)
    assert validation_failed is failed
    assert (error is not None) is failed


@pytest.mark.parametrize("success", [True, False])
async def test_notify_after_fill(
    handler: LN2Handler,
    monkeypatch: pytest.MonkeyPatch,
    success: bool,
):
    emails: list[dict[str, Any]] = []
    levels: list[NotificationLevel] = []

    async def post_to_slack(text: str, level=NotificationLevel.info) -> None:
        levels.append(level)

    notifier = Notifier()
    monkeypatch.setattr(notifier, "send_email", lambda **kwargs: emails.append(kwargs))
    monkeypatch.setattr(notifier, "post_to_slack", post_to_slack)

    error = None if success else RuntimeError("Valve is stuck")
    await notifier.notify_after_fill(success, error_message=error, handler=handler)

    assert len(emails) == 1
    assert emails[0]["html_message"] is not None
    assert ("Valve is stuck" in emails[0]["html_message"]) is not success

    assert levels == [NotificationLevel.info if success else NotificationLevel.error]


async def test_clear_lock_waits_without_log(
    lockfile: pathlib.Path, sleeps: list[float]
):
    lockfile.touch()
    await clear_lock(wait=True, wait_delay=math.pi)

    assert not lockfile.exists()
    assert sleeps == [math.pi]
