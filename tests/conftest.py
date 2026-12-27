#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# @Author: José Sánchez-Gallego (gallegoj@uw.edu)
# @Date: 2023-11-10
# @Filename: conftest.py
# @License: BSD 3-clause (http://www.opensource.org/licenses/BSD-3-Clause)

from __future__ import annotations

import asyncio
import pathlib
from collections.abc import Iterator

from typing import Any, Self

import httpx
import pytest

from lvmcryo.config import get_internal_config
from lvmcryo.handlers.thermistor import ThermistorMonitor


CAMERAS = [f"{camera}{spec}" for spec in "123" for camera in "rbz"]

ValveCommands = list[tuple[str, str, bool]]


@pytest.fixture(autouse=True)
def clean_state(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Resets the caches and singletons, and the environment variables."""

    for envvar in ["CONFIG_FILE", "PROFILE", "FILL_PASSWORD", "DEBUG"]:
        monkeypatch.delenv(f"LVMCRYO_{envvar}", raising=False)
    monkeypatch.delenv("IS_CONTAINER", raising=False)

    get_internal_config.cache_clear()
    ThermistorMonitor.clear()

    yield

    get_internal_config.cache_clear()
    ThermistorMonitor.clear()


@pytest.fixture(autouse=True)
def emails(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Prevents any connection to the network. Returns the emails sent."""

    messages: list[str] = []

    class SMTP:
        def __init__(self, **_: Any): ...

        def __enter__(self) -> Self:
            return self

        def __exit__(self, *_: object) -> None: ...

        def sendmail(self, _from: str, _to: list[str], message: str) -> None:
            messages.append(message)

    def no_connection(*_: Any, **__: Any):
        raise RuntimeError("The tests cannot connect to the network.")

    monkeypatch.setattr("smtplib.SMTP", SMTP)
    monkeypatch.setattr("socket.create_connection", no_connection)
    monkeypatch.setattr("socket.socket.connect", no_connection)
    monkeypatch.setattr("socket.socket.connect_ex", no_connection)

    return messages


@pytest.fixture(autouse=True)
def valve_commands(monkeypatch: pytest.MonkeyPatch) -> ValveCommands:
    """Prevents any connection to the actors. Returns the commands to the valves."""

    commands: ValveCommands = []

    async def valve_on_off(actor: str, outlet: str, on: bool, **_: Any) -> None:
        commands.append((actor, outlet, on))

    async def outlet_info(*_: Any) -> dict[str, Any]:
        return {"id": 1, "state": False}

    async def inactive(*_: Any) -> bool:
        return False

    async def temperatures() -> dict[str, float]:
        return {
            f"{cam}_{sensor}": -180.0 for cam in CAMERAS for sensor in ("ln2", "ccd")
        }

    async def pressures() -> dict[str, float]:
        return dict.fromkeys(CAMERAS, 1e-6)

    def no_client(*_: Any, **__: Any):
        raise RuntimeError("The tests cannot connect to the actors.")

    monkeypatch.setattr("lvmcryo.tools.CluClient", no_client)
    monkeypatch.setattr("lvmcryo.handlers.valve.CluClient", no_client)
    monkeypatch.setattr("lvmcryo.handlers.valve.valve_on_off", valve_on_off)
    monkeypatch.setattr("lvmcryo.handlers.valve.outlet_info", outlet_info)
    monkeypatch.setattr("lvmcryo.handlers.ln2.o2_alert", inactive)
    monkeypatch.setattr("lvmcryo.handlers.ln2.ln2_estops", inactive)

    for module in ["lvmcryo.handlers.ln2", "lvmcryo.notifier"]:
        monkeypatch.setattr(f"{module}.spectrograph_temperatures", temperatures)
        monkeypatch.setattr(f"{module}.spectrograph_pressures", pressures)

    return commands


@pytest.fixture(autouse=True)
def api(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Simulates the LVM API. Returns a mapping of route to response."""

    responses: dict[str, Any] = {"/api/spectrographs/fills/register": 1}

    def reply(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=responses.get(request.url.path, True))

    async_client = httpx.AsyncClient

    def client(**kwargs: Any) -> httpx.AsyncClient:
        return async_client(transport=httpx.MockTransport(reply), **kwargs)

    monkeypatch.setattr("httpx.AsyncClient", client)

    return responses


@pytest.fixture
def lockfile(monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path) -> pathlib.Path:
    """Uses a temporary configuration file with a different lock file."""

    path = tmp_path / "lvmcryo.lock"

    config_file = tmp_path / "config.yaml"
    config_file.write_text(f"lockfile: {path}\n")
    monkeypatch.setenv("LVMCRYO_CONFIG_FILE", str(config_file))

    return path


@pytest.fixture
def sleeps(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Makes ``asyncio.sleep()`` almost immediate. Returns the requested delays."""

    delays: list[float] = []
    sleep = asyncio.sleep

    async def fast_sleep(delay: float, *args: Any) -> None:
        delays.append(delay)
        await sleep(min(delay, 0.01))

    monkeypatch.setattr("asyncio.sleep", fast_sleep)

    return delays
