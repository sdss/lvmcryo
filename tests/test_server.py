#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# @Author: José Sánchez-Gallego (gallegoj@uw.edu)
# @Date: 2026-12-26
# @Filename: test_server.py
# @License: BSD 3-clause (http://www.opensource.org/licenses/BSD-3-Clause)

from __future__ import annotations

import asyncio
import base64
import pathlib

from typing import Any

import httpx
import pytest

from lvmcryo.server import app as server


# The api fixture replaces httpx.AsyncClient.
AsyncClient = httpx.AsyncClient


@pytest.fixture
def client() -> httpx.AsyncClient:
    transport = httpx.ASGITransport(app=server.app)
    return AsyncClient(transport=transport, base_url="http://test")


@pytest.fixture
def password(monkeypatch: pytest.MonkeyPatch) -> str:
    password = "12345"
    encoded = base64.b64encode(password.encode()).decode()
    monkeypatch.setenv("LVMCRYO_FILL_PASSWORD", encoded)

    return password


async def test_filling(client: httpx.AsyncClient, lockfile: pathlib.Path):
    assert (await client.get("/filling")).json() == {"filling": False}

    lockfile.touch()
    assert (await client.get("/filling")).json() == {"filling": True}


async def test_manual_fill(
    client: httpx.AsyncClient,
    lockfile: pathlib.Path,
    password: str,
    monkeypatch: pytest.MonkeyPatch,
):
    calls: list[dict[str, Any]] = []
    finish = asyncio.Event()

    async def ln2_runner(**kwargs: Any) -> None:
        calls.append(kwargs)
        await finish.wait()

    monkeypatch.setattr(server, "ln2_runner", ln2_runner)

    response = await client.post("/manual-fill", json={"password": "wrong"})
    assert response.json()["result"] is False

    response = await client.post(
        "/manual-fill",
        params={"dry_run": True},
        json={"password": password},
    )
    assert response.json() == {"result": True, "error": None}

    # There must be a reference to the task until it finishes.
    (task,) = server.background_tasks
    finish.set()
    await task
    await asyncio.sleep(0)
    assert not server.background_tasks

    assert len(calls) == 1
    assert calls[0]["profile"] == "manual-fill"
    assert calls[0]["dry_run"] is True

    lockfile.touch()
    response = await client.post("/manual-fill", json={"password": password})
    assert response.json()["result"] is False
    assert len(calls) == 1
