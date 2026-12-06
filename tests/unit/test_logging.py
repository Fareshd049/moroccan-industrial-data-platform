"""Logging must never take over a host process's logging (Airflow task, pytest, uvicorn)."""

from __future__ import annotations

import logging

import pytest

from miop.common import logging as miop_logging


@pytest.fixture()
def fresh_root(monkeypatch):
    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    monkeypatch.setattr(miop_logging, "_CONFIGURED", False)
    yield root
    root.handlers[:] = saved_handlers
    root.setLevel(saved_level)


def test_existing_host_handlers_are_kept(fresh_root) -> None:
    host = logging.NullHandler()
    fresh_root.handlers[:] = [host]
    miop_logging.configure_logging("INFO", "json")
    assert fresh_root.handlers == [host]


def test_cli_without_handlers_gets_json_handler(fresh_root) -> None:
    fresh_root.handlers[:] = []
    miop_logging.configure_logging("DEBUG", "json")
    assert len(fresh_root.handlers) == 1
    assert isinstance(fresh_root.handlers[0].formatter, miop_logging.JsonFormatter)
    assert fresh_root.level == logging.DEBUG
