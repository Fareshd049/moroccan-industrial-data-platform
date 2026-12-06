"""Shared pytest fixtures."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

os.environ.setdefault("LOG_FORMAT", "console")
os.environ.setdefault("LOG_LEVEL", "WARNING")


@pytest.fixture(scope="session")
def small_lake(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A small, fully generated data lake shared by the unit tests (~2s)."""
    from miop.generators.settings import GeneratorConfig
    from miop.generators.writer import generate_all

    root = tmp_path_factory.mktemp("lake")
    generate_all(GeneratorConfig.small(), root)
    return root


def pytest_configure(config):
    """Create the parent of --basetemp (e.g. .tmp/), which is gitignored and absent on clean checkouts (CI)."""
    from pathlib import Path

    basetemp = config.option.basetemp
    if basetemp:
        Path(basetemp).parent.mkdir(parents=True, exist_ok=True)
