"""Airflow metadata-DB URL builder: any password character must survive the round trip."""

from __future__ import annotations

from urllib.parse import unquote, urlsplit

import pytest

from miop.common.airflow_db_url import build_url


@pytest.mark.parametrize("password", ["plain", "p@ssw0rd", "a:b/c#d?e%f", "sp ace&+=", "é@ü"])
def test_password_round_trips_through_url_parsing(password: str) -> None:
    url = urlsplit(build_url({"AIRFLOW_DB_USER": "air@user", "AIRFLOW_DB_PASSWORD": password}))
    assert unquote(url.password) == password
    assert unquote(url.username) == "air@user"
    assert url.hostname == "postgres" and url.port == 5432 and url.path == "/airflow"


def test_missing_variable_exits() -> None:
    with pytest.raises(SystemExit, match="AIRFLOW_DB_PASSWORD"):
        build_url({"AIRFLOW_DB_USER": "u"})
