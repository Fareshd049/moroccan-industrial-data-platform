"""Print Airflow's metadata-DB SQLAlchemy URL with credentials URL-encoded.

Used as ``AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD`` so passwords may contain any character
(``@``, ``:``, ``/``, ``#``...). Building the URL by plain string interpolation in docker-compose
breaks as soon as the password contains ``@`` (the rest is parsed as the host name).

Stdlib only and run as a script (``python .../airflow_db_url.py``): it must work before anything
else is importable, including in the official image entrypoint's DB wait loop.
"""

from __future__ import annotations

import os
import sys
from urllib.parse import quote


def build_url(env: dict[str, str] | os._Environ[str] = os.environ) -> str:
    """Return ``postgresql+psycopg2://user:password@host:port/db`` with user and password percent-encoded."""
    try:
        user, password = env["AIRFLOW_DB_USER"], env["AIRFLOW_DB_PASSWORD"]
    except KeyError as exc:
        raise SystemExit(f"missing environment variable {exc.args[0]}") from None
    host = env.get("AIRFLOW_DB_HOST", "postgres")
    port = env.get("AIRFLOW_DB_PORT", "5432")
    db = env.get("AIRFLOW_DB", "airflow")
    return f"postgresql+psycopg2://{quote(user, safe='')}:{quote(password, safe='')}@{host}:{port}/{quote(db, safe='')}"


if __name__ == "__main__":
    sys.stdout.write(build_url())
