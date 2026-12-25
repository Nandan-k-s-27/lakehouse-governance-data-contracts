from __future__ import annotations

import atexit
import contextlib
import os
import shutil

import pytest

from tests.conftest import ON_DATABRICKS


def _normalize_host(raw: str) -> str:
    return raw.strip().removeprefix("https://").removeprefix("http://").rstrip("/")


def _workspace_runner():
    """Each persona signs in as its own service principal and reuses one connection per session."""
    from databricks.sdk.core import Config, oauth_service_principal

    from databricks import sql

    hostname = _normalize_host(os.environ["DATABRICKS_HOST"])
    catalog = os.environ.get("LAKEGOV_CATALOG", "lake")
    connections: dict[str, object] = {}

    def close_all() -> None:
        for connection in list(connections.values()):
            with contextlib.suppress(Exception):
                connection.close()
        connections.clear()

    atexit.register(close_all)

    def _connect(user: str):
        prefix = user.upper()

        def credentials():
            return oauth_service_principal(
                Config(
                    host=f"https://{hostname}",
                    client_id=os.environ[f"{prefix}_CLIENT_ID"],
                    client_secret=os.environ[f"{prefix}_CLIENT_SECRET"],
                )
            )

        return sql.connect(
            server_hostname=hostname,
            http_path=os.environ["DATABRICKS_HTTP_PATH"],
            credentials_provider=credentials,
        )

    def run(user: str, text: str) -> list[dict]:
        connection = connections.get(user)
        if connection is None:
            connection = _connect(user)
            connections[user] = connection
        with connection.cursor() as cursor:
            cursor.execute(text.replace("${catalog}", catalog))
            return [row.asDict() for row in cursor.fetchall()]

    run.close = close_all
    return run


@pytest.fixture(scope="module", params=["workspace"] if ON_DATABRICKS else ["abac", "manual"])
def run(request, tmp_path_factory):
    """Runs SQL as a person: on Databricks, or locally with both ways of attaching the policies."""
    if request.param == "workspace":
        runner = _workspace_runner()
        try:
            yield runner
        finally:
            runner.close()
        return
    from local_uc.lake import Lake

    copy = tmp_path_factory.mktemp("personas") / "lake"
    shutil.copytree(request.getfixturevalue("baseline")(request.param), copy)
    yield Lake(copy).sql_as


@pytest.fixture(scope="session")
def denied():
    if ON_DATABRICKS:
        from databricks.sql.exc import ServerOperationError

        return ServerOperationError
    from local_uc.policies import LakeError

    return LakeError
