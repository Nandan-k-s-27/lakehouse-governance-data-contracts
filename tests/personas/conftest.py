from __future__ import annotations

import os
import shutil

import pytest

from tests.conftest import ON_DATABRICKS


def _workspace_runner():
    """Each persona signs in as its own service principal and gets a short-lived OAuth token."""
    from databricks.sdk.core import Config, oauth_service_principal

    from databricks import sql

    host, catalog = os.environ["DATABRICKS_HOST"], os.environ.get("LAKEGOV_CATALOG", "lake")

    def run(user: str, text: str) -> list[dict]:
        prefix = user.upper()

        def credentials():
            return oauth_service_principal(
                Config(
                    host=f"https://{host.removeprefix('https://')}",
                    client_id=os.environ[f"{prefix}_CLIENT_ID"],
                    client_secret=os.environ[f"{prefix}_CLIENT_SECRET"],
                )
            )

        with (
            sql.connect(
                server_hostname=host.removeprefix("https://"),
                http_path=os.environ["DATABRICKS_HTTP_PATH"],
                credentials_provider=credentials,
            ) as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(text.replace("${catalog}", catalog))
            return [row.asDict() for row in cursor.fetchall()]

    return run


@pytest.fixture(scope="module", params=["workspace"] if ON_DATABRICKS else ["abac", "manual"])
def run(request, tmp_path_factory):
    """Runs SQL as a person: on Databricks, or locally with both ways of attaching the policies."""
    if request.param == "workspace":
        return _workspace_runner()
    from local_uc.lake import Lake

    copy = tmp_path_factory.mktemp("personas") / "lake"
    shutil.copytree(request.getfixturevalue("baseline")(request.param), copy)
    return Lake(copy).sql_as


@pytest.fixture(scope="session")
def denied():
    if ON_DATABRICKS:
        from databricks.sql.exc import ServerOperationError

        return ServerOperationError
    from local_uc.policies import LakeError

    return LakeError
