"""A server that keeps the names it has found, as it does when nothing else is said. In the other suites the fork reads them
anew for each question, since each test has records of its own: what it would forget could not show there. The two settings are
the fork's, and stock knows nothing of them; they are shorter than the product's so that a test need not wait."""

from collections.abc import Callable

import pytest
import requests
from testcontainers.core.container import Network

from fixtures import types
from fixtures.auth import USER_ADMIN_EMAIL, USER_ADMIN_PASSWORD
from fixtures.signoz import create_signoz

KEPT = {"SIGNOZ_TELEMETRYSTORE_SIGLAKE_KEYS__TTL": "1s", "SIGNOZ_TELEMETRYSTORE_SIGLAKE_KEYS__LOOKBACK": "1h"}


@pytest.fixture(name="signoz", scope="package")
def signoz(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    network: Network,
    zeus: types.TestContainerDocker,
    gateway: types.TestContainerDocker,
    sqlstore: types.TestContainerSQL,
    clickhouse: types.TestContainerClickhouse,
    tls: types.TLS,
    request: pytest.FixtureRequest,
    pytestconfig: pytest.Config,
) -> types.SigNoz:
    return create_signoz(network=network, zeus=zeus, gateway=gateway, sqlstore=sqlstore, clickhouse=clickhouse, tls=tls, request=request, pytestconfig=pytestconfig, cache_key="signoz_siglakenames", env_overrides=KEPT)


@pytest.fixture(name="ask")
def ask(signoz: types.SigNoz, create_user_admin: None, get_token: Callable[[str, str], str]) -> Callable[..., requests.Response]:  # pylint: disable=unused-argument
    token = get_token(USER_ADMIN_EMAIL, USER_ADMIN_PASSWORD)

    def asked(method: str, path: str, **more: object) -> requests.Response:
        return requests.request(method, signoz.self.host_configs["8080"].get(path), headers={"Authorization": f"Bearer {token}"}, timeout=30, **more)

    return asked
