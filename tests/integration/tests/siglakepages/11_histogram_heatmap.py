"""A histogram as a heatmap and as a distribution. SigNoz's own tests of the two name its series as no collector would, so that
nothing of them reaches the other server; here it has the name that SigNoz's collector gives a histogram's buckets."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from http import HTTPStatus

import pytest

from fixtures import types
from fixtures.auth import USER_ADMIN_EMAIL, USER_ADMIN_PASSWORD
from fixtures.fs import get_testdata_file_path
from fixtures.metrics import Metrics
from fixtures.querier import RequestType, build_builder_query, build_log_bucket_options, make_query_request

METRIC = "pay.latency.bucket"


@pytest.mark.parametrize("shown", [RequestType.HEATMAP, RequestType.DISTRIBUTION])
def test_histogram(signoz: types.SigNoz, create_user_admin: None, get_token: Callable[[str, str], str], insert_metrics: Callable, shown: str) -> None:  # pylint: disable=unused-argument
    now = datetime.now(tz=UTC).replace(second=0, microsecond=0)
    insert_metrics(Metrics.load_from_file(get_testdata_file_path("histogram_data_1h.jsonl"), base_time=now - timedelta(minutes=60), metric_name_override=METRIC))
    token = get_token(USER_ADMIN_EMAIL, USER_ADMIN_PASSWORD)
    window = [int((now - timedelta(minutes=65)).timestamp() * 1000), int(now.timestamp() * 1000)]

    def asked(**more: object):
        return make_query_request(signoz, token, *window, [build_builder_query("A", METRIC, "increase", "p50", **more)], request_type=shown)

    for more in ({"group_by": ["le"], "filter_expression": 'endpoint = "/health"'}, {}, {"filter_expression": 'service = "api"'}):
        response = asked(**more)
        assert response.status_code == HTTPStatus.OK, response.text
        assert response.json()["data"]["data"]["results"][0]["aggregations"], f"{more}: {response.text}"
    response = asked(bucket_options=build_log_bucket_options(2))
    assert response.status_code == HTTPStatus.BAD_REQUEST, response.text
