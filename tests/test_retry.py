from unittest.mock import MagicMock

import pytest

from consumer.retry import DLQ_EXCHANGE, RETRY_STAGES, schedule_retry_or_dlq


@pytest.fixture()
def channel():
    ch = MagicMock()
    ch.basic_publish = MagicMock()
    return ch


def test_first_failure_routes_to_5s_stage(channel):
    stage = schedule_retry_or_dlq(channel, b'{"id":"x"}', current_retry_count=0)

    assert stage == "5s"
    exchange, _ = RETRY_STAGES[0]
    channel.basic_publish.assert_called_once()
    kwargs = channel.basic_publish.call_args.kwargs
    assert kwargs["exchange"] == exchange
    assert kwargs["properties"].headers["x-retry-count"] == 1


def test_exhausted_retries_route_to_dlq(channel):
    stage = schedule_retry_or_dlq(channel, b'{"id":"x"}', current_retry_count=4)

    assert stage == "dlq"
    channel.basic_publish.assert_called_once()
    assert channel.basic_publish.call_args.kwargs["exchange"] == DLQ_EXCHANGE


def test_publish_failure_propagates(channel):
    channel.basic_publish.side_effect = ConnectionError("broker down")

    with pytest.raises(ConnectionError):
        schedule_retry_or_dlq(channel, b'{"id":"x"}', current_retry_count=0)
