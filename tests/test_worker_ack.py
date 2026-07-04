from unittest.mock import MagicMock, patch

import pytest

from consumer.worker import PermanentError, make_callback


def _callback(converter=None):
    return make_callback(converter or MagicMock())


def _delivery():
    method = MagicMock()
    method.delivery_tag = 42
    properties = MagicMock()
    properties.headers = {"x-retry-count": 0}
    return method, properties


def test_successful_process_acks_message():
    channel = MagicMock()
    method, properties = _delivery()
    callback = _callback()

    with patch("consumer.worker._process", return_value=True):
        callback(channel, method, properties, b"{}")

    channel.basic_ack.assert_called_once_with(delivery_tag=42)
    channel.basic_nack.assert_not_called()


def test_failed_retry_publish_nacks_with_requeue():
    channel = MagicMock()
    method, properties = _delivery()
    callback = _callback()

    with (
        patch("consumer.worker._process", side_effect=PermanentError("bad json")),
        patch(
            "consumer.worker.schedule_retry_or_dlq",
            side_effect=ConnectionError("broker down"),
        ),
    ):
        callback(channel, method, properties, b"{}")

    channel.basic_nack.assert_called_once_with(delivery_tag=42, requeue=True)
    channel.basic_ack.assert_not_called()


def test_successful_dlq_routing_acks_message():
    channel = MagicMock()
    method, properties = _delivery()
    callback = _callback()

    with (
        patch("consumer.worker._process", side_effect=PermanentError("bad json")),
        patch("consumer.worker.schedule_retry_or_dlq", return_value="dlq"),
    ):
        callback(channel, method, properties, b"{}")

    channel.basic_ack.assert_called_once_with(delivery_tag=42)
    channel.basic_nack.assert_not_called()
