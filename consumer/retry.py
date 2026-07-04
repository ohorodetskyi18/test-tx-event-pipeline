import logging

import pika

from shared.config import settings

logger = logging.getLogger(__name__)

RETRY_STAGES = [
    ("events.retry.5s", "5s"),
    ("events.retry.15s", "15s"),
    ("events.retry.60s", "60s"),
    ("events.retry.300s", "300s"),
]

DLQ_EXCHANGE = "events.dlq.exchange"


def get_retry_count(properties: pika.BasicProperties) -> int:
    headers = properties.headers or {}
    try:
        return int(headers.get("x-retry-count", 0))
    except (TypeError, ValueError):
        return 0


def _publish(channel, exchange: str, body: bytes, retry_count: int) -> None:
    """Publish to a retry/DLQ exchange. Raises if the broker rejects the message."""
    properties = pika.BasicProperties(
        content_type="application/json",
        delivery_mode=2,
        headers={"x-retry-count": retry_count},
    )
    channel.basic_publish(
        exchange=exchange,
        routing_key=settings.rabbitmq_routing_key,
        body=body,
        properties=properties,
        mandatory=True,
    )


def schedule_retry_or_dlq(channel, body: bytes, current_retry_count: int) -> str:
    """Route a failed message to the next retry stage or to the DLQ.

    Returns a stage label ("5s", ...) for a retry, or "dlq".
    Raises on publish failure so the caller can nack/requeue the original.
    """
    if current_retry_count >= settings.max_retries:
        _publish(channel, DLQ_EXCHANGE, body, current_retry_count)
        logger.warning("Event exhausted %d retries, sent to DLQ", current_retry_count)
        return "dlq"

    exchange, stage_label = RETRY_STAGES[current_retry_count]
    _publish(channel, exchange, body, current_retry_count + 1)
    logger.info(
        "Scheduling retry #%d via %s (stage %s)",
        current_retry_count + 1,
        exchange,
        stage_label,
    )
    return stage_label
