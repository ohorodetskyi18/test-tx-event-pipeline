import logging

import requests
from prometheus_client import Counter, Gauge, start_http_server

from shared.config import settings

logger = logging.getLogger(__name__)

EVENTS_STORED = Counter("events_stored_total", "New events inserted into the database")
EVENTS_DEDUPED = Counter(
    "events_deduped_total", "Duplicate events ignored by primary-key dedup"
)
EVENTS_FAILED = Counter(
    "events_failed_total",
    "Events routed to the DLQ",
    ["reason"],
)
EVENTS_RETRIED = Counter(
    "events_retried_total", "Events scheduled for a retry", ["stage"]
)
QUEUE_DEPTH = Gauge("queue_depth", "Messages ready in the main queue")


def start_metrics_server() -> None:
    start_http_server(settings.metrics_port)
    logger.info("Metrics server listening on :%d", settings.metrics_port)


def update_queue_depth() -> None:
    """Best-effort refresh of the main queue depth via the management API."""
    url = (
        f"{settings.rabbitmq_management_url}/api/queues/%2F/"
        f"{settings.rabbitmq_main_queue}"
    )
    try:
        response = requests.get(
            url,
            auth=(settings.rabbitmq_user, settings.rabbitmq_password),
            timeout=2,
        )
        response.raise_for_status()
        QUEUE_DEPTH.set(response.json().get("messages_ready", 0))
    except Exception as exc:
        logger.debug("Could not fetch queue depth: %s", exc)
