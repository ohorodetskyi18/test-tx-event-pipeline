import json
import logging
import threading
import time
from datetime import datetime
from decimal import Decimal

import pika
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from consumer.currency import (
    CurrencyConverter,
    RateUnavailableError,
    UnknownCurrencyError,
)
from consumer.metrics import (
    EVENTS_DEDUPED,
    EVENTS_FAILED,
    EVENTS_RETRIED,
    EVENTS_STORED,
    start_metrics_server,
    update_queue_depth,
)
from consumer.retry import get_retry_count, schedule_retry_or_dlq
from shared.config import settings
from shared.db import Event, SessionLocal

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class PermanentError(Exception):
    """Non-retryable error: the message can never succeed as-is."""


def _is_duplicate_key_error(exc: IntegrityError) -> bool:
    orig = exc.orig
    if orig is None:
        return False
    if getattr(orig, "pgcode", None) == "23505":
        return True
    return "UNIQUE constraint failed" in str(orig)


def _payload_differs(existing: Event, incoming: Event) -> bool:
    return (
        existing.user_id != incoming.user_id
        or existing.amount_original != incoming.amount_original
        or existing.currency != incoming.currency
        or existing.timestamp != incoming.timestamp
    )


def store_event(session: Session, event: Event) -> bool:
    """Insert an event, ignoring duplicates by primary key.

    Returns True if a new row was inserted, False if it was a duplicate.
    """
    session.add(event)
    try:
        session.commit()
        return True
    except IntegrityError as exc:
        session.rollback()
        if not _is_duplicate_key_error(exc):
            raise
        existing = session.get(Event, event.id)
        if existing and _payload_differs(existing, incoming=event):
            logger.warning(
                "Duplicate event id=%s with conflicting payload (existing user=%s amount=%s %s)",
                event.id,
                existing.user_id,
                existing.amount_original,
                existing.currency,
            )
        return False


def _build_event(message: dict, converter: CurrencyConverter) -> Event:
    try:
        event_id = message["id"]
        user_id = message["user_id"]
        amount = Decimal(str(message["amount"]))
        currency = str(message["currency"]).upper()
        timestamp = datetime.fromisoformat(message["timestamp"])
    except (KeyError, ValueError, TypeError) as exc:
        raise PermanentError(f"malformed event: {exc}") from exc

    if amount <= 0:
        raise PermanentError(f"amount must be positive, got {amount}")

    conversion = converter.to_usd(amount, currency)
    return Event(
        id=event_id,
        user_id=user_id,
        amount_original=amount,
        currency=currency,
        amount_usd=conversion.amount_usd,
        fx_rate=conversion.fx_rate,
        fx_rate_is_stale=conversion.fx_rate_is_stale,
        timestamp=timestamp,
    )


def _process(body: bytes, converter: CurrencyConverter) -> bool:
    """Parse, convert and store one message. Returns True if newly stored."""
    try:
        message = json.loads(body)
    except json.JSONDecodeError as exc:
        raise PermanentError(f"invalid JSON: {exc}") from exc

    event = _build_event(message, converter)

    session = SessionLocal()
    try:
        inserted = store_event(session, event)
    finally:
        session.close()

    if inserted:
        logger.info("Stored event %s", event.id)
    else:
        logger.info("Duplicate event %s ignored", event.id)
    return inserted


def _route_to_dlq(channel, body: bytes, reason: str) -> None:
    schedule_retry_or_dlq(channel, body, settings.max_retries)
    EVENTS_FAILED.labels(reason=reason).inc()


def _route_to_retry(channel, body: bytes, retry_count: int) -> None:
    stage = schedule_retry_or_dlq(channel, body, retry_count)
    if stage == "dlq":
        EVENTS_FAILED.labels(reason="exhausted").inc()
    else:
        EVENTS_RETRIED.labels(stage=stage).inc()


def make_callback(converter: CurrencyConverter):
    def callback(channel, method, properties, body):
        retry_count = get_retry_count(properties)
        should_ack = False

        try:
            inserted = _process(body, converter)
            if inserted:
                EVENTS_STORED.inc()
            else:
                EVENTS_DEDUPED.inc()
            should_ack = True
        except PermanentError as exc:
            logger.error("Permanent failure, routing to DLQ: %s", exc)
            try:
                _route_to_dlq(channel, body, reason="permanent")
                should_ack = True
            except Exception:
                logger.exception("Failed to route permanent failure to DLQ")
        except UnknownCurrencyError as exc:
            logger.error("Unknown currency, routing to DLQ: %s", exc)
            try:
                _route_to_dlq(channel, body, reason="permanent")
                should_ack = True
            except Exception:
                logger.exception("Failed to route unknown currency to DLQ")
        except RateUnavailableError as exc:
            logger.warning("Rate unavailable (retry_count=%d): %s", retry_count, exc)
            try:
                _route_to_retry(channel, body, retry_count)
                should_ack = True
            except Exception:
                logger.exception("Failed to schedule retry after rate lookup failure")
        except Exception as exc:
            logger.warning("Transient failure (retry_count=%d): %s", retry_count, exc)
            try:
                _route_to_retry(channel, body, retry_count)
                should_ack = True
            except Exception:
                logger.exception("Failed to schedule retry after transient failure")
        finally:
            if should_ack:
                channel.basic_ack(delivery_tag=method.delivery_tag)
            else:
                channel.basic_nack(
                    delivery_tag=method.delivery_tag,
                    requeue=True,
                )

    return callback


def _queue_depth_loop(stop_event: threading.Event) -> None:
    while not stop_event.is_set():
        update_queue_depth()
        stop_event.wait(5)


def run() -> None:
    start_metrics_server()

    stop_event = threading.Event()
    depth_thread = threading.Thread(
        target=_queue_depth_loop, args=(stop_event,), daemon=True
    )
    depth_thread.start()

    converter = CurrencyConverter(
        api_url=settings.rate_api_url,
        cache_ttl_seconds=settings.rate_cache_ttl_seconds,
    )
    callback = make_callback(converter)

    credentials = pika.PlainCredentials(
        settings.rabbitmq_user, settings.rabbitmq_password
    )
    params = pika.ConnectionParameters(
        host=settings.rabbitmq_host,
        port=settings.rabbitmq_port,
        credentials=credentials,
        heartbeat=30,
        blocked_connection_timeout=10,
    )

    while not stop_event.is_set():
        try:
            connection = pika.BlockingConnection(params)
            channel = connection.channel()
            channel.confirm_delivery()
            channel.basic_qos(prefetch_count=settings.consumer_prefetch)
            channel.basic_consume(
                queue=settings.rabbitmq_main_queue, on_message_callback=callback
            )
            logger.info("Consumer started, waiting for events...")
            channel.start_consuming()
        except pika.exceptions.AMQPConnectionError as exc:
            logger.warning("RabbitMQ connection lost, reconnecting in 5s: %s", exc)
            time.sleep(5)
        except KeyboardInterrupt:
            logger.info("Shutting down consumer")
            stop_event.set()
            break


if __name__ == "__main__":
    run()
