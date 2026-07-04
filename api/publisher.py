import json
import logging
import threading

import pika

from shared.config import settings

logger = logging.getLogger(__name__)


class Publisher:
    """Thread-safe blocking publisher to RabbitMQ."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._connection: pika.BlockingConnection | None = None
        self._channel = None

    def _connect(self) -> None:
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
        self._connection = pika.BlockingConnection(params)
        self._channel = self._connection.channel()
        self._channel.confirm_delivery()
        logger.info("Publisher connected to RabbitMQ")

    def _ensure_channel(self):
        if self._connection is None or self._connection.is_closed:
            self._connect()
        elif self._channel is None or self._channel.is_closed:
            self._channel = self._connection.channel()
            self._channel.confirm_delivery()
        return self._channel

    def ping(self) -> None:
        """Verify RabbitMQ connectivity. Raises on failure."""
        with self._lock:
            channel = self._ensure_channel()
            if channel.is_closed:
                raise ConnectionError("RabbitMQ channel is closed")

    def publish(self, message: dict) -> None:
        body = json.dumps(message).encode("utf-8")
        properties = pika.BasicProperties(
            content_type="application/json",
            delivery_mode=2,
            headers={"x-retry-count": 0},
        )
        with self._lock:
            try:
                channel = self._ensure_channel()
                channel.basic_publish(
                    exchange=settings.rabbitmq_exchange,
                    routing_key=settings.rabbitmq_routing_key,
                    body=body,
                    properties=properties,
                    mandatory=True,
                )
            except Exception:
                self._safe_close()
                raise

    def _safe_close(self) -> None:
        try:
            if self._connection is not None and self._connection.is_open:
                self._connection.close()
        except Exception:
            pass
        finally:
            self._connection = None
            self._channel = None

    def close(self) -> None:
        with self._lock:
            self._safe_close()


publisher = Publisher()
