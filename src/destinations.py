import contextlib
import http.client
import queue
import re
import threading
import time
from urllib.parse import urlsplit

import pulsar
from loguru import logger

from src.core import Message

_INVALID_TOPIC_CHARS = re.compile(r"[^a-zA-Z0-9_-]")


def pulsar_topic(source_topic: str, namespace: str = "public/default") -> str:
    """'plant1/washer#42' -> 'persistent://public/default/plant1-washer-42'."""
    return f"persistent://{namespace}/" + _INVALID_TOPIC_CHARS.sub("-", source_topic)


class PulsarDestination:
    """Publishes to one Pulsar topic per source topic. Failed sends go to the DLQ topic if configured.

    Sends are asynchronous and batched. The Pulsar client retries internally (reconnects included);
    with the default `send_timeout_seconds: 0` it never gives up, so an outage causes backpressure
    (a full producer queue blocks the source thread) instead of data loss. Messages that fail anyway
    (send timeout if set, producer creation, oversized, ...) are routed to the DLQ.
    """

    def __init__(self, config: dict):
        self.service_url = config["service_url"]
        self.namespace = f"{config.get('tenant', 'public')}/{config.get('namespace', 'default')}"
        publishing = config.get("publishing") or {}
        self.dlq_topic = publishing.get("dlq_topic")
        self.send_timeout_ms = int(publishing.get("send_timeout_seconds", 0) * 1000)  # 0 = retry forever
        self.client: pulsar.Client | None = None
        self.dlq: pulsar.Producer | None = None
        self.producers: dict[str, pulsar.Producer] = {}
        self._lock = threading.Lock()

    def connect(self) -> None:
        self.client = pulsar.Client(self.service_url)
        try:
            self.client.get_topic_partitions(pulsar_topic("non-existent-topic-for-health-check", self.namespace))
        except pulsar.TopicNotFound as e:
            raise RuntimeError(f"Pulsar namespace '{self.namespace}' does not exist") from e
        if self.dlq_topic:
            self.dlq = self.client.create_producer(self.dlq_topic, send_timeout_millis=self.send_timeout_ms)
        logger.success(f"Pulsar: connected to {self.service_url}")

    def _producer(self, topic: str) -> pulsar.Producer | None:
        # the lock covers producer creation only; send() looks up existing producers without it
        with self._lock:
            if topic not in self.producers:
                try:
                    self.producers[topic] = self.client.create_producer(
                        topic,
                        send_timeout_millis=self.send_timeout_ms,
                        batching_enabled=True,
                        batching_max_publish_delay_ms=1,  # low latency at low rates, still batches at high rates
                        block_if_queue_full=True,
                    )
                    logger.info(f"Pulsar: created producer for {topic}")
                except Exception as e:
                    logger.error(f"Pulsar: cannot create producer for {topic}: {e!r}")
                    return None
            return self.producers[topic]

    def publish(self, message: Message) -> None:
        topic = pulsar_topic(message.topic, self.namespace)
        producer = self.producers.get(topic) or self._producer(topic)
        if producer is None:
            return self._to_dlq(message, f"Could not get a producer for topic '{topic}'")

        def on_sent(result, _msg_id):
            if result != pulsar.Result.Ok:
                self._to_dlq(message, f"Send to '{topic}' failed: {result}")

        producer.send_async(
            message.payload,
            on_sent,
            properties={**message.metadata, "source_id": message.source_id, "source_topic": message.topic},
            event_timestamp=int(message.timestamp.timestamp() * 1000),
        )

    def _to_dlq(self, message: Message, reason: str) -> None:
        if not self.dlq:
            logger.error(f"{reason}. No DLQ configured: message from '{message.topic}' lost.")
            return

        def on_sent(result, _msg_id):
            if result != pulsar.Result.Ok:
                logger.critical(f"DLQ send failed ({result}): message from '{message.topic}' lost.")

        logger.warning(f"{reason}. Sending message from '{message.topic}' to DLQ.")
        props = {
            "original_source": message.source_id,
            "original_topic": message.topic,
            "failure_reason": reason,
            "timestamp_utc": message.timestamp.isoformat(),
        }
        try:
            # runs on the Pulsar callback thread: never block it
            self.dlq.send_async(message.payload, on_sent, properties=props)
        except Exception as e:
            logger.critical(f"DLQ send failed ({e!r}): message from '{message.topic}' lost.")

    def stop(self) -> None:
        # main producers first, so their last failures can still reach the DLQ
        for producer in [*self.producers.values(), self.dlq]:
            if producer:
                try:
                    producer.flush()
                    producer.close()
                except Exception as e:
                    logger.warning(f"Pulsar: error closing producer {producer.topic()}: {e!r}")
        if self.client:
            self.client.close()
        logger.info("Pulsar: stopped.")


class HttpDestination:
    """Sends every message body to an HTTP endpoint; the source topic goes in the 'X-Topic' header.

    One worker thread with a persistent connection preserves message order. 5xx and network errors
    are retried with exponential backoff; 4xx are not (they would fail the same way again).
    """

    def __init__(self, config: dict):
        self.url = config["url"]
        url = urlsplit(self.url)
        self._conn_args = (url.hostname, url.port)
        self._conn_cls = http.client.HTTPSConnection if url.scheme == "https" else http.client.HTTPConnection
        self._path = (url.path or "/") + (f"?{url.query}" if url.query else "")
        self.method = config.get("method", "POST")
        self.headers = config.get("headers", {"Content-Type": "application/json"})
        self.attempts = max(1, config.get("retry_attempts", 5))
        # bounded queue = backpressure on the sources when the endpoint is slow or down
        self._queue: queue.Queue[Message | None] = queue.Queue(maxsize=config.get("queue_size", 10_000))
        self._conn: http.client.HTTPConnection | None = None
        self._thread = threading.Thread(target=self._worker, name="http-destination", daemon=True)

    def connect(self) -> None:
        self._thread.start()  # no reachability check: the endpoint may come up later

    def publish(self, message: Message) -> None:
        self._queue.put(message)

    def stop(self, timeout: float = 5) -> None:
        if not self._thread.is_alive():
            return
        with contextlib.suppress(queue.Full):  # full when the endpoint is down: do not hang the shutdown
            self._queue.put(None, timeout=timeout)
        self._thread.join(timeout)
        if self._thread.is_alive():
            logger.error(f"HTTP destination: {self._queue.qsize()} messages not delivered to {self.url}.")
        logger.info("HTTP destination: stopped.")

    def _worker(self) -> None:
        while (message := self._queue.get()) is not None:
            try:
                self._deliver(message)
            except Exception:  # one bad message must never kill the worker: the sources would block forever
                logger.exception(f"Message from '{message.topic}' dropped: cannot be sent to {self.url}.")
                self._close()

    def _deliver(self, message: Message) -> None:
        for attempt in range(1, self.attempts + 1):
            try:
                status = self._request(message)
                if status < 400:
                    return
                if status < 500:
                    logger.error(f"HTTP {status} from {self.url}: message from '{message.topic}' lost (not retryable).")
                    return
                error = f"HTTP {status}"
            except (OSError, http.client.HTTPException) as e:
                error = repr(e)
            if attempt < self.attempts:
                time.sleep(min(max(2 ** (attempt - 1), 2), 10))
        logger.error(f"Message from '{message.topic}' could not be sent to {self.url}: {error}. Message lost.")

    def _request(self, message: Message) -> int:
        reused = self._conn is not None
        try:
            return self._send(message)
        except (OSError, http.client.HTTPException):
            self._close()
            if not reused:
                raise
        return self._send(message)  # the kept-alive connection was stale: retry once on a fresh one

    def _send(self, message: Message) -> int:
        if self._conn is None:
            self._conn = self._conn_cls(*self._conn_args, timeout=10)
        # bytes: MQTT topics are UTF-8 and http.client would only accept latin-1 str header values
        headers = {**self.headers, "X-Topic": message.topic.encode()}
        self._conn.request(self.method, self._path, message.payload, headers)
        response = self._conn.getresponse()
        response.read()
        if response.will_close:
            self._close()
        return response.status

    def _close(self) -> None:
        if self._conn:
            self._conn.close()
            self._conn = None
