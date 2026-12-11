import asyncio
import base64
import dataclasses
import json
import sys
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit

import paho.mqtt.client as mqtt
from loguru import logger

from src.core import Emit, Message

# Pulsar's default maxMessageSize is 5 MiB including metadata: keep bodies safely below it
MAX_BODY_BYTES = 5 * 1024 * 1024 - 64 * 1024


def _json_default(o):
    if isinstance(o, datetime):
        return o.isoformat()
    if isinstance(o, (bytes, bytearray)):
        return base64.b64encode(o).decode()
    if dataclasses.is_dataclass(o):
        return dataclasses.asdict(o)
    return str(o)


def opcua_json(value) -> bytes:
    """An OPC UA value as JSON: True -> true, [1, 2] -> [1,2], 'text' -> "text", None -> null.W"""
    try:
        return json.dumps(value, default=_json_default, allow_nan=False, separators=(",", ":")).encode()
    except ValueError:
        return json.dumps(str(value)).encode()


class MqttSource:
    """Subscribes to `topic_subscribe` on an MQTT broker. Paho's network thread reconnects on its own
    (initial connection included) and `_on_connect` re-subscribes after every reconnect."""

    def __init__(self, source_id: str, config: dict, emit: Emit):
        self.config = config
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=config.get("client_id", ""))
        self.client.reconnect_delay_set(1, 30)
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = lambda _c, _u, msg: emit(Message(source_id, msg.topic, msg.payload))

    def start(self) -> None:
        self.client.connect_async(
            self.config["broker_host"], self.config.get("broker_port", 1883), self.config.get("keepalive", 60)
        )
        self.client.loop_start()

    def stop(self) -> None:
        self.client.disconnect()
        self.client.loop_stop()

    def _on_connect(self, client, _userdata, _flags, reason_code, _properties):
        if reason_code.is_failure:
            logger.error(f"MQTT: connection refused by {self.config['broker_host']}: {reason_code}")
            return
        client.subscribe(self.config["topic_subscribe"], qos=self.config.get("qos", 0))
        logger.success(
            f"MQTT: connected to {self.config['broker_host']}, subscribed to '{self.config['topic_subscribe']}'"
        )

    def _on_disconnect(self, _client, _userdata, _flags, reason_code, _properties):
        if reason_code != 0:
            logger.warning(f"MQTT: connection lost ({reason_code}), reconnecting...")


class _Server(ThreadingHTTPServer):
    daemon_threads = False  # server_close() waits for in-flight requests: no 202 for a message emitted after stop
    allow_reuse_address = sys.platform != "win32"  # on Windows SO_REUSEADDR lets a second process steal the port
    source_id: str
    emit: Emit


class _Handler(BaseHTTPRequestHandler):
    server: _Server
    protocol_version = "HTTP/1.1"  # keep-alive
    timeout = 5  # idle keep-alive connections are closed after 5 s, which also bounds the shutdown

    def do_POST(self):
        topic = unquote(urlsplit(self.path).path).strip("/")
        lengths = self.headers.get_all("Content-Length") or []
        if not topic:
            return self.send_error(400, "URL path (topic) is missing")
        if not lengths or self.headers["Transfer-Encoding"]:  # chunked bodies are not supported
            return self.send_error(411, "Content-Length required")
        if len(lengths) > 1 or not lengths[0].isdecimal():  # "²".isdigit() is True, int("²") fails
            return self.send_error(400, "Invalid Content-Length")
        length = int(lengths[0])
        if length > MAX_BODY_BYTES:
            return self.send_error(413, "Body too large")
        body = self.rfile.read(length)
        if len(body) != length:
            return self.send_error(400, "Body shorter than Content-Length")

        self.server.emit(Message(self.server.source_id, topic, body))
        self.send_response(202)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_request(self, code="-", size="-"):
        pass  # no per-request access log on the hot path; errors still go through log_message

    def log_message(self, format, *args):
        logger.debug(f"HTTP: {self.address_string()} {format % args}")  # client errors, idle timeouts


class HttpSource:
    """Receives messages via HTTP POST; the URL path is the topic: POST /plant1/washer/42 -> 'plant1/washer/42'."""

    def __init__(self, source_id: str, config: dict, emit: Emit):
        self.address = (config.get("host", "0.0.0.0"), config.get("port", 8000))
        self.server = _Server(self.address, _Handler)  # binds now: a busy port fails at startup
        self.server.source_id, self.server.emit = source_id, emit

    def start(self) -> None:
        threading.Thread(target=self.server.serve_forever, name="http-source", daemon=True).start()
        logger.success(f"HTTP: listening on {self.address[0]}:{self.address[1]}")

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class OpcUaSource:
    """Subscribes to data changes of `nodes_to_subscribe` on an OPC UA server.

    Runs its own asyncio loop in a thread. A lost connection (asyncua watchdog via check_connection)
    or a bad subscription status ends the session; it is re-established after 5 s.
    """

    def __init__(self, source_id: str, config: dict, emit: Emit):
        self.source_id, self.emit = source_id, emit
        self.url = config["server_url"]
        self.node_ids = config.get("nodes_to_subscribe") or []
        if not self.node_ids:
            raise ValueError("opcua: 'nodes_to_subscribe' is empty")
        self.publishing_interval = config.get("publishing_interval_ms", 500)
        self.queue_size = config.get("queue_size", 0)  # 0 = server default (usually 1: latest value per interval)
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="opcua-source", daemon=True)
        self._lost: asyncio.Event | None = None

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=10)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                asyncio.run(self._session())
            except Exception as e:
                logger.warning(f"OPC-UA: session with {self.url} ended: {e!r}. Reconnecting in 5 s...")
            self._stop.wait(5)

    async def _session(self) -> None:
        from asyncua import Client, ua

        self._lost = asyncio.Event()
        async with Client(self.url) as client:
            subscription = await client.create_subscription(self.publishing_interval, self)
            nodes = [client.get_node(node_id) for node_id in self.node_ids]
            results = await subscription.subscribe_data_change(nodes, queuesize=self.queue_size)
            failed = [n for n, r in zip(self.node_ids, results, strict=True) if isinstance(r, ua.StatusCode)]
            if failed:
                logger.error(f"OPC-UA: could not subscribe to {failed}")
            logger.success(f"OPC-UA: connected to {self.url}, subscribed to {len(nodes) - len(failed)} nodes")
            while not self._stop.is_set() and not self._lost.is_set():
                await asyncio.sleep(0.5)
                await client.check_connection()  # raises if asyncua's watchdog saw the server go away
        if self._lost.is_set():
            raise ConnectionError("subscription reported a bad status")

    # asyncua subscription callbacks, called on the session's event loop
    def datachange_notification(self, node, val, data) -> None:
        value = data.monitored_item.Value
        self.emit(
            Message(
                self.source_id,
                node.nodeid.to_string(),
                opcua_json(val),
                value.SourceTimestamp or value.ServerTimestamp or datetime.now(timezone.utc),
                {"quality": value.StatusCode.name},
            )
        )

    def status_change_notification(self, status) -> None:
        if status.Status.is_bad():
            logger.error(f"OPC-UA: subscription status {status.Status}, reconnecting.")
            self._lost.set()
