"""Unit + local integration tests (no Docker needed)."""

import asyncio
import http.client
import socket
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pulsar
import pytest
from asyncua import ua

from src import destinations as dest_mod
from src.core import Message
from src.destinations import HttpDestination, PulsarDestination, pulsar_topic
from src.main import ConfigError, build_pipelines, fan_out, load_config, run
from src.sources import MAX_BODY_BYTES, HttpSource, OpcUaSource, opcua_json


def wait_for(pred, timeout=15.0):
    end = time.time() + timeout
    while time.time() < end:
        if pred():
            return True
        threading.Event().wait(0.02)  # not time.sleep: tests stub it out
    return False


def port_open(port):
    with socket.socket() as s:
        return s.connect_ex(("127.0.0.1", port)) == 0


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


# --------------------------------------------------------------------------- config / wiring
def test_pulsar_topic_mapping():
    assert pulsar_topic("plant1/washer#42") == "persistent://public/default/plant1-washer-42"
    assert pulsar_topic("ns=3;i=1001") == "persistent://public/default/ns-3-i-1001"


def test_pulsar_namespace_is_configurable():
    client = FakeClient()
    d = PulsarDestination({"service_url": "pulsar://x", "tenant": "plant", "namespace": "raw"})
    d.client = client
    d.publish(Message("mqtt", "a/b", b"x"))
    assert list(client.producers) == ["persistent://plant/raw/a-b"]


def test_build_pipelines():
    config = {
        "sources": {
            "mqtt_a": {"enabled": True, "type": "mqtt"},
            "http": {"enabled": True},
            "opcua": {"enabled": False},
        },
        "destinations": {"pulsar": {"enabled": True}, "sink": {"enabled": True, "type": "http"}},
        "pipelines": [
            {"source": "mqtt_a", "destination": "pulsar"},
            {"source": "mqtt_a", "destination": "pulsar"},  # duplicate: must not double-publish
            {"source": "mqtt_a", "destination": "sink"},
            {"source": "opcua", "destination": "pulsar"},  # disabled source: skipped
        ],
    }
    pipelines, destinations = build_pipelines(config)
    assert [(p.source, p.source_cls.__name__, p.destinations) for p in pipelines] == [
        ("mqtt_a", "MqttSource", ["pulsar", "sink"])
    ]
    assert {name: cls.__name__ for name, (cls, _) in destinations.items()} == {
        "pulsar": "PulsarDestination",
        "sink": "HttpDestination",
    }


@pytest.mark.parametrize(
    "config",
    [
        {"sources": {"kafka": {"enabled": True}}},  # unknown type
        {"sources": {"http": {"enabled": True}}, "destinations": {"pulsar": {"enabled": True}}},  # no pipelines
        {},
    ],
)
def test_build_pipelines_rejects_bad_config(config):
    with pytest.raises(ConfigError):
        build_pipelines(config)


def test_load_config(tmp_path):
    (tmp_path / "empty.yaml").write_text("")
    (tmp_path / "list.yaml").write_text("- a\n")
    (tmp_path / "bad.yaml").write_text("a: [\n")
    assert load_config(tmp_path / "empty.yaml") == {}
    for name in ("list.yaml", "bad.yaml", "missing.yaml"):
        with pytest.raises(ConfigError):
            load_config(tmp_path / name)


def test_fan_out_isolates_failing_destination():
    got = []

    class Boom:
        def publish(self, m):
            raise RuntimeError("down")

    class Ok:
        def publish(self, m):
            got.append(m)

    fan_out([Boom(), Ok()])(Message("s", "t", b"x"))
    assert len(got) == 1


# --------------------------------------------------------------------------- HTTP source
@pytest.fixture
def http_source():
    got = []
    source = HttpSource("http", {"host": "127.0.0.1", "port": 0}, got.append)
    source.start()
    yield source.server.server_address[1], got
    source.stop()


def raw(port, data: bytes, shutdown_write=False) -> str:
    with socket.create_connection(("127.0.0.1", port), timeout=5) as s:
        s.sendall(data)
        if shutdown_write:
            s.shutdown(socket.SHUT_WR)
        return s.recv(4096).split(b"\r\n", 1)[0].decode()


def test_http_source_accepts_and_keeps_alive(http_source):
    port, got = http_source
    conn = http.client.HTTPConnection("127.0.0.1", port)
    for body in (b'{"a":1}', b'{"a":2}'):  # two requests on one connection
        conn.request("POST", "/plant%201/washer/?x=1", body)
        response = conn.getresponse()
        assert response.status == 202 and response.read() == b""
    assert [(m.source_id, m.topic, m.payload) for m in got] == [
        ("http", "plant 1/washer", b'{"a":1}'),
        ("http", "plant 1/washer", b'{"a":2}'),
    ]


@pytest.mark.parametrize(
    "request_bytes,status",
    [
        (b"POST / HTTP/1.1\r\nContent-Length: 1\r\n\r\nx", "400"),  # no topic
        (b"POST /t HTTP/1.1\r\n\r\n", "411"),  # no length
        (b"POST /t HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nx\r\n0\r\n\r\n", "411"),
        (b"POST /t HTTP/1.1\r\nContent-Length: -5\r\n\r\n", "400"),
        (b"POST /t HTTP/1.1\r\nContent-Length: abc\r\n\r\n", "400"),
        (b"POST /t HTTP/1.1\r\nContent-Length: \xb2\r\n\r\n", "400"),  # latin-1 superscript two: isdigit() is True
        (b"POST /t HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\nxx", "400"),
        (b"POST /t HTTP/1.1\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nx\r\n0\r\n\r\n", "411"),
        (f"POST /t HTTP/1.1\r\nContent-Length: {MAX_BODY_BYTES + 1}\r\n\r\n".encode(), "413"),
        (b"GET /t HTTP/1.1\r\n\r\n", "501"),
    ],
)
def test_http_source_rejects(http_source, request_bytes, status):
    port, got = http_source
    assert status in raw(port, request_bytes)
    assert got == []


def test_http_source_rejects_truncated_body(http_source):
    port, got = http_source
    assert "400" in raw(port, b"POST /t HTTP/1.1\r\nContent-Length: 10\r\n\r\nabc", shutdown_write=True)
    assert got == []


def test_http_source_busy_port_fails_at_startup(http_source):
    port, _ = http_source
    with pytest.raises(OSError):
        HttpSource("http", {"host": "127.0.0.1", "port": port}, print)


# --------------------------------------------------------------------------- HTTP destination
class Sink:
    """HTTP/1.1 sink answering with scripted status codes (then 200)."""

    def __init__(self, statuses=(), port=0, drop_after_response=False):
        self.statuses, self.bodies, self.headers, self.connections = list(statuses), [], [], set()
        sink = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self):
                sink.connections.add(self.client_address)
                sink.bodies.append(self.rfile.read(int(self.headers["Content-Length"])))
                sink.headers.append(dict(self.headers))
                self.send_response(sink.statuses.pop(0) if sink.statuses else 200)
                self.send_header("Content-Length", "0")
                self.end_headers()
                if drop_after_response:  # advertise keep-alive, then drop it (like an idle timeout)
                    self.connection.shutdown(socket.SHUT_RDWR)
                    self.close_connection = True

            def log_message(self, *a):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", port), H)
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def sleeps(monkeypatch):
    calls = []
    monkeypatch.setattr(dest_mod.time, "sleep", calls.append)
    return calls


def make_http_dest(port, **cfg):
    d = HttpDestination({"url": f"http://127.0.0.1:{port}/ingest?k=v", **cfg})
    d.connect()
    return d


def test_http_destination_in_order_on_one_connection(sleeps):
    sink = Sink()
    d = make_http_dest(sink.port)
    for i in range(20):
        d.publish(Message("s", f"t/{i}", str(i).encode()))
    d.stop()
    assert sink.bodies == [str(i).encode() for i in range(20)]
    assert sink.headers[3]["X-Topic"] == "t/3" and sink.headers[0]["Content-Type"] == "application/json"
    assert len(sink.connections) == 1 and sleeps == []
    sink.close()


def test_http_destination_retries_5xx_not_4xx(sleeps):
    sink = Sink([503, 500, 200, 404])
    d = make_http_dest(sink.port)
    d.publish(Message("s", "a", b"1"))  # 503, 500, then 200
    d.publish(Message("s", "b", b"2"))  # 404: dropped, not retried
    d.stop()
    assert sink.bodies == [b"1", b"1", b"1", b"2"]
    assert sleeps == [2, 2]
    sink.close()


def test_http_destination_survives_unsendable_topics(sleeps):
    sink = Sink()
    d = make_http_dest(sink.port, retry_attempts=0)
    d.publish(Message("s", "a\nb", b"injection"))  # illegal header value: dropped, the worker survives
    d.publish(Message("s", "plant/温度", b"utf8"))  # not latin-1: sent as UTF-8 bytes
    d.stop()
    assert sink.bodies == [b"utf8"]
    assert sink.headers[0]["X-Topic"].encode("latin-1").decode() == "plant/温度"
    sink.close()


def test_http_destination_stop_does_not_hang_when_endpoint_down(sleeps):
    d = HttpDestination({"url": f"http://127.0.0.1:{free_port()}/", "queue_size": 1, "retry_attempts": 1})
    d.connect()
    d.publish(Message("s", "a", b"1"))
    d.publish(Message("s", "a", b"2"))
    started = time.monotonic()
    d.stop(timeout=0.5)
    assert time.monotonic() - started < 3
    d._queue.put(None)  # the timed-out stop() could not enqueue it
    d._thread.join(30)  # let the retrying worker finish so its sleeps do not leak into the next test


def test_http_destination_gives_up_after_attempts(sleeps):
    d = make_http_dest(free_port(), retry_attempts=3)  # nobody listening
    d.publish(Message("s", "a", b"1"))
    d.stop()
    assert sleeps == [2, 2]


def test_http_destination_recovers_stale_keepalive_without_backoff(sleeps):
    sink = Sink(drop_after_response=True)
    d = make_http_dest(sink.port)
    d.publish(Message("s", "a", b"1"))
    assert wait_for(lambda: sink.bodies)
    threading.Event().wait(0.2)  # let the drop land before the next request reuses the connection
    d.publish(Message("s", "a", b"2"))
    d.stop()
    assert sink.bodies == [b"1", b"2"] and len(sink.connections) == 2 and sleeps == []
    sink.close()


# --------------------------------------------------------------------------- Pulsar destination (fake client)
class FakeProducer:
    def __init__(self, topic, result=pulsar.Result.Ok):
        self._topic, self.result, self.sent = topic, result, []

    def send_async(self, payload, callback, **kw):
        self.sent.append((payload, kw))
        callback(self.result, None)

    def topic(self):
        return self._topic

    def flush(self):
        pass

    def close(self):
        pass


class FakeClient:
    def __init__(self, fail_create=False, result=pulsar.Result.Ok):
        self.fail_create, self.result, self.producers = fail_create, result, {}

    def create_producer(self, topic, **kw):
        if self.fail_create and "dlq" not in topic:
            raise pulsar.Timeout("boom")
        result = pulsar.Result.Ok if "dlq" in topic else self.result
        return self.producers.setdefault(topic, FakeProducer(topic, result))

    def close(self):
        pass


def make_pulsar(client):
    d = PulsarDestination({"service_url": "pulsar://x", "publishing": {"dlq_topic": "persistent://public/default/dlq"}})
    d.client = client
    d.dlq = client.create_producer(d.dlq_topic)
    return d


def test_pulsar_publish_properties_and_timestamp():
    client = FakeClient()
    d = make_pulsar(client)
    ts = datetime(2026, 1, 1, tzinfo=timezone.utc)
    d.publish(Message("opcua", "ns=2;i=7", b"42", ts, {"quality": "Good"}))
    payload, kw = client.producers["persistent://public/default/ns-2-i-7"].sent[0]
    assert payload == b"42"
    assert kw["properties"] == {"quality": "Good", "source_id": "opcua", "source_topic": "ns=2;i=7"}
    assert kw["event_timestamp"] == int(ts.timestamp() * 1000)
    assert client.producers[d.dlq_topic].sent == []


@pytest.mark.parametrize("client", [FakeClient(result=pulsar.Result.Timeout), FakeClient(fail_create=True)])
def test_pulsar_failures_go_to_dlq(client):
    d = make_pulsar(client)
    d.publish(Message("mqtt", "a/b", b"x"))
    payload, kw = client.producers[d.dlq_topic].sent[0]
    assert payload == b"x"
    assert kw["properties"]["original_topic"] == "a/b" and kw["properties"]["original_source"] == "mqtt"


# --------------------------------------------------------------------------- OPC UA (in-process server)
class OpcServer:
    def __init__(self, port):
        self.port, self.loop = port, asyncio.new_event_loop()
        self.ready, self.var = threading.Event(), None
        threading.Thread(target=self.loop.run_forever, daemon=True).start()
        asyncio.run_coroutine_threadsafe(self._start(), self.loop).result(30)

    async def _start(self):
        from asyncua import Server, ua

        self.server = Server()
        await self.server.init()
        self.server.set_endpoint(f"opc.tcp://127.0.0.1:{self.port}/test")
        idx = await self.server.register_namespace("test")
        obj = await self.server.nodes.objects.add_object(idx, "T")
        self.var = await obj.add_variable(ua.NodeId(1001, idx), "v", 0)
        await self.server.start()

    def write(self, value):
        asyncio.run_coroutine_threadsafe(self.var.write_value(value), self.loop).result(10)

    def stop(self):
        asyncio.run_coroutine_threadsafe(self.server.stop(), self.loop).result(10)
        self.loop.call_soon_threadsafe(self.loop.stop)


def test_opcua_source_subscribes_and_reconnects():
    port, got = free_port(), []
    server = OpcServer(port)
    source = OpcUaSource(
        "opcua",
        {
            "server_url": f"opc.tcp://127.0.0.1:{port}/test",
            "nodes_to_subscribe": ["ns=2;i=1001"],
            "publishing_interval_ms": 50,
        },
        got.append,
    )
    source.start()
    try:
        assert wait_for(lambda: got)  # initial value notification
        server.write(42)
        assert wait_for(lambda: got[-1].payload == b"42")
        m = got[-1]
        assert (m.source_id, m.topic, m.metadata) == ("opcua", "ns=2;i=1001", {"quality": "Good"})
        assert m.timestamp.tzinfo is not None

        server.stop()  # connection lost -> session ends -> reconnect loop
        server = OpcServer(port)
        server.write(7)
        assert wait_for(lambda: got[-1].payload == b"7", timeout=30)
    finally:
        source.stop()
        server.stop()


def test_opcua_delivers_every_change_once_in_order():
    port, got = free_port(), []
    server = OpcServer(port)
    url = f"opc.tcp://127.0.0.1:{port}/test"
    cfg = {"server_url": url, "nodes_to_subscribe": ["ns=2;i=1001"], "publishing_interval_ms": 50, "queue_size": 100}
    source = OpcUaSource("opcua", cfg, got.append)
    source.start()
    try:
        assert wait_for(lambda: got)
        threading.Event().wait(0.5)
        got.clear()
        for i in range(1, 31):
            server.write(i)
        assert wait_for(lambda: len(got) >= 30)
        threading.Event().wait(0.5)  # anything extra (duplicates) would arrive now
        assert [int(m.payload) for m in got] == list(range(1, 31))
    finally:
        source.stop()
        server.stop()


@pytest.mark.parametrize(
    "value,expected",
    [
        (True, b"true"),
        (None, b"null"),
        (42, b"42"),
        (1.5, b"1.5"),
        ("text", b'"text"'),
        ([1, 2], b"[1,2]"),
        (b"\x00\xff", b'"AP8="'),
        (datetime(2026, 1, 1, tzinfo=timezone.utc), b'"2026-01-01T00:00:00+00:00"'),
        (ua.Range(1.0, 2.0), b'{"Low":1.0,"High":2.0}'),
        ([ua.LocalizedText("hi", "en")], b'[{"Encoding":0,"Locale":"en","Text":"hi"}]'),
        (float("nan"), b'"nan"'),  # not JSON as a number
    ],
)
def test_opcua_values_are_json(value, expected):
    assert opcua_json(value) == expected


def test_opcua_requires_nodes():
    with pytest.raises(ValueError):
        OpcUaSource("opcua", {"server_url": "opc.tcp://x"}, print)


# --------------------------------------------------------------------------- lifecycle
def test_run_drains_destinations_on_stop(sleeps):
    sink, port = Sink(), free_port()
    config = {
        "sources": {"http": {"enabled": True, "host": "127.0.0.1", "port": port}},
        "destinations": {"out": {"enabled": True, "type": "http", "url": f"http://127.0.0.1:{sink.port}/"}},
        "pipelines": [{"source": "http", "destination": "out"}],
    }
    stop = threading.Event()
    t = threading.Thread(target=run, args=(config, stop))
    t.start()
    assert wait_for(lambda: port_open(port))
    conn = http.client.HTTPConnection("127.0.0.1", port)
    for i in range(200):
        conn.request("POST", "/t", str(i).encode())
        assert conn.getresponse().read() == b""
    stop.set()  # every accepted (202) message must still be delivered
    t.join(15)
    assert sink.bodies == [str(i).encode() for i in range(200)]
    sink.close()
