import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from multiprocessing import Queue
from multiprocessing.synchronize import Event

from loguru import logger

from src.core.message import Message
from src.sources.interfaces import ISource

MAX_BODY_BYTES = 5 * 1024 * 1024  # fixed 5 MB cap


class HttpSource(ISource):
    """
    Message source that receives data via HTTP POST. The URL path is the topic:
    POST /plant1/washer/42 -> topic 'plant1/washer/42'.
    """

    def __init__(self, config: dict):
        self.config = config

    def run(self, message_queue: Queue, stop_event: Event) -> None:
        """Main process loop for the HTTP source."""
        source_id = self.config["id"]

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                topic = self.path.split("?")[0].strip("/")
                length = int(self.headers.get("Content-Length") or 0)
                if not topic:
                    return self.send_error(400, "URL path (topic) is missing")
                if length > MAX_BODY_BYTES:
                    return self.send_error(413, "Body too large")

                message_queue.put(
                    Message(
                        source_id=source_id,
                        topic=topic,
                        payload=self.rfile.read(length),
                    )
                )
                self.send_response(202)
                self.end_headers()

            def log_message(self, format, *args):
                logger.debug(f"HTTP: {self.address_string()} {format % args}")

        host = self.config.get("host", "0.0.0.0")
        port = self.config.get("port", 8000)
        with ThreadingHTTPServer((host, port), Handler) as server:
            threading.Thread(target=server.serve_forever, daemon=True).start()
            logger.info(f"HTTP source is listening on {host}:{port}.")
            stop_event.wait()
            server.shutdown()

        logger.info("HTTP source has stopped.")
