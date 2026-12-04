import urllib.request
from urllib.error import HTTPError

from loguru import logger
from tenacity import (
    RetryError,
    Retrying,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

from src.core.message import Message
from src.destinations.interfaces import IDestination


def _is_retryable(e: BaseException) -> bool:
    """Client errors (4xx) will fail the same way again, everything else is retried."""
    return not (isinstance(e, HTTPError) and e.code < 500)


class HttpDestination(IDestination):
    """
    Sends every message body to an HTTP endpoint. The source topic is passed in the 'X-Topic' header.
    """

    def __init__(self, config: dict):
        self.url = config["url"]
        self.method = config.get("method", "POST")
        self.headers = config.get("headers", {"Content-Type": "application/json"})
        self.retrier = Retrying(
            stop=stop_after_attempt(config.get("retry_attempts", 5)),
            wait=wait_exponential(multiplier=1, min=2, max=10),
            retry=retry_if_exception(_is_retryable),
        )

    def connect(self) -> bool:
        # no reachability check
        return True

    def _send(self, message: Message):
        request = urllib.request.Request(
            self.url,
            data=message.payload,
            method=self.method,
            headers={**self.headers, "X-Topic": message.topic},
        )
        with urllib.request.urlopen(request, timeout=10) as response:
            logger.success(
                f"Message from topic '{message.topic}' sent to {self.url} ({response.status})."
            )

    def publish(self, message: Message) -> None:
        try:
            self.retrier(self._send, message)
        except (RetryError, HTTPError) as e:
            logger.error(
                f"Message from topic '{message.topic}' could not be sent to {self.url}. Error: {e}. Message lost."
            )

    def stop(self) -> None:
        logger.info("HTTP destination: Stopped.")
