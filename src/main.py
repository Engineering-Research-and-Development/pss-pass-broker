"""PSS-Pass-Broker: forwards messages from MQTT / OPC UA / HTTP sources to Pulsar / HTTP destinations."""

import argparse
import signal
import sys
import threading
from typing import NamedTuple

import yaml
from loguru import logger

from src.core import Destination, Emit, Message, Source
from src.destinations import HttpDestination, PulsarDestination
from src.sources import HttpSource, MqttSource, OpcUaSource

SOURCES = {"mqtt": MqttSource, "opcua": OpcUaSource, "http": HttpSource}
DESTINATIONS = {"pulsar": PulsarDestination, "http": HttpDestination}


class ConfigError(Exception):
    pass


class Pipeline(NamedTuple):
    source: str
    source_cls: type[Source]
    source_config: dict
    destinations: list[str]


def load_config(path: str) -> dict:
    try:
        with open(path) as f:
            config = yaml.safe_load(f) or {}
    except (OSError, yaml.YAMLError) as e:
        raise ConfigError(f"Cannot read config '{path}': {e}") from e
    if not isinstance(config, dict):
        raise ConfigError(f"Config '{path}' must be a YAML mapping")
    return config


def _enabled(config: dict, section: str, registry: dict) -> dict[str, tuple[type, dict]]:
    """name -> (class, config) of the enabled entries of a section; the `type` key defaults to the name."""
    out = {}
    for name, cfg in (config.get(section) or {}).items():
        if not (cfg or {}).get("enabled"):
            continue
        kind = cfg.get("type", name)
        if kind not in registry:
            raise ConfigError(f"Unknown type '{kind}' for '{section}.{name}'. Known: {', '.join(registry)}")
        out[name] = (registry[kind], cfg)
    return out


def build_pipelines(config: dict) -> tuple[list[Pipeline], dict[str, tuple[type[Destination], dict]]]:
    """The valid pipelines (one per source) and the destinations they use: name -> (class, config)."""
    sources = _enabled(config, "sources", SOURCES)
    destinations = _enabled(config, "destinations", DESTINATIONS)
    routes: dict[str, dict[str, None]] = {}  # dict as an ordered set: a repeated pipeline must not double-publish
    for p in config.get("pipelines") or []:
        src, dst = p.get("source"), p.get("destination")
        if src in sources and dst in destinations:
            routes.setdefault(src, {})[dst] = None
            logger.info(f"Pipeline configured: {src} -> {dst}")
        else:
            logger.warning(f"Skipping pipeline '{p.get('name', 'unnamed')}': '{src}' or '{dst}' is not enabled.")
    if not routes:
        raise ConfigError("No valid pipelines configured.")
    pipelines = [Pipeline(src, *sources[src], list(dsts)) for src, dsts in routes.items()]
    used = {d: destinations[d] for p in pipelines for d in p.destinations}
    return pipelines, used


def fan_out(destinations: list[Destination]) -> Emit:
    def emit(message: Message) -> None:
        logger.debug("{}: '{}' ({} bytes)", message.source_id, message.topic, len(message.payload))
        for destination in destinations:
            try:
                destination.publish(message)
            except Exception:
                logger.exception(f"Error forwarding message from '{message.topic}' to {type(destination).__name__}.")

    return emit


def run(config: dict, stop: threading.Event) -> None:
    pipelines, destination_specs = build_pipelines(config)
    destinations: dict[str, Destination] = {name: cls(cfg) for name, (cls, cfg) in destination_specs.items()}

    sources: list[Source] = []
    try:
        for destination in destinations.values():
            destination.connect()
        for p in pipelines:
            source = p.source_cls(p.source, p.source_config, fan_out([destinations[d] for d in p.destinations]))
            source.start()
            sources.append(source)
        logger.success("Broker is running.")
        while not stop.wait(0.5):  # timeout keeps Ctrl+C responsive on Windows
            pass
    finally:
        logger.info("Shutting down: stopping sources, then flushing destinations...")
        for source in sources:
            source.stop()
        for destination in destinations.values():
            destination.stop()
        logger.success("Broker shut down.")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="PSS-Pass-Broker", formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )
    parser.add_argument("--config", default="src/config.yaml", metavar="FILE", help="YAML config file")
    args = parser.parse_args(argv)

    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    try:
        config = load_config(args.config)
        logger.remove()
        logger.add(sys.stderr, level=str((config.get("logging") or {}).get("level", "INFO")).upper())
        run(config, stop)
    except ConfigError as e:
        logger.critical(str(e))
        return 1
    except KeyError as e:
        logger.critical(f"Missing required config key: {e}")
        return 1
    except Exception:
        logger.exception("Broker failed.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
