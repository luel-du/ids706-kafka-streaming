"""Producer: Wikipedia edits -> Kafka.

Reads Wikimedia's live feed of recent changes, keeps the edits made on
Wikipedia and writes each one to the Kafka topic as JSON. Runs until stopped
and reconnects when the feed drops.

    python producer.py
"""

import json
import logging
import signal
import time

import requests
from confluent_kafka import Producer

from wikistream import config
from wikistream.events import to_event

logging.basicConfig(level=logging.INFO, format="%(asctime)s producer  %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("producer")

REPORT_EVERY_SECONDS = 10

stopping = False


def stop(*_):
    global stopping
    stopping = True


def read_changes(last_id):
    """Yield (position, change) from the live feed until the connection ends.

    The feed is a server-sent event stream: one change per "data:" line, each
    preceded by an "id:" line giving its position. Sending the last position
    back on reconnect resumes the feed from there.
    """
    headers = {"User-Agent": config.USER_AGENT, "Accept": "text/event-stream"}
    if last_id:
        headers["Last-Event-ID"] = last_id

    # 10 s to connect; reconnect if the feed is silent for 60 s.
    with requests.get(config.STREAM_URL, headers=headers, stream=True, timeout=(10, 60)) as response:
        response.raise_for_status()
        response.encoding = "utf-8"
        for line in response.iter_lines(decode_unicode=True):
            if line.startswith("id: "):
                last_id = line[4:]
            elif line.startswith("data: "):
                try:
                    yield last_id, json.loads(line[6:])
                except json.JSONDecodeError:
                    continue  # truncated line


def report_failure(error, message):
    """Delivery callback: log failures."""
    if error is not None:
        log.error("not delivered: %s", error)


def main():
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    producer = Producer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "client.id": "wiki-producer",
            # Batch events for up to 50 ms.
            "linger.ms": 50,
            # Every write is acknowledged and retries cannot duplicate it.
            "enable.idempotence": True,
        }
    )
    log.info("writing Wikipedia edits to topic '%s' on %s", config.EDITS_TOPIC, config.KAFKA_BOOTSTRAP_SERVERS)

    sent = 0
    sent_at_last_report = 0
    last_report = time.monotonic()
    last_id = None
    wait = 1

    while not stopping:
        try:
            for last_id, change in read_changes(last_id):
                event = to_event(change)
                if event is not None:
                    # Key = language: edits of one Wikipedia share a partition
                    # and stay in order.
                    producer.produce(
                        config.EDITS_TOPIC,
                        key=event["language"],
                        value=json.dumps(event),
                        on_delivery=report_failure,
                    )
                    sent += 1
                    wait = 1
                producer.poll(0)  # serve delivery callbacks

                now = time.monotonic()
                if now - last_report >= REPORT_EVERY_SECONDS:
                    rate = (sent - sent_at_last_report) / (now - last_report)
                    log.info("%s events sent (%.1f a second)", f"{sent:,}", rate)
                    sent_at_last_report, last_report = sent, now
                if stopping:
                    break
            else:
                log.info("the feed closed the connection; reconnecting")
                time.sleep(1)
        except requests.RequestException as error:
            log.warning("feed problem (%s); reconnecting in %s s", type(error).__name__, wait)
            time.sleep(wait)
            wait = min(wait * 2, 30)

    producer.flush(10)
    log.info("stopped after %s events", f"{sent:,}")


if __name__ == "__main__":
    main()
