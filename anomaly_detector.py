"""Anomaly detector: unusual minutes of editing activity.

Reads the topic in its own consumer group, counts edits per minute and
language, and scores every complete minute with a forecasting model. The
forecast, the expected range and the verdict go to wiki.activity_scores.

    python anomaly_detector.py
"""

import json
import logging
import signal
import time

from confluent_kafka import Consumer

from wikistream import config, db
from wikistream.anomaly import ALL, ActivityModel
from wikistream.events import is_complete
from wikistream.windows import CompleteMinutes

logging.basicConfig(level=logging.INFO, format="%(asctime)s detector  %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("detector")

REPORT_EVERY_SECONDS = 10

# A minute is scored once; a redelivered one is ignored.
INSERT = """
    INSERT INTO wiki.activity_scores
        (minute, series, edits, bot_edits, expected, expected_low, expected_high, deviation, kind)
    VALUES
        (%(minute)s, %(series)s, %(edits)s, %(bot_edits)s, %(expected)s, %(expected_low)s,
         %(expected_high)s, %(deviation)s, %(kind)s)
    ON CONFLICT (minute, series) DO NOTHING
"""

stopping = False


def stop(*_):
    global stopping
    stopping = True


def main():
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    conn = db.connect()
    db.ensure_schema(conn)

    windows = CompleteMinutes()
    model = ActivityModel()

    consumer = Consumer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "group.id": config.DETECTOR_GROUP,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe(
        [config.EDITS_TOPIC],
        on_assign=lambda _, partitions: windows.assign(partition.partition for partition in partitions),
    )
    log.info("group '%s' reading topic '%s'", config.DETECTOR_GROUP, config.EDITS_TOPIC)

    read = minutes = unusual = 0
    last_report = time.monotonic()

    try:
        while not stopping:
            messages = consumer.consume(num_messages=500, timeout=1.0)
            for message in messages:
                if message.error():
                    log.warning("kafka: %s", message.error())
                    continue
                try:
                    event = json.loads(message.value())
                except (TypeError, ValueError):
                    continue
                if is_complete(event):
                    windows.add(message.partition(), event)
                    read += 1

            rows = []
            for minute, counts, whole in windows.take():
                if not whole:
                    # A gap in the stream: earlier forecasts no longer apply.
                    model.reset()
                    continue
                scored = model.score(minute, counts)
                rows += scored
                minutes += 1
                for row in scored:
                    if row["kind"] != "normal":
                        unusual += 1
                        log.info(
                            "%s %s in %s: %s edits, expected %.0f",
                            f"{minute:%H:%M}",
                            row["kind"],
                            "all languages" if row["series"] == ALL else row["series"],
                            row["edits"],
                            row["expected"],
                        )
            if rows:
                with conn.transaction():
                    conn.cursor().executemany(INSERT, rows)
            if messages:
                # Scores are saved: commit the offsets.
                consumer.commit(asynchronous=False)

            now = time.monotonic()
            if now - last_report >= REPORT_EVERY_SECONDS:
                log.info(
                    "%s events read, %s minutes processed, %s unusual, %s late",
                    f"{read:,}", f"{minutes:,}", f"{unusual:,}", f"{windows.late:,}",
                )  # fmt: skip
                last_report = now
    finally:
        consumer.close()
        conn.close()
        log.info("stopped after %s events", f"{read:,}")


if __name__ == "__main__":
    main()
