"""Stream processor: totals per minute and language.

Reads the topic in its own consumer group, aggregates events per minute and
language as they arrive, and keeps the table wiki.edits_per_minute up to date.

    python processor.py
"""

import json
import logging
import signal
import time

from confluent_kafka import Consumer

from wikistream import config, db
from wikistream.events import is_complete
from wikistream.windows import MinuteTotals

logging.basicConfig(level=logging.INFO, format="%(asctime)s processor  %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("processor")

REPORT_EVERY_SECONDS = 10

# Add the new amounts to the row for that minute and language, creating it if needed.
ADD_TO_TOTALS = """
    INSERT INTO wiki.edits_per_minute AS t
        (minute, language, edits, new_pages, bot_edits, bytes_added, bytes_removed)
    VALUES
        (%(minute)s, %(language)s, %(edits)s, %(new_pages)s, %(bot_edits)s, %(bytes_added)s, %(bytes_removed)s)
    ON CONFLICT (minute, language) DO UPDATE SET
        edits         = t.edits         + EXCLUDED.edits,
        new_pages     = t.new_pages     + EXCLUDED.new_pages,
        bot_edits     = t.bot_edits     + EXCLUDED.bot_edits,
        bytes_added   = t.bytes_added   + EXCLUDED.bytes_added,
        bytes_removed = t.bytes_removed + EXCLUDED.bytes_removed,
        updated_at    = now()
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

    consumer = Consumer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "group.id": config.PROCESSOR_GROUP,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([config.EDITS_TOPIC])
    log.info("group '%s' reading topic '%s'", config.PROCESSOR_GROUP, config.EDITS_TOPIC)

    totals = MinuteTotals()
    processed = 0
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
                    totals.add(event)
                    processed += 1

            rows = totals.take()
            if rows:
                with conn.transaction():
                    conn.cursor().executemany(ADD_TO_TOTALS, rows)
            if messages:
                # Totals are saved: commit the offsets.
                consumer.commit(asynchronous=False)

            now = time.monotonic()
            if now - last_report >= REPORT_EVERY_SECONDS:
                log.info("%s events added to the per-minute totals", f"{processed:,}")
                last_report = now
    finally:
        consumer.close()
        conn.close()
        log.info("stopped after %s events", f"{processed:,}")


if __name__ == "__main__":
    main()
