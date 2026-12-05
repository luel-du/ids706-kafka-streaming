"""Database consumer: Kafka -> PostgreSQL.

Reads the topic in its own consumer group and inserts every event into the
table wiki.edits.

    python db_consumer.py
"""

import json
import logging
import signal
import time

import psycopg
from confluent_kafka import Consumer

from wikistream import config, db
from wikistream.events import is_complete

logging.basicConfig(level=logging.INFO, format="%(asctime)s db-consumer  %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("db-consumer")

REPORT_EVERY_SECONDS = 10
CLEAN_UP_EVERY_SECONDS = 600

# ON CONFLICT DO NOTHING makes a redelivered event a no-op.
INSERT = """
    INSERT INTO wiki.edits
        (event_id, event_time, language, change_type, namespace, title,
         editor_type, is_minor, bytes_before, bytes_after, bytes_changed)
    VALUES
        (%(event_id)s, %(event_time)s, %(language)s, %(change_type)s, %(namespace)s, %(title)s,
         %(editor_type)s, %(is_minor)s, %(bytes_before)s, %(bytes_after)s, %(bytes_changed)s)
    ON CONFLICT (event_id) DO NOTHING
"""

stopping = False


def stop(*_):
    global stopping
    stopping = True


def decode(message):
    """The event in a Kafka message, or None if it is not a complete event."""
    try:
        event = json.loads(message.value())
    except (TypeError, ValueError):
        return None
    return event if is_complete(event) else None


def store(conn, events):
    """Insert a batch of events in one transaction."""
    try:
        with conn.transaction():
            conn.cursor().executemany(INSERT, events)
    except (psycopg.DataError, psycopg.IntegrityError) as error:
        # One bad event must not block the stream: store the rest one by one.
        log.warning("a batch was rejected (%s); storing its events one by one", type(error).__name__)
        for event in events:
            try:
                with conn.transaction():
                    conn.execute(INSERT, event)
            except (psycopg.DataError, psycopg.IntegrityError):
                log.warning("skipped event %s", event.get("event_id"))


def main():
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    conn = db.connect()
    db.ensure_schema(conn)

    consumer = Consumer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "group.id": config.DB_WRITER_GROUP,
            # A new group starts from the oldest event still in the topic.
            "auto.offset.reset": "earliest",
            # Offsets are committed manually, after the rows are saved.
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([config.EDITS_TOPIC])
    log.info("group '%s' reading topic '%s'", config.DB_WRITER_GROUP, config.EDITS_TOPIC)

    stored = 0
    last_report = last_clean_up = time.monotonic()

    try:
        while not stopping:
            # Up to 500 events, or whatever arrived within one second.
            messages = consumer.consume(num_messages=500, timeout=1.0)
            events = []
            for message in messages:
                if message.error():
                    log.warning("kafka: %s", message.error())
                    continue
                event = decode(message)
                if event is not None:
                    events.append(event)

            if events:
                store(conn, events)
                stored += len(events)
            if messages:
                # Rows are saved: commit the offsets.
                consumer.commit(asynchronous=False)

            now = time.monotonic()
            if now - last_report >= REPORT_EVERY_SECONDS:
                log.info("%s events stored", f"{stored:,}")
                last_report = now
            if now - last_clean_up >= CLEAN_UP_EVERY_SECONDS:
                deleted = db.delete_old_rows(conn, config.RETENTION_HOURS)
                if deleted:
                    log.info("deleted %s rows older than %s hours", f"{deleted:,}", config.RETENTION_HOURS)
                last_clean_up = now
    finally:
        consumer.close()
        conn.close()
        log.info("stopped after %s events", f"{stored:,}")


if __name__ == "__main__":
    main()
