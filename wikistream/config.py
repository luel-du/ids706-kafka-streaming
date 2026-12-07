"""Settings, read from environment variables.

Every setting has a working local default. docker-compose.yml overrides the
addresses for the containers, and a .env file can override anything.
"""

import os

from dotenv import load_dotenv

load_dotenv()


def setting(name, default):
    """An environment variable, or the default when it is unset or empty."""
    return os.environ.get(name) or default


# Kafka
KAFKA_BOOTSTRAP_SERVERS = setting("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
EDITS_TOPIC = setting("KAFKA_TOPIC", "wiki-edits")

# One group per consumer, so each receives every event.
DB_WRITER_GROUP = "wiki-db-writer"
PROCESSOR_GROUP = "wiki-minute-totals"
DETECTOR_GROUP = "wiki-anomaly-detector"

# PostgreSQL. Default: the container from docker-compose.yml, reached from the host.
DATABASE_URL = setting("DATABASE_URL", "postgresql://postgres:postgres@localhost:5434/wikistream")

# Rows older than this are deleted. 0 keeps everything.
RETENTION_HOURS = int(setting("RETENTION_HOURS", "6"))

# The data source: Wikimedia's public feed of recent changes.
STREAM_URL = setting("WIKIMEDIA_STREAM_URL", "https://stream.wikimedia.org/v2/stream/recentchange")
USER_AGENT = setting("WIKIMEDIA_USER_AGENT", "wiki-edits-stream/1.0")
