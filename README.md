# Wikipedia Live Edits

**Live dashboard:** https://wiki-kafka-streaming.streamlit.app/

[![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-4.1-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Streamlit](https://img.shields.io/badge/Streamlit-1.68-FF4B4B?logo=streamlit&logoColor=white)](https://streamlit.io/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://docs.docker.com/compose/)
[![pytest](https://img.shields.io/badge/pytest-9.2-0A9EDC?logo=pytest&logoColor=white)](https://docs.pytest.org/)

A real-time pipeline that follows every edit made to Wikipedia, in every language, and shows the activity seconds later.

![The dashboard](docs/dashboard.png)

## Overview

Wikipedia is edited about eight times a second, by people and by bots, across more than 300 language editions. None of that activity is visible when reading an article.

This pipeline shows it as it happens: how many edits are being made, which language editions are busiest, who is editing, and how much text is added and removed.

## Data source

[Wikimedia EventStreams](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams) is a public, live feed of every change on all Wikimedia sites. It needs no account and no API key.

The feed carries about 40 changes a second. The producer keeps edits and new pages on Wikipedia, about 8 events a second, and reduces each one to these fields:

| Field | Example | Meaning |
| --- | --- | --- |
| `event_id` | `417eec8b-17c6-4577-a813-4bcad98ec62a` | Unique id assigned by Wikimedia |
| `event_time` | `2026-12-05T17:00:36.066Z` | When the edit was published |
| `language` | `en` | Wikipedia edition, the part before `.wikipedia.org` |
| `change_type` | `edit` | `edit` or `new_page` |
| `namespace` | `0` | Kind of page; 0 is an article |
| `title` | `Durham, North Carolina` | Page that changed |
| `editor_type` | `registered` | `bot`, `registered` or `anonymous` |
| `is_minor` | `true` | Marked as a minor edit by the editor |
| `bytes_before` | `4119` | Page size before the edit |
| `bytes_after` | `4199` | Page size after the edit |
| `bytes_changed` | `80` | Difference; negative when text was removed |

User names are not stored.

## Architecture

```mermaid
flowchart LR
    W["Wikimedia EventStreams<br/>live feed of changes"] --> P["producer.py<br/>keeps Wikipedia edits"]
    P -->|"key = language"| T[("Kafka topic<br/>wiki-edits<br/>3 partitions")]
    T -->|"group wiki-db-writer"| C["db_consumer.py<br/>stores every event"]
    T -->|"group wiki-minute-totals"| S["processor.py<br/>totals per minute<br/>and language"]
    C --> E[("PostgreSQL<br/>wiki.edits")]
    S --> M[("PostgreSQL<br/>wiki.edits_per_minute")]
    E --> D["dashboard.py<br/>Streamlit<br/>refreshes every 5 s"]
    M --> D
```

| Component | Details |
| --- | --- |
| **Producer** | Reads the feed, filters it and writes each event to Kafka as JSON. Reconnects when the feed drops. |
| **Kafka** | Topic `wiki-edits`, 3 partitions, six hours of retention. The message key is the language code, so all edits of one Wikipedia go to the same partition and are read in the order they were made. |
| **Database consumer** | Consumer group `wiki-db-writer`. Inserts every event into `wiki.edits`. The primary key is `event_id`, so an event delivered twice is stored once. |
| **Stream processor** | Consumer group `wiki-minute-totals`. Assigns each event to its minute and maintains totals per minute and language in `wiki.edits_per_minute`: edits, new pages, bot edits, bytes added and bytes removed. |
| **Dashboard** | Streamlit. Reads PostgreSQL only and redraws every 5 seconds. Shows five summary numbers, four charts and the ten largest recent changes. |

The processor writes increments, not totals, so it can restart without resetting a count. If it fails between saving and committing its offsets, up to one second of events can be counted twice.

### Retention

The database keeps the last six hours. The database consumer deletes older rows from both tables every ten minutes, which keeps a continuous stream of about 700,000 events a day within a small hosted database. `RETENTION_HOURS` changes the period; `0` keeps everything.

## Run locally

Requires Docker.

```bash
git clone https://github.com/luel-du/wiki-kafka-streaming.git
cd wiki-kafka-streaming
docker compose up -d --build
```

| URL | What it shows |
| --- | --- |
| http://localhost:8501 | The dashboard |
| http://localhost:8080 | Kafka UI: the topic, its messages and the consumer groups |

```bash
docker compose logs -f producer db-consumer processor   # follow the pipeline
docker compose down                                     # stop; the database is kept
docker compose down -v                                  # stop and delete the database
```

Configuration is optional. To change ports, the database or the retention period, copy `.env.example` to `.env`.

### Tests

```bash
pip install -r requirements-dev.txt
pytest
```

## Deployment

The public dashboard runs on Streamlit Community Cloud and reads a hosted PostgreSQL database on Supabase. Setting `DATABASE_URL` in `.env` makes the pipeline write to that database instead of the local container.

The dashboard is live while the pipeline is running. At other times it shows the last data collected.

## Results

Measured in a run on 5 December 2026:

| Measure | Result |
| --- | --- |
| Throughput | About 8 events a second, unattended |
| Delay from feed to database | Median 0.65 s, 95% within 1.1 s |
| Stored in the first ten minutes | 5,148 events from 93 language editions, no duplicates |
| Processor totals against stored events | Equal for every completed minute |
| Restart of both consumers mid-run | Nothing lost or duplicated: 4,292 sent, 4,292 stored, 4,292 in the totals |

What the data showed:

- Bots made 46% of the edits, registered users 49% and anonymous editors 4%.
- Editions differ sharply. English had the most edits, 93% of them by people. Basque and Welsh, the next two, were edited almost entirely by bots.
- Most edits are small. Half changed 40 bytes or fewer, while one added 461,000 bytes.

These figures cover ten minutes and vary with the time of day and the bots that are running.

## Repository layout

| Path | Contents |
| --- | --- |
| `producer.py` | Feed to Kafka |
| `db_consumer.py` | Kafka to `wiki.edits` |
| `processor.py` | Kafka to `wiki.edits_per_minute` |
| `dashboard.py` | Streamlit dashboard |
| `wikistream/` | Shared code: settings, event format, per-minute totals, database helpers |
| `sql/schema.sql` | Table definitions |
| `docker-compose.yml`, `Dockerfile` | Kafka, Kafka UI, PostgreSQL and the four Python services |
| `tests/` | Unit tests |
