# Wikipedia Live Edits

**Live dashboard:** https://wiki-kafka-streaming.streamlit.app/

[![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-4.1-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Streamlit](https://img.shields.io/badge/Streamlit-1.68-FF4B4B?logo=streamlit&logoColor=white)](https://streamlit.io/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://docs.docker.com/compose/)
[![pytest](https://img.shields.io/badge/pytest-9.2-0A9EDC?logo=pytest&logoColor=white)](https://docs.pytest.org/)

A real-time pipeline that follows every edit made to Wikipedia, in every language, shows the activity seconds later and flags unusual bursts.

![The dashboard](docs/dashboard.png)

## Overview

Wikipedia is edited about eight times a second, by people and by bots, across more than 300 language editions. None of that activity is visible when reading an article.

This pipeline shows it as it happens: how many edits are being made, which language editions are busiest, who is editing, and how much text is added and removed. A forecasting model watches every language and flags the minutes where activity leaves its expected range.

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
flowchart TB
    W["Wikimedia EventStreams<br/>live feed of changes"] --> P["producer.py<br/>keeps Wikipedia edits"]
    P -->|"key = language"| T[("Kafka topic<br/>wiki-edits<br/>3 partitions")]
    T -->|"group wiki-db-writer"| C["db_consumer.py<br/>stores every event"]
    T -->|"group wiki-minute-totals"| S["processor.py<br/>totals per minute<br/>and language"]
    T -->|"group wiki-anomaly-detector"| A["anomaly_detector.py<br/>forecasts each minute<br/>and flags unusual ones"]
    C --> E[("PostgreSQL<br/>wiki.edits")]
    S --> M[("PostgreSQL<br/>wiki.edits_per_minute")]
    A --> X[("PostgreSQL<br/>wiki.activity_scores")]
    E --> D["dashboard.py<br/>Streamlit<br/>refreshes every 5 s"]
    M --> D
    X --> D
```

| Component | Details |
| --- | --- |
| **Producer** | Reads the feed, filters it and writes each event to Kafka as JSON. Reconnects when the feed drops. |
| **Kafka** | Topic `wiki-edits`, 3 partitions, six hours of retention. The message key is the language code, so all edits of one Wikipedia go to the same partition and are read in the order they were made. |
| **Database consumer** | Consumer group `wiki-db-writer`. Inserts every event into `wiki.edits`. The primary key is `event_id`, so an event delivered twice is stored once. |
| **Stream processor** | Consumer group `wiki-minute-totals`. Assigns each event to its minute and maintains totals per minute and language in `wiki.edits_per_minute`: edits, new pages, bot edits, bytes added and bytes removed. |
| **Anomaly detector** | Consumer group `wiki-anomaly-detector`. Forecasts each minute's edits per language and stores the forecast, the expected range and the verdict in `wiki.activity_scores`. See [Anomaly detection](#anomaly-detection). |
| **Dashboard** | Streamlit. Reads PostgreSQL only and redraws every 5 seconds. Shows five summary numbers, five charts, the unusual minutes and the ten largest recent changes. |

The processor writes increments, not totals, so it can restart without resetting a count. If it fails between saving and committing its offsets, up to one second of events can be counted twice.

### Retention

The database keeps the last six hours. The database consumer deletes older rows from all three tables every ten minutes, which keeps a continuous stream of about 700,000 events a day within a small hosted database. `RETENTION_HOURS` changes the period; `0` keeps everything.

## Anomaly detection

`anomaly_detector.py` runs a sequential model on the stream. For each language, and for all languages together, it forecasts the next minute's edit count and flags the minutes that land far from the forecast.

1. **Complete minutes.** Edits are counted per minute and language. A minute is scored once every Kafka partition has moved ten seconds past its end, so its count is final. Minutes next to a gap in the stream are skipped.
2. **Forecast.** The forecast is an exponentially weighted moving average of the earlier counts, with weight 0.3 on the newest minute. The model also tracks how large its errors usually are, never assuming less variation than a Poisson count has.
3. **Verdict.** A minute is a spike or a drop when it is more than four typical deviations from the forecast and involves at least 20 edits. A series is scored after five minutes of history.

Every scored minute is stored with its count, forecast, expected range and verdict. The dashboard plots the forecast against the actual count and lists the unusual minutes.

![Expected and actual activity, and the unusual minutes](docs/anomaly-detection.png)

### Evaluation

`evaluate_detector.py` replays past edits from Wikimedia's feed history through the same code:

```bash
python evaluate_detector.py --hours 6
```

On six hours of edits (158,381 events, 6 to 7 December 2026):

| Measure | Result |
| --- | --- |
| Forecast error, all languages | 5.6% of the mean count; repeating the last minute gives 6.4% |
| Forecast error, English | 10.9%; repeating the last minute gives 12.0% |
| Minutes flagged | 49 of 15,155 scored language-minutes (0.32%), about 8 an hour: 47 spikes and 2 drops |
| Spikes made mostly by bots | 30 of 44 language spikes (68%) |

There are no labels saying which minutes are truly unusual, so sensitivity was measured by adding artificial bursts to real data, 300 at each size:

| Extra edits in one minute | Found on quiet languages (under 10 edits a minute) | Found on busy languages |
| --- | --- | --- |
| 25 | 98% | 44% |
| 50 | 100% | 85% |
| 100 | 100% | 97% |

### Discussion

- **What it finds.** Most spikes are bot runs: an edition that was quiet suddenly receives dozens of edits a minute. The Indonesian edition, for example, jumped to 148 edits in a minute, 146 of them by bots, against a forecast of 2.5. Not all are bots: the Urdu edition had 130 edits in one minute, only 2 of them by bots.
- **Forecast quality.** Over six hours the model beats the naive forecast only slightly, and over a short period either can come out ahead. Minute-to-minute counts are noisy around a level that moves slowly, which leaves a forecast little to gain.
- **Sensitivity depends on size.** A burst of 25 edits stands out on a quiet edition and disappears in the normal variation of a busy one.
- **It adapts.** A lasting change is flagged in its first minutes and then becomes the new normal. After an unusual minute the expected range widens, so a second one directly after is harder to flag.
- **Limits.** The model has no notion of time of day or weekday. Its state is in memory, so it needs five minutes again after a restart. The three settings were chosen on the same six hours they are reported on, and the injected bursts measure sensitivity, not how many flags are false.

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
docker compose logs -f producer db-consumer processor detector   # follow the pipeline
docker compose down                                              # stop; the database is kept
docker compose down -v                                           # stop and delete the database
```

Configuration is optional. To change ports, the database or the retention period, copy `.env.example` to `.env`.

### Tests

```bash
pip install -r requirements-dev.txt
pytest
```

## Deployment

The public dashboard runs on Streamlit Community Cloud and reads a hosted PostgreSQL database on Supabase. Setting `DATABASE_URL` in `.env` makes the pipeline write to that database instead of the local container.

The pipeline runs in Docker, on any machine or on GitHub Actions through the `Run pipeline` workflow, which reads `DATABASE_URL` from the repository secrets.

The dashboard is live while the pipeline is running. At other times it shows the last data collected.

## Results

Measured in runs on 5 and 7 December 2026:

| Measure | Result |
| --- | --- |
| Throughput | About 8 events a second, unattended |
| Delay from feed to database | Median 0.65 s, 95% within 1.1 s |
| Stored in the first ten minutes | 5,148 events from 93 language editions, no duplicates |
| Processor totals against stored events | Equal for every completed minute |
| Restart of both consumers mid-run | Nothing lost or duplicated: 4,292 sent, 4,292 stored, 4,292 in the totals |
| Feed connection dropped mid-run | The producer resumed in 1 s; stored events, processor totals and detector counts stayed equal |
| Anomaly detector, live | Its counts equalled the processor's totals in all 21 scored minutes; 4 spikes flagged in 18 minutes |

What the data showed:

- Bots made 46% of the edits, registered users 49% and anonymous editors 4%.
- Editions differ sharply. English had the most edits, 93% of them by people. Basque and Welsh, the next two, were edited almost entirely by bots.
- Most edits are small. Half changed 40 bytes or fewer, while one added 461,000 bytes.

The figures on the data cover ten minutes and vary with the time of day and the bots that are running.

## Repository layout

| Path | Contents |
| --- | --- |
| `producer.py` | Feed to Kafka |
| `db_consumer.py` | Kafka to `wiki.edits` |
| `processor.py` | Kafka to `wiki.edits_per_minute` |
| `anomaly_detector.py` | Kafka to `wiki.activity_scores` |
| `evaluate_detector.py` | Replays past edits to measure the anomaly model |
| `dashboard.py` | Streamlit dashboard |
| `wikistream/` | Shared code: settings, event format, per-minute totals, database helpers |
| `sql/schema.sql` | Table definitions |
| `docker-compose.yml`, `Dockerfile` | Kafka, Kafka UI, PostgreSQL and the five Python services |
| `.github/workflows/pipeline.yml` | Runs the pipeline on GitHub Actions |
| `tests/` | Unit tests |
