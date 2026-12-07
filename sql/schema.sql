-- Tables for the Wikipedia edits pipeline.
-- Idempotent: the consumers run this file at startup.

CREATE SCHEMA IF NOT EXISTS wiki;

-- One row per event, written by db_consumer.py: the event's fields plus stored_at.
CREATE TABLE IF NOT EXISTS wiki.edits (
    event_id      UUID        PRIMARY KEY,
    event_time    TIMESTAMPTZ NOT NULL,
    language      TEXT        NOT NULL,
    change_type   TEXT        NOT NULL CHECK (change_type IN ('edit', 'new_page')),
    namespace     INTEGER     NOT NULL,
    title         TEXT        NOT NULL,
    editor_type   TEXT        NOT NULL CHECK (editor_type IN ('bot', 'registered', 'anonymous')),
    is_minor      BOOLEAN     NOT NULL,
    bytes_before  INTEGER     NOT NULL,
    bytes_after   INTEGER     NOT NULL,
    bytes_changed INTEGER     NOT NULL,
    stored_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The dashboard queries by recency.
CREATE INDEX IF NOT EXISTS edits_event_time_idx ON wiki.edits (event_time);

-- One row per minute and language, maintained by processor.py.
CREATE TABLE IF NOT EXISTS wiki.edits_per_minute (
    minute        TIMESTAMPTZ NOT NULL,      -- start of the minute
    language      TEXT        NOT NULL,
    edits         INTEGER     NOT NULL DEFAULT 0,
    new_pages     INTEGER     NOT NULL DEFAULT 0,
    bot_edits     INTEGER     NOT NULL DEFAULT 0,
    bytes_added   BIGINT      NOT NULL DEFAULT 0,
    bytes_removed BIGINT      NOT NULL DEFAULT 0,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (minute, language)
);

-- One row per scored minute and series, written by anomaly_detector.py.
-- series is a language code, or '*' for all languages together.
CREATE TABLE IF NOT EXISTS wiki.activity_scores (
    minute        TIMESTAMPTZ NOT NULL,
    series        TEXT        NOT NULL,
    edits         INTEGER     NOT NULL,
    bot_edits     INTEGER     NOT NULL,
    expected      REAL        NOT NULL,   -- the model's forecast for this minute
    expected_low  REAL        NOT NULL,   -- outside this range a minute is unusual
    expected_high REAL        NOT NULL,
    deviation     REAL        NOT NULL,   -- distance from the forecast, in typical deviations
    kind          TEXT        NOT NULL CHECK (kind IN ('normal', 'spike', 'drop')),
    scored_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (minute, series)
);
