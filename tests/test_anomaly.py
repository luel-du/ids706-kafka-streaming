"""Tests for the anomaly model."""

from datetime import datetime, timedelta, timezone

from wikistream.anomaly import ALL, MIN_EDITS, WARMUP_MINUTES, ActivityModel

START = datetime(2026, 12, 5, 17, 0, tzinfo=timezone.utc)


def run(model, counts_per_minute):
    """Feed one dict of counts per minute; return the rows of the last minute by series."""
    rows = []
    for index, counts in enumerate(counts_per_minute):
        rows = model.score(START + timedelta(minutes=index), counts)
    return {row["series"]: row for row in rows}


def steady(minutes, **languages):
    return [{language: (edits, 0) for language, edits in languages.items()} for _ in range(minutes)]


def test_nothing_is_scored_during_the_warm_up():
    model = ActivityModel()
    for index, counts in enumerate(steady(WARMUP_MINUTES, en=100)):
        assert model.score(START + timedelta(minutes=index), counts) == []


def test_a_steady_series_is_normal_and_forecast_at_its_level():
    rows = run(ActivityModel(), steady(10, en=100))

    assert rows["en"]["kind"] == "normal"
    assert rows["en"]["expected"] == 100
    assert rows["en"]["expected_low"] < 100 < rows["en"]["expected_high"]
    assert rows[ALL]["edits"] == 100


def test_a_sudden_rise_is_a_spike():
    rows = run(ActivityModel(), steady(10, en=100) + [{"en": (220, 180)}])

    assert rows["en"]["kind"] == "spike"
    assert rows["en"]["edits"] == 220 and rows["en"]["bot_edits"] == 180
    assert rows["en"]["deviation"] > 4
    assert rows[ALL]["kind"] == "spike"


def test_a_sudden_fall_is_a_drop():
    rows = run(ActivityModel(), steady(10, en=100) + [{"en": (20, 0)}])
    assert rows["en"]["kind"] == "drop"


def test_a_language_that_goes_silent_is_still_scored():
    rows = run(ActivityModel(), steady(10, en=100, fr=60) + [{"en": (100, 0)}])
    assert rows["fr"]["edits"] == 0 and rows["fr"]["kind"] == "drop"


def test_a_quiet_language_that_bursts_is_a_spike():
    rows = run(ActivityModel(), steady(10, en=100) + [{"en": (100, 0), "tt": (60, 60)}])

    assert rows["tt"]["kind"] == "spike"
    assert rows["tt"]["expected"] == 0
    assert rows["en"]["kind"] == "normal"


def test_small_changes_are_ignored():
    burst = MIN_EDITS - 1
    rows = run(ActivityModel(), steady(10, en=100, cy=1) + [{"en": (100, 0), "cy": (burst, 0)}])
    assert rows["cy"]["kind"] == "normal"


def test_the_forecast_follows_a_lasting_change():
    rows = run(ActivityModel(), steady(10, en=100) + steady(15, en=200))

    assert rows["en"]["kind"] == "normal"
    assert 190 < rows["en"]["expected"] <= 200


def test_reset_starts_the_warm_up_again():
    model = ActivityModel()
    run(model, steady(10, en=100))
    model.reset()
    assert model.score(START + timedelta(minutes=30), {"en": (500, 0)}) == []
