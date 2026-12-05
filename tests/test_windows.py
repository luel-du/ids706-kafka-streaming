"""Tests for the per-minute totals."""

from datetime import datetime, timezone

from wikistream.windows import MinuteTotals, minute_of


def event(time, language="en", change=100, change_type="edit", editor="registered"):
    return {
        "event_time": time,
        "language": language,
        "bytes_changed": change,
        "change_type": change_type,
        "editor_type": editor,
    }


def test_minute_of_is_the_start_of_the_minute():
    assert minute_of("2026-12-05T17:00:36.066Z") == datetime(2026, 12, 5, 17, 0, tzinfo=timezone.utc)
    assert minute_of("2026-12-05T17:00:59.999Z") == datetime(2026, 12, 5, 17, 0, tzinfo=timezone.utc)
    assert minute_of("2026-12-05T17:01:00Z") == datetime(2026, 12, 5, 17, 1, tzinfo=timezone.utc)


def test_events_in_the_same_minute_and_language_are_added_up():
    totals = MinuteTotals()
    totals.add(event("2026-12-05T17:00:05Z", change=300))
    totals.add(event("2026-12-05T17:00:40Z", change=-120, editor="bot"))
    totals.add(event("2026-12-05T17:00:59Z", change=2500, change_type="new_page"))

    assert totals.take() == [
        {
            "minute": datetime(2026, 12, 5, 17, 0, tzinfo=timezone.utc),
            "language": "en",
            "edits": 3,
            "new_pages": 1,
            "bot_edits": 1,
            "bytes_added": 2800,
            "bytes_removed": 120,
        }
    ]


def test_each_minute_and_each_language_gets_its_own_row():
    totals = MinuteTotals()
    totals.add(event("2026-12-05T17:00:05Z", language="en"))
    totals.add(event("2026-12-05T17:00:06Z", language="de"))
    totals.add(event("2026-12-05T17:01:00Z", language="en"))

    rows = totals.take()

    assert [(row["minute"].minute, row["language"], row["edits"]) for row in rows] == [
        (0, "de", 1),
        (0, "en", 1),
        (1, "en", 1),
    ]


def test_take_starts_again_from_zero():
    totals = MinuteTotals()
    totals.add(event("2026-12-05T17:00:05Z"))

    assert len(totals.take()) == 1
    assert totals.take() == []

    # Later events of the same minute are handed over as a new amount to add.
    totals.add(event("2026-12-05T17:00:50Z"))
    assert totals.take()[0]["edits"] == 1
