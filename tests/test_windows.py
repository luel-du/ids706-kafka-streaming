"""Tests for the per-minute totals."""

from datetime import datetime, timezone

from wikistream.windows import CompleteMinutes, MinuteTotals, minute_of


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


def at(minute, second=0):
    return datetime(2026, 12, 5, 17, minute, second, tzinfo=timezone.utc)


def test_a_minute_is_released_only_when_every_partition_has_passed_it():
    windows = CompleteMinutes(grace_seconds=10)
    windows.assign([0, 1])
    windows.add(0, event("2026-12-05T17:00:30Z"))
    windows.add(0, event("2026-12-05T17:01:20Z"))  # partition 0 is past 17:00
    assert windows.take() == []  # partition 1 has delivered nothing yet

    windows.add(1, event("2026-12-05T17:00:50Z", language="fr", editor="bot"))
    assert windows.take() == []  # partition 1 is still inside 17:00

    windows.add(1, event("2026-12-05T17:01:15Z", language="fr"))
    assert windows.take() == [(at(0), {"en": [1, 0], "fr": [1, 1]}, False)]


def test_a_minute_between_two_others_is_whole():
    windows = CompleteMinutes(grace_seconds=10)
    windows.assign([0])
    for time in ("17:00:30", "17:01:10", "17:01:40", "17:02:20", "17:03:15"):
        windows.add(0, event(f"2026-12-05T{time}Z"))

    released = windows.take()
    assert [(minute, whole) for minute, _, whole in released] == [(at(0), False), (at(1), True), (at(2), True)]
    assert released[1][1] == {"en": [2, 0]}


def test_minutes_next_to_a_gap_are_not_whole():
    windows = CompleteMinutes(grace_seconds=10)
    windows.assign([0])
    for time in ("17:00:30", "17:01:30", "17:02:30", "17:08:30", "17:09:30", "17:10:30", "17:11:30"):
        windows.add(0, event(f"2026-12-05T{time}Z"))

    whole = {minute: flag for minute, _, flag in windows.take()}
    assert whole == {at(0): False, at(1): True, at(2): False, at(8): False, at(9): True, at(10): True}


def test_an_event_for_a_released_minute_is_late():
    windows = CompleteMinutes(grace_seconds=10)
    windows.assign([0])
    windows.add(0, event("2026-12-05T17:00:30Z"))
    windows.add(0, event("2026-12-05T17:01:30Z"))
    windows.take()

    windows.add(0, event("2026-12-05T17:00:59Z"))
    assert windows.late == 1
    assert at(0) not in windows.pending
