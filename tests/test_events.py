"""Tests for converting a raw Wikimedia change into an event."""

from wikistream.events import FIELDS, editor_type, is_complete, to_event


def raw_change(**changes):
    """A raw change shaped like the ones the feed sends, with made-up values."""
    change = {
        "type": "edit",
        "wiki": "enwiki",
        "server_name": "en.wikipedia.org",
        "namespace": 0,
        "title": "Durham, North Carolina",
        "user": "ExampleEditor",
        "bot": False,
        "minor": True,
        "length": {"old": 4119, "new": 4199},
        "meta": {
            "id": "417eec8b-17c6-4577-a813-4bcad98ec62a",
            "dt": "2026-12-05T17:00:36.066Z",
            "domain": "en.wikipedia.org",
        },
    }
    change.update(changes)
    return change


def test_an_edit_becomes_an_event_with_every_field():
    event = to_event(raw_change())

    assert event == {
        "event_id": "417eec8b-17c6-4577-a813-4bcad98ec62a",
        "event_time": "2026-12-05T17:00:36.066Z",
        "language": "en",
        "change_type": "edit",
        "namespace": 0,
        "title": "Durham, North Carolina",
        "editor_type": "registered",
        "is_minor": True,
        "bytes_before": 4119,
        "bytes_after": 4199,
        "bytes_changed": 80,
    }
    assert tuple(event) == FIELDS
    assert is_complete(event)


def test_a_new_page_counts_its_whole_size_as_added():
    event = to_event(raw_change(type="new", length={"new": 2500}))

    assert event["change_type"] == "new_page"
    assert event["bytes_before"] == 0
    assert event["bytes_changed"] == 2500


def test_removed_text_is_a_negative_change():
    event = to_event(raw_change(length={"old": 9000, "new": 1000}))

    assert event["bytes_changed"] == -8000


def test_the_language_is_the_part_before_wikipedia_org():
    assert to_event(raw_change(server_name="zh-yue.wikipedia.org"))["language"] == "zh-yue"
    assert to_event(raw_change(server_name="simple.wikipedia.org"))["language"] == "simple"


def test_changes_outside_wikipedia_are_dropped():
    assert to_event(raw_change(server_name="www.wikidata.org")) is None
    assert to_event(raw_change(server_name="commons.wikimedia.org")) is None


def test_log_entries_and_category_changes_are_dropped():
    assert to_event(raw_change(type="log")) is None
    assert to_event(raw_change(type="categorize")) is None


def test_wikimedia_test_events_are_dropped():
    change = raw_change()
    change["meta"]["domain"] = "canary"

    assert to_event(change) is None


def test_a_change_with_a_missing_field_is_dropped():
    assert to_event(raw_change(length=None)) is None
    assert to_event(raw_change(title="")) is None
    assert to_event(raw_change(meta={"dt": "2026-12-05T17:00:36.066Z"})) is None


def test_editor_types():
    assert editor_type({"bot": True, "user": "ExampleBot"}) == "bot"
    assert editor_type({"bot": False, "user": "ExampleEditor"}) == "registered"
    assert editor_type({"bot": False, "user": "~2026-12345-67"}) == "anonymous"
    assert editor_type({"bot": False, "user": "203.0.113.7"}) == "anonymous"
    assert editor_type({"bot": False, "user": "2001:db8::1"}) == "anonymous"


def test_an_incomplete_message_is_not_an_event():
    event = to_event(raw_change())
    del event["title"]

    assert not is_complete(event)
    assert not is_complete("not an event")
