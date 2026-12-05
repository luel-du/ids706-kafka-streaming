"""Convert a raw Wikimedia "recent change" into this pipeline's event.

Only edits and new pages on Wikipedia are kept, reduced to the fields below.
"""

import ipaddress

WIKIPEDIA = ".wikipedia.org"

# Wikimedia's change type -> ours. Other types (log entries, category changes) are dropped.
CHANGE_TYPES = {"edit": "edit", "new": "new_page"}

# The fields of an event, in the order of the columns of wiki.edits.
FIELDS = (
    "event_id",
    "event_time",
    "language",
    "change_type",
    "namespace",
    "title",
    "editor_type",
    "is_minor",
    "bytes_before",
    "bytes_after",
    "bytes_changed",
)


def editor_type(change):
    """Who made the change: a bot, a registered user, or someone not logged in."""
    if change.get("bot"):
        return "bot"
    user = str(change.get("user") or "")
    # Logged-out editors appear as a temporary account ("~2026-...") or an IP address.
    if user.startswith("~"):
        return "anonymous"
    try:
        ipaddress.ip_address(user)
        return "anonymous"
    except ValueError:
        return "registered"


def to_event(change):
    """Return the event for a raw change, or None if it is not kept."""
    meta = change.get("meta") or {}
    server = change.get("server_name") or ""
    length = change.get("length") or {}

    if meta.get("domain") == "canary":  # Wikimedia's test events
        return None
    if change.get("type") not in CHANGE_TYPES or not server.endswith(WIKIPEDIA):
        return None

    after = length.get("new")
    before = length.get("old") or 0  # a new page has no earlier size
    required = (meta.get("id"), meta.get("dt"), change.get("title"), change.get("namespace"), after)
    if any(value is None or value == "" for value in required):
        return None

    return {
        "event_id": meta["id"],
        "event_time": meta["dt"],
        # "en.wikipedia.org" -> "en"
        "language": server[: -len(WIKIPEDIA)],
        "change_type": CHANGE_TYPES[change["type"]],
        # 0 is an article; other values are talk pages, user pages, templates...
        "namespace": int(change["namespace"]),
        "title": change["title"],
        "editor_type": editor_type(change),
        "is_minor": bool(change.get("minor")),
        "bytes_before": int(before),
        "bytes_after": int(after),
        "bytes_changed": int(after) - int(before),
    }


def is_complete(event):
    """True if a message read from Kafka has every field of an event."""
    return isinstance(event, dict) and all(event.get(field) is not None for field in FIELDS)
