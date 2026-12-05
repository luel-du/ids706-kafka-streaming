"""Totals per minute and language: one-minute tumbling windows.

MinuteTotals accumulates events in memory until the processor saves them, then
starts again from zero. It hands over increments, not totals, so a restart
never resets a count.
"""

from datetime import datetime


def minute_of(event_time):
    """'2026-12-05T17:00:36.066Z' -> the start of that minute, as a datetime."""
    moment = datetime.fromisoformat(event_time.replace("Z", "+00:00"))
    return moment.replace(second=0, microsecond=0)


def empty_totals():
    return {"edits": 0, "new_pages": 0, "bot_edits": 0, "bytes_added": 0, "bytes_removed": 0}


class MinuteTotals:
    """Counts per (minute, language) that have not been saved yet."""

    def __init__(self):
        self.pending = {}

    def add(self, event):
        key = (minute_of(event["event_time"]), event["language"])
        totals = self.pending.setdefault(key, empty_totals())
        change = event["bytes_changed"]

        totals["edits"] += 1
        totals["new_pages"] += event["change_type"] == "new_page"
        totals["bot_edits"] += event["editor_type"] == "bot"
        totals["bytes_added"] += max(change, 0)
        totals["bytes_removed"] += max(-change, 0)

    def take(self):
        """Return the unsaved totals as rows, and start counting from zero."""
        rows = [
            {"minute": minute, "language": language, **totals}
            for (minute, language), totals in sorted(self.pending.items())
        ]
        self.pending = {}
        return rows
