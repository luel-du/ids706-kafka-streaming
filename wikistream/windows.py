"""Totals per minute and language: one-minute tumbling windows.

MinuteTotals accumulates events in memory until the processor saves them, then
starts again from zero. It hands over increments, not totals, so a restart
never resets a count.

CompleteMinutes releases a minute only once no more of its events can arrive,
for consumers that need final counts.
"""

from datetime import datetime, timedelta

ONE_MINUTE = timedelta(minutes=1)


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


class CompleteMinutes:
    """Counts per minute and language, released when a minute is complete.

    Kafka keeps order within a partition, not across partitions. A minute is
    complete once every assigned partition has delivered an event at least
    `grace_seconds` past its end (the watermark). Events for a minute that is
    already released are counted as late and ignored.
    """

    def __init__(self, grace_seconds=10):
        self.grace = timedelta(seconds=grace_seconds)
        self.partitions = set()
        self.newest = {}  # partition -> newest event time seen
        self.pending = {}  # minute -> {language: [edits, bot_edits]}
        self.released_until = None  # end of the last released minute
        self.last_released = None
        self.late = 0

    def assign(self, partitions):
        """Track these partitions; called when Kafka assigns them."""
        self.partitions = set(partitions)
        self.newest = {}

    def add(self, partition, event):
        moment = datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))
        self.partitions.add(partition)
        if partition not in self.newest or moment > self.newest[partition]:
            self.newest[partition] = moment

        minute = moment.replace(second=0, microsecond=0)
        if self.released_until is not None and minute < self.released_until:
            self.late += 1
            return
        counts = self.pending.setdefault(minute, {}).setdefault(event["language"], [0, 0])
        counts[0] += 1
        counts[1] += event["editor_type"] == "bot"

    def watermark(self):
        """The time up to which every partition has been read, or None."""
        if not self.partitions or any(p not in self.newest for p in self.partitions):
            return None
        return min(self.newest.values()) - self.grace

    def take(self):
        """Release the complete minutes, oldest first, as (minute, counts, whole).

        `whole` is False for a minute next to a gap in the stream (the first
        minute after a start, or the last before a pause): it was only partly
        observed, so its count is not comparable with the others.
        """
        watermark = self.watermark()
        released = []
        if watermark is None:
            return released
        for minute in sorted(self.pending):
            if minute + ONE_MINUTE > watermark:
                break
            follows = self.last_released == minute - ONE_MINUTE
            followed = minute + ONE_MINUTE in self.pending
            released.append((minute, self.pending.pop(minute), follows and followed))
            self.last_released = minute
            self.released_until = minute + ONE_MINUTE
        return released
