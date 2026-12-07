"""Anomaly detection on edits per minute.

For each language, and for all languages together, the model keeps a running
forecast of the next minute's edit count: an exponentially weighted moving
average of the counts so far. It also tracks how far counts usually land from
the forecast. A minute is unusual when its count is more than THRESHOLD of
those typical deviations away.
"""

import math

ALL = "*"  # the series for all languages together

ALPHA = 0.3  # weight of the newest minute in the forecast
WARMUP_MINUTES = 5  # minutes of history before a series is scored
THRESHOLD = 4.0  # typical deviations from the forecast that count as unusual
MIN_EDITS = 20  # ignore changes smaller than this many edits a minute


class Series:
    """The forecast for one series."""

    def __init__(self, level, minutes):
        self.level = level  # forecast for the next minute
        self.variance = 0.0  # of the forecast errors
        self.minutes = minutes  # minutes of history

    def spread(self):
        """Typical deviation from the forecast.

        Edit counts vary at least as much as a Poisson count, whose variance
        equals its mean, so the forecast itself is the floor.
        """
        return math.sqrt(max(self.variance, self.level, 1.0))

    def learn(self, edits):
        error = edits - self.level
        self.level += ALPHA * error
        self.variance = (1 - ALPHA) * (self.variance + ALPHA * error * error)
        self.minutes += 1


class ActivityModel:
    def __init__(self):
        self.series = {}
        self.minutes = 0  # complete minutes seen since the last reset

    def reset(self):
        """Forget everything; used after a gap in the stream."""
        self.series = {}
        self.minutes = 0

    def score(self, minute, counts):
        """Score one complete minute, then learn from it.

        `counts` maps a language to (edits, bot_edits). Returns one row for
        each series that has enough history and was active or expected to be.
        """
        observed = {language: (edits, bots) for language, (edits, bots) in counts.items()}
        observed[ALL] = (
            sum(edits for edits, _ in counts.values()),
            sum(bots for _, bots in counts.values()),
        )

        rows = []
        for name in sorted(set(self.series) | set(observed)):
            edits, bots = observed.get(name, (0, 0))
            series = self.series.get(name)
            if series is None:
                # A language not seen before had no edits in the earlier minutes.
                start = edits if self.minutes == 0 else 0.0
                series = self.series[name] = Series(start, self.minutes)

            if series.minutes >= WARMUP_MINUTES and (edits or series.level >= 1):
                spread = series.spread()
                deviation = (edits - series.level) / spread
                kind = "normal"
                if deviation >= THRESHOLD and edits >= MIN_EDITS:
                    kind = "spike"
                elif deviation <= -THRESHOLD and series.level >= MIN_EDITS:
                    kind = "drop"
                rows.append(
                    {
                        "minute": minute,
                        "series": name,
                        "edits": edits,
                        "bot_edits": bots,
                        "expected": round(series.level, 2),
                        "expected_low": round(max(series.level - THRESHOLD * spread, 0.0), 2),
                        "expected_high": round(series.level + THRESHOLD * spread, 2),
                        "deviation": round(deviation, 2),
                        "kind": kind,
                    }
                )
            series.learn(edits)

        self.minutes += 1
        return rows
