"""Evaluate the anomaly model on past edits.

Downloads recent hours of Wikipedia edits from Wikimedia's feed history and
runs them through the same windows and model as anomaly_detector.py. Prints
the forecast error, the minutes flagged, and how many injected bursts the
model finds.

    python evaluate_detector.py --hours 6
"""

import argparse
import json
import random
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

from wikistream import config
from wikistream.anomaly import ALL, WARMUP_MINUTES, ActivityModel
from wikistream.events import to_event
from wikistream.windows import CompleteMinutes

BURSTS = (25, 50, 100)  # extra edits in one minute
TRIALS = 300


def download(hours):
    """Edits from the last `hours`, in the order the feed history returns them."""
    end = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(minutes=2)
    start, end = (end - timedelta(hours=hours)).isoformat(), end.isoformat()
    headers = {"User-Agent": config.USER_AGENT, "Accept": "text/event-stream"}
    events, beyond = [], 0
    with requests.get(
        config.STREAM_URL, params={"since": start}, headers=headers, stream=True, timeout=(10, 60)
    ) as response:
        response.raise_for_status()
        response.encoding = "utf-8"
        for line in response.iter_lines(decode_unicode=True):
            if not line.startswith("data: "):
                continue
            try:
                event = to_event(json.loads(line[6:]))
            except json.JSONDecodeError:
                continue
            if event is None:
                continue
            time = event["event_time"].replace("Z", "+00:00")
            if time >= end:
                beyond += 1
                if beyond > 500:  # the feed has caught up with the end of the period
                    break
            elif time >= start:
                events.append(event)
    return events


def whole_minutes(events):
    """[(minute, {language: (edits, bot_edits)})] for every fully observed minute."""
    windows = CompleteMinutes()
    windows.assign([0])
    minutes = []
    for event in events:
        windows.add(0, event)
        minutes += [(minute, counts) for minute, counts, whole in windows.take() if whole]
    return minutes


def score(minutes):
    model = ActivityModel()
    return [row for minute, counts in minutes for row in model.score(minute, counts)]


def forecast_error(rows, series):
    """Mean absolute error of the model, and of repeating the last minute, as a share of the mean count."""
    counts = [(row["edits"], row["expected"]) for row in rows if row["series"] == series]
    mean = sum(edits for edits, _ in counts) / len(counts)
    model = sum(abs(edits - expected) for edits, expected in counts) / len(counts)
    naive = sum(abs(counts[i][0] - counts[i - 1][0]) for i in range(1, len(counts))) / (len(counts) - 1)
    return mean, model / mean, naive / mean


def burst_detection(minutes, extra, rng):
    """Share of injected bursts of `extra` edits that are flagged, for busy and for quiet languages."""
    found, tried = Counter(), Counter()
    usable = range(WARMUP_MINUTES + 5, len(minutes))
    for _ in range(TRIALS):
        index = rng.choice(usable)
        language = rng.choice(sorted(minutes[index][1]))
        model = ActivityModel()
        for minute, counts in minutes[:index]:
            model.score(minute, counts)
        group = "busy" if model.series.get(language) and model.series[language].level >= 10 else "quiet"

        minute, counts = minutes[index]
        edits, bots = counts[language]
        rows = model.score(minute, {**counts, language: (edits + extra, bots)})
        tried[group] += 1
        found[group] += any(row["series"] == language and row["kind"] == "spike" for row in rows)
    return {group: (found[group], tried[group]) for group in ("busy", "quiet")}


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--hours", type=float, default=6)
    parser.add_argument("--file", type=Path, help="keep the downloaded edits here and reuse them next time")
    args = parser.parse_args()

    if args.file and args.file.exists():
        events = [json.loads(line) for line in args.file.open()]
    else:
        events = download(args.hours)
        if args.file:
            args.file.write_text("".join(json.dumps(event) + "\n" for event in events))

    # The history interleaves Wikimedia's data centres, so it is not in time order.
    events.sort(key=lambda event: event["event_time"])
    minutes = whole_minutes(events)
    rows = score(minutes)
    flagged = [row for row in rows if row["kind"] != "normal"]
    languages = [row for row in flagged if row["series"] != ALL]
    hours = len(minutes) / 60

    print(f"{len(events):,} edits, {len(minutes)} whole minutes, {minutes[0][0]:%d %b %H:%M} to {minutes[-1][0]:%H:%M} UTC")

    print("\nForecast error (mean absolute error as a share of the mean count)")
    for series in (ALL, "en"):
        mean, model, naive = forecast_error(rows, series)
        name = "all languages" if series == ALL else series
        print(f"  {name:14} {mean:6.0f} edits a minute   model {model:5.1%}   repeating the last minute {naive:5.1%}")

    print(f"\nScored {len(rows):,} language-minutes; flagged {len(flagged)} ({len(flagged) / len(rows):.2%}), {len(flagged) / hours:.1f} an hour")
    print(f"  spikes {sum(row['kind'] == 'spike' for row in flagged)}, drops {sum(row['kind'] == 'drop' for row in flagged)}")
    print(f"  on all languages together: {len(flagged) - len(languages)}")
    spikes = [row for row in languages if row["kind"] == "spike"]
    if spikes:
        by_bots = sum(row["bot_edits"] >= 0.5 * row["edits"] for row in spikes)
        print(f"  language spikes made mostly by bots: {by_bots} of {len(spikes)} ({by_bots / len(spikes):.0%})")

    print("\nLargest deviations")
    for row in sorted(flagged, key=lambda row: -abs(row["deviation"]))[:8]:
        print(
            f"  {row['minute']:%H:%M}  {row['series']:8} {row['kind']:5}  {row['edits']:4} edits, expected {row['expected']:6.1f}"
            f"  ({row['deviation']:+.1f} deviations, {row['bot_edits']} by bots)"
        )

    print(f"\nInjected bursts found ({TRIALS} trials each)")
    rng = random.Random(706)
    for extra in BURSTS:
        result = burst_detection(minutes, extra, rng)
        parts = [f"{group} languages {found}/{tried} ({found / tried:.0%})" for group, (found, tried) in result.items() if tried]
        print(f"  +{extra:3} edits in a minute: " + ", ".join(parts))


if __name__ == "__main__":
    main()
