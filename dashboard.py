"""Live dashboard for the Wikipedia edits pipeline.

Reads PostgreSQL only (never Kafka) and redraws itself every few seconds.

    streamlit run dashboard.py
"""

from datetime import datetime, timezone
from urllib.parse import quote

import altair as alt
import pandas as pd
import psycopg
import streamlit as st

from wikistream import config
from wikistream.languages import label as language_label

REFRESH_SECONDS = 5
LIVE_WITHIN_SECONDS = 30  # an edit newer than this means the pipeline is running
TREND_MINUTES = 30  # the two charts over time
RECENT_MINUTES = 10  # everything described as "recent"
CHART_HEIGHT = 270

# Chart colours: one colour per meaning, checked for colour-blind safety.
BLUE, ORANGE, RED = "#257de0", "#f47230", "#ec4647"
INK, INK_SOFT = "#191919", "#666666"
GRID, AXIS = "#e7e7e7", "#c2c2c2"

EDITOR_NAMES = {"registered": "Registered users", "bot": "Bots", "anonymous": "Not logged in"}


# --- database ---------------------------------------------------------------


def database_url():
    """From Streamlit's secrets when deployed, otherwise from the environment."""
    try:
        return st.secrets["DATABASE_URL"]
    except Exception:  # no secrets file, or no such key
        return config.DATABASE_URL


@st.cache_resource
def connection():
    return psycopg.connect(database_url(), autocommit=True, prepare_threshold=None, connect_timeout=10)


def query(sql, params=None):
    """Run a query and return a DataFrame. Reconnects once if the connection dropped."""
    for attempt in (1, 2):
        try:
            with connection().cursor() as cursor:
                cursor.execute(sql, params)
                return pd.DataFrame(cursor.fetchall(), columns=[column.name for column in cursor.description])
        except psycopg.OperationalError:
            connection.clear()
            if attempt == 2:
                raise


OVERVIEW = "SELECT max(event_time) AS latest, count(*) AS total FROM wiki.edits"

RECENT = """
    SELECT count(*) FILTER (WHERE event_time > %(anchor)s - interval '1 minute')::int AS last_minute,
           count(DISTINCT language)::int                                              AS languages,
           coalesce(avg((editor_type = 'bot')::int), 0)::float                        AS bot_share,
           (percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM stored_at - event_time))
                FILTER (WHERE event_time > %(anchor)s - interval '1 minute'))::float  AS delay_seconds
    FROM   wiki.edits
    WHERE  event_time > %(anchor)s - make_interval(mins => %(recent)s)
"""

# From the stream processor's table. Completed minutes only, so the line does
# not dip while the current minute fills.
PER_MINUTE = """
    SELECT minute,
           sum(edits)::int            AS edits,
           sum(bot_edits)::int        AS bot_edits,
           sum(bytes_added)::bigint   AS bytes_added,
           sum(bytes_removed)::bigint AS bytes_removed
    FROM   wiki.edits_per_minute
    WHERE  minute >= date_trunc('minute', %(anchor)s) - make_interval(mins => %(trend)s)
      AND  minute <  date_trunc('minute', %(anchor)s)
    GROUP  BY minute
    ORDER  BY minute
"""

TOP_LANGUAGES = """
    SELECT language, sum(edits)::int AS edits
    FROM   wiki.edits_per_minute
    WHERE  minute > %(anchor)s - make_interval(mins => %(recent)s)
    GROUP  BY language
    ORDER  BY edits DESC, language
    LIMIT  10
"""

EDITORS = """
    SELECT editor_type, count(*)::int AS edits
    FROM   wiki.edits
    WHERE  event_time > %(anchor)s - make_interval(mins => %(recent)s)
    GROUP  BY editor_type
"""

LARGEST = """
    SELECT event_time, language, title, editor_type, bytes_changed
    FROM   wiki.edits
    WHERE  event_time > %(anchor)s - make_interval(mins => %(recent)s)
      AND  namespace = 0
    ORDER  BY abs(bytes_changed) DESC
    LIMIT  10
"""


# --- charts -----------------------------------------------------------------


def styled(chart, height):
    return (
        chart.properties(height=height)
        .configure_view(stroke=None)
        .configure_axis(
            gridColor=GRID, domainColor=AXIS, tickColor=AXIS,
            labelColor=INK_SOFT, titleColor=INK_SOFT,
            labelFontSize=12, titleFontSize=12, titleFontWeight="normal",
        )
        .configure_legend(labelColor=INK_SOFT, labelFontSize=12, symbolStrokeWidth=3)
    )  # fmt: skip


def time_axis(window):
    """Shared x axis of the two time charts, with a fixed domain."""
    return alt.X(
        "minute:T",
        title=None,
        scale=alt.Scale(type="utc", domain=list(window)),
        axis=alt.Axis(format="%H:%M", grid=False, tickCount=6, tickMinStep=60_000, labelFlush=True),
    )


def edits_per_minute_chart(per_minute, window):
    """Two lines over time: edits by people and by bots."""
    data = pd.DataFrame(
        {
            "minute": per_minute["minute"],
            "Time (UTC)": per_minute["minute"].dt.strftime("%H:%M"),
            "People": per_minute["edits"] - per_minute["bot_edits"],
            "Bots": per_minute["bot_edits"],
        }
    )
    lines = (
        alt.Chart(data)
        .transform_fold(["People", "Bots"], as_=["Editor", "Edits"])
        .mark_line(strokeWidth=2, strokeCap="round", strokeJoin="round")
        .encode(
            x=time_axis(window),
            y=alt.Y("Edits:Q", title="Edits per minute"),
            color=alt.Color(
                "Editor:N",
                scale=alt.Scale(domain=["People", "Bots"], range=[BLUE, ORANGE]),
                legend=alt.Legend(title=None, orient="top"),
            ),
        )
    )
    # A vertical line that follows the pointer and shows both values.
    hover = alt.selection_point(fields=["minute"], nearest=True, on="pointerover", clear="pointerout", empty=False)
    pointer_line = (
        alt.Chart(data)
        .mark_rule(color=AXIS)
        .encode(
            x=time_axis(window),
            opacity=alt.condition(hover, alt.value(1), alt.value(0)),
            tooltip=["Time (UTC)", alt.Tooltip("People:Q", format=","), alt.Tooltip("Bots:Q", format=",")],
        )
        .add_params(hover)
    )
    return styled(lines + pointer_line, height=CHART_HEIGHT)


def bytes_chart(per_minute, window):
    """Bars up for text added, bars down for text removed."""
    data = pd.DataFrame(
        {
            "minute": per_minute["minute"],
            "Time (UTC)": per_minute["minute"].dt.strftime("%H:%M"),
            "Added": per_minute["bytes_added"],
            "Removed": -per_minute["bytes_removed"],
        }
    )
    bars = (
        alt.Chart(data)
        .transform_fold(["Added", "Removed"], as_=["Direction", "Bytes"])
        .mark_bar(size=8, cornerRadiusEnd=3)
        .encode(
            x=time_axis(window),
            y=alt.Y(
                "Bytes:Q",
                title="Bytes per minute",
                axis=alt.Axis(labelExpr="datum.value == 0 ? '0' : format(datum.value, '~s')"),
            ),
            color=alt.Color(
                "Direction:N",
                scale=alt.Scale(domain=["Added", "Removed"], range=[BLUE, RED]),
                legend=alt.Legend(title=None, orient="top", symbolType="square"),
            ),
            tooltip=["Time (UTC)", alt.Tooltip("Added:Q", format=","), alt.Tooltip("Removed:Q", format=",")],
        )
    )
    return styled(bars, height=CHART_HEIGHT)


def ranked_bars(data, value, text_format, tooltip_title):
    """Horizontal bars, largest first, one colour, with the value at the tip."""
    longest = float(data[value].max() or 1)
    base = alt.Chart(data).encode(
        y=alt.Y(
            "label:N",
            sort=alt.EncodingSortField(value, order="descending"),
            title=None,
            axis=alt.Axis(labelLimit=190, ticks=False, domain=False, labelColor=INK, labelPadding=8),
        ),
        # No value axis: each bar carries its own number. The extra room on
        # the right keeps that number inside the chart.
        x=alt.X(f"{value}:Q", axis=None, scale=alt.Scale(domain=[0, longest * 1.2])),
        tooltip=[alt.Tooltip("label:N", title=tooltip_title), alt.Tooltip(f"{value}:Q", format=text_format)],
    )
    bars = base.mark_bar(color=BLUE, size=16, cornerRadiusEnd=4)
    numbers = base.mark_text(align="left", dx=6, color=INK, fontSize=12).encode(
        text=alt.Text(f"{value}:Q", format=text_format)
    )
    return styled(bars + numbers, height=max(110, 28 * len(data) + 10))


# --- page -------------------------------------------------------------------

st.set_page_config(page_title="Wikipedia Live Edits", layout="wide")

st.title("Wikipedia Live Edits")
st.caption(
    "Every edit to Wikipedia, in every language, seconds after it is made. "
    "Source: Wikimedia EventStreams, through Kafka into PostgreSQL."
)


@st.fragment(run_every=REFRESH_SECONDS)
def live_view():
    try:
        overview = query(OVERVIEW).iloc[0]
        if not overview["total"]:
            st.info("Waiting for the first edits to arrive. This page checks again every few seconds.")
            return

        # Windows are anchored to the newest stored edit, so the page stays
        # complete when the pipeline is paused.
        latest = pd.Timestamp(overview["latest"]).tz_convert("UTC")
        params = {"anchor": latest.to_pydatetime(), "recent": RECENT_MINUTES, "trend": TREND_MINUTES}
        recent = query(RECENT, params).iloc[0]
        per_minute = query(PER_MINUTE, params)
        top_languages = query(TOP_LANGUAGES, params)
        editors = query(EDITORS, params)
        largest = query(LARGEST, params)
    except psycopg.errors.UndefinedTable:
        st.info("Waiting for the pipeline to create its tables. This page checks again every few seconds.")
        return
    except psycopg.Error:
        st.warning("The database cannot be reached right now. This page tries again every few seconds.")
        return

    if len(per_minute):
        per_minute["minute"] = pd.to_datetime(per_minute["minute"], utc=True)

    # Fixed x domain for the time charts: the 30 completed minutes before the
    # current one, padded by half a minute. ISO strings, because a numeric
    # domain does not render correctly on a UTC scale.
    current_minute = latest.floor("min")
    window = [
        (current_minute - pd.Timedelta(minutes=TREND_MINUTES, seconds=30)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        (current_minute - pd.Timedelta(seconds=30)).strftime("%Y-%m-%dT%H:%M:%SZ"),
    ]

    # --- status ---
    seconds_ago = max(0, (datetime.now(timezone.utc) - latest).total_seconds())
    if seconds_ago <= LIVE_WITHIN_SECONDS:
        st.markdown(
            f":green[●] **Live** · newest edit {seconds_ago:.0f} s ago · this page refreshes every {REFRESH_SECONDS} s"
        )
    else:
        st.markdown(
            f":orange[●] **Paused** · the pipeline is not running. "
            f"Showing the last data it collected, up to {latest:%d %b %Y, %H:%M} UTC."
        )

    # --- summary numbers ---
    delay = recent["delay_seconds"]
    tiles = st.columns(5)
    tiles[0].metric("Edits in the last minute", f"{int(recent['last_minute']):,}", border=True)
    tiles[1].metric("Edits stored", f"{int(overview['total']):,}", border=True, help="Rows in the table wiki.edits.")
    tiles[2].metric(
        "Languages active", f"{int(recent['languages']):,}", border=True,
        help=f"Language editions with at least one edit in the last {RECENT_MINUTES} minutes.",
    )  # fmt: skip
    tiles[3].metric(
        "Edits by bots", f"{recent['bot_share']:.0%}", border=True,
        help=f"Share of the edits in the last {RECENT_MINUTES} minutes made by bots.",
    )  # fmt: skip
    tiles[4].metric(
        "Feed to database", "–" if pd.isna(delay) else f"{delay:.1f} s", border=True,
        help="Typical time from Wikimedia publishing an edit to the row being stored (median, last minute).",
    )  # fmt: skip

    # --- charts ---
    # height="stretch" makes the two cards of a row equally tall.
    from_processor = "From the stream processor's per-minute totals."
    left, right = st.columns([3, 2])
    with left.container(border=True, height="stretch"):
        st.subheader("Edits per minute")
        st.caption(f"People and bots, last {TREND_MINUTES} minutes. {from_processor}")
        if len(per_minute):
            st.altair_chart(edits_per_minute_chart(per_minute, window), width="stretch")
        else:
            st.info("The first full minute is still being collected.")
    with right.container(border=True, height="stretch"):
        st.subheader("Most active languages")
        st.caption(f"Edits in the last {RECENT_MINUTES} minutes. {from_processor}")
        if len(top_languages):
            top_languages["label"] = top_languages["language"].map(language_label)
            st.altair_chart(ranked_bars(top_languages, "edits", ",", "Language"), width="stretch")
        else:
            st.info("The first totals are still being collected.")

    left, right = st.columns([3, 2])
    with left.container(border=True, height="stretch"):
        st.subheader("Text added and removed")
        st.caption(f"Bytes per minute, last {TREND_MINUTES} minutes. {from_processor}")
        if len(per_minute):
            st.altair_chart(bytes_chart(per_minute, window), width="stretch")
        else:
            st.info("The first full minute is still being collected.")
    with right.container(border=True, height="stretch"):
        st.subheader("Who is editing")
        st.caption(f"Share of edits in the last {RECENT_MINUTES} minutes.")
        editors["label"] = editors["editor_type"].map(EDITOR_NAMES)
        editors["share"] = editors["edits"] / editors["edits"].sum()
        st.altair_chart(ranked_bars(editors, "share", ".0%", "Editor"), width="stretch")

    # --- largest changes ---
    with st.container(border=True):
        st.subheader("Largest changes to articles")
        st.caption(f"The ten biggest additions or removals in the last {RECENT_MINUTES} minutes.")
        times = pd.to_datetime(largest["event_time"], utc=True)
        st.dataframe(
            pd.DataFrame(
                {
                    "Time (UTC)": times.dt.strftime("%H:%M:%S"),
                    "Language": largest["language"].map(language_label),
                    "Article": largest["title"],
                    "Change (bytes)": largest["bytes_changed"].map(lambda change: f"{change:+,}"),
                    "Editor": largest["editor_type"].map(EDITOR_NAMES),
                    "Link": [
                        f"https://{language}.wikipedia.org/wiki/{quote(title.replace(' ', '_'))}"
                        for language, title in zip(largest["language"], largest["title"])
                    ],
                }
            ),
            hide_index=True,
            width="stretch",
            column_config={"Link": st.column_config.LinkColumn(display_text="Open")},
        )

    # --- the same numbers as tables ---
    with st.expander("Numbers behind the charts"):
        if len(per_minute):
            st.dataframe(
                pd.DataFrame(
                    {
                        "Minute (UTC)": per_minute["minute"].dt.strftime("%H:%M"),
                        "Edits": per_minute["edits"],
                        "By bots": per_minute["bot_edits"],
                        "Bytes added": per_minute["bytes_added"],
                        "Bytes removed": per_minute["bytes_removed"],
                    }
                ).iloc[::-1],
                hide_index=True,
                width="stretch",
            )
        if len(top_languages):
            st.dataframe(
                top_languages[["label", "edits"]].rename(columns={"label": "Language", "edits": "Edits"}),
                hide_index=True,
                width="stretch",
            )
        st.dataframe(
            editors[["label", "edits"]].rename(columns={"label": "Editor", "edits": "Edits"}),
            hide_index=True,
            width="stretch",
        )


live_view()

st.caption("Data: Wikimedia EventStreams, recent changes. All times are in UTC.")
