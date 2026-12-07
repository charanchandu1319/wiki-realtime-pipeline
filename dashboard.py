import sqlite3
from datetime import datetime, timezone

import pandas as pd
import streamlit as st

DB = r"D:\Wiki_Stream\wiki.db"

st.set_page_config(page_title="Wikipedia Live Edits", layout="wide")
st.title("Wikipedia Live Edits")
st.caption("Real-time pipeline: Wikimedia EventStreams → Kafka → Python processor → SQLite → Streamlit. All times are UTC.")

window = st.sidebar.selectbox("Time window (minutes)", [15, 30, 60], index=1)
st.sidebar.write("The page refreshes every 5 seconds.")


def q(sql, params=()):
    conn = sqlite3.connect(DB, timeout=10)
    try:
        return pd.read_sql_query(sql, conn, params=params)
    finally:
        conn.close()


@st.fragment(run_every=5)
def dashboard(window):
    since = f"-{window} minutes"

    k = q(
        """SELECT COUNT(*) AS edits, COALESCE(SUM(is_bot), 0) AS bots,
                  COUNT(DISTINCT wiki) AS wikis
           FROM edits WHERE type IN ('edit','new') AND event_ts >= datetime('now', ?)""",
        (since,),
    ).iloc[0]
    if k["edits"] == 0:
        st.info("No edits in this window yet. Check that the producer and processor are running.")
        return

    last_min = q(
        "SELECT COUNT(*) AS n FROM edits WHERE type IN ('edit','new') AND event_ts >= datetime('now','-60 seconds')"
    ).iloc[0, 0]
    delay = q(
        """SELECT ROUND(AVG(MAX(delay_s, 0)), 1) AS d FROM edits
           WHERE delay_s IS NOT NULL AND event_ts >= datetime('now','-5 minutes')"""
    ).iloc[0, 0]
    rejected = q("SELECT COUNT(*) AS n FROM bad_events").iloc[0, 0]

    c1, c2, c3, c4, c5, c6 = st.columns(6)
    c1.metric("Edits, last 60 s", f"{last_min:,}")
    c2.metric(f"Edits, last {window} min", f"{int(k['edits']):,}")
    c3.metric("Bot share", f"{100 * k['bots'] / k['edits']:.1f}%")
    c4.metric("Active wikis", int(k["wikis"]))
    c5.metric("Avg delay (5 min)", f"{delay} s" if delay is not None else "n/a")
    c6.metric("Rejected events (total)", f"{int(rejected):,}")

    left, right = st.columns(2)

    with left:
        st.subheader("Edits per minute")
        per_min = q(
            """SELECT strftime('%H:%M', event_ts) AS minute, COUNT(*) AS edits
               FROM edits
               WHERE type IN ('edit','new') AND event_ts >= datetime('now', ?)
                 AND event_ts < strftime('%Y-%m-%d %H:%M:00', 'now')
               GROUP BY minute ORDER BY minute""",
            (since,),
        )
        st.line_chart(per_min.set_index("minute")["edits"])

    with right:
        st.subheader("Busiest wikis")
        wikis = q(
            """SELECT wiki, COUNT(*) AS edits,
                      ROUND(100.0 * SUM(is_bot) / COUNT(*), 1) AS bot_pct
               FROM edits
               WHERE type IN ('edit','new') AND event_ts >= datetime('now', ?)
               GROUP BY wiki ORDER BY edits DESC LIMIT 10""",
            (since,),
        )
        st.bar_chart(wikis, x="wiki", y="edits", sort="-edits")

    left2, right2 = st.columns(2)

    with left2:
        st.subheader("Trending articles (3+ editors)")
        trending = q(
            """SELECT wiki, title, COUNT(*) AS edits, COUNT(DISTINCT user) AS editors
               FROM edits
               WHERE type = 'edit' AND namespace = 0
                 AND wiki NOT IN ('commonswiki','wikidatawiki','wikifunctionswiki')
                 AND event_ts >= datetime('now', ?)
               GROUP BY wiki, title HAVING editors >= 3
               ORDER BY editors DESC, edits DESC LIMIT 10""",
            (since,),
        )
        if trending.empty:
            st.write("Nothing trending yet in this window.")
        else:
            st.dataframe(trending, hide_index=True, use_container_width=True)

    with right2:
        st.subheader("Bot share by wiki (top 10 busiest)")
        st.dataframe(wikis, hide_index=True, use_container_width=True)

    st.subheader("Pipeline health: average delay per minute (seconds)")
    health = q(
        """SELECT strftime('%H:%M', event_ts) AS minute,
                  ROUND(AVG(MAX(delay_s, 0)), 2) AS avg_delay_s
           FROM edits
           WHERE delay_s IS NOT NULL AND event_ts >= datetime('now','-30 minutes')
           GROUP BY minute ORDER BY minute"""
    )
    if not health.empty:
        st.line_chart(health.set_index("minute")["avg_delay_s"])

    st.caption(f"Last refreshed {datetime.now(timezone.utc):%H:%M:%S} UTC")


dashboard(window)