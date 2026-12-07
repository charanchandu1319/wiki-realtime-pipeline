import sqlite3

import pandas as pd

pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 20)
conn = sqlite3.connect(r"D:\Wiki_Stream\wiki.db")

QUERIES = {
    "1. Event types": """
        SELECT type, COUNT(*) AS events,
               ROUND(100.0 * COUNT(*) / (SELECT COUNT(*) FROM edits), 1) AS pct
        FROM edits GROUP BY type ORDER BY events DESC
    """,
    "2. Edits per minute (last 15 min, edit + new only)": """
        SELECT strftime('%H:%M', event_ts) AS minute, COUNT(*) AS edits
        FROM edits
        WHERE type IN ('edit','new') AND event_ts >= datetime('now','-15 minutes')
        GROUP BY minute ORDER BY minute
    """,
    "3. Busiest wikis (last 30 min)": """
        SELECT wiki, COUNT(*) AS edits,
               ROUND(100.0 * SUM(is_bot) / COUNT(*), 1) AS bot_pct
        FROM edits
        WHERE type IN ('edit','new') AND event_ts >= datetime('now','-30 minutes')
        GROUP BY wiki ORDER BY edits DESC LIMIT 10
    """,
    "4. Bot vs human edits (all stored data)": """
        SELECT CASE WHEN is_bot = 1 THEN 'Bot' ELSE 'Human' END AS editor_type,
               COUNT(*) AS edits,
               ROUND(100.0 * COUNT(*) / (SELECT COUNT(*) FROM edits WHERE type IN ('edit','new')), 1) AS pct
        FROM edits WHERE type IN ('edit','new') GROUP BY editor_type
    """,
    "5. Trending articles (last 60 min, 3+ different editors)": """
        SELECT wiki, title, COUNT(*) AS edits, COUNT(DISTINCT user) AS editors
        FROM edits
        WHERE type = 'edit' AND namespace = 0
          AND wiki NOT IN ('commonswiki','wikidatawiki','wikifunctionswiki')
          AND event_ts >= datetime('now','-60 minutes')
        GROUP BY wiki, title HAVING editors >= 3
        ORDER BY editors DESC, edits DESC LIMIT 10
    """,
    "6. Pipeline latency per minute (exact seconds from edit to stored)": """
        SELECT strftime('%H:%M', ingested_at) AS minute,
               ROUND(AVG(MAX(delay_s, 0)), 2) AS avg_delay_s,
               ROUND(MAX(delay_s), 1) AS max_delay_s,
               COUNT(*) AS events
        FROM edits
        WHERE delay_s IS NOT NULL AND ingested_at >= datetime('now','-15 minutes')
        GROUP BY minute ORDER BY minute
    """,
    "7. Rejected events by reason": """
        SELECT reason, COUNT(*) AS n FROM bad_events GROUP BY reason ORDER BY n DESC
    """,
}

for name, sql in QUERIES.items():
    print(f"\n=== {name} ===")
    print(pd.read_sql_query(sql, conn).to_string(index=False))