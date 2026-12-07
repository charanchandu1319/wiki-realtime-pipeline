import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer

DB_PATH = Path(r"D:\Wiki_Stream\wiki.db")
TOPIC = "wiki_edits"
VALID_TYPES = {"edit", "new", "log", "categorize"}

conn = sqlite3.connect(DB_PATH)
conn.execute("PRAGMA journal_mode=WAL")
conn.executescript("""
CREATE TABLE IF NOT EXISTS edits (
    kafka_partition INTEGER,
    kafka_offset    INTEGER,
    event_id        INTEGER,
    type            TEXT,
    wiki            TEXT,
    title           TEXT,
    user            TEXT,
    is_bot          INTEGER,
    is_minor        INTEGER,
    namespace       INTEGER,
    old_length      INTEGER,
    new_length      INTEGER,
    byte_change     INTEGER,
    event_time      INTEGER,
    event_ts        TEXT,
    ingested_at     TEXT,
    PRIMARY KEY (kafka_partition, kafka_offset)
);
CREATE TABLE IF NOT EXISTS bad_events (
    kafka_partition INTEGER,
    kafka_offset    INTEGER,
    reason          TEXT,
    raw             TEXT,
    ingested_at     TEXT,
    PRIMARY KEY (kafka_partition, kafka_offset)
);
CREATE INDEX IF NOT EXISTS idx_edits_ts ON edits(event_ts);
""")
try:
    conn.execute("ALTER TABLE edits ADD COLUMN delay_s REAL")  # exact delay in seconds
except sqlite3.OperationalError:
    pass  # column already exists
conn.commit()

INSERT_EDIT = """
INSERT OR IGNORE INTO edits (
    kafka_partition, kafka_offset, event_id, type, wiki, title, user,
    is_bot, is_minor, namespace, old_length, new_length, byte_change,
    event_time, event_ts, ingested_at, delay_s
) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
"""


def validate(ev):
    """Return (clean_record, None) if valid, else (None, reason)."""
    if not isinstance(ev, dict):
        return None, "not_an_object"
    if not ev.get("wiki"):
        return None, "missing_wiki"
    if ev.get("type") not in VALID_TYPES:
        return None, "unknown_type"
    if not ev.get("user"):
        return None, "missing_user"
    if not ev.get("title"):
        return None, "missing_title"
    t = ev.get("event_time")
    if not isinstance(t, int) or t <= 0:
        return None, "bad_timestamp"
    if t > time.time() + 300:
        return None, "timestamp_in_future"

    old, new = ev.get("old_length"), ev.get("new_length")
    if ev.get("type") == "new" and isinstance(new, int):
        change = new
    elif isinstance(old, int) and isinstance(new, int):
        change = new - old
    else:
        change = None

    ev = dict(ev)
    ev["byte_change"] = change
    return ev, None


consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "processor",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
consumer.subscribe([TOPIC])

total_good = total_bad = 0
win_good = win_bad = 0
win_latency = 0.0
last_report = time.time()
print("Processor started. Press Ctrl+C to stop.")

try:
    while True:
        msgs = consumer.consume(num_messages=500, timeout=1.0)
        if not msgs:
            continue

        now = time.time()
        now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        good_rows, bad_rows = [], []

        for m in msgs:
            if m.error():
                print("Kafka error:", m.error())
                continue
            p, o = m.partition(), m.offset()
            raw = m.value().decode("utf-8", errors="replace")
            try:
                ev = json.loads(raw)
            except json.JSONDecodeError:
                bad_rows.append((p, o, "invalid_json", raw[:500], now_str))
                continue

            rec, reason = validate(ev)
            if reason:
                bad_rows.append((p, o, reason, raw[:500], now_str))
                continue

            event_ts = datetime.fromtimestamp(rec["event_time"], tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            delay = round(now - rec["event_time"], 3)
            good_rows.append((
                p, o, rec.get("event_id"), rec["type"], rec["wiki"], rec["title"], rec["user"],
                int(rec.get("is_bot", False)), int(rec.get("is_minor", False)), rec.get("namespace"),
                rec.get("old_length"), rec.get("new_length"), rec["byte_change"],
                rec["event_time"], event_ts, now_str, delay,
            ))
            win_latency += delay

        conn.executemany(INSERT_EDIT, good_rows)
        conn.executemany("INSERT OR IGNORE INTO bad_events VALUES (?,?,?,?,?)", bad_rows)
        conn.commit()
        consumer.commit(asynchronous=False)

        total_good += len(good_rows); total_bad += len(bad_rows)
        win_good += len(good_rows); win_bad += len(bad_rows)

        if now - last_report >= 10:
            secs = now - last_report
            avg_lat = win_latency / win_good if win_good else 0
            print(f"{time.strftime('%H:%M:%S')}  stored {win_good / secs:6.1f}/s  "
                  f"rejected {win_bad}  avg delay {avg_lat:5.1f}s  |  total stored {total_good}, rejected {total_bad}")
            win_good = win_bad = 0
            win_latency = 0.0
            last_report = now
except KeyboardInterrupt:
    print("Stopping...")
finally:
    consumer.close()
    conn.close()