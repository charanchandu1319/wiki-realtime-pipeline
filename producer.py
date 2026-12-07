import json
import time

import requests
from confluent_kafka import Producer

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
TOPIC = "wiki_edits"
HEADERS = {"User-Agent": "wiki-stream-learning/0.1 (https://github.com/charanchandu1319)"}

producer = Producer({"bootstrap.servers": "localhost:9092"})


def slim(ev):
    """Keep only the fields we need."""
    length = ev.get("length") or {}
    return {
        "event_id": ev.get("id"),
        "type": ev.get("type"),
        "wiki": ev.get("wiki"),
        "title": ev.get("title"),
        "user": ev.get("user"),
        "is_bot": bool(ev.get("bot")),
        "is_minor": bool(ev.get("minor")),
        "namespace": ev.get("namespace"),
        "old_length": length.get("old"),
        "new_length": length.get("new"),
        "event_time": ev.get("timestamp"),
    }


sent, last_report = 0, time.time()
while True:
    try:
        with requests.get(URL, headers=HEADERS, stream=True, timeout=60) as r:
            r.raise_for_status()
            print("Connected to Wikimedia stream")
            for line in r.iter_lines():
                if not line or not line.startswith(b"data:"):
                    continue
                try:
                    ev = json.loads(line[5:])
                except json.JSONDecodeError:
                    continue
                msg = slim(ev)
                producer.produce(TOPIC, key=str(msg["wiki"]), value=json.dumps(msg))
                producer.poll(0)
                sent += 1
                if time.time() - last_report >= 10:
                    print(f"{time.strftime('%H:%M:%S')}  sent {sent} events so far")
                    last_report = time.time()
    except Exception as e:
        print("Stream error:", e, "- reconnecting in 5 s")
        time.sleep(5)