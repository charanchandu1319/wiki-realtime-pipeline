import json
import time

from confluent_kafka import Producer

p = Producer({"bootstrap.servers": "localhost:9092"})
now = int(time.time())

bad = [
    "this is not json",
    json.dumps({"type": "edit", "wiki": "enwiki", "title": "Test", "event_time": now}),  # no user
    json.dumps({"type": "weird", "wiki": "enwiki", "title": "Test", "user": "x", "event_time": now}),
    json.dumps({"type": "edit", "wiki": "enwiki", "title": "Test", "user": "x", "event_time": now + 99999}),
    json.dumps({"type": "edit", "wiki": "enwiki", "title": "Test", "user": "x", "event_time": -5}),
]
for m in bad:
    p.produce("wiki_edits", value=m)
p.flush()
print("Sent", len(bad), "bad messages")