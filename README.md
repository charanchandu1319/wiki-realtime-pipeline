# Real-Time Wikipedia Edits Pipeline

A streaming data pipeline that ingests live edit events from Wikimedia EventStreams, queues them in Apache Kafka, validates and stores them with a Python processor, and shows live metrics in a Streamlit dashboard.

![Dashboard top](images/dashboard_top.png)
![Dashboard bottom](images/dashboard_bottom.png)

## Architecture
```
Wikimedia EventStreams (SSE)
        |
   producer.py  -->  Kafka topic "wiki_edits" (Docker)  -->  processor.py  -->  SQLite (wiki.db)  -->  dashboard.py (Streamlit)
                                                               |
                                                         bad_events table (rejected records)
```
1. **Producer** (`producer.py`): reads the public recent-changes stream, keeps the fields needed, and publishes JSON events to Kafka. It reconnects automatically if the stream drops.
2. **Kafka** (`docker-compose.yml`): a single-broker Kafka (KRaft mode) running in Docker. It decouples ingestion from processing and holds events while the processor is stopped.
3. **Processor** (`processor.py`): consumes events in batches, validates them, and writes them to SQLite. Invalid events go to a separate `bad_events` table with the reason.
4. **Dashboard** (`dashboard.py`): refreshes every 5 seconds with throughput, bot share, busiest wikis, trending articles, and pipeline latency.
5. **Analysis** (`live_queries.py`): SQL queries on the live database.

## Design decisions
- **At-least-once processing without duplicates.** Kafka offsets are committed manually, only after the database write succeeds. The table's primary key is (Kafka partition, offset) and inserts use `INSERT OR IGNORE`, so reprocessing after a crash cannot create duplicate rows.
- **Validation with a quarantine table.** Events are checked for valid JSON, a known event type, wiki, user, title, and a sensible timestamp (not in the future). Rejected events are stored with their reason instead of being dropped. The rejection paths were tested by sending deliberately malformed messages (`test_bad_events.py`).
- **Latency monitoring.** The processor records the exact delay between the edit time and the time it was stored (`delay_s`). The dashboard shows it for events from the last few minutes, so a catch-up backlog does not distort the figure.
- **Correct metrics.** The feed mixes event types. Only `edit` and `new` events count as edits, because `categorize` events and log entries carry no page-size change. For new pages the size change is the page length.

## What the data showed
- Event mix in a sample of about 52,000 events: 50.8% edits, 41.5% categorize events, 5.1% log events, and 2.6% new pages.
- Typical throughput was roughly 1,000 to 1,300 edits per minute (about 35 to 45 events per second including all event types).
- Steady-state delay from edit to storage was about 1 to 3 seconds.
- Wikimedia Commons and Wikidata were consistently the busiest wikis.
- Bot activity varied widely by wiki. Some smaller wikis were close to 100% bot edits, while English Wikipedia was around 5 to 15% depending on the window. The overall bot share ranged from about 30% to 56% depending on the period measured, so it should be read as a range and not a constant.

## Observed reliability
- The stream occasionally ended early ("Response ended prematurely"). The producer reconnected on its own after 5 seconds.
- During an interruption, throughput dipped for a few minutes and the delay spiked to about 100 seconds before returning to normal. The cause was not isolated (feed, producer, or processor).
- Validation was tested with deliberately malformed messages (`test_bad_events.py`), covering invalid JSON, missing fields, an unknown event type, and bad timestamps. Over the run, a handful of real events with every field empty were also caught and quarantined in the `bad_events` table instead of reaching the main table.

## How to run
```
pip install confluent-kafka requests streamlit pandas
docker compose up -d            # starts Kafka
python producer.py              # terminal 1
python processor.py             # terminal 2
streamlit run dashboard.py      # terminal 3
```
Update the file paths at the top of the scripts. Wikimedia requires a descriptive User-Agent header, which is set in `producer.py`; replace it with your own contact details.

## Limitations
- Events produced while the producer is disconnected are not replayed, so there are small gaps after reconnects.
- A single Kafka broker, a single partition, and SQLite (one writer) are fine for this volume but not for production scale.
- No data retention policy is implemented. The raw table grows by roughly 3 million rows per day.
- All timestamps are UTC. Statistics depend on the time of day, because activity varies by region.
- Bot flags come from the data source, and explanations for bot-heavy wikis are hypotheses, not findings.

## Tools
Python, Apache Kafka (Docker), SQLite, SQL, Streamlit, Wikimedia EventStreams
