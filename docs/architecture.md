# Architecture

Kafka events → Consumer → SQLite deduplication + aggregation → Offset commit

## Local setup
```sh
pip install -r requirements.txt
python -m unittest
python consumer.py
```

## Container
Build with `docker build -t event-driven-data-pipeline .`.

## Limitations
Requires an external Kafka broker and events topic. Single local database.

CI is configured; successful execution must be verified in GitHub Actions.
