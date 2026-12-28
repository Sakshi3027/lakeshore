# lakeshore

Change data capture from Postgres into an Apache Iceberg lakehouse. Every committed change reaches the lake once, in order, through crashes, and a checker proves it against an answer key.

Built step by step. The full write up lands with the last step.

## Running it

```
make venv
make up        # Postgres, Kafka, S3 storage and the Iceberg catalog, all local
make load      # a minute of shop traffic, with schema changes, written to runs/truth.jsonl
make truth     # replay the truth log and check it equals Postgres
```

See [docs/design.md](docs/design.md) for what lakeshore promises and how each promise is checked.
