PY ?= .venv/bin/python
LAKESHORE ?= .venv/bin/lakeshore

.PHONY: venv up down wipe check load truth test test-lab lint capture-build capture capture-check capture-crash capture-kafka kafka-crash write lake-check lake-crash mirror mirror-check verify chaos maintain query status dashboard backfill

venv:
	python3 -m venv .venv && .venv/bin/pip install -q -e ".[dev]"

up:
	$(LAKESHORE) up

down:
	$(LAKESHORE) down

wipe:
	$(LAKESHORE) down --wipe

check:
	$(LAKESHORE) check

load:
	$(LAKESHORE) load --seconds 60

truth:
	$(LAKESHORE) truth

test:
	$(PY) -m pytest -q

test-lab:
	$(PY) -m pytest -q -m lab

lint:
	.venv/bin/ruff check .

capture-build:
	cd capture && go build -o ../bin/capture .

capture: capture-build
	./bin/capture -out runs/changes.jsonl

capture-check:
	$(LAKESHORE) capture-check

capture-crash: capture-build
	./scripts/capture-crash.sh

capture-kafka: capture-build
	./bin/capture -sink kafka

kafka-crash: capture-build
	./scripts/kafka-crash.sh

write:
	$(LAKESHORE) write

lake-check:
	$(LAKESHORE) lake-check

lake-crash: capture-build
	./scripts/lake-crash.sh

mirror:
	$(LAKESHORE) mirror

mirror-check:
	$(LAKESHORE) mirror-check --source

verify:
	$(LAKESHORE) verify --source

chaos: capture-build
	$(LAKESHORE) chaos --seeds 1 2 3 4 5 --out runs/chaos --summary docs/chaos.md

maintain:
	$(LAKESHORE) maintain

query:
	$(LAKESHORE) query "$(SQL)"

status:
	$(LAKESHORE) status

dashboard:
	$(LAKESHORE) dashboard --run runs/chaos/seed-1.json --out docs/dashboard

backfill: capture-build
	./scripts/backfill.sh
