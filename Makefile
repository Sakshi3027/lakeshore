PY ?= .venv/bin/python
LAKESHORE ?= .venv/bin/lakeshore

.PHONY: venv up down wipe check load truth test test-lab lint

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
