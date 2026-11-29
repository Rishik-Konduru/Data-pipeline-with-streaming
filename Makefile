.PHONY: install up replay down logs producer stream fixtures dashboards test integration smoke lint

REPLAY_ARGS := --replay tests/fixtures/gtfs --backfill --loop

install:        ## local virtualenv dependencies (Python 3.11+, Java 17+ for Spark)
	pip install -r requirements-dev.txt

up:             ## full stack in Docker, polling the live MTA feeds
	docker compose up -d --build

replay:         ## full stack in Docker, replaying the recorded fixtures (no network needed)
	PRODUCER_ARGS="$(REPLAY_ARGS)" docker compose up -d --build

down:           ## stop everything and delete topics, tables and checkpoints
	docker compose down -v

logs:
	docker compose logs -f producer stream

producer:       ## run the producer on the host against docker compose's Redpanda
	python -m mta_stream.producer

stream:         ## run the Spark job on the host against docker compose's Redpanda and Postgres
	python -m mta_stream.stream_job --checkpoints .checkpoints

fixtures:       ## regenerate tests/fixtures/gtfs (deterministic)
	python scripts/make_fixtures.py --out tests/fixtures/gtfs

dashboards:     ## regenerate grafana/dashboards/*.json from scripts/build_dashboards.py
	python scripts/build_dashboards.py grafana/dashboards

test:           ## unit tests (Spark runs in local mode)
	pytest -q

integration:    ## needs: docker compose up -d --wait redpanda postgres
	pytest -q -m integration

smoke:          ## needs: make replay
	python scripts/smoke_test.py

lint:
	ruff check .
