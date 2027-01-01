# The commands of the project. `make` alone lists them.

RUFF := ruff@0.17.8
PROJECTS := data_synthesizer fraud_prevention_pipeline risk_viewer model_watch case_desk \
	ml_and_experimentation
# These have tests that need a PostgreSQL. Without one, pytest skips them.
WITH_POSTGRES := fraud_prevention_pipeline risk_viewer model_watch case_desk
STACK := docker compose --profile bench
ML := uv run --directory ml_and_experimentation fraud-ml
EXPERIMENT := uv run --project fraud_prevention_pipeline --with-editable ./data_synthesizer python

# A build adds a record with its time to the image. Since version 29, Docker counts this as a new
# image, and `up` would replace the containers of a system that has not changed.
# https://docs.docker.com/build/metadata/attestations/slsa-provenance/
export BUILDX_NO_DEFAULT_ATTESTATIONS := 1

.DEFAULT_GOAL := help

##@ Run the system
.PHONY: up down clean logs scenario check bench bench-monitor bench-cases
up:  ## build and start everything, then open http://127.0.0.1:8501, :8502 and :8503
	docker compose up --build --detach --wait
down:  ## stop it and keep its data
	$(STACK) down
clean:  ## stop it and delete its data and images
	$(STACK) down --volumes --rmi all --remove-orphans
logs:  ## follow the logs
	docker compose logs --follow --tail 20
scenario:  ## change the running bank: make scenario FILE=scenarios/02-prices-rise.yaml
	@curl --silent --show-error --fail-with-body --data-binary "@$(FILE)" \
		--header "Content-Type: application/yaml" http://$$(docker compose port simulator 8000)/scenario
	@echo
check:  ## compare every stored row with the simulation
	docker compose run --rm bench check
bench:  ## measure speed, memory and crashes on a second stack
	uv run benchmarks/run.py
bench-monitor:  ## measure how soon the monitoring finds each change (20 minutes)
	$(EXPERIMENT) benchmarks/monitor.py
bench-cases:  ## measure what the case analysis adds to a score (4 minutes)
	$(EXPERIMENT) benchmarks/cases.py

##@ Change the code
.PHONY: editor lint format test test-postgres test-web $(PROJECTS)
editor:  ## open the pipelines in the MageML editor at http://localhost:6789
	uv run --project fraud_prevention_pipeline mage start fraud_prevention_pipeline
lint:  ## check style and configuration
	uvx $(RUFF) check .
	uvx $(RUFF) format --check .
	docker compose --profile bench config --quiet
format:  ## fix what the linter can fix
	uvx $(RUFF) check --fix .
	uvx $(RUFF) format .
test: $(PROJECTS) test-web  ## run the tests of all projects
$(PROJECTS):
	uv run --directory $@ pytest
test-web:  ## run the tests of the shared scripts, with Node.js
	node --test web_kit/tests/*.mjs
test-postgres:  ## run the tests that need a PostgreSQL, with one in Docker
	docker run --detach --rm --name fraud-test-postgres --publish 127.0.0.1:15433:5432 \
		--tmpfs /var/lib/postgresql --env POSTGRES_DB=fraud --env POSTGRES_USER=fraud \
		--env POSTGRES_PASSWORD=local-only postgres:19.0-alpine
	until docker exec fraud-test-postgres pg_isready -h 127.0.0.1 -U fraud; do sleep 1; done
	status=0; for project in $(WITH_POSTGRES); do \
		TEST_POSTGRES_PORT=15433 uv run --directory $$project pytest || status=1; done; \
		docker stop fraud-test-postgres; exit $$status

##@ Change the model and the figures
.PHONY: data calibrate train study tools example figures
data:  ## download the real payments (151 MB)
	$(ML) download
calibrate: data  ## measure them for the simulator, and compare both
	$(ML) calibrate
	$(ML) reference
	$(ML) compare
train:  ## train the scorecard on simulated days (13 minutes)
	$(ML) train
	$(ML) example
study:  ## repeat the test on other banks and harder fraud (an hour)
	$(ML) study
tools:  ## measure what the tools of CatBoost cost and what they say (6 minutes)
	$(ML) tools
example:  ## compute the results that the tests of both web apps show
	$(EXPERIMENT) benchmarks/monitor.py --example
	$(EXPERIMENT) benchmarks/cases.py --example
figures:  ## draw the charts and diagrams of the documentation
	uv run docs/figures/charts.py
	uv run docs/figures/diagrams.py

.PHONY: help
help:
	@awk 'BEGIN { FS = ":.*## " } \
		/^##@/ { printf "\n%s\n", substr($$0, 5) } \
		/^[a-z-]+:.*## / { printf "  %-14s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)
