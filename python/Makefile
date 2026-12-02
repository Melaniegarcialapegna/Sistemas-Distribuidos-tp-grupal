SHELL := /bin/bash
PWD := $(shell pwd)

up:
	mkdir -p output
	COMPOSE_HTTP_TIMEOUT=300 docker compose -f docker-compose.yaml up --build --remove-orphans --detach
	docker compose -f docker-compose.yaml logs --follow
.PHONY: up

down:
	docker compose -f docker-compose.yaml stop -t 5
	docker compose -f docker-compose.yaml down -v --remove-orphans
	@if [ -d state ]; then rm -rf state 2>/dev/null || docker run --rm -v "$(PWD)/state:/state" alpine sh -c "rm -rf /state/* && chmod 777 /state" && rm -rf state; fi
.PHONY: down

logs:
	docker compose -f docker-compose.yaml logs --follow
.PHONY: logs

PERCENTAGE ?= 10

download:
	docker compose -f docker-compose-download.yaml run --rm -e DOWNLOAD_PERCENTAGE=$(PERCENTAGE) downloader
.PHONY: download

clean-data:
	@mkdir -p state output
	@if ! find state output -mindepth 1 -maxdepth 1 -exec rm -rf -- {} + 2>/dev/null; then \
		docker run --rm \
			-v "$(PWD)/state:/state" \
			-v "$(PWD)/output:/output" \
			alpine sh -c 'find /state /output -mindepth 1 -maxdepth 1 -exec rm -rf -- {} +'; \
	fi
.PHONY: clean-data

test: clean-data
	python3 validation/scenario.py docker-compose.yaml --run --timeout 100000
.PHONY: test

clean-logs:
	make up | python3 purge_logs.py
.PHONY: clean-logs

switch:
	@echo Escenarios de prueba:
	@echo "1) Un cliente, una sola réplica de cada elemento"
	@echo "2) Múltiples clientes, una sola réplica de cada elemento"
	@echo "3) Un cliente, múltiples réplicas de algunos elementos"
	@echo "4) Múltiples clientes, múltiples réplicas de todos los elementos"
	@read -p "Selecciona uno [1-4]: " option;	\
	cp ./scenarios/$${option}.yaml docker-compose.yaml
.PHONY: switch
