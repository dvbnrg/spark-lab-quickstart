.PHONY: help up down restart ps logs submit e2e shell clean

COMPOSE        := docker compose
MASTER_SVC     := spark-master
MASTER_URL     := spark://spark-master:7077
SCRIPT_HOST    := demo.py
SCRIPT_IN_CONT := /opt/spark/work-app/demo.py

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  %-10s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

up: ## Start Spark master and workers
	$(COMPOSE) up -d

down: ## Stop and remove containers and network
	$(COMPOSE) down

restart: down up ## Restart the Spark cluster

ps: ## Show container status
	$(COMPOSE) ps

logs: ## Follow cluster logs
	$(COMPOSE) logs -f

submit: up ## Submit demo.py to the Spark cluster
	@test -f $(SCRIPT_HOST) || (echo "Missing $(SCRIPT_HOST)" && exit 1)
	$(COMPOSE) exec -T $(MASTER_SVC) /opt/spark/bin/spark-submit \
		--master $(MASTER_URL) \
		$(SCRIPT_IN_CONT)

e2e: ## Full end-to-end run (up, submit, down)
	$(MAKE) submit; rc=$$?; $(MAKE) down; exit $$rc

shell: ## Open an interactive shell in spark-master
	$(COMPOSE) exec $(MASTER_SVC) /bin/bash

clean: down ## Remove containers, volumes, and orphans
	$(COMPOSE) down -v --remove-orphans