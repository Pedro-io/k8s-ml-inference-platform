# Atalhos do projeto. Rode `make help` para ver os comandos.
.DEFAULT_GOAL := help
COMPOSE := docker compose

.PHONY: help env up down clean ps logs

help: ## Lista os comandos disponíveis
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-10s %s\n", $$1, $$2}'

env: ## Cria o .env a partir do .env.example (não sobrescreve um .env existente)
	@test -f .env || (cp .env.example .env && echo ".env criado a partir do .env.example")

up: env ## Sobe tudo no Docker Compose e espera os serviços ficarem saudáveis
	$(COMPOSE) up -d --build --wait

down: ## Para os contêineres (mantém os dados)
	$(COMPOSE) down

clean: ## Para os contêineres e apaga os volumes (dados do banco)
	$(COMPOSE) down -v

ps: ## Mostra o estado dos contêineres
	$(COMPOSE) ps

logs: ## Acompanha os logs (ex.: make logs s=inference)
	$(COMPOSE) logs -f $(s)
