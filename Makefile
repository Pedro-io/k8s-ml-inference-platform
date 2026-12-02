# Atalhos do projeto. Rode `make help` para ver os comandos.
.DEFAULT_GOAL := help
COMPOSE := docker compose

# Kubernetes local (kind). Versões fixadas para o cluster sair igual em qualquer máquina.
CLUSTER             := sdcn
GATEWAY_API_VERSION := v1.6.3
TRAEFIK_CHART       := 42.4.1
METRICS_CHART       := 3.14.0

.PHONY: help env up down clean ps logs cluster cluster-status cluster-delete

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

cluster: ## Cria o cluster kind com Traefik (Gateway API) e metrics-server
	@kind get clusters 2>/dev/null | grep -qx $(CLUSTER) || kind create cluster --config k8s/cluster/kind-config.yaml
	kubectl config use-context kind-$(CLUSTER)
	kubectl apply --server-side -f https://github.com/kubernetes-sigs/gateway-api/releases/download/$(GATEWAY_API_VERSION)/standard-install.yaml
	helm repo add traefik https://traefik.github.io/charts --force-update
	helm repo add metrics-server https://kubernetes-sigs.github.io/metrics-server/ --force-update
	helm upgrade --install traefik traefik/traefik --version $(TRAEFIK_CHART) \
		--namespace traefik --create-namespace -f k8s/cluster/traefik-values.yaml --wait
	helm upgrade --install metrics-server metrics-server/metrics-server --version $(METRICS_CHART) \
		--namespace kube-system -f k8s/cluster/metrics-server-values.yaml --wait

cluster-status: ## Mostra nós, pods de infraestrutura e o Gateway
	kubectl get nodes
	kubectl get pods -n traefik
	kubectl get pods -n kube-system -l app.kubernetes.io/name=metrics-server
	kubectl get gatewayclass,gateway -A

cluster-delete: ## Apaga o cluster kind
	kind delete cluster --name $(CLUSTER)
