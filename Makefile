# Atalhos do projeto. Rode `make help` para ver os comandos.
.DEFAULT_GOAL := help
COMPOSE := docker compose

# Kubernetes local (kind). Versões fixadas para o cluster sair igual em qualquer máquina.
CLUSTER             := sdcn
GATEWAY_API_VERSION := v1.6.3
TRAEFIK_CHART       := 42.4.1
METRICS_CHART       := 3.14.0
MONITORING_CHART    := 96.2.1
# Imagem do TeX Live para compilar o relatório (fixada por digest).
TEXLIVE             := texlive/texlive@sha256:a0785a4c5ec0cdf820a55948ff0280dcd1398797c2c2b8979833189f8c008625
# CA local e certificado do TLS na entrada (gerados por make tls, nunca versionados).
CERTS               := .certs
# Todos os comandos abaixo miram SEMPRE o cluster kind, qualquer que seja o contexto ativo do kubectl.
# Evita aplicar ou apagar algo por engano em outro cluster do kubeconfig.
KUBECTL             := kubectl --context kind-$(CLUSTER)
HELM                := helm --kube-context kind-$(CLUSTER)

# Imagens da aplicação (tag fixa; trocar a cada versão e recarregar no cluster).
IMAGES    := gateway:0.4.0 inference:0.2.1 orders:0.2.1 worker:0.1.1
NAMESPACE := ml-platform
SERVICES  := gateway inference orders worker

.PHONY: help env up down clean ps logs test audit cluster cluster-status cluster-delete context k8s-secrets k8s-up k8s-down k8s-status monitoring grafana prometheus tls demo report

help: ## Lista os comandos disponíveis
	@grep -E '^[a-zA-Z0-9_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-15s %s\n", $$1, $$2}'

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

test: ## Roda os testes unitários de todos os serviços (cria uma .venv por serviço)
	@for s in $(SERVICES); do \
		echo "== $$s"; \
		test -d services/$$s/.venv || python3 -m venv services/$$s/.venv; \
		services/$$s/.venv/bin/pip install -q -r services/$$s/requirements-dev.txt && \
		(cd services/$$s && .venv/bin/python -m pytest -q -p no:cacheprovider) || exit 1; \
	done

audit: ## Procura vulnerabilidades conhecidas (CVEs) nas dependências de todos os serviços
	@test -d .venv-audit || (python3 -m venv .venv-audit && .venv-audit/bin/pip install -q pip-audit)
	@for s in $(SERVICES); do echo "== $$s"; .venv-audit/bin/pip-audit -r services/$$s/requirements.txt --progress-spinner off || exit 1; done

cluster: ## Cria o cluster kind com Traefik (Gateway API) e metrics-server
	@kind get clusters 2>/dev/null | grep -qx $(CLUSTER) || kind create cluster --config k8s/cluster/kind-config.yaml
	$(KUBECTL) apply --server-side -f https://github.com/kubernetes-sigs/gateway-api/releases/download/$(GATEWAY_API_VERSION)/standard-install.yaml
	$(MAKE) tls
	helm repo add traefik https://traefik.github.io/charts --force-update
	helm repo add metrics-server https://kubernetes-sigs.github.io/metrics-server/ --force-update
	$(HELM) upgrade --install traefik traefik/traefik --version $(TRAEFIK_CHART) \
		--namespace traefik --create-namespace -f k8s/cluster/traefik-values.yaml --wait
	$(KUBECTL) apply -f k8s/cluster/https-redirect.yaml
	$(HELM) upgrade --install metrics-server metrics-server/metrics-server --version $(METRICS_CHART) \
		--namespace kube-system -f k8s/cluster/metrics-server-values.yaml --wait

cluster-status: ## Mostra nós, pods de infraestrutura e o Gateway
	$(KUBECTL) get nodes
	$(KUBECTL) get pods -n traefik
	$(KUBECTL) get pods -n kube-system -l app.kubernetes.io/name=metrics-server
	$(KUBECTL) get gatewayclass,gateway -A

context: ## Aponta o kubectl (e o k9s) para o cluster kind, no namespace da aplicação
	kubectl config use-context kind-$(CLUSTER)
	kubectl config set-context kind-$(CLUSTER) --namespace=ml-platform

cluster-delete: ## Apaga o cluster kind
	kind delete cluster --name $(CLUSTER)

k8s-secrets: env ## Cria/atualiza os Secrets do cluster a partir do .env (senhas nunca vão para o Git)
	$(KUBECTL) apply -f k8s/app/namespace.yaml
	@set -a && . ./.env && set +a && \
	$(KUBECTL) -n $(NAMESPACE) create secret generic orders-db-credentials \
		--from-literal=ORDERS_DB_USER="$$ORDERS_DB_USER" --from-literal=ORDERS_DB_PASSWORD="$$ORDERS_DB_PASSWORD" \
		--dry-run=client -o yaml | $(KUBECTL) apply -f - && \
	$(KUBECTL) -n $(NAMESPACE) create secret generic broker-credentials \
		--from-literal=BROKER_USER="$$BROKER_USER" --from-literal=BROKER_PASSWORD="$$BROKER_PASSWORD" \
		--dry-run=client -o yaml | $(KUBECTL) apply -f - && \
	$(KUBECTL) -n $(NAMESPACE) create secret generic gateway-credentials \
		--from-literal=JWT_SECRET="$$JWT_SECRET" --from-literal=GATEWAY_CLIENT_ID="$$GATEWAY_CLIENT_ID" \
		--from-literal=GATEWAY_CLIENT_SECRET="$$GATEWAY_CLIENT_SECRET" \
		--dry-run=client -o yaml | $(KUBECTL) apply -f -

k8s-up: k8s-secrets ## Builda as imagens, carrega no kind e aplica a aplicação (requer make cluster)
	$(COMPOSE) build
	kind load docker-image $(IMAGES) --name $(CLUSTER)
	$(KUBECTL) apply -k k8s/app
	$(KUBECTL) -n $(NAMESPACE) rollout status statefulset/orders-db --timeout=180s
	$(KUBECTL) -n $(NAMESPACE) rollout status statefulset/broker --timeout=180s
	$(KUBECTL) -n $(NAMESPACE) rollout status deployment/cache --timeout=120s
	$(KUBECTL) -n $(NAMESPACE) rollout status deployment/inference --timeout=120s
	$(KUBECTL) -n $(NAMESPACE) rollout status deployment/orders --timeout=180s
	$(KUBECTL) -n $(NAMESPACE) rollout status deployment/worker --timeout=120s
	$(KUBECTL) -n $(NAMESPACE) rollout status deployment/gateway --timeout=120s

k8s-down: ## Remove a aplicação do cluster (mantém o cluster)
	$(KUBECTL) delete -k k8s/app --ignore-not-found

k8s-status: ## Mostra pods, services, rotas, HPA e volumes da aplicação
	$(KUBECTL) -n $(NAMESPACE) get pods,svc,httproute,hpa,pvc

tls: ## Gera a CA local e o certificado de 127.0.0.1/localhost em .certs/ (fora do Git) e cria o Secret do Traefik
	@mkdir -p $(CERTS) && chmod 700 $(CERTS)
	@test -f $(CERTS)/ca.crt || openssl req -x509 -new -nodes -newkey ec -pkeyopt ec_paramgen_curve:P-256 -sha256 \
		-days 825 -subj "/CN=SDCN local CA" \
		-addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" \
		-keyout $(CERTS)/ca.key -out $(CERTS)/ca.crt 2>/dev/null
	@test -f $(CERTS)/tls.crt || { \
		printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\n' > $(CERTS)/tls.ext && \
		openssl req -new -nodes -newkey ec -pkeyopt ec_paramgen_curve:P-256 -subj "/CN=localhost" \
			-keyout $(CERTS)/tls.key -out $(CERTS)/tls.csr 2>/dev/null && \
		openssl x509 -req -sha256 -days 397 -in $(CERTS)/tls.csr -CA $(CERTS)/ca.crt -CAkey $(CERTS)/ca.key \
			-CAcreateserial -extfile $(CERTS)/tls.ext -out $(CERTS)/tls.crt 2>/dev/null; }
	@chmod 600 $(CERTS)/ca.key $(CERTS)/tls.key
	@openssl verify -CAfile $(CERTS)/ca.crt $(CERTS)/tls.crt
	$(KUBECTL) create namespace traefik --dry-run=client -o yaml | $(KUBECTL) apply -f -
	$(KUBECTL) -n traefik create secret tls local-tls --cert=$(CERTS)/tls.crt --key=$(CERTS)/tls.key \
		--dry-run=client -o yaml | $(KUBECTL) apply -f -

monitoring: env ## Instala Prometheus + Grafana (kube-prometheus-stack) e a coleta da aplicação (requer make cluster)
	@set -a && . ./.env && set +a && \
	test -n "$$GRAFANA_ADMIN_PASSWORD" || { echo "Defina GRAFANA_ADMIN_USER e GRAFANA_ADMIN_PASSWORD no .env (ver .env.example)"; exit 1; } && \
	$(KUBECTL) create namespace monitoring --dry-run=client -o yaml | $(KUBECTL) apply -f - && \
	$(KUBECTL) -n monitoring create secret generic grafana-admin \
		--from-literal=admin-user="$${GRAFANA_ADMIN_USER:-admin}" --from-literal=admin-password="$$GRAFANA_ADMIN_PASSWORD" \
		--dry-run=client -o yaml | $(KUBECTL) apply -f -
	helm repo add prometheus-community https://prometheus-community.github.io/helm-charts --force-update
	$(HELM) upgrade --install monitoring prometheus-community/kube-prometheus-stack --version $(MONITORING_CHART) \
		--namespace monitoring -f k8s/cluster/monitoring-values.yaml --wait --timeout 10m
	$(KUBECTL) apply -f k8s/monitoring/

grafana: ## Abre o Grafana em http://127.0.0.1:3000 (usuário e senha do .env)
	$(KUBECTL) -n monitoring port-forward svc/monitoring-grafana 3000:80

prometheus: ## Abre o Prometheus em http://127.0.0.1:9090
	$(KUBECTL) -n monitoring port-forward svc/monitoring-kube-prometheus-prometheus 9090:9090

demo: ## Roda os 12 passos da demonstração no cluster (AUTO=1 sem pausas; STEPS="4 6" só alguns)
	@AUTO="$(AUTO)" STEPS="$(STEPS)" LOAD_SECONDS="$(LOAD_SECONDS)" bash tools/demo.sh

report: ## Compila o relatório (docs/relatorio/relatorio.tex -> docs/relatorio.pdf) com TeX Live em Docker
	docker run --rm --network none --user "$$(id -u):$$(id -g)" -e HOME=/tmp -v "$(CURDIR)/docs/relatorio:/w" -w /w \
		$(TEXLIVE) latexmk -pdf -interaction=nonstopmode -halt-on-error -outdir=build relatorio.tex
	cp docs/relatorio/build/relatorio.pdf docs/relatorio.pdf
