# k8s-ml-inference-platform

Plataforma distribuída de inferência de aprendizado de máquina, desenvolvida como Projeto Integrador da disciplina
Sistemas Distribuídos e Computação em Nuvem (PUC Minas). O sistema recebe pedidos de predição de sentimento de forma
síncrona, processa lotes de forma assíncrona por um broker de mensagens e roda em Kubernetes com escala automática.

A arquitetura proposta está em [`proposta/`](proposta/). O serviço de inferência e o gerador de carga partem do
starter kit da disciplina.

> Em construção. Este README será completado a cada marco do projeto.

## Pré-requisitos

- Docker com Compose v2 (`docker compose version`)
- GNU Make
- Python 3.12 (apenas para o gerador de carga)

## Como executar (Docker Compose)

```sh
make up        # cria o .env a partir do .env.example e sobe os serviços
make ps        # estado dos contêineres
make down      # para tudo (make clean também apaga os dados)
```

Teste rápido da inferência:

```sh
curl -s 127.0.0.1:8000/predict -H 'Content-Type: application/json' -d '{"text": "o pedido chegou rápido"}'
```

Repetir o mesmo texto devolve `"cached": true`: a resposta veio do Redis.

> Use `127.0.0.1` em vez de `localhost` nos testes. As portas são publicadas só em IPv4, e `localhost` costuma
> resolver primeiro para IPv6 (`::1`); o cliente perde ~200 ms antes de cair para IPv4, inflando as medições.

| Serviço | Endereço | Observação |
|---|---|---|
| inference | `localhost:8000` | documentação interativa em `/docs` |
| broker (RabbitMQ) | `localhost:15672` | painel de administração |
| cache (Redis) | `cache:6379` | apenas na rede interna |
| orders-db (PostgreSQL) | `orders-db:5432` | apenas na rede interna; banco exclusivo do serviço orders |

## Cluster Kubernetes local (kind)

Requer também [kind](https://kind.sigs.k8s.io/) v0.33.0, `kubectl` e `helm` 3.

```sh
make cluster          # cria o cluster e instala Gateway API (CRDs), Traefik e metrics-server
make cluster-status   # nós, pods de infraestrutura e Gateway
make cluster-delete   # apaga o cluster
make context          # aponta o kubectl e o k9s para o cluster (namespace ml-platform)
```

Os alvos do Makefile usam sempre `--context kind-sdcn`: mesmo que o contexto ativo do kubectl seja outro cluster,
nada é aplicado ou apagado fora do cluster local.

| Componente | Versão | Papel |
|---|---|---|
| Kubernetes (kindest/node) | v1.36.4 | cluster de um nó, fixado por digest |
| Gateway API (CRDs) | v1.6.3 | API padrão de entrada (`Gateway`, `HTTPRoute`) |
| Traefik (chart 42.4.1) | v3.7.19 | controlador de entrada; escuta em `localhost:80` |
| metrics-server (chart 3.14.0) | v0.9.0 | métricas de CPU e memória usadas pelo HPA |

As portas 80 e 443 da máquina (apenas `127.0.0.1`) são ligadas ao Traefik dentro do cluster. Enquanto nenhuma rota
estiver configurada, `curl localhost` responde `404 page not found`, vindo do próprio Traefik.

### Aplicação no cluster

```sh
make k8s-up       # builda as imagens, carrega no kind e aplica k8s/app (namespace ml-platform)
make k8s-status   # pods, services, rotas e HPA
make k8s-down     # remove a aplicação (mantém o cluster)

curl -s 127.0.0.1/predict -H 'Content-Type: application/json' -d '{"text": "o pedido chegou rápido"}'
```

Para ver o HPA escalar, gere carga em um terminal e acompanhe em outro:

```sh
python3 tools/loadgen.py --url http://127.0.0.1/predict --concurrency 16 --duration 180
kubectl -n ml-platform get hpa inference -w
```

## Cache de predições (Redis)

A inferência usa *cache-aside*: procura a predição no Redis antes de calcular e grava o resultado depois.

| Decisão | Escolha | Por quê |
|---|---|---|
| Chave | `pred:{MODEL_VERSION}:{sha256(texto)}` | versão nova do modelo nunca usa resultado da antiga; o texto do cliente não é guardado |
| TTL | 3600 s (`CACHE_TTL_SECONDS`) | limita memória e o tempo de vida de cada entrada |
| Consistência | eventual, limitada pelo TTL | o modelo é determinístico: para a mesma versão, o valor em cache é sempre o que o modelo calcularia |
| Memória do Redis | 64 MB, política `allkeys-lru`, sem persistência | é cache: perder os dados só deixa as próximas predições mais lentas |
| Redis fora do ar | a inferência continua respondendo sem cache | timeouts de 0,2 s e, após uma falha, o cache é ignorado por 5 s antes de nova tentativa |
| Readiness | continua *ready* com o Redis fora | o cache é otimização, não dependência; tirar todas as réplicas do ar transformaria a queda do cache em queda do serviço. `/readyz` informa `"cache": "up"`, `"down"` ou `"disabled"` |

Métrica Prometheus: `cache_lookups_total{result="hit|miss|error|skipped"}` em `/metrics`.

## Testes

```sh
cd services/inference
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/python -m pytest
```

## Estrutura

```
services/      um diretório por serviço (Dockerfile + código)
k8s/cluster/   configuração do cluster kind, do Traefik e do metrics-server
k8s/app/       manifestos da aplicação (Kustomize), um diretório por serviço
tools/         gerador de carga
proposta/   proposta de arquitetura (Checkpoint 1)
```
