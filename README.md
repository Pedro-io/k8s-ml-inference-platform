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
curl -s localhost:8000/predict -H 'Content-Type: application/json' -d '{"text": "o pedido chegou rápido"}'
```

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

curl -s localhost/predict -H 'Content-Type: application/json' -d '{"text": "o pedido chegou rápido"}'
```

Para ver o HPA escalar, gere carga em um terminal e acompanhe em outro:

```sh
python3 tools/loadgen.py --url http://localhost/predict --concurrency 16 --duration 180
kubectl -n ml-platform get hpa inference -w
```

## Estrutura

```
services/      um diretório por serviço (Dockerfile + código)
k8s/cluster/   configuração do cluster kind, do Traefik e do metrics-server
k8s/app/       manifestos da aplicação (Kustomize), um diretório por serviço
tools/         gerador de carga
proposta/   proposta de arquitetura (Checkpoint 1)
```
