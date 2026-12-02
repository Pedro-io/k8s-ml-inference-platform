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

## Estrutura

```
services/   um diretório por serviço (Dockerfile + código)
tools/      gerador de carga
proposta/   proposta de arquitetura (Checkpoint 1)
```
