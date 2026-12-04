# k8s-ml-inference-platform

Plataforma distribuída de inferência de aprendizado de máquina, desenvolvida como Projeto Integrador da disciplina
Sistemas Distribuídos e Computação em Nuvem (PUC Minas). O sistema classifica o sentimento de textos
(`negative`, `neutral`, `positive`): atende predições síncronas, processa lotes de forma assíncrona por um broker de
mensagens e roda em Kubernetes com escala automática.

O modelo é o *mock* determinístico do starter kit da disciplina (mesma entrada, mesma saída); o foco do projeto é
servi-lo de forma distribuída, escalável e tolerante a falhas.

## Arquitetura

![Arquitetura](proposta/arquitetura.png)

| Serviço | Responsabilidade | Dados que possui |
|---|---|---|
| `gateway` | Entrada única: OAuth 2.0 + JWT, rate limit, validação na borda, cabeçalhos de segurança | nenhum (contadores de rate limit no Redis) |
| `inference` | Serve o modelo; cache das predições no Redis; escala com HPA | cache Redis |
| `orders` | Recebe lotes, guarda o histórico, publica os itens (outbox) e grava os resultados | `orders-db` (PostgreSQL), exclusivo |
| `worker` | Consome os itens da fila, chama a inferência, devolve o resultado pela fila | nenhum (stateless) |

Infraestrutura: RabbitMQ 4.1 (quorum queues e DLQs), PostgreSQL 17, Redis 7.4, Traefik (Gateway API) e
metrics-server no Kubernetes. Serviços em Python 3.12 + FastAPI. A proposta original está em [`proposta/`](proposta/).

| Marco | Situação |
|---|---|
| Checkpoint 1: proposta de arquitetura | entregue (tag `checkpoint-1`) |
| Checkpoint 2: todos os serviços no Docker Compose | entregue (tag `checkpoint-2`); os mesmos serviços também rodam no Kubernetes |
| Entrega final | em andamento: resiliência, coordenação, observabilidade, relatório |

## Pré-requisitos

- Docker com Compose v2 (`docker compose version`)
- GNU Make
- Python 3.12 (para o gerador de carga e os testes)
- Para o Kubernetes: [kind](https://kind.sigs.k8s.io/) v0.33.0, `kubectl` e `helm` 3

## Como executar (Docker Compose)

```sh
make up        # cria o .env a partir do .env.example e sobe os serviços
make ps        # estado dos contêineres
make down      # para tudo (make clean também apaga os dados)
```

Toda chamada passa pelo **gateway** (`127.0.0.1:8080`) e exige um token. Obtenha um com as credenciais do `.env`:

```sh
set -a; . ./.env; set +a
TOKEN=$(curl -s 127.0.0.1:8080/token -d grant_type=client_credentials \
        -d client_id="$GATEWAY_CLIENT_ID" --data-urlencode client_secret="$GATEWAY_CLIENT_SECRET" \
        | python3 -c "import json,sys; print(json.load(sys.stdin)['access_token'])")
```

Predição síncrona (repetir o mesmo texto devolve `"cached": true`: a resposta veio do Redis):

```sh
curl -s 127.0.0.1:8080/predict -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
     -d '{"text": "o pedido chegou rápido"}'
```

Lote assíncrono (a resposta é `202 Accepted`; o resultado é consultado depois):

```sh
curl -s 127.0.0.1:8080/batches -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
     -d '{"items": [{"text": "chegou rápido"}, {"text": "veio quebrado"}]}'
curl -s 127.0.0.1:8080/batches/<batch_id> -H "Authorization: Bearer $TOKEN"
```

Sem token, ou com token inválido, a resposta é `401`. O contrato da API está em `http://127.0.0.1:8080/docs`.

> Use `127.0.0.1` em vez de `localhost` nos testes. As portas são publicadas só em IPv4, e `localhost` costuma
> resolver primeiro para IPv6 (`::1`); o cliente perde ~200 ms antes de cair para IPv4, inflando as medições.

| Serviço | Endereço | Observação |
|---|---|---|
| gateway | `localhost:8080` | **única entrada da API**; contrato público em `/docs` |
| inference | `inference:8000` | apenas na rede interna (acesso pelo gateway) |
| orders | `orders:8000` | apenas na rede interna (acesso pelo gateway) |
| worker (2 réplicas) | sem porta publicada | consome a fila; só expõe `/healthz`, `/readyz` e `/metrics` internamente |
| broker (RabbitMQ) | `localhost:15672` | painel de administração |
| cache (Redis) | `cache:6379` | apenas na rede interna |
| orders-db (PostgreSQL) | `orders-db:5432` | apenas na rede interna; banco exclusivo do serviço orders |

## Cluster Kubernetes local (kind)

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

As portas 80 e 443 da máquina (apenas `127.0.0.1`) são ligadas ao Traefik dentro do cluster. A única rota pública
(HTTPRoute) leva ao gateway, e só nos caminhos do contrato (`/token`, `/predict`, `/batches`, `/docs`,
`/openapi.json`); qualquer outro caminho responde `404 page not found`, vindo do próprio Traefik.

### Aplicação no cluster

```sh
make k8s-up       # cria os Secrets a partir do .env, builda as imagens, carrega no kind e aplica k8s/app
make k8s-status   # pods, services, rotas, HPA e volumes
make k8s-down     # remove a aplicação (mantém o cluster)

# mesmo fluxo do Compose, na porta 80: obtenha o TOKEN em 127.0.0.1/token
curl -s 127.0.0.1/predict -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d '{"text": "oi"}'
```

As senhas do Postgres e do RabbitMQ, a chave dos JWT e as credenciais do cliente chegam ao cluster como Secrets
criados por `make k8s-secrets` a partir do `.env`; nenhum manifesto versionado contém senha. O Postgres e o RabbitMQ rodam como StatefulSet com volume
persistente: os dados sobrevivem à recriação dos pods.

Para ver o HPA escalar, gere carga em um terminal e acompanhe em outro:

```sh
python3 tools/loadgen.py --url http://127.0.0.1/predict --token "$TOKEN" --concurrency 16 --duration 180
kubectl --context kind-sdcn -n ml-platform get hpa -w
```

## Gateway (entrada única)

| Proteção | Como |
|---|---|
| Autenticação | OAuth 2.0 *client credentials*: `POST /token` (formulário `grant_type`, `client_id`, `client_secret`) devolve um JWT HS256 de 15 min com `iss`, `aud`, `exp`. Toda rota protegida confere assinatura, validade, emissor e público; `alg: none` e outros algoritmos são recusados. Sem token válido: `401` |
| Rotas explícitas | só `POST /predict`, `POST /batches` e `GET /batches/{id}` são encaminhadas; nada de proxy genérico |
| Validação na borda | o corpo é validado com os mesmos limites dos serviços antes de seguir; corpo acima de 6 MB: `413` |
| Rate limit | janela fixa de 1 minuto por cliente, contada no Redis (compartilhada entre réplicas); `/token` limitado a 30/min por `client_id`; excesso: `429` com `Retry-After`. Sem Redis, libera (*fail open*) |
| Erros internos | timeout de 5 s; falha ou 5xx de um serviço interno vira `504`/`502` genérico, sem detalhe interno |
| Cabeçalhos | `Content-Security-Policy`, `X-Frame-Options: DENY`, `Strict-Transport-Security`, `X-Content-Type-Options`, `Referrer-Policy`, `X-Request-ID`; sem cabeçalho `server` |
| CORS | fechado (nenhuma origem de navegador autorizada) |
| Métricas | porta separada (9000), sem rota pública |

Comparação de credenciais em tempo constante (`hmac.compare_digest`): o tempo de resposta não revela quantos
caracteres de um segredo chutado estavam certos.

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

## Lotes assíncronos (orders + RabbitMQ + worker)

```
POST /batches → orders (grava no orders-db) → batch.requests → worker → POST /predict (inference)
             → batch.results → orders (grava a predição) ← GET /batches/{id}
```

O serviço `orders` recebe lotes, guarda no próprio banco (`orders-db`) e entrega os itens ao worker pelo RabbitMQ.
O worker não tem banco: devolve o resultado pela fila, e quem grava o histórico é o dono dos dados (`orders`).

| Rota | O que faz |
|---|---|
| `POST /batches` | grava o lote e responde `202 Accepted` com `batch_id` e cabeçalho `Location`; 1 a 1000 itens, textos de 1 a 5000 caracteres |
| `GET /batches/{batch_id}` | status (`accepted`, `processing`, `completed`), total, concluídos e as predições |

**Outbox transacional.** O `POST` só grava no banco, numa transação. Uma tarefa em segundo plano (o *relay*) publica os
itens ainda não publicados e marca cada um só depois da confirmação do broker (*publisher confirms*). Se o RabbitMQ
estiver fora, os lotes continuam sendo aceitos e esperam no banco. Com várias réplicas, `FOR UPDATE SKIP LOCKED`
impede que duas publiquem os mesmos itens ao mesmo tempo.

**Semântica de entrega: *at-least-once*.** Uma queda entre publicar e marcar pode republicar um item. O consumidor de
resultados é idempotente: a chave primária `(batch_id, item_id)` de `predictions` faz `INSERT … ON CONFLICT DO
NOTHING` ignorar a reentrega.

**Topologia do RabbitMQ** (declarada por quem a usa, sempre com os mesmos argumentos):

| Fila | De → para | Destino de mensagens ruins |
|---|---|---|
| `batch.requests` | orders → worker | `batch.requests.dlq` |
| `batch.results` | worker → orders | `batch.results.dlq` |

As filas são *quorum queues* duráveis com limite de 3 entregas: uma mensagem que falha repetidamente vai para a DLQ em
vez de circular para sempre. Mensagens inválidas (JSON malformado, rótulo desconhecido, item inexistente) são
rejeitadas sem nova tentativa e vão direto para a DLQ.

**Worker: falhas permanentes e temporárias.**

| Situação | O que o worker faz |
|---|---|
| mensagem malformada | rejeita sem nova tentativa → DLQ |
| a inferência recusa o texto (4xx) | rejeita sem nova tentativa → DLQ (tentar de novo não adianta) |
| inferência lenta ou fora (timeout de 2 s, conexão recusada, 5xx) | até 5 tentativas com backoff exponencial e *jitter* (0,5 s, 1 s, 2 s, 4 s, limite 8 s); se esgotar, devolve a mensagem à fila; após 3 entregas, DLQ |
| sucesso | publica o resultado, espera a confirmação do broker e só então confirma (*ack*) a mensagem de entrada |

Se o worker cair entre publicar o resultado e confirmar a entrada, a mensagem volta para a fila e é processada de
novo (agora um *hit* no cache da inferência); o `orders` ignora o resultado repetido. Cada worker processa até 10
mensagens ao mesmo tempo (`PREFETCH_COUNT`).

**Reconexão ao broker.** `orders` e `worker` usam conexão AMQP simples com laços de reconexão próprios: quando o
RabbitMQ cai, o consumidor percebe o fechamento da conexão, reconecta com backoff e volta a consumir.

**Readiness.** O banco é obrigatório para o `orders`: sem ele, `/readyz` responde `503` e o pod sai do balanceamento.
O broker não é: os lotes esperam no outbox. `/readyz` informa `"database"` e `"broker"`.

Métricas: `orders_batches_created_total`, `orders_items_published_total`, `orders_results_total{outcome=…}`,
`worker_messages_total{outcome=…}`, `worker_inference_attempts_total{result=…}`, `worker_inference_call_seconds`.

## Testes e auditoria

Cada serviço tem testes unitários que não precisam de Redis, Postgres nem RabbitMQ rodando:

```sh
make test    # testes de todos os serviços (cria uma .venv em cada services/<serviço>)
make audit   # procura vulnerabilidades conhecidas (CVEs) nas dependências, com pip-audit
```

## Estrutura

```
services/      um diretório por serviço (Dockerfile + código)
k8s/cluster/   configuração do cluster kind, do Traefik e do metrics-server
k8s/app/       manifestos da aplicação (Kustomize), um diretório por serviço
tools/         gerador de carga
proposta/      proposta de arquitetura (Checkpoint 1)
```
