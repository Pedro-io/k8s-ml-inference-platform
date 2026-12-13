# Plataforma Distribuída de Inferência de ML

Projeto Integrador da disciplina Sistemas Distribuídos e Computação em Nuvem (PUC Minas).
Autor: Pedro Henrique Rodrigues da Silva.

Um sistema de microsserviços que classifica o sentimento de textos (`negative`, `neutral`, `positive`). Ele atende
predições **síncronas**, processa **lotes assíncronos** por um broker de mensagens, **escala sozinho** conforme a
carga e **continua funcionando** quando um componente cai. Roda em Docker Compose (desenvolvimento) e em Kubernetes
(demonstração).

**Parte 1: apresentação**

1. [O problema](#1-o-problema)
2. [Arquitetura](#2-arquitetura)
3. [Como uma requisição percorre o sistema](#3-como-uma-requisição-percorre-o-sistema)
4. [Decisões de projeto por unidade](#4-decisões-de-projeto-por-unidade)
5. [Demonstração](#5-demonstração)
6. [Resultados](#6-resultados)
7. [Situação e próximos passos](#7-situação-e-próximos-passos)

**Parte 2: referência técnica**

8. [Como executar](#8-como-executar)
9. [Gateway](#9-gateway)
10. [Cache de predições](#10-cache-de-predições)
11. [Lotes assíncronos](#11-lotes-assíncronos)
12. [Observabilidade](#12-observabilidade)
13. [Testes e auditoria](#13-testes-e-auditoria)
14. [Estrutura do repositório](#14-estrutura-do-repositório)

---

# Parte 1: apresentação

## 1. O problema

Servir um modelo de aprendizado de máquina para muitos clientes ao mesmo tempo, de forma distribuída. O sistema
precisa:

| Requisito | Como o sistema atende |
|---|---|
| Responder predições na hora | caminho síncrono: gateway → serviço de inferência |
| Aceitar lotes grandes para processar depois | caminho assíncrono: lote → fila (RabbitMQ) → workers |
| Escalar conforme a carga | réplicas + HPA (escala automática por CPU) no Kubernetes |
| Guardar histórico e reaproveitar respostas | banco próprio do serviço de lotes + cache no Redis |
| Continuar operando quando algo falha | réplicas, health checks, retry, circuit breaker, outbox e degradação sem cache |

O modelo é o *mock* determinístico do starter kit (o mesmo texto sempre gera a mesma resposta). O foco do projeto
é a engenharia de sistemas distribuídos em volta dele, não o modelo.

## 2. Arquitetura

![Arquitetura](proposta/arquitetura.png)

O diagrama é o da proposta (Checkpoint 1). Tudo nele já está implementado, com duas diferenças: o TLS no Traefik
ainda está nos próximos passos ([seção 7](#7-situação-e-próximos-passos)), e a faixa de observabilidade ficou só
com as métricas (Prometheus e Grafana); o rastreamento distribuído (OTel Collector e Jaeger) e os logs JSON com
`trace_id` ficaram fora do escopo.

Quatro serviços, cada um com uma responsabilidade e os seus próprios dados:

| Serviço | Responsabilidade | Dados que possui | Réplicas (K8s) |
|---|---|---|---|
| `gateway` | Entrada única: autenticação (OAuth 2.0 + JWT), rate limit, validação, cabeçalhos de segurança | nenhum | 2 a 6 (HPA) |
| `inference` | Serve o modelo; cache das predições | cache no Redis | 2 a 8 (HPA) |
| `orders` | Recebe lotes, guarda o histórico, entrega os itens à fila e grava os resultados; agregação periódica executada por uma réplica só (lock com *lease*) | `orders-db` (PostgreSQL), exclusivo | 2 |
| `worker` | Consome a fila, chama a inferência e devolve o resultado pela fila | nenhum (stateless) | 2 |

Infraestrutura: RabbitMQ 4.1 (filas *quorum* e DLQs), PostgreSQL 17, Redis 7.4; no Kubernetes, Traefik
(Gateway API) na entrada e metrics-server para o HPA. Serviços em Python 3.12 + FastAPI.

Três regras de fronteira:
- **Uma porta de entrada:** só o gateway é acessível de fora. Inferência e `orders` não têm porta nem rota pública.
- **Banco por serviço:** só o `orders` acessa o `orders-db`. O worker não grava no banco: devolve o resultado pela
  fila e o dono dos dados grava.
- **Contratos explícitos:** REST com OpenAPI entre cliente e serviços; mensagens JSON validadas nas filas.

## 3. Como uma requisição percorre o sistema

### Caminho síncrono: uma predição

```
cliente → Traefik → gateway → inference ⇄ Redis
```

1. O cliente troca `client_id` e `client_secret` por um token JWT em `POST /token`.
2. Envia `POST /predict` com o token. Sem token válido, o gateway responde `401` e nada segue adiante.
3. O gateway confere o token e o limite de requisições, valida o corpo e encaminha à inferência (com timeout,
   circuit breaker e retry com backoff).
4. A inferência procura a resposta no Redis. Se achar, responde na hora (`"cached": true`); se não, calcula e guarda.

### Caminho assíncrono: um lote

```
cliente → gateway → orders → [banco] → RabbitMQ → worker → inference
                       ↑                     │
                       └──── resultados ─────┘
```

1. `POST /batches` com até 1000 textos. O `orders` grava o lote no seu banco e responde **`202 Accepted`** na hora.
2. Em segundo plano, o `orders` publica cada item na fila `batch.requests` (padrão *outbox*: nada se perde mesmo se
   o RabbitMQ estiver fora).
3. Os workers consomem os itens, chamam a inferência e publicam o resultado em `batch.results`.
4. O `orders` grava cada resultado no histórico, ignorando repetições.
5. O cliente consulta `GET /batches/{id}` até o status ser `completed`.

## 4. Decisões de projeto por unidade

| Unidade | O que o projeto exige | O que foi feito | Situação |
|---|---|---|---|
| U01 Comunicação | síncrono + assíncrono; contrato; idempotência; semântica de entrega; DLQ | REST com OpenAPI no gateway; RabbitMQ entre `orders` e workers; entrega *at-least-once* com consumidor idempotente (chave primária no banco); DLQ para mensagens inválidas e limite de 3 entregas | ✅ |
| U02 Coordenação | lock, eleição de líder ou relógio lógico | réplicas do `orders` dividem o outbox com `FOR UPDATE SKIP LOCKED`; eleição de líder por lock com *lease* no Redis (renovação, *fencing token* conferido no banco) para a agregação periódica; prova por logs, métrica `orders_leader_active` e trilha de execuções sem sobreposição | ✅ |
| U03 Dados e falhas | banco por serviço; cache justificado; réplicas e health checks; degradação | banco exclusivo do `orders`; cache com chave versionada, TTL de 1 h e consistência eventual; probes de liveness e readiness; sem Redis a inferência segue respondendo | ✅ |
| U04 Nuvem | modelo de serviço, implantação e custo | análise no relatório final | ⏳ relatório |
| U05 Contêineres e K8s | Dockerfile por serviço; Compose; manifestos; HPA | Dockerfiles sem root e com versão fixa; Compose com tudo; Deployment, Service, Gateway API, ConfigMap, Secret, probes, limits; StatefulSet para banco e broker; HPA demonstrado | ✅ (falta TLS) |
| U06 Microsserviços | 3+ serviços; gateway; resiliência; eventos | 4 serviços; gateway como entrada única; timeout, circuit breaker por serviço e retry com backoff exponencial e *jitter* (só em chamadas idempotentes) no gateway e no worker; processamento por eventos | ✅ |
| U07 Observabilidade e segurança | métricas, logs, traces; JWT; segredos fora do código | JWT no gateway; segredos em `.env` e Secrets, nunca no Git; métricas de todos os serviços e do RabbitMQ no Prometheus (kube-prometheus-stack), Grafana com os painéis do Kubernetes e consultas de exemplo ([seção 12](#12-observabilidade)) | ✅ métricas (sem traces e sem logs estruturados) |

## 5. Demonstração

Com o ambiente no ar (`make up`, ver a [seção 8](#8-como-executar)):

```sh
# 1. todos os serviços no ar
make ps

# 2. sem token: recusado na entrada (401)
curl -s -w ' %{http_code}\n' 127.0.0.1:8080/predict -H 'Content-Type: application/json' -d '{"text": "oi"}'

# 3. obter um token
set -a; . ./.env; set +a
TOKEN=$(curl -s 127.0.0.1:8080/token -d grant_type=client_credentials \
        -d client_id="$GATEWAY_CLIENT_ID" --data-urlencode client_secret="$GATEWAY_CLIENT_SECRET" \
        | python3 -c "import json,sys; print(json.load(sys.stdin)['access_token'])")

# 4. predição síncrona; repetida, vem do cache ("cached": true)
curl -s 127.0.0.1:8080/predict -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
     -d '{"text": "o pedido chegou rápido"}'

# 5. lote assíncrono (202) e a consulta do resultado
curl -s 127.0.0.1:8080/batches -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
     -d '{"items": [{"text": "chegou rápido"}, {"text": "veio quebrado"}, {"text": "ok"}]}'
curl -s 127.0.0.1:8080/batches/<batch_id> -H "Authorization: Bearer $TOKEN"

# 6. tolerância a falha: com o RabbitMQ parado, um lote novo continua sendo aceito
docker compose stop broker      # crie um lote: fica "accepted", guardado no banco
docker compose start broker     # o lote é publicado e processado sozinho

# 7. circuit breaker: com a inferência parada, as primeiras predições dão 502 (após retry);
#    depois de 5 falhas seguidas o circuito abre e o gateway responde 503 na hora (~10 ms)
docker compose stop inference   # repita o passo 4 algumas vezes
docker compose start inference  # após 10 s, uma chamada de teste passa e o circuito fecha
docker compose logs gateway | grep circuit

# 8. coordenação: duas réplicas do orders, só a líder executa a agregação
docker compose logs orders | grep -E "leader|aggregation run"
curl -s 127.0.0.1:8080/stats -H "Authorization: Bearer $TOKEN"   # totais por hora e quem calculou
docker kill -s KILL ml-inference-platform-orders-1               # se ela for a líder: a outra assume em até 15 s
```

Painel do RabbitMQ (filas e DLQs): `http://127.0.0.1:15672`, com o usuário e a senha do `.env`.
Contrato da API: `http://127.0.0.1:8080/docs`.

## 6. Resultados

| Teste | Resultado |
|---|---|
| Carga pelo gateway no Kubernetes (16 clientes, 150 s) | 31.560 requisições, **0 erros**, 210 req/s; latência p50 52 ms, p95 234 ms |
| Escala automática (HPA) sob essa carga | gateway de 2 para 6 réplicas, inferência de 2 para 8 |
| Lote de 500 itens com um worker derrubado no meio | `completed 500/500`, nenhuma mensagem perdida |
| Mesma mensagem entregue 3 vezes | 1 registro no banco (as repetições são ignoradas) |
| RabbitMQ parado | lotes aceitos e guardados; processados quando ele voltou |
| Redis parado | inferência segue respondendo, só sem cache |
| Inferência parada durante um lote | workers repetem com espera crescente; o lote completa quando ela volta |
| Inferência parada, predições pelo gateway | 502 nas primeiras (≈ 0,4 s, com retry); com o circuito aberto, 503 em ≈ 10 ms; volta sozinho 10 s depois |
| Um pod da inferência apagado sob carga (Kubernetes) | 969 requisições, **0 erros** |
| Duas réplicas do `orders` disputando a agregação | só a líder executa; trilha de 10 execuções em 3 mandatos, **0 sobreposições** |
| Líder desligada normalmente / morta com `kill -9` | a outra assume na hora / em ≈ 14 s (expiração da *lease*) |
| Redis parado e depois reiniciado vazio | ninguém executa enquanto ele está fora; ao voltar, o novo *fencing token* continua maior |
| Reconstrução do zero (`git clone` + `make up`, sem cache) | 8 contêineres saudáveis em 27 s |
| Prometheus coletando sob carga (16 clientes, 90 s, 166 req/s, 0 erros) | 9 alvos da aplicação `up`; HPA do gateway em 6 e da inferência em 8 réplicas; acerto de cache 87 %; p95 de 249 ms no gateway e 61 ms no modelo; `sum(orders_leader_active)` = 1 |
| Testes automatizados e auditoria de dependências | 71 testes passando; nenhuma vulnerabilidade conhecida |

Observação: sob carga, o **gateway virou o gargalo** (6 réplicas no limite de CPU, enquanto a inferência sobrava,
porque muitas respostas vinham do cache). Validar o token e o limite de requisições custa mais do que responder do
cache: é o custo de centralizar a entrada.

## 7. Situação e próximos passos

| Marco | Situação |
|---|---|
| Checkpoint 1: proposta de arquitetura | entregue (tag `checkpoint-1`) |
| Checkpoint 2: todos os serviços no Docker Compose | entregue (tag `checkpoint-2`); os mesmos serviços também rodam no Kubernetes |
| Entrega final | em andamento |

Até a entrega final:
1. **Kubernetes:** TLS na entrada.
2. **Bônus:** CI/CD no GitHub Actions e teste de caos automatizado.
3. **Relatório e seminário:** análise de nuvem e custo, roteiro da demonstração e declaração do uso de IA.

---

# Parte 2: referência técnica

## 8. Como executar

### Pré-requisitos

- Docker com Compose v2 (`docker compose version`)
- GNU Make
- Python 3.12 (para o gerador de carga e os testes)
- Para o Kubernetes: [kind](https://kind.sigs.k8s.io/) v0.33.0, `kubectl` e `helm` 3

### Docker Compose

```sh
make up        # cria o .env a partir do .env.example e sobe os serviços
make ps        # estado dos contêineres
make down      # para tudo (make clean também apaga os dados)
make help      # todos os comandos
```

| Serviço | Endereço | Observação |
|---|---|---|
| gateway | `127.0.0.1:8080` | **única entrada da API**; contrato em `/docs` |
| inference | `inference:8000` | apenas na rede interna |
| orders | `orders:8000` | apenas na rede interna |
| worker (2 réplicas) | sem porta publicada | consome a fila |
| broker (RabbitMQ) | `127.0.0.1:15672` | painel de administração |
| cache (Redis) | `cache:6379` | apenas na rede interna |
| orders-db (PostgreSQL) | `orders-db:5432` | apenas na rede interna; exclusivo do `orders` |

> Use `127.0.0.1` em vez de `localhost`. As portas são publicadas só em IPv4, e `localhost` costuma resolver
> primeiro para IPv6 (`::1`); o cliente perde cerca de 200 ms antes de cair para IPv4, inflando as medições.

### Kubernetes (kind)

```sh
make cluster          # cria o cluster e instala Gateway API (CRDs), Traefik e metrics-server
make k8s-up           # cria os Secrets a partir do .env, builda as imagens, carrega no kind e aplica k8s/app
make k8s-status       # pods, services, rotas, HPA e volumes
make context          # aponta o kubectl e o k9s para o cluster (namespace ml-platform)
make monitoring       # Prometheus + Grafana (ver a seção 12)
make k8s-down         # remove a aplicação (mantém o cluster)
make cluster-delete   # apaga o cluster
```

A API fica em `127.0.0.1` (porta 80), com o mesmo fluxo de token do Compose. Para ver o HPA escalar:

```sh
python3 tools/loadgen.py --url http://127.0.0.1/predict --token "$TOKEN" --concurrency 16 --duration 180
kubectl --context kind-sdcn -n ml-platform get hpa -w
```

| Componente | Versão | Papel |
|---|---|---|
| Kubernetes (kindest/node) | v1.36.4 | cluster de um nó, fixado por digest |
| Gateway API (CRDs) | v1.6.3 | API padrão de entrada (`Gateway`, `HTTPRoute`) |
| Traefik (chart 42.4.1) | v3.7.19 | controlador de entrada em `127.0.0.1:80` |
| metrics-server (chart 3.14.0) | v0.9.0 | métricas de CPU e memória para o HPA |
| kube-prometheus-stack (chart 96.2.1) | Prometheus Operator v0.95.2 | Prometheus, Grafana, kube-state-metrics, node-exporter |

- A única rota pública leva ao gateway, e só nos caminhos do contrato (`/token`, `/predict`, `/batches`, `/stats`, `/docs`,
  `/openapi.json`); qualquer outro caminho responde `404`.
- Senhas, a chave dos JWT e as credenciais do cliente chegam ao cluster como Secrets criados por `make k8s-secrets`
  a partir do `.env`; nenhum manifesto versionado contém senha.
- Postgres e RabbitMQ rodam como StatefulSet com volume persistente: os dados sobrevivem à recriação dos pods.
- Os comandos do Makefile usam sempre `--context kind-sdcn`, para nunca agir sobre outro cluster do kubeconfig.

## 9. Gateway

| Proteção | Como |
|---|---|
| Autenticação | OAuth 2.0 *client credentials*: `POST /token` (formulário `grant_type`, `client_id`, `client_secret`) devolve um JWT HS256 de 15 min com `iss`, `aud` e `exp`. Toda rota protegida confere assinatura, validade, emissor e público; `alg: none` e outros algoritmos são recusados. Sem token válido: `401` |
| Rotas explícitas | só `POST /predict`, `POST /batches`, `GET /batches/{id}` e `GET /stats` são encaminhadas; nada de proxy genérico |
| Validação na borda | o corpo é validado com os mesmos limites dos serviços; corpo acima de 6 MB: `413` |
| Rate limit | janela fixa de 1 minuto por cliente, contada no Redis (compartilhada entre réplicas); `/token` limitado a 30 por minuto por `client_id`; excesso: `429` com `Retry-After`. Sem Redis, libera (*fail open*) |
| Erros internos | falha ou erro 5xx de um serviço interno vira `504`, `502` ou `503` genérico, sem detalhe interno |
| Timeout | 2 s por tentativa: um serviço lento nunca prende o gateway |
| Retry | só em chamadas idempotentes (`POST /predict`, `GET /batches/{id}`): até 3 tentativas com backoff exponencial e *jitter* (0,1 s, 0,2 s, limite 1 s), em conexão recusada ou caída e em 5xx. `POST /batches` nunca é repetido (poderia criar o lote duas vezes); timeout de leitura também não (o tempo já se esgotou e repetir só aumenta a carga) |
| Circuit breaker | um por serviço interno, em memória em cada réplica: abre após 5 falhas seguidas e responde `503` com `Retry-After` sem chamar o serviço; após 10 s, deixa passar uma chamada de teste (meio-aberto) e fecha se ela der certo. Métricas `gateway_circuit_state`, `gateway_circuit_transitions_total` e `gateway_retries_total` |
| Cabeçalhos | `Content-Security-Policy`, `X-Frame-Options: DENY`, `Strict-Transport-Security`, `X-Content-Type-Options`, `Referrer-Policy`, `X-Request-ID`; sem cabeçalho `server` |
| CORS | fechado (nenhuma origem de navegador autorizada) |
| Métricas | porta separada (9000), sem rota pública |

As credenciais são comparadas em tempo constante (`hmac.compare_digest`): o tempo de resposta não revela quantos
caracteres de um segredo chutado estavam certos.

## 10. Cache de predições

A inferência usa *cache-aside*: procura a predição no Redis antes de calcular e grava o resultado depois.

| Decisão | Escolha | Por quê |
|---|---|---|
| Chave | `pred:{MODEL_VERSION}:{sha256(texto)}` | uma versão nova do modelo nunca usa resultado da antiga; o texto do cliente não é guardado |
| TTL | 3600 s (`CACHE_TTL_SECONDS`) | limita a memória e o tempo de vida de cada entrada |
| Consistência | eventual, limitada pelo TTL | o modelo é determinístico: para a mesma versão, o valor em cache é sempre o que o modelo calcularia |
| Memória do Redis | 64 MB, política `allkeys-lru`, sem persistência | é cache: perder os dados só deixa as próximas predições mais lentas |
| Redis fora do ar | a inferência continua respondendo sem cache | timeouts de 0,2 s e, após uma falha, o cache é ignorado por 5 s antes de nova tentativa |
| Readiness | continua pronta com o Redis fora | o cache é otimização, não dependência; tirar todas as réplicas do ar transformaria a queda do cache em queda do serviço |

Métrica: `cache_lookups_total{result="hit|miss|error|skipped"}`.

## 11. Lotes assíncronos

| Rota (via gateway) | O que faz |
|---|---|
| `POST /batches` | grava o lote e responde `202 Accepted` com `batch_id` e cabeçalho `Location`; 1 a 1000 itens, textos de 1 a 5000 caracteres |
| `GET /batches/{batch_id}` | status (`accepted`, `processing`, `completed`), total, concluídos e as predições |
| `GET /stats` | totais por hora e por rótulo nas últimas 24 h, e qual réplica os calculou por último (com o *fencing token*) |

**Outbox transacional.** O `POST` só grava no banco, numa transação. Uma tarefa em segundo plano publica os itens
ainda não publicados e marca cada um só depois da confirmação do broker (*publisher confirms*). Com o RabbitMQ fora,
os lotes continuam sendo aceitos e esperam no banco. Com várias réplicas, `FOR UPDATE SKIP LOCKED` impede que duas
publiquem os mesmos itens.

**Semântica de entrega: *at-least-once*.** Uma queda entre publicar e marcar pode republicar um item. O consumidor de
resultados é idempotente: a chave primária `(batch_id, item_id)` faz `INSERT ... ON CONFLICT DO NOTHING` ignorar a
repetição.

**Filas** (*quorum queues* duráveis, limite de 3 entregas):

| Fila | De → para | Mensagens ruins vão para |
|---|---|---|
| `batch.requests` | orders → worker | `batch.requests.dlq` |
| `batch.results` | worker → orders | `batch.results.dlq` |

**Worker: falhas permanentes e temporárias.**

| Situação | O que o worker faz |
|---|---|
| mensagem malformada | rejeita sem nova tentativa → DLQ |
| a inferência recusa o texto (4xx) | rejeita sem nova tentativa → DLQ (tentar de novo não adianta) |
| inferência lenta ou fora (timeout de 2 s, conexão recusada, 5xx) | até 5 tentativas com backoff exponencial e *jitter* (0,5 s, 1 s, 2 s, 4 s, limite 8 s); se esgotar, devolve à fila; após 3 entregas, DLQ |
| sucesso | publica o resultado, espera a confirmação do broker e só então confirma (*ack*) a mensagem de entrada |

Se o worker cair entre publicar o resultado e confirmar a entrada, a mensagem volta para a fila e é processada de
novo (agora um acerto de cache); o `orders` ignora o resultado repetido.

**Reconexão.** `orders` e `worker` reconectam sozinhos ao RabbitMQ, com espera crescente, e voltam a consumir.

**Readiness.** O banco é obrigatório para o `orders` (sem ele, `/readyz` responde `503`); o broker não é, graças ao
outbox.

**Agregação periódica: uma réplica só (eleição de líder por lock com *lease*).** A cada 10 s, os totais por hora e
por rótulo são recalculados na tabela `label_stats`. As duas réplicas do `orders` rodam o mesmo laço, mas só a que
tem o lock executa:

| Etapa | Como |
|---|---|
| Adquirir | script Lua atômico: `SET lock:aggregator <token> NX PX 15000` e, se conseguiu, gera o *fencing token* |
| Renovar | a cada 5 s, estende a *lease* só se a chave ainda guarda o seu token (compara e estende no mesmo script) |
| Margem local | a réplica só se considera líder até `renovado_em + 15 s − 1 s` no próprio relógio, mesmo se a renovação travar |
| Soltar | ao desligar (`SIGTERM`), apaga a chave se ainda for sua: a outra réplica assume na hora |
| Líder que caiu | sem renovação, a chave expira em até 15 s e outra réplica assume |
| *Fencing token* | `max(último + 1, relógio do Redis em µs)`: só cresce, mesmo se o Redis reiniciar vazio (ele não grava em disco) |
| Conferência no banco | a escrita só acontece se o token for ≥ ao maior já visto (`aggregator_fence`, na mesma transação): um líder antigo que acordou depois de perder a *lease* não sobrescreve o trabalho do sucessor |
| Redis fora do ar | ninguém consegue provar que é líder: a agregação pausa (melhor atrasar do que executar em dobro); a API continua normal |

O Redis usa `maxmemory-policy volatile-lru`: sob pressão de memória, só chaves com prazo de validade são descartadas,
nunca o contador do *fencing token*.

Prova de que só uma réplica executa: logs (`is now the leader`, `aggregation run by <pod>`), a métrica
`orders_leader_active` (soma 1 entre as réplicas) e a trilha `aggregation_runs` (quem, com qual token, quando):

```sh
docker compose exec orders-db psql -U orders -d orders -c \
  "SELECT run_by, fence, count(*), min(started_at), max(finished_at) FROM aggregation_runs GROUP BY 1, 2 ORDER BY 4;"
```

Métricas: `orders_batches_created_total`, `orders_items_published_total`, `orders_results_total{outcome}`,
`orders_leader_active`, `orders_leader_fence`, `orders_leader_events_total{event}`,
`orders_aggregation_runs_total{result}`, `worker_messages_total{outcome}`, `worker_inference_attempts_total{result}`,
`worker_inference_call_seconds`.

## 12. Observabilidade

Métricas com a stack de Prometheus para Kubernetes (chart `kube-prometheus-stack` 96.2.1), no namespace
`monitoring`:

```sh
make monitoring   # instala Prometheus, Grafana, kube-state-metrics e node-exporter + a coleta da aplicação
make prometheus   # http://127.0.0.1:9090 (consultas PromQL)
make grafana      # http://127.0.0.1:3000 (usuário e senha: GRAFANA_ADMIN_USER e GRAFANA_ADMIN_PASSWORD do .env)
```

| Componente | Papel |
|---|---|
| Prometheus | coleta as métricas de cada pod a cada 15 s e guarda por 2 dias |
| Grafana | painéis; já vem com os painéis do Kubernetes (pods, CPU, memória, por namespace) |
| kube-state-metrics | estado dos objetos do Kubernetes: réplicas, HPA, reinícios de pods |
| node-exporter | CPU, memória e disco do nó |
| `k8s/monitoring/podmonitors.yaml` | o que coletar da aplicação: gateway (porta 9000), inference, orders e worker (`/metrics/`), RabbitMQ (porta 15692, por fila) |

Cada réplica é um alvo separado (PodMonitor), por isso as métricas trazem o rótulo `pod`. Nada disso tem rota
pública: Prometheus e Grafana só são acessados por *port-forward*. A senha do Grafana vem de um Secret criado a
partir do `.env` (a senha padrão do chart é recusada).

### Consultas de exemplo (PromQL)

Para colar em `http://127.0.0.1:9090` (aba *Graph*) ou num painel novo do Grafana (*Explore*). Todas foram
conferidas com o sistema sob carga.

**Tráfego e erros (gateway)**

```promql
# requisições por segundo, por rota e código de resposta
sum by (route, status) (rate(gateway_requests_total[2m]))

# porcentagem de respostas 5xx (502, 503, 504) nos últimos 5 minutos
100 * (sum(rate(gateway_requests_total{status=~"5.."}[5m])) or vector(0))
    / sum(rate(gateway_requests_total[5m]))

# tokens recusados e clientes barrados pelo rate limit, por segundo
sum(rate(gateway_auth_failures_total[5m]))
sum by (scope) (rate(gateway_rate_limited_total[5m]))
```

**Latência**

```promql
# p95 de ponta a ponta, por rota, medido no gateway
histogram_quantile(0.95, sum by (le, route) (rate(gateway_request_duration_seconds_bucket[5m])))

# p95 só do modelo (predições calculadas, sem as que vêm do cache)
histogram_quantile(0.95, sum by (le) (rate(prediction_latency_seconds_bucket[5m])))
```

**Cache**

```promql
# taxa de acerto do cache, em %
100 * sum(rate(cache_lookups_total{result="hit"}[5m])) / sum(rate(cache_lookups_total[5m]))
```

**Escala (HPA) e recursos**

```promql
# réplicas atuais e desejadas de cada HPA (gateway e inference)
kube_horizontalpodautoscaler_status_current_replicas{namespace="ml-platform"}
kube_horizontalpodautoscaler_status_desired_replicas{namespace="ml-platform"}

# réplicas disponíveis por deployment
kube_deployment_status_replicas_available{namespace="ml-platform"}

# CPU usada por pod (em núcleos)
sum by (pod) (rate(container_cpu_usage_seconds_total{namespace="ml-platform", container!=""}[2m]))

# pods que reiniciaram na última hora
sum by (pod) (increase(kube_pod_container_status_restarts_total{namespace="ml-platform"}[1h])) > 0
```

**Resiliência e coordenação**

```promql
# estado do circuit breaker de cada réplica do gateway: 0 fechado, 1 meio-aberto, 2 aberto
gateway_circuit_state
# chamadas recusadas na hora por circuito aberto, e retries
sum by (upstream) (rate(gateway_circuit_rejections_total[5m]))
sum by (upstream) (rate(gateway_retries_total[5m]))

# quantas réplicas do orders são líderes: tem de ser sempre 1
sum(orders_leader_active)
# qual pod é o líder
orders_leader_active == 1
# execuções da agregação por pod nos últimos 10 minutos (só o líder aparece com valor > 0)
sum by (pod, result) (increase(orders_aggregation_runs_total[10m]))
```

**Lotes e filas**

```promql
# mensagens esperando em cada fila, incluindo as DLQs
rabbitmq_queue_messages_ready

# itens tratados pelos workers e resultados gravados pelo orders, por desfecho, nos últimos 5 minutos
sum by (outcome) (increase(worker_messages_total[5m]))
sum by (outcome) (increase(orders_results_total[5m]))
```

Duas observações sobre as consultas:
- `increase()` e `rate()` extrapolam as bordas da janela: um lote de 100 itens aparece como 100 a 115. Para o total
  exato desde o início do pod, use o contador direto (`sum by (outcome) (worker_messages_total)`).
- Os contadores com rótulo (`outcome`, `result`, `event`) são criados com valor 0 quando o serviço sobe. Sem isso, a
  série só passaria a existir no primeiro incremento, e esse primeiro salto ficaria invisível para `increase()`.

## 13. Testes e auditoria

Cada serviço tem testes unitários que não precisam de Redis, Postgres nem RabbitMQ rodando (o lock é testado com
`fakeredis`, que executa os mesmos scripts Lua):

```sh
make test    # testes de todos os serviços (cria uma .venv em cada services/<serviço>)
make audit   # procura vulnerabilidades conhecidas (CVEs) nas dependências, com pip-audit
```

## 14. Estrutura do repositório

```
services/gateway/     entrada única: autenticação, rate limit, encaminhamento
services/inference/   modelo e cache (parte do starter kit da disciplina, evoluído)
services/orders/      lotes, banco próprio, outbox, consumidor de resultados
services/worker/      consumidor da fila de itens
k8s/cluster/          configuração do cluster kind, do Traefik, do metrics-server e da stack de monitoramento
k8s/app/              manifestos da aplicação (Kustomize), um diretório por serviço
k8s/monitoring/       o que o Prometheus coleta da aplicação (PodMonitors)
tools/loadgen.py      gerador de carga (starter kit, com opção de token)
proposta/             proposta de arquitetura (Checkpoint 1)
docker-compose.yml    ambiente de desenvolvimento
Makefile              todos os comandos (make help)
```
