# Plataforma Distribuída de Inferência de ML

Projeto Integrador da disciplina Sistemas Distribuídos e Computação em Nuvem (PUC Minas).
Autor: Pedro Henrique Rodrigues da Silva.

| Entregável | Onde está |
|---|---|
| Relatório técnico (PDF) | [`docs/relatorio.pdf`](docs/relatorio.pdf); fonte LaTeX e figuras em [`docs/relatorio/`](docs/relatorio/) (`make report` recompila) |
| Contratos da API (OpenAPI) | [`docs/openapi/`](docs/openapi/): `gateway.json` (API pública), `inference.json` e `orders.json` (internas) |
| Proposta (Checkpoint 1) | [`proposta/proposta-checkpoint-1.pdf`](proposta/proposta-checkpoint-1.pdf) |
| Código e manifestos | `services/` e `k8s/` (ver [seção 13](#13-estrutura-do-repositório)) |

**Demonstração completa da infraestrutura**, do zero (requer Docker, kind, kubectl, Helm, make, Python 3 e openssl;
detalhes nas seções [6](#6-pré-requisitos) e [8](#8-kubernetes-demonstração)):

```sh
git clone https://github.com/Pedro-io/k8s-ml-inference-platform.git && cd k8s-ml-inference-platform
make env          # cria o .env a partir do .env.example; troque as senhas antes de seguir
make cluster      # cluster kind com TLS (CA local), Gateway API, Traefik e metrics-server
make k8s-up       # Secrets a partir do .env, imagens dos serviços e manifestos de k8s/app
make monitoring   # Prometheus, Grafana e o dashboard da aplicação
make demo         # executa os 12 passos do roteiro de demonstração, com pausa entre eles
```

O `make demo` mostra cada comando antes de executá-lo e, ao final, deixa o Grafana aberto em
`http://127.0.0.1:3000` (usuário e senha do `.env`; dashboard "Plataforma de Inferência (SDCN)") e o Prometheus em
`http://127.0.0.1:9090`. Para desmontar: `make cluster-delete`.

**Parte 1: o projeto**

1. [A ideia](#1-a-ideia)
2. [Arquitetura](#2-arquitetura)
3. [Como uma requisição percorre o sistema](#3-como-uma-requisição-percorre-o-sistema)
4. [O que foi feito](#4-o-que-foi-feito)
5. [Resultados](#5-resultados)

**Parte 2: runbook**

6. [Pré-requisitos](#6-pré-requisitos)
7. [Docker Compose (desenvolvimento)](#7-docker-compose-desenvolvimento)
8. [Kubernetes (demonstração)](#8-kubernetes-demonstração)
9. [Cenários de falha](#9-cenários-de-falha)
10. [Observabilidade](#10-observabilidade)
11. [Testes e auditoria](#11-testes-e-auditoria)
12. [Referência dos comandos](#12-referência-dos-comandos)
13. [Estrutura do repositório](#13-estrutura-do-repositório)

---

# Parte 1: o projeto

## 1. A ideia

Uma loja online recebe milhares de avaliações de clientes por dia e precisa saber, para cada uma, se ela é
positiva, negativa ou neutra. Este projeto é a plataforma que serve esse modelo de classificação de sentimento
(`negative`, `neutral`, `positive`) para muitos clientes ao mesmo tempo, de forma distribuída.

O foco não é o modelo, e sim a engenharia de sistemas distribuídos em volta dele. Por isso o modelo é o *mock*
determinístico do starter kit da disciplina: o mesmo texto sempre recebe a mesma resposta, e cada predição gasta
um tempo fixo de CPU para simular um modelo real.

| Requisito | Como a plataforma atende |
|---|---|
| Responder uma predição na hora | caminho síncrono: gateway, serviço de inferência e cache |
| Aceitar lotes grandes para processar depois | caminho assíncrono: lote, fila no RabbitMQ e workers |
| Escalar conforme a carga | réplicas e HPA (escala automática por CPU) no Kubernetes |
| Guardar o histórico e reaproveitar respostas | banco próprio do serviço de lotes e cache no Redis |
| Continuar operando quando algo falha | réplicas, health checks, retry, circuit breaker, outbox e degradação sem cache |
| Executar uma tarefa periódica sem duplicá-la | eleição de líder por lock com *lease* entre as réplicas |
| Proteger a entrada | TLS, autenticação OAuth 2.0 com JWT, rate limit e cabeçalhos de segurança |

## 2. Arquitetura

![Arquitetura](proposta/arquitetura.png)

O diagrama reflete o sistema entregue. Em relação à proposta de arquitetura, a faixa de observabilidade ficou com
as métricas (kube-prometheus-stack: Prometheus e Grafana); o rastreamento distribuído (OTel Collector e Jaeger) e os
logs JSON com `trace_id`, previstos na proposta, não foram implementados.

Quatro serviços, cada um com uma responsabilidade e os seus próprios dados:

| Serviço | Responsabilidade | Dados que possui | Réplicas (K8s) |
|---|---|---|---|
| `gateway` | entrada única: autenticação, rate limit, validação, cabeçalhos de segurança, timeout, retry e circuit breaker | nenhum | 2 a 6 (HPA) |
| `inference` | serve o modelo, com cache das predições | cache no Redis | 2 a 8 (HPA) |
| `orders` | recebe lotes, guarda o histórico, entrega os itens à fila, grava os resultados e calcula estatísticas periódicas (só a réplica líder) | `orders-db` (PostgreSQL), exclusivo | 2 |
| `worker` | consome a fila, chama a inferência e devolve o resultado pela fila | nenhum (stateless) | 2 |

Infraestrutura: RabbitMQ 4.1 (filas *quorum* e DLQs), PostgreSQL 17 e Redis 7.4. No Kubernetes, Traefik na
entrada (Gateway API, com TLS), metrics-server para o HPA e kube-prometheus-stack para as métricas. Os serviços
são escritos em Python 3.12 com FastAPI.

Três regras de fronteira:

- **Uma porta de entrada:** só o gateway é acessível de fora. Inferência e `orders` não têm porta nem rota pública.
- **Banco por serviço:** só o `orders` acessa o `orders-db`. O worker não grava no banco: devolve o resultado pela
  fila e o dono dos dados grava.
- **Contratos explícitos:** REST com OpenAPI entre o cliente e a plataforma; mensagens JSON validadas nas filas.

## 3. Como uma requisição percorre o sistema

### Caminho síncrono: uma predição

```
cliente → Traefik (TLS) → gateway → inference ⇄ Redis
```

1. O cliente troca `client_id` e `client_secret` por um token JWT em `POST /token`.
2. Envia `POST /predict` com o token. Sem token válido, o gateway responde `401` e nada segue adiante.
3. O gateway confere o token e o limite de requisições, valida o corpo e encaminha à inferência, com timeout,
   circuit breaker e retry com backoff.
4. A inferência procura a resposta no Redis. Se achar, responde na hora (`"cached": true`); se não, calcula e guarda.

### Caminho assíncrono: um lote

```
cliente → gateway → orders → [banco] → RabbitMQ → worker → inference
                       ↑                     │
                       └──── resultados ─────┘
```

1. `POST /batches` com até 1000 textos. O `orders` grava o lote no seu banco e responde `202 Accepted` na hora.
2. Em segundo plano, o `orders` publica cada item na fila `batch.requests` (padrão *outbox*: nada se perde mesmo se
   o RabbitMQ estiver fora).
3. Os workers consomem os itens, chamam a inferência e publicam o resultado em `batch.results`.
4. O `orders` grava cada resultado no histórico, ignorando repetições.
5. O cliente consulta `GET /batches/{id}` até o status ser `completed`.

## 4. O que foi feito

### Visão por unidade da disciplina

| Unidade | O que foi feito |
|---|---|
| U01 Comunicação | REST com contrato OpenAPI no gateway; RabbitMQ entre `orders` e workers; entrega *at-least-once* com consumidor idempotente (chave primária no banco); DLQ para mensagens inválidas e limite de 3 entregas por mensagem |
| U02 Coordenação | réplicas do `orders` dividem o outbox com `FOR UPDATE SKIP LOCKED`; eleição de líder por lock com *lease* no Redis, com renovação e *fencing token* conferido no banco, para a agregação periódica |
| U03 Dados e falhas | banco exclusivo do `orders`; cache com chave versionada e TTL de 1 h; probes de liveness e readiness; a inferência continua respondendo sem o Redis |
| U04 Nuvem | modelo de serviço, modelo de implantação e custo analisados no relatório |
| U05 Contêineres e Kubernetes | Dockerfile por serviço, sem root e com versões fixas; Compose com tudo; Deployment, Service, Gateway API, ConfigMap, Secret, probes, requests e limits; encerramento gracioso (`preStop`); StatefulSet para banco e broker; HPA; TLS na entrada |
| U06 Microsserviços | 4 serviços; gateway como entrada única; timeout, circuit breaker e retry com backoff exponencial e *jitter* no gateway e no worker; processamento orientado a eventos |
| U07 Observabilidade e segurança | métricas de todos os serviços e do RabbitMQ no Prometheus, dashboard próprio no Grafana e consultas de exemplo; JWT no gateway; segredos em `.env` e Secrets, nunca no Git |

### Gateway

| Proteção | Como |
|---|---|
| Autenticação | OAuth 2.0 *client credentials*: `POST /token` devolve um JWT HS256 de 15 min com `iss`, `aud` e `exp`. Toda rota protegida confere assinatura, validade, emissor e público; `alg: none` e outros algoritmos são recusados |
| Rotas explícitas | só `POST /predict`, `POST /batches`, `GET /batches/{id}` e `GET /stats` são encaminhadas; qualquer outro caminho responde `404` |
| Validação na borda | o corpo é validado com os mesmos limites dos serviços; corpo acima de 6 MB responde `413` |
| Rate limit | janela de 1 minuto por cliente, contada no Redis e compartilhada entre as réplicas; `/token` limitado a 30 por minuto por `client_id`; excesso responde `429` com `Retry-After`. Sem Redis, libera (*fail open*) |
| Timeout | 2 s por tentativa: um serviço lento nunca prende o gateway |
| Retry | só em chamadas idempotentes (`POST /predict`, `GET /batches/{id}`, `GET /stats`): até 3 tentativas com backoff exponencial e *jitter*, em conexão recusada ou caída e em respostas 5xx. `POST /batches` nunca é repetido, porque poderia criar o lote duas vezes |
| Circuit breaker | um por serviço interno: abre após 5 falhas seguidas e responde `503` na hora, sem chamar o serviço; após 10 s deixa passar uma chamada de teste e fecha se ela der certo |
| Erros internos | viram `502`, `503` ou `504` genéricos, sem detalhe da infraestrutura |
| Cabeçalhos | `Content-Security-Policy`, `X-Frame-Options: DENY`, `Strict-Transport-Security`, `X-Content-Type-Options`, `Referrer-Policy`, `X-Request-ID`; CORS fechado |

As credenciais do cliente são comparadas em tempo constante, para que o tempo de resposta não revele quantos
caracteres de um segredo tentado estavam certos.

### Cache de predições

A inferência usa *cache-aside*: procura a predição no Redis antes de calcular e grava o resultado depois.

| Decisão | Escolha | Por quê |
|---|---|---|
| Chave | `pred:{versão do modelo}:{sha256(texto)}` | uma versão nova do modelo nunca usa resultado da antiga; o texto do cliente não é guardado |
| TTL | 1 h | limita a memória ocupada |
| Consistência | uma entrada nunca fica desatualizada | o modelo é determinístico e a versão faz parte da chave |
| Redis fora do ar | a inferência continua respondendo, só sem cache | timeout de 0,2 s e, após uma falha, o cache é ignorado por 5 s |
| Readiness | continua pronta sem o Redis | o cache é otimização; tirar as réplicas do ar transformaria a queda do cache em queda do serviço |

### Lotes assíncronos

- **Outbox transacional:** o `POST /batches` só grava no banco, numa transação. Uma tarefa em segundo plano publica
  os itens pendentes e marca cada um só depois da confirmação do broker. Com o RabbitMQ fora, os lotes continuam
  sendo aceitos.
- **Semântica *at-least-once* com consumidor idempotente:** um item pode ser entregue mais de uma vez, mas a chave
  primária `(batch_id, item_id)` faz a repetição ser ignorada. O efeito final é o de uma entrega única.
- **Filas *quorum* duráveis** com limite de 3 entregas; mensagens inválidas ou que esgotaram as tentativas vão para
  `batch.requests.dlq` ou `batch.results.dlq`.
- **Worker:** separa falhas permanentes (mensagem malformada, texto recusado: vai direto para a DLQ) de temporárias
  (inferência lenta ou fora: até 5 tentativas com backoff de 0,5 s a 8 s). Só confirma a mensagem de entrada depois
  que o broker confirma o resultado publicado.
- **Reconexão:** `orders` e `worker` reconectam sozinhos ao RabbitMQ.

### Coordenação: eleição de líder com lock e *lease*

A cada 10 s, o `orders` recalcula os totais por hora e por rótulo (`GET /stats`). As duas réplicas rodam o mesmo
laço, mas só a que detém o lock executa a tarefa.

| Etapa | Como |
|---|---|
| Adquirir | script Lua atômico no Redis: `SET lock:aggregator <token> NX PX 15000` e, se conseguiu, gera o *fencing token* |
| Renovar | a cada 5 s, estende a *lease* só se a chave ainda guarda o próprio token |
| Margem local | a réplica só se considera líder até 1 s antes de a *lease* vencer, pelo próprio relógio |
| Soltar | ao desligar, apaga a chave se ainda for sua: a outra réplica assume na hora |
| Líder que caiu | sem renovação, a chave expira em até 15 s e outra réplica assume |
| *Fencing token* | número que só cresce (`max(último + 1, relógio do Redis em µs)`), mesmo se o Redis reiniciar vazio |
| Conferência no banco | a escrita só acontece se o token for maior ou igual ao maior já visto: um líder antigo que perdeu a *lease* sem perceber não sobrescreve o trabalho do sucessor |
| Redis fora do ar | ninguém consegue provar que é líder e a tarefa pausa (melhor atrasar do que executar em dobro) |

A prova de que só uma réplica executa está nos logs (`is now the leader`, `aggregation run by <pod>`), na métrica
`orders_leader_active` (soma 1 entre as réplicas) e na tabela `aggregation_runs`, que registra quem executou, com
qual token e quando.

### TLS na entrada

O Traefik termina o TLS com um certificado para `localhost` e `127.0.0.1` emitido por uma CA local, criada pelo
`make tls`. As chaves ficam em `.certs/`, fora do Git, e chegam ao cluster como Secret. Por HTTP, toda requisição
recebe `301` para HTTPS. Dentro do cluster o tráfego segue em HTTP até o gateway.

### Observabilidade

A kube-prometheus-stack coleta as métricas de cada réplica de todos os serviços e do RabbitMQ. O Grafana traz os
painéis do Kubernetes e o dashboard da aplicação ("Plataforma de Inferência (SDCN)": taxa, erros, latência, réplicas,
circuit breaker, líder e filas), e a [seção 10](#10-observabilidade) lista consultas PromQL para tráfego, erros, latência,
cache, escala, circuit breaker, liderança e filas.

## 5. Resultados

| Teste | Resultado |
|---|---|
| Carga pelo gateway no Kubernetes (16 clientes, 180 s) | 42.450 requisições, 0 erros, 236 req/s em média; latência p50 47 ms, p95 181 ms |
| Escala automática (HPA) sob essa carga | gateway de 2 para 6 réplicas, inferência de 2 para 8; primeira escala aos 51 s |
| Lote de 500 itens com um worker derrubado no meio | `completed 500/500`, nenhuma mensagem perdida |
| Mesma mensagem entregue 3 vezes | 1 registro no banco |
| RabbitMQ parado | lotes aceitos e guardados; processados quando ele voltou |
| Redis parado | a inferência segue respondendo, só sem cache |
| Inferência parada durante um lote | workers repetem com espera crescente; o lote completa quando ela volta |
| Inferência parada, predições pelo gateway | `502` nas primeiras (cerca de 0,4 s, com retry); com o circuito aberto, `503` em cerca de 10 ms; volta sozinho 10 s depois |
| Pods da inferência e do gateway apagados sob carga (`preStop` de 5 s) | 13.370 requisições, 0 erros, 223 req/s; pod substituto pronto em 11,9 s |
| Duas réplicas do `orders` disputando a agregação | só a líder executa; 10 execuções em 3 mandatos, 0 sobreposições |
| Líder desligada normalmente / morta com `kill -9` | a outra assume na hora / em cerca de 14 s |
| Redis parado e depois reiniciado vazio | ninguém executa a agregação enquanto ele está fora; ao voltar, o *fencing token* continua crescendo |
| HTTPS na entrada | HTTP responde `301`; certificado verificado pela CA local (TLS 1.3, HTTP/2); 2.544 requisições por HTTPS, 0 erros |
| Prometheus sob carga (166 req/s) | 9 alvos da aplicação ativos; acerto de cache de 87 %; p95 de 249 ms no gateway e 61 ms no modelo; `sum(orders_leader_active)` = 1 |
| Testes automatizados e auditoria de dependências | 71 testes passando; nenhuma vulnerabilidade conhecida |

Sob carga, o gateway virou o gargalo: 6 réplicas no limite de CPU enquanto a inferência sobrava, porque muitas
respostas vinham do cache. Validar o token e o limite de requisições custa mais do que responder do cache; é o custo
de centralizar a entrada.

---

# Parte 2: runbook

## 6. Pré-requisitos

| Ferramenta | Para quê |
|---|---|
| Docker com Compose v2 | contêineres e o ambiente de desenvolvimento |
| GNU Make | todos os atalhos (`make help`) |
| Python 3.12 | gerador de carga e testes |
| [kind](https://kind.sigs.k8s.io/) v0.33.0, `kubectl` e `helm` 3 | o cluster Kubernetes local |
| `openssl` | a CA local e o certificado do TLS |

Use `127.0.0.1` em vez de `localhost` nos comandos: as portas são publicadas só em IPv4, e `localhost` costuma
resolver primeiro para IPv6, o que soma cerca de 200 ms a cada requisição.

## 7. Docker Compose (desenvolvimento)

| Comando | O que faz |
|---|---|
| `make up` | cria o `.env` a partir do `.env.example` (se ainda não existir), builda as imagens e sobe todos os serviços, esperando ficarem saudáveis |
| `make ps` | mostra o estado dos contêineres |
| `make logs s=<serviço>` | acompanha os logs de um serviço (sem `s`, de todos) |
| `make down` | para os contêineres, mantendo os dados |
| `make clean` | para os contêineres e apaga os volumes (dados do banco) |

No Compose a API fica em `http://127.0.0.1:8080` (sem TLS) e o painel do RabbitMQ em `http://127.0.0.1:15672`,
com o usuário e a senha do `.env`. Os demais serviços só existem na rede interna.

Roteiro rápido:

```sh
make up

# carrega as credenciais do .env no terminal
set -a; . ./.env; set +a

# sem token: 401
curl -s -w ' %{http_code}\n' 127.0.0.1:8080/predict -H 'Content-Type: application/json' -d '{"text": "oi"}'

# obtém um token
TOKEN=$(curl -s 127.0.0.1:8080/token -d grant_type=client_credentials \
        -d client_id="$GATEWAY_CLIENT_ID" --data-urlencode client_secret="$GATEWAY_CLIENT_SECRET" \
        | python3 -c "import json,sys; print(json.load(sys.stdin)['access_token'])")

# predição; repetida, vem do cache ("cached": true)
curl -s 127.0.0.1:8080/predict -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
     -d '{"text": "o pedido chegou rápido"}'

# lote (202) e a consulta do resultado
curl -s 127.0.0.1:8080/batches -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
     -d '{"items": [{"text": "chegou rápido"}, {"text": "veio quebrado"}, {"text": "ok"}]}'
curl -s 127.0.0.1:8080/batches/<batch_id> -H "Authorization: Bearer $TOKEN"

# totais por hora e qual réplica do orders os calculou
curl -s 127.0.0.1:8080/stats -H "Authorization: Bearer $TOKEN"
```

O contrato da API, com todas as rotas e formatos, fica em `http://127.0.0.1:8080/docs`.

## 8. Kubernetes (demonstração)

### Subir tudo

| Passo | Comando | O que faz |
|---|---|---|
| 1 | `make cluster` | cria o cluster kind (um nó, portas 80 e 443 ligadas à máquina), gera a CA local e o certificado (`make tls`), instala a Gateway API, o Traefik com HTTPS e o redirecionamento de HTTP, e o metrics-server |
| 2 | `make k8s-up` | cria os Secrets a partir do `.env`, builda as imagens, carrega no kind, aplica os manifestos de `k8s/app` e espera cada serviço ficar pronto |
| 3 | `make monitoring` | instala Prometheus, Grafana, kube-state-metrics e node-exporter, configura a coleta da aplicação e carrega o dashboard dela no Grafana |
| 4 | `make k8s-status` | lista pods, services, rotas, HPA e volumes da aplicação |

Todos os comandos do Makefile usam `--context kind-sdcn`, para nunca agir sobre outro cluster do kubeconfig. O
`make context` aponta o `kubectl` e o k9s para o cluster, no namespace `ml-platform`.

### Usar a API

A API fica em `https://127.0.0.1`. O `--cacert .certs/ca.crt` faz o `curl` verificar o certificado pela CA local,
sem desligar a verificação com `-k`.

```sh
set -a; . ./.env; set +a
TOKEN=$(curl -s --cacert .certs/ca.crt https://127.0.0.1/token -d grant_type=client_credentials \
        -d client_id="$GATEWAY_CLIENT_ID" --data-urlencode client_secret="$GATEWAY_CLIENT_SECRET" \
        | python3 -c "import json,sys; print(json.load(sys.stdin)['access_token'])")

# sem token: 401; com token: 200
curl -s --cacert .certs/ca.crt -o /dev/null -w '%{http_code}\n' https://127.0.0.1/predict \
     -H 'Content-Type: application/json' -d '{"text": "oi"}'
curl -s --cacert .certs/ca.crt https://127.0.0.1/predict -H "Authorization: Bearer $TOKEN" \
     -H 'Content-Type: application/json' -d '{"text": "o pedido chegou rápido"}'

# lote, consulta e estatísticas
curl -s --cacert .certs/ca.crt https://127.0.0.1/batches -H "Authorization: Bearer $TOKEN" \
     -H 'Content-Type: application/json' -d '{"items": [{"text": "chegou rápido"}, {"text": "veio quebrado"}]}'
curl -s --cacert .certs/ca.crt https://127.0.0.1/batches/<batch_id> -H "Authorization: Bearer $TOKEN"
curl -s --cacert .certs/ca.crt https://127.0.0.1/stats -H "Authorization: Bearer $TOKEN"

# HTTP redireciona para HTTPS
curl -s -o /dev/null -w '%{http_code} %{redirect_url}\n' http://127.0.0.1/predict
```

O token vale 15 minutos; depois disso, repita a linha do `TOKEN`.

### Ver o HPA escalar

Em um terminal, gere carga por 3 minutos; em outro, acompanhe as réplicas:

```sh
python3 tools/loadgen.py --url https://127.0.0.1/predict --token "$TOKEN" --cacert .certs/ca.crt \
        --concurrency 16 --duration 180
kubectl --context kind-sdcn -n ml-platform get hpa -w
```

O gerador imprime ao final o total de requisições, os erros, a vazão e as latências p50, p95 e p99. A opção
`--unique` controla quantos textos diferentes são enviados: menos textos, mais acertos de cache.

### Demonstração guiada

```sh
make demo                     # pausa entre os passos: Enter para seguir
make demo AUTO=1              # roda tudo sem pausas
make demo STEPS="4 6"         # só os passos escolhidos
make demo LOAD_SECONDS=180    # duração da carga do passo 8 (padrão: 120 s)
```

O `tools/demo.sh` executa os 12 passos do roteiro contra o cluster (requer `make cluster`, `make k8s-up` e
`make monitoring`) e mostra cada comando antes de executá-lo:

| Passo | O que o script faz |
|---|---|
| 1 | abre o diagrama da arquitetura |
| 2 | `kubectl get pods,svc,hpa` e a rota pública |
| 3 | HTTP redirecionado (`301`), `401` sem token e com token inválido, `200` com token, headers de segurança |
| 4 | a mesma predição duas vezes: `cached: false` e depois `cached: true`; chaves no Redis |
| 5 | cria um lote, acompanha até `completed` e mostra as linhas no banco do `orders` |
| 6 | publica o mesmo resultado 3 vezes no broker: o banco continua com 1 registro por item; uma mensagem inválida vai para a DLQ |
| 7 | só uma réplica do `orders` executa a agregação (logs, métrica e banco); apaga a líder e a outra assume com *fencing token* maior |
| 8 e 9 | carga com o `loadgen.py` enquanto mostra o HPA a cada 15 s; na metade, apaga um pod da inferência; ao final, total de erros |
| 10 | inferência com 0 réplicas: `502` e depois `503` rápido (circuito aberto); religa e o circuito fecha sozinho |
| 11 | consultas ao Prometheus pelo proxy da API do Kubernetes: réplicas por serviço, req/s, p95, cache, HPA, líder |
| 12 | `.env` e `.certs/` fora do Git, nenhuma senha do `.env` nos arquivos versionados, Secrets no cluster |

Ao final, o script abre o Grafana (`http://127.0.0.1:3000`) e o Prometheus (`http://127.0.0.1:9090`) e os mantém
abertos até o Enter (ou Ctrl+C com `AUTO=1`). Nenhum segredo é impresso: o token aparece truncado e as senhas
ficam no `.env` e dentro dos pods.

### Desmontar

| Comando | O que faz |
|---|---|
| `make k8s-down` | remove a aplicação e mantém o cluster |
| `make cluster-delete` | apaga o cluster inteiro |

## 9. Cenários de falha

Os comandos abaixo usam o Kubernetes. Defina antes um atalho para o `kubectl`:

```sh
K="kubectl --context kind-sdcn -n ml-platform"
```

| Cenário | Comandos | O que observar |
|---|---|---|
| Pod da inferência some sob carga | com o `loadgen.py` rodando: `$K delete $($K get pods -l app=inference -o name \| head -1)` | o gerador termina com 0 erros; o Deployment recria o pod |
| Inferência inteira fora (circuit breaker) | `$K scale deploy/inference --replicas=0`, repetir a predição algumas vezes, depois `$K scale deploy/inference --replicas=2` | primeiro `502` (após o retry), depois `503` em cerca de 10 ms; 10 s depois de a inferência voltar, `200`. Logs: `$K logs -l app=gateway --tail=-1 \| grep circuit` |
| Líder do `orders` cai | descobrir a líder: `$K logs -l app=orders --since=1m --tail=-1 --prefix \| grep "aggregation run" \| tail -1`; apagar o pod dela: `$K delete pod <pod>` | a outra réplica registra `is now the leader` com um *fencing token* maior |
| Redis fora | `$K scale deploy/cache --replicas=0`, fazer predições, depois `$K scale deploy/cache --replicas=1` | predições continuam (`"cached": false`); a agregação do `orders` pausa e volta sozinha |
| RabbitMQ fora | `$K scale statefulset/broker --replicas=0`, criar um lote, depois `$K scale statefulset/broker --replicas=1` | o lote é aceito (`202`) e fica `accepted`; com o broker de volta, é processado até `completed` |

No Compose, os mesmos cenários usam `docker compose stop <serviço>` e `docker compose start <serviço>`. A trilha de
execuções da agregação pode ser consultada no banco:

```sh
docker compose exec orders-db psql -U orders -d orders -c \
  "SELECT run_by, fence, count(*), min(started_at), max(finished_at) FROM aggregation_runs GROUP BY 1, 2 ORDER BY 4;"
```

## 10. Observabilidade

| Comando | O que faz |
|---|---|
| `make prometheus` | abre o Prometheus em `http://127.0.0.1:9090` (*port-forward*; deixe o terminal aberto) |
| `make grafana` | abre o Grafana em `http://127.0.0.1:3000`, com `GRAFANA_ADMIN_USER` e `GRAFANA_ADMIN_PASSWORD` do `.env` |

O Prometheus coleta cada réplica a cada 15 s e guarda 2 dias de dados. O que é coletado da aplicação está em
`k8s/monitoring/podmonitors.yaml`. Nenhum dos dois tem rota pública.

O dashboard da aplicação, "Plataforma de Inferência (SDCN)", fica em `k8s/monitoring/grafana-dashboard.yaml` (um
ConfigMap que o Grafana carrega sozinho) e reúne taxa, erros, latência, réplicas, circuit breaker, líder e filas.

As consultas abaixo podem ser coladas na aba *Graph* do Prometheus ou no *Explore* do Grafana.

**Tráfego e erros**

```promql
# requisições por segundo, por rota e código de resposta
sum by (route, status) (rate(gateway_requests_total[2m]))

# porcentagem de respostas 5xx nos últimos 5 minutos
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

**Escala e recursos**

```promql
# réplicas atuais e desejadas de cada HPA
kube_horizontalpodautoscaler_status_current_replicas{namespace="ml-platform"}
kube_horizontalpodautoscaler_status_desired_replicas{namespace="ml-platform"}

# réplicas disponíveis por deployment
kube_deployment_status_replicas_available{namespace="ml-platform"}

# CPU usada por pod, em núcleos
sum by (pod) (rate(container_cpu_usage_seconds_total{namespace="ml-platform", container!=""}[2m]))

# pods que reiniciaram na última hora
sum by (pod) (increase(kube_pod_container_status_restarts_total{namespace="ml-platform"}[1h])) > 0
```

**Resiliência e coordenação**

```promql
# estado do circuit breaker de cada réplica do gateway: 0 fechado, 1 meio-aberto, 2 aberto
gateway_circuit_state

# chamadas recusadas por circuito aberto, e retries
sum by (upstream) (rate(gateway_circuit_rejections_total[5m]))
sum by (upstream) (rate(gateway_retries_total[5m]))

# quantas réplicas do orders são líderes (deve ser sempre 1) e qual é
sum(orders_leader_active)
orders_leader_active == 1

# execuções da agregação por pod nos últimos 10 minutos
sum by (pod, result) (increase(orders_aggregation_runs_total[10m]))
```

**Lotes e filas**

```promql
# mensagens esperando em cada fila, incluindo as DLQs
rabbitmq_queue_messages_ready

# itens tratados pelos workers e resultados gravados pelo orders, por desfecho
sum by (outcome) (increase(worker_messages_total[5m]))
sum by (outcome) (increase(orders_results_total[5m]))
```

`rate()` e `increase()` extrapolam as bordas da janela: um lote de 100 itens pode aparecer como 100 a 115. Para o
total exato desde o início de cada pod, use o contador direto, como `sum by (outcome) (worker_messages_total)`.

## 11. Testes e auditoria

| Comando | O que faz |
|---|---|
| `make test` | roda os testes unitários de todos os serviços, cada um com a sua `.venv`. Não precisa de Redis, Postgres nem RabbitMQ: as dependências externas são simuladas (o lock é testado com `fakeredis`, que executa os mesmos scripts Lua do Redis) |
| `make audit` | procura vulnerabilidades conhecidas (CVEs) nas dependências de todos os serviços, com `pip-audit` |

## 12. Referência dos comandos

| Comando | O que faz |
|---|---|
| `make help` | lista todos os comandos |
| `make env` | cria o `.env` a partir do `.env.example`, sem sobrescrever um existente |
| `make up` / `make down` / `make clean` | sobe, para, ou para e apaga os dados do Compose |
| `make ps` / `make logs s=<serviço>` | estado e logs do Compose |
| `make test` / `make audit` | testes e auditoria de dependências |
| `make cluster` | cria o cluster com TLS, Traefik e metrics-server (pode ser repetido: só atualiza o que mudou) |
| `make tls` | gera a CA local e o certificado em `.certs/` e cria o Secret do Traefik (já incluído no `make cluster`) |
| `make cluster-status` | nós, pods de infraestrutura e o Gateway |
| `make context` | aponta o `kubectl` e o k9s para o cluster |
| `make k8s-secrets` | cria ou atualiza os Secrets a partir do `.env` (já incluído no `make k8s-up`) |
| `make k8s-up` / `make k8s-down` / `make k8s-status` | aplica, remove ou mostra a aplicação no cluster |
| `make monitoring` / `make prometheus` / `make grafana` | instala o monitoramento e abre o Prometheus ou o Grafana |
| `make demo` | roda os 12 passos da demonstração (`AUTO=1`, `STEPS="..."`, `LOAD_SECONDS=...`) |
| `make report` | compila o relatório (`docs/relatorio/relatorio.tex`) em `docs/relatorio.pdf`, com TeX Live em Docker |
| `make cluster-delete` | apaga o cluster |

Versões fixadas no cluster:

| Componente | Versão |
|---|---|
| Kubernetes (kindest/node, fixado por digest) | v1.36.4 |
| Gateway API (CRDs) | v1.6.3 |
| Traefik | chart 42.4.1 (v3.7.19) |
| metrics-server | chart 3.14.0 (v0.9.0) |
| kube-prometheus-stack | chart 96.2.1 (Prometheus Operator v0.95.2) |

## 13. Estrutura do repositório

```
services/gateway/     entrada única: autenticação, rate limit, resiliência, encaminhamento
services/inference/   modelo e cache (starter kit da disciplina, evoluído)
services/orders/      lotes, banco próprio, outbox, resultados e eleição de líder
services/worker/      consumidor da fila de itens
k8s/cluster/          cluster kind, Traefik (HTTPS e redirecionamento), metrics-server e monitoramento
k8s/app/              manifestos da aplicação (Kustomize), um diretório por serviço
k8s/monitoring/       o que o Prometheus coleta da aplicação
tools/loadgen.py      gerador de carga (starter kit, com opções de token e de CA)
tools/demo.sh         demonstração guiada (make demo)
proposta/             proposta de arquitetura (Checkpoint 1)
docs/relatorio.pdf    relatório técnico final (fonte em docs/relatorio/)
docs/openapi/         contratos OpenAPI dos serviços HTTP
docker-compose.yml    ambiente de desenvolvimento
Makefile              todos os comandos
.env.example          modelo das variáveis e segredos locais (o .env real fica fora do Git)
.certs/               CA local e certificado do TLS (gerados por make tls; fora do Git)
```

---

## 14. Uso de IA

Durante o desenvolvimento deste projeto, utilizei o Claude (Anthropic) como ferramenta de apoio para a correção de
código e para a escrita de testes.
