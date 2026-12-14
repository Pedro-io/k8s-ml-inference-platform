#!/usr/bin/env bash
# Demonstração guiada: executa os 12 passos do roteiro contra o cluster kind.
#
# Uso:  make demo                  pausa entre os passos (Enter para seguir)
#       make demo AUTO=1           roda tudo sem pausas
#       make demo STEPS="4 6"      roda só os passos escolhidos
#       make demo LOAD_SECONDS=180 muda a duração da carga do passo 8
#
# Pré-requisitos: make cluster, make k8s-up e make monitoring já executados.
# Nenhum segredo é impresso: o token aparece truncado e as senhas ficam no .env
# e dentro dos pods.
set -uo pipefail

cd "$(dirname "$0")/.."

AUTO="${AUTO:-}"
STEPS="${STEPS:-1 2 3 4 5 6 7 8 9 10 11 12}"
LOAD_SECONDS="${LOAD_SECONDS:-120}"
API="https://127.0.0.1"
CA=".certs/ca.crt"
K="kubectl --context kind-sdcn -n ml-platform"
KM="kubectl --context kind-sdcn -n monitoring"
TMP="$(mktemp -d)"
PIDS=()

cleanup() {
    for pid in "${PIDS[@]}"; do kill "$pid" 2>/dev/null; done
    rm -rf "$TMP"
}
trap cleanup EXIT

# ---------- apresentação --------------------------------------------------------

B=$'\e[1m'; DIM=$'\e[2m'; CY=$'\e[36m'; GR=$'\e[32m'; YE=$'\e[33m'; RE=$'\e[31m'; R=$'\e[0m'

step() {  # step <n> <título>
    echo
    echo "${B}${CY}==================================================================${R}"
    echo "${B}${CY} Passo $1 · $2${R}"
    echo "${B}${CY}==================================================================${R}"
}
say()  { echo "${YE}» $*${R}"; }
ok()   { echo "${GR}✔ $*${R}"; }
fail() { echo "${RE}✘ $*${R}"; }

# run '<comando>': mostra o comando como está escrito (com $TOKEN literal) e executa.
run() {
    echo "${DIM}\$ $1${R}"
    eval "$1"
}

pause() {
    [ -n "$AUTO" ] && return
    read -r -p "${DIM}[Enter para continuar]${R} " _ </dev/tty
}

wants() { [[ " $STEPS " == *" $1 "* ]]; }

json() {  # json '<expressão python sobre d>' < documento
    python3 -c "import json,sys; d=json.load(sys.stdin); print($1)"
}

# ---------- auxiliares ----------------------------------------------------------

TOKEN=""
get_token() {
    TOKEN=$(curl -s --cacert "$CA" "$API/token" -d grant_type=client_credentials \
        -d client_id="$GATEWAY_CLIENT_ID" --data-urlencode client_secret="$GATEWAY_CLIENT_SECRET" \
        | json "d['access_token']")
    [ -n "$TOKEN" ] || { fail "não foi possível obter o token"; exit 1; }
}

predict() {  # predict <texto>: corpo da resposta
    local body
    body=$(python3 -c 'import json,sys; print(json.dumps({"text": sys.argv[1]}))' "$1")
    curl -s --cacert "$CA" "$API/predict" -H "Authorization: Bearer $TOKEN" \
        -H 'Content-Type: application/json' -d "$body"
}

psql_orders() {  # psql_orders <sql> [bid]: SQL fixo; o batch_id entra como variável do psql
    $K exec -i orders-db-0 -- sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v bid="$1"' _ "${2:-}" <<<"$1"
}

broker_publish() {  # broker_publish <routing_key> <payload>: publica dentro do pod do broker
    $K exec broker-0 -- sh -c 'rabbitmqadmin -q -u "$RABBITMQ_DEFAULT_USER" -p "$RABBITMQ_DEFAULT_PASS" \
        publish exchange=batches routing_key="$1" payload="$2" \
        properties="{\"content_type\":\"application/json\",\"delivery_mode\":2}"' _ "$1" "$2"
}

queue_depths() {
    $K exec broker-0 -- rabbitmqctl -q list_queues name messages | sort
}

orders_metric() {  # orders_metric <regex>: linhas da métrica em cada réplica do orders
    local pod
    for pod in $($K get pods -l app=orders -o jsonpath='{.items[*].metadata.name}'); do
        kubectl --context kind-sdcn get --raw "/api/v1/namespaces/ml-platform/pods/$pod:8000/proxy/metrics/" \
            | grep -E "$1" | grep -v '^#' | sed "s/^/$pod  /"
    done
}

promql() {  # promql <consulta>: valor atual pelo proxy da API do Kubernetes (sem port-forward)
    local q
    q=$(python3 -c 'import sys,urllib.parse; print(urllib.parse.quote(sys.argv[1]))' "$1")
    kubectl --context kind-sdcn get --raw \
        "/api/v1/namespaces/monitoring/services/monitoring-kube-prometheus-prometheus:9090/proxy/api/v1/query?query=$q" \
        | python3 -c '
import json, sys
r = json.load(sys.stdin)["data"]["result"]
if not r:
    print("   (sem dados)")
for s in r:
    labels = ", ".join(f"{k}={v}" for k, v in s["metric"].items() if k in ("route", "container", "horizontalpodautoscaler", "upstream", "result"))
    value = float(s["value"][1])
    print(f"   {value:10.3f}  {labels}")'
}

# ---------- verificação inicial -------------------------------------------------

[ -f .env ] || { fail ".env não encontrado (rode make env)"; exit 1; }
[ -f "$CA" ] || { fail "$CA não encontrado (rode make cluster)"; exit 1; }
set -a; . ./.env; set +a
$K get deploy gateway >/dev/null 2>&1 || { fail "aplicação não encontrada no cluster kind-sdcn (rode make cluster e make k8s-up)"; exit 1; }
for d in gateway inference orders worker cache; do
    $K rollout status "deploy/$d" --timeout=120s >/dev/null || { fail "deployment $d não está pronto"; exit 1; }
done
ok "cluster kind-sdcn pronto"

# ---------- 1. diagrama ---------------------------------------------------------

if wants 1; then
    step 1 "Arquitetura"
    say "Diagrama em proposta/arquitetura.png"
    command -v xdg-open >/dev/null && xdg-open proposta/arquitetura.png >/dev/null 2>&1 &
    say "4 serviços próprios (gateway, inference, orders, worker) + Redis, RabbitMQ e PostgreSQL do orders"
    pause
fi

# ---------- 2. o que está rodando -----------------------------------------------

if wants 2; then
    step 2 "Pods, services e HPA no Kubernetes"
    run "$K get pods,svc,hpa"
    run "$K get httproute"
    say "única rota pública: a do gateway, atrás do Traefik"
    pause
fi

# ---------- 3. autenticação -----------------------------------------------------

if wants 3; then
    step 3 "Gateway exige token (JWT)"
    say "HTTP é redirecionado para HTTPS:"
    run "curl -s -o /dev/null -w '%{http_code} -> %{redirect_url}\n' http://127.0.0.1/predict"
    say "sem token:"
    run "curl -s --cacert $CA -w '  HTTP %{http_code}\n' $API/predict -H 'Content-Type: application/json' -d '{\"text\": \"oi\"}'"
    say "token inválido:"
    run "curl -s --cacert $CA -w '  HTTP %{http_code}\n' $API/predict -H 'Authorization: Bearer abc.def.ghi' -H 'Content-Type: application/json' -d '{\"text\": \"oi\"}'"
    say "pedindo um token com as credenciais do cliente (lidas do .env):"
    get_token
    ok "token obtido: ${TOKEN:0:24}… (expira em 15 min)"
    say "com token:"
    run "curl -s --cacert $CA -w '  HTTP %{http_code}\n' $API/predict -H \"Authorization: Bearer \$TOKEN\" -H 'Content-Type: application/json' -d '{\"text\": \"o produto chegou rápido e bem embalado\"}'"
    say "headers de segurança na resposta:"
    run "curl -s --cacert $CA -D - -o /dev/null $API/predict -H \"Authorization: Bearer \$TOKEN\" -H 'Content-Type: application/json' -d '{\"text\": \"oi\"}' | grep -iE 'strict-transport|content-security|x-frame|x-content-type'"
    pause
fi

# ---------- 4. cache ------------------------------------------------------------

if wants 4; then
    step 4 "Predição síncrona e repetição vinda do cache"
    get_token
    TEXT="a entrega atrasou mas o suporte resolveu $(date +%H%M%S)"
    say "texto novo: \"$TEXT\""
    say "1ª chamada (calcula no modelo e grava no Redis):"
    predict "$TEXT"; echo
    say "2ª chamada com o mesmo texto (vem do cache):"
    predict "$TEXT"; echo
    say "chave no Redis: pred:{versão do modelo}:{sha256 do texto}, TTL de 1 h"
    run "$K exec deploy/cache -- redis-cli --scan --pattern 'pred:*' --count 1000 | head -3"
    pause
fi

# ---------- 5. lote -------------------------------------------------------------

BATCH=""
if wants 5 || wants 6; then
    get_token
    BODY='{"items": [{"text": "chegou antes do prazo, adorei"}, {"text": "veio quebrado e ninguém responde"}, {"text": "produto ok, nada demais"}]}'
fi
if wants 5; then
    step 5 "Lote: gateway → orders → RabbitMQ → worker → orders → banco"
    say "envio do lote (202: aceito, processamento assíncrono):"
    RESP=$(curl -s --cacert "$CA" -w '\n%{http_code}' "$API/batches" -H "Authorization: Bearer $TOKEN" \
        -H 'Content-Type: application/json' -d "$BODY")
    echo "$RESP" | head -1; echo "  HTTP $(echo "$RESP" | tail -1)"
    BATCH=$(echo "$RESP" | head -1 | json "d['batch_id']")
    say "acompanhando o lote $BATCH:"
    for _ in $(seq 1 30); do
        STATUS=$(curl -s --cacert "$CA" "$API/batches/$BATCH" -H "Authorization: Bearer $TOKEN")
        echo "  $(echo "$STATUS" | json "f\"{d['status']}: {d['completed']}/{d['total']}\"")"
        [ "$(echo "$STATUS" | json "d['status']")" = completed ] && break
        sleep 1
    done
    echo "$STATUS" | python3 -m json.tool
    say "o mesmo lote no banco do orders (só o orders acessa este banco):"
    psql_orders "SELECT item_id, label, round(score::numeric, 3) AS score, created_at FROM predictions WHERE batch_id = :'bid' ORDER BY item_id;" "$BATCH"
    pause
fi

# ---------- 6. reentrega e DLQ --------------------------------------------------

if wants 6; then
    step 6 "Reentrega sem duplicar (consumidor idempotente) e DLQ"
    if [ -z "$BATCH" ]; then  # passo 6 rodado sozinho: cria um lote para usar
        BATCH=$(curl -s --cacert "$CA" "$API/batches" -H "Authorization: Bearer $TOKEN" \
            -H 'Content-Type: application/json' -d "$BODY" | json "d['batch_id']")
        sleep 5
    fi
    RESULT=$(curl -s --cacert "$CA" "$API/batches/$BATCH" -H "Authorization: Bearer $TOKEN" | python3 -c '
import json, sys
d = json.load(sys.stdin); r = d["results"][0]
print(json.dumps({"batch_id": d["batch_id"], "item_id": r["item_id"], "label": r["label"],
                  "score": r["score"], "model_version": r["model_version"], "cached": r["cached"]}))')
    say "predições gravadas para o lote antes:"
    psql_orders "SELECT count(*) AS predicoes FROM predictions WHERE batch_id = :'bid';" "$BATCH"
    say "simulando a reentrega: o MESMO resultado publicado 3 vezes em batch.results"
    echo "${DIM}$RESULT${R}"
    for _ in 1 2 3; do broker_publish batch.results "$RESULT"; done
    sleep 3
    say "depois (continua igual: a chave (batch_id, item_id) impede a duplicata):"
    psql_orders "SELECT count(*) AS predicoes FROM predictions WHERE batch_id = :'bid';" "$BATCH"
    say "o orders contou as duplicatas e confirmou (ack) as mensagens:"
    orders_metric 'orders_results_total\{outcome="(stored|duplicate)"'
    echo
    say "mensagem inválida (sem batch_id) em batch.requests: o worker rejeita e ela vai para a DLQ"
    say "filas antes:"
    queue_depths
    broker_publish batch.requests '{"texto": "mensagem fora do contrato"}'
    sleep 3
    say "filas depois:"
    queue_depths
    pause
fi

# ---------- 7. coordenação ------------------------------------------------------

if wants 7; then
    step 7 "Coordenação: só uma réplica do orders executa a agregação"
    say "réplicas do orders e a métrica orders_leader_active (1 = líder):"
    orders_metric '^orders_leader_active '
    say "logs dos últimos 25 s das duas réplicas: só uma executa"
    run "$K logs -l app=orders --since=25s --tail=-1 --prefix | grep -E 'aggregation run|leader'"
    say "trilha no banco (execuções por réplica e fencing token, últimos 15 min):"
    psql_orders "SELECT run_by, fence, count(*) AS execucoes, min(started_at) AS inicio, max(finished_at) AS fim FROM aggregation_runs WHERE started_at > now() - interval '15 minutes' GROUP BY 1, 2 ORDER BY inicio;"
    LEADER=$($K logs -l app=orders --since=30s --tail=-1 --prefix | grep 'aggregation run by' | tail -1 \
        | sed -E 's/.*aggregation run by ([^ ]+) .*/\1/')
    if [ -n "$LEADER" ]; then
        say "derrubando a líder ($LEADER):"
        run "$K delete pod $LEADER --wait=false"
        sleep 12
        say "outra réplica assume com um fencing token maior:"
        run "$K logs -l app=orders --since=15s --tail=-1 --prefix | grep -E 'is now the leader|aggregation run' | head -3"
        orders_metric '^orders_leader_active '
    else
        fail "não encontrei a líder nos logs"
    fi
    pause
fi

# ---------- 8 e 9. carga, HPA e queda de pod ------------------------------------

if wants 8 || wants 9; then
    step 8 "Carga e HPA subindo réplicas (${LOAD_SECONDS} s)"
    # Uma carga recente deixa o HPA alto por cerca de 1 min (janela de estabilização de 60 s).
    # Para a escala ficar visível, começa do mínimo de cada HPA.
    for hpa in gateway inference; do
        MIN=$($K get hpa "$hpa" -o jsonpath='{.spec.minReplicas}')
        CUR=$($K get deploy "$hpa" -o jsonpath='{.spec.replicas}')
        if [ "$CUR" -gt "$MIN" ]; then
            say "$hpa ainda está com $CUR réplicas de uma carga anterior; voltando ao mínimo ($MIN)"
            run "$K scale deploy/$hpa --replicas=$MIN"
            $K rollout status "deploy/$hpa" --timeout=120s >/dev/null
        fi
    done
    for _ in $(seq 1 20); do  # o status do HPA só atualiza a cada 15 s
        STALE=0
        for hpa in gateway inference; do
            [ "$($K get hpa "$hpa" -o jsonpath='{.status.currentReplicas}')" = \
              "$($K get hpa "$hpa" -o jsonpath='{.spec.minReplicas}')" ] || STALE=1
        done
        [ "$STALE" = 0 ] && break
        sleep 2
    done
    get_token
    say "gerador de carga: 16 conexões em paralelo, por ${LOAD_SECONDS} s"
    python3 tools/loadgen.py --url "$API/predict" --token "$TOKEN" --cacert "$CA" \
        --concurrency 16 --duration "$LOAD_SECONDS" >"$TMP/load.txt" 2>&1 &
    LOAD_PID=$!
    PIDS+=("$LOAD_PID")
    START=$(date +%s); KILLED=""
    while kill -0 "$LOAD_PID" 2>/dev/null; do
        NOW=$(( $(date +%s) - START ))
        echo "${B}--- t = ${NOW}s${R}"
        $K get hpa --no-headers | awk '{printf "  HPA %-10s CPU %-10s réplicas %s (mín %s, máx %s)\n", $1, $4, $7, $5, $6}'
        if wants 9 && [ -z "$KILLED" ] && [ "$NOW" -ge $(( LOAD_SECONDS / 2 )) ]; then
            VICTIM=$($K get pods -l app=inference -o name | head -1)
            echo
            echo "${B}${CY} Passo 9 · Derrubar um pod sob carga${R}"
            run "$K delete $VICTIM --wait=false"
            KILLED=1
        fi
        sleep 15
    done
    wait "$LOAD_PID" 2>/dev/null
    say "resultado do gerador (erros devem ser 0, mesmo com o pod derrubado):"
    cat "$TMP/load.txt"
    run "$K get hpa"
    run "$K get pods -l app=inference"
    say "o Deployment recriou o pod; o HPA volta ao mínimo sozinho cerca de 1 min depois da carga (janela de estabilização de 60 s)"
    pause
fi

# ---------- 10. circuit breaker -------------------------------------------------

if wants 10; then
    step 10 "Circuit breaker, retry e timeout com falha induzida"
    get_token
    say "derrubando a inferência inteira (0 réplicas):"
    run "$K scale deploy/inference --replicas=0"
    $K wait --for=delete pod -l app=inference --timeout=90s >/dev/null 2>&1
    say "chamadas seguidas: primeiro 502 (após os retries), depois 503 rápido (circuito aberto)"
    OPEN=0
    for i in $(seq 1 30); do
        OUT=$(curl -s --cacert "$CA" -o /dev/null -w '%{http_code} %{time_total}' "$API/predict" \
            -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d '{"text": "teste do disjuntor"}')
        LC_NUMERIC=C printf '  chamada %2d: HTTP %s em %.3f s\n' "$i" "${OUT% *}" "${OUT#* }"
        if [ "${OUT% *}" = 503 ]; then OPEN=$((OPEN + 1)); else OPEN=0; fi
        [ "$OPEN" -ge 4 ] && break
    done
    say "transições do circuito nos logs do gateway:"
    run "$K logs -l app=gateway --since=2m --tail=-1 --prefix --timestamps | grep 'circuit inference' | sort -k2 | tail -6"
    say "religando a inferência:"
    run "$K scale deploy/inference --replicas=2"
    $K rollout status deploy/inference --timeout=120s >/dev/null
    say "aguardando os 10 s do circuito aberto; o meio-aberto deixa uma chamada de teste passar"
    sleep 11
    for i in $(seq 1 10); do
        CODE=$(curl -s --cacert "$CA" -o /dev/null -w '%{http_code}' "$API/predict" \
            -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d '{"text": "voltou?"}')
        echo "  chamada $i: HTTP $CODE"
        [ "$CODE" = 200 ] && break
        sleep 2
    done
    run "$K logs -l app=gateway --since=1m --tail=-1 --prefix --timestamps | grep 'circuit inference' | sort -k2 | tail -4"
    pause
fi

# ---------- 11. observabilidade -------------------------------------------------

if wants 11; then
    step 11 "Observabilidade: Prometheus e Grafana"
    if ! $KM get svc monitoring-kube-prometheus-prometheus >/dev/null 2>&1; then
        fail "monitoramento não instalado (rode make monitoring)"
    else
        say "réplicas no ar coletadas pelo Prometheus, por serviço (broker = rabbitmq):"
        promql 'count by (container) (up{namespace="ml-platform"} == 1)'
        say "requisições por segundo por rota (últimos 2 min):"
        promql 'sum by (route) (rate(gateway_requests_total{route!~"/healthz|/readyz"}[2m])) > 0'
        say "p95 da latência por rota, em segundos:"
        promql 'histogram_quantile(0.95, sum by (le, route) (rate(gateway_request_duration_seconds_bucket{route!~"/healthz|/readyz"}[5m]))) > 0'
        say "taxa de acerto do cache, em %:"
        promql '100 * sum(rate(cache_lookups_total{result="hit"}[5m])) / sum(rate(cache_lookups_total[5m]))'
        say "réplicas de cada HPA:"
        promql 'kube_horizontalpodautoscaler_status_current_replicas{namespace="ml-platform"}'
        say "líderes do orders (deve ser 1):"
        promql 'sum(orders_leader_active)'
        say "Grafana e Prometheus ficam abertos no final da demonstração (consultas no README, seção 10)"
        say "rastreamento distribuído (trace) não foi implementado; a observabilidade é por métricas"
    fi
    pause
fi

# ---------- 12. segredos --------------------------------------------------------

if wants 12; then
    step 12 "Segredos fora do código"
    say "arquivos .env versionados (só o modelo, sem valores reais):"
    run "git ls-files | grep -E '(^|/)\.env' || true"
    say ".env e a CA local estão no .gitignore:"
    run "git check-ignore -v .env .certs/ca.key"
    say "nenhuma senha ou chave do .env aparece em arquivos versionados (os valores não são impressos):"
    LEAKS=0
    while IFS='=' read -r key value; do
        [[ "$key" =~ (PASSWORD|SECRET|KEY|TOKEN)$ && -n "$value" ]] || continue
        if grep -qxF -- "$key=$value" .env.example; then
            fail "$key ainda usa o valor de exemplo do .env.example: troque no .env"; LEAKS=1
        elif git grep -qF -- "$value" -- ':!.env.example'; then
            fail "$key aparece em um arquivo versionado"; LEAKS=1
        else
            ok "$key: só no .env"
        fi
    done < .env
    say "no cluster, as senhas são Secrets criados a partir do .env (make k8s-secrets):"
    run "$K get secrets"
    run "grep -n -A1 'secretRef' k8s/app/*/deployment.yaml"
    pause
fi

# ---------- final: Grafana e Prometheus abertos ---------------------------------

forward() {  # forward <porta> <serviço> <porta do serviço>
    if (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; then
        ok "porta $1 já está em uso (port-forward já aberto?)"
    else
        $KM port-forward "svc/$2" "$1:$3" >/dev/null 2>&1 &
        PIDS+=("$!")
    fi
}
if $KM get svc monitoring-grafana >/dev/null 2>&1; then
    step "final" "Painéis"
    forward 3000 monitoring-grafana 80
    forward 9090 monitoring-kube-prometheus-prometheus 9090
    sleep 2
    ok "Grafana:    http://127.0.0.1:3000  (usuário e senha: GRAFANA_ADMIN_USER e GRAFANA_ADMIN_PASSWORD do .env)"
    ok "Prometheus: http://127.0.0.1:9090"
    if [ -n "$AUTO" ]; then
        say "Ctrl+C fecha os painéis"
        wait
    else
        read -r -p "${DIM}[Enter fecha os painéis e encerra a demonstração]${R} " _ </dev/tty
    fi
fi
ok "demonstração concluída"
