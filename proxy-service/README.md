# Proxy Service — Lidando com Rate Limiting

Serviço de proxy resiliente para consumir a API `score.hsborges.dev` respeitando o limite de **1 req/s**, com fila de prioridades, cache TTL, controle adaptativo de penalidades e observabilidade.

---

## Índice

1. [Decisões de Design e Padrões](#1-decisões-de-design-e-padrões)
2. [Arquitetura](#2-arquitetura)
3. [Como Rodar](#3-como-rodar)
4. [Variáveis de Ambiente](#4-variáveis-de-ambiente)
5. [Endpoints Internos e Exemplos](#5-endpoints-internos-e-exemplos)
6. [Cenários de Teste](#6-cenários-de-teste)
7. [Relato Técnico — Trade-offs e Análise Crítica](#7-relato-técnico--trade-offs-e-análise-crítica)

---

## 1. Decisões de Design e Padrões

### Padrões Adotados

#### Proxy Pattern *(obrigatório pelo enunciado)*
O serviço mantém a interface do upstream (`GET /score` com os mesmos query params), abstraindo apenas o `client_id`. Clientes internos não precisam saber da existência do rate limit ou das credenciais.

#### Queue/Buffer + Scheduler (produtor/consumidor)
Um `asyncio.PriorityQueue` desacopla os clientes internos do upstream. Um único worker consome a fila emitindo no máximo **1 req/s**. Isso garante:
- Absorção de rajadas (até `MAX_QUEUE_SIZE` requisições em buffer).
- Backpressure explícito: fila cheia retorna `503` com fallback em stale cache.

#### Strategy — Política de Fila Configurável
A ordenação da fila aceita dois critérios:
- **Prioridade** (header `X-Priority`, int): maior valor → processado antes.
- **Deadline/TTL** (header `X-TTL`, segundos): itens expirados são descartados (`DROPPED`) com motivo explícito antes de chegar ao upstream.

Tie-break por ordem de chegada (`arrival_order`), garantindo comportamento FIFO dentro da mesma prioridade.

#### Adaptive Rate Control (Controle Adaptativo)
Ao detectar latência de resposta superior ao `PENALTY_THRESHOLD_S` (padrão: 2,5s), o scheduler interpreta como penalidade do upstream e aplica um cooldown extra (`PENALTY_COOLDOWN_S`, padrão: 3s) antes da próxima emissão. Isso evita cascata de penalidades.

#### TTL Cache com Stale Fallback
Cache LRU duplo:
- **Fresh TTL** (`CACHE_TTL_S`): retorno normal sem consultar upstream.
- **Stale TTL** (`CACHE_STALE_TTL_S`): retorno de emergência quando a fila está cheia ou o upstream está degradado (header `X-Cache: STALE`).

#### Retry com backoff linear
Falhas transitórias (timeout de rede, 5xx) são retentadas até `MAX_RETRIES` vezes com backoff de `0.5 × tentativa` segundos, sem nunca violar o rate limit (o retry também passa pelo `_wait_for_slot`).

---

### Padrões Rejeitados

| Padrão | Motivo da Rejeição |
|---|---|
| **Circuit Breaker completo** | O upstream tem apenas 1 endpoint e o enunciado não exige isolação de falhas complexa. Um flag `upstream_healthy` + retry simples atende sem a complexidade de estados half-open/open/closed. |
| **Redis para fila** | Adicionaria dependência de infraestrutura desnecessária para um único processo. `asyncio.PriorityQueue` é suficiente e garante consistência no event loop. |
| **Token Bucket externo** | A latência do upstream é variável (penalidade de +2s). Um token bucket puro não detecta nem se adapta à penalidade. O scheduler com `_wait_for_slot` adaptativo é mais adequado. |
| **Prometheus + Grafana** | Aumentaria o `docker-compose.yml` com 2 serviços extras sem acréscimo funcional para o avaliador. As métricas são expostas em JSON em `/metrics`. |

---

## 2. Arquitetura

```
Cliente Interno 1 ─┐
Cliente Interno 2 ─┤──► GET /proxy/score ──► [Cache Miss?]
Cliente Interno N ─┘                              │
                                        ┌─────────▼──────────┐
                                        │  asyncio.Priority   │
                                        │  Queue (max=100)    │
                                        │  (priority + TTL)   │
                                        └─────────┬──────────┘
                                                  │ 1 item/s
                                        ┌─────────▼──────────┐
                                        │   Scheduler Worker  │
                                        │ _wait_for_slot()    │
                                        │ Adaptive cooldown   │
                                        └─────────┬──────────┘
                                                  │
                                        ┌─────────▼──────────┐
                                        │  Upstream Client    │
                                        │  + Client ID inject │
                                        │  + Retry (n=2)      │
                                        └─────────┬──────────┘
                                                  │
                                        score.hsborges.dev/score
```

**Fluxo de uma requisição:**

1. `GET /proxy/score?...` chega no FastAPI.
2. Verifica cache — se hit, retorna imediatamente (`X-Cache: HIT`).
3. Se fila cheia → retorna stale cache ou `503 SHED_LOAD`.
4. Enfileira com prioridade e deadline. Aguarda future assíncrono.
5. Scheduler consome a fila a ~1 req/s com controle adaptativo.
6. Upstream responde → resultado vai ao cache + resolve future do chamador.

---

## 3. Como Rodar

### Pré-requisitos
- Docker e Docker Compose instalados.
- `CLIENT_ID` válido para `score.hsborges.dev`.

### Passo a Passo

```bash
# 1. Clone o repositório
git clone https://github.com/SEU_USER/proxy-service.git
cd proxy-service

# 2. Configure as variáveis de ambiente
cp .env.example .env
# Edite .env e preencha CLIENT_ID=seu_client_id_aqui

# 3. Suba o serviço
docker compose up --build

# O proxy estará disponível em http://localhost:8000
```

### Rodar localmente (sem Docker)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export CLIENT_ID=seu_client_id
uvicorn app.main:app --reload --port 8000
```

### Rodar os testes unitários

```bash
pip install -r requirements-dev.txt
pytest tests/test_unit.py -v
```

### Rodar o test harness de aceitação

> ⚠️ O proxy precisa estar rodando antes.

```bash
pip install -r requirements-dev.txt
python tests/test_harness.py --base-url http://localhost:8000
```

---

## 4. Variáveis de Ambiente

| Variável | Padrão | Descrição |
|---|---|---|
| `CLIENT_ID` | *(obrigatório)* | ID do cliente para autenticação no upstream |
| `UPSTREAM_BASE_URL` | `https://score.hsborges.dev` | URL base do upstream |
| `RATE_LIMIT_RPS` | `1.0` | Requisições por segundo ao upstream |
| `MAX_QUEUE_SIZE` | `100` | Tamanho máximo da fila interna |
| `REQUEST_TIMEOUT_S` | `30.0` | Timeout total de uma requisição (fila + upstream) |
| `CACHE_TTL_S` | `60` | TTL do cache "fresco" em segundos |
| `CACHE_STALE_TTL_S` | `300` | TTL do cache "stale" (fallback) em segundos |
| `CACHE_MAX_SIZE` | `500` | Entradas máximas no cache LRU |
| `UPSTREAM_TIMEOUT_S` | `10.0` | Timeout de uma chamada HTTP ao upstream |
| `PENALTY_THRESHOLD_S` | `2.5` | Latência acima deste valor → penalidade detectada |
| `PENALTY_COOLDOWN_S` | `3.0` | Segundos extras de espera ao detectar penalidade |
| `MAX_RETRIES` | `2` | Número de retentativas em falhas transitórias |

---

## 5. Endpoints Internos e Exemplos

### `GET /proxy/score` — RF1

Repassa a requisição ao upstream com rate limiting, fila e cache.

**Headers opcionais:**

| Header | Tipo | Descrição |
|---|---|---|
| `X-Priority` | int (≥0) | Prioridade na fila (maior = mais prioritário). Padrão: 0 |
| `X-TTL` | int (segundos) | Tempo máximo de espera na fila. 0 = sem TTL |

**Exemplos:**

```bash
# Requisição básica
curl "http://localhost:8000/proxy/score?user_id=123"

# Alta prioridade
curl -H "X-Priority: 10" "http://localhost:8000/proxy/score?user_id=123"

# Com TTL de 5 segundos (descarta se ficar mais que 5s na fila)
curl -H "X-TTL: 5" "http://localhost:8000/proxy/score?user_id=123"

# Ambos
curl -H "X-Priority: 5" -H "X-TTL: 10" "http://localhost:8000/proxy/score?user_id=123"
```

**Respostas:**

| Status | Situação |
|---|---|
| `200` | Sucesso. `X-Cache: HIT` (cache) ou `MISS` (upstream) |
| `200` | Degradação: `X-Cache: STALE` + `X-Degraded: queue-full` |
| `410` | TTL da requisição expirou na fila (`DROPPED`) |
| `503` | Fila cheia e sem stale cache (`SHED_LOAD`) |
| `504` | Timeout total da requisição |
| `502` | Erro no upstream após retries |

---

### `GET /metrics` — RF2

```bash
curl http://localhost:8000/metrics
```

```json
{
  "uptime_s": 42.1,
  "counters": {
    "requests_enqueued": 25,
    "cache_hits": 5,
    "cache_misses": 20,
    "upstream_requests": 18,
    "upstream_success": 17,
    "upstream_errors": 1,
    "upstream_retries": 2,
    "penalties_detected": 0,
    "penalty_cooldowns": 0,
    "requests_dropped_ttl": 3,
    "requests_shed": 0,
    "stale_cache_served": 0
  },
  "gauges": {
    "queue_size": 2
  },
  "histograms": {
    "upstream_latency_s": {
      "count": 18,
      "min": 0.11,
      "max": 1.05,
      "mean": 0.35,
      "percentiles": { "p50": 0.28, "p90": 0.72, "p95": 0.91, "p99": 1.02 }
    },
    "e2e_latency_s": { "..." : "..." }
  }
}
```

---

### `GET /health` — RF3

```bash
curl http://localhost:8000/health
```

```json
{
  "status": "ok",
  "queue_size": 0,
  "upstream_healthy": true,
  "penalty_active": false
}
```

---

### `GET /docs` — Swagger UI

Disponível em `http://localhost:8000/docs` (gerado automaticamente pelo FastAPI).

---

## 6. Cenários de Teste

Execute com:
```bash
python tests/test_harness.py
```

| Cenário | O que faz | Critério de Sucesso |
|---|---|---|
| 1. Rajada | 20 req simultâneas | 0 penalidades; upstream recebe ~1 req/s |
| 2. Penalidade | 5 req sequenciais pelo proxy | Nenhuma penalidade detectada |
| 3. Timeout | Req com upstream potencialmente lento | Retorna stale ou erro amigável |
| 4. Política de Fila | Mix de prioridades + TTL curto | High-prio processa antes; TTL descarta corretamente |
| 5. Observabilidade | Leitura das métricas | Todos os contadores e histogramas presentes |

---

## 7. Relato Técnico — Trade-offs e Análise Crítica

### Padrões Adotados e Justificativas

**Proxy + PriorityQueue + TTL Cache:** combinação direta com os requisitos. O Proxy abstrai credenciais; a fila desacopla produção de consumo; o cache evita round-trips desnecessários.

**Controle adaptativo de penalidade:** a API penaliza com +2s de latência. Detectar isso via limiar de latência (`PENALTY_THRESHOLD_S`) e pausar o scheduler (`PENALTY_COOLDOWN_S`) é mais robusto que um token bucket fixo, pois reage à realidade observada e não a um modelo teórico.

### Trade-offs

| Decisão | Vantagem | Desvantagem |
|---|---|---|
| Fila em memória (asyncio) | Zero latência de I/O, zero dependências extras | Não persiste entre restarts; não distribui entre múltiplas instâncias |
| Cache em memória | Simples, rápido | Não compartilhado entre instâncias; limpo ao reiniciar |
| Worker único | Garante 1 req/s sem sincronização complexa | Não aproveita múltiplos `client_id`s (se houvesse) |
| `httpx.AsyncClient` | Totalmente assíncrono, connection pooling | — |
| Stale cache como fallback | Degradação graciosa sem downtime total | Pode retornar dados desatualizados |

### Experimentos Esperados

**Rajada de 20 req em 1s:**
- Sem proxy: 19 penalidades, latência total ~40s.
- Com proxy: 0 penalidades, fila absorve, resposta fluida em ~20s (1 req/s).

**Penalidade detectada:**
- Quando latência > 2,5s, o scheduler aplica cooldown de 3s extras.
- Isso evita "snowball" de penalidades consecutivas.

**Fila cheia:**
- Se chegarem 100+ req simultâneas, a 101ª recebe `503` com contexto claro.
- Se houver stale cache, recebe `200 X-Cache: STALE` de forma transparente.

### Análise Crítica

O maior risco desta arquitetura é a **fila em memória**: um restart do serviço descarta todas as requisições em fila. Para produção real, seria recomendável Redis + Redis Streams como backend de fila com persistência.

O controle adaptativo de penalidade baseia-se em latência observada, o que é uma heurística. Se o upstream simplesmente ficar lento sem penalizar, o cooldown seria aplicado desnecessariamente. Uma API que retornasse um header explícito de penalidade (`Retry-After`) eliminaria essa ambiguidade.

A ausência de autenticação nos endpoints internos (`/proxy/score`, `/metrics`) é intencional para este desafio, mas em produção exigiria pelo menos autenticação por API Key ou mTLS.
