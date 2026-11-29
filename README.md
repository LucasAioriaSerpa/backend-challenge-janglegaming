# Distributed Wagering Processor

Serviço financeiro distribuído para processamento de transações de apostas de iGaming recebidas via **HTTP** e **AWS SQS FIFO (LocalStack)** de múltiplos provedores, com garantias estritas de correção monetária, concorrência multi-instância, idempotência persistente, consistência saldo × ledger, inbox/outbox transacional e observabilidade Prometheus/JSON.

---

## Sumário

- [Stack e Pré-requisitos](#stack-e-pré-requisitos)
- [Arquitetura em Camadas](#arquitetura-em-camadas)
- [Subindo o Ambiente com Docker Compose (3 instâncias)](#subindo-o-ambiente-com-docker-compose-3-instâncias)
- [Execução Local (Dev / Worker-Only)](#execução-local-dev--worker-only)
- [Migrations e Verificação de Constraints](#migrations-e-verificação-de-constraints)
- [Endpoints HTTP](#endpoints-http)
- [Mensageria SQS & Filas](#mensageria-sqs--filas)
- [Observabilidade (`/metrics`, `/health/*` e Logs JSON)](#observabilidade-metrics-health-e-logs-json)
- [Testes (Unidade, Integração, E2E, Concorrência e Carga)](#testes-unidade-integração-e2e-concorrência-e-carga)
- [Variáveis de Ambiente](#variáveis-de-ambiente)
- [Documentação Complementar](#documentação-complementar)

---

## Stack e Pré-requisitos

- **Runtime / Package Manager / Test Runner:** Bun `1.x` (`1.2+` no `Dockerfile`)
- **Linguagem:** TypeScript em modo estrito (`strict`, sem `any`)
- **Framework HTTP & DI:** NestJS `12` (`@nestjs/platform-express`)
- **Banco de Dados & ORM:** PostgreSQL `16` + MikroORM `7` (`EntityManager.transactional()` e `LockMode.PESSIMISTIC_WRITE`)
- **Precisão Monetária:** `decimal.js` + coluna PostgreSQL `numeric(19,2)` mapeada por `NumericDecimalType` (sem `number`/`float`/`double`)
- **Mensageria:** AWS SQS FIFO via `@aws-sdk/client-sqs` + LocalStack `3.8`
- **Métricas:** `prom-client` (`/metrics`)

Pré-requisitos para execução completa:

- **Docker** e **Docker Compose** (para PostgreSQL, LocalStack e cluster `app1..app3`)
- **Bun 1.x** (para execução local fora de containers, unit tests, typecheck e scripts)
- **`psql`** (opcional, para rodar `bun run db:verify-constraints` diretamente no host)

---

## Arquitetura em Camadas

```text
src/
├── domain/          # Entidades puras (Wallet, WagerTransaction, WalletLedgerEntry, Money,
│                    # InboxMessage, OutboxMessage), eventos, FailureCode e canonical hash.
│                    # Zero imports de NestJS, MikroORM, pg ou AWS SDK.
├── application/     # Casos de uso (1 classe = 1 execute), DTOs e portas de saída/entrada.
│                    # Importa apenas domain/ e application/.
├── infrastructure/  # MikroORM (entities, mappers, repos, migrations), SQS consumer/publisher,
│                    # Outbox & PendingReference workers, Observability (ALS logger + Prometheus),
│                    # Health probe e NoopProviderIdentityAdapter.
└── interfaces/http/ # Controllers, pipes de validação, CorrelationIdMiddleware, GlobalExceptionFilter,
                     # ProviderAuthGuard e @Public().
```

A regra de dependência entre camadas é verificada automaticamente em `test/unit/architecture-dependencies.spec.ts`.

---

## Subindo o Ambiente com Docker Compose (3 instâncias)

1. Copie as variáveis de exemplo (opcional; o `docker-compose.yml` já define defaults locais seguros):

```bash
cp .env.example .env
```

2. Suba PostgreSQL, LocalStack (que cria automaticamente `wager-transactions.fifo`, `wager-transactions-dlq.fifo` e `wager-events.fifo` via `localstack/init-sqs.sh`), o serviço `migrator` e **3 instâncias simultâneas** da aplicação (`app1` na porta `3001`, `app2` na `3002`, `app3` na `3003`):

```bash
docker compose up -d --build
```

3. Verifique a saúde das instâncias:

```bash
curl -s http://localhost:3001/health/ready
curl -s http://localhost:3002/health/ready
curl -s http://localhost:3003/health/ready
```

4. Para encerrar o ambiente (mantendo ou removendo volumes):

```bash
docker compose down        # preserva pgdata
docker compose down -v     # limpa banco e reinicia do zero
```

---

## Execução Local (Dev / Worker-Only)

Instale dependências e suba apenas a infraestrutura (`postgres` + `localstack`) quando quiser rodar a aplicação diretamente via Bun no host:

```bash
bun install
docker compose up -d postgres localstack
bun run migration:up
bun run dev
```

Cada subsistema é habilitado ou desabilitado por variáveis de ambiente (`src/main.ts` usa `NestFactory.create` quando `HTTP_SERVER_ENABLED=true` e `NestFactory.createApplicationContext` quando `HTTP_SERVER_ENABLED=false`):

```bash
# Exemplo: processo dedicado apenas ao consumidor SQS e ao publisher da outbox
HTTP_SERVER_ENABLED=false \
SQS_CONSUMER_ENABLED=true \
OUTBOX_PUBLISHER_ENABLED=true \
PENDING_REF_WORKER_ENABLED=false \
INSTANCE_ID=worker-dedicated-1 \
bun run start
```

---

## Migrations e Verificação de Constraints

Migrations versionadas e reversíveis ficam em `src/infrastructure/persistence/mikroorm/migrations/`:

```bash
bun run migration:up       # Aplica todas as migrations pendentes
bun run migration:list     # Lista status das migrations
bun run migration:pending  # Lista migrations pendentes
bun run migration:down     # Reverte a ultima migration aplicada
```

Para validar no PostgreSQL real que **todas** as constraints (`CHECK`, `UNIQUE`, índices parciais e trigger de imutabilidade do ledger) estão ativas e bloqueiam violações:

```bash
DATABASE_URL="postgresql://wagering:wagering_secret@localhost:5432/wagering" \
  bun run db:verify-constraints
```

---

## Endpoints HTTP

Todas as requisições HTTP recebem/propagam `X-Correlation-Id`. Valores monetários usam `{ "amount": "25.00", "currency": "BRL" }` com string decimal de exatamente 2 casas.

| Método | Rota                                                                  | Auth                     | Descrição                                                                                                                                           |
| ------ | --------------------------------------------------------------------- | ------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| `POST` | `/wallets`                                                            | Guard (no-op por padrão) | Abre wallet e, se `initialBalance > 0`, cria transação `OPENING` + lançamento `CREDIT` + eventos outbox na mesma tx SQL (`201`, `409` se duplicada) |
| `GET`  | `/wallets/:walletId`                                                  | Guard                    | Consulta estado atual da wallet (`200`, `404`)                                                                                                      |
| `GET`  | `/wallets/:walletId/ledger?cursor=...&limit=50`                       | Guard                    | Histórico paginado por cursor opaco base64url estável `(createdAt, id)` (`200`, `400` se cursor inválido)                                           |
| `POST` | `/wallets/:walletId/reconciliation`                                   | Guard                    | Compara saldo materializado com soma reconstruída do ledger sob lock; **não** corrige divergências silenciosamente                                  |
| `POST` | `/wagering/transactions`                                              | Guard                    | Processa `BET`, `WIN`, `LOSS`, `REFUND`, `ROLLBACK` com header obrigatório `Idempotency-Key` (`OPENING` é rejeitado com `400`)                      |
| `GET`  | `/wagering/transactions/:transactionId`                               | Guard                    | Consulta transação por UUID interno                                                                                                                 |
| `GET`  | `/providers/:providerId/wagering/transactions/:externalTransactionId` | Guard                    | Consulta transação por chave externa do provedor                                                                                                    |
| `GET`  | `/health/live`                                                        | Aberto (`@Public()`)     | Liveness do processo (`200`)                                                                                                                        |
| `GET`  | `/health/ready`                                                       | Aberto (`@Public()`)     | Readiness de PostgreSQL e SQS (`200` ou `503`)                                                                                                      |
| `GET`  | `/metrics`                                                            | Aberto (`@Public()`)     | Exposição Prometheus (`text/plain; version=0.0.4`)                                                                                                  |

Mapeamento HTTP em `POST /wagering/transactions`:

- `200 OK`: `PROCESSED` (inclui `LOSS` sem efeito no saldo e replays idempotentes de transações já `PROCESSED`)
- `202 Accepted`: `PENDING_REFERENCE` (transação persistida para reprocessamento assíncrono quando referência ainda não existe)
- `400 Bad Request`: payload inválido, `Idempotency-Key` ausente, `Money` inválido (ex.: `number`, notação científica, >2 casas), `kind=OPENING`
- `409 Conflict`: mesma `Idempotency-Key` (ou par `(providerId, externalTransactionId)`) com `payloadHash` divergente
- `422 Unprocessable Entity`: rejeição de regra de negócio (`INSUFFICIENT_FUNDS`, `REVERSAL_WOULD_OVERDRAW`, `ALREADY_REVERSED`, `CURRENCY_MISMATCH`, `PLAYER_MISMATCH`, `WALLET_NOT_FOUND`, `REFERENCE_MISMATCH`, `REFERENCE_KIND_INVALID`, `AMOUNT_MISMATCH`)
- `503 Service Unavailable`: erro transitório de infraestrutura (`55P03` lock timeout, `40P01` deadlock, queda temporária de conexão) — seguro para retry pelo provedor

---

## Mensageria SQS & Filas

Provisionadas automaticamente em `localstack/init-sqs.sh`:

- `wager-transactions.fifo`: fila de entrada (`ContentBasedDeduplication=false`, `VisibilityTimeout=30`, `ReceiveMessageWaitTimeSeconds=20`, redrive `maxReceiveCount=5`)
- `wager-transactions-dlq.fifo`: Dead Letter Queue para mensagens malformadas, conflitos de idempotência ou falhas transitórias após `maxReceiveCount`
- `wager-events.fifo`: fila de saída dos eventos de integração publicados pelo `OutboxPublisherWorker` (`WagerTransactionProcessed`, `WagerTransactionRejected`, `WalletBalanceChanged`, `WagerTransactionPendingReference`)

---

## Observabilidade (`/metrics`, `/health/*` e Logs JSON)

- **Logs Estruturados JSON (`src/infrastructure/observability/`):** `StructuredLoggerService` lê o contexto propagado por `AsyncLocalStorage` (`correlationId`, `messageId`, `transactionId`, `walletId`, `providerId`, `instanceId`, `component`) e redige automaticamente chaves financeiras ou sensíveis (`amount`, `balance`, `storedBalance`, `calculatedBalance`, `difference`, `money`, `payload`, `rawBody`, `authorization`, `secret`, `token`, etc.).
- **Métricas Prometheus (`GET /metrics`):**
  - `wagering_transactions_total{source,kind,status}`
  - `wagering_transactions_rejected_total{source,failure_code}`
  - `wagering_duplicates_detected_total{source,layer}`
  - `wagering_retries_total{component}`
  - `wagering_dlq_messages_total{reason_code}`
  - `wagering_lock_conflicts_total{sql_state}`
  - `wagering_reconciliation_runs_total{consistent}` / `wagering_reconciliation_divergences_total`
  - `wagering_transaction_processing_duration_seconds{source,outcome}`
  - `wagering_outbox_pending_messages` / `wagering_outbox_lag_seconds`
  - `wagering_sqs_consumer_in_flight`
  - `wagering_http_requests_total` / `wagering_http_request_duration_seconds`

---

## Testes (Unidade, Integração, E2E, Concorrência e Carga)

```bash
# Typecheck estrito (build & lint)
bun run build
bun run lint

# Todos os testes unitários + arquitetura + /metrics (sem Docker)
bun test test/unit

# Testes contra PostgreSQL e LocalStack reais (suba `docker compose up -d postgres localstack migrator` antes)
bun test test/integration/persistence-mapping.spec.ts
bun test test/integration/process-wager-transaction.spec.ts
bun test test/integration/messaging-workers.spec.ts
bun test test/e2e/wagering-api.e2e.spec.ts

# 8 cenários obrigatórios de concorrência, crash, outbox paralelo e restart (3 processos reais)
bun run test:concurrency

# Teste de carga e contenção contra 1 instância local ou 3 réplicas do Compose
LOAD_TARGET_URLS="http://localhost:3001,http://localhost:3002,http://localhost:3003" bun run test:load
```

Parâmetros suportados por `bun run test:load` (`scripts/load-test.ts`):

- `LOAD_TARGET_URL` (default `http://127.0.0.1:3000`) ou `LOAD_TARGET_URLS` (lista separada por vírgula para round-robin entre `app1..app3`)
- `LOAD_WALLETS` (default `20`), `LOAD_CONCURRENCY` (default `24`), `LOAD_DURATION_SECONDS` (default `10`)
- `LOAD_HOT_CONCURRENCY` (default `16`), `LOAD_HOT_DURATION_SECONDS` (default `5`), `LOAD_DUPLICATE_RATE` (default `0.15`)

---

## Variáveis de Ambiente

Consulte `.env.example` para a lista completa de variáveis de banco (`DATABASE_URL`, `DB_POOL_MIN/MAX`, `DB_LOCK_TIMEOUT_MS`, `DB_STATEMENT_TIMEOUT_MS`), SQS (`AWS_ENDPOINT_URL`, `SQS_*`), workers (`HTTP_SERVER_ENABLED`, `SQS_CONSUMER_ENABLED`, `OUTBOX_PUBLISHER_ENABLED`, `PENDING_REF_WORKER_ENABLED`, `OUTBOX_*`, `PENDING_REF_*`) e logs (`LOG_LEVEL`, `INSTANCE_ID`).

---

## Documentação Complementar

- [`ARCHITECTURE.md`](./doc/ARCHITECTURE.md): documentação arquitetural completa no template **arc42** (objetivos, restrições, contexto, blocos, fluxos em execução, decisões/ADRs, qualidade, riscos e metodologia de benchmark).
- [`doc/INFRASTRUCTURE.md`](./doc/INFRASTRUCTURE.md): topologia Docker Compose (`app1..app3`), imagem Bun, configuração PostgreSQL/migrations/constraints, filas SQS FIFO (LocalStack), variáveis de ambiente e runbooks operacionais.
