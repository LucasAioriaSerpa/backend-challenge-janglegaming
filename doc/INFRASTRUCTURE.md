# INFRASTRUCTURE.md — Infraestrutura, Topologia e Operação

Este documento descreve a topologia de infraestrutura local e distribuída, imagem de container, provisionamento de banco de dados (PostgreSQL 16 + MikroORM v7), mensageria (LocalStack / AWS SQS FIFO), flags de execução dos workers, probes de saúde, variáveis de ambiente e runbooks operacionais do **Distributed Wagering Processor**.

---

## Sumário

1. [Topologia de Containers (`docker-compose.yml`)](#1-topologia-de-containers-docker-composeyml)
2. [Imagem Docker Multi-Stage (`Dockerfile`)](#2-imagem-docker-multi-stage-dockerfile)
3. [Banco de Dados PostgreSQL 16 & Migrations](#3-banco-de-dados-postgresql-16--migrations)
4. [Mensageria AWS SQS FIFO & LocalStack (`localstack/init-sqs.sh`)](#4-mensageria-aws-sqs-fifo--localstack-localstackinit-sqssh)
5. [Modos de Bootstrap, Workers e Shutdown Gracioso](#5-modos-de-bootstrap-workers-e-shutdown-gracioso)
6. [Health Checks e Endpoints Operacionais](#6-health-checks-e-endpoints-operacionais)
7. [Catálogo Completo de Variáveis de Ambiente](#7-catálogo-completo-de-variáveis-de-ambiente)
8. [Runbooks Operacionais e Comandos de Verificação](#8-runbooks-operacionais-e-comandos-de-verificação)

---

## 1. Topologia de Containers (`docker-compose.yml`)

O `docker-compose.yml` orquestra um cluster completo composto por **infraestrutura compartilhada**, um **container one-shot de migrations** e **3 réplicas simultâneas da aplicação** (`app1..app3`) para validar concorrência distribuída real:

```text
+-----------------------------------------------------------------------------+
|                        Docker Compose (Rede Bridge)                         |
|                                                                             |
|  app1 (:3001 -> :3000)   app2 (:3002 -> :3000)   app3 (:3003 -> :3000)      |
|  INSTANCE_ID=app1        INSTANCE_ID=app2        INSTANCE_ID=app3           |
|           |                       |                       |                 |
|           +-----------------------+-----------------------+                 |
|                                   |                                         |
|                 +-----------------+-----------------+                       |
|                 |                                   |                       |
|                 v                                   v                       |
|    postgres:16-alpine                  localstack/localstack:3.8            |
|    container: wagering-postgres        container: wagering-localstack       |
|    port: 5432:5432                     port: 4566:4566                      |
|    volume: pgdata                      init: ./localstack/init-sqs.sh       |
|                 ^                                                           |
|                 | (depends_on: postgres service_healthy)                    |
|    migrator (one-shot, restart: "no")                                       |
|    container: wagering-migrator                                             |
|    cmd: bun run migration:up                                                |
+-----------------------------------------------------------------------------+
```

### Ordem de Subida e Dependências (`depends_on`)

| Serviço                | Imagem / Build                        | Porta Host             | Healthcheck / Condição de Saída                                                                           | Papel                                                                 |
| ---------------------- | ------------------------------------- | ---------------------- | --------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| `postgres`             | `postgres:16-alpine`                  | `5432`                 | `pg_isready -U ${DB_USER} -d ${DB_NAME}` (`5s` interval, `10` retries)                                    | Banco transacional, ledger, inbox e outbox                            |
| `localstack`           | `localstack/localstack:3.8`           | `4566`                 | Verifica existência das 3 filas FIFO via `awslocal sqs get-queue-url` (`15` retries, `start_period: 10s`) | Emulador AWS SQS FIFO                                                 |
| `migrator`             | `Dockerfile` (`bun run migration:up`) | —                      | `restart: "no"`, depende de `postgres: service_healthy`                                                   | Aplica `Migration20261128000001..000004` antes do boot das instâncias |
| `app1`, `app2`, `app3` | `Dockerfile` (`bun run src/main.ts`)  | `3001`, `3002`, `3003` | Sobem apenas após `postgres` healthy, `localstack` healthy e `migrator` `service_completed_successfully`  | Cluster de 3 instâncias simultâneas (HTTP + Workers)                  |

### Volumes Persistentes

- `pgdata` (`/var/lib/postgresql/data`): preserva tabelas, ledger e histórico de migrations entre `docker compose down` e `up`. Use `docker compose down -v` para limpar completamente o estado local.

---

## 2. Imagem Docker Multi-Stage (`Dockerfile`)

A imagem é baseada em **`oven/bun:1.2-alpine`** e organizada em quatro estágios para cache eficiente de dependências, validação em build-time e execução sem privilégios de `root`:

| Estágio   | Propósito             | Detalhes Principais                                                                                                                        |
| --------- | --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `base`    | Base compartilhada    | `FROM oven/bun:1.2-alpine`, `WORKDIR /app`.                                                                                                |
| `deps`    | Instalação de pacotes | Copia `package.json` e `bun.lock*`; executa `bun install --frozen-lockfile \|\| bun install`.                                              |
| `builder` | Validação de build    | Copia `node_modules`, `tsconfig.json`, `mikro-orm.config.ts`, `src/`; roda `bun run build` (`tsc --noEmit`).                               |
| `runner`  | Runtime final         | Define `NODE_ENV=production` e `PORT=3000`; cria usuário não-root (`appgroup`/`appuser`); copia dependências e código; expõe porta `3000`. |

Healthcheck interno do container (`Dockerfile`):

- Executa a cada `10s` (`--timeout=3s --start-period=15s --retries=3`):
  `bun -e "fetch('http://127.0.0.1:3000/health/live').then(r => process.exit(r.ok ? 0 : 1)).catch(() => process.exit(1))"`

---

## 3. Banco de Dados PostgreSQL 16 & Migrations

### 3.1 Configuração de Pool e Timeouts (`mikro-orm.config.ts`)

| Parâmetro                                   | Default         | Origem Env                | Finalidade                                                                                                                      |
| ------------------------------------------- | --------------- | ------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `pool.min`                                  | `2`             | `DB_POOL_MIN`             | Conexões mínimas aquecidas por instância (`3` instâncias = `6` mín.).                                                           |
| `pool.max`                                  | `20`            | `DB_POOL_MAX`             | Máximo de conexões por instância (`3` instâncias = até `60` conexões; abaixo do `max_connections=100` padrão do PostgreSQL 16). |
| `driverOptions.lock_timeout`                | `3000` ms       | `DB_LOCK_TIMEOUT_MS`      | Impede espera indefinida em `SELECT ... FOR UPDATE` sob contenção de hot wallet; dispara SQLSTATE `55P03`.                      |
| `driverOptions.statement_timeout`           | `10000` ms      | `DB_STATEMENT_TIMEOUT_MS` | Protege contra queries travadas ou transações lentas; dispara SQLSTATE `57014`.                                                 |
| `migrations.transactional` / `allOrNothing` | `true` / `true` | —                         | Garante atomicidade na aplicação/reversão de cada migration.                                                                    |

> **Observação de dimensionamento:** ao escalar horizontalmente além de 4 réplicas (`N × DB_POOL_MAX`), ajuste `max_connections` do PostgreSQL, reduza `DB_POOL_MAX` por réplica ou introduza **PgBouncer em transaction pooling** apenas para leituras/queries compatíveis (observando que `SELECT ... FOR UPDATE` requer manter a sessão durante toda a transação SQL).

### 3.2 Migrations Versionadas e Constraints Aplicadas

Localização: `src/infrastructure/persistence/mikroorm/migrations/` (registradas em `mikro-orm.config.ts`).

| Migration                                           | Tabelas / Objetos Criados                                                                                         | Constraints, Índices Parciais e Triggers                                                                                                                                                                                                                                                                                                                                                                                                                  |
| --------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Migration20261128000001_CreateWallets`             | `wallets`                                                                                                         | `uq_wallets_player_currency UNIQUE (player_id, currency)`, `CHECK (currency ~ '^[A-Z]{3}$')`, `CHECK (balance >= 0)`, `CHECK (version >= 1)`, `numeric(19,2)`.                                                                                                                                                                                                                                                                                            |
| `Migration20261128000002_CreateWagerTransactions`   | `wager_transactions`                                                                                              | `uq_wager_tx_idempotency_key`, `uq_wager_tx_provider_external_id`, `CHECK`s de `payload_hash`, `kind`, `status`, `failure_code`, `processed_at` vs terminalidade, obrigatoriedade de `reference_external_transaction_id` em reversões, proibição de auto-referência; índice parcial único `uq_wager_tx_single_reversal_per_kind`; índice parcial `idx_wager_tx_pending_reference`; índices `idx_wager_tx_wallet_created` e `idx_wager_tx_provider_round`. |
| `Migration20261128000003_CreateWalletLedgerEntries` | `wallet_ledger_entries`, função `prevent_wallet_ledger_mutation()`, trigger `trg_wallet_ledger_entries_immutable` | `uq_wallet_ledger_wallet_tx UNIQUE (wallet_id, transaction_id)`, `CHECK (amount > 0)`, `CHECK (balance_before >= 0 AND balance_after >= 0)`, `CHECK` aritmético (`balance_after = balance_before ± amount`), índice `idx_wallet_ledger_cursor (wallet_id, created_at, id)` para cursor opaco e trigger `BEFORE UPDATE OR DELETE` lançando SQLSTATE `23514`.                                                                                               |
| `Migration20261128000004_CreateInboxAndOutbox`      | `inbox_messages`, `outbox_messages`                                                                               | `uq_inbox_consumer_message UNIQUE (consumer_name, message_id)`, `CHECK (payload_hash ~ '^[0-9a-f]{64}$')`, `CHECK (attempts >= 0)` e índice parcial `idx_outbox_pending_due (next_attempt_at, occurred_at, id) WHERE published_at IS NULL`.                                                                                                                                                                                                               |

### 3.3 Verificação Automática de Constraints (`scripts/verify-constraints.sql`)

O script `scripts/verify-constraints.sql` executa dentro de um bloco `BEGIN ... DO $$ ... $$ ... ROLLBACK` sem sujar o banco e aborta caso qualquer uma das **17 violações intencionais** seja aceita:

1. Wallet duplicada `(player_id, currency)`
2. Saldo negativo em `wallets`
3. `version < 1` em `wallets`
4. `currency` fora do padrão ISO-4217 em `wallets`
5. `idempotency_key` duplicada em `wager_transactions`
6. Par `(provider_id, external_transaction_id)` duplicado
7. `kind` inválido
8. `status` inválido
9. `REFUND`/`ROLLBACK` sem `reference_external_transaction_id`
10. Status `REJECTED` sem `failure_code`
11. Segunda reversão `PROCESSED` de mesmo `kind` para mesma referência (`uq_wager_tx_single_reversal_per_kind`)
12. Segundo lançamento de ledger para mesma transação e wallet
13. Violação aritmética no ledger (`balance_after != balance_before ± amount`)
14. Valor `<= 0` no ledger
15. `UPDATE` em `wallet_ledger_entries` (bloqueado pelo trigger)
16. `DELETE` em `wallet_ledger_entries` (bloqueado pelo trigger)
17. Mensagem duplicada em `inbox_messages` e `attempts < 0` em `outbox_messages`

---

## 4. Mensageria AWS SQS FIFO & LocalStack (`localstack/init-sqs.sh`)

O script `localstack/init-sqs.sh` é montado em `/etc/localstack/init/ready.d/init-sqs.sh` e provisiona automaticamente as 3 filas FIFO no startup do LocalStack:

| Fila                          | Papel                                                                           | Atributos Configurados                                                                                                                                                                                |
| ----------------------------- | ------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `wager-transactions-dlq.fifo` | Dead Letter Queue das operações de aposta                                       | `FifoQueue=true`, `ContentBasedDeduplication=false`                                                                                                                                                   |
| `wager-transactions.fifo`     | Fila principal consumida pelo `SqsWagerConsumerWorker`                          | `FifoQueue=true`, `ContentBasedDeduplication=false`, `VisibilityTimeout=30`, `ReceiveMessageWaitTimeSeconds=20`, `RedrivePolicy` apontando para `wager-transactions-dlq.fifo` com `maxReceiveCount=5` |
| `wager-events.fifo`           | Fila de saída dos eventos de integração publicados pelo `OutboxPublisherWorker` | `FifoQueue=true`, `ContentBasedDeduplication=false`                                                                                                                                                   |

### Convenções de Mensagem e Roteamento FIFO

- **Entrada (`SqsWagerConsumerWorker`):**
  - Long polling com `WaitTimeSeconds=20`, `MaxNumberOfMessages=10`, concorrência configurável via `SQS_CONSUMER_CONCURRENCY=10`, rastreando `ApproximateReceiveCount`.
  - Deduplicação no PostgreSQL via `inbox_messages` usando `(SQS_CONSUMER_NAME, messageId)`.
  - Falhas transitórias reagendam visibilidade via `ChangeMessageVisibility` usando backoff exponencial com jitter; ao atingir `SQS_MAX_RECEIVE_COUNT=5`, a mensagem é encaminhada à DLQ com envelope diagnóstico e removida da fila principal.
  - Falhas permanentes (JSON malformado, `kind=OPENING`, `IDEMPOTENCY_CONFLICT`) vão diretamente para a DLQ e recebem `DeleteMessage` na fila principal.
- **Saída (`SqsOutboxPublisherAdapter`):**
  - `MessageGroupId = message.aggregateId` (preserva ordenação FIFO por agregado/wallet sem serializar agregados distintos).
  - `MessageDeduplicationId = message.id` (UUID do evento na outbox, evitando duplicação pelo broker em retries curtos dentro da janela de 5 min do SQS FIFO).
  - `MessageAttributes`: `eventType`, `eventVersion`, `correlationId`.

---

## 5. Modos de Bootstrap, Workers e Shutdown Gracioso

### 5.1 Controle Modular via Variáveis de Ambiente (`src/main.ts` e `src/app.module.ts`)

Cada subsistema pode ser ativado ou isolado por processo sem alterar código:

| Flag                         | Default | Efeito quando `false`                                                                     |
| ---------------------------- | ------- | ----------------------------------------------------------------------------------------- |
| `HTTP_SERVER_ENABLED`        | `true`  | Usa `NestFactory.createApplicationContext` em vez de abrir servidor HTTP na porta `3000`. |
| `SQS_CONSUMER_ENABLED`       | `true`  | `SqsWagerConsumerWorker` não inicia o loop de polling SQS.                                |
| `OUTBOX_PUBLISHER_ENABLED`   | `true`  | `OutboxPublisherWorker` não executa `PublishOutboxBatchUseCase`.                          |
| `PENDING_REF_WORKER_ENABLED` | `true`  | `PendingReferenceWorker` não varre transações `PENDING_REFERENCE`.                        |

**Exemplo de topologia segregada em produção:**

- **Pool HTTP (API):** `HTTP_SERVER_ENABLED=true`, workers `false` (autoescala por RPS/CPU).
- **Pool Workers:** `HTTP_SERVER_ENABLED=false`, `SQS_CONSUMER_ENABLED=true`, `OUTBOX_PUBLISHER_ENABLED=true`, `PENDING_REF_WORKER_ENABLED=true`.
  _(Nota: se `HTTP_SERVER_ENABLED=false` e todos os workers estiverem `false`, `src/main.ts` registra `app.bootstrap.no_active_subsystems` e encerra o contexto.)_

### 5.2 Sequência de Shutdown Gracioso (`SIGTERM` / `SIGINT`)

Configurado via `app.enableShutdownHooks()` e `AppModule.onApplicationShutdown()`:

1. Todos os workers interrompem novos ciclos/long-polling via `AbortController` (`stop()`).
2. `SqsWagerConsumerWorker` aguarda tarefas em voo até o limite `SHUTDOWN_GRACE_PERIOD_MS` (`15000ms`). Se o prazo expirar, tenta devolver as mensagens pendentes à fila com `VisibilityTimeout = 0` para reentrega imediata em outra réplica.
3. Somente após drenar os workers, `AppModule` destrói `ReadinessProbeService`, fecha `SQSClient` e encerra o pool do `MikroORM` (`orm.close(true)`).

---

## 6. Health Checks e Endpoints Operacionais

Todas as rotas operacionais possuem `@Public()`, contornando o `ProviderAuthGuard`.

| Endpoint            | Implementação                                        | Resposta e Status                                                                                                                                                                                                         | Uso Recomendado                                                                                                         |
| ------------------- | ---------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| `GET /health/live`  | `HealthController.live()`                            | `200 OK` com `{ status: 'ok', service, instanceId, timestamp }`                                                                                                                                                           | Docker `HEALTHCHECK` e Kubernetes `livenessProbe` (não consulta dependências externas para evitar cascatas de restart). |
| `GET /health/ready` | `HealthController.ready()` + `ReadinessProbeService` | Executa `SELECT 1` no PostgreSQL e `GetQueueAttributes` (`wager-transactions.fifo`) no SQS em paralelo com timeout de `2500ms`. Retorna `200 OK` (`status: 'ready'`) ou `503 Service Unavailable` (`status: 'degraded'`). | Load Balancer target group e Kubernetes `readinessProbe`.                                                               |
| `GET /metrics`      | `MetricsController` + `MetricsService`               | `text/plain; version=0.0.4` com métricas Prometheus de negócio, HTTP, locks, DLQ, runtime e outbox lag calculado no scrape (timeout `1000ms`).                                                                            | Scrape do Prometheus / Grafana Alloy / VictoriaMetrics.                                                                 |

---

## 7. Catálogo Completo de Variáveis de Ambiente

Referência consolidada de `.env.example`, `mikro-orm.config.ts` e `src/infrastructure/config/messaging.config.ts`:

### 7.1 Processo e Observabilidade

| Variável                     | Default       | Faixa / Valores                            | Descrição                                                                                      |
| ---------------------------- | ------------- | ------------------------------------------ | ---------------------------------------------------------------------------------------------- |
| `PORT`                       | `3000`        | Porta TCP                                  | Porta HTTP interna do servidor NestJS.                                                         |
| `NODE_ENV`                   | `development` | `development \| production \| test`        | Controla debug SQL do MikroORM (`development`).                                                |
| `INSTANCE_ID`                | `local-1`     | string                                     | Identificador da réplica anexado aos logs e health checks (`app1`, `app2`, `app3` no Compose). |
| `LOG_LEVEL`                  | `info`        | `debug \| info \| warn \| error \| silent` | Nível mínimo emitido pelo `StructuredLoggerService`.                                           |
| `HTTP_SERVER_ENABLED`        | `true`        | boolean                                    | Habilita listener HTTP Express/NestJS.                                                         |
| `SQS_CONSUMER_ENABLED`       | `true`        | boolean                                    | Habilita `SqsWagerConsumerWorker`.                                                             |
| `OUTBOX_PUBLISHER_ENABLED`   | `true`        | boolean                                    | Habilita `OutboxPublisherWorker`.                                                              |
| `PENDING_REF_WORKER_ENABLED` | `true`        | boolean                                    | Habilita `PendingReferenceWorker`.                                                             |
| `SHUTDOWN_GRACE_PERIOD_MS`   | `15000`       | `100..120000`                              | Tempo máximo aguardando tarefas em voo antes de forçar encerramento.                           |

### 7.2 PostgreSQL

| Variável                  | Default                                                         | Faixa / Valores | Descrição                                                        |
| ------------------------- | --------------------------------------------------------------- | --------------- | ---------------------------------------------------------------- |
| `DB_HOST`                 | `localhost`                                                     | hostname        | Host PostgreSQL (`postgres` no Docker Compose).                  |
| `DB_PORT`                 | `5432`                                                          | porta TCP       | Porta PostgreSQL.                                                |
| `DB_NAME`                 | `wagering`                                                      | string          | Nome do database.                                                |
| `DB_USER`                 | `wagering`                                                      | string          | Usuário do database.                                             |
| `DB_PASSWORD`             | `wagering_secret`                                               | string          | Senha do database.                                               |
| `DATABASE_URL`            | `postgresql://wagering:wagering_secret@localhost:5432/wagering` | URI             | Connection string priorizada por `mikro-orm.config.ts` e `psql`. |
| `DB_POOL_MIN`             | `2`                                                             | inteiro         | Mínimo de conexões por instância.                                |
| `DB_POOL_MAX`             | `20`                                                            | inteiro         | Máximo de conexões por instância.                                |
| `DB_LOCK_TIMEOUT_MS`      | `3000`                                                          | ms              | Tempo máximo esperando `FOR UPDATE` (`55P03`).                   |
| `DB_STATEMENT_TIMEOUT_MS` | `10000`                                                         | ms              | Tempo máximo por instrução SQL (`57014`).                        |

### 7.3 AWS SQS / LocalStack e Workers

| Variável                         | Default                                                          | Faixa / Valores | Descrição                                                                |
| -------------------------------- | ---------------------------------------------------------------- | --------------- | ------------------------------------------------------------------------ |
| `AWS_REGION`                     | `us-east-1`                                                      | string          | Região AWS do `SQSClient`.                                               |
| `AWS_ENDPOINT_URL`               | `http://localhost:4566`                                          | URL             | Endpoint SQS (`http://localstack:4566` nos containers).                  |
| `AWS_ACCESS_KEY_ID`              | `test`                                                           | string          | Credencial de acesso SQS.                                                |
| `AWS_SECRET_ACCESS_KEY`          | `test`                                                           | string          | Chave secreta SQS.                                                       |
| `SQS_WAGER_QUEUE_URL`            | `http://localhost:4566/000000000000/wager-transactions.fifo`     | URL             | Fila de entrada de apostas.                                              |
| `SQS_WAGER_DLQ_URL`              | `http://localhost:4566/000000000000/wager-transactions-dlq.fifo` | URL             | DLQ explícita para falhas permanentes / limite de retries.               |
| `SQS_EVENTS_QUEUE_URL`           | `http://localhost:4566/000000000000/wager-events.fifo`           | URL             | Fila de publicação da outbox.                                            |
| `SQS_WAIT_TIME_SECONDS`          | `20`                                                             | `0..20`         | Long polling SQS.                                                        |
| `SQS_VISIBILITY_TIMEOUT_SECONDS` | `30`                                                             | `1..43200`      | Janela de invisibilidade inicial da mensagem recebida.                   |
| `SQS_MAX_MESSAGES`               | `10`                                                             | `1..10`         | Tamanho máximo do lote por `ReceiveMessage`.                             |
| `SQS_CONSUMER_CONCURRENCY`       | `10`                                                             | `1..100`        | Máximo de mensagens processadas em paralelo por instância do consumidor. |
| `SQS_MAX_RECEIVE_COUNT`          | `5`                                                              | `1..100`        | Máximo de entregas antes de envio explícito à DLQ.                       |
| `SQS_CONSUMER_NAME`              | `wager-transactions-worker`                                      | string          | Chave `consumer_name` usada na deduplicação em `inbox_messages`.         |
| `OUTBOX_BATCH_SIZE`              | `50`                                                             | `1..500`        | Quantidade máxima de eventos reivindicados por ciclo com `SKIP LOCKED`.  |
| `OUTBOX_POLL_INTERVAL_MS`        | `500`                                                            | `20..60000`     | Intervalo de polling da outbox quando ociosa.                            |
| `OUTBOX_MAX_ATTEMPTS`            | `10`                                                             | `1..100`        | Máximo de tentativas registradas pelo domínio na `OutboxMessage`.        |
| `OUTBOX_PUBLISH_TIMEOUT_MS`      | `3000`                                                           | `100..30000`    | Timeout por chamada `SendMessage` no SQS durante publicação de lote.     |
| `PENDING_REF_BATCH_SIZE`         | `50`                                                             | `1..500`        | Tamanho do lote consultado no índice `idx_wager_tx_pending_reference`.   |
| `PENDING_REF_POLL_INTERVAL_MS`   | `5000`                                                           | `50..300000`    | Intervalo de varredura de referências pendentes.                         |
| `PENDING_REF_MAX_ATTEMPTS`       | `8`                                                              | `1..100`        | Tentativas máximas antes de rejeitar com `REFERENCE_NOT_FOUND`.          |
| `PENDING_REF_TTL_HOURS`          | `24`                                                             | `1..720`        | Janela máxima de vida de uma transação em `PENDING_REFERENCE`.           |
| `PENDING_REF_BASE_DELAY_MS`      | `5000`                                                           | `10..60000`     | Base do backoff exponencial `min(3600s, base * 2^attempt)`.              |

---

## 8. Runbooks Operacionais e Comandos de Verificação

### 8.1 Subir e Validar o Cluster Completo

```bash
docker compose up -d --build
docker compose ps

# Confirmar readiness nas 3 réplicas
for port in 3001 3002 3003; do
  echo "=== app @ :$port ==="
  curl -sf "http://localhost:${port}/health/ready" | jq .
done
```

### 8.2 Migrations e Verificação de Constraints no Banco

```bash
# Status e execução manual de migrations (quando rodando PostgreSQL local)
bun run migration:list
bun run migration:pending
bun run migration:up
bun run migration:down

# Verificação destrutiva revertida por ROLLBACK das 17 regras SQL
DATABASE_URL="postgresql://wagering:wagering_secret@localhost:5432/wagering" \
  bun run db:verify-constraints
```

### 8.3 Inspecionar Filas SQS e DLQ no LocalStack

```bash
# Listar URLs das filas
docker exec wagering-localstack awslocal sqs list-queues

# Checar profundidade da fila principal, eventos e DLQ
for q in wager-transactions.fifo wager-events.fifo wager-transactions-dlq.fifo; do
  echo "--- $q ---"
  url=$(docker exec wagering-localstack awslocal sqs get-queue-url --queue-name "$q" --query QueueUrl --output text)
  docker exec wagering-localstack awslocal sqs get-queue-attributes \
    --queue-url "$url" \
    --attribute-names ApproximateNumberOfMessages ApproximateNumberOfMessagesNotVisible
done
```

### 8.4 Diagnóstico Rápido de Incidentes

- **Aumento de `wagering_lock_conflicts_total{sql_state="55P03"}`:** indica contenção elevada em uma mesma `walletId` acima de `3000ms`. Verificar `walletId` nos logs estruturados (`db.lock_conflict`), taxa de concorrência do provedor e latência de disco do PostgreSQL.
- **Aumento de `wagering_outbox_lag_seconds` / `wagering_outbox_pending_messages`:** checar saúde do LocalStack/SQS via `/health/ready`, logs de `outbox.publish_error` e saturação de `OUTBOX_BATCH_SIZE` / `OUTBOX_POLL_INTERVAL_MS`.
- **Mensagens acumulando em `wager-transactions-dlq.fifo`:** inspecionar `wagering_dlq_messages_total{reason_code}` e ler os atributos diagnósticos do envelope na DLQ para distinguir payload malformado (`PERMANENT_ERROR` / `IDEMPOTENCY_CONFLICT`) de indisponibilidade prolongada (`MAX_RECEIVE_COUNT_EXCEEDED`).
- **`wagering_reconciliation_divergences_total > 0`:** executar `POST /wallets/:walletId/reconciliation` e auditar a sequência completa de `wallet_ledger_entries` e `wager_transactions` para a wallet afetada antes de qualquer ajuste manual (o sistema nunca altera o ledger nem corrige divergências silenciosamente).

### 8.5 Execução da Suíte Completa de Testes e Carga

```bash
# 1) Build, lint e testes unitários + arquitetura (sem dependências externas)
bun run build
bun run lint
bun test test/unit

# 2) Subir apenas infraestrutura para suítes de integração/E2E/concorrência
docker compose up -d postgres localstack migrator
bun test test/integration/persistence-mapping.spec.ts
bun test test/integration/process-wager-transaction.spec.ts
bun test test/integration/messaging-workers.spec.ts
bun test test/e2e/wagering-api.e2e.spec.ts
bun run test:concurrency

# 3) Teste de carga distribuído contra as 3 réplicas do Compose
LOAD_TARGET_URLS="http://localhost:3001,http://localhost:3002,http://localhost:3003" \
  bun run test:load
```
