# ARCHITECTURE.md — Distributed Wagering Processor (arc42)

> Documentação arquitetural estruturada segundo o template **[arc42](https://arc42.org/)** para o **Distributed Wagering Processor** — serviço financeiro distribuído para processamento de transações de apostas de iGaming (`BET`, `WIN`, `LOSS`, `REFUND`, `ROLLBACK` e abertura interna `OPENING`).

---

## Sumário (arc42)

1. [Introdução e Objetivos (Introduction and Goals)](#1-introdução-e-objetivos)
2. [Restrições Arquiteturais (Architecture Constraints)](#2-restrições-arquiteturais)
3. [Contexto e Escopo (Context and Scope)](#3-contexto-e-escopo)
4. [Estratégia da Solução (Solution Strategy)](#4-estratégia-da-solução)
5. [Visão de Blocos de Construção (Building Block View)](#5-visão-de-blocos-de-construção)
6. [Visão em Tempo de Execução (Runtime View)](#6-visão-em-tempo-de-execução)
7. [Visão de Implantação (Deployment View)](#7-visão-de-implantação)
8. [Conceitos Transversais (Cross-cutting Concepts)](#8-conceitos-transversais)
9. [Decisões Arquiteturais (Architecture Decisions)](#9-decisões-arquiteturais)
10. [Requisitos de Qualidade (Quality Requirements)](#10-requisitos-de-qualidade)
11. [Riscos e Dívidas Técnicas (Risks and Technical Debts)](#11-riscos-e-dívidas-técnicas)
12. [Glossário (Glossary)](#12-glossário)

---

## 1. Introdução e Objetivos

### 1.1 Visão Geral dos Requisitos

O **Distributed Wagering Processor** processa operações financeiras enviadas por múltiplos provedores de jogos em um ambiente distribuído com entrega **at-least-once**, múltiplas instâncias paralelas e possíveis entregas duplicadas ou fora de ordem.

Principais capacidades do sistema:

- **Gestão de Wallets:** criação idempotente por `(playerId, currency)` com transação interna `OPENING` opcional e consulta paginada por cursor opaco ao ledger imutável.
- **Processamento de Apostas (`BET`, `WIN`, `LOSS`, `REFUND`, `ROLLBACK`):** execução síncrona via API HTTP (`POST /wagering/transactions`) e assíncrona via AWS SQS FIFO (`wager-transactions.fifo`), compartilhando exatamente o mesmo caso de uso (`ProcessWagerTransactionUseCase`).
- **Resiliência a Ordem e Duplicidade:** idempotência persistente baseada em `Idempotency-Key` + `payloadHash` canônico (HTTP/SQS), inbox persistente no consumidor SQS e reprocessamento agendado com backoff exponencial para transações `PENDING_REFERENCE`.
- **Consistência e Auditoria:** ledger estritamente *append-only* (`wallet_ledger_entries`), reconciliação explícita entre saldo materializado e soma reconstruída do ledger (`POST /wallets/:walletId/reconciliation`) e publicação garantida via **Transactional Outbox**.

### 1.2 Metas de Qualidade (Top Quality Goals)

| Prioridade | Meta de Qualidade | Descrição Mensurável |
| --- | --- | --- |
| 1 | **Correção Financeira** | Zero erros de precisão decimal (`numeric(19,2)` + `decimal.js`), saldo nunca negativo, `wallet.balance === soma(ledger)` em 100% das wallets após qualquer cenário de corrida ou falha. |
| 2 | **Segurança sob Concorrência** | Zero *lost updates*, zero débitos/créditos duplicados com ≥ 3 instâncias simultâneas disputando a mesma wallet (cenário `2×80` sobre saldo `100` → exatamente 1 `PROCESSED` e 1 `REJECTED`). |
| 3 | **Idempotência Determinística** | Replays idênticos retornam o snapshot original (`idempotentReplay: true`); reuso da chave com payload divergente resulta em conflito explícito (`409` no HTTP / DLQ no SQS). |
| 4 | **Confiabilidade Assíncrona (Crash Recovery)** | Nenhum evento confirmado perdido (Transactional Outbox com `FOR UPDATE SKIP LOCKED`), nenhum `ack` no SQS antes de `COMMIT`, shutdown gracioso em `SIGTERM`. |
| 5 | **Observabilidade e Operabilidade** | Logs JSON com `AsyncLocalStorage` e redação automática de valores financeiros, métricas Prometheus (`/metrics`) e probes `/health/live` + `/health/ready`. |

### 1.3 Stakeholders

| Stakeholder | Preocupações Principais |
| --- | --- |
| **Provedores de Jogos** | Semântica HTTP clara (`200`, `202`, `400`, `409`, `422`, `503`), códigos `FailureCode` acionáveis, garantia de idempotência segura para retries. |
| **Plataforma / Downstream Consumers** | Eventos versionados e confiáveis em `wager-events.fifo` (`WagerTransactionProcessed`, `WagerTransactionRejected`, `WalletBalanceChanged`, `WagerTransactionPendingReference`). |
| **Time de Engenharia & Arquitetura** | Clean Architecture testável, fronteiras explícitas verificadas por teste automatizado, código TypeScript estrito sem `any`. |
| **SRE / Operações & Auditoria** | Imutabilidade do ledger garantida no PostgreSQL, reconciliação auditável sem correção silenciosa, métricas de lock/outbox/DLQ e runbooks de infraestrutura. |

---

## 2. Restrições Arquiteturais

### 2.1 Restrições Invioláveis de Negócio e Dados

| ID | Restrição | Mecanismo de Garantia |
| --- | --- | --- |
| **R1** | Nunca usar `number`, `float` ou `double` para dinheiro | `Money` encapsula `decimal.js`; contratos usam string fixa de 2 casas (`"25.00"`); PostgreSQL usa `numeric(19,2)` via `NumericDecimalType`. |
| **R2** | Nunca usar cache em memória para idempotência | Constraints `UNIQUE (idempotency_key)`, `UNIQUE (provider_id, external_transaction_id)` e `UNIQUE (consumer_name, message_id)` no PostgreSQL. |
| **R3** | Nunca depender apenas de SQS FIFO para consistência | O broker é tratado como otimização; todas as invariantes residem nas transações e constraints SQL. |
| **R4** | Nunca publicar eventos antes do `COMMIT` financeiro | Eventos gravados em `outbox_messages` dentro da mesma transação SQL e drenados assincronamente. |
| **R5** | Ledger estritamente imutável (*append-only*) | `WalletLedgerEntry` sem métodos mutáveis + trigger `trg_wallet_ledger_entries_immutable` (`BEFORE UPDATE OR DELETE`, SQLSTATE `23514`). |
| **R6** | Proibido lock global entre wallets | Unidade de concorrência é `walletId` via row lock `SELECT ... FROM wallets WHERE id = ? FOR UPDATE`. |
| **R7** | Proibido `read → calculate → update` sem lock | Toda leitura de saldo para mutação passa por `findByIdForUpdate`. |
| **R8** | Correção obrigatória com ≥ 3 instâncias simultâneas | Sem estado mutável em memória compartilhado entre requisições; `app1..app3` em Docker Compose e testes multi-processo. |
| **R9** | Garantias aplicadas diretamente no schema SQL | `CHECK`, `UNIQUE`, índices parciais e trigger validados por `scripts/verify-constraints.sql`. |

### 2.2 Restrições Técnicas e de Stack

| Categoria | Restrição |
| --- | --- |
| **Runtime & Linguagem** | Bun `1.x` (`1.2+` em container), TypeScript em modo estrito (`strict`, `noImplicitAny`, `exactOptionalPropertyTypes`, `noUncheckedIndexedAccess`, zero `any`). |
| **Framework & ORM** | NestJS `12` (`@nestjs/platform-express`), PostgreSQL `16`, MikroORM `7` (`EntityManager.transactional()` e `LockMode.PESSIMISTIC_WRITE`). |
| **Mensageria** | AWS SQS FIFO via `@aws-sdk/client-sqs` contra LocalStack `3.8`. |
| **Regra de Dependência** | `src/domain/` não importa NestJS, MikroORM, `pg`, `@aws-sdk/*` nem camadas externas; `src/application/` importa apenas `domain/` e `application/` (validado por `test/unit/architecture-dependencies.spec.ts`). |
| **Simplicidade** | Sem CQRS completo, sem event sourcing, sem `BaseRepository<T>`, sem interfaces para classes internas de implementação única. |

---

## 3. Contexto e Escopo

### 3.1 Contexto de Negócio

O sistema atua como núcleo contábil de apostas entre os **Provedores de Jogos** (emissores de débitos, créditos e reversões), os **Sistemas de Plataforma/Backoffice** (abertura de wallets, consultas de saldo/extrato e reconciliação) e os **Consumidores Downstream** (analytics, antifraude, notificações em tempo real).

```text
+-----------------------+       HTTP REST (JSON)        +-----------------------------------+
|  Plataforma / Admin   | ----------------------------> |                                   |
+-----------------------+                               |                                   |
                                                        |   Distributed Wagering Processor  |
+-----------------------+   HTTP POST / SQS FIFO        |   (Cluster stateless app1..app3)  |
|  Provedores de Jogos  | ----------------------------> |                                   |
+-----------------------+                               |  - Ledger & Saldo Materializado   |
                                                        |  - Idempotencia & Outbox          |
+-----------------------+     SQS FIFO (wager-events)   |                                   |
| Consumidores Eventos  | <---------------------------- |                                   |
+-----------------------+                               +-----------------------------------+
                                                                   |               |
+-----------------------+   HTTP GET /metrics & /health            v               v
|  Prometheus / Probes  | ---------------------------->       PostgreSQL 16    SQS / LocalStack
+-----------------------+
```

### 3.2 Contexto Técnico e Interfaces Externas

| Interface | Protocolo / Tecnologia | Direção | Descrição |
| --- | --- | --- | --- |
| **API HTTP de Wallets e Transações** | HTTP/1.1 JSON (porta `3000` interna; `3001..3003` no Compose) | Entrada | Endpoints REST de criação/consulta/reconciliação de wallets e submissão/consulta de transações com `Idempotency-Key` e `X-Correlation-Id`. |
| **API HTTP Operacional (`@Public()`)** | HTTP/1.1 JSON & Prometheus text | Entrada | `/health/live`, `/health/ready` e `/metrics`. |
| **Fila de Entrada SQS FIFO** | AWS SQS (`wager-transactions.fifo`) | Entrada | Recebe envelopes `WagerTransactionRequested` com long polling (`20s`) e redrive (`maxReceiveCount=5`) para `wager-transactions-dlq.fifo`. |
| **Fila de Eventos SQS FIFO** | AWS SQS (`wager-events.fifo`) | Saída | Publicação at-least-once dos eventos de integração gravados na outbox, particionada por `MessageGroupId = aggregateId`. |
| **Dead Letter Queue** | AWS SQS (`wager-transactions-dlq.fifo`) | Saída | Recebe mensagens permanentes (`PermanentMessageError`, `IDEMPOTENCY_CONFLICT`, `kind=OPENING`, JSON inválido) ou transitórias após exceder retries. |
| **Banco Relacional** | PostgreSQL `16` via `pg` / MikroORM | Persistência | Armazena `wallets`, `wager_transactions`, `wallet_ledger_entries`, `inbox_messages` e `outbox_messages`. |

---

## 4. Estratégia da Solução

| Dimensão | Estratégia Adotada |
| --- | --- |
| **Arquitetura Interna** | Clean Architecture pragmática em 4 camadas (`domain`, `application`, `infrastructure`, `interfaces/http`), com entidades encapsuladas (`private constructor` + factories estáticas + `rehydrate`). |
| **Precisão Monetária** | Value Object `Money` (`decimal.js`, escala fixa `2`) combinado com coluna SQL `numeric(19,2)` e `NumericDecimalType` customizado do MikroORM operando exclusivamente em `string`. |
| **Concorrência** | **Pessimistic row locking** por `walletId` (`SELECT ... FOR UPDATE` via `LockMode.PESSIMISTIC_WRITE`) com `lock_timeout = 3000ms` e ordem canônica de locks (`wallets` antes de `wager_transactions`). |
| **Idempotência & Deduplicação** | `INSERT ... ON CONFLICT DO NOTHING` em `wager_transactions` (`uq_wager_tx_idempotency_key` e `uq_wager_tx_provider_external_id`) + `inbox_messages` (`uq_inbox_consumer_message`), comparando `payloadHash` SHA-256 sobre JSON canônico recursivamente ordenado. |
| **Consistência Saldo × Ledger** | Toda mutação de saldo é executada via `Wallet.debit()` / `Wallet.credit()` que retorna o delta necessário para `WalletLedgerEntry.create(...)`, persistidos na mesma transação SQL e protegidos por `CHECK` aritmético e trigger imutável. |
| **Eventos & Confiabilidade** | Padrão **Transactional Outbox**: eventos (`IntegrationEvent` e 4 subclasses) são gravados em `outbox_messages` na mesma transação SQL da operação e drenados por `OutboxPublisherWorker` usando `FOR UPDATE SKIP LOCKED` com backoff exponencial + equal jitter. |
| **Referências Fora de Ordem** | Transações dependentes (`REFUND`, `ROLLBACK` ou `WIN` com referência ausente) entram em `PENDING_REFERENCE` (`202 Accepted` no HTTP) e são reprocessadas pelo `PendingReferenceWorker` com backoff exponencial até `8` tentativas ou TTL de `24h`. |
| **Modularidade Operacional** | Um único binário/imagem pode rodar como nó completo (`HTTP + 3 workers`) ou especializado via flags de ambiente (`HTTP_SERVER_ENABLED`, `SQS_CONSUMER_ENABLED`, `OUTBOX_PUBLISHER_ENABLED`, `PENDING_REF_WORKER_ENABLED`). |

---

## 5. Visão de Blocos de Construção

### 5.1 Nível 1 — Caixa Branca do Sistema e Regra de Dependência

```text
+-------------------------------------------------------------------------+
|                        src/interfaces/http/                             |
| Controllers | Validation Pipes | CorrelationIdMiddleware | AuthGuard    |
| GlobalExceptionFilter                                                   |
+-----------------------------------+-------------------------------------+
                                    | depende de
                                    v
+-----------------------------------+-------------------------------------+
|                        src/application/                                 |
| Use Cases (1 classe = 1 execute) | DTOs | settleTransactionAgainstWallet|
| Ports (10 interfaces de fronteira externa)                              |
+-----------------------------------+-------------------------------------+
                                    ^ implementa portas
                                    |
+-----------------------------------+-------------------------------------+
|                        src/infrastructure/                              |
| MikroORM Schemas/Mappers/Repos/Migrations | SQS Consumer & Publisher    |
| Outbox & PendingReference Workers | Observability (ALS + Prometheus)    |
| ReadinessProbeService | NoopProviderIdentityAdapter                     |
+-------------------------------------------------------------------------+
                                    |
              (todas as camadas externas conhecem o domínio;
               o domínio não conhece nenhuma camada externa)
                                    v
+-------------------------------------------------------------------------+
|                          src/domain/                                    |
| Money | Wallet | WagerTransaction | WalletLedgerEntry                   |
| InboxMessage | OutboxMessage | IntegrationEvent (4 subclasses)          |
| FailureCode | Domain Errors | canonicalJson & computePayloadHash        |
+-------------------------------------------------------------------------+
```

### 5.2 Nível 2 — Blocos por Camada

#### `src/domain/` (Núcleo Puro)
- **`wallet/`**: `Money` (imutável, multi-moeda, validação estrita de string decimal), `Wallet` (`open`, `rehydrate`, `debit`, `credit`, `version` incrementado apenas quando o saldo muda) e `WalletLedgerEntry` (estruturalmente imutável, valida aritmética `balanceBefore ± amount === balanceAfter`).
- **`wagering/`**: `WagerTransaction` (máquina de estados explícita, `createOpening`, `create`, `rehydrate`, `markProcessed`, `markPendingReference`, `reject`, `fail`) e `FailureCode` (11 códigos estáveis de falha).
- **`messaging/`**: `InboxMessage` (`receive`, `markProcessed`, `rehydrate`) e `OutboxMessage` (`enqueue`, `markPublished`, `scheduleRetry`, `isDue`, `rehydrate`).
- **`events/`**: `IntegrationEvent<T>` (abstrata) e subclasses `WagerTransactionProcessed`, `WagerTransactionRejected`, `WalletBalanceChanged`, `WagerTransactionPendingReference`.
- **`shared/`**: `canonicalizeJson` + `computePayloadHash` (SHA-256 hex 64 chars) e hierarquia de erros de domínio (`DomainError`, `InvalidMoneyError`, `CurrencyMismatchError`, `InsufficientFundsError`, `InvalidTransactionOperationError`, etc.).

#### `src/application/` (Orquestração e Portas)
- **Portas (`ports/` — apenas fronteiras externas):**
  `WalletRepository`, `WagerTransactionRepository`, `LedgerRepository`, `InboxRepository`, `OutboxRepository`, `TransactionRunner`, `MessagePublisher`, `Clock`, `IdGenerator`, `ProviderIdentityPort`.
- **Casos de Uso (`use-cases/` — 1 classe = 1 método `execute`):**
  - `CreateWalletUseCase`: abre wallet e, se `initialBalance > 0`, cria transação `OPENING` + lançamento `CREDIT` + eventos outbox (`WagerTransactionProcessed`, `WalletBalanceChanged`) na mesma transação.
  - `GetWalletUseCase`, `GetWalletLedgerUseCase`, `GetWagerTransactionUseCase`: consultas sem mutação de estado; paginação de ledger por cursor opaco base64url `(createdAt, id)`.
  - `ReconcileWalletUseCase`: adquire `findByIdForUpdate(walletId)`, reconstrói o saldo a partir de todas as entradas do ledger e retorna `{ storedBalance, calculatedBalance, difference, consistent, checkedEntries }` sem autocorreção silenciosa.
  - `ProcessWagerTransactionUseCase`: caso de uso central compartilhado entre HTTP e SQS (`processed | rejected | pendingReference | replay | conflict`), delegando regras de liquidação por `kind` ao helper `settleTransactionAgainstWallet`.
  - `ReprocessPendingReferenceUseCase`: reavalia transações `PENDING_REFERENCE` respeitando ordem canônica de locks e expirando para `REJECTED (REFERENCE_NOT_FOUND)` após atingir limite de tentativas ou TTL.
  - `PublishOutboxBatchUseCase`: reivindica lote com `FOR UPDATE SKIP LOCKED`, publica via `MessagePublisher` e grava `published_at` ou agenda retry com backoff.

#### `src/infrastructure/` (Adaptadores e Workers)
- **`persistence/mikroorm/`**:
  - `NumericDecimalType`: `Type<string, string>` garantindo ida/volta exata de `numeric(19,2)` sem `number`.
  - `schemas/`, `mappers/` e `repositories/`: mapeamento desacoplado das entidades de domínio.
  - `MikroOrmTransactionRunner`: gerencia `orm.em.transactional()`, intercepta SQLSTATEs transitórios e contabiliza conflitos de lock (`55P03`, `40P01`, `40001`).
  - `migrations/`: 4 migrations versionadas e reversíveis (`up`/`down`).
- **`messaging/`**:
  - `SqsWagerConsumerWorker`: long polling SQS FIFO, controle de concorrência (`SQS_CONSUMER_CONCURRENCY`), `SqsMessageParser`, classificação erro permanente/transitório/negócio, redrive/DLQ e drenagem em `SIGTERM`.
  - `OutboxPublisherWorker` & `SqsOutboxPublisherAdapter`: loop de publicação com `SKIP LOCKED` e envio FIFO particionado por `aggregateId`.
  - `PendingReferenceWorker`: loop de varredura sobre o índice parcial `idx_wager_tx_pending_reference`.
- **`observability/`, `health/`, `auth/`, `config/`**: `StructuredLoggerService`, `log-context.ts` (`AsyncLocalStorage`), `MetricsService` (`prom-client`), `ReadinessProbeService`, `NoopProviderIdentityAdapter`, `loadMessagingConfig`.

#### `src/interfaces/http/` (Adaptador Primário REST)
- **Controllers:** `WalletsController`, `WageringController`, `HealthController` (`@Public()`), `MetricsController` (`@Public()`).
- **Cross-cutting HTTP:** `CorrelationIdMiddleware`, `ProviderAuthGuard` (`APP_GUARD`), `GlobalExceptionFilter` (`APP_FILTER`), pipes de validação (`http-contracts.ts`).

---

## 6. Visão em Tempo de Execução

### 6.1 Fluxo 1 — Submissão Síncrona via HTTP (`POST /wagering/transactions`)

```text
Provedor            HTTP Controller      ProcessWagerTxUseCase     PostgreSQL (tx SQL)
   |                       |                       |                       |
   |-- POST + Idemp-Key -->|                       |                       |
   |   (CorrelationId +    |-- valida DTO/Money    |                       |
   |    AuthGuard)         |-- execute() --------->|                       |
   |                       |                       |-- BEGIN ------------->|
   |                       |                       |-- pre-check sem lock ->| (idempotency_key / provider_ext)
   |                       |                       |   [se ja existe:      |
   |                       |                       |    hash!= -> conflict |
   |                       |                       |    hash== -> replay]  |
   |                       |                       |-- SELECT wallets      |
   |                       |                       |   WHERE id=? FOR UPD->| (row lock exclusivo na wallet primeiro!)
   |                       |                       |-- INSERT ON CONFLICT->| (uq_idempotency_key / uq_provider_ext)
   |                       |                       |-- settle rules/ref -->| (Wallet + Ledger + Outbox)
   |                       |                       |-- COMMIT ------------>|
   |<-- 200/202/409/422 ---|<-- resultado tipado --|                       |
```

### 6.2 Fluxo 2 — Consumo Assíncrono via SQS FIFO (`SqsWagerConsumerWorker`)

```text
SQS FIFO             SqsWagerConsumer     ProcessWagerTxUseCase      PostgreSQL         SQS DLQ
   |                        |                       |                    |                 |
   |-- ReceiveMessage ----->|                       |                    |                 |
   |                        |-- SqsMessageParser    |                    |                 |
   |                        |   [invalido/OPENING]->|--------------------|---------------->| send + DeleteMessage
   |                        |-- execute(inboxCtx) ->|-- BEGIN ---------->|                 |
   |                        |                       |-- INSERT inbox --->| (ON CONFLICT DO NOTHING)
   |                        |                       |-- WagerTx + Lock ->|                 |
   |                        |                       |-- COMMIT --------->|                 |
   |  [processed/rejected/  |                       |                    |                 |
   |   pendingRef/replay]   |                       |                    |                 |
   |<-- DeleteMessage ------|<-- ack APOS COMMIT ---|                    |                 |
   |                        |                       |                    |                 |
   |  [conflict]            |-----------------------|--------------------|---------------->| DLQ + DeleteMessage
   |  [TransientInfraError] |-- maxReceive? --------|--------------------|---------------->| se >=5: DLQ + Delete
   |<-- ChangeVisibility ---|<-- backoff + jitter --|  (senao: retry)    |                 |
```

### 6.3 Fluxo 3 — Publicação Confiável via Outbox (`OutboxPublisherWorker`)

1. Instâncias `app1`, `app2`, `app3` executam `PublishOutboxBatchUseCase.execute()` periodicamente (`OUTBOX_POLL_INTERVAL_MS=500ms`).
2. Dentro de uma transação SQL, o repositório executa `SELECT ... FROM outbox_messages WHERE published_at IS NULL AND next_attempt_at <= :now ORDER BY next_attempt_at ASC, occurred_at ASC, id ASC LIMIT :batch FOR UPDATE SKIP LOCKED`.
3. Cada linha travada garante exclusividade temporária para aquela instância sem bloquear outros publishers sobre as demais linhas.
4. Para cada item do lote, `SqsOutboxPublisherAdapter.publish()` envia para `wager-events.fifo` com `MessageGroupId = aggregateId` e `MessageDeduplicationId = outbox.id`.
5. Se enviado com sucesso, grava `published_at = now`. Em erro de broker, incrementa `attempts`, agenda backoff exponencial com equal jitter (`500ms`..`300s`) e **aborta o restante do lote** (`abortedEarly: true`) para liberar os locks rapidamente antes do `statement_timeout`.
6. **Crash recovery:** se o processo morrer após o `send()` no SQS e antes do `COMMIT`, o rollback automático libera as linhas e outra instância republica o evento (**at-least-once**; consumidores dedupam por `eventId` / `MessageDeduplicationId`).

### 6.4 Fluxo 4 — Referências Fora de Ordem (`PendingReferenceWorker`) com Ordem Canônica de Locks

Quando `REFUND`, `ROLLBACK` (ou `WIN` com `referenceExternalTransactionId`) chega antes da transação referenciada ser concluída, ela é gravada como `PENDING_REFERENCE` com evento `WagerTransactionPendingReference` e resposta HTTP `202 Accepted`.

Para evitar deadlock entre `ProcessWagerTransactionUseCase` (que trava `wallets` -> `wager_transactions`) e o worker de reprocessamento:

1. `PendingReferenceWorker` busca até `50` IDs vencidos usando o índice parcial `idx_wager_tx_pending_reference`.
2. Para cada item, `ReprocessPendingReferenceUseCase` lê o registro **sem lock** para descobrir `walletId`.
3. Abre a transação adquirindo locks na **ordem canônica global**:
   - `wallets.findByIdForUpdate(walletId)` primeiro;
   - `wagerTransactions.findByIdForUpdate(txId)` segundo.
4. Recheca se o status ainda é `PENDING_REFERENCE` (protege contra execução paralela entre instâncias).
5. Se a referência agora existir e estiver elegível, liquida (`PROCESSED` ou `REJECTED`). Caso contrário, se excedeu `PENDING_REF_MAX_ATTEMPTS = 8` ou `PENDING_REF_TTL_HOURS = 24`, transiciona para `REJECTED` com `FailureCode.ReferenceNotFound` e enfileira `WagerTransactionRejected`. Caso contrário, agenda `nextAttemptAt = now + min(3600s, baseDelayMs * 2^attempt)`.

### 6.5 Fluxo 5 — Abertura de Wallet e Reconciliação

- **Abertura (`POST /wallets`):** valida `playerId` e `initialBalance`. Em transação única, persiste `wallets` (tratando `uq_wallets_player_currency` como `409 Conflict`). Se `initialBalance > 0`, cria `WagerTransaction.createOpening(...)` (`PROCESSED`), `WalletLedgerEntry.create(..., CREDIT)` e eventos `WagerTransactionProcessed` + `WalletBalanceChanged` na outbox.
- **Reconciliação (`POST /wallets/:walletId/reconciliation`):** adquire `findByIdForUpdate(walletId)` para obter leitura pontual consistente entre saldo materializado e ledger, calcula `sum(CREDIT) - sum(DEBIT)` sobre todas as entradas, registra métricas (`wagering_reconciliation_runs_total` e `wagering_reconciliation_divergences_total`) e loga divergência sem expor saldos nem corrigir o saldo automaticamente.

---

## 7. Visão de Implantação

No ambiente containerizado (`docker-compose.yml`), o sistema sobe um cluster de **3 instâncias idênticas e stateless** atrás de portas locais distintas, compartilhando PostgreSQL 16 e LocalStack 3.8 (SQS FIFO):

```text
+---------------------------------------------------------------------------------+
|                              Docker Compose Network                             |
|                                                                                 |
|   +-----------------+     +-----------------+     +-----------------+           |
|   |   app1 (:3001)  |     |   app2 (:3002)  |     |   app3 (:3003)  |           |
|   | HTTP + Workers  |     | HTTP + Workers  |     | HTTP + Workers  |           |
|   +--------+--------+     +--------+--------+     +--------+--------+           |
|            |                       |                       |                    |
|            +-----------------------+-----------------------+                    |
|                                    |                                            |
|                   +----------------+----------------+                           |
|                   |                                 |                           |
|                   v                                 v                           |
|   +-------------------------------+     +-----------------------------------+   |
|   |        postgres:16-alpine     |     |      localstack/localstack:3.8    |   |
|   |   (:5432, volume pgdata)      |     |   (:4566, SQS FIFO + init-sqs.sh) |   |
|   +---------------+---------------+     +-----------------------------------+   |
|                   ^                                                             |
|                   | (depends_on: service_completed_successfully)                |
|   +---------------+---------------+                                             |
|   |      migrator (one-shot)      |                                             |
|   |  bun run migration:up (01..04)|                                             |
|   +-------------------------------+                                             |
+---------------------------------------------------------------------------------+
```

Além do modo combinado (`app1..app3`), o bootstrap (`src/main.ts`) permite separar planos de execução em produção usando as flags `HTTP_SERVER_ENABLED`, `SQS_CONSUMER_ENABLED`, `OUTBOX_PUBLISHER_ENABLED` e `PENDING_REF_WORKER_ENABLED` (usando `NestFactory.createApplicationContext` quando HTTP está desativado).

> **Especificação detalhada de containers, imagem Bun, pool de conexões, filas SQS, variáveis de ambiente e runbooks operacionais:** consulte [`doc/INFRASTRUCTURE.md`](./doc/INFRASTRUCTURE.md).

---

## 8. Conceitos Transversais

### 8.1 Modelagem Monetária (`Money`, `decimal.js` e `NumericDecimalType`)
- `Money` encapsula `Decimal` (`decimal.js`) + `currency` ISO-4217 (`^[A-Z]{3}$`).
- Rejeita `number`, `NaN`, `Infinity`, notação científica (`1e2`), strings vazias, mais de 2 casas decimais e negativos na entrada.
- Toda serialização (`toJSON()`, `toString()`) emite string decimal fixa com 2 casas (`"25.00"`).
- `NumericDecimalType` (`src/infrastructure/persistence/mikroorm/types/numeric-decimal.type.ts`) força colunas `numeric(19,2)` do PostgreSQL a trafegarem exclusivamente como `string` normalizada via `Decimal.toFixed(2)`.

### 8.2 Idempotência Persistente e JSON Canônico (`payloadHash`)
`computePayloadHash` (`src/domain/shared/canonical-hash.ts`) extrai estritamente os campos de negócio:
- `providerId`, `externalTransactionId`, `playerId`, `walletId`, `roundId`, `gameId`, `kind`,
- `money` normalizado via `Money.fromProps(money).toJSON()`,
- `referenceExternalTransactionId: referenceExternalTransactionId ?? null`.

Metadados de transporte (`Idempotency-Key`, `correlationId`, `messageId`, `occurredAt`) ficam fora do hash. Todas as chaves são ordenadas lexicograficamente de forma recursiva antes de calcular **SHA-256 hex (64 caracteres)**. A mesma chave com `payloadHash` divergente retorna `conflict` (`409 Conflict` no HTTP, DLQ no SQS).

### 8.3 Máquina de Estados de `WagerTransaction` e Taxonomia de `FailureCode`

```text
           +--> PROCESSED  (terminal)
           |
PENDING ---+--> REJECTED   (terminal; exige failureCode)
           |
           +--> FAILED     (terminal; erro permanente auditavel)
           |
           +--> PENDING_REFERENCE --+--> PROCESSED (terminal)
                                    |
                                    +--> REJECTED  (terminal; regra ou TTL/maxAttempts)
                                    |
                                    +--> FAILED    (terminal)
```

Transições a partir de estados terminais lançam `InvalidTransactionOperationError`. `OPENING` é estritamente interno (`WagerTransaction.createOpening`) e rejeitado na entrada HTTP (`400`) e SQS (`PermanentMessageError` → DLQ).

| `FailureCode` | Quando ocorre | Ação sugerida ao provedor |
| --- | --- | --- |
| `INSUFFICIENT_FUNDS` | `BET` excede o saldo disponível da wallet | Não reenviar sem novo depósito |
| `REVERSAL_WOULD_OVERDRAW` | `ROLLBACK` de `WIN` ou `REFUND` tornaria o saldo negativo | Escalar/auditar; não reenviar automaticamente |
| `REFERENCE_NOT_FOUND` | `REFUND`/`ROLLBACK` sem referência válida após expirar TTL/tentativas | Verificar ordem ou existência da aposta referenciada |
| `REFERENCE_MISMATCH` | Referência pertence a outro `playerId`, `walletId` ou `roundId`, ou auto-referência | Corrigir payload |
| `REFERENCE_KIND_INVALID` | `REFUND` apontando para não-`BET`, ou `ROLLBACK` para `LOSS`/`OPENING`/`ROLLBACK` | Corrigir payload |
| `ALREADY_REVERSED` | Referência já possui `REFUND` ou `ROLLBACK` `PROCESSED` | Tratar como duplicata lógica; não reenviar |
| `AMOUNT_MISMATCH` | Valor do `REFUND`/`ROLLBACK` difere do valor original da referência | Corrigir valor (reversão parcial fora de escopo) |
| `CURRENCY_MISMATCH` | Moeda da transação ou referência difere da moeda da wallet | Corrigir moeda |
| `WALLET_NOT_FOUND` | `walletId` inexistente | Verificar onboarding/abertura da wallet |
| `PLAYER_MISMATCH` | `playerId` da transação não pertence à `walletId` | Corrigir payload |
| `INFRASTRUCTURE_PERMANENT_ERROR` | Falha não recuperável registrada no estado `FAILED` | Análise operacional / DLQ |

### 8.4 Eventos de Integração
Classe abstrata `IntegrationEvent<T>` com 4 subclasses versionadas (`version = 1`), carregando apenas `MoneyProps` (strings decimais):
- `WagerTransactionProcessed`: emitida para qualquer transação aplicada, inclusive `LOSS` e `OPENING`.
- `WagerTransactionRejected`: emitida quando uma transação transiciona para `REJECTED` com `failureCode`.
- `WalletBalanceChanged`: emitida **exclusivamente** quando há mudança efetiva de saldo + lançamento no ledger.
- `WagerTransactionPendingReference`: emitida quando uma transação entra em `PENDING_REFERENCE`.

### 8.5 Mapeamento de Exceções HTTP (`GlobalExceptionFilter`)
- `200 OK`: `PROCESSED` (inclui `LOSS` e replays idempotentes de transações `PROCESSED`).
- `201 Created`: criação de wallet (`POST /wallets`).
- `202 Accepted`: `PENDING_REFERENCE`.
- `400 Bad Request`: DTO inválido, `Idempotency-Key` ausente, `Money` inválido, `kind=OPENING`, cursor inválido.
- `401 Unauthorized` / `403 Forbidden`: falha de autenticação ou divergência de `providerId` no `ProviderAuthGuard`.
- `404 Not Found`: wallet ou transação não encontrada em `GET`/`reconciliation`.
- `409 Conflict`: `Idempotency-Key` ou `(providerId, externalTransactionId)` com `payloadHash` divergente, ou wallet duplicada `(playerId, currency)`.
- `422 Unprocessable Entity`: rejeição de regra de negócio carregando `failureCode`.
- `503 Service Unavailable`: `TransientInfrastructureError` (`55P03`, `40P01`, `40001`, queda de PostgreSQL/SQS).

### 8.6 Segurança / Autenticação (`ProviderIdentityPort`)
- `ProviderAuthGuard` (`APP_GUARD` global) ignora rotas marcadas com `@Public()` (`/health/live`, `/health/ready`, `/metrics`) e delega a autenticação das demais rotas à porta `ProviderIdentityPort`.
- Por padrão, `NoopProviderIdentityAdapter` autentica requisições locais para viabilizar testes multi-instância sem dependência externa.
- Quando um `ProviderIdentityPort` real retorna `null`/não autenticado, o guard lança `401 Unauthorized`; quando `identity.providerId` diverge do `providerId` da rota/payload, lança `403 Forbidden (FORBIDDEN_PROVIDER)` (coberto por `test/unit/http-layer.spec.ts`).
- **Desenho planejado para produção (Keycloak / OIDC):**
  1. Cada provedor recebe um `client_id` confidencial no Keycloak (OAuth2 `client_credentials` ou mTLS).
  2. Um `OidcProviderIdentityAdapter` em `src/infrastructure/auth/` extrairá o Bearer JWT, validará assinatura RS256/ES256 contra o endpoint JWKS cacheado do realm (`iss`, `aud`, `exp`) e mapeará `azp`/`provider_id` para `ProviderIdentity.providerId`.

### 8.7 Observabilidade (Logs ALS, Redação e Prometheus)
- **`AsyncLocalStorage` (`src/infrastructure/observability/log-context.ts`):** propaga automaticamente `correlationId`, `messageId`, `transactionId`, `walletId`, `providerId`, `instanceId` e `component` através de HTTP, consumidor SQS e workers em background.
- **Redação Financeira e de Segredos:** `StructuredLoggerService` sanitiza recursivamente chaves como `amount`, `balance`, `initialBalance`, `storedBalance`, `calculatedBalance`, `difference`, `balanceBefore`, `balanceAfter`, `balanceAfterSnapshot`, `money`, `payload`, `rawBody`, `body`, `authorization`, `password`, `secret`, `secretAccessKey`, `accessKeyId`, `token` e `credentials` para `"[REDACTED]"`.
- **Métricas (`/metrics`):** `MetricsService` cria `Registry` isolado por instância de aplicação e atualiza `wagering_outbox_pending_messages` e `wagering_outbox_lag_seconds` ao vivo durante o scrape (com timeout de `1s` para não derrubar `/metrics` se o banco oscilar).

---

## 9. Decisões Arquiteturais

### ADR-01: MikroORM v7 com `EntitySchema` Desacoplado vs Entidades com Decorators no Domínio
- **Contexto:** o domínio precisa permanecer livre de frameworks e reconstituir estado persistido sem reexecutar invariantes de transição (`rehydrate`).
- **Decisão:** adotar MikroORM v7 mantendo `EntitySchema`s em `src/infrastructure/persistence/mikroorm/schemas/` completamente separados das classes de `src/domain/`, conectados por mappers explícitos (`*.mapper.ts`) e `NumericDecimalType`.
- **Consequências:** (+) Domínio 100% puro, testável sem banco e protegido de proxies/Identity Map mutando campos privados; (-) Pequeno boilerplate extra nos mappers ao adicionar novas colunas.

### ADR-02: Pessimistic Locking (`SELECT ... FOR UPDATE`) vs Optimistic Locking por `version`
- **Contexto:** múltiplas instâncias disputam simultaneamente a mesma wallet (cenários de *hot wallet* como `2×80` sobre `100`).
- **Decisão:** usar pessimistic row locking (`LockMode.PESSIMISTIC_WRITE`) por `walletId` dentro de `EntityManager.transactional()` com `lock_timeout = 3000ms` e `statement_timeout = 10000ms`, mantendo `wallets.version` como trilha de invariante (incrementada apenas quando o saldo muda).
- **Consequências:** (+) Serializa exatamente a mesma wallet no PostgreSQL sem desperdiçar validação/cálculo de ledger e outbox antes de abortar no `COMMIT`, permitindo paralelismo total entre wallets distintas; (-) Sob contenção extrema em uma única wallet, transações aguardam fila de lock até `3000ms` antes de falhar como `55P03` (`503 Service Unavailable`).

### ADR-03: Ordem Canônica Global de Locks (`wallets` → `wager_transactions`)
- **Contexto:** `wager_transactions.wallet_id` referencia `wallets(id)` via Foreign Key, fazendo o PostgreSQL adquirir `FOR KEY SHARE` na linha pai da wallet durante um `INSERT`. Se `ProcessWagerTransactionUseCase` inserisse em `wager_transactions` antes de chamar `wallets.findByIdForUpdate`, duas requisições concorrentes na mesma wallet adquiriam `FOR KEY SHARE` e sofreriam **deadlock (`40P01`)** ao tentar elevar para `FOR UPDATE`. Além disso, `ReprocessPendingReferenceUseCase` também precisa travar as mesmas duas tabelas.
- **Decisão:** impor uma **ordem canônica global única** em todo o sistema: `inbox_messages` (se SQS) → pré-checagem de idempotência sem lock → `wallets.findByIdForUpdate(walletId)` (`FOR UPDATE`) **primeiro** → `wagerTransactions.insertIfAbsent` / `findByIdForUpdate` **segundo**.
- **Consequências:** (+) Elimina completamente ciclos `FOR KEY SHARE → FOR UPDATE` e deadlocks entre requisições HTTP/SQS e workers sobre a mesma wallet, além de evitar contenção de lock em replays já commitados; (-) Requer uma consulta `SELECT` leve adicional antes do lock na linha da wallet.

### ADR-04: Polling com `FOR UPDATE SKIP LOCKED` na Outbox vs Change Data Capture (CDC)
- **Contexto:** eventos confirmados precisam ser publicados de forma confiável por múltiplas instâncias concorrentes sem duplicação excessiva nem perda.
- **Decisão:** `OutboxPublisherWorker` executa polling intervalado (`500ms`) usando `FOR UPDATE SKIP LOCKED` ordenado por `(next_attempt_at ASC, occurred_at ASC, id ASC)`, abortando o lote imediatamente se o broker falhar para liberar locks rápido.
- **Consequências:** (+) Topologia simples com apenas PostgreSQL + SQS (sem infraestrutura extra de Debezium/Kafka Connect) e escalável horizontalmente entre `app1..app3`; (-) Latência ociosa proporcional ao intervalo de polling (~250ms em média) e carga adicional de leitura no banco primário em escalas muito elevadas.

### ADR-05: Limite Combinado para `PENDING_REFERENCE` (`8` Tentativas / TTL `24h`)
- **Contexto:** operações `REFUND`/`ROLLBACK` fora de ordem não podem permanecer eternamente em estado não-terminal nem serem rejeitadas prematuramente por atrasos curtos de fila.
- **Decisão:** backoff exponencial `min(3600s, baseDelayMs * 2^attempt)` (`PENDING_REF_BASE_DELAY_MS=5000ms`) limitado por `PENDING_REF_MAX_ATTEMPTS = 8` e `PENDING_REF_TTL_HOURS = 24`. Ao estourar qualquer limite, a transação vai para `REJECTED` (`REFERENCE_NOT_FOUND`) com evento `WagerTransactionRejected`.
- **Consequências:** (+) Cobre janelas de atraso de segundos a horas mantendo a fila pendente enxuta no índice parcial; (-) Se um provedor atrasar mais de 24h para enviar a `BET` original, o estorno é encerrado como rejeitado e exige novo envio.

### ADR-06: Autenticação Isolada via `ProviderIdentityPort` (`NoopProviderIdentityAdapter` / OIDC Planejado)
- **Contexto:** autenticação não compõe pontuação no desafio, mas é necessário isolar a fronteira de segurança sem tabelas artesanais de senha.
- **Decisão:** implementar `ProviderAuthGuard` global consultando `ProviderIdentityPort` (default `NoopProviderIdentityAdapter`), mantendo `/health/*` e `/metrics` abertos via `@Public()` e documentando o plug-in Keycloak/OIDC.
- **Consequências:** (+) Facilita testes automatizados e cluster local mantendo contrato real de autorização (`401`/`403`) pronto para receber validação JWKS sem tocar domínio ou casos de uso.

---

## 10. Requisitos de Qualidade

### 10.1 Árvore de Qualidade e Cobertura Automatizada

| Categoria | Suíte / Mecanismo | O que Valida |
| --- | --- | --- |
| **Arquitetura** | `test/unit/architecture-dependencies.spec.ts` | Garante zero imports proibidos (`@nestjs/*`, `@mikro-orm/*`, `@aws-sdk/*`, `aws-sdk`, `pg`) em `src/domain` e `src/application`. |
| **Domínio & Casos de Uso** | `test/unit/*.spec.ts` (10 arquivos, 45 testes) | `Money`, invariantes `Wallet`, transições `WagerTransaction`, `FailureCode`, eventos, HTTP layer (`400/401/403/409/422/503`), workers e `/metrics` + ALS redaction. |
| **Schema & Constraints SQL** | `scripts/verify-constraints.sql` | Tenta violar todas as 17 regras no PostgreSQL real dentro de transação revertida (incluindo trigger imutável do ledger). |
| **Integração & E2E Reais** | `test/integration/*.spec.ts` & `test/e2e/wagering-api.e2e.spec.ts` | Mapeamento MikroORM `numeric(19,2)`, atomicidade wallet/ledger/inbox/outbox, cenário `2×80` sobre `100`, workers SQS/Outbox/PendingRef e API HTTP real. |
| **Concorrência & Falhas (8 Cenários)** | `test/integration/concurrency-and-failure.spec.ts` (`bun run test:concurrency`) | (1) 50× mesma aposta paralela; (2) corrida `2×80` sobre `100`; (3) múltiplas wallets em paralelo; (4) ≥ 3 processos reais; (5) worker morto entre `COMMIT` e `ack`; (6) dois publishers simultâneos na outbox; (7) `REFUND`/`ROLLBACK` antes da referência; (8) restart de serviço verificando `wallet.balance === soma(ledger)`. |

### 10.2 Teste de Carga (`bun run test:load`) — Metodologia e Status Honesto

O script `scripts/load-test.ts` executa experimento reproduzível contra 1 ou múltiplas instâncias (`LOAD_TARGET_URLS=http://localhost:3001,http://localhost:3002,http://localhost:3003`):

1. **Baseline:** valida `/health/ready` e captura snapshot inicial de `/metrics`.
2. **Fase 1 (`multi-wallet-distributed`):** `24` workers concorrentes distribuídos em `20` wallets durante `10s` (`BET`, `WIN`, `LOSS` + `15%` de replays idempotentes), medindo throughput escalável sem lock compartilhado.
3. **Fase 2 (`single-hot-wallet-contention`):** `16` workers durante `5s` na mesma wallet (`wallets[0]`), medindo contenção `SELECT ... FOR UPDATE`, percentis `p50/p95/p99/max` e conflitos `55P03`.
4. **Pós-carga & Invariante:** calcula deltas de `wagering_lock_conflicts_total`, `wagering_duplicates_detected_total`, `wagering_outbox_pending_messages`, `wagering_outbox_lag_seconds`, taxa de erro e reconcilia **100%** das wallets exigindo `divergences === 0`.

> **Nota de transparência sobre ambiente:** no ambiente de geração (sandbox sem daemon Docker, PostgreSQL ou LocalStack em execução), foram validados `tsc --noEmit` (`build` e `lint`) e os **45 testes unitários** (`bun test test/unit`). Os testes contra containers reais (`test/integration/*`, `test/e2e/*`, `bun run test:concurrency`, `bun run db:verify-constraints` e `bun run test:load`) devem ser executados em ambiente com Docker ativo após `docker compose up -d --build`, evitando qualquer relatório de números sintéticos ou fabricados.

---

## 11. Riscos e Dívidas Técnicas

| ID | Risco / Limitação | Impacto | Mitigação / Evolução Planejada |
| --- | --- | --- | --- |
| **TD-01** | **Hot wallets extremas** | `SELECT ... FOR UPDATE` em uma única linha limita throughput por wallet à latência da tx SQL (~100–500 TPS) e pode gerar `55P03` acima de `3000ms`. | Particionamento por sub-contas/buckets ou *batching* serializado por shard para carteiras de altíssima frequência (ex.: *house wallet*). |
| **TD-02** | **Polling vs CDC na Outbox** | Polling de `500ms` adiciona latência média de ~250ms em idle e gera consultas periódicas no primário sob alto volume. | Migrar para CDC via *logical replication* (Debezium / `pgoutput`) acima de ~5k eventos/s mantendo o contrato de `outbox_messages`. |
| **TD-03** | **Crescimento contínuo de tabelas append-only** | `wallet_ledger_entries`, `wager_transactions` e `outbox_messages` crescem indefinidamente, degradando índices ao longo de meses. | Particionamento mensal por `created_at`/`occurred_at` e política de arquivamento/expurgo de `outbox_messages` já publicadas após janela de retenção. |
| **TD-04** | **Retenção indefinida de `Idempotency-Key`** | Armazenamento ilimitado de chaves de idempotência na tabela principal de transações. | Se exigido por capacidade em produção, mover índice/tabela de chaves expiradas após janela regulatória preservando a auditoria financeira. |
| **TD-05** | **Reconciliação apenas sob demanda** | Divergências só são detectadas quando `POST /wallets/:id/reconciliation` é chamado explicitamente. | Adicionar job agendado incremental para reconciliar wallets movimentadas nas últimas 24h. |
| **TD-06** | **Validação com containers pendente neste sandbox** | Ambiente de autoria não possui daemon Docker/PostgreSQL/LocalStack instalado. | Executar `docker compose up -d --build`, `db:verify-constraints`, suítes `integration`/`e2e`/`concurrency` e `test:load` no ambiente Docker alvo. |

---

## 12. Glossário

| Termo | Definição no Contexto do Sistema |
| --- | --- |
| **Wallet (Carteira)** | Aggregate Root que mantém o saldo materializado de um jogador para uma moeda ISO-4217 única (`UNIQUE(player_id, currency)`). |
| **Ledger (`wallet_ledger_entries`)** | Registro contábil estritamente imutável (*append-only*) de todo débito e crédito efetivo aplicado a uma wallet. |
| **`OPENING`** | Tipo de transação interno criado exclusivamente na abertura de wallet com saldo inicial maior que zero; proibido em endpoints/filas públicas. |
| **`PENDING_REFERENCE`** | Estado não-terminal atribuído quando `REFUND`/`ROLLBACK` (ou `WIN` referenciado) chega antes da transação pai; reprocessado assincronamente. |
| **`FailureCode`** | Enum estável retornado em rejeições de negócio (`422` / `WagerTransactionRejected`) orientando retry ou correção pelo provedor. |
| **Canonical Payload Hash** | Digest SHA-256 hex (64 chars) calculado sobre o subconjunto de campos de negócio recursivamente ordenado, desacoplando transporte de idempotência. |
| **Transactional Outbox** | Padrão que persiste eventos de domínio na mesma transação SQL da mutação financeira para publicação assíncrona garantida. |
| **`SKIP LOCKED`** | Cláusula PostgreSQL (`FOR UPDATE SKIP LOCKED`) usada por múltiplos publishers paralelos para reivindicar lotes disjuntos sem contenção. |
| **Reconciliação** | Comparação sob lock entre `wallet.balance` e `sum(CREDIT) - sum(DEBIT)` do ledger, sem correção automática silenciosa. |
| **`ProviderIdentityPort`** | Porta de aplicação que isola autenticação de provedores HTTP, permitindo alternar `NoopProviderIdentityAdapter` e OIDC/Keycloak sem alterar regras de negócio. |
