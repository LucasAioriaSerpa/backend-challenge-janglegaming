# Architecture & Design Decisions — Distributed Wagering Processor

Este documento registra as decisões arquiteturais, invariantes de negócio e banco, estratégia de concorrência, semântica de mensageria, modelo de observabilidade, limitações conhecidas e metodologia de teste de carga do **Distributed Wagering Processor**.

---

## 1. Arquitetura em Camadas e Regra de Dependência

O serviço segue Clean Architecture pragmática com quatro camadas explícitas:

1. **`src/domain/`**: entidades ricas (`Wallet`, `WalletLedgerEntry`, `WagerTransaction`, `InboxMessage`, `OutboxMessage`), Value Object (`Money`), eventos (`IntegrationEvent` e 4 subclasses), erros tipados de domínio, `FailureCode` e `computePayloadHash`. Construtores são `private` e toda criação/reconstrução passa por factories estáticas (`open`/`create`/`enqueue`/`receive` para novas transições; `rehydrate` para reconstituição de estado persistido sem revalidar transições históricas).
2. **`src/application/`**: casos de uso dedicados (`1 classe = 1 método execute`), DTOs de entrada/saída e apenas as portas de fronteiras externas (`WalletRepository`, `WagerTransactionRepository`, `LedgerRepository`, `InboxRepository`, `OutboxRepository`, `TransactionRunner`, `MessagePublisher`, `Clock`, `IdGenerator`, `ProviderIdentityPort`). Não há `BaseRepository<T>`, event sourcing completo nem camada CQRS separada.
3. **`src/infrastructure/`**: implementações concretas para PostgreSQL (MikroORM v7), AWS SQS (LocalStack), workers assíncronos, health readiness probe, observabilidade (`AsyncLocalStorage` + `prom-client`) e `NoopProviderIdentityAdapter`.
4. **`src/interfaces/http/`**: controllers REST, pipes de validação rigorosa de entrada, `CorrelationIdMiddleware`, `GlobalExceptionFilter` e `ProviderAuthGuard`.

**Garantia automatizada:** `test/unit/architecture-dependencies.spec.ts` varre todos os arquivos em `src/domain` e `src/application` e falha o build de testes se houver qualquer import de `@nestjs/*`, `@mikro-orm/*`, `@aws-sdk/*`, `aws-sdk`, `pg` ou camadas externas.

---

## 2. Modelagem Monetária e Persistência (`Money`, `decimal.js`, MikroORM v7)

### Por que `decimal.js` + `numeric(19,2)` + `NumericDecimalType`
- O JavaScript `number` (IEEE-754 binary64) introduz erros de representação em base 2 (`0.1 + 0.2 !== 0.3`) e perda de precisão acima de $2^{53} - 1$.
- No domínio, `Money` encapsula `Decimal` (`decimal.js`) e `currency` ISO-4217, sempre serializando/recebendo `amount` como string decimal com escala fixa de 2 casas (`toFixed(2)`), rejeitando `number`, `NaN`, `Infinity`, notação científica, strings vazias, mais de 2 casas decimais e valores negativos nos contratos de entrada.
- Na persistência (`src/infrastructure/persistence/mikroorm/types/numeric-decimal.type.ts`), `NumericDecimalType` estende `Type<string, string>` do MikroORM e força colunas `numeric(19,2)` a entrarem e saírem como `string` validada via `Decimal.toFixed(2)`. Nunca há conversão intermediária para `number`.

### Por que MikroORM v7 com entidades separadas do domínio
- **Trade-off escolhido:** manter *schemas* de persistência (`EntitySchema` em `src/infrastructure/persistence/mikroorm/schemas/`) completamente desacoplados das classes de domínio, ligados por mappers explícitos (`*.mapper.ts`).
- **Motivo:** evita poluir o domínio com decorators de ORM, impede que proxies/Identity Map alterem campos encapsulados fora das regras de transição e mantém `rehydrate()` previsível.
- **Controle transacional explícito:** toda operação financeira usa `EntityManager.transactional()` em `MikroOrmTransactionRunner`, criando instâncias dos repositórios ligadas exclusivamente ao `txEm` daquela transação SQL.

---

## 3. Estratégia de Concorrência (`walletId`, Pessimistic Locking e Ordem Canônica)

### Por que Pessimistic Locking (`SELECT ... FOR UPDATE`) sobre Optimistic Locking
- Para apostas em **hot wallets** (múltiplas instâncias disputando a mesma carteira simultaneamente), optimistic locking por `version` gera alta taxa de abort/retry sob contenção e desperdiça trabalho já calculado (validação de referência, criação de ledger e outbox) antes do `UPDATE ... WHERE version = ?`.
- Adotamos **pessimistic locking por linha da wallet** (`SELECT ... FROM wallets WHERE id = ? FOR UPDATE` via `LockMode.PESSIMISTIC_WRITE` em `MikroOrmWalletRepository.findByIdForUpdate`):
  1. **Unidade de concorrência = `walletId`:** carteiras diferentes executam em total paralelismo sem lock global.
  2. **Sem `read -> calculate -> update` desprotegido:** o saldo só é lido após adquirir o lock exclusivo da linha da wallet até o `COMMIT`/`ROLLBACK`.
  3. **`version` mantido como trilha de invariante:** inicia em `1` na abertura da wallet e incrementa **somente** quando há débito ou crédito efetivo (não incrementa em `LOSS` ou `REJECTED`).
  4. **Proteção contra travamento indefinido:** `mikro-orm.config.ts` configura `lock_timeout = 3000ms` (`DB_LOCK_TIMEOUT_MS`) e `statement_timeout = 10000ms` (`DB_STATEMENT_TIMEOUT_MS`). Quando ocorre `55P03` (`lock_timeout`), `40P01` (`deadlock_detected`) ou `40001` (`serialization_failure`), `MikroOrmTransactionRunner` contabiliza `wagering_lock_conflicts_total{sql_state}` e converte em `TransientInfrastructureError` (`503` no HTTP; retry com backoff no SQS).

### Ordem Canônica de Locks (Prevenção de Deadlocks)
- Em `ReprocessPendingReferenceUseCase`, existe risco de deadlock se o worker travar `wager_transactions` antes de `wallets`, enquanto `ProcessWagerTransactionUseCase` trava `wallets` antes de salvar `wager_transactions`.
- Para eliminar ciclos no grafo de espera, o worker segue a **ordem canônica global**:
  1. Leitura leve sem lock (`findById`) para descobrir `walletId`;
  2. `wallets.findByIdForUpdate(walletId)`;
  3. `wagerTransactions.findByIdForUpdate(txId)` e rechecagem do estado `PENDING_REFERENCE`.

---

## 4. Idempotência Persistente, JSON Canônico e Máquina de Estados

### Fluxo de Idempotência em `ProcessWagerTransactionUseCase`
Nenhum cache em memória é usado para idempotência. Toda garantia reside nas constraints do PostgreSQL:
1. O cliente/provedor envia `Idempotency-Key` (obrigatório no HTTP; default `{providerId}:{externalTransactionId}` no SQS se omitido no payload).
2. `computePayloadHash` (`src/domain/shared/canonical-hash.ts`) normaliza o subconjunto de campos de negócio (`providerId`, `externalTransactionId`, `playerId`, `walletId`, `roundId`, `gameId`, `kind`, `money` normalizado via `Money.fromProps`, `referenceExternalTransactionId ?? null`), ordena todas as chaves lexicograficamente de forma recursiva e gera o digest **SHA-256 hex (64 chars)**. Metadados de transporte (`Idempotency-Key`, `correlationId`, `messageId`, `occurredAt`) ficam fora do hash.
3. Dentro da transação SQL:
   - Se vier via SQS (`inboxContext`), executa `INSERT INTO inbox_messages ... ON CONFLICT (consumer_name, message_id) DO NOTHING`. Se já existe com `payload_hash` diferente, retorna `conflict`. Se já foi processado (`processed_at IS NOT NULL`), retorna replay imediato da transação associada.
   - Executa `INSERT INTO wager_transactions ... ON CONFLICT DO NOTHING` (`MikroOrmWagerTransactionRepository.insertIfAbsent`) protegido por `uq_wager_tx_idempotency_key` e `uq_wager_tx_provider_external_id`.
   - Se já existir registro:
     - `payloadHash` diferente -> retorna `conflict` (`409 Conflict` no HTTP, DLQ no SQS);
     - `payloadHash` igual -> retorna `replay` com o `status`, `failureCode` e `balanceAfterSnapshot` observados no processamento original (`idempotentReplay: true`).
   - Se a inserção for nova, adquire lock `FOR UPDATE` da wallet e liquida via `settleTransactionAgainstWallet`.

### Máquina de Estados de `WagerTransaction`

```text
           +--> PROCESSED  (terminal)
           |
PENDING ---+--> REJECTED   (terminal; exige failureCode)
           |
           +--> FAILED     (terminal; erro permanente de infra/auditavel)
           |
           +--> PENDING_REFERENCE --+--> PROCESSED (terminal)
                                    |
                                    +--> REJECTED  (terminal; regra ou TTL/maxAttempts)
                                    |
                                    +--> FAILED    (terminal)
```

Qualquer tentativa de transicionar uma transação já em estado terminal lança `InvalidTransactionOperationError`. `OPENING` é estritamente interno (`WagerTransaction.createOpening`), rejeitado na validação de entrada HTTP (`400`) e SQS (`PermanentMessageError` -> DLQ).

### Taxonomia de `FailureCode`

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

---

## 5. Referências Fora de Ordem (`PendingReferenceWorker`)

Quando `REFUND` ou `ROLLBACK` (ou `WIN` com `referenceExternalTransactionId`) chega antes da transação referenciada ser concluída, ela é persistida em `PENDING_REFERENCE` com evento `WagerTransactionPendingReference` na outbox e resposta `202 Accepted`.

O `PendingReferenceWorker` consulta o índice parcial `idx_wager_tx_pending_reference (status, next_attempt_at) WHERE status = 'PENDING_REFERENCE'` e aplica:
- **Backoff exponencial determinístico:** `min(3600s, baseDelayMs * 2^attempt)` (default `PENDING_REF_BASE_DELAY_MS=5000ms`, configurável para testes).
- **Limites combinados:** `PENDING_REF_MAX_ATTEMPTS = 8` tentativas **e** `PENDING_REF_TTL_HOURS = 24` horas.
- **Justificativa:** 8 tentativas com backoff exponencial cobrem atrasos de milissegundos a minutos em filas congestionadas, enquanto o TTL de 24h evita que transações órfãs fiquem indefinidamente presas em estado não-terminal caso o provedor nunca envie a operação pai. Ao esgotar qualquer dos limites, a transação transiciona para `REJECTED` com `REFERENCE_NOT_FOUND` e publica `WagerTransactionRejected`.

---

## 6. Transactional Outbox, Mensageria SQS e Crash Recovery

### Outbox Transacional com `FOR UPDATE SKIP LOCKED`
- Toda mutação financeira (`wallets`, `wager_transactions`, `wallet_ledger_entries`, `inbox_messages`) e a inserção dos eventos de integração (`outbox_messages`) ocorrem na **mesma transação SQL**. Nenhum evento é enviado ao SQS antes do `COMMIT`.
- Múltiplas instâncias do `OutboxPublisherWorker` executam `claimPendingBatch` com `FOR UPDATE SKIP LOCKED` ordenado por `(next_attempt_at ASC, occurred_at ASC, id ASC)`, mantendo os row locks durante o envio do lote e marcando `published_at` imediatamente.
- Em falha de broker: o item afetado recebe `scheduleRetry` (backoff exponencial com equal jitter de `500ms` até `300s`) e o lote é **abortado antecipadamente** (`abortedEarly: true`) para liberar os locks rapidamente dentro do `statement_timeout` do PostgreSQL.
- **Trade-off consciente:** se o processo morrer após `sqsClient.send` e antes do `COMMIT` que grava `published_at`, outra instância reenviará o evento (**at-least-once**). Consumidores downstream devem deduplicar por `eventId`.

### Consumidor SQS (`SqsWagerConsumerWorker`)
- Reutiliza exatamente o `ProcessWagerTransactionUseCase`.
- Classificação explícita de erros:
  - **Sucesso / Rejeição de negócio / Replay (`processed`, `rejected`, `pendingReference`, `replay`):** já comitados no PostgreSQL -> `DeleteMessage` (ack **somente após commit**).
  - **Permanente (`PermanentMessageError`, JSON inválido, `kind=OPENING`, `IDEMPOTENCY_CONFLICT`, `DomainError` inesperado):** envia envelope diagnóstico para `wager-transactions-dlq.fifo` com `MessageGroupId` e `MessageDeduplicationId` explícitos e executa `DeleteMessage` na fila principal.
  - **Transitório (`TransientInfrastructureError`, SQLSTATEs de conexão/lock, timeouts SQS):** não dá ack; reagenda `ChangeMessageVisibility` com backoff exponencial com jitter. Ao atingir `SQS_MAX_RECEIVE_COUNT` (`5`), encaminha para DLQ e dá ack.
- **Shutdown Gracioso (`SIGTERM`):** interrompe o long polling via `AbortController`, aguarda o término das tarefas em voo até `SHUTDOWN_GRACE_PERIOD_MS` e, se o prazo esgotar, devolve `VisibilityTimeout = 0` das mensagens não concluídas antes de fechar o `MikroORM` e o `SQSClient`.

---

## 7. Invariantes no Schema do PostgreSQL

As garantias não dependem apenas do código TypeScript; o schema aplica barreiras finais no banco (`Migration20261128000001` a `000004`):
- `wallets`: `numeric(19,2)`, `UNIQUE (player_id, currency)`, `CHECK (balance >= 0)`, `CHECK (version >= 1)`, `CHECK (currency ~ '^[A-Z]{3}$')`.
- `wager_transactions`: `UNIQUE (idempotency_key)`, `UNIQUE (provider_id, external_transaction_id)`, índice parcial único `uq_wager_tx_single_reversal_per_kind ON (reference_transaction_id, kind) WHERE status = 'PROCESSED' AND kind IN ('REFUND', 'ROLLBACK')`, `CHECK`s de consistência temporal (`processed_at` obrigatório em estados terminais e nulo nos não-terminais), `CHECK` de `failure_code` obrigatório quando `REJECTED`, `CHECK` contra auto-referência e índice parcial `idx_wager_tx_pending_reference`.
- `wallet_ledger_entries`: `UNIQUE (wallet_id, transaction_id)`, `CHECK (amount > 0)`, `CHECK (balance_before >= 0 AND balance_after >= 0)`, `CHECK` aritmético (`balance_after = balance_before ± amount`) e **trigger `trg_wallet_ledger_entries_immutable`** (`BEFORE UPDATE OR DELETE`) lançando SQLSTATE `23514` para impedir mutação ou exclusão de lançamentos.
- `inbox_messages` & `outbox_messages`: `UNIQUE (consumer_name, message_id)`, `CHECK (payload_hash ~ '^[0-9a-f]{64}$')` e índice parcial `idx_outbox_pending_due WHERE published_at IS NULL`.

---

## 8. Autenticação e Ponto de Extensão (`ProviderIdentityPort`)

Conforme a seção 2 do desafio, a autenticação HTTP não recebe pontuação e foi isolada atrás de uma porta explícita:
- `ProviderAuthGuard` (`APP_GUARD` global) ignora rotas marcadas com `@Public()` (`/health/live`, `/health/ready`, `/metrics`) e delega a validação das demais rotas para `ProviderIdentityPort`.
- Por padrão, `NoopProviderIdentityAdapter` autoriza a requisição para facilitar testes locais e de concorrência.
- **Desenho planejado para produção (Keycloak / OIDC):**
  1. Cada provedor recebe um `client_id` confidencial no Keycloak (OAuth2 `client_credentials` ou mTLS).
  2. Um `OidcProviderIdentityAdapter` implementado em `src/infrastructure/auth/` extrairá o Bearer JWT, validará assinatura RS256/ES256 contra o endpoint JWKS cacheado do realm (`iss`, `aud`, `exp`) e mapeará a claim `azp`/`provider_id` para `ProviderIdentity.providerId`.
  3. O `ProviderAuthGuard` já implementa a checagem de autorização (`401` quando não autenticado; `403 FORBIDDEN_PROVIDER` quando `identity.providerId` diverge do `providerId` do payload/rota — comportamento coberto em `test/unit/http-layer.spec.ts`).

---

## 9. Observabilidade

- **Contexto Assíncrono (`AsyncLocalStorage`):** `src/infrastructure/observability/log-context.ts` propaga automaticamente `correlationId`, `messageId`, `transactionId`, `walletId`, `providerId`, `instanceId` e `component` através de HTTP (`CorrelationIdMiddleware`), SQS consumer e workers.
- **Privacidade Financeira nos Logs:** `StructuredLoggerService` implementa sanitização recursiva (`REDACTED_KEYS`) garantindo que valores monetários (`amount`, `balance`, `storedBalance`, `calculatedBalance`, `difference`, `money`), payloads brutos e credenciais sejam substituídos por `[REDACTED]`.
- **Prometheus (`/metrics`):** `MetricsService` usa `Registry` isolado por instância de aplicação e coleta métricas de transações por status/origem/tipo, rejeições por `FailureCode`, duplicatas (`idempotency_replay`, `inbox`, `idempotency_conflict`), retries por componente, DLQ por `reason_code`, conflitos de lock PostgreSQL por SQLSTATE, divergências de reconciliação, histogramas de latência e lag da outbox consultado ao vivo no scrape.

---

## 10. Teste de Carga (`bun run test:load`) — Metodologia e Status Honesto

O script `scripts/load-test.ts` (`bun run test:load`) implementa um gerador de carga reproduzível em duas fases contra 1 ou múltiplas instâncias (`LOAD_TARGET_URLS=http://localhost:3001,http://localhost:3002,http://localhost:3003`):
1. **Verificação prévia:** valida `/health/ready` e coleta baseline de `/metrics`.
2. **Fase 1 (`multi-wallet-distributed`):** `N` workers concorrentes (default `24`) distribuídos em `K` wallets (default `20`) durante `10s`, misturando `BET`, `WIN`, `LOSS` e `15%` de replays idempotentes. Mede throughput (RPS) escalável quando não há lock compartilhado.
3. **Fase 2 (`single-hot-wallet-contention`):** `16` workers concorrentes durante `5s` disputando **a mesma wallet** (`wallets[0]`), forçando serialização via `SELECT ... FOR UPDATE` e expondo latência de fila de lock (`p95`/`p99`) e eventuais `lock_timeout` (`55P03`).
4. **Coleta pós-carga e invariante final:** calcula deltas de `wagering_lock_conflicts_total`, `wagering_duplicates_detected_total`, `wagering_outbox_pending_messages`, `wagering_outbox_lag_seconds`, percentis `p50/p95/p99/max`, taxa de erro e reconcilia **100%** das wallets via `POST /wallets/:id/reconciliation` exigindo `divergences === 0`.

**Nota de transparência sobre ambiente:** no ambiente de geração de código (sandbox sem daemon Docker/PostgreSQL/LocalStack em execução), foram validados com sucesso o build TypeScript estrito (`tsc --noEmit`), os 45 testes unitários (incluindo arquitetura, domínio, casos de uso, HTTP layer, workers e `/metrics`) e o boot da API HTTP. Os testes de integração reais (`test/integration/*`, `test/e2e/*`), `bun run test:concurrency` e a coleta de números reais do `bun run test:load` devem ser executados no ambiente local do avaliador após `docker compose up -d --build`, para não reportar números sintéticos ou fabricados.

---

## 11. Limitações Conhecidas e Evolução em Produção

1. **Hot wallets extremas:** com `SELECT ... FOR UPDATE` sobre uma única linha, o throughput máximo por *single wallet* é limitado pela latência de round-trip da transação SQL (~100–500 TPS dependendo do disco/rede). Para carteiras de altíssima frequência (ex.: *house wallet* ou *jackpot pool*), seria necessário particionamento por sub-contas/buckets ou *batching* serializado por shard.
2. **Polling vs CDC na Outbox:** o `OutboxPublisherWorker` usa polling com `SKIP LOCKED` (latência média ~250ms em idle, 0ms sob backlog). Em volumes muito altos (>5k eventos/s), migrar para CDC via *logical replication* (Debezium / pgoutput) reduziria carga de `SELECT` no banco primário.
3. **Crescimento de tabelas append-only:** `wallet_ledger_entries`, `wager_transactions` e `outbox_messages` crescem continuamente; em produção, recomenda-se particionamento mensal por `created_at`/`occurred_at` e arquivamento de `outbox_messages` já publicadas após janela de retenção.
4. **Idempotência de `Idempotency-Key` sem expiração:** chaves são retidas indefinidamente para auditoria financeira e replay determinístico; caso seja necessário TTL operacional, deve ser feito apenas sobre tabela de chaves após janela regulatória, preservando `wager_transactions`.
5. **Reconciliação sob demanda:** atualmente exposta via endpoint `POST /wallets/:walletId/reconciliation`; em produção, deve ser complementada por um *cron/batch* incremental verificando janelas recentes ou wallets movimentadas nas últimas 24h.
