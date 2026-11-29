import 'reflect-metadata';
import { afterAll, beforeAll, describe, expect, it } from 'bun:test';
import { type INestApplication } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule } from '../../src/app.module';
import type { InboxRepository, InsertInboxResult } from '../../src/application/ports/inbox.repository';
import type {
  LedgerCursor,
  LedgerPage,
  LedgerRepository,
  WalletLedgerSummary,
} from '../../src/application/ports/ledger.repository';
import type { OutboxLagMetrics, OutboxRepository } from '../../src/application/ports/outbox.repository';
import type {
  ProviderIdentity,
  ProviderIdentityPort,
} from '../../src/application/ports/provider-identity.port';
import type {
  TransactionalRepositories,
  TransactionRunner,
} from '../../src/application/ports/transaction-runner.port';
import type {
  InsertWagerTransactionResult,
  WagerTransactionRepository,
} from '../../src/application/ports/wager-transaction.repository';
import type { WalletRepository } from '../../src/application/ports/wallet.repository';
import type { OutboxMessage } from '../../src/domain/messaging/outbox-message';
import { Money } from '../../src/domain/shared/money';
import { WagerStatus } from '../../src/domain/wagering/wager-status';
import { WagerTransaction } from '../../src/domain/wagering/wager-transaction';
import { LedgerDirection } from '../../src/domain/wallet/ledger-direction';
import { Wallet } from '../../src/domain/wallet/wallet';
import type { WalletLedgerEntry } from '../../src/domain/wallet/wallet-ledger-entry';
import {
  getLogContext,
  runWithLogContext,
  updateLogContext,
} from '../../src/infrastructure/observability/log-context';
import { MetricsService } from '../../src/infrastructure/observability/metrics.service';
import { StructuredLoggerService } from '../../src/infrastructure/observability/structured-logger.service';

function cloneWallet(w: Wallet): Wallet {
  return Wallet.rehydrate({
    id: w.id,
    playerId: w.playerId,
    currency: w.currency,
    balance: w.balance,
    version: w.version,
    createdAt: w.createdAt,
    updatedAt: w.updatedAt,
  });
}

function cloneTx(tx: WagerTransaction): WagerTransaction {
  return WagerTransaction.rehydrate({
    id: tx.id,
    providerId: tx.providerId,
    externalTransactionId: tx.externalTransactionId,
    idempotencyKey: tx.idempotencyKey,
    payloadHash: tx.payloadHash,
    walletId: tx.walletId,
    playerId: tx.playerId,
    roundId: tx.roundId,
    gameId: tx.gameId,
    kind: tx.kind,
    status: tx.status,
    money: tx.money,
    referenceExternalTransactionId: tx.referenceExternalTransactionId,
    referenceTransactionId: tx.referenceTransactionId,
    failureCode: tx.failureCode,
    balanceAfterSnapshot: tx.balanceAfterSnapshot,
    attempts: tx.attempts,
    nextAttemptAt: tx.nextAttemptAt,
    expiresAt: tx.expiresAt,
    createdAt: tx.createdAt,
    processedAt: tx.processedAt,
  });
}

class ObservabilityFakeTxRunner implements TransactionRunner {
  public readonly wallets = new Map<string, Wallet>();
  public readonly transactions = new Map<string, WagerTransaction>();
  public readonly ledgerEntries: WalletLedgerEntry[] = [];
  public readonly outbox: OutboxMessage[] = [];

  public async runInTransaction<T>(
    work: (repos: TransactionalRepositories) => Promise<T>,
  ): Promise<T> {
    const walletRepo: WalletRepository = {
      insert: async (wallet) => {
        this.wallets.set(wallet.id, cloneWallet(wallet));
      },
      findById: async (id) => {
        const w = this.wallets.get(id);
        return w ? cloneWallet(w) : null;
      },
      findByIdForUpdate: async (id) => {
        const w = this.wallets.get(id);
        return w ? cloneWallet(w) : null;
      },
      findByPlayerAndCurrency: async () => null,
      save: async (wallet) => {
        this.wallets.set(wallet.id, cloneWallet(wallet));
      },
    };

    const txRepo: WagerTransactionRepository = {
      insertIfAbsent: async (tx): Promise<InsertWagerTransactionResult> => {
        for (const existing of this.transactions.values()) {
          if (existing.idempotencyKey === tx.idempotencyKey) {
            return { inserted: false, existing: cloneTx(existing) };
          }
        }
        this.transactions.set(tx.id, cloneTx(tx));
        return { inserted: true, transaction: tx };
      },
      findById: async (id) => {
        const tx = this.transactions.get(id);
        return tx ? cloneTx(tx) : null;
      },
      findByIdForUpdate: async (id) => {
        const tx = this.transactions.get(id);
        return tx ? cloneTx(tx) : null;
      },
      findByProviderExternalId: async () => null,
      findByIdempotencyKey: async () => null,
      findProcessedReversal: async () => null,
      findPendingReferenceCandidates: async () => [],
      save: async (tx) => {
        this.transactions.set(tx.id, cloneTx(tx));
      },
    };

    const ledgerRepo: LedgerRepository = {
      append: async (entry) => {
        this.ledgerEntries.push(entry);
      },
      findByWalletIdPaginated: async (_params: {
        readonly walletId: string;
        readonly cursor?: LedgerCursor | undefined;
        readonly limit: number;
      }): Promise<LedgerPage> => ({ entries: [], nextCursor: null }),
      sumNetBalanceForWallet: async (walletId): Promise<WalletLedgerSummary | null> => {
        const wallet = this.wallets.get(walletId);
        if (!wallet) {
          return null;
        }
        const entries = this.ledgerEntries.filter((e) => e.walletId === walletId);
        let sum = Money.zero(wallet.currency);
        for (const entry of entries) {
          sum = entry.direction === LedgerDirection.CREDIT ? sum.add(entry.money) : sum.subtract(entry.money);
        }
        return {
          currency: wallet.currency,
          computedBalance: sum.amount,
          entryCount: entries.length,
        };
      },
    };

    const inboxRepo: InboxRepository = {
      insertIfAbsent: async (message): Promise<InsertInboxResult> => ({
        inserted: true,
        message,
      }),
      markProcessed: async () => {},
    };

    const outboxRepo: OutboxRepository = {
      enqueue: async (messages) => {
        this.outbox.push(...messages);
      },
      claimPendingBatch: async () => [],
      markPublished: async () => {},
      scheduleRetry: async () => {},
      getLagMetrics: async (): Promise<OutboxLagMetrics> => ({
        pendingCount: this.outbox.length,
        oldestLagSeconds: this.outbox.length > 0 ? 1.5 : 0,
      }),
    };

    return work({
      wallets: walletRepo,
      wagerTransactions: txRepo,
      ledger: ledgerRepo,
      inbox: inboxRepo,
      outbox: outboxRepo,
    });
  }
}

describe('Observability: AsyncLocalStorage Structured Logger & Prometheus /metrics', () => {
  it('propagates and isolates AsyncLocalStorage log context across concurrent async flows', async () => {
    const emitted: Array<Record<string, unknown>> = [];
    const logger = new StructuredLoggerService(undefined, {
      instanceId: 'obs-test-1',
      minLevel: 'info',
      sink: (_level, serialized) => {
        emitted.push(JSON.parse(serialized) as Record<string, unknown>);
      },
    });

    await Promise.all([
      runWithLogContext(
        {
          correlationId: 'corr-flow-1',
          messageId: 'msg-1',
          providerId: 'prov-a',
          component: 'sqs-consumer',
        },
        async () => {
          await Promise.resolve();
          updateLogContext({ walletId: 'wallet-1', transactionId: 'tx-1' });
          expect(getLogContext().correlationId).toBe('corr-flow-1');
          logger.info('flow.one.done', { status: 'PROCESSED' });
        },
      ),
      runWithLogContext(
        {
          correlationId: 'corr-flow-2',
          messageId: 'msg-2',
          providerId: 'prov-b',
          component: 'http',
        },
        async () => {
          await new Promise((resolve) => setTimeout(resolve, 10));
          updateLogContext({ walletId: 'wallet-2', transactionId: 'tx-2' });
          expect(getLogContext().correlationId).toBe('corr-flow-2');
          logger.warn('flow.two.done', { status: 'REJECTED' });
        },
      ),
    ]);

    expect(emitted.length).toBe(2);
    const log1 = emitted.find((entry) => entry.event === 'flow.one.done');
    const log2 = emitted.find((entry) => entry.event === 'flow.two.done');

    expect(log1).toMatchObject({
      level: 'info',
      instanceId: 'obs-test-1',
      correlationId: 'corr-flow-1',
      messageId: 'msg-1',
      providerId: 'prov-a',
      walletId: 'wallet-1',
      transactionId: 'tx-1',
      component: 'sqs-consumer',
      status: 'PROCESSED',
    });

    expect(log2).toMatchObject({
      level: 'warn',
      instanceId: 'obs-test-1',
      correlationId: 'corr-flow-2',
      messageId: 'msg-2',
      providerId: 'prov-b',
      walletId: 'wallet-2',
      transactionId: 'tx-2',
      component: 'http',
      status: 'REJECTED',
    });
  });

  it('redacts financial amounts, balances, payloads, and secrets from structured logs', () => {
    const emitted: Array<Record<string, unknown>> = [];
    const logger = new StructuredLoggerService(undefined, {
      instanceId: 'obs-redact-1',
      minLevel: 'info',
      sink: (_level, serialized) => {
        emitted.push(JSON.parse(serialized) as Record<string, unknown>);
      },
    });

    logger.error('sensitive.guard.test', {
      walletId: 'wallet-9',
      amount: '999.99',
      balance: { amount: '50.00', currency: 'BRL' },
      storedBalance: { amount: '50.00', currency: 'BRL' },
      authorization: 'Bearer super-secret',
      rawBody: '{"secret":"value"}',
      nested: {
        money: { amount: '10.00', currency: 'BRL' },
        secretAccessKey: 'aws-secret',
      },
    });

    expect(emitted.length).toBe(1);
    const entry = emitted[0]!;
    expect(entry.walletId).toBe('wallet-9');
    expect(entry.amount).toBe('[REDACTED]');
    expect(entry.balance).toBe('[REDACTED]');
    expect(entry.storedBalance).toBe('[REDACTED]');
    expect(entry.authorization).toBe('[REDACTED]');
    expect(entry.rawBody).toBe('[REDACTED]');
    expect((entry.nested as Record<string, unknown>).money).toBe('[REDACTED]');
    expect((entry.nested as Record<string, unknown>).secretAccessKey).toBe('[REDACTED]');
  });

  it('records all required Prometheus metrics in MetricsService', async () => {
    const metrics = new MetricsService(async () => ({
      pendingCount: 4,
      oldestLagSeconds: 2.75,
    }));

    metrics.recordTransaction('http', 'BET', WagerStatus.PROCESSED);
    metrics.recordTransaction('sqs', 'BET', WagerStatus.REJECTED);
    metrics.recordRejection('sqs', 'INSUFFICIENT_FUNDS');
    metrics.recordDuplicate('http', 'idempotency_replay');
    metrics.recordRetry('outbox_publisher', 2);
    metrics.recordDlq('INVALID_JSON');
    metrics.recordLockConflict('55P03');
    metrics.recordReconciliation(false);
    metrics.observeTransactionDuration('http', 'processed', 12.5);
    metrics.setSqsInFlight(3);

    const output = await metrics.renderMetrics();
    expect(output).toContain('wagering_transactions_total');
    expect(output).toContain('wagering_transactions_rejected_total');
    expect(output).toContain('wagering_duplicates_detected_total');
    expect(output).toContain('wagering_retries_total');
    expect(output).toContain('wagering_dlq_messages_total');
    expect(output).toContain('wagering_lock_conflicts_total');
    expect(output).toContain('wagering_reconciliation_runs_total');
    expect(output).toContain('wagering_reconciliation_divergences_total');
    expect(output).toContain('wagering_transaction_processing_duration_seconds');
    expect(output).toContain('wagering_outbox_pending_messages{service="distributed-wagering-processor"} 4');
    expect(output).toContain('wagering_outbox_lag_seconds{service="distributed-wagering-processor"} 2.75');
    expect(output).toContain('wagering_sqs_consumer_in_flight{service="distributed-wagering-processor"} 3');
  });

  describe('HTTP /metrics Endpoint Integration', () => {
    let app: INestApplication;
    let baseUrl: string;
    let txRunner: ObservabilityFakeTxRunner;

    beforeAll(async () => {
      txRunner = new ObservabilityFakeTxRunner();
      const strictPort: ProviderIdentityPort = {
        resolveIdentity: async (params): Promise<ProviderIdentity> => {
          if (params.authorizationHeader === 'Bearer valid') {
            return {
              providerId: params.providerIdHint ?? 'prov-obs',
              authenticated: true,
              subject: 'prov-obs',
              scopes: ['wagering:read', 'wagering:write'],
            };
          }
          return {
            providerId: null,
            authenticated: false,
            subject: null,
            scopes: [],
          };
        },
      };

      app = await NestFactory.create(
        AppModule.forTesting({
          transactionRunner: txRunner,
          readinessProbe: {
            check: async () => ({
              ready: true,
              checks: {
                postgres: { status: 'up', latencyMs: 1 },
                sqs: { status: 'up', latencyMs: 1 },
              },
            }),
          },
          providerIdentityPort: strictPort,
        }),
        { logger: false },
      );

      await app.listen(0, '127.0.0.1');
      baseUrl = await app.getUrl();
    });

    afterAll(async () => {
      await app.close();
    });

    it('serves open GET /metrics with Prometheus exposition and updates counters from HTTP traffic', async () => {
      const walletRes = await fetch(`${baseUrl}/wallets`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: 'Bearer valid',
        },
        body: JSON.stringify({
          playerId: 'player-obs-1',
          initialBalance: { amount: '50.00', currency: 'BRL' },
        }),
      });
      expect(walletRes.status).toBe(201);
      const wallet = (await walletRes.json()) as { id: string };

      const betPayload = {
        providerId: 'prov-obs',
        externalTransactionId: 'obs-bet-1',
        playerId: 'player-obs-1',
        walletId: wallet.id,
        roundId: 'round-obs-1',
        gameId: 'slot-obs',
        kind: 'BET',
        money: { amount: '20.00', currency: 'BRL' },
      };

      // Processed BET
      const r1 = await fetch(`${baseUrl}/wagering/transactions`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: 'Bearer valid',
          'Idempotency-Key': 'prov-obs:obs-bet-1',
        },
        body: JSON.stringify(betPayload),
      });
      expect(r1.status).toBe(200);

      // Idempotent Replay
      const r2 = await fetch(`${baseUrl}/wagering/transactions`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: 'Bearer valid',
          'Idempotency-Key': 'prov-obs:obs-bet-1',
        },
        body: JSON.stringify(betPayload),
      });
      expect(r2.status).toBe(200);

      // Rejected BET (insufficient funds)
      const r3 = await fetch(`${baseUrl}/wagering/transactions`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: 'Bearer valid',
          'Idempotency-Key': 'prov-obs:obs-bet-2',
        },
        body: JSON.stringify({
          ...betPayload,
          externalTransactionId: 'obs-bet-2',
          money: { amount: '100.00', currency: 'BRL' },
        }),
      });
      expect(r3.status).toBe(422);

      // Scrape /metrics WITHOUT Authorization header (must remain @Public())
      const metricsRes = await fetch(`${baseUrl}/metrics`);
      expect(metricsRes.status).toBe(200);
      expect(metricsRes.headers.get('content-type')).toContain('text/plain');

      const body = await metricsRes.text();
      expect(body).toContain('wagering_transactions_total{source="http",kind="BET",status="PROCESSED"');
      expect(body).toContain('wagering_transactions_total{source="http",kind="BET",status="REJECTED"');
      expect(body).toContain('wagering_transactions_rejected_total{source="http",failure_code="INSUFFICIENT_FUNDS"');
      expect(body).toContain('wagering_duplicates_detected_total{source="http",layer="idempotency_replay"');
      expect(body).toContain('wagering_transaction_processing_duration_seconds_count');
      expect(body).toContain('wagering_outbox_pending_messages');
      expect(body).toContain('wagering_outbox_lag_seconds');
      expect(body).toContain('wagering_http_requests_total');
    });
  });
});
