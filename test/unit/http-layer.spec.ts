import 'reflect-metadata';
import { afterAll, beforeAll, describe, expect, it } from 'bun:test';
import { type INestApplication } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule } from '../../src/app.module';
import {
  DuplicateWalletError,
  IdempotencyConflictError,
  ResourceNotFoundError,
  TransientInfrastructureError,
} from '../../src/application/errors/application-errors';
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
  ResolveProviderIdentityParams,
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
import type { InboxMessage } from '../../src/domain/messaging/inbox-message';
import type { OutboxMessage } from '../../src/domain/messaging/outbox-message';
import { FailureCode } from '../../src/domain/shared/failure-code';
import { Money } from '../../src/domain/shared/money';
import { WagerStatus } from '../../src/domain/wagering/wager-status';
import { WagerTransaction } from '../../src/domain/wagering/wager-transaction';
import { LedgerDirection } from '../../src/domain/wallet/ledger-direction';
import { Wallet } from '../../src/domain/wallet/wallet';
import type { WalletLedgerEntry } from '../../src/domain/wallet/wallet-ledger-entry';
import type { ReadinessStatus } from '../../src/infrastructure/health/readiness-probe.service';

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

class HttpFakeTransactionRunner implements TransactionRunner {
  public readonly wallets = new Map<string, Wallet>();
  public readonly transactions = new Map<string, WagerTransaction>();
  public readonly ledgerEntries: WalletLedgerEntry[] = [];
  public readonly inbox = new Map<string, InboxMessage>();
  public readonly outbox: OutboxMessage[] = [];
  public simulateTransientError = false;

  public async runInTransaction<T>(
    work: (repos: TransactionalRepositories) => Promise<T>,
  ): Promise<T> {
    if (this.simulateTransientError) {
      throw new TransientInfrastructureError('Simulated lock_timeout 55P03');
    }

    const walletRepo: WalletRepository = {
      insert: async (wallet) => {
        for (const existing of this.wallets.values()) {
          if (existing.playerId === wallet.playerId && existing.currency === wallet.currency) {
            throw new DuplicateWalletError(wallet.playerId, wallet.currency);
          }
        }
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
      findByPlayerAndCurrency: async (playerId, currency) => {
        for (const w of this.wallets.values()) {
          if (w.playerId === playerId && w.currency === currency) {
            return cloneWallet(w);
          }
        }
        return null;
      },
      save: async (wallet) => {
        this.wallets.set(wallet.id, cloneWallet(wallet));
      },
    };

    const txRepo: WagerTransactionRepository = {
      insertIfAbsent: async (transaction): Promise<InsertWagerTransactionResult> => {
        if (!this.wallets.has(transaction.walletId)) {
          throw new ResourceNotFoundError('Wallet', transaction.walletId);
        }
        for (const existing of this.transactions.values()) {
          if (
            existing.idempotencyKey === transaction.idempotencyKey ||
            (existing.providerId === transaction.providerId &&
              existing.externalTransactionId === transaction.externalTransactionId)
          ) {
            if (
              existing.idempotencyKey !== transaction.idempotencyKey ||
              existing.providerId !== transaction.providerId ||
              existing.externalTransactionId !== transaction.externalTransactionId
            ) {
              throw new IdempotencyConflictError('Idempotency key conflict');
            }
            return { inserted: false, existing: cloneTx(existing) };
          }
        }
        this.transactions.set(transaction.id, cloneTx(transaction));
        return { inserted: true, transaction };
      },
      findById: async (id) => {
        const tx = this.transactions.get(id);
        return tx ? cloneTx(tx) : null;
      },
      findByIdForUpdate: async (id) => {
        const tx = this.transactions.get(id);
        return tx ? cloneTx(tx) : null;
      },
      findByProviderExternalId: async (providerId, externalTransactionId) => {
        for (const tx of this.transactions.values()) {
          if (tx.providerId === providerId && tx.externalTransactionId === externalTransactionId) {
            return cloneTx(tx);
          }
        }
        return null;
      },
      findByIdempotencyKey: async (idempotencyKey) => {
        for (const tx of this.transactions.values()) {
          if (tx.idempotencyKey === idempotencyKey) {
            return cloneTx(tx);
          }
        }
        return null;
      },
      findProcessedReversal: async (referenceTransactionId, kind) => {
        for (const tx of this.transactions.values()) {
          if (
            tx.referenceTransactionId === referenceTransactionId &&
            tx.kind === kind &&
            tx.status === WagerStatus.PROCESSED
          ) {
            return cloneTx(tx);
          }
        }
        return null;
      },
      findPendingReferenceCandidates: async () => [],
      save: async (transaction) => {
        this.transactions.set(transaction.id, cloneTx(transaction));
      },
    };

    const ledgerRepo: LedgerRepository = {
      append: async (entry) => {
        this.ledgerEntries.push(entry);
      },
      findByWalletIdPaginated: async (params: {
        readonly walletId: string;
        readonly cursor?: LedgerCursor | undefined;
        readonly limit: number;
      }): Promise<LedgerPage> => {
        const sorted = [...this.ledgerEntries]
          .filter((e) => e.walletId === params.walletId)
          .sort((a, b) => {
            const timeDiff = b.createdAt.getTime() - a.createdAt.getTime();
            if (timeDiff !== 0) {
              return timeDiff;
            }
            return b.id.localeCompare(a.id);
          });

        const filtered = params.cursor
          ? sorted.filter((e) => {
              const t = e.createdAt.getTime();
              const ct = params.cursor!.createdAt.getTime();
              return t < ct || (t === ct && e.id < params.cursor!.id);
            })
          : sorted;

        const hasMore = filtered.length > params.limit;
        const page = hasMore ? filtered.slice(0, params.limit) : filtered;
        const last = page.at(-1);

        return {
          entries: page,
          nextCursor: hasMore && last ? { createdAt: last.createdAt, id: last.id } : null,
        };
      },
      sumNetBalanceForWallet: async (walletId): Promise<WalletLedgerSummary | null> => {
        const wallet = this.wallets.get(walletId);
        if (!wallet) {
          return null;
        }
        const entries = this.ledgerEntries.filter((e) => e.walletId === walletId);
        let sum = Money.zero(wallet.currency);
        for (const e of entries) {
          sum = e.direction === LedgerDirection.CREDIT ? sum.add(e.money) : sum.subtract(e.money);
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
        pendingCount: 0,
        oldestLagSeconds: 0,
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

describe('HTTP Layer, Validation, Exception Filter, Guards & Cursor Pagination', () => {
  let app: INestApplication;
  let baseUrl: string;
  let txRunner: HttpFakeTransactionRunner;
  let readinessState: ReadinessStatus;

  beforeAll(async () => {
    txRunner = new HttpFakeTransactionRunner();
    readinessState = {
      ready: true,
      checks: {
        postgres: { status: 'up', latencyMs: 1 },
        sqs: { status: 'up', latencyMs: 2 },
      },
    };

    app = await NestFactory.create(
      AppModule.forTesting({
        transactionRunner: txRunner,
        readinessProbe: {
          check: async () => readinessState,
        },
      }),
      { logger: false },
    );
    await app.listen(0, '127.0.0.1');
    baseUrl = await app.getUrl();
  });

  afterAll(async () => {
    await app.close();
  });

  it('serves open /health/live and /health/ready (200 ready / 503 degraded) with X-Correlation-Id', async () => {
    const liveRes = await fetch(`${baseUrl}/health/live`);
    expect(liveRes.status).toBe(200);
    expect(liveRes.headers.get('x-correlation-id')).toBeTruthy();
    const liveJson = (await liveRes.json()) as { status: string };
    expect(liveJson.status).toBe('ok');

    const readyRes = await fetch(`${baseUrl}/health/ready`, {
      headers: { 'X-Correlation-Id': 'corr-health-1' },
    });
    expect(readyRes.status).toBe(200);
    expect(readyRes.headers.get('x-correlation-id')).toBe('corr-health-1');

    readinessState = {
      ready: false,
      checks: {
        postgres: { status: 'up', latencyMs: 1 },
        sqs: { status: 'down', latencyMs: 2500, error: 'Connection refused' },
      },
    };

    const degradedRes = await fetch(`${baseUrl}/health/ready`);
    expect(degradedRes.status).toBe(503);
    const degradedJson = (await degradedRes.json()) as { status: string };
    expect(degradedJson.status).toBe('degraded');

    readinessState = {
      ready: true,
      checks: {
        postgres: { status: 'up', latencyMs: 1 },
        sqs: { status: 'up', latencyMs: 1 },
      },
    };
  });

  it('validates POST /wallets & POST /wagering/transactions rejecting OPENING and invalid Money payloads', async () => {
    const badWalletRes = await fetch(`${baseUrl}/wallets`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        playerId: 'player-bad-money',
        initialBalance: { amount: 100.5, currency: 'BRL' },
      }),
    });
    expect(badWalletRes.status).toBe(400);

    const createRes = await fetch(`${baseUrl}/wallets`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Correlation-Id': 'corr-wallet-1',
      },
      body: JSON.stringify({
        playerId: 'player-http-1',
        initialBalance: { amount: '100.00', currency: 'BRL' },
      }),
    });
    expect(createRes.status).toBe(201);
    const wallet = (await createRes.json()) as {
      id: string;
      balance: { amount: string; currency: string };
      version: number;
    };
    expect(wallet.balance).toEqual({ amount: '100.00', currency: 'BRL' });

    // Duplicate wallet -> 409 Conflict
    const dupWalletRes = await fetch(`${baseUrl}/wallets`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        playerId: 'player-http-1',
        initialBalance: { amount: '0.00', currency: 'BRL' },
      }),
    });
    expect(dupWalletRes.status).toBe(409);

    // Missing Idempotency-Key -> 400
    const missingHeaderRes = await fetch(`${baseUrl}/wagering/transactions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        providerId: 'prov-a',
        externalTransactionId: 'tx-no-hdr',
        playerId: 'player-http-1',
        walletId: wallet.id,
        roundId: 'r1',
        gameId: 'g1',
        kind: 'BET',
        money: { amount: '10.00', currency: 'BRL' },
      }),
    });
    expect(missingHeaderRes.status).toBe(400);

    // Kind OPENING forbidden via HTTP -> 400
    const openingRes = await fetch(`${baseUrl}/wagering/transactions`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': 'prov-a:opening-1',
      },
      body: JSON.stringify({
        providerId: 'prov-a',
        externalTransactionId: 'opening-1',
        playerId: 'player-http-1',
        walletId: wallet.id,
        roundId: 'r1',
        gameId: 'g1',
        kind: 'OPENING',
        money: { amount: '10.00', currency: 'BRL' },
      }),
    });
    expect(openingRes.status).toBe(400);

    // Invalid money amounts (number, >2 decimals, negative, scientific) -> 400
    for (const invalidAmount of [25, '25.123', '-5.00', '1e2', 'NaN', '']) {
      const invalidMoneyRes = await fetch(`${baseUrl}/wagering/transactions`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Idempotency-Key': `prov-a:inv-${String(invalidAmount)}`,
        },
        body: JSON.stringify({
          providerId: 'prov-a',
          externalTransactionId: `inv-${String(invalidAmount)}`,
          playerId: 'player-http-1',
          walletId: wallet.id,
          roundId: 'r1',
          gameId: 'g1',
          kind: 'BET',
          money: { amount: invalidAmount, currency: 'BRL' },
        }),
      });
      expect(invalidMoneyRes.status).toBe(400);
    }

    // Valid BET -> 200 OK
    const betPayload = {
      providerId: 'prov-a',
      externalTransactionId: 'bet-http-1',
      playerId: 'player-http-1',
      walletId: wallet.id,
      roundId: 'r1',
      gameId: 'g1',
      kind: 'BET',
      money: { amount: '30.00', currency: 'BRL' },
    };
    const betRes = await fetch(`${baseUrl}/wagering/transactions`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': 'prov-a:bet-http-1',
      },
      body: JSON.stringify(betPayload),
    });
    expect(betRes.status).toBe(200);
    const betJson = (await betRes.json()) as {
      transactionId: string;
      status: string;
      balance: { amount: string; currency: string };
      idempotentReplay: boolean;
    };
    expect(betJson.status).toBe('PROCESSED');
    expect(betJson.balance.amount).toBe('70.00');
    expect(betJson.idempotentReplay).toBe(false);

    // Replay -> 200 OK with idempotentReplay: true
    const replayRes = await fetch(`${baseUrl}/wagering/transactions`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': 'prov-a:bet-http-1',
      },
      body: JSON.stringify(betPayload),
    });
    expect(replayRes.status).toBe(200);
    const replayJson = (await replayRes.json()) as { idempotentReplay: boolean };
    expect(replayJson.idempotentReplay).toBe(true);

    // Divergent payload -> 409 Conflict
    const conflictRes = await fetch(`${baseUrl}/wagering/transactions`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': 'prov-a:bet-http-1',
      },
      body: JSON.stringify({
        ...betPayload,
        money: { amount: '35.00', currency: 'BRL' },
      }),
    });
    expect(conflictRes.status).toBe(409);

    // Insufficient funds -> 422 Unprocessable Entity
    const insufficientRes = await fetch(`${baseUrl}/wagering/transactions`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': 'prov-a:bet-over-1',
      },
      body: JSON.stringify({
        ...betPayload,
        externalTransactionId: 'bet-over-1',
        money: { amount: '500.00', currency: 'BRL' },
      }),
    });
    expect(insufficientRes.status).toBe(422);
    const insufficientJson = (await insufficientRes.json()) as {
      status: string;
      failureCode: string;
    };
    expect(insufficientJson.status).toBe('REJECTED');
    expect(insufficientJson.failureCode).toBe(FailureCode.INSUFFICIENT_FUNDS);

    // Out-of-order REFUND -> 202 Accepted
    const pendingRes = await fetch(`${baseUrl}/wagering/transactions`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': 'prov-a:refund-missing-bet',
      },
      body: JSON.stringify({
        providerId: 'prov-a',
        externalTransactionId: 'refund-missing-bet',
        playerId: 'player-http-1',
        walletId: wallet.id,
        roundId: 'r-future',
        gameId: 'g1',
        kind: 'REFUND',
        money: { amount: '10.00', currency: 'BRL' },
        referenceExternalTransactionId: 'future-bet-999',
      }),
    });
    expect(pendingRes.status).toBe(202);

    // Opaque cursor pagination on GET /wallets/:id/ledger?limit=1
    const page1Res = await fetch(`${baseUrl}/wallets/${wallet.id}/ledger?limit=1`);
    expect(page1Res.status).toBe(200);
    const page1 = (await page1Res.json()) as {
      entries: Array<{ id: string }>;
      nextCursor: string | null;
      hasMore: boolean;
    };
    expect(page1.entries.length).toBe(1);
    expect(page1.hasMore).toBe(true);
    expect(page1.nextCursor).not.toBeNull();

    const page2Res = await fetch(
      `${baseUrl}/wallets/${wallet.id}/ledger?limit=1&cursor=${encodeURIComponent(page1.nextCursor!)}`,
    );
    expect(page2Res.status).toBe(200);
    const page2 = (await page2Res.json()) as {
      entries: Array<{ id: string }>;
      nextCursor: string | null;
      hasMore: boolean;
    };
    expect(page2.entries.length).toBe(1);
    expect(page2.entries[0]?.id).not.toBe(page1.entries[0]?.id);
    expect(page2.hasMore).toBe(false);

    // Invalid opaque cursor -> 400 Bad Request
    const badCursorRes = await fetch(`${baseUrl}/wallets/${wallet.id}/ledger?cursor=not_valid_json`);
    expect(badCursorRes.status).toBe(400);

    // Lookup by internal transactionId & provider external id
    const byIdRes = await fetch(`${baseUrl}/wagering/transactions/${betJson.transactionId}`);
    expect(byIdRes.status).toBe(200);
    const byExtRes = await fetch(
      `${baseUrl}/providers/prov-a/wagering/transactions/bet-http-1`,
    );
    expect(byExtRes.status).toBe(200);

    // Not found -> 404
    const notFoundRes = await fetch(
      `${baseUrl}/wallets/99999999-9999-4999-8999-999999999999`,
    );
    expect(notFoundRes.status).toBe(404);

    // Reconciliation consistent -> 200
    const reconcileRes = await fetch(`${baseUrl}/wallets/${wallet.id}/reconciliation`, {
      method: 'POST',
    });
    expect(reconcileRes.status).toBe(200);
    const reconcileJson = (await reconcileRes.json()) as {
      consistent: boolean;
      difference: { amount: string; currency: string };
      checkedEntries: number;
    };
    expect(reconcileJson.consistent).toBe(true);
    expect(reconcileJson.difference.amount).toBe('0.00');
    expect(reconcileJson.checkedEntries).toBe(2);

    // Simulate balance drift (corrupted stored balance) -> reconciliation signals divergence without fixing
    const stored = txRunner.wallets.get(wallet.id)!;
    txRunner.wallets.set(
      wallet.id,
      Wallet.rehydrate({
        id: stored.id,
        playerId: stored.playerId,
        currency: stored.currency,
        balance: Money.from('80.00', 'BRL'),
        version: stored.version,
        createdAt: stored.createdAt,
        updatedAt: stored.updatedAt,
      }),
    );

    const driftRes = await fetch(`${baseUrl}/wallets/${wallet.id}/reconciliation`, {
      method: 'POST',
    });
    expect(driftRes.status).toBe(200);
    const driftJson = (await driftRes.json()) as {
      consistent: boolean;
      storedBalance: { amount: string };
      calculatedBalance: { amount: string };
      difference: { amount: string };
    };
    expect(driftJson.consistent).toBe(false);
    expect(driftJson.storedBalance.amount).toBe('80.00');
    expect(driftJson.calculatedBalance.amount).toBe('70.00');
    expect(driftJson.difference.amount).toBe('10.00');
    expect(txRunner.wallets.get(wallet.id)?.balance.amount).toBe('80.00');

    // Transient infra failure -> 503 Service Unavailable
    txRunner.simulateTransientError = true;
    const transientRes = await fetch(`${baseUrl}/wallets/${wallet.id}`);
    expect(transientRes.status).toBe(503);
    txRunner.simulateTransientError = false;
  });

  it('enforces ProviderIdentityPort via ProviderAuthGuard while keeping /health/* public', async () => {
    const strictIdentityPort: ProviderIdentityPort = {
      resolveIdentity: async (
        params: ResolveProviderIdentityParams,
      ): Promise<ProviderIdentity> => {
        if (params.authorizationHeader !== 'Bearer secret-token') {
          return {
            providerId: null,
            authenticated: false,
            subject: null,
            scopes: [],
          };
        }
        return {
          providerId: 'prov-authorized',
          authenticated: true,
          subject: 'oidc-client-1',
          scopes: ['wagering:read', 'wagering:write'],
        };
      },
    };

    const guardedApp = await NestFactory.create(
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
        providerIdentityPort: strictIdentityPort,
      }),
      { logger: false },
    );

    await guardedApp.listen(0, '127.0.0.1');
    const guardedUrl = await guardedApp.getUrl();

    try {
      // Health routes stay open without Authorization
      const healthRes = await fetch(`${guardedUrl}/health/live`);
      expect(healthRes.status).toBe(200);

      // Business route without token -> 401
      const unauthRes = await fetch(
        `${guardedUrl}/wallets/99999999-9999-4999-8999-999999999999`,
      );
      expect(unauthRes.status).toBe(401);

      // Token for prov-authorized targeting prov-other -> 403
      const forbiddenRes = await fetch(
        `${guardedUrl}/providers/prov-other/wagering/transactions/ext-1`,
        {
          headers: { Authorization: 'Bearer secret-token' },
        },
      );
      expect(forbiddenRes.status).toBe(403);
    } finally {
      await guardedApp.close();
    }
  });
});
