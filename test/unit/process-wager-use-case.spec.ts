import { describe, expect, it } from 'bun:test';
import {
  DuplicateWalletError,
  IdempotencyConflictError,
  ResourceNotFoundError,
} from '../../src/application/errors/application-errors';
import type { Clock } from '../../src/application/ports/clock.port';
import type { IdGenerator } from '../../src/application/ports/id-generator.port';
import type { InboxRepository, InsertInboxResult } from '../../src/application/ports/inbox.repository';
import type {
  LedgerCursor,
  LedgerPage,
  LedgerRepository,
  WalletLedgerSummary,
} from '../../src/application/ports/ledger.repository';
import type { OutboxLagMetrics, OutboxRepository } from '../../src/application/ports/outbox.repository';
import type {
  TransactionalRepositories,
  TransactionRunner,
} from '../../src/application/ports/transaction-runner.port';
import type {
  InsertWagerTransactionResult,
  WagerTransactionRepository,
} from '../../src/application/ports/wager-transaction.repository';
import type { WalletRepository } from '../../src/application/ports/wallet.repository';
import { CreateWalletUseCase } from '../../src/application/use-cases/create-wallet.use-case';
import { ProcessWagerTransactionUseCase } from '../../src/application/use-cases/process-wager-transaction.use-case';
import { ReprocessPendingReferenceUseCase } from '../../src/application/use-cases/reprocess-pending-reference.use-case';
import { InboxMessage } from '../../src/domain/messaging/inbox-message';
import { OutboxMessage } from '../../src/domain/messaging/outbox-message';
import { computePayloadHash } from '../../src/domain/shared/canonical-hash';
import { FailureCode } from '../../src/domain/shared/failure-code';
import { Money } from '../../src/domain/shared/money';
import { WagerKind } from '../../src/domain/wagering/wager-kind';
import { WagerStatus } from '../../src/domain/wagering/wager-status';
import { WagerTransaction } from '../../src/domain/wagering/wager-transaction';
import { LedgerDirection } from '../../src/domain/wallet/ledger-direction';
import { Wallet } from '../../src/domain/wallet/wallet';
import { WalletLedgerEntry } from '../../src/domain/wallet/wallet-ledger-entry';

class MutableClock implements Clock {
  private current: Date;

  public constructor(initial: Date) {
    this.current = new Date(initial.getTime());
  }

  public now(): Date {
    return new Date(this.current.getTime());
  }

  public advanceMs(ms: number): void {
    this.current = new Date(this.current.getTime() + ms);
  }
}

class SequentialIdGenerator implements IdGenerator {
  private counter = 0;

  public nextId(): string {
    this.counter += 1;
    const suffix = String(this.counter).padStart(12, '0');
    return `00000000-0000-4000-8000-${suffix}`;
  }
}

interface InMemoryState {
  wallets: Map<string, Wallet>;
  transactions: Map<string, WagerTransaction>;
  ledgerEntries: WalletLedgerEntry[];
  inbox: Map<string, InboxMessage>;
  outbox: OutboxMessage[];
}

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

function cloneInbox(msg: InboxMessage): InboxMessage {
  return InboxMessage.rehydrate({
    id: msg.id,
    consumerName: msg.consumerName,
    messageId: msg.messageId,
    payloadHash: msg.payloadHash,
    receivedAt: msg.receivedAt,
    processedAt: msg.processedAt,
  });
}

function cloneOutbox(msg: OutboxMessage): OutboxMessage {
  return OutboxMessage.rehydrate({
    id: msg.id,
    aggregateId: msg.aggregateId,
    eventType: msg.eventType,
    payload: structuredClone(msg.payload),
    occurredAt: msg.occurredAt,
    attempts: msg.attempts,
    nextAttemptAt: msg.nextAttemptAt,
    publishedAt: msg.publishedAt,
  });
}

class InMemoryTransactionRunner implements TransactionRunner {
  public readonly state: InMemoryState = {
    wallets: new Map(),
    transactions: new Map(),
    ledgerEntries: [],
    inbox: new Map(),
    outbox: [],
  };

  public async runInTransaction<T>(
    work: (repos: TransactionalRepositories) => Promise<T>,
  ): Promise<T> {
    const draft: InMemoryState = {
      wallets: new Map([...this.state.wallets.entries()].map(([k, v]) => [k, cloneWallet(v)])),
      transactions: new Map(
        [...this.state.transactions.entries()].map(([k, v]) => [k, cloneTx(v)]),
      ),
      ledgerEntries: [...this.state.ledgerEntries],
      inbox: new Map([...this.state.inbox.entries()].map(([k, v]) => [k, cloneInbox(v)])),
      outbox: this.state.outbox.map(cloneOutbox),
    };

    const wallets: WalletRepository = {
      insert: async (wallet) => {
        for (const existing of draft.wallets.values()) {
          if (existing.playerId === wallet.playerId && existing.currency === wallet.currency) {
            throw new DuplicateWalletError(wallet.playerId, wallet.currency);
          }
        }
        draft.wallets.set(wallet.id, cloneWallet(wallet));
      },
      findById: async (id) => {
        const w = draft.wallets.get(id);
        return w ? cloneWallet(w) : null;
      },
      findByIdForUpdate: async (id) => {
        const w = draft.wallets.get(id);
        return w ? cloneWallet(w) : null;
      },
      findByPlayerAndCurrency: async (playerId, currency) => {
        for (const w of draft.wallets.values()) {
          if (w.playerId === playerId && w.currency === currency) {
            return cloneWallet(w);
          }
        }
        return null;
      },
      save: async (wallet) => {
        draft.wallets.set(wallet.id, cloneWallet(wallet));
      },
    };

    const wagerTransactions: WagerTransactionRepository = {
      insertIfAbsent: async (transaction): Promise<InsertWagerTransactionResult> => {
        if (!draft.wallets.has(transaction.walletId)) {
          throw new ResourceNotFoundError('Wallet', transaction.walletId);
        }

        let byKey: WagerTransaction | null = null;
        let byProvExt: WagerTransaction | null = null;

        for (const existing of draft.transactions.values()) {
          if (existing.idempotencyKey === transaction.idempotencyKey) {
            byKey = existing;
          }
          if (
            existing.providerId === transaction.providerId &&
            existing.externalTransactionId === transaction.externalTransactionId
          ) {
            byProvExt = existing;
          }
        }

        if (byKey && byProvExt && byKey.id !== byProvExt.id) {
          throw new IdempotencyConflictError('Idempotency key collides across multiple records');
        }

        const existing = byKey ?? byProvExt;
        if (existing) {
          if (
            existing.idempotencyKey !== transaction.idempotencyKey ||
            existing.providerId !== transaction.providerId ||
            existing.externalTransactionId !== transaction.externalTransactionId
          ) {
            throw new IdempotencyConflictError(
              'Idempotency key or provider externalTransactionId conflicts',
            );
          }
          return { inserted: false, existing: cloneTx(existing) };
        }

        draft.transactions.set(transaction.id, cloneTx(transaction));
        return { inserted: true, transaction };
      },
      findById: async (id) => {
        const tx = draft.transactions.get(id);
        return tx ? cloneTx(tx) : null;
      },
      findByIdForUpdate: async (id) => {
        const tx = draft.transactions.get(id);
        return tx ? cloneTx(tx) : null;
      },
      findByProviderExternalId: async (providerId, externalTransactionId) => {
        for (const tx of draft.transactions.values()) {
          if (tx.providerId === providerId && tx.externalTransactionId === externalTransactionId) {
            return cloneTx(tx);
          }
        }
        return null;
      },
      findByIdempotencyKey: async (idempotencyKey) => {
        for (const tx of draft.transactions.values()) {
          if (tx.idempotencyKey === idempotencyKey) {
            return cloneTx(tx);
          }
        }
        return null;
      },
      findProcessedReversal: async (referenceTransactionId, kind) => {
        for (const tx of draft.transactions.values()) {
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
      findPendingReferenceCandidates: async (now, limit) => {
        return [...draft.transactions.values()]
          .filter(
            (tx) =>
              tx.status === WagerStatus.PENDING_REFERENCE &&
              tx.nextAttemptAt !== null &&
              tx.nextAttemptAt.getTime() <= now.getTime(),
          )
          .sort((a, b) => (a.nextAttemptAt?.getTime() ?? 0) - (b.nextAttemptAt?.getTime() ?? 0))
          .slice(0, limit)
          .map((tx) => tx.id);
      },
      save: async (transaction) => {
        draft.transactions.set(transaction.id, cloneTx(transaction));
      },
    };

    const ledger: LedgerRepository = {
      append: async (entry) => {
        draft.ledgerEntries.push(entry);
      },
      findByWalletIdPaginated: async (params: {
        readonly walletId: string;
        readonly cursor?: LedgerCursor | undefined;
        readonly limit: number;
      }): Promise<LedgerPage> => {
        const entries = draft.ledgerEntries
          .filter((e) => e.walletId === params.walletId)
          .slice(0, params.limit);
        return { entries, nextCursor: null };
      },
      sumNetBalanceForWallet: async (walletId): Promise<WalletLedgerSummary | null> => {
        const entries = draft.ledgerEntries.filter((e) => e.walletId === walletId);
        const first = entries[0];
        if (!first) {
          return null;
        }
        let sum = Money.zero(first.money.currency);
        for (const e of entries) {
          sum = e.direction === LedgerDirection.CREDIT ? sum.add(e.money) : sum.subtract(e.money);
        }
        return {
          currency: first.money.currency,
          computedBalance: sum.amount,
          entryCount: entries.length,
        };
      },
    };

    const inbox: InboxRepository = {
      insertIfAbsent: async (message): Promise<InsertInboxResult> => {
        const key = `${message.consumerName}::${message.messageId}`;
        const existing = draft.inbox.get(key);
        if (existing) {
          return { inserted: false, existing: cloneInbox(existing) };
        }
        draft.inbox.set(key, cloneInbox(message));
        return { inserted: true, message };
      },
      markProcessed: async (message) => {
        const key = `${message.consumerName}::${message.messageId}`;
        draft.inbox.set(key, cloneInbox(message));
      },
    };

    const outbox: OutboxRepository = {
      enqueue: async (messages) => {
        for (const msg of messages) {
          draft.outbox.push(cloneOutbox(msg));
        }
      },
      claimPendingBatch: async (now, limit) => {
        return draft.outbox.filter((m) => m.isDue(now)).slice(0, limit).map(cloneOutbox);
      },
      markPublished: async (id, publishedAt) => {
        const found = draft.outbox.find((m) => m.id === id);
        if (found) {
          found.markPublished(publishedAt);
        }
      },
      scheduleRetry: async () => {},
      getLagMetrics: async (): Promise<OutboxLagMetrics> => ({
        pendingCount: draft.outbox.filter((m) => m.isPending()).length,
        oldestLagSeconds: 0,
      }),
    };

    const result = await work({ wallets, wagerTransactions, ledger, inbox, outbox });
    this.state.wallets = draft.wallets;
    this.state.transactions = draft.transactions;
    this.state.ledgerEntries = draft.ledgerEntries;
    this.state.inbox = draft.inbox;
    this.state.outbox = draft.outbox;
    return result;
  }
}

describe('Application Use Cases (Etapa 4 Unit Tests)', () => {
  it('CreateWallet opens positive balance with OPENING tx + ledger + outbox and rejects duplicates', async () => {
    const runner = new InMemoryTransactionRunner();
    const clock = new MutableClock(new Date('2026-11-28T16:00:00.000Z'));
    const ids = new SequentialIdGenerator();
    const createWallet = new CreateWalletUseCase(runner, clock, ids);

    const created = await createWallet.execute({
      playerId: 'player-1',
      currency: 'BRL',
      initialBalance: '100.00',
    });

    expect(created.balance).toEqual({ amount: '100.00', currency: 'BRL' });
    expect(created.version).toBe(1);
    expect(runner.state.ledgerEntries.length).toBe(1);
    expect(runner.state.transactions.size).toBe(1);
    expect(runner.state.outbox.map((m) => m.eventType)).toEqual([
      'wagering.transaction.processed',
      'wallet.balance.changed',
    ]);

    const zeroWallet = await createWallet.execute({
      playerId: 'player-2',
      currency: 'USD',
    });
    expect(zeroWallet.balance).toEqual({ amount: '0.00', currency: 'USD' });
    expect(runner.state.ledgerEntries.length).toBe(1);

    await expect(
      createWallet.execute({ playerId: 'player-1', currency: 'BRL' }),
    ).rejects.toThrow(DuplicateWalletError);
  });

  it('handles BET, WIN, LOSS, replay snapshot preservation, conflict, and missing wallet', async () => {
    const runner = new InMemoryTransactionRunner();
    const clock = new MutableClock(new Date('2026-11-28T16:00:00.000Z'));
    const ids = new SequentialIdGenerator();
    const createWallet = new CreateWalletUseCase(runner, clock, ids);
    const processTx = new ProcessWagerTransactionUseCase(runner, clock, ids);

    const wallet = await createWallet.execute({
      playerId: 'player-1',
      currency: 'BRL',
      initialBalance: '100.00',
    });

    // BET 80.00 -> balance 20.00
    const betRes = await processTx.execute({
      providerId: 'prov-1',
      externalTransactionId: 'bet-1',
      idempotencyKey: 'prov-1:bet-1',
      playerId: 'player-1',
      walletId: wallet.id,
      roundId: 'round-1',
      gameId: 'slot-1',
      kind: WagerKind.BET,
      money: { amount: '80.00', currency: 'BRL' },
      correlationId: 'corr-1',
    });
    expect(betRes.outcome).toBe('processed');
    if (betRes.outcome === 'processed') {
      expect(betRes.balance.amount).toBe('20.00');
    }

    // LOSS -> processed, balance stays 20.00, wallet version stays 2, NO WalletBalanceChanged
    const outboxBeforeLoss = runner.state.outbox.length;
    const lossRes = await processTx.execute({
      providerId: 'prov-1',
      externalTransactionId: 'loss-1',
      idempotencyKey: 'prov-1:loss-1',
      playerId: 'player-1',
      walletId: wallet.id,
      roundId: 'round-1',
      gameId: 'slot-1',
      kind: WagerKind.LOSS,
      money: { amount: '0.00', currency: 'BRL' },
      correlationId: 'corr-2',
    });
    expect(lossRes.outcome).toBe('processed');
    expect(runner.state.wallets.get(wallet.id)?.version).toBe(2);
    const lossEvents = runner.state.outbox.slice(outboxBeforeLoss);
    expect(lossEvents.map((e) => e.eventType)).toEqual(['wagering.transaction.processed']);

    // WIN 50.00 -> balance becomes 70.00
    const winRes = await processTx.execute({
      providerId: 'prov-1',
      externalTransactionId: 'win-1',
      idempotencyKey: 'prov-1:win-1',
      playerId: 'player-1',
      walletId: wallet.id,
      roundId: 'round-1',
      gameId: 'slot-1',
      kind: WagerKind.WIN,
      money: { amount: '50.00', currency: 'BRL' },
      referenceExternalTransactionId: 'bet-1',
      correlationId: 'corr-3',
    });
    expect(winRes.outcome).toBe('processed');
    if (winRes.outcome === 'processed') {
      expect(winRes.balance.amount).toBe('70.00');
    }

    // Replay BET -> MUST return original snapshot 20.00 even though wallet is now 70.00
    const replayRes = await processTx.execute({
      providerId: 'prov-1',
      externalTransactionId: 'bet-1',
      idempotencyKey: 'prov-1:bet-1',
      playerId: 'player-1',
      walletId: wallet.id,
      roundId: 'round-1',
      gameId: 'slot-1',
      kind: WagerKind.BET,
      money: { amount: '80.00', currency: 'BRL' },
      correlationId: 'corr-1b',
    });
    expect(replayRes.outcome).toBe('replay');
    if (replayRes.outcome === 'replay') {
      expect(replayRes.idempotentReplay).toBe(true);
      expect(replayRes.status).toBe(WagerStatus.PROCESSED);
      expect(replayRes.balance?.amount).toBe('20.00');
    }

    // Divergent payload with same idempotencyKey -> conflict
    const conflictRes = await processTx.execute({
      providerId: 'prov-1',
      externalTransactionId: 'bet-1',
      idempotencyKey: 'prov-1:bet-1',
      playerId: 'player-1',
      walletId: wallet.id,
      roundId: 'round-1',
      gameId: 'slot-1',
      kind: WagerKind.BET,
      money: { amount: '85.00', currency: 'BRL' },
      correlationId: 'corr-1c',
    });
    expect(conflictRes.outcome).toBe('conflict');

    // Missing wallet -> rejected WALLET_NOT_FOUND
    const missingWalletRes = await processTx.execute({
      providerId: 'prov-1',
      externalTransactionId: 'bet-missing-wallet',
      idempotencyKey: 'prov-1:bet-missing-wallet',
      playerId: 'player-1',
      walletId: '99999999-9999-4999-8999-999999999999',
      roundId: 'round-x',
      gameId: 'slot-1',
      kind: WagerKind.BET,
      money: { amount: '10.00', currency: 'BRL' },
      correlationId: 'corr-4',
    });
    expect(missingWalletRes.outcome).toBe('rejected');
    if (missingWalletRes.outcome === 'rejected') {
      expect(missingWalletRes.failureCode).toBe(FailureCode.WALLET_NOT_FOUND);
    }
  });

  it('supports inboxContext deduplication in the same transaction', async () => {
    const runner = new InMemoryTransactionRunner();
    const clock = new MutableClock(new Date('2026-11-28T16:00:00.000Z'));
    const ids = new SequentialIdGenerator();
    const createWallet = new CreateWalletUseCase(runner, clock, ids);
    const processTx = new ProcessWagerTransactionUseCase(runner, clock, ids);

    const wallet = await createWallet.execute({
      playerId: 'player-inbox',
      currency: 'BRL',
      initialBalance: '50.00',
    });

    const msgHash = computePayloadHash({
      providerId: 'prov-1',
      externalTransactionId: 'bet-inbox-1',
      playerId: 'player-inbox',
      walletId: wallet.id,
      roundId: 'r-inbox',
      gameId: 'slot-1',
      kind: WagerKind.BET,
      money: { amount: '15.00', currency: 'BRL' },
    });

    const first = await processTx.execute({
      providerId: 'prov-1',
      externalTransactionId: 'bet-inbox-1',
      idempotencyKey: 'prov-1:bet-inbox-1',
      playerId: 'player-inbox',
      walletId: wallet.id,
      roundId: 'r-inbox',
      gameId: 'slot-1',
      kind: WagerKind.BET,
      money: { amount: '15.00', currency: 'BRL' },
      correlationId: 'corr-inb-1',
      inboxContext: {
        consumerName: 'wager-sqs',
        messageId: 'sqs-msg-1',
        payloadHash: msgHash,
      },
    });
    expect(first.outcome).toBe('processed');

    const redelivery = await processTx.execute({
      providerId: 'prov-1',
      externalTransactionId: 'bet-inbox-1',
      idempotencyKey: 'prov-1:bet-inbox-1',
      playerId: 'player-inbox',
      walletId: wallet.id,
      roundId: 'r-inbox',
      gameId: 'slot-1',
      kind: WagerKind.BET,
      money: { amount: '15.00', currency: 'BRL' },
      correlationId: 'corr-inb-1',
      inboxContext: {
        consumerName: 'wager-sqs',
        messageId: 'sqs-msg-1',
        payloadHash: msgHash,
      },
    });
    expect(redelivery.outcome).toBe('replay');
    if (redelivery.outcome === 'replay') {
      expect(redelivery.balance?.amount).toBe('35.00');
    }
  });

  it('queues PENDING_REFERENCE when reference is absent and resolves or expires via ReprocessPendingReferenceUseCase', async () => {
    const runner = new InMemoryTransactionRunner();
    const clock = new MutableClock(new Date('2026-11-28T16:00:00.000Z'));
    const ids = new SequentialIdGenerator();
    const createWallet = new CreateWalletUseCase(runner, clock, ids);
    const processTx = new ProcessWagerTransactionUseCase(runner, clock, ids);
    const reprocess = new ReprocessPendingReferenceUseCase(runner, clock, ids);

    const wallet = await createWallet.execute({
      playerId: 'player-oo',
      currency: 'BRL',
      initialBalance: '100.00',
    });

    // REFUND arrives before BET
    const pendingRefund = await processTx.execute({
      providerId: 'prov-1',
      externalTransactionId: 'refund-before-bet',
      idempotencyKey: 'prov-1:refund-before-bet',
      playerId: 'player-oo',
      walletId: wallet.id,
      roundId: 'round-oo',
      gameId: 'slot-1',
      kind: WagerKind.REFUND,
      money: { amount: '25.00', currency: 'BRL' },
      referenceExternalTransactionId: 'bet-delayed',
      correlationId: 'corr-oo-1',
    });
    expect(pendingRefund.outcome).toBe('pendingReference');

    // Also enqueue a REFUND whose reference NEVER arrives
    const doomedRefund = await processTx.execute({
      providerId: 'prov-1',
      externalTransactionId: 'refund-never',
      idempotencyKey: 'prov-1:refund-never',
      playerId: 'player-oo',
      walletId: wallet.id,
      roundId: 'round-never',
      gameId: 'slot-1',
      kind: WagerKind.REFUND,
      money: { amount: '10.00', currency: 'BRL' },
      referenceExternalTransactionId: 'bet-missing-forever',
      correlationId: 'corr-oo-2',
    });
    expect(doomedRefund.outcome).toBe('pendingReference');

    // Delayed BET arrives
    clock.advanceMs(2_000);
    await processTx.execute({
      providerId: 'prov-1',
      externalTransactionId: 'bet-delayed',
      idempotencyKey: 'prov-1:bet-delayed',
      playerId: 'player-oo',
      walletId: wallet.id,
      roundId: 'round-oo',
      gameId: 'slot-1',
      kind: WagerKind.BET,
      money: { amount: '25.00', currency: 'BRL' },
      correlationId: 'corr-oo-3',
    });

    // Advance past initial 5s backoff -> 1st reprocess resolves refund-before-bet and reschedules refund-never
    clock.advanceMs(5_000);
    const firstBatch = await reprocess.execute({ maxAttempts: 8, ttlHours: 24 });
    expect(firstBatch).toEqual({
      scanned: 2,
      processed: 1,
      rejected: 0,
      rescheduled: 1,
      skipped: 0,
    });
    expect(runner.state.wallets.get(wallet.id)?.balance.amount).toBe('100.00');

    // Advance past 24h TTL -> doomedRefund expires and gets REJECTED with REFERENCE_NOT_FOUND
    clock.advanceMs(24 * 60 * 60 * 1_000);
    const expiredBatch = await reprocess.execute({ maxAttempts: 8, ttlHours: 24 });
    expect(expiredBatch).toEqual({
      scanned: 1,
      processed: 0,
      rejected: 1,
      rescheduled: 0,
      skipped: 0,
    });

    if (doomedRefund.outcome === 'pendingReference') {
      const doomedTx = runner.state.transactions.get(doomedRefund.transactionId);
      expect(doomedTx?.status).toBe(WagerStatus.REJECTED);
      expect(doomedTx?.failureCode).toBe(FailureCode.REFERENCE_NOT_FOUND);
    }
  });
});
