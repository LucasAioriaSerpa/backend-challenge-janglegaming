import { afterAll, beforeAll, describe, expect, it } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { MikroORM } from '@mikro-orm/postgresql';
import config from '../../mikro-orm.config';
import { DuplicateWalletError } from '../../src/application/errors/application-errors';
import { WalletBalanceChanged } from '../../src/domain/events/wallet-balance-changed.event';
import { InboxMessage } from '../../src/domain/messaging/inbox-message';
import { OutboxMessage } from '../../src/domain/messaging/outbox-message';
import { computePayloadHash } from '../../src/domain/shared/canonical-hash';
import { Money } from '../../src/domain/shared/money';
import { WagerKind } from '../../src/domain/wagering/wager-kind';
import { WagerStatus } from '../../src/domain/wagering/wager-status';
import { WagerTransaction } from '../../src/domain/wagering/wager-transaction';
import { LedgerDirection } from '../../src/domain/wallet/ledger-direction';
import { Wallet } from '../../src/domain/wallet/wallet';
import { MikroOrmTransactionRunner } from '../../src/infrastructure/persistence/mikroorm/mikroorm-transaction-runner';

describe('PostgreSQL Persistence & MikroORM Mapping Integration', () => {
  let orm: MikroORM;
  let txRunner: MikroOrmTransactionRunner;

  beforeAll(async () => {
    orm = await MikroORM.init({
      ...config,
      debug: false,
    });
    await orm.migrator.up();
    txRunner = new MikroOrmTransactionRunner(orm);
  });

  afterAll(async () => {
    await (orm as MikroORM | undefined)?.close(true);
  });

  it('persists and rehydrates Wallet with numeric(19,2) Money precision and enforces unique (player_id, currency)', async () => {
    const walletId = randomUUID();
    const openingTxId = randomUUID();
    const openingEntryId = randomUUID();
    const playerId = `player-${randomUUID()}`;
    const now = new Date('2026-11-28T14:00:00.000Z');

    const { wallet, ledgerEntry } = Wallet.open({
      id: walletId,
      playerId,
      currency: 'BRL',
      initialBalance: Money.from('12345678901234.56', 'BRL'),
      openingTransactionId: openingTxId,
      openingLedgerEntryId: openingEntryId,
      now,
    });

    const openingTx = WagerTransaction.createOpening({
      id: openingTxId,
      payloadHash: computePayloadHash({
        providerId: '__internal__',
        externalTransactionId: `opening:${walletId}`,
        playerId,
        walletId,
        roundId: `opening:${walletId}`,
        gameId: '__internal__',
        kind: WagerKind.OPENING,
        money: wallet.balance.toJSON(),
      }),
      walletId,
      playerId,
      money: wallet.balance,
      now,
    });

    await txRunner.runInTransaction(async (repos) => {
      await repos.wallets.insert(wallet);
      await repos.wagerTransactions.insertIfAbsent(openingTx);
      if (ledgerEntry) {
        await repos.ledger.append(ledgerEntry);
      }
    });

    const loaded = await txRunner.runInTransaction(async (repos) => {
      return repos.wallets.findById(walletId);
    });

    expect(loaded).not.toBeNull();
    expect(loaded?.balance.amount).toBe('12345678901234.56');
    expect(loaded?.balance.currency).toBe('BRL');
    expect(loaded?.version).toBe(1);

    const duplicate = Wallet.open({
      id: randomUUID(),
      playerId,
      currency: 'BRL',
      now,
    });

    await expect(
      txRunner.runInTransaction(async (repos) => {
        await repos.wallets.insert(duplicate.wallet);
      }),
    ).rejects.toThrow(DuplicateWalletError);
  });

  it('persists WagerTransaction, WalletLedgerEntry, InboxMessage, OutboxMessage and supports cursor pagination & SKIP LOCKED', async () => {
    const walletId = randomUUID();
    const playerId = `player-${randomUUID()}`;
    const now = new Date('2026-11-28T15:00:00.000Z');

    const { wallet } = Wallet.open({
      id: walletId,
      playerId,
      currency: 'BRL',
      now,
    });

    await txRunner.runInTransaction(async (repos) => {
      await repos.wallets.insert(wallet);
    });

    const bet1Id = randomUUID();
    const bet1ExtId = `ext-${randomUUID()}`;
    const bet1Money = Money.from('40.10', 'BRL');
    const bet1Hash = computePayloadHash({
      providerId: 'prov-int',
      externalTransactionId: bet1ExtId,
      playerId,
      walletId,
      roundId: 'round-1',
      gameId: 'slot-1',
      kind: WagerKind.BET,
      money: bet1Money.toJSON(),
    });

    // Credita primeiro para ter saldo
    const creditTxId = randomUUID();
    const creditExtId = `ext-win-${randomUUID()}`;
    const creditMoney = Money.from('100.00', 'BRL');
    const creditTx = WagerTransaction.create({
      id: creditTxId,
      providerId: 'prov-int',
      externalTransactionId: creditExtId,
      idempotencyKey: `prov-int:${creditExtId}`,
      payloadHash: computePayloadHash({
        providerId: 'prov-int',
        externalTransactionId: creditExtId,
        playerId,
        walletId,
        roundId: 'round-1',
        gameId: 'slot-1',
        kind: WagerKind.WIN,
        money: creditMoney.toJSON(),
      }),
      walletId,
      playerId,
      roundId: 'round-1',
      gameId: 'slot-1',
      kind: WagerKind.WIN,
      money: creditMoney,
      now,
    });

    const bet1Tx = WagerTransaction.create({
      id: bet1Id,
      providerId: 'prov-int',
      externalTransactionId: bet1ExtId,
      idempotencyKey: `prov-int:${bet1ExtId}`,
      payloadHash: bet1Hash,
      walletId,
      playerId,
      roundId: 'round-1',
      gameId: 'slot-1',
      kind: WagerKind.BET,
      money: bet1Money,
      now: new Date(now.getTime() + 1000),
    });

    const inbox = InboxMessage.receive({
      id: randomUUID(),
      consumerName: 'wager-worker',
      messageId: `sqs-${randomUUID()}`,
      payloadHash: bet1Hash,
      receivedAt: now,
    });

    await txRunner.runInTransaction(async (repos) => {
      const lockedWallet = await repos.wallets.findByIdForUpdate(walletId);
      expect(lockedWallet).not.toBeNull();
      if (!lockedWallet) {
        return;
      }

      const creditEntry = lockedWallet.credit({
        amount: creditMoney,
        transactionId: creditTx.id,
        ledgerEntryId: randomUUID(),
        now,
      });
      creditTx.markProcessed({
        balanceAfterSnapshot: lockedWallet.balance,
        now,
      });

      const debitEntry = lockedWallet.debit({
        amount: bet1Money,
        transactionId: bet1Tx.id,
        ledgerEntryId: randomUUID(),
        now: new Date(now.getTime() + 1000),
      });
      bet1Tx.markProcessed({
        balanceAfterSnapshot: lockedWallet.balance,
        now: new Date(now.getTime() + 1000),
      });

      await repos.wagerTransactions.insertIfAbsent(creditTx);
      await repos.wagerTransactions.insertIfAbsent(bet1Tx);
      await repos.ledger.append(creditEntry);
      await repos.ledger.append(debitEntry);
      await repos.wallets.save(lockedWallet);

      const inboxRes = await repos.inbox.insertIfAbsent(inbox);
      expect(inboxRes.inserted).toBe(true);
      inbox.markProcessed(now);
      await repos.inbox.markProcessed(inbox);

      const balanceEvent = WalletBalanceChanged.from({
        eventId: randomUUID(),
        correlationId: randomUUID(),
        occurredAt: now,
        wallet: lockedWallet,
        ledgerEntry: debitEntry,
      });
      const outboxMsg = OutboxMessage.enqueue({
        event: balanceEvent,
        now,
      });
      await repos.outbox.enqueue([outboxMsg]);
    });

    // Verifica idempotência no insertIfAbsent de wagerTransactions e inbox
    await txRunner.runInTransaction(async (repos) => {
      const duplicateTx = WagerTransaction.create({
        id: randomUUID(),
        providerId: 'prov-int',
        externalTransactionId: bet1ExtId,
        idempotencyKey: `prov-int:${bet1ExtId}`,
        payloadHash: bet1Hash,
        walletId,
        playerId,
        roundId: 'round-1',
        gameId: 'slot-1',
        kind: WagerKind.BET,
        money: bet1Money,
        now,
      });

      const txRes = await repos.wagerTransactions.insertIfAbsent(duplicateTx);
      expect(txRes.inserted).toBe(false);
      if (!txRes.inserted) {
        expect(txRes.existing.id).toBe(bet1Id);
        expect(txRes.existing.status).toBe(WagerStatus.PROCESSED);
        expect(txRes.existing.balanceAfterSnapshot?.amount).toBe('59.90');
      }

      const duplicateInbox = InboxMessage.receive({
        id: randomUUID(),
        consumerName: inbox.consumerName,
        messageId: inbox.messageId,
        payloadHash: bet1Hash,
        receivedAt: now,
      });
      const inboxRes = await repos.inbox.insertIfAbsent(duplicateInbox);
      expect(inboxRes.inserted).toBe(false);
      if (!inboxRes.inserted) {
        expect(inboxRes.existing.isProcessed()).toBe(true);
      }

      // Paginação keyset (1 por página) e soma de reconciliação
      const page1 = await repos.ledger.findByWalletIdPaginated({
        walletId,
        limit: 1,
      });
      expect(page1.entries.length).toBe(1);
      expect(page1.entries[0]?.direction).toBe(LedgerDirection.DEBIT);
      expect(page1.nextCursor).not.toBeNull();

      const page2 = await repos.ledger.findByWalletIdPaginated({
        walletId,
        cursor: page1.nextCursor ?? undefined,
        limit: 1,
      });
      expect(page2.entries.length).toBe(1);
      expect(page2.entries[0]?.direction).toBe(LedgerDirection.CREDIT);
      expect(page2.nextCursor).toBeNull();

      const summary = await repos.ledger.sumNetBalanceForWallet(walletId);
      expect(summary?.computedBalance).toBe('59.90');
      expect(summary?.entryCount).toBe(2);

      // Outbox SKIP LOCKED + markPublished
      const claimed = await repos.outbox.claimPendingBatch(
        new Date(now.getTime() + 5000),
        10,
      );
      expect(claimed.some((msg) => msg.aggregateId === walletId)).toBe(true);
      for (const msg of claimed) {
        await repos.outbox.markPublished(msg.id, now);
      }
    });
  });
});
