import { describe, expect, it } from 'bun:test';
import { WagerTransactionPendingReference } from '../../src/domain/events/wager-transaction-pending-reference.event';
import { WagerTransactionProcessed } from '../../src/domain/events/wager-transaction-processed.event';
import { WagerTransactionRejected } from '../../src/domain/events/wager-transaction-rejected.event';
import { WalletBalanceChanged } from '../../src/domain/events/wallet-balance-changed.event';
import { InboxMessage } from '../../src/domain/messaging/inbox-message';
import { OutboxMessage } from '../../src/domain/messaging/outbox-message';
import { FailureCode } from '../../src/domain/shared/failure-code';
import { Money } from '../../src/domain/shared/money';
import { WagerKind } from '../../src/domain/wagering/wager-kind';
import { WagerTransaction } from '../../src/domain/wagering/wager-transaction';
import { Wallet } from '../../src/domain/wallet/wallet';

describe('InboxMessage, OutboxMessage & IntegrationEvents', () => {
  const baseDate = new Date('2026-11-28T12:00:00.000Z');

  it('tracks InboxMessage deduplication and payload matching', () => {
    const inbox = InboxMessage.receive({
      id: 'inbox-1',
      consumerName: 'wager-worker',
      messageId: 'sqs-msg-1',
      payloadHash: 'a'.repeat(64),
      receivedAt: baseDate,
    });

    expect(inbox.isProcessed()).toBe(false);
    expect(inbox.matchesPayload('a'.repeat(64))).toBe(true);
    expect(inbox.matchesPayload('b'.repeat(64))).toBe(false);

    const processedAt = new Date('2026-11-28T12:00:01.000Z');
    inbox.markProcessed(processedAt);
    expect(inbox.isProcessed()).toBe(true);
    expect(inbox.processedAt?.toISOString()).toBe(processedAt.toISOString());
  });

  it('serializes IntegrationEvents with ISO-8601 occurredAt and plain MoneyProps', () => {
    const { wallet } = Wallet.open({
      id: 'wallet-1',
      playerId: 'player-1',
      currency: 'BRL',
      initialBalance: Money.from('100.00', 'BRL'),
      openingTransactionId: 'tx-open-1',
      openingLedgerEntryId: 'entry-open-1',
      now: baseDate,
    });

    const tx = WagerTransaction.create({
      id: 'tx-1',
      providerId: 'prov-1',
      externalTransactionId: 'ext-1',
      idempotencyKey: 'prov-1:ext-1',
      payloadHash: 'a'.repeat(64),
      walletId: wallet.id,
      playerId: wallet.playerId,
      roundId: 'round-1',
      gameId: 'game-1',
      kind: WagerKind.BET,
      money: Money.from('20.00', 'BRL'),
      now: baseDate,
    });

    const entry = wallet.debit({
      amount: tx.money,
      transactionId: tx.id,
      ledgerEntryId: 'entry-1',
      now: baseDate,
    });

    tx.markProcessed({
      balanceAfterSnapshot: wallet.balance,
      now: baseDate,
    });

    const processedEvent = WagerTransactionProcessed.from({
      eventId: 'evt-1',
      correlationId: 'corr-1',
      causationId: 'msg-1',
      occurredAt: baseDate,
      transaction: tx,
    });

    const balanceChangedEvent = WalletBalanceChanged.from({
      eventId: 'evt-2',
      correlationId: 'corr-1',
      occurredAt: baseDate,
      wallet,
      ledgerEntry: entry,
    });

    const processedJson = processedEvent.toJSON();
    expect(processedJson.occurredAt).toBe('2026-11-28T12:00:00.000Z');
    expect(processedJson.causationId).toBe('msg-1');
    expect(processedJson.data.money).toEqual({ amount: '20.00', currency: 'BRL' });
    expect(processedJson.data.money).not.toBeInstanceOf(Money);

    const balanceJson = balanceChangedEvent.toJSON();
    expect(balanceJson.data.balanceBefore).toEqual({ amount: '100.00', currency: 'BRL' });
    expect(balanceJson.data.balanceAfter).toEqual({ amount: '80.00', currency: 'BRL' });
    expect(balanceJson.data.walletVersion).toBe(2);
    expect('causationId' in balanceJson).toBe(false);

    const rejectedTx = WagerTransaction.create({
      id: 'tx-2',
      providerId: 'prov-1',
      externalTransactionId: 'ext-2',
      idempotencyKey: 'prov-1:ext-2',
      payloadHash: 'b'.repeat(64),
      walletId: wallet.id,
      playerId: wallet.playerId,
      roundId: 'round-1',
      gameId: 'game-1',
      kind: WagerKind.BET,
      money: Money.from('500.00', 'BRL'),
      now: baseDate,
    });
    rejectedTx.reject({
      failureCode: FailureCode.INSUFFICIENT_FUNDS,
      balanceAfterSnapshot: wallet.balance,
      now: baseDate,
    });

    const rejectedEvent = WagerTransactionRejected.from({
      eventId: 'evt-3',
      correlationId: 'corr-2',
      occurredAt: baseDate,
      transaction: rejectedTx,
      failureCode: FailureCode.INSUFFICIENT_FUNDS,
    });
    expect(rejectedEvent.toJSON().data.failureCode).toBe(FailureCode.INSUFFICIENT_FUNDS);

    const pendingTx = WagerTransaction.create({
      id: 'tx-3',
      providerId: 'prov-1',
      externalTransactionId: 'ext-3',
      idempotencyKey: 'prov-1:ext-3',
      payloadHash: 'c'.repeat(64),
      walletId: wallet.id,
      playerId: wallet.playerId,
      roundId: 'round-1',
      gameId: 'game-1',
      kind: WagerKind.REFUND,
      money: Money.from('20.00', 'BRL'),
      referenceExternalTransactionId: 'ext-missing',
      now: baseDate,
    });
    pendingTx.markPendingReference({
      now: baseDate,
      nextAttemptAt: new Date(baseDate.getTime() + 5000),
      expiresAt: new Date(baseDate.getTime() + 86_400_000),
    });

    const pendingEvent = WagerTransactionPendingReference.from({
      eventId: 'evt-4',
      correlationId: 'corr-3',
      occurredAt: baseDate,
      transaction: pendingTx,
    });
    expect(pendingEvent.toJSON().data.referenceExternalTransactionId).toBe('ext-missing');
  });

  it('schedules OutboxMessage retries with exponential backoff and jitter, then marks published', () => {
    const { wallet } = Wallet.open({
      id: 'wallet-1',
      playerId: 'player-1',
      currency: 'BRL',
      now: baseDate,
    });

    const tx = WagerTransaction.create({
      id: 'tx-loss',
      providerId: 'prov-1',
      externalTransactionId: 'ext-loss',
      idempotencyKey: 'prov-1:ext-loss',
      payloadHash: 'd'.repeat(64),
      walletId: wallet.id,
      playerId: wallet.playerId,
      roundId: 'round-1',
      gameId: 'game-1',
      kind: WagerKind.LOSS,
      money: Money.zero('BRL'),
      now: baseDate,
    });
    tx.markProcessed({ balanceAfterSnapshot: wallet.balance, now: baseDate });

    const evt = WagerTransactionProcessed.from({
      eventId: 'evt-out-1',
      correlationId: 'corr-out-1',
      occurredAt: baseDate,
      transaction: tx,
    });

    const outbox = OutboxMessage.enqueue({ event: evt, now: baseDate });
    expect(outbox.isPending()).toBe(true);
    expect(outbox.isDue(baseDate)).toBe(true);

    // attempt 0 -> cap = 500ms, random = 1 -> delay = 500ms
    outbox.scheduleRetry(baseDate, () => 1);
    expect(outbox.attempts).toBe(1);
    expect(outbox.nextAttemptAt.getTime()).toBe(baseDate.getTime() + 500);
    expect(outbox.isDue(baseDate)).toBe(false);

    // attempt 1 -> cap = 1000ms, random = 0 -> delay = 500ms
    const t1 = outbox.nextAttemptAt;
    outbox.scheduleRetry(t1, () => 0);
    expect(outbox.attempts).toBe(2);
    expect(outbox.nextAttemptAt.getTime()).toBe(t1.getTime() + 500);

    outbox.markPublished(new Date(t1.getTime() + 600));
    expect(outbox.isPending()).toBe(false);
    expect(outbox.isDue(new Date(t1.getTime() + 1000))).toBe(false);
  });
});
