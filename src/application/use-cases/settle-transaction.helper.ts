import { WagerTransactionPendingReference } from '../../domain/events/wager-transaction-pending-reference.event';
import { WagerTransactionProcessed } from '../../domain/events/wager-transaction-processed.event';
import { WagerTransactionRejected } from '../../domain/events/wager-transaction-rejected.event';
import { WalletBalanceChanged } from '../../domain/events/wallet-balance-changed.event';
import { OutboxMessage } from '../../domain/messaging/outbox-message';
import { InsufficientFundsError } from '../../domain/shared/domain-error';
import { FailureCode } from '../../domain/shared/failure-code';
import { WagerKind } from '../../domain/wagering/wager-kind';
import { WagerStatus } from '../../domain/wagering/wager-status';
import type { WagerTransaction } from '../../domain/wagering/wager-transaction';
import { LedgerDirection } from '../../domain/wallet/ledger-direction';
import type { Wallet } from '../../domain/wallet/wallet';
import type { ProcessWagerTransactionResult } from '../dtos/wager-transaction.dto';
import type { IdGenerator } from '../ports/id-generator.port';
import type { TransactionalRepositories } from '../ports/transaction-runner.port';

export const DEFAULT_PENDING_REFERENCE_MAX_ATTEMPTS = 8;
export const DEFAULT_PENDING_REFERENCE_TTL_HOURS = 24;

const PENDING_REFERENCE_BASE_DELAY_MS = 5_000;
const PENDING_REFERENCE_MAX_DELAY_MS = 3_600_000;

export function computeNextPendingReferenceAttemptAt(
  now: Date,
  attemptNumber: number,
  baseDelayMs: number = PENDING_REFERENCE_BASE_DELAY_MS,
): Date {
  const exponent = Math.max(0, Math.min(attemptNumber, 16));
  const delayMs = Math.min(
    PENDING_REFERENCE_MAX_DELAY_MS,
    baseDelayMs * 2 ** exponent,
  );
  return new Date(now.getTime() + delayMs);
}

export type SettlementOutcome =
  | Extract<
      ProcessWagerTransactionResult,
      { readonly outcome: 'processed' | 'rejected' | 'pendingReference' }
    >
  | {
      readonly outcome: 'rescheduled';
      readonly transactionId: string;
    };

export interface SettleTransactionParams {
  readonly repos: TransactionalRepositories;
  readonly idGenerator: IdGenerator;
  readonly wallet: Wallet;
  readonly transaction: WagerTransaction;
  readonly now: Date;
  readonly correlationId: string;
  readonly causationId?: string | undefined;
  readonly mode: 'initial' | 'retry';
  readonly maxAttempts?: number | undefined;
  readonly ttlHours?: number | undefined;
  readonly baseDelayMs?: number | undefined;
}

async function rejectWithEvent(params: {
  readonly repos: TransactionalRepositories;
  readonly idGenerator: IdGenerator;
  readonly transaction: WagerTransaction;
  readonly wallet: Wallet;
  readonly failureCode: FailureCode;
  readonly now: Date;
  readonly correlationId: string;
  readonly causationId?: string | undefined;
  readonly referenceTransactionId?: string | undefined;
}): Promise<Extract<ProcessWagerTransactionResult, { readonly outcome: 'rejected' }>> {
  const {
    repos,
    idGenerator,
    transaction,
    wallet,
    failureCode,
    now,
    correlationId,
    causationId,
    referenceTransactionId,
  } = params;

  transaction.reject({
    failureCode,
    balanceAfterSnapshot: wallet.balance,
    now,
    referenceTransactionId,
  });

  await repos.wagerTransactions.save(transaction);

  const rejectedEvent = WagerTransactionRejected.from({
    eventId: idGenerator.nextId(),
    correlationId,
    causationId,
    occurredAt: now,
    transaction,
    failureCode,
  });

  await repos.outbox.enqueue([OutboxMessage.enqueue({ event: rejectedEvent, now })]);

  return {
    outcome: 'rejected',
    transactionId: transaction.id,
    status: WagerStatus.REJECTED,
    failureCode,
    balance: wallet.balance.toJSON(),
    referenceTransactionId: transaction.referenceTransactionId,
    idempotentReplay: false,
  };
}

export async function settleTransactionAgainstWallet(
  params: SettleTransactionParams,
): Promise<SettlementOutcome> {
  const { repos, idGenerator, wallet, transaction, now, correlationId, causationId, mode } = params;
  const maxAttempts = params.maxAttempts ?? DEFAULT_PENDING_REFERENCE_MAX_ATTEMPTS;
  const ttlHours = params.ttlHours ?? DEFAULT_PENDING_REFERENCE_TTL_HOURS;
  const baseDelayMs = params.baseDelayMs ?? PENDING_REFERENCE_BASE_DELAY_MS;
  const ttlMs = ttlHours * 60 * 60 * 1_000;

  if (wallet.playerId !== transaction.playerId) {
    return rejectWithEvent({
      repos,
      idGenerator,
      transaction,
      wallet,
      failureCode: FailureCode.PLAYER_MISMATCH,
      now,
      correlationId,
      causationId,
    });
  }

  if (wallet.currency !== transaction.money.currency) {
    return rejectWithEvent({
      repos,
      idGenerator,
      transaction,
      wallet,
      failureCode: FailureCode.CURRENCY_MISMATCH,
      now,
      correlationId,
      causationId,
    });
  }

  let resolvedReference: WagerTransaction | undefined;
  const shouldLookupReference =
    transaction.requiresReference() ||
    (transaction.kind === WagerKind.WIN && transaction.referenceExternalTransactionId !== null);

  if (shouldLookupReference) {
    const refExternalId = transaction.referenceExternalTransactionId;
    if (!refExternalId) {
      return rejectWithEvent({
        repos,
        idGenerator,
        transaction,
        wallet,
        failureCode: FailureCode.REFERENCE_NOT_FOUND,
        now,
        correlationId,
        causationId,
      });
    }

    const candidateRef = await repos.wagerTransactions.findByProviderExternalId(
      transaction.providerId,
      refExternalId,
    );

    if (candidateRef !== null && candidateRef.id === transaction.id) {
      return rejectWithEvent({
        repos,
        idGenerator,
        transaction,
        wallet,
        failureCode: FailureCode.REFERENCE_MISMATCH,
        now,
        correlationId,
        causationId,
      });
    }

    if (candidateRef === null || !candidateRef.isTerminal()) {
      if (mode === 'initial') {
        const nextAttemptAt = computeNextPendingReferenceAttemptAt(now, 0, baseDelayMs);
        const expiresAt = new Date(now.getTime() + ttlMs);

        transaction.markPendingReference({
          now,
          nextAttemptAt,
          expiresAt,
        });
        await repos.wagerTransactions.save(transaction);

        const pendingEvent = WagerTransactionPendingReference.from({
          eventId: idGenerator.nextId(),
          correlationId,
          causationId,
          occurredAt: now,
          transaction,
        });
        await repos.outbox.enqueue([OutboxMessage.enqueue({ event: pendingEvent, now })]);

        return {
          outcome: 'pendingReference',
          transactionId: transaction.id,
          status: WagerStatus.PENDING_REFERENCE,
          referenceExternalTransactionId: transaction.referenceExternalTransactionId,
          idempotentReplay: false,
        };
      }

      const isExpired =
        transaction.expiresAt !== null && now.getTime() >= transaction.expiresAt.getTime();
      const attemptsExhausted = transaction.attempts + 1 >= maxAttempts;

      if (isExpired || attemptsExhausted) {
        return rejectWithEvent({
          repos,
          idGenerator,
          transaction,
          wallet,
          failureCode: FailureCode.REFERENCE_NOT_FOUND,
          now,
          correlationId,
          causationId,
        });
      }

      const nextAttemptNumber = transaction.attempts + 1;
      const computedNext = computeNextPendingReferenceAttemptAt(
        now,
        nextAttemptNumber,
        baseDelayMs,
      );
      const cappedNext =
        transaction.expiresAt !== null && computedNext.getTime() > transaction.expiresAt.getTime()
          ? transaction.expiresAt
          : computedNext;

      transaction.scheduleNextReferenceAttempt({ nextAttemptAt: cappedNext });
      await repos.wagerTransactions.save(transaction);

      return {
        outcome: 'rescheduled',
        transactionId: transaction.id,
      };
    }

    const refValidationFailure = transaction.validateReference(candidateRef);
    if (refValidationFailure !== null) {
      return rejectWithEvent({
        repos,
        idGenerator,
        transaction,
        wallet,
        failureCode: refValidationFailure,
        now,
        correlationId,
        causationId,
        referenceTransactionId: candidateRef.id,
      });
    }

    if (transaction.kind === WagerKind.REFUND || transaction.kind === WagerKind.ROLLBACK) {
      const existingReversal = await repos.wagerTransactions.findProcessedReversal(
        candidateRef.id,
        transaction.kind,
      );

      if (existingReversal !== null && existingReversal.id !== transaction.id) {
        return rejectWithEvent({
          repos,
          idGenerator,
          transaction,
          wallet,
          failureCode: FailureCode.ALREADY_REVERSED,
          now,
          correlationId,
          causationId,
          referenceTransactionId: candidateRef.id,
        });
      }
    }

    resolvedReference = candidateRef;
  }

  const direction = transaction.ledgerDirectionFor(resolvedReference);

  if (direction === null) {
    transaction.markProcessed({
      balanceAfterSnapshot: wallet.balance,
      now,
    });
    await repos.wagerTransactions.save(transaction);

    const processedEvent = WagerTransactionProcessed.from({
      eventId: idGenerator.nextId(),
      correlationId,
      causationId,
      occurredAt: now,
      transaction,
    });

    await repos.outbox.enqueue([OutboxMessage.enqueue({ event: processedEvent, now })]);

    return {
      outcome: 'processed',
      transactionId: transaction.id,
      status: WagerStatus.PROCESSED,
      balance: wallet.balance.toJSON(),
      referenceTransactionId: null,
      idempotentReplay: false,
    };
  }

  let ledgerEntry;
  if (direction === LedgerDirection.DEBIT) {
    const insufficientCode =
      transaction.kind === WagerKind.ROLLBACK
        ? FailureCode.REVERSAL_WOULD_OVERDRAW
        : FailureCode.INSUFFICIENT_FUNDS;

    try {
      ledgerEntry = wallet.debit({
        amount: transaction.money,
        transactionId: transaction.id,
        ledgerEntryId: idGenerator.nextId(),
        now,
        insufficientFundsCode: insufficientCode,
      });
    } catch (error: unknown) {
      if (error instanceof InsufficientFundsError) {
        return rejectWithEvent({
          repos,
          idGenerator,
          transaction,
          wallet,
          failureCode: insufficientCode,
          now,
          correlationId,
          causationId,
          referenceTransactionId: resolvedReference?.id,
        });
      }
      throw error;
    }
  } else {
    ledgerEntry = wallet.credit({
      amount: transaction.money,
      transactionId: transaction.id,
      ledgerEntryId: idGenerator.nextId(),
      now,
    });
  }

  transaction.markProcessed({
    balanceAfterSnapshot: wallet.balance,
    now,
    referenceTransactionId: resolvedReference?.id,
  });

  await repos.wallets.save(wallet);
  await repos.wagerTransactions.save(transaction);
  await repos.ledger.append(ledgerEntry);

  const processedEvent = WagerTransactionProcessed.from({
    eventId: idGenerator.nextId(),
    correlationId,
    causationId,
    occurredAt: now,
    transaction,
  });

  const balanceChangedEvent = WalletBalanceChanged.from({
    eventId: idGenerator.nextId(),
    correlationId,
    causationId,
    occurredAt: now,
    wallet,
    ledgerEntry,
  });

  await repos.outbox.enqueue([
    OutboxMessage.enqueue({ event: processedEvent, now }),
    OutboxMessage.enqueue({ event: balanceChangedEvent, now }),
  ]);

  return {
    outcome: 'processed',
    transactionId: transaction.id,
    status: WagerStatus.PROCESSED,
    balance: wallet.balance.toJSON(),
    referenceTransactionId: transaction.referenceTransactionId,
    idempotentReplay: false,
  };
}
