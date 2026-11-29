import type { FailureCode } from '../../domain/shared/failure-code';
import type { MoneyProps } from '../../domain/shared/money';
import type { WagerKind } from '../../domain/wagering/wager-kind';
import type { WagerStatus } from '../../domain/wagering/wager-status';

export interface InboxMessageContext {
  readonly consumerName: string;
  readonly messageId: string;
  readonly payloadHash: string;
}

export interface ProcessWagerTransactionCommand {
  readonly providerId: string;
  readonly externalTransactionId: string;
  readonly idempotencyKey: string;
  readonly playerId: string;
  readonly walletId: string;
  readonly roundId: string;
  readonly gameId: string;
  readonly kind: WagerKind;
  readonly money: MoneyProps;
  readonly referenceExternalTransactionId?: string | null | undefined;
  readonly correlationId: string;
  readonly causationId?: string | undefined;
  readonly inboxContext?: InboxMessageContext | undefined;
}

export type ProcessWagerTransactionResult =
  | {
      readonly outcome: 'processed';
      readonly transactionId: string;
      readonly status: WagerStatus.PROCESSED;
      readonly balance: MoneyProps;
      readonly referenceTransactionId: string | null;
      readonly idempotentReplay: false;
    }
  | {
      readonly outcome: 'rejected';
      readonly transactionId: string;
      readonly status: WagerStatus.REJECTED;
      readonly failureCode: FailureCode;
      readonly balance: MoneyProps | null;
      readonly referenceTransactionId: string | null;
      readonly idempotentReplay: false;
    }
  | {
      readonly outcome: 'pendingReference';
      readonly transactionId: string;
      readonly status: WagerStatus.PENDING_REFERENCE;
      readonly referenceExternalTransactionId: string | null;
      readonly idempotentReplay: false;
    }
  | {
      readonly outcome: 'replay';
      readonly transactionId: string;
      readonly status: WagerStatus;
      readonly balance: MoneyProps | null;
      readonly failureCode: FailureCode | null;
      readonly referenceTransactionId: string | null;
      readonly idempotentReplay: true;
    }
  | {
      readonly outcome: 'conflict';
      readonly existingTransactionId: string | null;
      readonly idempotencyKey: string;
      readonly message: string;
    };

export interface ReprocessPendingReferenceCommand {
  readonly maxAttempts?: number | undefined;
  readonly ttlHours?: number | undefined;
  readonly batchSize?: number | undefined;
  readonly baseDelayMs?: number | undefined;
  readonly correlationId?: string | undefined;
}

export interface ReprocessPendingReferenceResult {
  readonly scanned: number;
  readonly processed: number;
  readonly rejected: number;
  readonly rescheduled: number;
  readonly skipped: number;
}

export interface WagerTransactionDto {
  readonly id: string;
  readonly providerId: string;
  readonly externalTransactionId: string;
  readonly idempotencyKey: string;
  readonly walletId: string;
  readonly playerId: string;
  readonly roundId: string;
  readonly gameId: string;
  readonly kind: WagerKind;
  readonly status: WagerStatus;
  readonly money: MoneyProps;
  readonly referenceExternalTransactionId: string | null;
  readonly referenceTransactionId: string | null;
  readonly failureCode: FailureCode | null;
  readonly balanceAfterSnapshot: MoneyProps | null;
  readonly attempts: number;
  readonly nextAttemptAt: string | null;
  readonly expiresAt: string | null;
  readonly createdAt: string;
  readonly processedAt: string | null;
}
