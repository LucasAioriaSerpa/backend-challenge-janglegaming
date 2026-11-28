import type { MoneyProps } from '../shared/money';
import type { WagerKind } from '../wagering/wager-kind';
import type { WagerTransaction } from '../wagering/wager-transaction';
import { IntegrationEvent } from './integration-event';

export interface WagerTransactionPendingReferenceData {
  readonly transactionId: string;
  readonly providerId: string;
  readonly externalTransactionId: string;
  readonly walletId: string;
  readonly playerId: string;
  readonly roundId: string;
  readonly gameId: string;
  readonly kind: WagerKind;
  readonly money: MoneyProps;
  readonly referenceExternalTransactionId: string | null;
  readonly nextAttemptAt: string | null;
  readonly expiresAt: string | null;
}

export interface CreateWagerTransactionPendingReferenceEventParams {
  readonly eventId: string;
  readonly correlationId: string;
  readonly causationId?: string | undefined;
  readonly occurredAt: Date;
  readonly transaction: WagerTransaction;
}

export class WagerTransactionPendingReference extends IntegrationEvent<WagerTransactionPendingReferenceData> {
  public readonly eventType = 'wagering.transaction.pending_reference';
  public readonly version = 1;

  public static from(
    params: CreateWagerTransactionPendingReferenceEventParams,
  ): WagerTransactionPendingReference {
    const tx = params.transaction;
    return new WagerTransactionPendingReference({
      eventId: params.eventId,
      aggregateId: tx.walletId,
      correlationId: params.correlationId,
      causationId: params.causationId,
      occurredAt: params.occurredAt,
      data: {
        transactionId: tx.id,
        providerId: tx.providerId,
        externalTransactionId: tx.externalTransactionId,
        walletId: tx.walletId,
        playerId: tx.playerId,
        roundId: tx.roundId,
        gameId: tx.gameId,
        kind: tx.kind,
        money: tx.money.toJSON(),
        referenceExternalTransactionId: tx.referenceExternalTransactionId,
        nextAttemptAt: tx.nextAttemptAt ? tx.nextAttemptAt.toISOString() : null,
        expiresAt: tx.expiresAt ? tx.expiresAt.toISOString() : null,
      },
    });
  }
}
