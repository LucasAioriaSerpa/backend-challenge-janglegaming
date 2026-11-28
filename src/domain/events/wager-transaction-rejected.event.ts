import type { FailureCode } from '../shared/failure-code';
import type { MoneyProps } from '../shared/money';
import type { WagerKind } from '../wagering/wager-kind';
import type { WagerTransaction } from '../wagering/wager-transaction';
import { IntegrationEvent } from './integration-event';

export interface WagerTransactionRejectedData {
  readonly transactionId: string;
  readonly providerId: string;
  readonly externalTransactionId: string;
  readonly walletId: string;
  readonly playerId: string;
  readonly roundId: string;
  readonly gameId: string;
  readonly kind: WagerKind;
  readonly money: MoneyProps;
  readonly failureCode: FailureCode;
  readonly rejectedAt: string;
}

export interface CreateWagerTransactionRejectedEventParams {
  readonly eventId: string;
  readonly correlationId: string;
  readonly causationId?: string | undefined;
  readonly occurredAt: Date;
  readonly transaction: WagerTransaction;
  readonly failureCode: FailureCode;
}

export class WagerTransactionRejected extends IntegrationEvent<WagerTransactionRejectedData> {
  public readonly eventType = 'wagering.transaction.rejected';
  public readonly version = 1;

  public static from(
    params: CreateWagerTransactionRejectedEventParams,
  ): WagerTransactionRejected {
    const tx = params.transaction;
    return new WagerTransactionRejected({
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
        failureCode: params.failureCode,
        rejectedAt: (tx.processedAt ?? params.occurredAt).toISOString(),
      },
    });
  }
}
