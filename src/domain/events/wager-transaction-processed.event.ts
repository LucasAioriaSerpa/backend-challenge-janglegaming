import type { MoneyProps } from '../shared/money';
import type { WagerKind } from '../wagering/wager-kind';
import type { WagerTransaction } from '../wagering/wager-transaction';
import { IntegrationEvent } from './integration-event';

export interface WagerTransactionProcessedData {
  readonly transactionId: string;
  readonly providerId: string;
  readonly externalTransactionId: string;
  readonly walletId: string;
  readonly playerId: string;
  readonly roundId: string;
  readonly gameId: string;
  readonly kind: WagerKind;
  readonly money: MoneyProps;
  readonly balanceAfter: MoneyProps | null;
  readonly referenceTransactionId: string | null;
  readonly processedAt: string;
}

export interface CreateWagerTransactionProcessedEventParams {
  readonly eventId: string;
  readonly correlationId: string;
  readonly causationId?: string | undefined;
  readonly occurredAt: Date;
  readonly transaction: WagerTransaction;
}

export class WagerTransactionProcessed extends IntegrationEvent<WagerTransactionProcessedData> {
  public readonly eventType = 'wagering.transaction.processed';
  public readonly version = 1;

  public static from(
    params: CreateWagerTransactionProcessedEventParams,
  ): WagerTransactionProcessed {
    const tx = params.transaction;
    return new WagerTransactionProcessed({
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
        balanceAfter: tx.balanceAfterSnapshot ? tx.balanceAfterSnapshot.toJSON() : null,
        referenceTransactionId: tx.referenceTransactionId,
        processedAt: (tx.processedAt ?? params.occurredAt).toISOString(),
      },
    });
  }
}
