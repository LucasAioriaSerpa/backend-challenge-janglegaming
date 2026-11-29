import type { WagerTransaction } from '../../domain/wagering/wager-transaction';
import type { WagerTransactionDto } from '../dtos/wager-transaction.dto';
import { ResourceNotFoundError } from '../errors/application-errors';
import type { TransactionRunner } from '../ports/transaction-runner.port';

export type GetWagerTransactionQuery =
  | { readonly by: 'id'; readonly transactionId: string }
  | {
      readonly by: 'providerExternalId';
      readonly providerId: string;
      readonly externalTransactionId: string;
    };

function toDto(tx: WagerTransaction): WagerTransactionDto {
  return {
    id: tx.id,
    providerId: tx.providerId,
    externalTransactionId: tx.externalTransactionId,
    idempotencyKey: tx.idempotencyKey,
    walletId: tx.walletId,
    playerId: tx.playerId,
    roundId: tx.roundId,
    gameId: tx.gameId,
    kind: tx.kind,
    status: tx.status,
    money: tx.money.toJSON(),
    referenceExternalTransactionId: tx.referenceExternalTransactionId,
    referenceTransactionId: tx.referenceTransactionId,
    failureCode: tx.failureCode,
    balanceAfterSnapshot: tx.balanceAfterSnapshot ? tx.balanceAfterSnapshot.toJSON() : null,
    attempts: tx.attempts,
    nextAttemptAt: tx.nextAttemptAt ? tx.nextAttemptAt.toISOString() : null,
    expiresAt: tx.expiresAt ? tx.expiresAt.toISOString() : null,
    createdAt: tx.createdAt.toISOString(),
    processedAt: tx.processedAt ? tx.processedAt.toISOString() : null,
  };
}

export class GetWagerTransactionUseCase {
  public constructor(private readonly transactionRunner: TransactionRunner) {}

  public async execute(query: GetWagerTransactionQuery): Promise<WagerTransactionDto> {
    const tx = await this.transactionRunner.runInTransaction(async (repos) => {
      if (query.by === 'id') {
        return repos.wagerTransactions.findById(query.transactionId);
      }
      return repos.wagerTransactions.findByProviderExternalId(
        query.providerId,
        query.externalTransactionId,
      );
    });

    if (!tx) {
      const identifier =
        query.by === 'id'
          ? query.transactionId
          : `${query.providerId}:${query.externalTransactionId}`;
      throw new ResourceNotFoundError('WagerTransaction', identifier);
    }

    return toDto(tx);
  }
}
