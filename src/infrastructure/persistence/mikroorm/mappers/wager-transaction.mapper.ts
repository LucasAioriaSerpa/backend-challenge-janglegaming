import type { FailureCode } from '../../../../domain/shared/failure-code';
import type { WagerKind } from '../../../../domain/wagering/wager-kind';
import type { WagerStatus } from '../../../../domain/wagering/wager-status';
import { WagerTransaction } from '../../../../domain/wagering/wager-transaction';
import type { WagerTransactionOrmRecord } from '../schemas/wager-transaction.schema';
import { extractMoneyColumns, rehydrateMoneyFromColumns } from '../types/money-mapping';

function toDate(value: Date | string): Date {
  return value instanceof Date ? value : new Date(value);
}

function toNullableDate(value: Date | string | null): Date | null {
  return value === null ? null : toDate(value);
}

export class WagerTransactionMapper {
  public static toDomain(record: WagerTransactionOrmRecord): WagerTransaction {
    return WagerTransaction.rehydrate({
      id: record.id,
      providerId: record.provider_id,
      externalTransactionId: record.external_transaction_id,
      idempotencyKey: record.idempotency_key,
      payloadHash: record.payload_hash,
      walletId: record.wallet_id,
      playerId: record.player_id,
      roundId: record.round_id,
      gameId: record.game_id,
      kind: record.kind as WagerKind,
      status: record.status as WagerStatus,
      money: rehydrateMoneyFromColumns(record.amount, record.currency),
      referenceExternalTransactionId: record.reference_external_transaction_id,
      referenceTransactionId: record.reference_transaction_id,
      failureCode: record.failure_code as FailureCode | null,
      balanceAfterSnapshot:
        record.balance_after_snapshot !== null
          ? rehydrateMoneyFromColumns(record.balance_after_snapshot, record.currency)
          : null,
      attempts: Number(record.attempts),
      nextAttemptAt: toNullableDate(record.next_attempt_at),
      expiresAt: toNullableDate(record.expires_at),
      createdAt: toDate(record.created_at),
      processedAt: toNullableDate(record.processed_at),
    });
  }

  public static toOrmRecord(tx: WagerTransaction): WagerTransactionOrmRecord {
    const money = extractMoneyColumns(tx.money);
    return {
      id: tx.id,
      provider_id: tx.providerId,
      external_transaction_id: tx.externalTransactionId,
      idempotency_key: tx.idempotencyKey,
      payload_hash: tx.payloadHash,
      wallet_id: tx.walletId,
      player_id: tx.playerId,
      round_id: tx.roundId,
      game_id: tx.gameId,
      kind: tx.kind,
      status: tx.status,
      amount: money.amount,
      currency: money.currency,
      reference_external_transaction_id: tx.referenceExternalTransactionId,
      reference_transaction_id: tx.referenceTransactionId,
      failure_code: tx.failureCode,
      balance_after_snapshot: tx.balanceAfterSnapshot ? tx.balanceAfterSnapshot.amount : null,
      attempts: tx.attempts,
      next_attempt_at: tx.nextAttemptAt,
      expires_at: tx.expiresAt,
      created_at: tx.createdAt,
      processed_at: tx.processedAt,
    };
  }
}
