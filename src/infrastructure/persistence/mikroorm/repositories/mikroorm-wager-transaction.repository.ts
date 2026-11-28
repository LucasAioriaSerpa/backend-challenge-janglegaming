import { LockMode } from '@mikro-orm/core';
import type { EntityManager } from '@mikro-orm/postgresql';
import {
  IdempotencyConflictError,
  ResourceNotFoundError,
} from '../../../../application/errors/application-errors';
import type {
  InsertWagerTransactionResult,
  WagerTransactionRepository,
} from '../../../../application/ports/wager-transaction.repository';
import type { WagerKind } from '../../../../domain/wagering/wager-kind';
import { WagerStatus } from '../../../../domain/wagering/wager-status';
import type { WagerTransaction } from '../../../../domain/wagering/wager-transaction';
import { WagerTransactionMapper } from '../mappers/wager-transaction.mapper';
import { isForeignKeyViolation } from '../pg-error';
import {
  WagerTransactionSchema,
  type WagerTransactionOrmRecord,
} from '../schemas/wager-transaction.schema';

export class MikroOrmWagerTransactionRepository implements WagerTransactionRepository {
  public constructor(private readonly em: EntityManager) {}

  public async insertIfAbsent(
    transaction: WagerTransaction,
  ): Promise<InsertWagerTransactionResult> {
    const record = WagerTransactionMapper.toOrmRecord(transaction);

    let insertedRows: Array<{ id: string }>;
    try {
      insertedRows = await this.em.execute<Array<{ id: string }>>(
        `
        INSERT INTO wager_transactions (
          id, provider_id, external_transaction_id, idempotency_key, payload_hash,
          wallet_id, player_id, round_id, game_id, kind, status, amount, currency,
          reference_external_transaction_id, reference_transaction_id, failure_code,
          balance_after_snapshot, attempts, next_attempt_at, expires_at, created_at, processed_at
        ) VALUES (
          ?, ?, ?, ?, ?,
          ?, ?, ?, ?, ?, ?, ?::numeric(19,2), ?,
          ?, ?, ?,
          ?::numeric(19,2), ?, ?, ?, ?, ?
        )
        ON CONFLICT DO NOTHING
        RETURNING id
        `,
        [
          record.id,
          record.provider_id,
          record.external_transaction_id,
          record.idempotency_key,
          record.payload_hash,
          record.wallet_id,
          record.player_id,
          record.round_id,
          record.game_id,
          record.kind,
          record.status,
          record.amount,
          record.currency,
          record.reference_external_transaction_id,
          record.reference_transaction_id,
          record.failure_code,
          record.balance_after_snapshot,
          record.attempts,
          record.next_attempt_at,
          record.expires_at,
          record.created_at,
          record.processed_at,
        ],
      );
    } catch (error: unknown) {
      if (isForeignKeyViolation(error)) {
        throw new ResourceNotFoundError('Wallet', record.wallet_id);
      }
      throw error;
    }

    if (insertedRows.length > 0) {
      return { inserted: true, transaction };
    }

    const existingRows = await this.em.execute<WagerTransactionOrmRecord[]>(
      `
      SELECT
        id, provider_id, external_transaction_id, idempotency_key, payload_hash,
        wallet_id, player_id, round_id, game_id, kind, status,
        amount::numeric(19,2)::text AS amount,
        currency,
        reference_external_transaction_id, reference_transaction_id, failure_code,
        balance_after_snapshot::numeric(19,2)::text AS balance_after_snapshot,
        attempts, next_attempt_at, expires_at, created_at, processed_at
      FROM wager_transactions
      WHERE idempotency_key = ?
         OR (provider_id = ? AND external_transaction_id = ?)
      `,
      [record.idempotency_key, record.provider_id, record.external_transaction_id],
    );

    if (existingRows.length > 1) {
      throw new IdempotencyConflictError(
        'Idempotency key collides across multiple existing transactions',
      );
    }

    const existingRow = existingRows[0];
    if (!existingRow) {
      throw new Error('WagerTransaction conflict occurred but existing record could not be loaded');
    }

    const existing = WagerTransactionMapper.toDomain(existingRow);
    if (
      existing.idempotencyKey !== transaction.idempotencyKey ||
      existing.providerId !== transaction.providerId ||
      existing.externalTransactionId !== transaction.externalTransactionId
    ) {
      throw new IdempotencyConflictError(
        'Idempotency key or provider externalTransactionId conflicts with a different transaction identity',
      );
    }

    return { inserted: false, existing };
  }

  public async findById(id: string): Promise<WagerTransaction | null> {
    const row = await this.em.findOne(WagerTransactionSchema, { id });
    return row ? WagerTransactionMapper.toDomain(row) : null;
  }

  public async findByIdForUpdate(id: string): Promise<WagerTransaction | null> {
    const row = await this.em.findOne(
      WagerTransactionSchema,
      { id },
      { lockMode: LockMode.PESSIMISTIC_WRITE },
    );
    return row ? WagerTransactionMapper.toDomain(row) : null;
  }

  public async findByProviderExternalId(
    providerId: string,
    externalTransactionId: string,
  ): Promise<WagerTransaction | null> {
    const row = await this.em.findOne(WagerTransactionSchema, {
      provider_id: providerId,
      external_transaction_id: externalTransactionId,
    });
    return row ? WagerTransactionMapper.toDomain(row) : null;
  }

  public async findByIdempotencyKey(idempotencyKey: string): Promise<WagerTransaction | null> {
    const row = await this.em.findOne(WagerTransactionSchema, {
      idempotency_key: idempotencyKey,
    });
    return row ? WagerTransactionMapper.toDomain(row) : null;
  }

  public async findProcessedReversal(
    referenceTransactionId: string,
    kind: WagerKind.REFUND | WagerKind.ROLLBACK,
  ): Promise<WagerTransaction | null> {
    const row = await this.em.findOne(WagerTransactionSchema, {
      reference_transaction_id: referenceTransactionId,
      kind,
      status: WagerStatus.PROCESSED,
    });
    return row ? WagerTransactionMapper.toDomain(row) : null;
  }

  public async findPendingReferenceCandidates(
    now: Date,
    limit: number,
  ): Promise<readonly string[]> {
    const rows = await this.em.execute<Array<{ id: string }>>(
      `
      SELECT id
      FROM wager_transactions
      WHERE status = 'PENDING_REFERENCE'
        AND next_attempt_at <= ?
      ORDER BY next_attempt_at ASC, created_at ASC
      LIMIT ?
      `,
      [now, limit],
    );

    return rows.map((row) => row.id);
  }

  public async save(transaction: WagerTransaction): Promise<void> {
    const record = WagerTransactionMapper.toOrmRecord(transaction);
    await this.em.nativeUpdate(
      WagerTransactionSchema,
      { id: record.id },
      {
        status: record.status,
        reference_transaction_id: record.reference_transaction_id,
        failure_code: record.failure_code,
        balance_after_snapshot: record.balance_after_snapshot,
        attempts: record.attempts,
        next_attempt_at: record.next_attempt_at,
        expires_at: record.expires_at,
        processed_at: record.processed_at,
      },
    );
  }
}
