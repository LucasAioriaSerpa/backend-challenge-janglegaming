import type { EntityManager } from '@mikro-orm/postgresql';
import type {
  OutboxLagMetrics,
  OutboxRepository,
} from '../../../../application/ports/outbox.repository';
import type { OutboxMessage } from '../../../../domain/messaging/outbox-message';
import { OutboxMessageMapper } from '../mappers/outbox-message.mapper';
import {
  OutboxMessageSchema,
  type OutboxMessageOrmRecord,
} from '../schemas/outbox-message.schema';

export class MikroOrmOutboxRepository implements OutboxRepository {
  public constructor(private readonly em: EntityManager) {}

  public async enqueue(messages: readonly OutboxMessage[]): Promise<void> {
    for (const message of messages) {
      await this.em.insert(
        OutboxMessageSchema,
        OutboxMessageMapper.toOrmRecord(message),
      );
    }
  }

  public async claimPendingBatch(
    now: Date,
    limit: number,
    maxAttempts?: number,
  ): Promise<OutboxMessage[]> {
    const sql =
      maxAttempts !== undefined
        ? `
      SELECT id, aggregate_id, event_type, payload, occurred_at, attempts, next_attempt_at, published_at
      FROM outbox_messages
      WHERE published_at IS NULL
        AND next_attempt_at <= ?
        AND attempts < ?
      ORDER BY next_attempt_at ASC, occurred_at ASC, id ASC
      FOR UPDATE SKIP LOCKED
      LIMIT ?
      `
        : `
      SELECT id, aggregate_id, event_type, payload, occurred_at, attempts, next_attempt_at, published_at
      FROM outbox_messages
      WHERE published_at IS NULL
        AND next_attempt_at <= ?
      ORDER BY next_attempt_at ASC, occurred_at ASC, id ASC
      FOR UPDATE SKIP LOCKED
      LIMIT ?
      `;

    const params = maxAttempts !== undefined ? [now, maxAttempts, limit] : [now, limit];
    const rows = await this.em.execute<OutboxMessageOrmRecord[]>(sql, params);

    return rows.map((row) => OutboxMessageMapper.toDomain(row));
  }

  public async markPublished(id: string, publishedAt: Date): Promise<void> {
    await this.em.nativeUpdate(
      OutboxMessageSchema,
      { id },
      { published_at: publishedAt },
    );
  }

  public async scheduleRetry(message: OutboxMessage): Promise<void> {
    await this.em.nativeUpdate(
      OutboxMessageSchema,
      { id: message.id },
      {
        attempts: message.attempts,
        next_attempt_at: message.nextAttemptAt,
      },
    );
  }

  public async getLagMetrics(now: Date): Promise<OutboxLagMetrics> {
    const rows = await this.em.execute<
      Array<{ pending_count: number; oldest_lag_seconds: string | number | null }>
    >(
      `
      SELECT
        COUNT(*)::integer AS pending_count,
        COALESCE(
          EXTRACT(EPOCH FROM (?::timestamptz - MIN(occurred_at))),
          0
        ) AS oldest_lag_seconds
      FROM outbox_messages
      WHERE published_at IS NULL
      `,
      [now],
    );

    const row = rows[0];
    if (!row) {
      return { pendingCount: 0, oldestLagSeconds: 0 };
    }

    const lag = Number(row.oldest_lag_seconds ?? 0);
    return {
      pendingCount: Number(row.pending_count),
      oldestLagSeconds: lag > 0 ? lag : 0,
    };
  }
}
