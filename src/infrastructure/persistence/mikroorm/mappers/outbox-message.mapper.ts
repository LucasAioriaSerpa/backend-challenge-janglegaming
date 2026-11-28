import { OutboxMessage } from '../../../../domain/messaging/outbox-message';
import type { OutboxMessageOrmRecord } from '../schemas/outbox-message.schema';

function toDate(value: Date | string): Date {
  return value instanceof Date ? value : new Date(value);
}

function toNullableDate(value: Date | string | null): Date | null {
  return value === null ? null : toDate(value);
}

export class OutboxMessageMapper {
  public static toDomain(record: OutboxMessageOrmRecord): OutboxMessage {
    const payload =
      typeof record.payload === 'string'
        ? (JSON.parse(record.payload) as Record<string, unknown>)
        : record.payload;

    return OutboxMessage.rehydrate({
      id: record.id,
      aggregateId: record.aggregate_id,
      eventType: record.event_type,
      payload,
      occurredAt: toDate(record.occurred_at),
      attempts: Number(record.attempts),
      nextAttemptAt: toDate(record.next_attempt_at),
      publishedAt: toNullableDate(record.published_at),
    });
  }

  public static toOrmRecord(message: OutboxMessage): OutboxMessageOrmRecord {
    return {
      id: message.id,
      aggregate_id: message.aggregateId,
      event_type: message.eventType,
      payload: message.payload,
      occurred_at: message.occurredAt,
      attempts: message.attempts,
      next_attempt_at: message.nextAttemptAt,
      published_at: message.publishedAt,
    };
  }
}
