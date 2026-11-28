import { InboxMessage } from '../../../../domain/messaging/inbox-message';
import type { InboxMessageOrmRecord } from '../schemas/inbox-message.schema';

function toDate(value: Date | string): Date {
  return value instanceof Date ? value : new Date(value);
}

function toNullableDate(value: Date | string | null): Date | null {
  return value === null ? null : toDate(value);
}

export class InboxMessageMapper {
  public static toDomain(record: InboxMessageOrmRecord): InboxMessage {
    return InboxMessage.rehydrate({
      id: record.id,
      consumerName: record.consumer_name,
      messageId: record.message_id,
      payloadHash: record.payload_hash,
      receivedAt: toDate(record.received_at),
      processedAt: toNullableDate(record.processed_at),
    });
  }

  public static toOrmRecord(message: InboxMessage): InboxMessageOrmRecord {
    return {
      id: message.id,
      consumer_name: message.consumerName,
      message_id: message.messageId,
      payload_hash: message.payloadHash,
      received_at: message.receivedAt,
      processed_at: message.processedAt,
    };
  }
}
