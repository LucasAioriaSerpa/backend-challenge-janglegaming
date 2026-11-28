import type { EntityManager } from '@mikro-orm/postgresql';
import type {
  InboxRepository,
  InsertInboxResult,
} from '../../../../application/ports/inbox.repository';
import type { InboxMessage } from '../../../../domain/messaging/inbox-message';
import { InboxMessageMapper } from '../mappers/inbox-message.mapper';
import {
  InboxMessageSchema,
  type InboxMessageOrmRecord,
} from '../schemas/inbox-message.schema';

export class MikroOrmInboxRepository implements InboxRepository {
  public constructor(private readonly em: EntityManager) {}

  public async insertIfAbsent(message: InboxMessage): Promise<InsertInboxResult> {
    const record = InboxMessageMapper.toOrmRecord(message);

    const insertedRows = await this.em.execute<Array<{ id: string }>>(
      `
      INSERT INTO inbox_messages (
        id, consumer_name, message_id, payload_hash, received_at, processed_at
      ) VALUES (?, ?, ?, ?, ?, ?)
      ON CONFLICT (consumer_name, message_id) DO NOTHING
      RETURNING id
      `,
      [
        record.id,
        record.consumer_name,
        record.message_id,
        record.payload_hash,
        record.received_at,
        record.processed_at,
      ],
    );

    if (insertedRows.length > 0) {
      return { inserted: true, message };
    }

    const existingRows = await this.em.execute<InboxMessageOrmRecord[]>(
      `
      SELECT id, consumer_name, message_id, payload_hash, received_at, processed_at
      FROM inbox_messages
      WHERE consumer_name = ? AND message_id = ?
      FOR UPDATE
      `,
      [record.consumer_name, record.message_id],
    );

    const existingRow = existingRows[0];
    if (!existingRow) {
      throw new Error(
        `Inbox conflict occurred for (${record.consumer_name}, ${record.message_id}) but existing record could not be loaded`,
      );
    }

    return {
      inserted: false,
      existing: InboxMessageMapper.toDomain(existingRow),
    };
  }

  public async markProcessed(message: InboxMessage): Promise<void> {
    await this.em.nativeUpdate(
      InboxMessageSchema,
      { id: message.id },
      { processed_at: message.processedAt },
    );
  }
}
