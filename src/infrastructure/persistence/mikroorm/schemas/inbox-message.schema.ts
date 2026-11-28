import { EntitySchema } from '@mikro-orm/core';

export interface InboxMessageOrmRecord {
  id: string;
  consumer_name: string;
  message_id: string;
  payload_hash: string;
  received_at: Date;
  processed_at: Date | null;
}

export const InboxMessageSchema = new EntitySchema<InboxMessageOrmRecord>({
  name: 'InboxMessageOrm',
  tableName: 'inbox_messages',
  properties: {
    id: { type: 'uuid', primary: true },
    consumer_name: { type: 'varchar', length: 100 },
    message_id: { type: 'varchar', length: 255 },
    payload_hash: { type: 'varchar', length: 64 },
    received_at: { type: 'timestamptz' },
    processed_at: { type: 'timestamptz', nullable: true },
  },
});
