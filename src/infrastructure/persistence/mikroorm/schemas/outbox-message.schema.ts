import { EntitySchema } from '@mikro-orm/core';

export interface OutboxMessageOrmRecord {
  id: string;
  aggregate_id: string;
  event_type: string;
  payload: Record<string, unknown>;
  occurred_at: Date;
  attempts: number;
  next_attempt_at: Date;
  published_at: Date | null;
}

export const OutboxMessageSchema = new EntitySchema<OutboxMessageOrmRecord>({
  name: 'OutboxMessageOrm',
  tableName: 'outbox_messages',
  properties: {
    id: { type: 'uuid', primary: true },
    aggregate_id: { type: 'uuid' },
    event_type: { type: 'varchar', length: 120 },
    payload: { type: 'jsonb' },
    occurred_at: { type: 'timestamptz' },
    attempts: { type: 'integer' },
    next_attempt_at: { type: 'timestamptz' },
    published_at: { type: 'timestamptz', nullable: true },
  },
});
