import { Migration } from '@mikro-orm/migrations';

export class Migration20261128000004_CreateInboxAndOutbox extends Migration {
  public override async up(): Promise<void> {
    this.addSql(`
      CREATE TABLE inbox_messages (
        id uuid PRIMARY KEY,
        consumer_name varchar(100) NOT NULL,
        message_id varchar(255) NOT NULL,
        payload_hash char(64) NOT NULL,
        received_at timestamptz NOT NULL DEFAULT now(),
        processed_at timestamptz NULL,
        CONSTRAINT uq_inbox_consumer_message UNIQUE (consumer_name, message_id),
        CONSTRAINT chk_inbox_payload_hash CHECK (payload_hash ~ '^[0-9a-f]{64}$')
      );
    `);

    this.addSql(`
      CREATE TABLE outbox_messages (
        id uuid PRIMARY KEY,
        aggregate_id uuid NOT NULL,
        event_type varchar(120) NOT NULL,
        payload jsonb NOT NULL,
        occurred_at timestamptz NOT NULL,
        attempts integer NOT NULL DEFAULT 0,
        next_attempt_at timestamptz NOT NULL DEFAULT now(),
        published_at timestamptz NULL,
        CONSTRAINT chk_outbox_attempts_non_negative CHECK (attempts >= 0)
      );
    `);

    this.addSql(`
      CREATE INDEX idx_outbox_pending_due
      ON outbox_messages (next_attempt_at, occurred_at, id)
      WHERE published_at IS NULL;
    `);
  }

  public override async down(): Promise<void> {
    this.addSql('DROP INDEX IF EXISTS idx_outbox_pending_due;');
    this.addSql('DROP TABLE IF EXISTS outbox_messages;');
    this.addSql('DROP TABLE IF EXISTS inbox_messages;');
  }
}
