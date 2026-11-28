import { EntitySchema } from '@mikro-orm/core';
import { NumericDecimalType } from '../types/numeric-decimal.type';

export interface WagerTransactionOrmRecord {
  id: string;
  provider_id: string;
  external_transaction_id: string;
  idempotency_key: string;
  payload_hash: string;
  wallet_id: string;
  player_id: string;
  round_id: string;
  game_id: string;
  kind: string;
  status: string;
  amount: string;
  currency: string;
  reference_external_transaction_id: string | null;
  reference_transaction_id: string | null;
  failure_code: string | null;
  balance_after_snapshot: string | null;
  attempts: number;
  next_attempt_at: Date | null;
  expires_at: Date | null;
  created_at: Date;
  processed_at: Date | null;
}

export const WagerTransactionSchema = new EntitySchema<WagerTransactionOrmRecord>({
  name: 'WagerTransactionOrm',
  tableName: 'wager_transactions',
  properties: {
    id: { type: 'uuid', primary: true },
    provider_id: { type: 'varchar', length: 100 },
    external_transaction_id: { type: 'varchar', length: 150 },
    idempotency_key: { type: 'varchar', length: 255 },
    payload_hash: { type: 'varchar', length: 64 },
    wallet_id: { type: 'uuid' },
    player_id: { type: 'varchar', length: 100 },
    round_id: { type: 'varchar', length: 150 },
    game_id: { type: 'varchar', length: 150 },
    kind: { type: 'varchar', length: 20 },
    status: { type: 'varchar', length: 30 },
    amount: { type: NumericDecimalType },
    currency: { type: 'varchar', length: 3 },
    reference_external_transaction_id: { type: 'varchar', length: 150, nullable: true },
    reference_transaction_id: { type: 'uuid', nullable: true },
    failure_code: { type: 'varchar', length: 64, nullable: true },
    balance_after_snapshot: { type: NumericDecimalType, nullable: true },
    attempts: { type: 'integer' },
    next_attempt_at: { type: 'timestamptz', nullable: true },
    expires_at: { type: 'timestamptz', nullable: true },
    created_at: { type: 'timestamptz' },
    processed_at: { type: 'timestamptz', nullable: true },
  },
});
