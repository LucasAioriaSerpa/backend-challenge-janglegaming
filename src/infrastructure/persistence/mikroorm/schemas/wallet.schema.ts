import { EntitySchema } from '@mikro-orm/core';
import { NumericDecimalType } from '../types/numeric-decimal.type';

export interface WalletOrmRecord {
  id: string;
  player_id: string;
  currency: string;
  balance: string;
  version: number;
  created_at: Date;
  updated_at: Date;
}

export const WalletSchema = new EntitySchema<WalletOrmRecord>({
  name: 'WalletOrm',
  tableName: 'wallets',
  properties: {
    id: { type: 'uuid', primary: true },
    player_id: { type: 'varchar', length: 100 },
    currency: { type: 'varchar', length: 3 },
    balance: { type: NumericDecimalType },
    version: { type: 'integer' },
    created_at: { type: 'timestamptz' },
    updated_at: { type: 'timestamptz' },
  },
});
