import { EntitySchema } from '@mikro-orm/core';
import { NumericDecimalType } from '../types/numeric-decimal.type';

export interface WalletLedgerEntryOrmRecord {
  id: string;
  wallet_id: string;
  transaction_id: string;
  direction: string;
  amount: string;
  currency: string;
  balance_before: string;
  balance_after: string;
  created_at: Date;
}

export const WalletLedgerEntrySchema = new EntitySchema<WalletLedgerEntryOrmRecord>({
  name: 'WalletLedgerEntryOrm',
  tableName: 'wallet_ledger_entries',
  properties: {
    id: { type: 'uuid', primary: true },
    wallet_id: { type: 'uuid' },
    transaction_id: { type: 'uuid' },
    direction: { type: 'varchar', length: 10 },
    amount: { type: NumericDecimalType },
    currency: { type: 'varchar', length: 3 },
    balance_before: { type: NumericDecimalType },
    balance_after: { type: NumericDecimalType },
    created_at: { type: 'timestamptz' },
  },
});
