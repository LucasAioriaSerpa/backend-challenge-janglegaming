import type { LedgerDirection } from '../../../../domain/wallet/ledger-direction';
import { WalletLedgerEntry } from '../../../../domain/wallet/wallet-ledger-entry';
import type { WalletLedgerEntryOrmRecord } from '../schemas/wallet-ledger-entry.schema';
import { extractMoneyColumns, rehydrateMoneyFromColumns } from '../types/money-mapping';

function toDate(value: Date | string): Date {
  return value instanceof Date ? value : new Date(value);
}

export class WalletLedgerEntryMapper {
  public static toDomain(record: WalletLedgerEntryOrmRecord): WalletLedgerEntry {
    return WalletLedgerEntry.rehydrate({
      id: record.id,
      walletId: record.wallet_id,
      transactionId: record.transaction_id,
      direction: record.direction as LedgerDirection,
      money: rehydrateMoneyFromColumns(record.amount, record.currency),
      balanceBefore: rehydrateMoneyFromColumns(record.balance_before, record.currency),
      balanceAfter: rehydrateMoneyFromColumns(record.balance_after, record.currency),
      createdAt: toDate(record.created_at),
    });
  }

  public static toOrmRecord(entry: WalletLedgerEntry): WalletLedgerEntryOrmRecord {
    const money = extractMoneyColumns(entry.money);
    return {
      id: entry.id,
      wallet_id: entry.walletId,
      transaction_id: entry.transactionId,
      direction: entry.direction,
      amount: money.amount,
      currency: money.currency,
      balance_before: entry.balanceBefore.amount,
      balance_after: entry.balanceAfter.amount,
      created_at: entry.createdAt,
    };
  }
}
