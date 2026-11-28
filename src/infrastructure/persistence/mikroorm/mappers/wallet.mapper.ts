import { Wallet } from '../../../../domain/wallet/wallet';
import type { WalletOrmRecord } from '../schemas/wallet.schema';
import { extractMoneyColumns, rehydrateMoneyFromColumns } from '../types/money-mapping';

function toDate(value: Date | string): Date {
  return value instanceof Date ? value : new Date(value);
}

export class WalletMapper {
  public static toDomain(record: WalletOrmRecord): Wallet {
    return Wallet.rehydrate({
      id: record.id,
      playerId: record.player_id,
      currency: record.currency,
      balance: rehydrateMoneyFromColumns(record.balance, record.currency),
      version: Number(record.version),
      createdAt: toDate(record.created_at),
      updatedAt: toDate(record.updated_at),
    });
  }

  public static toOrmRecord(wallet: Wallet): WalletOrmRecord {
    const money = extractMoneyColumns(wallet.balance);
    return {
      id: wallet.id,
      player_id: wallet.playerId,
      currency: money.currency,
      balance: money.amount,
      version: wallet.version,
      created_at: wallet.createdAt,
      updated_at: wallet.updatedAt,
    };
  }
}
