import type { EntityManager } from '@mikro-orm/postgresql';
import type {
  LedgerCursor,
  LedgerPage,
  LedgerRepository,
  WalletLedgerSummary,
} from '../../../../application/ports/ledger.repository';
import type { WalletLedgerEntry } from '../../../../domain/wallet/wallet-ledger-entry';
import { WalletLedgerEntryMapper } from '../mappers/wallet-ledger-entry.mapper';
import {
  WalletLedgerEntrySchema,
  type WalletLedgerEntryOrmRecord,
} from '../schemas/wallet-ledger-entry.schema';

export class MikroOrmLedgerRepository implements LedgerRepository {
  public constructor(private readonly em: EntityManager) {}

  public async append(entry: WalletLedgerEntry): Promise<void> {
    await this.em.insert(
      WalletLedgerEntrySchema,
      WalletLedgerEntryMapper.toOrmRecord(entry),
    );
  }

  public async findByWalletIdPaginated(params: {
    readonly walletId: string;
    readonly cursor?: LedgerCursor | undefined;
    readonly limit: number;
  }): Promise<LedgerPage> {
    const fetchLimit = params.limit + 1;

    const rows = params.cursor
      ? await this.em.execute<WalletLedgerEntryOrmRecord[]>(
          `
          SELECT
            id, wallet_id, transaction_id, direction,
            amount::numeric(19,2)::text AS amount,
            currency,
            balance_before::numeric(19,2)::text AS balance_before,
            balance_after::numeric(19,2)::text AS balance_after,
            created_at
          FROM wallet_ledger_entries
          WHERE wallet_id = ?
            AND (created_at, id) < (?::timestamptz, ?::uuid)
          ORDER BY created_at DESC, id DESC
          LIMIT ?
          `,
          [params.walletId, params.cursor.createdAt, params.cursor.id, fetchLimit],
        )
      : await this.em.execute<WalletLedgerEntryOrmRecord[]>(
          `
          SELECT
            id, wallet_id, transaction_id, direction,
            amount::numeric(19,2)::text AS amount,
            currency,
            balance_before::numeric(19,2)::text AS balance_before,
            balance_after::numeric(19,2)::text AS balance_after,
            created_at
          FROM wallet_ledger_entries
          WHERE wallet_id = ?
          ORDER BY created_at DESC, id DESC
          LIMIT ?
          `,
          [params.walletId, fetchLimit],
        );

    const hasMore = rows.length > params.limit;
    const pageRows = hasMore ? rows.slice(0, params.limit) : rows;
    const entries = pageRows.map((row) => WalletLedgerEntryMapper.toDomain(row));
    const lastEntry = entries.at(-1);

    const nextCursor: LedgerCursor | null =
      hasMore && lastEntry
        ? { createdAt: lastEntry.createdAt, id: lastEntry.id }
        : null;

    return {
      entries,
      nextCursor,
    };
  }

  public async sumNetBalanceForWallet(
    walletId: string,
  ): Promise<WalletLedgerSummary | null> {
    const rows = await this.em.execute<
      Array<{ currency: string; computed_balance: string; entry_count: number }>
    >(
      `
      SELECT
        w.currency AS currency,
        COALESCE(
          SUM(
            CASE
              WHEN l.direction = 'CREDIT' THEN l.amount
              WHEN l.direction = 'DEBIT' THEN -l.amount
              ELSE 0.00
            END
          ),
          0.00
        )::numeric(19,2)::text AS computed_balance,
        COUNT(l.id)::integer AS entry_count
      FROM wallets w
      LEFT JOIN wallet_ledger_entries l ON l.wallet_id = w.id
      WHERE w.id = ?
      GROUP BY w.id, w.currency
      `,
      [walletId],
    );

    const row = rows[0];
    if (!row) {
      return null;
    }

    return {
      currency: row.currency,
      computedBalance: row.computed_balance,
      entryCount: Number(row.entry_count),
    };
  }
}
