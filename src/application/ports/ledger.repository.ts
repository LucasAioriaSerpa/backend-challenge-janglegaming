import type { WalletLedgerEntry } from '../../domain/wallet/wallet-ledger-entry';

export interface LedgerCursor {
  readonly createdAt: Date;
  readonly id: string;
}

export interface LedgerPage {
  readonly entries: readonly WalletLedgerEntry[];
  readonly nextCursor: LedgerCursor | null;
}

export interface WalletLedgerSummary {
  readonly currency: string;
  readonly computedBalance: string;
  readonly entryCount: number;
}

export interface LedgerRepository {
  append(entry: WalletLedgerEntry): Promise<void>;
  findByWalletIdPaginated(params: {
    readonly walletId: string;
    readonly cursor?: LedgerCursor | undefined;
    readonly limit: number;
  }): Promise<LedgerPage>;
  sumNetBalanceForWallet(walletId: string): Promise<WalletLedgerSummary | null>;
}
