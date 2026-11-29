import type { MoneyProps } from '../../domain/shared/money';
import type { LedgerDirection } from '../../domain/wallet/ledger-direction';

export interface CreateWalletCommand {
  readonly playerId: string;
  readonly currency: string;
  readonly initialBalance?: string | undefined;
  readonly correlationId?: string | undefined;
}

export interface WalletSummaryDto {
  readonly id: string;
  readonly playerId: string;
  readonly currency: string;
  readonly balance: MoneyProps;
  readonly version: number;
  readonly createdAt: string;
  readonly updatedAt: string;
}

export interface GetWalletLedgerCommand {
  readonly walletId: string;
  readonly cursor?: string | undefined;
  readonly limit?: number | undefined;
}

export interface WalletLedgerEntryDto {
  readonly id: string;
  readonly walletId: string;
  readonly transactionId: string;
  readonly direction: LedgerDirection;
  readonly money: MoneyProps;
  readonly balanceBefore: MoneyProps;
  readonly balanceAfter: MoneyProps;
  readonly createdAt: string;
}

export interface WalletLedgerPageDto {
  readonly walletId: string;
  readonly entries: readonly WalletLedgerEntryDto[];
  readonly nextCursor: string | null;
  readonly hasMore: boolean;
}

export interface ReconcileWalletCommand {
  readonly walletId: string;
}

export interface WalletReconciliationDto {
  readonly walletId: string;
  readonly storedBalance: MoneyProps;
  readonly calculatedBalance: MoneyProps;
  readonly difference: MoneyProps;
  readonly consistent: boolean;
  readonly checkedEntries: number;
}
