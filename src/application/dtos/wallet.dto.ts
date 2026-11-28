import type { MoneyProps } from '../../domain/shared/money';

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
