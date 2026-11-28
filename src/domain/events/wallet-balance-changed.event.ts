import type { MoneyProps } from '../shared/money';
import type { LedgerDirection } from '../wallet/ledger-direction';
import type { Wallet } from '../wallet/wallet';
import type { WalletLedgerEntry } from '../wallet/wallet-ledger-entry';
import { IntegrationEvent } from './integration-event';

export interface WalletBalanceChangedData {
  readonly walletId: string;
  readonly playerId: string;
  readonly transactionId: string;
  readonly ledgerEntryId: string;
  readonly direction: LedgerDirection;
  readonly amount: MoneyProps;
  readonly balanceBefore: MoneyProps;
  readonly balanceAfter: MoneyProps;
  readonly walletVersion: number;
}

export interface CreateWalletBalanceChangedEventParams {
  readonly eventId: string;
  readonly correlationId: string;
  readonly causationId?: string | undefined;
  readonly occurredAt: Date;
  readonly wallet: Wallet;
  readonly ledgerEntry: WalletLedgerEntry;
}

export class WalletBalanceChanged extends IntegrationEvent<WalletBalanceChangedData> {
  public readonly eventType = 'wallet.balance.changed';
  public readonly version = 1;

  public static from(
    params: CreateWalletBalanceChangedEventParams,
  ): WalletBalanceChanged {
    const entry = params.ledgerEntry;
    return new WalletBalanceChanged({
      eventId: params.eventId,
      aggregateId: params.wallet.id,
      correlationId: params.correlationId,
      causationId: params.causationId,
      occurredAt: params.occurredAt,
      data: {
        walletId: params.wallet.id,
        playerId: params.wallet.playerId,
        transactionId: entry.transactionId,
        ledgerEntryId: entry.id,
        direction: entry.direction,
        amount: entry.money.toJSON(),
        balanceBefore: entry.balanceBefore.toJSON(),
        balanceAfter: entry.balanceAfter.toJSON(),
        walletVersion: params.wallet.version,
      },
    });
  }
}
