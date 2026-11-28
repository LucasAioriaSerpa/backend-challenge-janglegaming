import { CurrencyMismatchError, InvalidLedgerEntryError } from '../shared/domain-error';
import { Money } from '../shared/money';
import { LedgerDirection } from './ledger-direction';

export interface CreateWalletLedgerEntryProps {
  readonly id: string;
  readonly walletId: string;
  readonly transactionId: string;
  readonly direction: LedgerDirection;
  readonly money: Money;
  readonly balanceBefore: Money;
  readonly balanceAfter: Money;
  readonly createdAt: Date;
}

export interface RehydrateWalletLedgerEntryProps {
  readonly id: string;
  readonly walletId: string;
  readonly transactionId: string;
  readonly direction: LedgerDirection;
  readonly money: Money;
  readonly balanceBefore: Money;
  readonly balanceAfter: Money;
  readonly createdAt: Date;
}

export class WalletLedgerEntry {
  public readonly id: string;
  public readonly walletId: string;
  public readonly transactionId: string;
  public readonly direction: LedgerDirection;
  public readonly money: Money;
  public readonly balanceBefore: Money;
  public readonly balanceAfter: Money;
  public readonly createdAt: Date;

  private constructor(props: CreateWalletLedgerEntryProps) {
    this.id = props.id;
    this.walletId = props.walletId;
    this.transactionId = props.transactionId;
    this.direction = props.direction;
    this.money = props.money;
    this.balanceBefore = props.balanceBefore;
    this.balanceAfter = props.balanceAfter;
    this.createdAt = new Date(props.createdAt.getTime());
    Object.freeze(this);
  }

  public static create(props: CreateWalletLedgerEntryProps): WalletLedgerEntry {
    if (!props.id || !props.walletId || !props.transactionId) {
      throw new InvalidLedgerEntryError('Ledger entry requires id, walletId, and transactionId');
    }

    if (!props.money.isPositive()) {
      throw new InvalidLedgerEntryError(
        `Ledger entry amount must be strictly positive, got ${props.money.toString()}`,
      );
    }

    if (props.balanceBefore.isNegative() || props.balanceAfter.isNegative()) {
      throw new InvalidLedgerEntryError('Ledger entry balances cannot be negative');
    }

    if (
      props.money.currency !== props.balanceBefore.currency ||
      props.money.currency !== props.balanceAfter.currency
    ) {
      throw new CurrencyMismatchError(
        props.money.currency,
        props.money.currency !== props.balanceBefore.currency
          ? props.balanceBefore.currency
          : props.balanceAfter.currency,
      );
    }

    const entry = new WalletLedgerEntry(props);
    if (!entry.isBalanced()) {
      throw new InvalidLedgerEntryError(
        `Unbalanced ledger entry for direction ${props.direction}: before=${props.balanceBefore.amount}, amount=${props.money.amount}, after=${props.balanceAfter.amount}`,
      );
    }

    return entry;
  }

  public static rehydrate(props: RehydrateWalletLedgerEntryProps): WalletLedgerEntry {
    return new WalletLedgerEntry(props);
  }

  public isBalanced(): boolean {
    if (!this.money.isPositive()) {
      return false;
    }

    if (this.balanceBefore.isNegative() || this.balanceAfter.isNegative()) {
      return false;
    }

    if (
      this.money.currency !== this.balanceBefore.currency ||
      this.money.currency !== this.balanceAfter.currency
    ) {
      return false;
    }

    if (this.direction === LedgerDirection.CREDIT) {
      return this.balanceBefore.add(this.money).equals(this.balanceAfter);
    }

    return this.balanceBefore.subtract(this.money).equals(this.balanceAfter);
  }
}
