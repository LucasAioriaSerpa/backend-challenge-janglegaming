import {
  CurrencyMismatchError,
  InsufficientFundsError,
  InvalidWalletOperationError,
} from '../shared/domain-error';
import { FailureCode } from '../shared/failure-code';
import { Money } from '../shared/money';
import { LedgerDirection } from './ledger-direction';
import { WalletLedgerEntry } from './wallet-ledger-entry';

export interface OpenWalletProps {
  readonly id: string;
  readonly playerId: string;
  readonly currency: string;
  readonly initialBalance?: Money | undefined;
  readonly openingTransactionId?: string | undefined;
  readonly openingLedgerEntryId?: string | undefined;
  readonly now: Date;
}

export interface OpenWalletResult {
  readonly wallet: Wallet;
  readonly ledgerEntry: WalletLedgerEntry | null;
}

export interface RehydrateWalletProps {
  readonly id: string;
  readonly playerId: string;
  readonly currency: string;
  readonly balance: Money;
  readonly version: number;
  readonly createdAt: Date;
  readonly updatedAt: Date;
}

export interface WalletDebitProps {
  readonly amount: Money;
  readonly transactionId: string;
  readonly ledgerEntryId: string;
  readonly now: Date;
  readonly insufficientFundsCode?:
    | FailureCode.INSUFFICIENT_FUNDS
    | FailureCode.REVERSAL_WOULD_OVERDRAW
    | undefined;
}

export interface WalletCreditProps {
  readonly amount: Money;
  readonly transactionId: string;
  readonly ledgerEntryId: string;
  readonly now: Date;
}

export class Wallet {
  private readonly _id: string;
  private readonly _playerId: string;
  private readonly _currency: string;
  private _balance: Money;
  private _version: number;
  private readonly _createdAt: Date;
  private _updatedAt: Date;

  private constructor(props: RehydrateWalletProps) {
    this._id = props.id;
    this._playerId = props.playerId;
    this._currency = props.currency;
    this._balance = props.balance;
    this._version = props.version;
    this._createdAt = new Date(props.createdAt.getTime());
    this._updatedAt = new Date(props.updatedAt.getTime());
  }

  public static open(props: OpenWalletProps): OpenWalletResult {
    if (!props.id || !props.playerId || props.playerId.trim().length === 0) {
      throw new InvalidWalletOperationError('Wallet requires non-empty id and playerId');
    }

    const zeroBalance = Money.zero(props.currency);
    const initialBalance = props.initialBalance ?? zeroBalance;

    if (initialBalance.currency !== zeroBalance.currency) {
      throw new CurrencyMismatchError(zeroBalance.currency, initialBalance.currency);
    }

    if (initialBalance.isNegative()) {
      throw new InvalidWalletOperationError('Initial wallet balance cannot be negative');
    }

    const wallet = new Wallet({
      id: props.id,
      playerId: props.playerId,
      currency: zeroBalance.currency,
      balance: initialBalance,
      version: 1,
      createdAt: props.now,
      updatedAt: props.now,
    });

    if (initialBalance.isPositive()) {
      if (!props.openingTransactionId || !props.openingLedgerEntryId) {
        throw new InvalidWalletOperationError(
          'Opening a wallet with positive balance requires openingTransactionId and openingLedgerEntryId',
        );
      }

      const ledgerEntry = WalletLedgerEntry.create({
        id: props.openingLedgerEntryId,
        walletId: wallet._id,
        transactionId: props.openingTransactionId,
        direction: LedgerDirection.CREDIT,
        money: initialBalance,
        balanceBefore: zeroBalance,
        balanceAfter: initialBalance,
        createdAt: props.now,
      });

      return { wallet, ledgerEntry };
    }

    return { wallet, ledgerEntry: null };
  }

  public static rehydrate(props: RehydrateWalletProps): Wallet {
    return new Wallet(props);
  }

  public get id(): string {
    return this._id;
  }

  public get playerId(): string {
    return this._playerId;
  }

  public get currency(): string {
    return this._currency;
  }

  public get balance(): Money {
    return this._balance;
  }

  public get version(): number {
    return this._version;
  }

  public get createdAt(): Date {
    return new Date(this._createdAt.getTime());
  }

  public get updatedAt(): Date {
    return new Date(this._updatedAt.getTime());
  }

  public debit(props: WalletDebitProps): WalletLedgerEntry {
    this.assertOperationCurrency(props.amount);

    if (!props.amount.isPositive()) {
      throw new InvalidWalletOperationError('Debit amount must be strictly positive');
    }

    if (this._balance.isLessThan(props.amount)) {
      throw new InsufficientFundsError(
        `Insufficient funds on wallet ${this._id}: balance=${this._balance.amount}, requested=${props.amount.amount}`,
        props.insufficientFundsCode ?? FailureCode.INSUFFICIENT_FUNDS,
      );
    }

    const balanceBefore = this._balance;
    const balanceAfter = balanceBefore.subtract(props.amount);

    const entry = WalletLedgerEntry.create({
      id: props.ledgerEntryId,
      walletId: this._id,
      transactionId: props.transactionId,
      direction: LedgerDirection.DEBIT,
      money: props.amount,
      balanceBefore,
      balanceAfter,
      createdAt: props.now,
    });

    this._balance = balanceAfter;
    this._version += 1;
    this._updatedAt = new Date(props.now.getTime());

    return entry;
  }

  public credit(props: WalletCreditProps): WalletLedgerEntry {
    this.assertOperationCurrency(props.amount);

    if (!props.amount.isPositive()) {
      throw new InvalidWalletOperationError('Credit amount must be strictly positive');
    }

    const balanceBefore = this._balance;
    const balanceAfter = balanceBefore.add(props.amount);

    const entry = WalletLedgerEntry.create({
      id: props.ledgerEntryId,
      walletId: this._id,
      transactionId: props.transactionId,
      direction: LedgerDirection.CREDIT,
      money: props.amount,
      balanceBefore,
      balanceAfter,
      createdAt: props.now,
    });

    this._balance = balanceAfter;
    this._version += 1;
    this._updatedAt = new Date(props.now.getTime());

    return entry;
  }

  private assertOperationCurrency(amount: Money): void {
    if (amount.currency !== this._currency) {
      throw new CurrencyMismatchError(this._currency, amount.currency);
    }
  }
}
