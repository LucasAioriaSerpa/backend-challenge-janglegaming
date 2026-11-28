import Decimal from 'decimal.js';
import { CurrencyMismatchError, InvalidMoneyError } from './domain-error';

export interface MoneyProps {
  readonly amount: string;
  readonly currency: string;
}

const CURRENCY_REGEX = /^[A-Z]{3}$/;
const INPUT_AMOUNT_REGEX = /^(0|[1-9]\d*)(\.\d{1,2})?$/;
const PERSISTED_AMOUNT_REGEX = /^-?(0|[1-9]\d*)(\.\d{1,2})?$/;

export class Money {
  private readonly value: Decimal;
  private readonly _currency: string;

  private constructor(value: Decimal, currency: string) {
    this.value = value.toDecimalPlaces(2);
    this._currency = currency;
    Object.freeze(this);
  }

  public static from(amount: string, currency: string): Money {
    const validatedCurrency = Money.validateCurrency(currency);

    if (typeof amount !== 'string') {
      throw new InvalidMoneyError('Money amount must be a string');
    }

    if (amount.length === 0 || amount.trim() !== amount) {
      throw new InvalidMoneyError('Money amount cannot be empty or contain surrounding whitespace');
    }

    if (/[eE]/.test(amount)) {
      throw new InvalidMoneyError(`Scientific notation is not allowed for Money: ${amount}`);
    }

    if (amount.startsWith('-')) {
      throw new InvalidMoneyError(`Negative money amount is not allowed in input contracts: ${amount}`);
    }

    if (!INPUT_AMOUNT_REGEX.test(amount)) {
      throw new InvalidMoneyError(
        `Invalid money amount format "${amount}". Expected non-negative decimal string with up to 2 decimal places.`,
      );
    }

    const parsed = new Decimal(amount);
    if (!parsed.isFinite()) {
      throw new InvalidMoneyError(`Money amount must be finite: ${amount}`);
    }

    return new Money(parsed, validatedCurrency);
  }

  public static fromProps(props: MoneyProps): Money {
    return Money.from(props.amount, props.currency);
  }

  public static zero(currency: string): Money {
    const validatedCurrency = Money.validateCurrency(currency);
    return new Money(new Decimal(0), validatedCurrency);
  }

  public static rehydrate(amount: string, currency: string): Money {
    const validatedCurrency = Money.validateCurrency(currency);

    if (typeof amount !== 'string' || !PERSISTED_AMOUNT_REGEX.test(amount)) {
      throw new InvalidMoneyError(`Invalid persisted money amount: ${String(amount)}`);
    }

    const parsed = new Decimal(amount);
    if (!parsed.isFinite()) {
      throw new InvalidMoneyError(`Persisted money amount must be finite: ${amount}`);
    }

    return new Money(parsed, validatedCurrency);
  }

  private static validateCurrency(currency: string): string {
    if (typeof currency !== 'string' || !CURRENCY_REGEX.test(currency)) {
      throw new InvalidMoneyError(`Invalid ISO-4217 currency code: ${String(currency)}`);
    }
    return currency;
  }

  public get amount(): string {
    const fixed = this.value.toFixed(2);
    return fixed === '-0.00' ? '0.00' : fixed;
  }

  public get currency(): string {
    return this._currency;
  }

  public add(other: Money): Money {
    this.assertSameCurrency(other);
    return new Money(this.value.plus(other.value), this._currency);
  }

  public subtract(other: Money): Money {
    this.assertSameCurrency(other);
    return new Money(this.value.minus(other.value), this._currency);
  }

  public negate(): Money {
    if (this.value.isZero()) {
      return new Money(new Decimal(0), this._currency);
    }
    return new Money(this.value.negated(), this._currency);
  }

  public isZero(): boolean {
    return this.value.isZero();
  }

  public isPositive(): boolean {
    return this.value.greaterThan(0);
  }

  public isNegative(): boolean {
    return this.value.lessThan(0);
  }

  public isLessThan(other: Money): boolean {
    this.assertSameCurrency(other);
    return this.value.lessThan(other.value);
  }

  public equals(other: Money): boolean {
    this.assertSameCurrency(other);
    return this.value.equals(other.value);
  }

  public toJSON(): MoneyProps {
    return {
      amount: this.amount,
      currency: this._currency,
    };
  }

  public toString(): string {
    return `${this.amount} ${this._currency}`;
  }

  private assertSameCurrency(other: Money): void {
    if (this._currency !== other._currency) {
      throw new CurrencyMismatchError(this._currency, other._currency);
    }
  }
}
