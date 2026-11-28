import { FailureCode } from './failure-code';

export abstract class DomainError extends Error {
  public readonly code: string;
  public readonly failureCode: FailureCode | undefined;

  protected constructor(message: string, code: string, failureCode?: FailureCode) {
    super(message);
    this.name = new.target.name;
    this.code = code;
    this.failureCode = failureCode;
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

export class InvalidMoneyError extends DomainError {
  public constructor(message: string) {
    super(message, 'INVALID_MONEY');
  }
}

export class CurrencyMismatchError extends DomainError {
  public constructor(expectedCurrency: string, actualCurrency: string) {
    super(
      `Currency mismatch: expected ${expectedCurrency}, received ${actualCurrency}`,
      'CURRENCY_MISMATCH',
      FailureCode.CURRENCY_MISMATCH,
    );
  }
}

export class InvalidWalletOperationError extends DomainError {
  public constructor(message: string) {
    super(message, 'INVALID_WALLET_OPERATION');
  }
}

export class InsufficientFundsError extends DomainError {
  public constructor(
    message: string,
    failureCode: FailureCode.INSUFFICIENT_FUNDS | FailureCode.REVERSAL_WOULD_OVERDRAW = FailureCode.INSUFFICIENT_FUNDS,
  ) {
    super(message, failureCode, failureCode);
  }
}

export class InvalidLedgerEntryError extends DomainError {
  public constructor(message: string) {
    super(message, 'INVALID_LEDGER_ENTRY');
  }
}

export class InvalidTransactionStateError extends DomainError {
  public constructor(message: string) {
    super(message, 'INVALID_TRANSACTION_STATE');
  }
}

export class InvalidTransactionOperationError extends DomainError {
  public constructor(message: string) {
    super(message, 'INVALID_TRANSACTION_OPERATION');
  }
}

export class BusinessRuleViolationError extends DomainError {
  public constructor(failureCode: FailureCode, message: string) {
    super(message, failureCode, failureCode);
  }
}

export class InvalidInboxMessageError extends DomainError {
  public constructor(message: string) {
    super(message, 'INVALID_INBOX_MESSAGE');
  }
}

export class InvalidOutboxMessageError extends DomainError {
  public constructor(message: string) {
    super(message, 'INVALID_OUTBOX_MESSAGE');
  }
}
