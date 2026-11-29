import { BadRequestException, Injectable, type PipeTransform } from '@nestjs/common';
import { InvalidMoneyError } from '../../../domain/shared/domain-error';
import { Money, type MoneyProps } from '../../../domain/shared/money';
import { WagerKind } from '../../../domain/wagering/wager-kind';

const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const EXTERNAL_WAGER_KINDS = new Set<WagerKind>([
  WagerKind.BET,
  WagerKind.WIN,
  WagerKind.LOSS,
  WagerKind.REFUND,
  WagerKind.ROLLBACK,
]);

export interface ValidatedCreateWalletBody {
  readonly playerId: string;
  readonly currency: string;
  readonly initialBalance?: string | undefined;
}

export interface ValidatedSubmitWagerTransactionBody {
  readonly providerId: string;
  readonly externalTransactionId: string;
  readonly playerId: string;
  readonly walletId: string;
  readonly roundId: string;
  readonly gameId: string;
  readonly kind: WagerKind;
  readonly money: MoneyProps;
  readonly referenceExternalTransactionId: string | null;
}

export interface ValidatedLedgerQuery {
  readonly cursor?: string | undefined;
  readonly limit: number;
}

function throwValidationError(details: readonly string[]): never {
  throw new BadRequestException({
    code: 'VALIDATION_ERROR',
    message: 'Request validation failed',
    details,
  });
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function readRequiredNonEmptyString(
  obj: Record<string, unknown>,
  field: string,
  maxLength: number,
  errors: string[],
): string {
  const raw = obj[field];
  if (typeof raw !== 'string') {
    errors.push(`${field} must be a non-empty string`);
    return '';
  }
  const trimmed = raw.trim();
  if (trimmed.length === 0 || trimmed !== raw) {
    errors.push(`${field} must be a trimmed non-empty string`);
    return '';
  }
  if (trimmed.length > maxLength) {
    errors.push(`${field} must not exceed ${maxLength} characters`);
    return '';
  }
  return trimmed;
}

@Injectable()
export class UuidParamPipe implements PipeTransform<string, string> {
  public constructor(private readonly paramName = 'id') {}

  public transform(value: string): string {
    if (typeof value !== 'string' || !UUID_REGEX.test(value)) {
      throwValidationError([`${this.paramName} must be a valid UUID`]);
    }
    return value;
  }
}

@Injectable()
export class NonEmptyStringParamPipe implements PipeTransform<string, string> {
  public constructor(private readonly paramName = 'param') {}

  public transform(value: string): string {
    if (typeof value !== 'string' || value.trim().length === 0) {
      throwValidationError([`${this.paramName} must be a non-empty string`]);
    }
    return value.trim();
  }
}

@Injectable()
export class CreateWalletValidationPipe
  implements PipeTransform<unknown, ValidatedCreateWalletBody>
{
  public transform(value: unknown): ValidatedCreateWalletBody {
    if (!isPlainObject(value)) {
      throwValidationError(['Request body must be a JSON object']);
    }

    const errors: string[] = [];
    const playerId = readRequiredNonEmptyString(value, 'playerId', 100, errors);

    let currency = '';
    let initialBalance: string | undefined;

    if (value.currency !== undefined) {
      if (typeof value.currency !== 'string') {
        errors.push('currency must be an ISO-4217 3-letter string');
      } else {
        currency = value.currency;
      }
    }

    if (value.initialBalance !== undefined) {
      if (!isPlainObject(value.initialBalance)) {
        errors.push('initialBalance must be an object with { amount, currency }');
      } else {
        const rawAmount = value.initialBalance.amount;
        const rawCurrency = value.initialBalance.currency;

        if (typeof rawAmount !== 'string') {
          errors.push('initialBalance.amount must be a decimal string (never a number)');
        }
        if (typeof rawCurrency !== 'string') {
          errors.push('initialBalance.currency must be an ISO-4217 string');
        }

        if (typeof rawAmount === 'string' && typeof rawCurrency === 'string') {
          if (currency !== '' && currency !== rawCurrency) {
            errors.push('currency must match initialBalance.currency');
          }
          try {
            const money = Money.from(rawAmount, rawCurrency);
            currency = money.currency;
            initialBalance = money.amount;
          } catch (error: unknown) {
            if (error instanceof InvalidMoneyError) {
              errors.push(error.message);
            } else {
              errors.push('Invalid initialBalance money payload');
            }
          }
        }
      }
    } else if (currency === '') {
      errors.push('Either initialBalance or currency must be provided');
    } else {
      try {
        currency = Money.zero(currency).currency;
      } catch (error: unknown) {
        if (error instanceof InvalidMoneyError) {
          errors.push(error.message);
        } else {
          errors.push('Invalid currency');
        }
      }
    }

    if (errors.length > 0) {
      throwValidationError(errors);
    }

    return {
      playerId,
      currency,
      ...(initialBalance !== undefined ? { initialBalance } : {}),
    };
  }
}

@Injectable()
export class SubmitWagerTransactionValidationPipe
  implements PipeTransform<unknown, ValidatedSubmitWagerTransactionBody>
{
  public transform(value: unknown): ValidatedSubmitWagerTransactionBody {
    if (!isPlainObject(value)) {
      throwValidationError(['Request body must be a JSON object']);
    }

    const errors: string[] = [];

    const providerId = readRequiredNonEmptyString(value, 'providerId', 100, errors);
    const externalTransactionId = readRequiredNonEmptyString(
      value,
      'externalTransactionId',
      150,
      errors,
    );
    const playerId = readRequiredNonEmptyString(value, 'playerId', 100, errors);
    const walletId = readRequiredNonEmptyString(value, 'walletId', 64, errors);
    if (walletId && !UUID_REGEX.test(walletId)) {
      errors.push('walletId must be a valid UUID');
    }
    const roundId = readRequiredNonEmptyString(value, 'roundId', 150, errors);
    const gameId = readRequiredNonEmptyString(value, 'gameId', 150, errors);

    let parsedKind: WagerKind = WagerKind.BET;
    if (typeof value.kind !== 'string') {
      errors.push('kind must be one of BET, WIN, LOSS, REFUND, ROLLBACK');
    } else if (value.kind === WagerKind.OPENING) {
      errors.push('Transaction kind OPENING is internal and cannot be submitted via HTTP API');
    } else if (!EXTERNAL_WAGER_KINDS.has(value.kind as WagerKind)) {
      errors.push(`Unsupported transaction kind: ${value.kind}`);
    } else {
      parsedKind = value.kind as WagerKind;
    }

    let parsedMoneyProps: MoneyProps = { amount: '0.00', currency: 'BRL' };
    if (!isPlainObject(value.money)) {
      errors.push('money must be an object with { amount, currency }');
    } else {
      const rawAmount = value.money.amount;
      const rawCurrency = value.money.currency;

      if (typeof rawAmount !== 'string') {
        errors.push('money.amount must be a decimal string (never a number)');
      }
      if (typeof rawCurrency !== 'string') {
        errors.push('money.currency must be an ISO-4217 string');
      }

      if (typeof rawAmount === 'string' && typeof rawCurrency === 'string') {
        try {
          const money = Money.from(rawAmount, rawCurrency);
          if (parsedKind !== WagerKind.LOSS && !money.isPositive()) {
            errors.push(`Transaction kind ${parsedKind} requires strictly positive money.amount`);
          }
          parsedMoneyProps = money.toJSON();
        } catch (error: unknown) {
          if (error instanceof InvalidMoneyError) {
            errors.push(error.message);
          } else {
            errors.push('Invalid money payload');
          }
        }
      }
    }

    let referenceExternalTransactionId: string | null = null;
    if (
      value.referenceExternalTransactionId !== undefined &&
      value.referenceExternalTransactionId !== null
    ) {
      if (typeof value.referenceExternalTransactionId !== 'string') {
        errors.push('referenceExternalTransactionId must be a string when provided');
      } else {
        const trimmedRef = value.referenceExternalTransactionId.trim();
        if (trimmedRef.length === 0 || trimmedRef !== value.referenceExternalTransactionId) {
          errors.push('referenceExternalTransactionId cannot be empty or have surrounding whitespace');
        } else if (trimmedRef.length > 150) {
          errors.push('referenceExternalTransactionId must not exceed 150 characters');
        } else {
          referenceExternalTransactionId = trimmedRef;
        }
      }
    }

    if (
      (parsedKind === WagerKind.REFUND || parsedKind === WagerKind.ROLLBACK) &&
      referenceExternalTransactionId === null
    ) {
      errors.push(`Transaction kind ${parsedKind} requires referenceExternalTransactionId`);
    }

    if (errors.length > 0) {
      throwValidationError(errors);
    }

    return {
      providerId,
      externalTransactionId,
      playerId,
      walletId,
      roundId,
      gameId,
      kind: parsedKind,
      money: parsedMoneyProps,
      referenceExternalTransactionId,
    };
  }
}

@Injectable()
export class LedgerQueryValidationPipe implements PipeTransform<unknown, ValidatedLedgerQuery> {
  public transform(value: unknown): ValidatedLedgerQuery {
    if (!isPlainObject(value)) {
      return { limit: 50 };
    }

    const errors: string[] = [];
    let cursor: string | undefined;

    if (value.cursor !== undefined) {
      if (typeof value.cursor !== 'string' || value.cursor.trim().length === 0) {
        errors.push('cursor must be a non-empty string');
      } else {
        cursor = value.cursor.trim();
      }
    }

    let limit = 50;
    if (value.limit !== undefined) {
      const rawLimit =
        typeof value.limit === 'string' && value.limit.trim().length > 0
          ? Number(value.limit)
          : typeof value.limit === 'number'
            ? value.limit
            : Number.NaN;

      if (!Number.isInteger(rawLimit) || rawLimit < 1 || rawLimit > 100) {
        errors.push('limit must be an integer between 1 and 100');
      } else {
        limit = rawLimit;
      }
    }

    if (errors.length > 0) {
      throwValidationError(errors);
    }

    return {
      ...(cursor !== undefined ? { cursor } : {}),
      limit,
    };
  }
}
