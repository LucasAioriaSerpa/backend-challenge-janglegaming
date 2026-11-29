import type { MessageAttributeValue } from '@aws-sdk/client-sqs';
import { computePayloadHash } from '../../../domain/shared/canonical-hash';
import { InvalidMoneyError } from '../../../domain/shared/domain-error';
import { Money, type MoneyProps } from '../../../domain/shared/money';
import { WagerKind } from '../../../domain/wagering/wager-kind';

const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const SUPPORTED_MESSAGE_TYPE = 'WagerTransactionRequested';
const EXTERNAL_WAGER_KINDS = new Set<WagerKind>([
  WagerKind.BET,
  WagerKind.WIN,
  WagerKind.LOSS,
  WagerKind.REFUND,
  WagerKind.ROLLBACK,
]);

export class PermanentMessageError extends Error {
  public readonly reasonCode: string;

  public constructor(reasonCode: string, message: string) {
    super(message);
    this.name = 'PermanentMessageError';
    this.reasonCode = reasonCode;
    Object.setPrototypeOf(this, PermanentMessageError.prototype);
  }
}

export interface ParsedSqsWagerMessage {
  readonly messageId: string;
  readonly type: string;
  readonly occurredAt: string | null;
  readonly correlationId: string;
  readonly causationId: string;
  readonly inboxPayloadHash: string;
  readonly data: {
    readonly providerId: string;
    readonly externalTransactionId: string;
    readonly idempotencyKey: string;
    readonly playerId: string;
    readonly walletId: string;
    readonly roundId: string;
    readonly gameId: string;
    readonly kind: WagerKind;
    readonly money: MoneyProps;
    readonly referenceExternalTransactionId: string | null;
  };
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function readRequiredTrimmedString(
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

export function parseSqsWagerMessage(
  rawBody: string | undefined,
  messageAttributes?: Record<string, MessageAttributeValue>,
): ParsedSqsWagerMessage {
  if (typeof rawBody !== 'string' || rawBody.trim().length === 0) {
    throw new PermanentMessageError('EMPTY_MESSAGE_BODY', 'SQS message body is empty');
  }

  let parsedUnknown: unknown;
  try {
    parsedUnknown = JSON.parse(rawBody);
  } catch {
    throw new PermanentMessageError('INVALID_JSON', 'SQS message body is not valid JSON');
  }

  if (!isPlainObject(parsedUnknown)) {
    throw new PermanentMessageError('INVALID_ENVELOPE', 'SQS message body must be a JSON object');
  }

  const errors: string[] = [];
  const messageId = readRequiredTrimmedString(parsedUnknown, 'messageId', 255, errors);
  const type = readRequiredTrimmedString(parsedUnknown, 'type', 120, errors);
  if (type !== '' && type !== SUPPORTED_MESSAGE_TYPE) {
    errors.push(`Unsupported SQS message type: ${type}`);
  }

  let occurredAt: string | null = null;
  if (parsedUnknown.occurredAt !== undefined && parsedUnknown.occurredAt !== null) {
    if (typeof parsedUnknown.occurredAt !== 'string' || Number.isNaN(Date.parse(parsedUnknown.occurredAt))) {
      errors.push('occurredAt must be a valid ISO-8601 timestamp');
    } else {
      occurredAt = parsedUnknown.occurredAt;
    }
  }

  if (!isPlainObject(parsedUnknown.data)) {
    errors.push('data must be a JSON object');
  }

  if (errors.length > 0 || !isPlainObject(parsedUnknown.data)) {
    throw new PermanentMessageError('INVALID_ENVELOPE', errors.join('; '));
  }

  const data = parsedUnknown.data;
  const providerId = readRequiredTrimmedString(data, 'providerId', 100, errors);
  const externalTransactionId = readRequiredTrimmedString(
    data,
    'externalTransactionId',
    150,
    errors,
  );
  const playerId = readRequiredTrimmedString(data, 'playerId', 100, errors);
  const walletId = readRequiredTrimmedString(data, 'walletId', 64, errors);
  if (walletId !== '' && !UUID_REGEX.test(walletId)) {
    errors.push('data.walletId must be a valid UUID');
  }
  const roundId = readRequiredTrimmedString(data, 'roundId', 150, errors);
  const gameId = readRequiredTrimmedString(data, 'gameId', 150, errors);

  let idempotencyKey = '';
  if (data.idempotencyKey !== undefined && data.idempotencyKey !== null) {
    idempotencyKey = readRequiredTrimmedString(data, 'idempotencyKey', 255, errors);
  } else if (providerId !== '' && externalTransactionId !== '') {
    idempotencyKey = `${providerId}:${externalTransactionId}`;
  }

  let kind: WagerKind = WagerKind.BET;
  if (typeof data.kind !== 'string') {
    errors.push('data.kind must be one of BET, WIN, LOSS, REFUND, ROLLBACK');
  } else if (data.kind === WagerKind.OPENING) {
    errors.push('Transaction kind OPENING is internal and forbidden on SQS');
  } else if (!EXTERNAL_WAGER_KINDS.has(data.kind as WagerKind)) {
    errors.push(`Unsupported data.kind: ${data.kind}`);
  } else {
    kind = data.kind as WagerKind;
  }

  let moneyProps: MoneyProps = { amount: '0.00', currency: 'BRL' };
  if (!isPlainObject(data.money)) {
    errors.push('data.money must be an object with { amount, currency }');
  } else {
    const rawAmount = data.money.amount;
    const rawCurrency = data.money.currency;
    if (typeof rawAmount !== 'string') {
      errors.push('data.money.amount must be a decimal string (never a number)');
    }
    if (typeof rawCurrency !== 'string') {
      errors.push('data.money.currency must be an ISO-4217 string');
    }

    if (typeof rawAmount === 'string' && typeof rawCurrency === 'string') {
      try {
        const money = Money.from(rawAmount, rawCurrency);
        if (kind !== WagerKind.LOSS && !money.isPositive()) {
          errors.push(`Transaction kind ${kind} requires strictly positive money.amount`);
        }
        moneyProps = money.toJSON();
      } catch (error: unknown) {
        if (error instanceof InvalidMoneyError) {
          errors.push(error.message);
        } else {
          errors.push('Invalid data.money payload');
        }
      }
    }
  }

  let referenceExternalTransactionId: string | null = null;
  if (
    data.referenceExternalTransactionId !== undefined &&
    data.referenceExternalTransactionId !== null
  ) {
    if (typeof data.referenceExternalTransactionId !== 'string') {
      errors.push('data.referenceExternalTransactionId must be a string when provided');
    } else {
      const trimmedRef = data.referenceExternalTransactionId.trim();
      if (trimmedRef.length === 0 || trimmedRef !== data.referenceExternalTransactionId) {
        errors.push('data.referenceExternalTransactionId cannot be empty or have surrounding whitespace');
      } else if (trimmedRef.length > 150) {
        errors.push('data.referenceExternalTransactionId must not exceed 150 characters');
      } else {
        referenceExternalTransactionId = trimmedRef;
      }
    }
  }

  if (
    (kind === WagerKind.REFUND || kind === WagerKind.ROLLBACK) &&
    referenceExternalTransactionId === null
  ) {
    errors.push(`Transaction kind ${kind} requires data.referenceExternalTransactionId`);
  }

  if (errors.length > 0) {
    throw new PermanentMessageError('SCHEMA_VALIDATION_ERROR', errors.join('; '));
  }

  const attrCorrelation = messageAttributes?.correlationId?.StringValue?.trim();
  const bodyCorrelation =
    typeof parsedUnknown.correlationId === 'string' && parsedUnknown.correlationId.trim().length > 0
      ? parsedUnknown.correlationId.trim()
      : undefined;
  const correlationId = bodyCorrelation ?? (attrCorrelation || messageId);

  const bodyCausation =
    typeof parsedUnknown.causationId === 'string' && parsedUnknown.causationId.trim().length > 0
      ? parsedUnknown.causationId.trim()
      : undefined;
  const causationId = bodyCausation ?? messageId;

  const inboxPayloadHash = computePayloadHash({
    providerId,
    externalTransactionId,
    playerId,
    walletId,
    roundId,
    gameId,
    kind,
    money: moneyProps,
    referenceExternalTransactionId,
  });

  return {
    messageId,
    type,
    occurredAt,
    correlationId,
    causationId,
    inboxPayloadHash,
    data: {
      providerId,
      externalTransactionId,
      idempotencyKey,
      playerId,
      walletId,
      roundId,
      gameId,
      kind,
      money: moneyProps,
      referenceExternalTransactionId,
    },
  };
}
