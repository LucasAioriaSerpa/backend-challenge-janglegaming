import { createHash } from 'node:crypto';
import { Money, type MoneyProps } from './money';
import type { WagerKind } from '../wagering/wager-kind';

export interface CanonicalWagerPayloadInput {
  readonly providerId: string;
  readonly externalTransactionId: string;
  readonly playerId: string;
  readonly walletId: string;
  readonly roundId: string;
  readonly gameId: string;
  readonly kind: WagerKind;
  readonly money: MoneyProps;
  readonly referenceExternalTransactionId?: string | null | undefined;
}

function normalizeForCanonicalJson(value: unknown): unknown {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') {
    return value;
  }

  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      throw new Error('Cannot canonicalize non-finite number');
    }
    return value;
  }

  if (Array.isArray(value)) {
    return value.map((item) => normalizeForCanonicalJson(item));
  }

  if (typeof value === 'object') {
    const record = value as Record<string, unknown>;
    const sortedKeys = Object.keys(record).sort();
    const normalized: Record<string, unknown> = {};

    for (const key of sortedKeys) {
      const entry = record[key];
      if (entry !== undefined) {
        normalized[key] = normalizeForCanonicalJson(entry);
      }
    }

    return normalized;
  }

  throw new Error(`Unsupported value type in canonical JSON: ${typeof value}`);
}

export function canonicalizeJson(value: unknown): string {
  return JSON.stringify(normalizeForCanonicalJson(value));
}

export function computePayloadHash(input: CanonicalWagerPayloadInput): string {
  const normalizedMoney = Money.fromProps(input.money).toJSON();

  const businessPayload = {
    providerId: input.providerId,
    externalTransactionId: input.externalTransactionId,
    playerId: input.playerId,
    walletId: input.walletId,
    roundId: input.roundId,
    gameId: input.gameId,
    kind: input.kind,
    money: normalizedMoney,
    referenceExternalTransactionId: input.referenceExternalTransactionId ?? null,
  };

  const canonical = canonicalizeJson(businessPayload);
  return createHash('sha256').update(canonical, 'utf8').digest('hex');
}
