import { Type, type EntityProperty, type Platform } from '@mikro-orm/core';
import Decimal from 'decimal.js';

function normalize(value: string, label: string): string {
  if (typeof value !== 'string') {
    throw new Error(`NumericDecimalType expected string ${label}, received ${typeof value}`);
  }
  const parsed = new Decimal(value);
  if (!parsed.isFinite()) {
    throw new Error(`NumericDecimalType received non-finite ${label} value: ${value}`);
  }
  return parsed.toFixed(2);
}

export class NumericDecimalType extends Type<string | null, string | null> {
  public override convertToDatabaseValue(value: string | null | undefined): string | null {
    if (value === null || value === undefined) {
      return null;
    }
    return normalize(value, 'for database');
  }

  public override convertToJSValue(value: string | null | undefined): string | null {
    if (value === null || value === undefined) {
      return null;
    }
    return normalize(value, 'from database');
  }

  public override getColumnType(_prop: EntityProperty, _platform: Platform): string {
    return 'numeric(19,2)';
  }

  public override compareAsType(): string {
    return 'string';
  }

  public override compareValues(a: string | null, b: string | null): boolean {
    if (a === null || b === null) {
      return a === b;
    }
    return new Decimal(a).equals(new Decimal(b));
  }
}
