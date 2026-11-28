import { Type, type EntityProperty, type Platform } from '@mikro-orm/core';
import Decimal from 'decimal.js';

/**
 * Mapeia colunas PostgreSQL numeric(19,2) estritamente como string de 2 casas decimais,
 * garantindo que valores monetários nunca passem por number/float/double.
 */
export class NumericDecimalType extends Type<string, string> {
  public override convertToDatabaseValue(value: string): string {
    if (typeof value !== 'string') {
      throw new Error(`NumericDecimalType expected string, received ${typeof value}`);
    }

    const parsed = new Decimal(value);
    if (!parsed.isFinite()) {
      throw new Error(`NumericDecimalType received non-finite value: ${value}`);
    }

    return parsed.toFixed(2);
  }

  public override convertToJSValue(value: string): string {
    if (typeof value !== 'string') {
      throw new Error(`NumericDecimalType expected string from DB, received ${typeof value}`);
    }

    const parsed = new Decimal(value);
    if (!parsed.isFinite()) {
      throw new Error(`NumericDecimalType received non-finite DB value: ${value}`);
    }

    return parsed.toFixed(2);
  }

  public override getColumnType(_prop: EntityProperty, _platform: Platform): string {
    return 'numeric(19,2)';
  }

  public override compareAsType(): string {
    return 'string';
  }

  public override compareValues(a: string, b: string): boolean {
    return new Decimal(a).equals(new Decimal(b));
  }
}
