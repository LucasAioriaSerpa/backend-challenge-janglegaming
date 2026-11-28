import { randomUUID } from 'node:crypto';
import type { IdGenerator } from '../../application/ports/id-generator.port';

export class UuidIdGenerator implements IdGenerator {
  public nextId(): string {
    return randomUUID();
  }
}
