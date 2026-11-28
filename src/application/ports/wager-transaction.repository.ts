import type { WagerKind } from '../../domain/wagering/wager-kind';
import type { WagerTransaction } from '../../domain/wagering/wager-transaction';

export type InsertWagerTransactionResult =
  | { readonly inserted: true; readonly transaction: WagerTransaction }
  | { readonly inserted: false; readonly existing: WagerTransaction };

export interface WagerTransactionRepository {
  insertIfAbsent(transaction: WagerTransaction): Promise<InsertWagerTransactionResult>;
  findById(id: string): Promise<WagerTransaction | null>;
  findByIdForUpdate(id: string): Promise<WagerTransaction | null>;
  findByProviderExternalId(
    providerId: string,
    externalTransactionId: string,
  ): Promise<WagerTransaction | null>;
  findByIdempotencyKey(idempotencyKey: string): Promise<WagerTransaction | null>;
  findProcessedReversal(
    referenceTransactionId: string,
    kind: WagerKind.REFUND | WagerKind.ROLLBACK,
  ): Promise<WagerTransaction | null>;
  findPendingReferenceCandidates(now: Date, limit: number): Promise<readonly string[]>;
  save(transaction: WagerTransaction): Promise<void>;
}
