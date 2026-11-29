import type { OutboxMessage } from '../../domain/messaging/outbox-message';

export interface OutboxLagMetrics {
  readonly pendingCount: number;
  readonly oldestLagSeconds: number;
}

export interface OutboxRepository {
  enqueue(messages: readonly OutboxMessage[]): Promise<void>;
  claimPendingBatch(now: Date, limit: number, maxAttempts?: number): Promise<OutboxMessage[]>;
  markPublished(id: string, publishedAt: Date): Promise<void>;
  scheduleRetry(message: OutboxMessage): Promise<void>;
  getLagMetrics(now: Date): Promise<OutboxLagMetrics>;
}
