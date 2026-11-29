export interface PublishOutboxBatchCommand {
  readonly batchSize?: number | undefined;
  readonly maxAttempts?: number | undefined;
}

export interface PublishOutboxBatchResult {
  readonly claimed: number;
  readonly published: number;
  readonly failed: number;
  readonly exhausted: number;
  readonly abortedEarly: boolean;
}
