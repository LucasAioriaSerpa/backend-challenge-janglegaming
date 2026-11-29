import type {
  PublishOutboxBatchCommand,
  PublishOutboxBatchResult,
} from '../dtos/outbox.dto';
import type { Clock } from '../ports/clock.port';
import type { MessagePublisher } from '../ports/message-publisher.port';
import type { TransactionRunner } from '../ports/transaction-runner.port';

const DEFAULT_OUTBOX_BATCH_SIZE = 50;
const DEFAULT_OUTBOX_MAX_ATTEMPTS = 10;

export class PublishOutboxBatchUseCase {
  public constructor(
    private readonly transactionRunner: TransactionRunner,
    private readonly messagePublisher: MessagePublisher,
    private readonly clock: Clock,
  ) {}

  public async execute(
    command: PublishOutboxBatchCommand = {},
  ): Promise<PublishOutboxBatchResult> {
    const batchSize = command.batchSize ?? DEFAULT_OUTBOX_BATCH_SIZE;
    const maxAttempts = command.maxAttempts ?? DEFAULT_OUTBOX_MAX_ATTEMPTS;
    const claimNow = this.clock.now();

    return this.transactionRunner.runInTransaction<PublishOutboxBatchResult>(async (repos) => {
      const batch = await repos.outbox.claimPendingBatch(claimNow, batchSize, maxAttempts);

      if (batch.length === 0) {
        return {
          claimed: 0,
          published: 0,
          failed: 0,
          exhausted: 0,
          abortedEarly: false,
        };
      }

      let published = 0;
      let failed = 0;
      let exhausted = 0;
      let abortedEarly = false;

      for (const message of batch) {
        const attemptNow = this.clock.now();

        try {
          await this.messagePublisher.publish(message);
          message.markPublished(attemptNow);
          await repos.outbox.markPublished(message.id, attemptNow);
          published += 1;
        } catch {
          message.scheduleRetry(attemptNow);
          await repos.outbox.scheduleRetry(message);
          failed += 1;
          if (message.attempts >= maxAttempts) {
            exhausted += 1;
          }
          abortedEarly = true;
          break;
        }
      }

      return {
        claimed: batch.length,
        published,
        failed,
        exhausted,
        abortedEarly,
      };
    });
  }
}
