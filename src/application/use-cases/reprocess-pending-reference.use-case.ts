import { WagerStatus } from '../../domain/wagering/wager-status';
import type {
  ReprocessPendingReferenceCommand,
  ReprocessPendingReferenceResult,
} from '../dtos/wager-transaction.dto';
import type { Clock } from '../ports/clock.port';
import type { IdGenerator } from '../ports/id-generator.port';
import type { TransactionRunner } from '../ports/transaction-runner.port';
import {
  DEFAULT_PENDING_REFERENCE_MAX_ATTEMPTS,
  DEFAULT_PENDING_REFERENCE_TTL_HOURS,
  settleTransactionAgainstWallet,
} from './settle-transaction.helper';

const DEFAULT_BATCH_SIZE = 50;

export class ReprocessPendingReferenceUseCase {
  public constructor(
    private readonly transactionRunner: TransactionRunner,
    private readonly clock: Clock,
    private readonly idGenerator: IdGenerator,
  ) {}

  public async execute(
    command: ReprocessPendingReferenceCommand = {},
  ): Promise<ReprocessPendingReferenceResult> {
    const batchSize = command.batchSize ?? DEFAULT_BATCH_SIZE;
    const maxAttempts = command.maxAttempts ?? DEFAULT_PENDING_REFERENCE_MAX_ATTEMPTS;
    const ttlHours = command.ttlHours ?? DEFAULT_PENDING_REFERENCE_TTL_HOURS;
    const baseDelayMs = command.baseDelayMs;
    const scanNow = this.clock.now();

    const candidateIds = await this.transactionRunner.runInTransaction(async (repos) => {
      return repos.wagerTransactions.findPendingReferenceCandidates(scanNow, batchSize);
    });

    let processed = 0;
    let rejected = 0;
    let rescheduled = 0;
    let skipped = 0;

    for (const txId of candidateIds) {
      const outcome = await this.transactionRunner.runInTransaction<
        'processed' | 'rejected' | 'rescheduled' | 'skipped'
      >(async (repos) => {
        const preview = await repos.wagerTransactions.findById(txId);
        if (!preview || preview.status !== WagerStatus.PENDING_REFERENCE) {
          return 'skipped';
        }

        // Ordem canônica de lock: wallet -> wager_transaction (evita deadlock com ProcessWagerTransaction)
        const wallet = await repos.wallets.findByIdForUpdate(preview.walletId);
        if (!wallet) {
          return 'skipped';
        }

        const tx = await repos.wagerTransactions.findByIdForUpdate(txId);
        if (!tx || tx.status !== WagerStatus.PENDING_REFERENCE) {
          return 'skipped';
        }

        const attemptNow = this.clock.now();
        if (tx.nextAttemptAt !== null && tx.nextAttemptAt.getTime() > attemptNow.getTime()) {
          return 'skipped';
        }

        const result = await settleTransactionAgainstWallet({
          repos,
          idGenerator: this.idGenerator,
          wallet,
          transaction: tx,
          now: attemptNow,
          correlationId: command.correlationId ?? tx.id,
          causationId: tx.id,
          mode: 'retry',
          maxAttempts,
          ttlHours,
          baseDelayMs,
        });

        if (result.outcome === 'pendingReference') {
          throw new Error('Unexpected pendingReference outcome during retry settlement');
        }

        return result.outcome;
      });

      switch (outcome) {
        case 'processed':
          processed += 1;
          break;
        case 'rejected':
          rejected += 1;
          break;
        case 'rescheduled':
          rescheduled += 1;
          break;
        case 'skipped':
          skipped += 1;
          break;
      }
    }

    return {
      scanned: candidateIds.length,
      processed,
      rejected,
      rescheduled,
      skipped,
    };
  }
}
