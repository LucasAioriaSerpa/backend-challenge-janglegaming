import type { MikroORM } from '@mikro-orm/postgresql';
import { TransientInfrastructureError } from '../../../application/errors/application-errors';
import type {
  TransactionalRepositories,
  TransactionRunner,
} from '../../../application/ports/transaction-runner.port';
import type { MetricsService } from '../../observability/metrics.service';
import type { StructuredLoggerService } from '../../observability/structured-logger.service';
import { extractLockConflictSqlState, isTransientPgError } from './pg-error';
import { MikroOrmInboxRepository } from './repositories/mikroorm-inbox.repository';
import { MikroOrmLedgerRepository } from './repositories/mikroorm-ledger.repository';
import { MikroOrmOutboxRepository } from './repositories/mikroorm-outbox.repository';
import { MikroOrmWagerTransactionRepository } from './repositories/mikroorm-wager-transaction.repository';
import { MikroOrmWalletRepository } from './repositories/mikroorm-wallet.repository';

export class MikroOrmTransactionRunner implements TransactionRunner {
  public constructor(
    private readonly orm: MikroORM,
    private readonly metrics?: MetricsService | null,
    private readonly logger?: StructuredLoggerService | null,
  ) {}

  public async runInTransaction<T>(
    work: (repos: TransactionalRepositories) => Promise<T>,
  ): Promise<T> {
    try {
      return await this.orm.em.transactional(async (txEm) => {
        const repos: TransactionalRepositories = {
          wallets: new MikroOrmWalletRepository(txEm),
          wagerTransactions: new MikroOrmWagerTransactionRepository(txEm),
          ledger: new MikroOrmLedgerRepository(txEm),
          inbox: new MikroOrmInboxRepository(txEm),
          outbox: new MikroOrmOutboxRepository(txEm),
        };

        return work(repos);
      });
    } catch (error: unknown) {
      const lockSqlState = extractLockConflictSqlState(error);
      if (lockSqlState !== null) {
        this.metrics?.recordLockConflict(lockSqlState);
        this.logger?.warn('db.lock_conflict', {
          sqlState: lockSqlState,
          errorName: error instanceof Error ? error.name : 'PgError',
        });
      }

      if (isTransientPgError(error)) {
        const message =
          error instanceof Error ? error.message : 'Transient PostgreSQL error';
        throw new TransientInfrastructureError(message);
      }
      throw error;
    }
  }
}
