import type { InboxRepository } from './inbox.repository';
import type { LedgerRepository } from './ledger.repository';
import type { OutboxRepository } from './outbox.repository';
import type { WagerTransactionRepository } from './wager-transaction.repository';
import type { WalletRepository } from './wallet.repository';

export interface TransactionalRepositories {
  readonly wallets: WalletRepository;
  readonly wagerTransactions: WagerTransactionRepository;
  readonly ledger: LedgerRepository;
  readonly inbox: InboxRepository;
  readonly outbox: OutboxRepository;
}

export interface TransactionRunner {
  runInTransaction<T>(work: (repos: TransactionalRepositories) => Promise<T>): Promise<T>;
}
