import { defineConfig } from '@mikro-orm/postgresql';
import { Migrator } from '@mikro-orm/migrations';
import { Migration20261128000001_CreateWallets } from './src/infrastructure/persistence/mikroorm/migrations/Migration20261128000001_CreateWallets';
import { Migration20261128000002_CreateWagerTransactions } from './src/infrastructure/persistence/mikroorm/migrations/Migration20261128000002_CreateWagerTransactions';
import { Migration20261128000003_CreateWalletLedgerEntries } from './src/infrastructure/persistence/mikroorm/migrations/Migration20261128000003_CreateWalletLedgerEntries';
import { Migration20261128000004_CreateInboxAndOutbox } from './src/infrastructure/persistence/mikroorm/migrations/Migration20261128000004_CreateInboxAndOutbox';
import { InboxMessageSchema } from './src/infrastructure/persistence/mikroorm/schemas/inbox-message.schema';
import { OutboxMessageSchema } from './src/infrastructure/persistence/mikroorm/schemas/outbox-message.schema';
import { WagerTransactionSchema } from './src/infrastructure/persistence/mikroorm/schemas/wager-transaction.schema';
import { WalletLedgerEntrySchema } from './src/infrastructure/persistence/mikroorm/schemas/wallet-ledger-entry.schema';
import { WalletSchema } from './src/infrastructure/persistence/mikroorm/schemas/wallet.schema';

const databaseUrl =
  process.env.DATABASE_URL ??
  `postgresql://${process.env.DB_USER ?? 'wagering'}:${process.env.DB_PASSWORD ?? 'wagering_secret'}@${process.env.DB_HOST ?? 'localhost'}:${process.env.DB_PORT ?? '5432'}/${process.env.DB_NAME ?? 'wagering'}`;

const poolMin = Number.parseInt(process.env.DB_POOL_MIN ?? '2', 10);
const poolMax = Number.parseInt(process.env.DB_POOL_MAX ?? '20', 10);
const lockTimeoutMs = Number.parseInt(process.env.DB_LOCK_TIMEOUT_MS ?? '3000', 10);
const statementTimeoutMs = Number.parseInt(process.env.DB_STATEMENT_TIMEOUT_MS ?? '10000', 10);

export default defineConfig({
  clientUrl: databaseUrl,
  entities: [
    WalletSchema,
    WagerTransactionSchema,
    WalletLedgerEntrySchema,
    InboxMessageSchema,
    OutboxMessageSchema,
  ],
  extensions: [Migrator],
  migrations: {
    tableName: 'mikro_orm_migrations',
    path: './src/infrastructure/persistence/mikroorm/migrations',
    glob: '!(*.d).{js,ts}',
    transactional: true,
    disableForeignKeys: false,
    allOrNothing: true,
    emit: 'ts',
    migrationsList: [
      {
        name: 'Migration20261128000001_CreateWallets',
        class: Migration20261128000001_CreateWallets,
      },
      {
        name: 'Migration20261128000002_CreateWagerTransactions',
        class: Migration20261128000002_CreateWagerTransactions,
      },
      {
        name: 'Migration20261128000003_CreateWalletLedgerEntries',
        class: Migration20261128000003_CreateWalletLedgerEntries,
      },
      {
        name: 'Migration20261128000004_CreateInboxAndOutbox',
        class: Migration20261128000004_CreateInboxAndOutbox,
      },
    ],
  },
  pool: {
    min: Number.isNaN(poolMin) ? 2 : poolMin,
    max: Number.isNaN(poolMax) ? 20 : poolMax,
  },
  driverOptions: {
    connection: {
      lock_timeout: Number.isNaN(lockTimeoutMs) ? 3000 : lockTimeoutMs,
      statement_timeout: Number.isNaN(statementTimeoutMs) ? 10000 : statementTimeoutMs,
    },
  },
  debug: process.env.NODE_ENV === 'development',
});
