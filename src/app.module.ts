import {
  type DynamicModule,
  Inject,
  type MiddlewareConsumer,
  Module,
  type NestModule,
  type OnApplicationShutdown,
  Optional,
  type Provider,
} from '@nestjs/common';
import { APP_FILTER, APP_GUARD } from '@nestjs/core';
import { MikroORM } from '@mikro-orm/postgresql';
import mikroOrmConfig from '../mikro-orm.config';
import type { Clock } from './application/ports/clock.port';
import type { IdGenerator } from './application/ports/id-generator.port';
import type { ProviderIdentityPort } from './application/ports/provider-identity.port';
import type { TransactionRunner } from './application/ports/transaction-runner.port';
import { CreateWalletUseCase } from './application/use-cases/create-wallet.use-case';
import { GetWagerTransactionUseCase } from './application/use-cases/get-wager-transaction.use-case';
import { GetWalletLedgerUseCase } from './application/use-cases/get-wallet-ledger.use-case';
import { GetWalletUseCase } from './application/use-cases/get-wallet.use-case';
import { ProcessWagerTransactionUseCase } from './application/use-cases/process-wager-transaction.use-case';
import { ReconcileWalletUseCase } from './application/use-cases/reconcile-wallet.use-case';
import { ReprocessPendingReferenceUseCase } from './application/use-cases/reprocess-pending-reference.use-case';
import { NoopProviderIdentityAdapter } from './infrastructure/auth/noop-provider-identity.adapter';
import { DI_TOKENS } from './infrastructure/config/di-tokens';
import { SystemClock } from './infrastructure/config/system-clock.adapter';
import { UuidIdGenerator } from './infrastructure/config/uuid-id-generator.adapter';
import {
  type ReadinessStatus,
  ReadinessProbeService,
} from './infrastructure/health/readiness-probe.service';
import { MikroOrmTransactionRunner } from './infrastructure/persistence/mikroorm/mikroorm-transaction-runner';
import { HealthController } from './interfaces/http/controllers/health.controller';
import { WageringController } from './interfaces/http/controllers/wagering.controller';
import { WalletsController } from './interfaces/http/controllers/wallets.controller';
import { GlobalExceptionFilter } from './interfaces/http/filters/global-exception.filter';
import { ProviderAuthGuard } from './interfaces/http/guards/provider-auth.guard';
import { CorrelationIdMiddleware } from './interfaces/http/middleware/correlation-id.middleware';

export interface AppModuleTestingOverrides {
  readonly transactionRunner: TransactionRunner;
  readonly readinessProbe: {
    check(): Promise<ReadinessStatus>;
    destroy?(): void;
  };
  readonly clock?: Clock | undefined;
  readonly idGenerator?: IdGenerator | undefined;
  readonly providerIdentityPort?: ProviderIdentityPort | undefined;
}

const USE_CASE_PROVIDERS: Provider[] = [
  {
    provide: CreateWalletUseCase,
    inject: [DI_TOKENS.TRANSACTION_RUNNER, DI_TOKENS.CLOCK, DI_TOKENS.ID_GENERATOR],
    useFactory: (
      txRunner: TransactionRunner,
      clock: Clock,
      idGenerator: IdGenerator,
    ): CreateWalletUseCase => new CreateWalletUseCase(txRunner, clock, idGenerator),
  },
  {
    provide: GetWalletUseCase,
    inject: [DI_TOKENS.TRANSACTION_RUNNER],
    useFactory: (txRunner: TransactionRunner): GetWalletUseCase => new GetWalletUseCase(txRunner),
  },
  {
    provide: GetWalletLedgerUseCase,
    inject: [DI_TOKENS.TRANSACTION_RUNNER],
    useFactory: (txRunner: TransactionRunner): GetWalletLedgerUseCase =>
      new GetWalletLedgerUseCase(txRunner),
  },
  {
    provide: ReconcileWalletUseCase,
    inject: [DI_TOKENS.TRANSACTION_RUNNER],
    useFactory: (txRunner: TransactionRunner): ReconcileWalletUseCase =>
      new ReconcileWalletUseCase(txRunner),
  },
  {
    provide: ProcessWagerTransactionUseCase,
    inject: [DI_TOKENS.TRANSACTION_RUNNER, DI_TOKENS.CLOCK, DI_TOKENS.ID_GENERATOR],
    useFactory: (
      txRunner: TransactionRunner,
      clock: Clock,
      idGenerator: IdGenerator,
    ): ProcessWagerTransactionUseCase =>
      new ProcessWagerTransactionUseCase(txRunner, clock, idGenerator),
  },
  {
    provide: GetWagerTransactionUseCase,
    inject: [DI_TOKENS.TRANSACTION_RUNNER],
    useFactory: (txRunner: TransactionRunner): GetWagerTransactionUseCase =>
      new GetWagerTransactionUseCase(txRunner),
  },
  {
    provide: ReprocessPendingReferenceUseCase,
    inject: [DI_TOKENS.TRANSACTION_RUNNER, DI_TOKENS.CLOCK, DI_TOKENS.ID_GENERATOR],
    useFactory: (
      txRunner: TransactionRunner,
      clock: Clock,
      idGenerator: IdGenerator,
    ): ReprocessPendingReferenceUseCase =>
      new ReprocessPendingReferenceUseCase(txRunner, clock, idGenerator),
  },
  {
    provide: APP_GUARD,
    useClass: ProviderAuthGuard,
  },
  {
    provide: APP_FILTER,
    useClass: GlobalExceptionFilter,
  },
];

@Module({
  controllers: [WalletsController, WageringController, HealthController],
  providers: [
    {
      provide: DI_TOKENS.CLOCK,
      useClass: SystemClock,
    },
    {
      provide: DI_TOKENS.ID_GENERATOR,
      useClass: UuidIdGenerator,
    },
    {
      provide: DI_TOKENS.PROVIDER_IDENTITY_PORT,
      useClass: NoopProviderIdentityAdapter,
    },
    {
      provide: DI_TOKENS.MIKRO_ORM,
      useFactory: async (): Promise<MikroORM> => {
        return MikroORM.init({
          ...mikroOrmConfig,
          debug: process.env.NODE_ENV === 'development',
        });
      },
    },
    {
      provide: DI_TOKENS.TRANSACTION_RUNNER,
      inject: [DI_TOKENS.MIKRO_ORM],
      useFactory: (orm: MikroORM): TransactionRunner => {
        return new MikroOrmTransactionRunner(orm);
      },
    },
    {
      provide: DI_TOKENS.READINESS_PROBE,
      inject: [DI_TOKENS.MIKRO_ORM],
      useFactory: (orm: MikroORM): ReadinessProbeService => {
        return new ReadinessProbeService(orm);
      },
    },
    ...USE_CASE_PROVIDERS,
  ],
})
export class AppModule implements NestModule, OnApplicationShutdown {
  public constructor(
    @Optional()
    @Inject(DI_TOKENS.MIKRO_ORM)
    private readonly orm: MikroORM | null,
    @Optional()
    @Inject(DI_TOKENS.READINESS_PROBE)
    private readonly readinessProbe: ReadinessProbeService | null,
  ) {}

  public static forTesting(overrides: AppModuleTestingOverrides): DynamicModule {
    return {
      module: AppModule,
      controllers: [WalletsController, WageringController, HealthController],
      providers: [
        {
          provide: DI_TOKENS.CLOCK,
          useValue: overrides.clock ?? new SystemClock(),
        },
        {
          provide: DI_TOKENS.ID_GENERATOR,
          useValue: overrides.idGenerator ?? new UuidIdGenerator(),
        },
        {
          provide: DI_TOKENS.PROVIDER_IDENTITY_PORT,
          useValue: overrides.providerIdentityPort ?? new NoopProviderIdentityAdapter(),
        },
        {
          provide: DI_TOKENS.MIKRO_ORM,
          useValue: null,
        },
        {
          provide: DI_TOKENS.TRANSACTION_RUNNER,
          useValue: overrides.transactionRunner,
        },
        {
          provide: DI_TOKENS.READINESS_PROBE,
          useValue: overrides.readinessProbe,
        },
        ...USE_CASE_PROVIDERS,
      ],
    };
  }

  public configure(consumer: MiddlewareConsumer): void {
    consumer.apply(CorrelationIdMiddleware).forRoutes('{*path}');
  }

  public async onApplicationShutdown(): Promise<void> {
    if (this.readinessProbe && typeof this.readinessProbe.destroy === 'function') {
      this.readinessProbe.destroy();
    }
    if (this.orm) {
      await this.orm.close(true);
    }
  }
}
