import { type SQSClient } from "@aws-sdk/client-sqs";
import {
  type DynamicModule,
  Inject,
  type MiddlewareConsumer,
  Module,
  type NestModule,
  type OnApplicationShutdown,
  Optional,
  type Provider,
} from "@nestjs/common";
import { APP_FILTER, APP_GUARD } from "@nestjs/core";
import { MikroORM } from "@mikro-orm/postgresql";
import mikroOrmConfig from "../mikro-orm.config";
import type { Clock } from "./application/ports/clock.port";
import type { IdGenerator } from "./application/ports/id-generator.port";
import type {
  MessagePublisher,
  PublishMessageReceipt,
} from "./application/ports/message-publisher.port";
import type { ProviderIdentityPort } from "./application/ports/provider-identity.port";
import type { TransactionRunner } from "./application/ports/transaction-runner.port";
import { CreateWalletUseCase } from "./application/use-cases/create-wallet.use-case";
import { GetWagerTransactionUseCase } from "./application/use-cases/get-wager-transaction.use-case";
import { GetWalletLedgerUseCase } from "./application/use-cases/get-wallet-ledger.use-case";
import { GetWalletUseCase } from "./application/use-cases/get-wallet.use-case";
import { ProcessWagerTransactionUseCase } from "./application/use-cases/process-wager-transaction.use-case";
import { PublishOutboxBatchUseCase } from "./application/use-cases/publish-outbox-batch.use-case";
import { ReconcileWalletUseCase } from "./application/use-cases/reconcile-wallet.use-case";
import { ReprocessPendingReferenceUseCase } from "./application/use-cases/reprocess-pending-reference.use-case";
import type { OutboxMessage } from "./domain/messaging/outbox-message";
import { NoopProviderIdentityAdapter } from "./infrastructure/auth/noop-provider-identity.adapter";
import { DI_TOKENS } from "./infrastructure/config/di-tokens";
import {
  loadMessagingConfig,
  type MessagingConfig,
} from "./infrastructure/config/messaging.config";
import { SystemClock } from "./infrastructure/config/system-clock.adapter";
import { UuidIdGenerator } from "./infrastructure/config/uuid-id-generator.adapter";
import {
  type ReadinessStatus,
  ReadinessProbeService,
} from "./infrastructure/health/readiness-probe.service";
import { OutboxPublisherWorker } from "./infrastructure/messaging/outbox/outbox-publisher.worker";
import { SqsOutboxPublisherAdapter } from "./infrastructure/messaging/outbox/sqs-outbox-publisher.adapter";
import { createSqsClient } from "./infrastructure/messaging/sqs/sqs-client.factory";
import {
  type SqsTransport,
  SqsWagerConsumerWorker,
} from "./infrastructure/messaging/sqs/sqs-wager-consumer.worker";
import { PendingReferenceWorker } from "./infrastructure/messaging/workers/pending-reference.worker";
import {
  MetricsService,
  type OutboxLagReader,
} from "./infrastructure/observability/metrics.service";
import { StructuredLoggerService } from "./infrastructure/observability/structured-logger.service";
import { MikroOrmTransactionRunner } from "./infrastructure/persistence/mikroorm/mikroorm-transaction-runner";
import { MikroOrmOutboxRepository } from "./infrastructure/persistence/mikroorm/repositories/mikroorm-outbox.repository";
import { HealthController } from "./interfaces/http/controllers/health.controller";
import { MetricsController } from "./interfaces/http/controllers/metrics.controller";
import { WageringController } from "./interfaces/http/controllers/wagering.controller";
import { WalletsController } from "./interfaces/http/controllers/wallets.controller";
import { GlobalExceptionFilter } from "./interfaces/http/filters/global-exception.filter";
import { ProviderAuthGuard } from "./interfaces/http/guards/provider-auth.guard";
import { CorrelationIdMiddleware } from "./interfaces/http/middleware/correlation-id.middleware";

export interface AppModuleTestingOverrides {
  readonly transactionRunner: TransactionRunner;
  readonly readinessProbe: {
    check(): Promise<ReadinessStatus>;
    destroy?(): void;
  };
  readonly clock?: Clock | undefined;
  readonly idGenerator?: IdGenerator | undefined;
  readonly providerIdentityPort?: ProviderIdentityPort | undefined;
  readonly messagePublisher?: MessagePublisher | undefined;
  readonly sqsClient?: SqsTransport | undefined;
  readonly messagingConfig?: Partial<MessagingConfig> | undefined;
  readonly outboxLagReader?: OutboxLagReader | undefined;
}

class NoopMessagePublisher implements MessagePublisher {
  public async publish(
    _message: OutboxMessage,
  ): Promise<PublishMessageReceipt> {
    return { externalMessageId: "noop" };
  }
}

const USE_CASE_PROVIDERS: Provider[] = [
  {
    provide: CreateWalletUseCase,
    inject: [
      DI_TOKENS.TRANSACTION_RUNNER,
      DI_TOKENS.CLOCK,
      DI_TOKENS.ID_GENERATOR,
    ],
    useFactory: (
      txRunner: TransactionRunner,
      clock: Clock,
      idGenerator: IdGenerator,
    ): CreateWalletUseCase =>
      new CreateWalletUseCase(txRunner, clock, idGenerator),
  },
  {
    provide: GetWalletUseCase,
    inject: [DI_TOKENS.TRANSACTION_RUNNER],
    useFactory: (txRunner: TransactionRunner): GetWalletUseCase =>
      new GetWalletUseCase(txRunner),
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
    inject: [
      DI_TOKENS.TRANSACTION_RUNNER,
      DI_TOKENS.CLOCK,
      DI_TOKENS.ID_GENERATOR,
      DI_TOKENS.MESSAGING_CONFIG,
    ],
    useFactory: (
      txRunner: TransactionRunner,
      clock: Clock,
      idGenerator: IdGenerator,
      config: MessagingConfig,
    ): ProcessWagerTransactionUseCase =>
      new ProcessWagerTransactionUseCase(
        txRunner,
        clock,
        idGenerator,
        config.pendingRefBaseDelayMs,
      ),
  },
  {
    provide: GetWagerTransactionUseCase,
    inject: [DI_TOKENS.TRANSACTION_RUNNER],
    useFactory: (txRunner: TransactionRunner): GetWagerTransactionUseCase =>
      new GetWagerTransactionUseCase(txRunner),
  },
  {
    provide: ReprocessPendingReferenceUseCase,
    inject: [
      DI_TOKENS.TRANSACTION_RUNNER,
      DI_TOKENS.CLOCK,
      DI_TOKENS.ID_GENERATOR,
    ],
    useFactory: (
      txRunner: TransactionRunner,
      clock: Clock,
      idGenerator: IdGenerator,
    ): ReprocessPendingReferenceUseCase =>
      new ReprocessPendingReferenceUseCase(txRunner, clock, idGenerator),
  },
  {
    provide: PublishOutboxBatchUseCase,
    inject: [
      DI_TOKENS.TRANSACTION_RUNNER,
      DI_TOKENS.MESSAGE_PUBLISHER,
      DI_TOKENS.CLOCK,
    ],
    useFactory: (
      txRunner: TransactionRunner,
      messagePublisher: MessagePublisher,
      clock: Clock,
    ): PublishOutboxBatchUseCase =>
      new PublishOutboxBatchUseCase(txRunner, messagePublisher, clock),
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

const WORKER_PROVIDERS: Provider[] = [
  SqsWagerConsumerWorker,
  OutboxPublisherWorker,
  PendingReferenceWorker,
];

@Module({
  controllers: [
    WalletsController,
    WageringController,
    HealthController,
    MetricsController,
  ],
  providers: [
    {
      provide: DI_TOKENS.MESSAGING_CONFIG,
      useFactory: (): MessagingConfig => loadMessagingConfig(),
    },
    {
      provide: DI_TOKENS.LOGGER,
      inject: [DI_TOKENS.MESSAGING_CONFIG],
      useFactory: (config: MessagingConfig): StructuredLoggerService =>
        new StructuredLoggerService(config),
    },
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
          debug: process.env.NODE_ENV === "development",
        });
      },
    },
    {
      provide: DI_TOKENS.OUTBOX_LAG_READER,
      inject: [DI_TOKENS.MIKRO_ORM],
      useFactory: (orm: MikroORM): OutboxLagReader => {
        return async (now: Date) => {
          const em = orm.em.fork();
          const repo = new MikroOrmOutboxRepository(em);
          return repo.getLagMetrics(now);
        };
      },
    },
    {
      provide: DI_TOKENS.METRICS,
      inject: [DI_TOKENS.OUTBOX_LAG_READER],
      useFactory: (outboxLagReader: OutboxLagReader): MetricsService =>
        new MetricsService(outboxLagReader),
    },
    {
      provide: DI_TOKENS.TRANSACTION_RUNNER,
      inject: [DI_TOKENS.MIKRO_ORM, DI_TOKENS.METRICS, DI_TOKENS.LOGGER],
      useFactory: (
        orm: MikroORM,
        metrics: MetricsService,
        logger: StructuredLoggerService,
      ): TransactionRunner => {
        return new MikroOrmTransactionRunner(orm, metrics, logger);
      },
    },
    {
      provide: DI_TOKENS.SQS_CLIENT,
      inject: [DI_TOKENS.MESSAGING_CONFIG],
      useFactory: (config: MessagingConfig): SQSClient =>
        createSqsClient(config),
    },
    {
      provide: DI_TOKENS.MESSAGE_PUBLISHER,
      inject: [DI_TOKENS.SQS_CLIENT, DI_TOKENS.MESSAGING_CONFIG],
      useFactory: (
        sqsClient: SQSClient,
        config: MessagingConfig,
      ): MessagePublisher =>
        new SqsOutboxPublisherAdapter(sqsClient, {
          eventsQueueUrl: config.eventsQueueUrl,
          sendTimeoutMs: config.outboxPublishTimeoutMs,
        }),
    },
    {
      provide: DI_TOKENS.READINESS_PROBE,
      inject: [DI_TOKENS.MIKRO_ORM, DI_TOKENS.MESSAGING_CONFIG],
      useFactory: (
        orm: MikroORM,
        config: MessagingConfig,
      ): ReadinessProbeService => {
        return new ReadinessProbeService(orm, {
          region: config.awsRegion,
          endpointUrl: config.awsEndpointUrl,
          accessKeyId: config.awsAccessKeyId,
          secretAccessKey: config.awsSecretAccessKey,
          queueUrl: config.wagerQueueUrl,
          timeoutMs: 2_500,
        });
      },
    },
    ...USE_CASE_PROVIDERS,
    ...WORKER_PROVIDERS,
  ],
})
export class AppModule implements NestModule, OnApplicationShutdown {
  public constructor(
    @Optional()
    @Inject(DI_TOKENS.MIKRO_ORM)
    private readonly orm: MikroORM | null,
    @Optional()
    @Inject(DI_TOKENS.SQS_CLIENT)
    private readonly sqsClient: SQSClient | null,
    @Optional()
    @Inject(DI_TOKENS.READINESS_PROBE)
    private readonly readinessProbe: ReadinessProbeService | null,
    @Optional()
    @Inject(SqsWagerConsumerWorker)
    private readonly sqsConsumerWorker: SqsWagerConsumerWorker | null,
    @Optional()
    @Inject(OutboxPublisherWorker)
    private readonly outboxPublisherWorker: OutboxPublisherWorker | null,
    @Optional()
    @Inject(PendingReferenceWorker)
    private readonly pendingReferenceWorker: PendingReferenceWorker | null,
  ) {}

  public static forTesting(
    overrides: AppModuleTestingOverrides,
  ): DynamicModule {
    const baseConfig = loadMessagingConfig({
      HTTP_SERVER_ENABLED: "true",
      SQS_CONSUMER_ENABLED: "false",
      OUTBOX_PUBLISHER_ENABLED: "false",
      PENDING_REF_WORKER_ENABLED: "false",
    });

    const testingConfig: MessagingConfig = {
      ...baseConfig,
      ...overrides.messagingConfig,
    };

    const fallbackSqsTransport: SqsTransport = {
      send: async () => ({}) as never,
    };

    const defaultTestingOutboxLagReader: OutboxLagReader =
      overrides.outboxLagReader ??
      (async () =>
        overrides.transactionRunner.runInTransaction((repos) =>
          repos.outbox.getLagMetrics(new Date()),
        ));

    return {
      module: AppModule,
      controllers: [
        WalletsController,
        WageringController,
        HealthController,
        MetricsController,
      ],
      providers: [
        {
          provide: DI_TOKENS.MESSAGING_CONFIG,
          useValue: testingConfig,
        },
        {
          provide: DI_TOKENS.LOGGER,
          useValue: new StructuredLoggerService(testingConfig, {
            minLevel: "silent",
          }),
        },
        {
          provide: DI_TOKENS.OUTBOX_LAG_READER,
          useValue: defaultTestingOutboxLagReader,
        },
        {
          provide: DI_TOKENS.METRICS,
          inject: [DI_TOKENS.OUTBOX_LAG_READER],
          useFactory: (outboxLagReader: OutboxLagReader): MetricsService =>
            new MetricsService(outboxLagReader),
        },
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
          useValue:
            overrides.providerIdentityPort ?? new NoopProviderIdentityAdapter(),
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
          provide: DI_TOKENS.SQS_CLIENT,
          useValue: overrides.sqsClient ?? fallbackSqsTransport,
        },
        {
          provide: DI_TOKENS.MESSAGE_PUBLISHER,
          useValue: overrides.messagePublisher ?? new NoopMessagePublisher(),
        },
        {
          provide: DI_TOKENS.READINESS_PROBE,
          useValue: overrides.readinessProbe,
        },
        ...USE_CASE_PROVIDERS,
        ...WORKER_PROVIDERS,
      ],
    };
  }

  public configure(consumer: MiddlewareConsumer): void {
    consumer.apply(CorrelationIdMiddleware).forRoutes("{*path}");
  }

  public async onApplicationShutdown(): Promise<void> {
    await Promise.allSettled([
      this.sqsConsumerWorker?.stop() ?? Promise.resolve(),
      this.outboxPublisherWorker?.stop() ?? Promise.resolve(),
      this.pendingReferenceWorker?.stop() ?? Promise.resolve(),
    ]);

    if (
      this.readinessProbe &&
      typeof this.readinessProbe.destroy === "function"
    ) {
      this.readinessProbe.destroy();
    }
    if (this.sqsClient && typeof this.sqsClient.destroy === "function") {
      this.sqsClient.destroy();
    }
    if (this.orm) {
      await this.orm.close(true);
    }
  }
}
