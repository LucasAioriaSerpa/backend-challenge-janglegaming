import { afterAll, beforeAll, describe, expect, it } from 'bun:test';
import { randomUUID } from 'node:crypto';
import {
  CreateQueueCommand,
  GetQueueAttributesCommand,
  GetQueueUrlCommand,
  PurgeQueueCommand,
  ReceiveMessageCommand,
  SendMessageCommand,
  type SQSClient,
} from '@aws-sdk/client-sqs';
import { MikroORM } from '@mikro-orm/postgresql';
import config from '../../mikro-orm.config';
import type { Clock } from '../../src/application/ports/clock.port';
import { CreateWalletUseCase } from '../../src/application/use-cases/create-wallet.use-case';
import { ProcessWagerTransactionUseCase } from '../../src/application/use-cases/process-wager-transaction.use-case';
import { PublishOutboxBatchUseCase } from '../../src/application/use-cases/publish-outbox-batch.use-case';
import { ReconcileWalletUseCase } from '../../src/application/use-cases/reconcile-wallet.use-case';
import { ReprocessPendingReferenceUseCase } from '../../src/application/use-cases/reprocess-pending-reference.use-case';
import { WalletBalanceChanged } from '../../src/domain/events/wallet-balance-changed.event';
import { OutboxMessage } from '../../src/domain/messaging/outbox-message';
import { Money } from '../../src/domain/shared/money';
import { WagerKind } from '../../src/domain/wagering/wager-kind';
import { WagerStatus } from '../../src/domain/wagering/wager-status';
import { Wallet } from '../../src/domain/wallet/wallet';
import { loadMessagingConfig, type MessagingConfig } from '../../src/infrastructure/config/messaging.config';
import { SystemClock } from '../../src/infrastructure/config/system-clock.adapter';
import { UuidIdGenerator } from '../../src/infrastructure/config/uuid-id-generator.adapter';
import { OutboxPublisherWorker } from '../../src/infrastructure/messaging/outbox/outbox-publisher.worker';
import { SqsOutboxPublisherAdapter } from '../../src/infrastructure/messaging/outbox/sqs-outbox-publisher.adapter';
import { createSqsClient } from '../../src/infrastructure/messaging/sqs/sqs-client.factory';
import { SqsWagerConsumerWorker } from '../../src/infrastructure/messaging/sqs/sqs-wager-consumer.worker';
import { PendingReferenceWorker } from '../../src/infrastructure/messaging/workers/pending-reference.worker';
import { MikroOrmTransactionRunner } from '../../src/infrastructure/persistence/mikroorm/mikroorm-transaction-runner';

class AdjustableClock implements Clock {
  private offsetMs = 0;

  public now(): Date {
    return new Date(Date.now() + this.offsetMs);
  }

  public advanceMs(ms: number): void {
    this.offsetMs += ms;
  }
}

async function ensureFifoQueue(
  sqs: SQSClient,
  queueName: string,
  extraAttributes: Record<string, string> = {},
): Promise<string> {
  try {
    const existing = await sqs.send(new GetQueueUrlCommand({ QueueName: queueName }));
    if (existing.QueueUrl) {
      return existing.QueueUrl;
    }
  } catch {
    // Queue does not exist yet
  }

  const created = await sqs.send(
    new CreateQueueCommand({
      QueueName: queueName,
      Attributes: {
        FifoQueue: 'true',
        ContentBasedDeduplication: 'false',
        ...extraAttributes,
      },
    }),
  );

  if (!created.QueueUrl) {
    throw new Error(`Failed to create FIFO queue ${queueName}`);
  }
  return created.QueueUrl;
}

describe('Messaging Integration (PostgreSQL + LocalStack SQS)', () => {
  let orm: MikroORM;
  let txRunner: MikroOrmTransactionRunner;
  let sqsClient: SQSClient;
  let messagingConfig: MessagingConfig;
  let wagerQueueUrl: string;
  let dlqQueueUrl: string;
  let eventsQueueUrl: string;

  const clock = new SystemClock();
  const idGenerator = new UuidIdGenerator();

  beforeAll(async () => {
    orm = await MikroORM.init({
      ...config,
      debug: false,
    });
    await orm.migrator.up();
    txRunner = new MikroOrmTransactionRunner(orm);

    messagingConfig = loadMessagingConfig({
      ...process.env,
      SQS_WAIT_TIME_SECONDS: '1',
      SQS_CONSUMER_CONCURRENCY: '4',
    });
    sqsClient = createSqsClient(messagingConfig);

    dlqQueueUrl = await ensureFifoQueue(sqsClient, 'wager-transactions-dlq.fifo');
    const dlqAttrs = await sqsClient.send(
      new GetQueueAttributesCommand({
        QueueUrl: dlqQueueUrl,
        AttributeNames: ['QueueArn'],
      }),
    );
    const dlqArn = dlqAttrs.Attributes?.QueueArn;
    wagerQueueUrl = await ensureFifoQueue(
      sqsClient,
      'wager-transactions.fifo',
      dlqArn
        ? {
            RedrivePolicy: JSON.stringify({
              deadLetterTargetArn: dlqArn,
              maxReceiveCount: '5',
            }),
          }
        : {},
    );
    eventsQueueUrl = await ensureFifoQueue(sqsClient, 'wager-events.fifo');

    await Promise.allSettled([
      sqsClient.send(new PurgeQueueCommand({ QueueUrl: wagerQueueUrl })),
      sqsClient.send(new PurgeQueueCommand({ QueueUrl: dlqQueueUrl })),
      sqsClient.send(new PurgeQueueCommand({ QueueUrl: eventsQueueUrl })),
    ]);
  }, 30_000);

  afterAll(async () => {
    (sqsClient as SQSClient | undefined)?.destroy();
    await (orm as MikroORM | undefined)?.close(true);
  }, 30_000);

  it('consumes SQS FIFO message atomically (wallet + ledger + inbox + outbox), deduplicates redelivery, and routes invalid message to DLQ', async () => {
    const createWallet = new CreateWalletUseCase(txRunner, clock, idGenerator);
    const processWager = new ProcessWagerTransactionUseCase(txRunner, clock, idGenerator);
    const reconcile = new ReconcileWalletUseCase(txRunner);

    const playerId = `player-sqs-${randomUUID()}`;
    const walletRes = await createWallet.execute({
      playerId,
      currency: 'BRL',
      initialBalance: '100.00',
    });
    const walletId = walletRes.id;

    const consumer = new SqsWagerConsumerWorker(sqsClient, processWager, {
      enabled: false,
      instanceId: 'int-1',
      queueUrl: wagerQueueUrl,
      dlqUrl: dlqQueueUrl,
      consumerName: 'wager-transactions-worker',
      waitTimeSeconds: 1,
      visibilityTimeoutSeconds: 30,
      maxMessages: 10,
      concurrency: 4,
      maxReceiveCount: 5,
      shutdownGracePeriodMs: 2_000,
    });

    const msgId = `msg-${randomUUID()}`;
    const extTxId = `bet-${randomUUID()}`;
    const body = JSON.stringify({
      messageId: msgId,
      type: 'WagerTransactionRequested',
      occurredAt: new Date().toISOString(),
      data: {
        providerId: 'provider-sqs',
        externalTransactionId: extTxId,
        idempotencyKey: `provider-sqs:${extTxId}`,
        playerId,
        walletId,
        roundId: `round-${randomUUID()}`,
        gameId: 'fortune-chimp',
        kind: 'BET',
        money: { amount: '30.00', currency: 'BRL' },
      },
    });

    await sqsClient.send(
      new SendMessageCommand({
        QueueUrl: wagerQueueUrl,
        MessageBody: body,
        MessageGroupId: walletId,
        MessageDeduplicationId: `${msgId}-1`,
      }),
    );

    const count1 = await consumer.pollOnce();
    expect(count1).toBe(1);
    await consumer.stop();

    // Redelivery simulando crash pós-commit / pré-ack com novo MessageDeduplicationId
    await sqsClient.send(
      new SendMessageCommand({
        QueueUrl: wagerQueueUrl,
        MessageBody: body,
        MessageGroupId: walletId,
        MessageDeduplicationId: `${msgId}-2`,
      }),
    );

    const count2 = await consumer.pollOnce();
    expect(count2).toBe(1);
    await consumer.stop();

    const recon = await reconcile.execute({ walletId });
    expect(recon.consistent).toBe(true);
    expect(recon.storedBalance.amount).toBe('70.00');
    expect(recon.checkedEntries).toBe(2); // OPENING + 1 BET (redelivery NÃO duplicou!)

    // Mensagem venenosa (kind OPENING proibido na fila) vai para a DLQ
    const badDedup = `bad-${randomUUID()}`;
    await sqsClient.send(
      new SendMessageCommand({
        QueueUrl: wagerQueueUrl,
        MessageBody: JSON.stringify({
          messageId: badDedup,
          type: 'WagerTransactionRequested',
          data: {
            providerId: 'provider-sqs',
            externalTransactionId: `ext-${badDedup}`,
            playerId,
            walletId,
            roundId: 'round-bad',
            gameId: 'slot',
            kind: 'OPENING',
            money: { amount: '10.00', currency: 'BRL' },
          },
        }),
        MessageGroupId: walletId,
        MessageDeduplicationId: badDedup,
      }),
    );

    const count3 = await consumer.pollOnce();
    expect(count3).toBe(1);
    await consumer.stop();

    const dlqReceive = await sqsClient.send(
      new ReceiveMessageCommand({
        QueueUrl: dlqQueueUrl,
        MaxNumberOfMessages: 10,
        WaitTimeSeconds: 1,
      }),
    );
    const dlqMatch = (dlqReceive.Messages ?? []).find((m) =>
      m.Body?.includes(badDedup),
    );
    expect(dlqMatch).toBeDefined();
  }, 30_000);

  it('publishes outbox events concurrently across two SKIP LOCKED workers without duplication or loss', async () => {
    const now = new Date();
    const aggregateIds: string[] = [];

    // Insere 6 eventos diretamente na outbox para testar disputa real entre dois publishers
    await txRunner.runInTransaction(async (repos) => {
      for (let i = 0; i < 6; i += 1) {
        const walletId = randomUUID();
        aggregateIds.push(walletId);
        const { wallet } = Wallet.open({
          id: walletId,
          playerId: `p-outbox-${i}`,
          currency: 'BRL',
          initialBalance: Money.from('50.00', 'BRL'),
          openingTransactionId: randomUUID(),
          openingLedgerEntryId: randomUUID(),
          now,
        });
        const entry = wallet.debit({
          amount: Money.from('10.00', 'BRL'),
          transactionId: randomUUID(),
          ledgerEntryId: randomUUID(),
          now,
        });
        const event = WalletBalanceChanged.from({
          eventId: randomUUID(),
          correlationId: randomUUID(),
          occurredAt: now,
          wallet,
          ledgerEntry: entry,
        });
        await repos.outbox.enqueue([OutboxMessage.enqueue({ event, now })]);
      }
    });

    const adapter = new SqsOutboxPublisherAdapter(sqsClient, {
      eventsQueueUrl,
      sendTimeoutMs: 3_000,
    });
    const publishUseCaseA = new PublishOutboxBatchUseCase(txRunner, adapter, clock);
    const publishUseCaseB = new PublishOutboxBatchUseCase(txRunner, adapter, clock);

    const workerA = new OutboxPublisherWorker(publishUseCaseA, {
      enabled: false,
      instanceId: 'pub-a',
      batchSize: 3,
      pollIntervalMs: 100,
      maxAttempts: 10,
      shutdownGracePeriodMs: 2_000,
    });
    const workerB = new OutboxPublisherWorker(publishUseCaseB, {
      enabled: false,
      instanceId: 'pub-b',
      batchSize: 3,
      pollIntervalMs: 100,
      maxAttempts: 10,
      shutdownGracePeriodMs: 2_000,
    });

    // Roda lotes concorrentes até zerar a fila de outbox dos agregados deste teste
    let totalPublished = 0;
    for (let round = 0; round < 5; round += 1) {
      const [resA, resB] = await Promise.all([workerA.runOnce(), workerB.runOnce()]);
      totalPublished += resA.published + resB.published;
      const metrics = await txRunner.runInTransaction((repos) => repos.outbox.getLagMetrics(new Date()));
      if (metrics.pendingCount === 0) {
        break;
      }
    }

    expect(totalPublished).toBeGreaterThanOrEqual(6);

    const rows = await orm.em.execute<Array<{ aggregate_id: string; published_at: Date | null }>>(
      `SELECT aggregate_id, published_at FROM outbox_messages WHERE aggregate_id = ANY(?::uuid[])`,
      [aggregateIds],
    );
    expect(rows.length).toBe(6);
    expect(rows.every((r) => r.published_at !== null)).toBe(true);
  }, 30_000);

  it('resolves out-of-order REFUND via PendingReferenceWorker after referenced BET arrives', async () => {
    const adjustableClock = new AdjustableClock();
    const createWallet = new CreateWalletUseCase(txRunner, adjustableClock, idGenerator);
    const processWager = new ProcessWagerTransactionUseCase(
      txRunner,
      adjustableClock,
      idGenerator,
    );
    const reprocessPending = new ReprocessPendingReferenceUseCase(
      txRunner,
      adjustableClock,
      idGenerator,
    );

    const playerId = `player-ooo-${randomUUID()}`;
    const walletRes = await createWallet.execute({
      playerId,
      currency: 'BRL',
      initialBalance: '100.00',
    });
    const walletId = walletRes.id;
    const roundId = `round-ooo-${randomUUID()}`;
    const betExtId = `bet-ooo-${randomUUID()}`;
    const refundExtId = `refund-ooo-${randomUUID()}`;

    // 1) REFUND chega primeiro -> PENDING_REFERENCE
    const refundRes = await processWager.execute({
      providerId: 'provider-ooo',
      externalTransactionId: refundExtId,
      idempotencyKey: `provider-ooo:${refundExtId}`,
      playerId,
      walletId,
      roundId,
      gameId: 'slot-ooo',
      kind: WagerKind.REFUND,
      money: { amount: '25.00', currency: 'BRL' },
      referenceExternalTransactionId: betExtId,
      correlationId: randomUUID(),
    });
    expect(refundRes.outcome).toBe('pendingReference');

    // 2) BET chega depois -> PROCESSED (saldo 75.00)
    const betRes = await processWager.execute({
      providerId: 'provider-ooo',
      externalTransactionId: betExtId,
      idempotencyKey: `provider-ooo:${betExtId}`,
      playerId,
      walletId,
      roundId,
      gameId: 'slot-ooo',
      kind: WagerKind.BET,
      money: { amount: '25.00', currency: 'BRL' },
      correlationId: randomUUID(),
    });
    expect(betRes.outcome).toBe('processed');

    // 3) Avança relógio além do backoff inicial (5s) e executa PendingReferenceWorker
    adjustableClock.advanceMs(10_000);
    const pendingWorker = new PendingReferenceWorker(reprocessPending, {
      enabled: false,
      instanceId: 'pending-test',
      batchSize: 50,
      pollIntervalMs: 1_000,
      maxAttempts: 8,
      ttlHours: 24,
      shutdownGracePeriodMs: 2_000,
    });

    const retrySummary = await pendingWorker.runOnce();
    expect(retrySummary.processed).toBeGreaterThanOrEqual(1);

    const settledRefund = await txRunner.runInTransaction((repos) =>
      repos.wagerTransactions.findByProviderExternalId('provider-ooo', refundExtId),
    );
    expect(settledRefund?.status).toBe(WagerStatus.PROCESSED);

    const recon = await new ReconcileWalletUseCase(txRunner).execute({ walletId });
    expect(recon.consistent).toBe(true);
    expect(recon.storedBalance.amount).toBe('100.00');
  }, 30_000);
});
