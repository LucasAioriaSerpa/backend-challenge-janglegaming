import { afterAll, beforeAll, describe, expect, it } from 'bun:test';
import { randomUUID } from 'node:crypto';
import {
  type ChangeMessageVisibilityCommand,
  type ChangeMessageVisibilityCommandOutput,
  DeleteMessageCommand,
  type DeleteMessageCommandOutput,
  GetQueueAttributesCommand,
  PurgeQueueCommand,
  type ReceiveMessageCommand,
  type ReceiveMessageCommandOutput,
  SendMessageCommand,
  type SendMessageCommandOutput,
  type SQSClient,
} from '@aws-sdk/client-sqs';
import { MikroORM } from '@mikro-orm/postgresql';
import config from '../../mikro-orm.config';
import { ProcessWagerTransactionUseCase } from '../../src/application/use-cases/process-wager-transaction.use-case';
import { FailureCode } from '../../src/domain/shared/failure-code';
import { WagerKind } from '../../src/domain/wagering/wager-kind';
import { WagerStatus } from '../../src/domain/wagering/wager-status';
import { loadMessagingConfig } from '../../src/infrastructure/config/messaging.config';
import { SystemClock } from '../../src/infrastructure/config/system-clock.adapter';
import { UuidIdGenerator } from '../../src/infrastructure/config/uuid-id-generator.adapter';
import { createSqsClient } from '../../src/infrastructure/messaging/sqs/sqs-client.factory';
import {
  type SqsTransport,
  SqsWagerConsumerWorker,
} from '../../src/infrastructure/messaging/sqs/sqs-wager-consumer.worker';
import { MikroOrmTransactionRunner } from '../../src/infrastructure/persistence/mikroorm/mikroorm-transaction-runner';
import {
  assertWalletMatchesLedger,
  ensureFifoQueues,
  httpJson,
  spawnAppInstance,
  type SpawnedAppInstance,
  stopAppInstance,
  waitUntil,
} from '../helpers/concurrency-test-helpers';

interface WalletHttpDto {
  readonly id: string;
  readonly playerId: string;
  readonly currency: string;
  readonly balance: { readonly amount: string; readonly currency: string };
  readonly version: number;
}

interface WagerHttpResponseDto {
  readonly transactionId?: string;
  readonly existingTransactionId?: string | null;
  readonly status?: WagerStatus;
  readonly failureCode?: FailureCode | null;
  readonly balance?: { readonly amount: string; readonly currency: string } | null;
  readonly idempotentReplay?: boolean;
  readonly code?: string;
}

interface HealthLiveDto {
  readonly status: string;
  readonly instanceId: string;
}

class SimulatedCrashBeforeAckError extends Error {
  public constructor() {
    super('Simulated worker crash after PostgreSQL commit and before SQS DeleteMessage ack');
    this.name = 'SimulatedCrashBeforeAckError';
  }
}

class FaultInjectingDeleteTransport implements SqsTransport {
  public deleteAttempts = 0;

  public constructor(private readonly delegate: SQSClient) {}

  public async send(
    command: ReceiveMessageCommand,
    options?: { abortSignal?: AbortSignal },
  ): Promise<ReceiveMessageCommandOutput>;
  public async send(
    command: DeleteMessageCommand,
    options?: { abortSignal?: AbortSignal },
  ): Promise<DeleteMessageCommandOutput>;
  public async send(
    command: ChangeMessageVisibilityCommand,
    options?: { abortSignal?: AbortSignal },
  ): Promise<ChangeMessageVisibilityCommandOutput>;
  public async send(
    command: SendMessageCommand,
    options?: { abortSignal?: AbortSignal },
  ): Promise<SendMessageCommandOutput>;
  public async send(
    command:
      | ReceiveMessageCommand
      | DeleteMessageCommand
      | ChangeMessageVisibilityCommand
      | SendMessageCommand,
    options?: { abortSignal?: AbortSignal },
  ): Promise<
    | ReceiveMessageCommandOutput
    | DeleteMessageCommandOutput
    | ChangeMessageVisibilityCommandOutput
    | SendMessageCommandOutput
  > {
    if (command instanceof DeleteMessageCommand) {
      this.deleteAttempts += 1;
      throw new SimulatedCrashBeforeAckError();
    }
    return this.delegate.send(command as never, options);
  }
}

async function createWalletViaHttp(
  baseUrl: string,
  playerId: string,
  initialAmount: string,
): Promise<WalletHttpDto> {
  const res = await httpJson<WalletHttpDto>(`${baseUrl}/wallets`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      playerId,
      initialBalance: { amount: initialAmount, currency: 'BRL' },
    }),
  });
  expect(res.status).toBe(201);
  return res.body;
}

async function submitWagerViaHttp(
  baseUrl: string,
  params: {
    readonly providerId: string;
    readonly externalTransactionId: string;
    readonly idempotencyKey?: string;
    readonly playerId: string;
    readonly walletId: string;
    readonly roundId: string;
    readonly gameId: string;
    readonly kind: WagerKind;
    readonly amount: string;
    readonly referenceExternalTransactionId?: string;
  },
): Promise<{ readonly status: number; readonly body: WagerHttpResponseDto }> {
  return httpJson<WagerHttpResponseDto>(`${baseUrl}/wagering/transactions`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key':
        params.idempotencyKey ?? `${params.providerId}:${params.externalTransactionId}`,
    },
    body: JSON.stringify({
      providerId: params.providerId,
      externalTransactionId: params.externalTransactionId,
      playerId: params.playerId,
      walletId: params.walletId,
      roundId: params.roundId,
      gameId: params.gameId,
      kind: params.kind,
      money: { amount: params.amount, currency: 'BRL' },
      ...(params.referenceExternalTransactionId !== undefined
        ? { referenceExternalTransactionId: params.referenceExternalTransactionId }
        : {}),
    }),
  });
}

describe('Concurrency & Failure Mandatory Scenarios (Etapa 7)', () => {
  let orm: MikroORM;
  let txRunner: MikroOrmTransactionRunner;
  let sqsClient: SQSClient;
  let wagerQueueUrl: string;
  let dlqQueueUrl: string;
  let eventsQueueUrl: string;

  const externalTargetUrls = (process.env.CONCURRENCY_TARGET_URLS ?? '')
    .split(',')
    .map((u) => u.trim())
    .filter((u) => u.length > 0);

  const spawnedCluster: SpawnedAppInstance[] = [];
  let clusterUrls: string[] = [];

  beforeAll(async () => {
    orm = await MikroORM.init({
      ...config,
      debug: false,
    });
    await orm.migrator.up();
    txRunner = new MikroOrmTransactionRunner(orm);

    const messagingConfig = loadMessagingConfig();
    sqsClient = createSqsClient(messagingConfig);

    const queues = await ensureFifoQueues(sqsClient);
    wagerQueueUrl = queues.wagerQueueUrl;
    dlqQueueUrl = queues.dlqQueueUrl;
    eventsQueueUrl = queues.eventsQueueUrl;

    await Promise.allSettled([
      sqsClient.send(new PurgeQueueCommand({ QueueUrl: wagerQueueUrl })),
      sqsClient.send(new PurgeQueueCommand({ QueueUrl: dlqQueueUrl })),
      sqsClient.send(new PurgeQueueCommand({ QueueUrl: eventsQueueUrl })),
    ]);

    if (externalTargetUrls.length >= 3) {
      clusterUrls = externalTargetUrls;
      for (const url of clusterUrls) {
        await waitUntil(
          async () => {
            const res = await fetch(`${url}/health/ready`);
            return res.status === 200 ? true : false;
          },
          {
            timeoutMs: 15_000,
            intervalMs: 100,
            description: `external replica readiness at ${url}`,
          },
        );
      }
      return;
    }

    // Sobe 3 processos OS independentes (app-proc-1..3) para paralelismo real multi-instância
    const spawned = await Promise.all([
      spawnAppInstance({
        instanceId: 'app-proc-1',
        httpServerEnabled: true,
        sqsConsumerEnabled: false,
        outboxPublisherEnabled: false,
        pendingRefWorkerEnabled: false,
      }),
      spawnAppInstance({
        instanceId: 'app-proc-2',
        httpServerEnabled: true,
        sqsConsumerEnabled: false,
        outboxPublisherEnabled: false,
        pendingRefWorkerEnabled: false,
      }),
      spawnAppInstance({
        instanceId: 'app-proc-3',
        httpServerEnabled: true,
        sqsConsumerEnabled: false,
        outboxPublisherEnabled: false,
        pendingRefWorkerEnabled: false,
      }),
    ]);

    spawnedCluster.push(...spawned);
    clusterUrls = spawned.map((instance) => {
      if (!instance.baseUrl) {
        throw new Error(`Expected HTTP URL for ${instance.instanceId}`);
      }
      return instance.baseUrl;
    });
  }, 30_000);

  afterAll(async () => {
    await Promise.allSettled(spawnedCluster.map((instance) => stopAppInstance(instance)));
    (sqsClient as SQSClient | undefined)?.destroy();
    await (orm as MikroORM | undefined)?.close(true);
  }, 30_000);

  it('Scenario 1: sends the same BET 50 times in parallel across 3 instances and produces exactly one debit', async () => {
    const playerId = `player-s1-${randomUUID()}`;
    const wallet = await createWalletViaHttp(clusterUrls[0]!, playerId, '500.00');
    const extTxId = `bet-50x-${randomUUID()}`;
    const idempotencyKey = `prov-s1:${extTxId}`;

    const responses = await Promise.all(
      Array.from({ length: 50 }, (_, index) =>
        submitWagerViaHttp(clusterUrls[index % clusterUrls.length]!, {
          providerId: 'prov-s1',
          externalTransactionId: extTxId,
          idempotencyKey,
          playerId,
          walletId: wallet.id,
          roundId: 'round-s1',
          gameId: 'fortune-chimp',
          kind: WagerKind.BET,
          amount: '25.00',
        }),
      ),
    );

    for (const res of responses) {
      expect(res.status).toBe(200);
      expect(res.body.status).toBe(WagerStatus.PROCESSED);
      expect(res.body.balance).toEqual({ amount: '475.00', currency: 'BRL' });
    }

    const txIds = new Set(responses.map((r) => r.body.transactionId));
    expect(txIds.size).toBe(1);

    const freshExecutions = responses.filter((r) => r.body.idempotentReplay === false);
    const replays = responses.filter((r) => r.body.idempotentReplay === true);
    expect(freshExecutions.length).toBe(1);
    expect(replays.length).toBe(49);

    const recon = await assertWalletMatchesLedger(orm, wallet.id, '475.00');
    expect(recon.entryCount).toBe(2); // OPENING + 1 BET
    expect(recon.version).toBe(2);
  }, 30_000);

  it('Scenario 2: handles 2x80.00 BRL BET race on 100.00 BRL balance across separate instances', async () => {
    const playerId = `player-s2-${randomUUID()}`;
    const wallet = await createWalletViaHttp(clusterUrls[0]!, playerId, '100.00');
    const betA = `bet-80a-${randomUUID()}`;
    const betB = `bet-80b-${randomUUID()}`;

    const [resA, resB] = await Promise.all([
      submitWagerViaHttp(clusterUrls[0]!, {
        providerId: 'prov-s2',
        externalTransactionId: betA,
        playerId,
        walletId: wallet.id,
        roundId: 'round-s2',
        gameId: 'slot-s2',
        kind: WagerKind.BET,
        amount: '80.00',
      }),
      submitWagerViaHttp(clusterUrls[1]!, {
        providerId: 'prov-s2',
        externalTransactionId: betB,
        playerId,
        walletId: wallet.id,
        roundId: 'round-s2',
        gameId: 'slot-s2',
        kind: WagerKind.BET,
        amount: '80.00',
      }),
    ]);

    const sortedStatuses = [resA.status, resB.status].sort();
    expect(sortedStatuses).toEqual([200, 422]);

    const winner = resA.status === 200 ? { ext: betA, res: resA } : { ext: betB, res: resB };
    const loser = resA.status === 422 ? resA : resB;

    expect(winner.res.body.status).toBe(WagerStatus.PROCESSED);
    expect(winner.res.body.balance).toEqual({ amount: '20.00', currency: 'BRL' });
    expect(loser.body.status).toBe(WagerStatus.REJECTED);
    expect(loser.body.failureCode).toBe(FailureCode.INSUFFICIENT_FUNDS);

    // Retry do vencedor em uma 3a instância não duplica o débito
    const retryWinner = await submitWagerViaHttp(clusterUrls[2]!, {
      providerId: 'prov-s2',
      externalTransactionId: winner.ext,
      playerId,
      walletId: wallet.id,
      roundId: 'round-s2',
      gameId: 'slot-s2',
      kind: WagerKind.BET,
      amount: '80.00',
    });
    expect(retryWinner.status).toBe(200);
    expect(retryWinner.body.idempotentReplay).toBe(true);
    expect(retryWinner.body.balance).toEqual({ amount: '20.00', currency: 'BRL' });

    const recon = await assertWalletMatchesLedger(orm, wallet.id, '20.00');
    expect(recon.entryCount).toBe(2); // OPENING + 1 BET
  }, 30_000);

  it('Scenario 3: processes distinct wallets in parallel without global lock contention', async () => {
    const wallets = await Promise.all(
      Array.from({ length: 6 }, (_, i) =>
        createWalletViaHttp(
          clusterUrls[i % clusterUrls.length]!,
          `player-s3-${i}-${randomUUID()}`,
          '200.00',
        ),
      ),
    );

    const results = await Promise.all(
      wallets.flatMap((wallet, index) => {
        const roundId = `round-s3-${index}`;
        const betExt = `bet-s3-${index}-${randomUUID()}`;
        const winExt = `win-s3-${index}-${randomUUID()}`;

        return [
          submitWagerViaHttp(clusterUrls[index % clusterUrls.length]!, {
            providerId: 'prov-s3',
            externalTransactionId: betExt,
            playerId: wallet.playerId,
            walletId: wallet.id,
            roundId,
            gameId: 'slot-s3',
            kind: WagerKind.BET,
            amount: '50.00',
          }),
          submitWagerViaHttp(clusterUrls[(index + 1) % clusterUrls.length]!, {
            providerId: 'prov-s3',
            externalTransactionId: winExt,
            playerId: wallet.playerId,
            walletId: wallet.id,
            roundId,
            gameId: 'slot-s3',
            kind: WagerKind.WIN,
            amount: '20.00',
          }),
        ];
      }),
    );

    for (const res of results) {
      expect(res.status).toBe(200);
      expect(res.body.status).toBe(WagerStatus.PROCESSED);
    }

    for (const wallet of wallets) {
      const recon = await assertWalletMatchesLedger(orm, wallet.id, '170.00');
      expect(recon.entryCount).toBe(3); // OPENING + BET + WIN
    }
  }, 30_000);

  it('Scenario 4: executes mixed concurrent operations across >= 3 distinct instances and preserves ledger consistency', async () => {
    expect(clusterUrls.length).toBeGreaterThanOrEqual(3);

    const liveChecks = await Promise.all(
      clusterUrls.map((url) => httpJson<HealthLiveDto>(`${url}/health/live`)),
    );
    const distinctInstances = new Set(liveChecks.map((check) => check.body.instanceId));
    expect(distinctInstances.size).toBeGreaterThanOrEqual(3);

    const walletA = await createWalletViaHttp(
      clusterUrls[0]!,
      `player-s4a-${randomUUID()}`,
      '300.00',
    );
    const walletB = await createWalletViaHttp(
      clusterUrls[1]!,
      `player-s4b-${randomUUID()}`,
      '300.00',
    );

    const seedBetA = `seed-bet-a-${randomUUID()}`;
    const seedBetB = `seed-bet-b-${randomUUID()}`;
    await Promise.all([
      submitWagerViaHttp(clusterUrls[0]!, {
        providerId: 'prov-s4',
        externalTransactionId: seedBetA,
        playerId: walletA.playerId,
        walletId: walletA.id,
        roundId: 'round-seed-a',
        gameId: 'game-s4',
        kind: WagerKind.BET,
        amount: '40.00',
      }),
      submitWagerViaHttp(clusterUrls[1]!, {
        providerId: 'prov-s4',
        externalTransactionId: seedBetB,
        playerId: walletB.playerId,
        walletId: walletB.id,
        roundId: 'round-seed-b',
        gameId: 'game-s4',
        kind: WagerKind.BET,
        amount: '40.00',
      }),
    ]);

    const concurrentRequests = [
      ...Array.from({ length: 6 }, (_, i) =>
        submitWagerViaHttp(clusterUrls[i % clusterUrls.length]!, {
          providerId: 'prov-s4',
          externalTransactionId: `a-bet-${i}-${randomUUID()}`,
          playerId: walletA.playerId,
          walletId: walletA.id,
          roundId: `round-a-${i}`,
          gameId: 'game-s4',
          kind: WagerKind.BET,
          amount: '75.00',
        }),
      ),
      ...Array.from({ length: 6 }, (_, i) =>
        submitWagerViaHttp(clusterUrls[(i + 1) % clusterUrls.length]!, {
          providerId: 'prov-s4',
          externalTransactionId: `b-win-${i}-${randomUUID()}`,
          playerId: walletB.playerId,
          walletId: walletB.id,
          roundId: `round-b-${i}`,
          gameId: 'game-s4',
          kind: WagerKind.WIN,
          amount: '15.00',
        }),
      ),
      submitWagerViaHttp(clusterUrls[2]!, {
        providerId: 'prov-s4',
        externalTransactionId: `a-refund-${randomUUID()}`,
        playerId: walletA.playerId,
        walletId: walletA.id,
        roundId: 'round-seed-a',
        gameId: 'game-s4',
        kind: WagerKind.REFUND,
        amount: '40.00',
        referenceExternalTransactionId: seedBetA,
      }),
      submitWagerViaHttp(clusterUrls[0]!, {
        providerId: 'prov-s4',
        externalTransactionId: `b-loss-${randomUUID()}`,
        playerId: walletB.playerId,
        walletId: walletB.id,
        roundId: 'round-seed-b',
        gameId: 'game-s4',
        kind: WagerKind.LOSS,
        amount: '0.00',
      }),
    ];

    const responses = await Promise.all(concurrentRequests);
    for (const res of responses) {
      expect([200, 422]).toContain(res.status);
    }

    await assertWalletMatchesLedger(orm, walletA.id);
    const reconB = await assertWalletMatchesLedger(orm, walletB.id, '350.00');
    expect(reconB.entryCount).toBe(8); // OPENING + seedBetB + 6 WINs (LOSS sem ledger)
  }, 30_000);

  it('Scenario 5: recovers from worker crash after DB commit and before SQS ack via Inbox deduplication', async () => {
    await sqsClient.send(new PurgeQueueCommand({ QueueUrl: wagerQueueUrl })).catch(() => undefined);

    const playerId = `player-s5-${randomUUID()}`;
    const wallet = await createWalletViaHttp(clusterUrls[0]!, playerId, '100.00');

    const msgId = `msg-crash-${randomUUID()}`;
    const extTxId = `bet-crash-${randomUUID()}`;
    await sqsClient.send(
      new SendMessageCommand({
        QueueUrl: wagerQueueUrl,
        MessageBody: JSON.stringify({
          messageId: msgId,
          type: 'WagerTransactionRequested',
          occurredAt: new Date().toISOString(),
          data: {
            providerId: 'prov-s5',
            externalTransactionId: extTxId,
            idempotencyKey: `prov-s5:${extTxId}`,
            playerId,
            walletId: wallet.id,
            roundId: 'round-crash',
            gameId: 'fortune-chimp',
            kind: 'BET',
            money: { amount: '30.00', currency: 'BRL' },
          },
        }),
        MessageGroupId: wallet.id,
        MessageDeduplicationId: msgId,
      }),
    );

    const processWager = new ProcessWagerTransactionUseCase(
      txRunner,
      new SystemClock(),
      new UuidIdGenerator(),
    );

    // Worker 1 recebe com VisibilityTimeout=1s, faz commit no PostgreSQL e "morre" antes do DeleteMessageCommand
    const faultTransport = new FaultInjectingDeleteTransport(sqsClient);
    const crashingWorker = new SqsWagerConsumerWorker(faultTransport, processWager, {
      enabled: false,
      instanceId: 'crash-worker',
      queueUrl: wagerQueueUrl,
      dlqUrl: dlqQueueUrl,
      consumerName: 'wager-transactions-worker',
      waitTimeSeconds: 1,
      visibilityTimeoutSeconds: 1,
      maxMessages: 1,
      concurrency: 1,
      maxReceiveCount: 5,
      shutdownGracePeriodMs: 2_000,
    });

    await expect(
      (async () => {
        const polled = await crashingWorker.pollOnce();
        expect(polled).toBe(1);
        await waitUntil(async () => (crashingWorker.getInFlightCount() === 0 ? true : false), {
          timeoutMs: 5_000,
          intervalMs: 20,
          description: 'crashing worker attempt to complete/fail',
        });
      })(),
    ).resolves.toBeUndefined();

    // Embora DeleteMessage tenha falhado (simulação de kill pré-ack), o commit SQL já ocorreu
    expect(faultTransport.deleteAttempts).toBe(1);
    const afterCommitPreAck = await assertWalletMatchesLedger(orm, wallet.id, '70.00');
    expect(afterCommitPreAck.entryCount).toBe(2);

    // Worker 2 saudável assume após expiração do VisibilityTimeout (1s), recebe redelivery e faz ack via Inbox
    const healthyWorker = new SqsWagerConsumerWorker(sqsClient, processWager, {
      enabled: true,
      instanceId: 'recovery-worker',
      queueUrl: wagerQueueUrl,
      dlqUrl: dlqQueueUrl,
      consumerName: 'wager-transactions-worker',
      waitTimeSeconds: 1,
      visibilityTimeoutSeconds: 30,
      maxMessages: 10,
      concurrency: 2,
      maxReceiveCount: 5,
      shutdownGracePeriodMs: 3_000,
    });
    healthyWorker.start();

    try {
      await waitUntil(
        async () => {
          const inboxRows = await orm.em.execute<
            Array<{ processed_at: Date | null }>
          >(
            `SELECT processed_at FROM inbox_messages WHERE consumer_name = 'wager-transactions-worker' AND message_id = ?`,
            [msgId],
          );
          if (!inboxRows[0]?.processed_at) {
            return false;
          }

          const attrs = await sqsClient.send(
            new GetQueueAttributesCommand({
              QueueUrl: wagerQueueUrl,
              AttributeNames: [
                'ApproximateNumberOfMessages',
                'ApproximateNumberOfMessagesNotVisible',
              ],
            }),
          );
          const visible = Number(attrs.Attributes?.ApproximateNumberOfMessages ?? '0');
          const notVisible = Number(attrs.Attributes?.ApproximateNumberOfMessagesNotVisible ?? '0');
          return visible === 0 && notVisible === 0 ? true : false;
        },
        {
          timeoutMs: 12_000,
          intervalMs: 100,
          description: 'SQS redelivery recovery and message ack after post-commit crash',
        },
      );
    } finally {
      await healthyWorker.stop();
    }

    const finalRecon = await assertWalletMatchesLedger(orm, wallet.id, '70.00');
    expect(finalRecon.entryCount).toBe(2); // Sem débito duplicado após redelivery
  }, 30_000);

  it('Scenario 6: runs two concurrent outbox publisher processes over the same outbox (SKIP LOCKED)', async () => {
    await sqsClient.send(new PurgeQueueCommand({ QueueUrl: eventsQueueUrl })).catch(() => undefined);

    const wallets: WalletHttpDto[] = [];
    for (let i = 0; i < 6; i += 1) {
      const w = await createWalletViaHttp(
        clusterUrls[i % clusterUrls.length]!,
        `player-s6-${i}-${randomUUID()}`,
        '100.00',
      );
      wallets.push(w);
      await submitWagerViaHttp(clusterUrls[(i + 1) % clusterUrls.length]!, {
        providerId: 'prov-s6',
        externalTransactionId: `bet-s6-${i}-${randomUUID()}`,
        playerId: w.playerId,
        walletId: w.id,
        roundId: `round-s6-${i}`,
        gameId: 'slot-s6',
        kind: WagerKind.BET,
        amount: '15.00',
      });
    }

    const walletIds = wallets.map((w) => w.id);

    // Dois processos filhos independentes competindo pelos mesmos registros da outbox via SKIP LOCKED
    const pub1 = await spawnAppInstance({
      instanceId: 'outbox-pub-1',
      httpServerEnabled: false,
      sqsConsumerEnabled: false,
      outboxPublisherEnabled: true,
      pendingRefWorkerEnabled: false,
      extraEnv: {
        OUTBOX_BATCH_SIZE: '2',
        OUTBOX_POLL_INTERVAL_MS: '50',
      },
    });
    const pub2 = await spawnAppInstance({
      instanceId: 'outbox-pub-2',
      httpServerEnabled: false,
      sqsConsumerEnabled: false,
      outboxPublisherEnabled: true,
      pendingRefWorkerEnabled: false,
      extraEnv: {
        OUTBOX_BATCH_SIZE: '2',
        OUTBOX_POLL_INTERVAL_MS: '50',
      },
    });

    try {
      await waitUntil(
        async () => {
          const pendingRows = await orm.em.execute<Array<{ pending_count: number }>>(
            `
            SELECT COUNT(*)::integer AS pending_count
            FROM outbox_messages
            WHERE published_at IS NULL
              AND (
                aggregate_id = ANY(?::uuid[])
                OR (payload -> 'data' ->> 'walletId')::uuid = ANY(?::uuid[])
              )
            `,
            [walletIds, walletIds],
          );
          return Number(pendingRows[0]?.pending_count ?? 1) === 0 ? true : false;
        },
        {
          timeoutMs: 15_000,
          intervalMs: 100,
          description: 'two concurrent outbox publisher processes to drain all wallet events',
        },
      );
    } finally {
      await Promise.all([stopAppInstance(pub1), stopAppInstance(pub2)]);
    }

    const publishedRows = await orm.em.execute<Array<{ id: string; published_at: Date | null }>>(
      `
      SELECT id, published_at
      FROM outbox_messages
      WHERE aggregate_id = ANY(?::uuid[])
         OR (payload -> 'data' ->> 'walletId')::uuid = ANY(?::uuid[])
      `,
      [walletIds, walletIds],
    );
    expect(publishedRows.length).toBe(24); // 6 wallets * (2 OPENING + 2 BET events)
    expect(publishedRows.every((row) => row.published_at !== null)).toBe(true);

    for (const w of wallets) {
      await assertWalletMatchesLedger(orm, w.id, '85.00');
    }
  }, 45_000);

  it('Scenario 7: resolves out-of-order REFUND and ROLLBACK submitted via SQS before their references arrive', async () => {
    await sqsClient.send(new PurgeQueueCommand({ QueueUrl: wagerQueueUrl })).catch(() => undefined);

    const playerId = `player-s7-${randomUUID()}`;
    const wallet = await createWalletViaHttp(clusterUrls[0]!, playerId, '200.00');

    const betExtId = `bet-ooo-${randomUUID()}`;
    const winExtId = `win-ooo-${randomUUID()}`;
    const refundExtId = `refund-ooo-${randomUUID()}`;
    const rollbackExtId = `rollback-ooo-${randomUUID()}`;

    const workerProc = await spawnAppInstance({
      instanceId: 'ooo-worker-proc',
      httpServerEnabled: false,
      sqsConsumerEnabled: true,
      outboxPublisherEnabled: true,
      pendingRefWorkerEnabled: true,
      extraEnv: {
        SQS_WAIT_TIME_SECONDS: '1',
        OUTBOX_POLL_INTERVAL_MS: '50',
        PENDING_REF_POLL_INTERVAL_MS: '100',
        PENDING_REF_BASE_DELAY_MS: '100',
      },
    });

    try {
      // 1) Envia REFUND e ROLLBACK antes das transações referenciadas
      await sqsClient.send(
        new SendMessageCommand({
          QueueUrl: wagerQueueUrl,
          MessageGroupId: `${wallet.id}-refund`,
          MessageDeduplicationId: refundExtId,
          MessageBody: JSON.stringify({
            messageId: `msg-${refundExtId}`,
            type: 'WagerTransactionRequested',
            occurredAt: new Date().toISOString(),
            data: {
              providerId: 'prov-s7',
              externalTransactionId: refundExtId,
              idempotencyKey: `prov-s7:${refundExtId}`,
              playerId,
              walletId: wallet.id,
              roundId: 'round-s7-bet',
              gameId: 'slot-s7',
              kind: 'REFUND',
              money: { amount: '40.00', currency: 'BRL' },
              referenceExternalTransactionId: betExtId,
            },
          }),
        }),
      );

      await sqsClient.send(
        new SendMessageCommand({
          QueueUrl: wagerQueueUrl,
          MessageGroupId: `${wallet.id}-rollback`,
          MessageDeduplicationId: rollbackExtId,
          MessageBody: JSON.stringify({
            messageId: `msg-${rollbackExtId}`,
            type: 'WagerTransactionRequested',
            occurredAt: new Date().toISOString(),
            data: {
              providerId: 'prov-s7',
              externalTransactionId: rollbackExtId,
              idempotencyKey: `prov-s7:${rollbackExtId}`,
              playerId,
              walletId: wallet.id,
              roundId: 'round-s7-win',
              gameId: 'slot-s7',
              kind: 'ROLLBACK',
              money: { amount: '60.00', currency: 'BRL' },
              referenceExternalTransactionId: winExtId,
            },
          }),
        }),
      );

      await waitUntil(
        async () => {
          const rows = await orm.em.execute<Array<{ status: string }>>(
            `SELECT status FROM wager_transactions WHERE provider_id = 'prov-s7' AND external_transaction_id IN (?, ?)`,
            [refundExtId, rollbackExtId],
          );
          return rows.length === 2 && rows.every((r) => r.status === WagerStatus.PENDING_REFERENCE)
            ? true
            : false;
        },
        {
          timeoutMs: 15_000,
          intervalMs: 100,
          description: 'REFUND and ROLLBACK to enter PENDING_REFERENCE',
        },
      );

      // 2) Agora envia o BET e o WIN referenciados
      await sqsClient.send(
        new SendMessageCommand({
          QueueUrl: wagerQueueUrl,
          MessageGroupId: `${wallet.id}-bet`,
          MessageDeduplicationId: betExtId,
          MessageBody: JSON.stringify({
            messageId: `msg-${betExtId}`,
            type: 'WagerTransactionRequested',
            occurredAt: new Date().toISOString(),
            data: {
              providerId: 'prov-s7',
              externalTransactionId: betExtId,
              idempotencyKey: `prov-s7:${betExtId}`,
              playerId,
              walletId: wallet.id,
              roundId: 'round-s7-bet',
              gameId: 'slot-s7',
              kind: 'BET',
              money: { amount: '40.00', currency: 'BRL' },
            },
          }),
        }),
      );

      await sqsClient.send(
        new SendMessageCommand({
          QueueUrl: wagerQueueUrl,
          MessageGroupId: `${wallet.id}-win`,
          MessageDeduplicationId: winExtId,
          MessageBody: JSON.stringify({
            messageId: `msg-${winExtId}`,
            type: 'WagerTransactionRequested',
            occurredAt: new Date().toISOString(),
            data: {
              providerId: 'prov-s7',
              externalTransactionId: winExtId,
              idempotencyKey: `prov-s7:${winExtId}`,
              playerId,
              walletId: wallet.id,
              roundId: 'round-s7-win',
              gameId: 'slot-s7',
              kind: 'WIN',
              money: { amount: '60.00', currency: 'BRL' },
            },
          }),
        }),
      );

      await waitUntil(
        async () => {
          const rows = await orm.em.execute<Array<{ status: string }>>(
            `SELECT status FROM wager_transactions WHERE provider_id = 'prov-s7' AND external_transaction_id IN (?, ?, ?, ?)`,
            [betExtId, winExtId, refundExtId, rollbackExtId],
          );
          return rows.length === 4 && rows.every((r) => r.status === WagerStatus.PROCESSED)
            ? true
            : false;
        },
        {
          timeoutMs: 15_000,
          intervalMs: 100,
          description: 'PendingReferenceWorker to resolve out-of-order REFUND and ROLLBACK',
        },
      );
    } finally {
      await stopAppInstance(workerProc);
    }

    // 200.00 - 40.00 (BET) + 40.00 (REFUND) + 60.00 (WIN) - 60.00 (ROLLBACK) = 200.00
    const recon = await assertWalletMatchesLedger(orm, wallet.id, '200.00');
    expect(recon.entryCount).toBe(5);
  }, 45_000);

  it('Scenario 8: survives full service restart (SIGTERM + fresh process boot) with complete final consistency', async () => {
    await sqsClient.send(new PurgeQueueCommand({ QueueUrl: wagerQueueUrl })).catch(() => undefined);

    const restartEnv = {
      SQS_WAIT_TIME_SECONDS: '1',
      OUTBOX_POLL_INTERVAL_MS: '50',
      PENDING_REF_POLL_INTERVAL_MS: '100',
      PENDING_REF_BASE_DELAY_MS: '100',
    };

    const proc1 = await spawnAppInstance({
      instanceId: 'restart-proc-1',
      httpServerEnabled: true,
      sqsConsumerEnabled: true,
      outboxPublisherEnabled: true,
      pendingRefWorkerEnabled: true,
      extraEnv: restartEnv,
    });

    const playerId = `player-s8-${randomUUID()}`;
    let wallet!: WalletHttpDto;
    const initialBetExt = `bet-pre-restart-${randomUUID()}`;
    const lateBetExt = `bet-post-restart-${randomUUID()}`;
    const pendingRefundExt = `refund-across-restart-${randomUUID()}`;

    try {
      wallet = await createWalletViaHttp(proc1.baseUrl!, playerId, '150.00');

      const betRes = await submitWagerViaHttp(proc1.baseUrl!, {
        providerId: 'prov-s8',
        externalTransactionId: initialBetExt,
        playerId,
        walletId: wallet.id,
        roundId: 'round-s8-1',
        gameId: 'slot-s8',
        kind: WagerKind.BET,
        amount: '50.00',
      });
      expect(betRes.status).toBe(200);

      // REFUND sem referência chega antes do restart e fica persistido em PENDING_REFERENCE
      const pendingRes = await submitWagerViaHttp(proc1.baseUrl!, {
        providerId: 'prov-s8',
        externalTransactionId: pendingRefundExt,
        playerId,
        walletId: wallet.id,
        roundId: 'round-s8-2',
        gameId: 'slot-s8',
        kind: WagerKind.REFUND,
        amount: '40.00',
        referenceExternalTransactionId: lateBetExt,
      });
      expect(pendingRes.status).toBe(202);
    } finally {
      const exitCode = await stopAppInstance(proc1);
      expect(exitCode).toBe(0);
    }

    // Sobe nova instância após o restart do serviço
    const proc2 = await spawnAppInstance({
      instanceId: 'restart-proc-2',
      httpServerEnabled: true,
      sqsConsumerEnabled: true,
      outboxPublisherEnabled: true,
      pendingRefWorkerEnabled: true,
      extraEnv: restartEnv,
    });

    try {
      // Replay da transação pré-restart mantém snapshot e não duplica débito
      const replayAfterRestart = await submitWagerViaHttp(proc2.baseUrl!, {
        providerId: 'prov-s8',
        externalTransactionId: initialBetExt,
        playerId,
        walletId: wallet.id,
        roundId: 'round-s8-1',
        gameId: 'slot-s8',
        kind: WagerKind.BET,
        amount: '50.00',
      });
      expect(replayAfterRestart.status).toBe(200);
      expect(replayAfterRestart.body.idempotentReplay).toBe(true);
      expect(replayAfterRestart.body.balance).toEqual({ amount: '100.00', currency: 'BRL' });

      // Envia a referência faltante via SQS para o processo reiniciado
      await sqsClient.send(
        new SendMessageCommand({
          QueueUrl: wagerQueueUrl,
          MessageGroupId: wallet.id,
          MessageDeduplicationId: lateBetExt,
          MessageBody: JSON.stringify({
            messageId: `msg-${lateBetExt}`,
            type: 'WagerTransactionRequested',
            occurredAt: new Date().toISOString(),
            data: {
              providerId: 'prov-s8',
              externalTransactionId: lateBetExt,
              idempotencyKey: `prov-s8:${lateBetExt}`,
              playerId,
              walletId: wallet.id,
              roundId: 'round-s8-2',
              gameId: 'slot-s8',
              kind: 'BET',
              money: { amount: '40.00', currency: 'BRL' },
            },
          }),
        }),
      );

      await waitUntil(
        async () => {
          const rows = await orm.em.execute<Array<{ status: string }>>(
            `SELECT status FROM wager_transactions WHERE provider_id = 'prov-s8' AND external_transaction_id IN (?, ?)`,
            [lateBetExt, pendingRefundExt],
          );
          return rows.length === 2 && rows.every((r) => r.status === WagerStatus.PROCESSED)
            ? true
            : false;
        },
        {
          timeoutMs: 15_000,
          intervalMs: 100,
          description: 'restarted service instance to settle SQS BET and pre-restart PENDING_REFERENCE REFUND',
        },
      );
    } finally {
      const exitCode = await stopAppInstance(proc2);
      expect(exitCode).toBe(0);
    }

    // 150.00 - 50.00 (initialBet) - 40.00 (lateBet) + 40.00 (pendingRefund) = 100.00
    const recon = await assertWalletMatchesLedger(orm, wallet.id, '100.00');
    expect(recon.entryCount).toBe(4);
  }, 45_000);
});
