import { expect, it } from "bun:test";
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
} from "@aws-sdk/client-sqs";
import { randomUUID } from "node:crypto";
import { ProcessWagerTransactionUseCase } from "../../../src/application/use-cases/process-wager-transaction.use-case";
import { WagerKind } from "../../../src/domain/wagering/wager-kind";
import { WagerStatus } from "../../../src/domain/wagering/wager-status";
import { SystemClock } from "../../../src/infrastructure/config/system-clock.adapter";
import { UuidIdGenerator } from "../../../src/infrastructure/config/uuid-id-generator.adapter";
import {
  type SqsTransport,
  SqsWagerConsumerWorker,
} from "../../../src/infrastructure/messaging/sqs/sqs-wager-consumer.worker";
import {
  assertWalletMatchesLedger,
  spawnAppInstance,
  stopAppInstance,
  waitUntil,
} from "../../helpers/concurrency-test-helpers";
import {
  createWalletViaHttp,
  submitWagerViaHttp,
  type ConcurrencyScenarioContext,
  type WalletHttpDto,
} from "./shared";

class SimulatedCrashBeforeAckError extends Error {
  public constructor() {
    super(
      "Simulated worker crash after PostgreSQL commit and before SQS DeleteMessage ack",
    );
    this.name = "SimulatedCrashBeforeAckError";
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

export function registerMessagingFailureScenarios(
  context: ConcurrencyScenarioContext,
): void {
  it("Scenario 5: recovers from worker crash after DB commit and before SQS ack via Inbox deduplication", async () => {
    const {
      clusterUrls,
      dlqQueueUrl,
      orm,
      sqsClient,
      txRunner,
      wagerQueueUrl,
    } = context;
    await sqsClient
      .send(new PurgeQueueCommand({ QueueUrl: wagerQueueUrl }))
      .catch(() => undefined);

    const playerId = `player-s5-${randomUUID()}`;
    const wallet = await createWalletViaHttp(
      clusterUrls[0]!,
      playerId,
      "100.00",
    );

    const msgId = `msg-crash-${randomUUID()}`;
    const extTxId = `bet-crash-${randomUUID()}`;
    await sqsClient.send(
      new SendMessageCommand({
        QueueUrl: wagerQueueUrl,
        MessageBody: JSON.stringify({
          messageId: msgId,
          type: "WagerTransactionRequested",
          occurredAt: new Date().toISOString(),
          data: {
            providerId: "prov-s5",
            externalTransactionId: extTxId,
            idempotencyKey: `prov-s5:${extTxId}`,
            playerId,
            walletId: wallet.id,
            roundId: "round-crash",
            gameId: "fortune-chimp",
            kind: "BET",
            money: { amount: "30.00", currency: "BRL" },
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

    const faultTransport = new FaultInjectingDeleteTransport(sqsClient);
    const crashingWorker = new SqsWagerConsumerWorker(
      faultTransport,
      processWager,
      {
        enabled: false,
        instanceId: "crash-worker",
        queueUrl: wagerQueueUrl,
        dlqUrl: dlqQueueUrl,
        consumerName: "wager-transactions-worker",
        waitTimeSeconds: 1,
        visibilityTimeoutSeconds: 1,
        maxMessages: 1,
        concurrency: 1,
        maxReceiveCount: 5,
        shutdownGracePeriodMs: 2_000,
      },
    );

    await expect(
      (async () => {
        const polled = await crashingWorker.pollOnce();
        expect(polled).toBe(1);
        await waitUntil(
          async () => (crashingWorker.getInFlightCount() === 0 ? true : false),
          {
            timeoutMs: 5_000,
            intervalMs: 20,
            description: "crashing worker attempt to complete/fail",
          },
        );
      })(),
    ).resolves.toBeUndefined();

    expect(faultTransport.deleteAttempts).toBe(1);
    const afterCommitPreAck = await assertWalletMatchesLedger(
      orm,
      wallet.id,
      "70.00",
    );
    expect(afterCommitPreAck.entryCount).toBe(2);

    const healthyWorker = new SqsWagerConsumerWorker(sqsClient, processWager, {
      enabled: true,
      instanceId: "recovery-worker",
      queueUrl: wagerQueueUrl,
      dlqUrl: dlqQueueUrl,
      consumerName: "wager-transactions-worker",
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
                "ApproximateNumberOfMessages",
                "ApproximateNumberOfMessagesNotVisible",
              ],
            }),
          );
          const visible = Number(
            attrs.Attributes?.ApproximateNumberOfMessages ?? "0",
          );
          const notVisible = Number(
            attrs.Attributes?.ApproximateNumberOfMessagesNotVisible ?? "0",
          );
          return visible === 0 && notVisible === 0 ? true : false;
        },
        {
          timeoutMs: 12_000,
          intervalMs: 100,
          description:
            "SQS redelivery recovery and message ack after post-commit crash",
        },
      );
    } finally {
      await healthyWorker.stop();
    }

    const finalRecon = await assertWalletMatchesLedger(orm, wallet.id, "70.00");
    expect(finalRecon.entryCount).toBe(2);
  }, 30_000);

  it("Scenario 6: runs two concurrent outbox publisher processes over the same outbox (SKIP LOCKED)", async () => {
    const { clusterUrls, eventsQueueUrl, orm, sqsClient } = context;
    await sqsClient
      .send(new PurgeQueueCommand({ QueueUrl: eventsQueueUrl }))
      .catch(() => undefined);

    const wallets: WalletHttpDto[] = [];
    for (let i = 0; i < 6; i += 1) {
      const w = await createWalletViaHttp(
        clusterUrls[i % clusterUrls.length]!,
        `player-s6-${i}-${randomUUID()}`,
        "100.00",
      );
      wallets.push(w);
      await submitWagerViaHttp(clusterUrls[(i + 1) % clusterUrls.length]!, {
        providerId: "prov-s6",
        externalTransactionId: `bet-s6-${i}-${randomUUID()}`,
        playerId: w.playerId,
        walletId: w.id,
        roundId: `round-s6-${i}`,
        gameId: "slot-s6",
        kind: WagerKind.BET,
        amount: "15.00",
      });
    }

    const walletIds = wallets.map((w) => w.id);
    const walletIdPlaceholders = walletIds.map(() => "?").join(", ");

    const pub1 = await spawnAppInstance({
      instanceId: "outbox-pub-1",
      httpServerEnabled: false,
      sqsConsumerEnabled: false,
      outboxPublisherEnabled: true,
      pendingRefWorkerEnabled: false,
      extraEnv: {
        OUTBOX_BATCH_SIZE: "2",
        OUTBOX_POLL_INTERVAL_MS: "50",
        SQS_EVENTS_QUEUE_URL: eventsQueueUrl,
      },
    });
    const pub2 = await spawnAppInstance({
      instanceId: "outbox-pub-2",
      httpServerEnabled: false,
      sqsConsumerEnabled: false,
      outboxPublisherEnabled: true,
      pendingRefWorkerEnabled: false,
      extraEnv: {
        OUTBOX_BATCH_SIZE: "2",
        OUTBOX_POLL_INTERVAL_MS: "50",
        SQS_EVENTS_QUEUE_URL: eventsQueueUrl,
      },
    });

    try {
      await waitUntil(
        async () => {
          const pendingRows = await orm.em.execute<
            Array<{ pending_count: number }>
          >(
            `
            SELECT COUNT(*)::integer AS pending_count
            FROM outbox_messages
            WHERE published_at IS NULL
              AND (
                aggregate_id IN (${walletIdPlaceholders})
                OR (payload -> 'data' ->> 'walletId')::uuid IN (${walletIdPlaceholders})
              )
            `,
            [...walletIds, ...walletIds],
          );
          return Number(pendingRows[0]?.pending_count ?? 1) === 0
            ? true
            : false;
        },
        {
          timeoutMs: 15_000,
          intervalMs: 100,
          description:
            "two concurrent outbox publisher processes to drain all wallet events",
        },
      );
    } finally {
      await Promise.all([stopAppInstance(pub1), stopAppInstance(pub2)]);
    }

    const publishedRows = await orm.em.execute<
      Array<{ id: string; published_at: Date | null }>
    >(
      `
      SELECT id, published_at
      FROM outbox_messages
      WHERE aggregate_id IN (${walletIdPlaceholders})
         OR (payload -> 'data' ->> 'walletId')::uuid IN (${walletIdPlaceholders})
      `,
      [...walletIds, ...walletIds],
    );
    expect(publishedRows.length).toBe(24);
    expect(publishedRows.every((row) => row.published_at !== null)).toBe(true);

    for (const w of wallets) {
      await assertWalletMatchesLedger(orm, w.id, "85.00");
    }
  }, 45_000);

  it("Scenario 7: resolves out-of-order REFUND and ROLLBACK submitted via SQS before their references arrive", async () => {
    const {
      clusterUrls,
      dlqQueueUrl,
      eventsQueueUrl,
      orm,
      sqsClient,
      wagerQueueUrl,
    } = context;
    await sqsClient
      .send(new PurgeQueueCommand({ QueueUrl: wagerQueueUrl }))
      .catch(() => undefined);

    const playerId = `player-s7-${randomUUID()}`;
    const wallet = await createWalletViaHttp(
      clusterUrls[0]!,
      playerId,
      "200.00",
    );

    const betExtId = `bet-ooo-${randomUUID()}`;
    const winExtId = `win-ooo-${randomUUID()}`;
    const refundExtId = `refund-ooo-${randomUUID()}`;
    const rollbackExtId = `rollback-ooo-${randomUUID()}`;

    const workerProc = await spawnAppInstance({
      instanceId: "ooo-worker-proc",
      httpServerEnabled: false,
      sqsConsumerEnabled: true,
      outboxPublisherEnabled: true,
      pendingRefWorkerEnabled: true,
      extraEnv: {
        SQS_WAIT_TIME_SECONDS: "1",
        OUTBOX_POLL_INTERVAL_MS: "50",
        PENDING_REF_POLL_INTERVAL_MS: "100",
        PENDING_REF_BASE_DELAY_MS: "100",
        SQS_WAGER_QUEUE_URL: wagerQueueUrl,
        SQS_WAGER_DLQ_URL: dlqQueueUrl,
        SQS_EVENTS_QUEUE_URL: eventsQueueUrl,
      },
    });

    try {
      await sqsClient.send(
        new SendMessageCommand({
          QueueUrl: wagerQueueUrl,
          MessageGroupId: `${wallet.id}-refund`,
          MessageDeduplicationId: refundExtId,
          MessageBody: JSON.stringify({
            messageId: `msg-${refundExtId}`,
            type: "WagerTransactionRequested",
            occurredAt: new Date().toISOString(),
            data: {
              providerId: "prov-s7",
              externalTransactionId: refundExtId,
              idempotencyKey: `prov-s7:${refundExtId}`,
              playerId,
              walletId: wallet.id,
              roundId: "round-s7-bet",
              gameId: "slot-s7",
              kind: "REFUND",
              money: { amount: "40.00", currency: "BRL" },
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
            type: "WagerTransactionRequested",
            occurredAt: new Date().toISOString(),
            data: {
              providerId: "prov-s7",
              externalTransactionId: rollbackExtId,
              idempotencyKey: `prov-s7:${rollbackExtId}`,
              playerId,
              walletId: wallet.id,
              roundId: "round-s7-win",
              gameId: "slot-s7",
              kind: "ROLLBACK",
              money: { amount: "60.00", currency: "BRL" },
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
          return rows.length === 2 &&
            rows.every((r) => r.status === WagerStatus.PENDING_REFERENCE)
            ? true
            : false;
        },
        {
          timeoutMs: 15_000,
          intervalMs: 100,
          description: "REFUND and ROLLBACK to enter PENDING_REFERENCE",
        },
      );

      await sqsClient.send(
        new SendMessageCommand({
          QueueUrl: wagerQueueUrl,
          MessageGroupId: `${wallet.id}-bet`,
          MessageDeduplicationId: betExtId,
          MessageBody: JSON.stringify({
            messageId: `msg-${betExtId}`,
            type: "WagerTransactionRequested",
            occurredAt: new Date().toISOString(),
            data: {
              providerId: "prov-s7",
              externalTransactionId: betExtId,
              idempotencyKey: `prov-s7:${betExtId}`,
              playerId,
              walletId: wallet.id,
              roundId: "round-s7-bet",
              gameId: "slot-s7",
              kind: "BET",
              money: { amount: "40.00", currency: "BRL" },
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
            type: "WagerTransactionRequested",
            occurredAt: new Date().toISOString(),
            data: {
              providerId: "prov-s7",
              externalTransactionId: winExtId,
              idempotencyKey: `prov-s7:${winExtId}`,
              playerId,
              walletId: wallet.id,
              roundId: "round-s7-win",
              gameId: "slot-s7",
              kind: "WIN",
              money: { amount: "60.00", currency: "BRL" },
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
          return rows.length === 4 &&
            rows.every((r) => r.status === WagerStatus.PROCESSED)
            ? true
            : false;
        },
        {
          timeoutMs: 15_000,
          intervalMs: 100,
          description:
            "PendingReferenceWorker to resolve out-of-order REFUND and ROLLBACK",
        },
      );
    } finally {
      await stopAppInstance(workerProc);
    }

    const recon = await assertWalletMatchesLedger(orm, wallet.id, "200.00");
    expect(recon.entryCount).toBe(5);
  }, 45_000);

  it("Scenario 8: survives full service restart (SIGTERM + fresh process boot) with complete final consistency", async () => {
    const {
      clusterUrls,
      dlqQueueUrl,
      eventsQueueUrl,
      orm,
      sqsClient,
      wagerQueueUrl,
    } = context;
    await sqsClient
      .send(new PurgeQueueCommand({ QueueUrl: wagerQueueUrl }))
      .catch(() => undefined);

    const restartEnv = {
      SQS_WAIT_TIME_SECONDS: "1",
      SQS_VISIBILITY_TIMEOUT_SECONDS: "3",
      OUTBOX_POLL_INTERVAL_MS: "50",
      PENDING_REF_POLL_INTERVAL_MS: "100",
      PENDING_REF_BASE_DELAY_MS: "100",
      SQS_WAGER_QUEUE_URL: wagerQueueUrl,
      SQS_WAGER_DLQ_URL: dlqQueueUrl,
      SQS_EVENTS_QUEUE_URL: eventsQueueUrl,
    };

    const proc1 = await spawnAppInstance({
      instanceId: "restart-proc-1",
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
      wallet = await createWalletViaHttp(proc1.baseUrl!, playerId, "150.00");

      const betRes = await submitWagerViaHttp(proc1.baseUrl!, {
        providerId: "prov-s8",
        externalTransactionId: initialBetExt,
        playerId,
        walletId: wallet.id,
        roundId: "round-s8-1",
        gameId: "slot-s8",
        kind: WagerKind.BET,
        amount: "50.00",
      });
      expect(betRes.status).toBe(200);

      const pendingRes = await submitWagerViaHttp(proc1.baseUrl!, {
        providerId: "prov-s8",
        externalTransactionId: pendingRefundExt,
        playerId,
        walletId: wallet.id,
        roundId: "round-s8-2",
        gameId: "slot-s8",
        kind: WagerKind.REFUND,
        amount: "40.00",
        referenceExternalTransactionId: lateBetExt,
      });
      expect(pendingRes.status).toBe(202);
    } finally {
      const exitCode = await stopAppInstance(proc1);
      expect(exitCode).toBe(0);
    }

    const proc2 = await spawnAppInstance({
      instanceId: "restart-proc-2",
      httpServerEnabled: true,
      sqsConsumerEnabled: true,
      outboxPublisherEnabled: true,
      pendingRefWorkerEnabled: true,
      extraEnv: restartEnv,
    });

    try {
      const replayAfterRestart = await submitWagerViaHttp(proc2.baseUrl!, {
        providerId: "prov-s8",
        externalTransactionId: initialBetExt,
        playerId,
        walletId: wallet.id,
        roundId: "round-s8-1",
        gameId: "slot-s8",
        kind: WagerKind.BET,
        amount: "50.00",
      });
      expect(replayAfterRestart.status).toBe(200);
      expect(replayAfterRestart.body.idempotentReplay).toBe(true);
      expect(replayAfterRestart.body.balance).toEqual({
        amount: "100.00",
        currency: "BRL",
      });

      await sqsClient.send(
        new SendMessageCommand({
          QueueUrl: wagerQueueUrl,
          MessageGroupId: wallet.id,
          MessageDeduplicationId: lateBetExt,
          MessageBody: JSON.stringify({
            messageId: `msg-${lateBetExt}`,
            type: "WagerTransactionRequested",
            occurredAt: new Date().toISOString(),
            data: {
              providerId: "prov-s8",
              externalTransactionId: lateBetExt,
              idempotencyKey: `prov-s8:${lateBetExt}`,
              playerId,
              walletId: wallet.id,
              roundId: "round-s8-2",
              gameId: "slot-s8",
              kind: "BET",
              money: { amount: "40.00", currency: "BRL" },
            },
          }),
        }),
      );

      let observedStatuses: string[] = [];
      try {
        await waitUntil(
          async () => {
            const rows = await orm.em.execute<Array<{ status: string }>>(
              `SELECT status FROM wager_transactions WHERE provider_id = 'prov-s8' AND external_transaction_id IN (?, ?)`,
              [lateBetExt, pendingRefundExt],
            );
            observedStatuses = rows.map((row) => row.status);
            return rows.length === 2 &&
              rows.every((r) => r.status === WagerStatus.PROCESSED)
              ? true
              : false;
          },
          {
            timeoutMs: 15_000,
            intervalMs: 100,
            description:
              "restarted service instance to settle SQS BET and pre-restart PENDING_REFERENCE REFUND",
          },
        );
      } catch (error: unknown) {
        const queueState = await sqsClient.send(
          new GetQueueAttributesCommand({
            QueueUrl: wagerQueueUrl,
            AttributeNames: [
              "ApproximateNumberOfMessages",
              "ApproximateNumberOfMessagesNotVisible",
            ],
          }),
        );
        const activeQueries = await orm.em.execute<
          Array<{
            pid: number;
            state: string;
            wait_event_type: string | null;
            wait_event: string | null;
            query: string;
          }>
        >(
          `
          SELECT pid, state, wait_event_type, wait_event, left(query, 200) AS query
          FROM pg_stat_activity
          WHERE datname = current_database()
            AND pid <> pg_backend_pid()
            AND state <> 'idle'
          `,
        );
        throw new Error(
          `${error instanceof Error ? error.message : String(error)}\n` +
            `Observed transaction statuses: ${observedStatuses.join(", ")}\n` +
            `Wager queue URL: ${wagerQueueUrl}\n` +
            `Queue attributes: ${JSON.stringify(queueState.Attributes)}\n` +
            `Active database queries: ${JSON.stringify(activeQueries)}\n` +
            `Restarted service logs:\n${proc2.getLogs()}`,
          { cause: error },
        );
      }
    } finally {
      const exitCode = await stopAppInstance(proc2);
      expect(exitCode).toBe(0);
    }

    const recon = await assertWalletMatchesLedger(orm, wallet.id, "100.00");
    expect(recon.entryCount).toBe(4);
  }, 45_000);
}
