import { describe, expect, it } from "bun:test";
import {
  ChangeMessageVisibilityCommand,
  type ChangeMessageVisibilityCommandOutput,
  DeleteMessageCommand,
  type DeleteMessageCommandOutput,
  ReceiveMessageCommand,
  type ReceiveMessageCommandOutput,
  SendMessageCommand,
  type SendMessageCommandOutput,
} from "@aws-sdk/client-sqs";
import { TransientInfrastructureError } from "../../src/application/errors/application-errors";
import type { Clock } from "../../src/application/ports/clock.port";
import type { IdGenerator } from "../../src/application/ports/id-generator.port";
import type {
  MessagePublisher,
  PublishMessageReceipt,
} from "../../src/application/ports/message-publisher.port";
import type { OutboxRepository } from "../../src/application/ports/outbox.repository";
import type {
  TransactionalRepositories,
  TransactionRunner,
} from "../../src/application/ports/transaction-runner.port";
import type { ProcessWagerTransactionResult } from "../../src/application/dtos/wager-transaction.dto";
import { ProcessWagerTransactionUseCase } from "../../src/application/use-cases/process-wager-transaction.use-case";
import { PublishOutboxBatchUseCase } from "../../src/application/use-cases/publish-outbox-batch.use-case";
import { ReprocessPendingReferenceUseCase } from "../../src/application/use-cases/reprocess-pending-reference.use-case";
import { WalletBalanceChanged } from "../../src/domain/events/wallet-balance-changed.event";
import { OutboxMessage } from "../../src/domain/messaging/outbox-message";
import { Money } from "../../src/domain/shared/money";
import { FailureCode } from "../../src/domain/shared/failure-code";
import { WagerKind } from "../../src/domain/wagering/wager-kind";
import { WagerStatus } from "../../src/domain/wagering/wager-status";
import { Wallet } from "../../src/domain/wallet/wallet";
import { loadMessagingConfig } from "../../src/infrastructure/config/messaging.config";
import { OutboxPublisherWorker } from "../../src/infrastructure/messaging/outbox/outbox-publisher.worker";
import {
  parseSqsWagerMessage,
  PermanentMessageError,
} from "../../src/infrastructure/messaging/sqs/sqs-message-parser";
import {
  computeVisibilityBackoffSeconds,
  type SqsTransport,
  SqsWagerConsumerWorker,
} from "../../src/infrastructure/messaging/sqs/sqs-wager-consumer.worker";
import { PendingReferenceWorker } from "../../src/infrastructure/messaging/workers/pending-reference.worker";

class FixedClock implements Clock {
  public constructor(private current: Date) {}

  public now(): Date {
    return new Date(this.current.getTime());
  }

  public advanceMs(ms: number): void {
    this.current = new Date(this.current.getTime() + ms);
  }
}

function makeWalletChangedOutboxMessage(
  id: string,
  occurredAt: Date,
): OutboxMessage {
  const walletId = "0192f291-27dd-7d3f-8071-5f8685deef37";
  const txId = `tx-${id}`;
  const { wallet } = Wallet.open({
    id: walletId,
    playerId: "player-1",
    currency: "BRL",
    initialBalance: Money.from("100.00", "BRL"),
    openingTransactionId: "open-1",
    openingLedgerEntryId: "entry-0",
    now: occurredAt,
  });

  const entry = wallet.debit({
    amount: Money.from("10.00", "BRL"),
    transactionId: txId,
    ledgerEntryId: `entry-${id}`,
    now: occurredAt,
  });

  const event = WalletBalanceChanged.from({
    eventId: id,
    correlationId: `corr-${id}`,
    occurredAt,
    wallet,
    ledgerEntry: entry,
  });

  return OutboxMessage.enqueue({ event, now: occurredAt });
}

class InMemoryOutboxOnlyTxRunner implements TransactionRunner {
  public readonly messages: OutboxMessage[];

  public constructor(initial: OutboxMessage[]) {
    this.messages = initial;
  }

  public async runInTransaction<T>(
    work: (repos: TransactionalRepositories) => Promise<T>,
  ): Promise<T> {
    const outboxRepo: OutboxRepository = {
      enqueue: async (msgs) => {
        this.messages.push(...msgs);
      },
      claimPendingBatch: async (now, limit, maxAttempts) => {
        return this.messages
          .filter(
            (m) =>
              m.isDue(now) &&
              (maxAttempts === undefined || m.attempts < maxAttempts),
          )
          .slice(0, limit);
      },
      markPublished: async (id, publishedAt) => {
        const found = this.messages.find((m) => m.id === id);
        found?.markPublished(publishedAt);
      },
      scheduleRetry: async (updated) => {
        const idx = this.messages.findIndex((m) => m.id === updated.id);
        if (idx >= 0) {
          this.messages[idx] = updated;
        }
      },
      getLagMetrics: async () => ({ pendingCount: 0, oldestLagSeconds: 0 }),
    };

    const unused = {} as never;
    return work({
      wallets: unused,
      wagerTransactions: unused,
      ledger: unused,
      inbox: unused,
      outbox: outboxRepo,
    });
  }
}

class FakeSqsTransport implements SqsTransport {
  public readonly receivedCommands: ReceiveMessageCommand[] = [];
  public readonly deletedCommands: DeleteMessageCommand[] = [];
  public readonly visibilityCommands: ChangeMessageVisibilityCommand[] = [];
  public readonly sentCommands: SendMessageCommand[] = [];
  public nextMessages: Array<{
    MessageId: string;
    ReceiptHandle: string;
    Body: string;
    Attributes?: Record<string, string>;
  }> = [];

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
    command: unknown,
    options?: { abortSignal?: AbortSignal },
  ): Promise<
    | ReceiveMessageCommandOutput
    | DeleteMessageCommandOutput
    | ChangeMessageVisibilityCommandOutput
    | SendMessageCommandOutput
  > {
    if (options?.abortSignal?.aborted) {
      const abortErr = new Error("Aborted");
      abortErr.name = "AbortError";
      throw abortErr;
    }

    if (command instanceof ReceiveMessageCommand) {
      this.receivedCommands.push(command);
      const count = command.input.MaxNumberOfMessages ?? 10;
      const batch = this.nextMessages.splice(0, count);
      return { $metadata: {}, Messages: batch };
    }
    if (command instanceof DeleteMessageCommand) {
      this.deletedCommands.push(command);
      return { $metadata: {} };
    }
    if (command instanceof ChangeMessageVisibilityCommand) {
      this.visibilityCommands.push(command);
      return { $metadata: {} };
    }
    if (command instanceof SendMessageCommand) {
      this.sentCommands.push(command);
      return {
        $metadata: {},
        MessageId: `dlq-msg-${this.sentCommands.length}`,
      };
    }
    throw new Error("Unsupported SQS command in fake transport");
  }
}

describe("Messaging Config & Worker Bootstrap Flags", () => {
  it("loads defaults and honors per-worker enable/disable environment variables", () => {
    const defaults = loadMessagingConfig({});
    expect(defaults.httpServerEnabled).toBe(true);
    expect(defaults.sqsConsumerEnabled).toBe(true);
    expect(defaults.outboxPublisherEnabled).toBe(true);
    expect(defaults.pendingRefWorkerEnabled).toBe(true);
    expect(defaults.sqsConsumerConcurrency).toBe(10);

    const workerOnly = loadMessagingConfig({
      HTTP_SERVER_ENABLED: "false",
      SQS_CONSUMER_ENABLED: "1",
      OUTBOX_PUBLISHER_ENABLED: "0",
      PENDING_REF_WORKER_ENABLED: "no",
      SQS_CONSUMER_CONCURRENCY: "4",
      SQS_MAX_RECEIVE_COUNT: "7",
      INSTANCE_ID: "worker-pod-2",
    });

    expect(workerOnly.httpServerEnabled).toBe(false);
    expect(workerOnly.sqsConsumerEnabled).toBe(true);
    expect(workerOnly.outboxPublisherEnabled).toBe(false);
    expect(workerOnly.pendingRefWorkerEnabled).toBe(false);
    expect(workerOnly.sqsConsumerConcurrency).toBe(4);
    expect(workerOnly.sqsMaxReceiveCount).toBe(7);
    expect(workerOnly.instanceId).toBe("worker-pod-2");

    expect(() =>
      loadMessagingConfig({ SQS_CONSUMER_ENABLED: "maybe" }),
    ).toThrow();
    expect(() =>
      loadMessagingConfig({ SQS_CONSUMER_CONCURRENCY: "0" }),
    ).toThrow();
  });
});

describe("SQS Message Parser", () => {
  const walletId = "0192f291-27dd-7d3f-8071-5f8685deef37";

  it("parses valid WagerTransactionRequested payload and computes deterministic canonical hash", () => {
    const bodyA = JSON.stringify({
      messageId: "msg-123",
      type: "WagerTransactionRequested",
      occurredAt: "2026-07-29T15:00:00.000Z",
      data: {
        providerId: "provider-a",
        externalTransactionId: "tx-123",
        idempotencyKey: "provider-a:tx-123",
        playerId: "player-1",
        walletId,
        roundId: "round-1",
        gameId: "fortune-chimp",
        kind: "BET",
        money: { amount: "25.00", currency: "BRL" },
      },
    });

    const bodyB = JSON.stringify({
      type: "WagerTransactionRequested",
      messageId: "msg-123",
      data: {
        money: { currency: "BRL", amount: "25.00" },
        kind: "BET",
        gameId: "fortune-chimp",
        roundId: "round-1",
        walletId,
        playerId: "player-1",
        externalTransactionId: "tx-123",
        providerId: "provider-a",
      },
    });

    const parsedA = parseSqsWagerMessage(bodyA);
    const parsedB = parseSqsWagerMessage(bodyB);

    expect(parsedA.messageId).toBe("msg-123");
    expect(parsedA.data.kind).toBe(WagerKind.BET);
    expect(parsedA.data.idempotencyKey).toBe("provider-a:tx-123");
    expect(parsedA.inboxPayloadHash).toBe(parsedB.inboxPayloadHash);
  });

  it("throws PermanentMessageError on malformed JSON, OPENING kind, numeric amount, and missing reference", () => {
    expect(() => parseSqsWagerMessage("{not-json")).toThrow(
      PermanentMessageError,
    );

    expect(() =>
      parseSqsWagerMessage(
        JSON.stringify({
          messageId: "msg-open",
          type: "WagerTransactionRequested",
          data: {
            providerId: "provider-a",
            externalTransactionId: "tx-open",
            playerId: "player-1",
            walletId,
            roundId: "round-1",
            gameId: "game-1",
            kind: "OPENING",
            money: { amount: "10.00", currency: "BRL" },
          },
        }),
      ),
    ).toThrow(PermanentMessageError);

    expect(() =>
      parseSqsWagerMessage(
        JSON.stringify({
          messageId: "msg-num",
          type: "WagerTransactionRequested",
          data: {
            providerId: "provider-a",
            externalTransactionId: "tx-num",
            playerId: "player-1",
            walletId,
            roundId: "round-1",
            gameId: "game-1",
            kind: "BET",
            money: { amount: 25, currency: "BRL" },
          },
        }),
      ),
    ).toThrow(PermanentMessageError);

    expect(() =>
      parseSqsWagerMessage(
        JSON.stringify({
          messageId: "msg-ref",
          type: "WagerTransactionRequested",
          data: {
            providerId: "provider-a",
            externalTransactionId: "tx-ref",
            playerId: "player-1",
            walletId,
            roundId: "round-1",
            gameId: "game-1",
            kind: "REFUND",
            money: { amount: "25.00", currency: "BRL" },
          },
        }),
      ),
    ).toThrow(PermanentMessageError);
  });
});

describe("PublishOutboxBatchUseCase & OutboxPublisherWorker", () => {
  it("claims due messages, publishes them, marks published, and schedules exponential backoff retry on failure", async () => {
    const t0 = new Date("2026-11-28T16:00:00.000Z");
    const clock = new FixedClock(t0);
    const msg1 = makeWalletChangedOutboxMessage(
      "00000000-0000-4000-8000-000000000001",
      t0,
    );
    const msg2 = makeWalletChangedOutboxMessage(
      "00000000-0000-4000-8000-000000000002",
      t0,
    );
    const msg3 = makeWalletChangedOutboxMessage(
      "00000000-0000-4000-8000-000000000003",
      t0,
    );

    const txRunner = new InMemoryOutboxOnlyTxRunner([msg1, msg2, msg3]);

    let callIndex = 0;
    const publishedIds: string[] = [];
    const publisher: MessagePublisher = {
      publish: async (message): Promise<PublishMessageReceipt> => {
        callIndex += 1;
        if (callIndex === 2) {
          throw new Error("SQS temporarily unavailable");
        }
        publishedIds.push(message.id);
        return { externalMessageId: `sqs-${message.id}` };
      },
    };

    const useCase = new PublishOutboxBatchUseCase(txRunner, publisher, clock);

    const first = await useCase.execute({ batchSize: 10, maxAttempts: 5 });
    expect(first).toEqual({
      claimed: 3,
      published: 1,
      failed: 1,
      exhausted: 0,
      abortedEarly: true,
    });
    expect(msg1.isPending()).toBe(false);
    expect(msg2.isPending()).toBe(true);
    expect(msg2.attempts).toBe(1);
    expect(msg2.nextAttemptAt.getTime()).toBeGreaterThan(t0.getTime());
    expect(msg3.isPending()).toBe(true);
    expect(msg3.attempts).toBe(0);

    const second = await useCase.execute({ batchSize: 10, maxAttempts: 5 });
    expect(second).toEqual({
      claimed: 1,
      published: 1,
      failed: 0,
      exhausted: 0,
      abortedEarly: false,
    });
    expect(publishedIds).toEqual([msg1.id, msg3.id]);

    clock.advanceMs(5_000);
    const third = await useCase.execute({ batchSize: 10, maxAttempts: 5 });
    expect(third.published).toBe(1);
    expect(msg2.isPending()).toBe(false);
  });

  it("respects worker enable toggle and stops cleanly after transient errors", async () => {
    const t0 = new Date("2026-11-28T16:00:00.000Z");
    const clock = new FixedClock(t0);
    const txRunner = new InMemoryOutboxOnlyTxRunner([]);
    const useCase = new PublishOutboxBatchUseCase(
      txRunner,
      { publish: async () => ({ externalMessageId: "1" }) },
      clock,
    );

    const disabledWorker = new OutboxPublisherWorker(useCase, {
      enabled: false,
      instanceId: "test-1",
      batchSize: 10,
      pollIntervalMs: 50,
      maxAttempts: 5,
      shutdownGracePeriodMs: 1_000,
    });
    disabledWorker.onModuleInit();
    await disabledWorker.stop();

    const failingWorker = new OutboxPublisherWorker(
      {
        execute: async () => {
          throw new Error("DB offline");
        },
      } as unknown as PublishOutboxBatchUseCase,
      {
        enabled: true,
        instanceId: "test-2",
        batchSize: 10,
        pollIntervalMs: 30,
        maxAttempts: 5,
        shutdownGracePeriodMs: 1_000,
      },
    );
    failingWorker.onModuleInit();
    await new Promise((resolve) => setTimeout(resolve, 40));
    await failingWorker.stop();
  });
});

describe("SqsWagerConsumerWorker", () => {
  const walletId = "0192f291-27dd-7d3f-8071-5f8685deef37";

  function validMessageBody(messageId: string, extId: string): string {
    return JSON.stringify({
      messageId,
      type: "WagerTransactionRequested",
      occurredAt: "2026-07-29T15:00:00.000Z",
      data: {
        providerId: "provider-a",
        externalTransactionId: extId,
        idempotencyKey: `provider-a:${extId}`,
        playerId: "player-1",
        walletId,
        roundId: "round-1",
        gameId: "slot-1",
        kind: "BET",
        money: { amount: "25.00", currency: "BRL" },
      },
    });
  }

  function makeConsumer(
    sqs: FakeSqsTransport,
    executeFn: () => Promise<ProcessWagerTransactionResult>,
    overrides: Partial<{ concurrency: number; maxReceiveCount: number }> = {},
  ): SqsWagerConsumerWorker {
    const fakeUseCase = {
      execute: executeFn,
    } as unknown as ProcessWagerTransactionUseCase;

    return new SqsWagerConsumerWorker(sqs, fakeUseCase, {
      enabled: false,
      instanceId: "test-instance",
      queueUrl: "http://localhost:4566/000000000000/wager-transactions.fifo",
      dlqUrl: "http://localhost:4566/000000000000/wager-transactions-dlq.fifo",
      consumerName: "wager-transactions-worker",
      waitTimeSeconds: 0,
      visibilityTimeoutSeconds: 30,
      maxMessages: 10,
      concurrency: overrides.concurrency ?? 5,
      maxReceiveCount: overrides.maxReceiveCount ?? 3,
      shutdownGracePeriodMs: 2_000,
      retryBaseDelaySeconds: 2,
      retryMaxDelaySeconds: 60,
    });
  }

  it("acks message after commit on processed, rejected, and replay outcomes without DLQ", async () => {
    const sqs = new FakeSqsTransport();
    const outcomes: ProcessWagerTransactionResult[] = [
      {
        outcome: "processed",
        transactionId: "tx-1",
        status: WagerStatus.PROCESSED,
        balance: { amount: "75.00", currency: "BRL" },
        referenceTransactionId: null,
        idempotentReplay: false,
      },
      {
        outcome: "rejected",
        transactionId: "tx-2",
        status: WagerStatus.REJECTED,
        failureCode: FailureCode.INSUFFICIENT_FUNDS,
        balance: { amount: "75.00", currency: "BRL" },
        referenceTransactionId: null,
        idempotentReplay: false,
      },
      {
        outcome: "replay",
        transactionId: "tx-1",
        status: WagerStatus.PROCESSED,
        balance: { amount: "75.00", currency: "BRL" },
        referenceTransactionId: null,
        failureCode: null,
        idempotentReplay: true,
      },
    ];

    let idx = 0;
    const worker = makeConsumer(sqs, async () => outcomes[idx++]!);

    await worker.handleMessage({
      MessageId: "sqs-1",
      ReceiptHandle: "rh-1",
      Body: validMessageBody("msg-1", "ext-1"),
    });
    await worker.handleMessage({
      MessageId: "sqs-2",
      ReceiptHandle: "rh-2",
      Body: validMessageBody("msg-2", "ext-2"),
    });
    await worker.handleMessage({
      MessageId: "sqs-3",
      ReceiptHandle: "rh-3",
      Body: validMessageBody("msg-1", "ext-1"),
    });

    expect(sqs.deletedCommands.map((c) => c.input.ReceiptHandle)).toEqual([
      "rh-1",
      "rh-2",
      "rh-3",
    ]);
    expect(sqs.sentCommands.length).toBe(0);
    expect(sqs.visibilityCommands.length).toBe(0);
  });

  it("routes permanent parse errors and idempotency conflicts directly to DLQ and acks source", async () => {
    const sqs = new FakeSqsTransport();
    const worker = makeConsumer(sqs, async () => ({
      outcome: "conflict",
      existingTransactionId: "tx-existing",
      idempotencyKey: "provider-a:ext-conflict",
      message: "Divergent payload",
    }));

    await worker.handleMessage({
      MessageId: "sqs-bad-json",
      ReceiptHandle: "rh-bad",
      Body: "{broken",
      Attributes: { MessageGroupId: walletId },
    });

    await worker.handleMessage({
      MessageId: "sqs-conflict",
      ReceiptHandle: "rh-conflict",
      Body: validMessageBody("msg-conflict", "ext-conflict"),
      Attributes: { MessageGroupId: walletId },
    });

    expect(sqs.sentCommands.length).toBe(2);
    const dlq1 = JSON.parse(sqs.sentCommands[0]!.input.MessageBody!) as {
      reasonCode: string;
    };
    const dlq2 = JSON.parse(sqs.sentCommands[1]!.input.MessageBody!) as {
      reasonCode: string;
    };
    expect(dlq1.reasonCode).toBe("INVALID_JSON");
    expect(dlq2.reasonCode).toBe("IDEMPOTENCY_CONFLICT");
    expect(sqs.sentCommands[0]!.input.MessageGroupId).toBe(walletId);
    expect(sqs.deletedCommands.map((c) => c.input.ReceiptHandle)).toEqual([
      "rh-bad",
      "rh-conflict",
    ]);
  });

  it("schedules visibility backoff on transient errors and moves to DLQ after maxReceiveCount", async () => {
    const sqs = new FakeSqsTransport();
    const worker = makeConsumer(
      sqs,
      async () => {
        throw new TransientInfrastructureError("lock timeout 55P03");
      },
      { maxReceiveCount: 3 },
    );

    await worker.handleMessage({
      MessageId: "sqs-t1",
      ReceiptHandle: "rh-t1",
      Body: validMessageBody("msg-t1", "ext-t1"),
      Attributes: { ApproximateReceiveCount: "1", MessageGroupId: walletId },
    });

    expect(sqs.deletedCommands.length).toBe(0);
    expect(sqs.sentCommands.length).toBe(0);
    expect(sqs.visibilityCommands.length).toBe(1);
    expect(
      sqs.visibilityCommands[0]!.input.VisibilityTimeout,
    ).toBeGreaterThanOrEqual(1);

    await worker.handleMessage({
      MessageId: "sqs-t3",
      ReceiptHandle: "rh-t3",
      Body: validMessageBody("msg-t1", "ext-t1"),
      Attributes: { ApproximateReceiveCount: "3", MessageGroupId: walletId },
    });

    expect(sqs.sentCommands.length).toBe(1);
    const dlqPayload = JSON.parse(sqs.sentCommands[0]!.input.MessageBody!) as {
      reasonCode: string;
    };
    expect(dlqPayload.reasonCode).toBe("MAX_RECEIVE_COUNT_EXCEEDED");
    expect(sqs.deletedCommands.map((c) => c.input.ReceiptHandle)).toEqual([
      "rh-t3",
    ]);

    const low = computeVisibilityBackoffSeconds(1, 2, 60, () => 1);
    const high = computeVisibilityBackoffSeconds(4, 2, 60, () => 1);
    expect(high).toBeGreaterThan(low);
  });

  it("enforces concurrency cap and drains in-flight messages gracefully on stop()", async () => {
    const sqs = new FakeSqsTransport();
    sqs.nextMessages = [
      {
        MessageId: "m1",
        ReceiptHandle: "r1",
        Body: validMessageBody("id-1", "ext-1"),
      },
      {
        MessageId: "m2",
        ReceiptHandle: "r2",
        Body: validMessageBody("id-2", "ext-2"),
      },
      {
        MessageId: "m3",
        ReceiptHandle: "r3",
        Body: validMessageBody("id-3", "ext-3"),
      },
    ];

    let releaseFirstTwo!: () => void;
    const gate = new Promise<void>((resolve) => {
      releaseFirstTwo = resolve;
    });

    let activeCount = 0;
    let maxObserved = 0;

    const worker = makeConsumer(
      sqs,
      async () => {
        activeCount += 1;
        maxObserved = Math.max(maxObserved, activeCount);
        await gate;
        activeCount -= 1;
        return {
          outcome: "processed",
          transactionId: "tx",
          status: WagerStatus.PROCESSED,
          balance: { amount: "100.00", currency: "BRL" },
          referenceTransactionId: null,
          idempotentReplay: false,
        };
      },
      { concurrency: 2 },
    );

    const polled = await worker.pollOnce();
    expect(polled).toBe(2);
    expect(sqs.receivedCommands[0]!.input.MaxNumberOfMessages).toBe(2);
    expect(worker.getInFlightCount()).toBe(2);

    const stopPromise = worker.stop();
    releaseFirstTwo();
    await stopPromise;

    expect(maxObserved).toBe(2);
    expect(worker.getInFlightCount()).toBe(0);
    expect(sqs.deletedCommands.length).toBe(2);
  });
});

describe("PendingReferenceWorker", () => {
  it("invokes ReprocessPendingReferenceUseCase with configured attempts and TTL without overlapping ticks", async () => {
    const calls: Array<{
      batchSize?: number;
      maxAttempts?: number;
      ttlHours?: number;
    }> = [];
    const fakeUseCase = {
      execute: async (cmd: {
        batchSize?: number;
        maxAttempts?: number;
        ttlHours?: number;
      }) => {
        calls.push(cmd);
        return {
          scanned: 2,
          processed: 1,
          rejected: 0,
          rescheduled: 1,
          skipped: 0,
        };
      },
    } as unknown as ReprocessPendingReferenceUseCase;

    const worker = new PendingReferenceWorker(fakeUseCase, {
      enabled: false,
      instanceId: "test-1",
      batchSize: 25,
      pollIntervalMs: 1_000,
      maxAttempts: 8,
      ttlHours: 24,
      shutdownGracePeriodMs: 1_000,
    });

    const res = await worker.runOnce();
    expect(res.processed).toBe(1);
    expect(calls).toEqual([{ batchSize: 25, maxAttempts: 8, ttlHours: 24 }]);
  });
});
