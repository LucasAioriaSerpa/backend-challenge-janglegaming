import { expect } from "bun:test";
import { createServer } from "node:net";
import {
  CreateQueueCommand,
  GetQueueAttributesCommand,
  GetQueueUrlCommand,
  type SQSClient,
} from "@aws-sdk/client-sqs";
import type { MikroORM } from "@mikro-orm/postgresql";
import Decimal from "decimal.js";
import { LedgerDirection } from "../../src/domain/wallet/ledger-direction";

export interface WalletLedgerReconciliationAssertion {
  readonly walletId: string;
  readonly currency: string;
  readonly walletBalance: string;
  readonly sqlReconstructedBalance: string;
  readonly sequentialReconstructedBalance: string;
  readonly version: number;
  readonly entryCount: number;
}

export async function assertWalletMatchesLedger(
  orm: MikroORM,
  walletId: string,
  expectedBalance?: string,
): Promise<WalletLedgerReconciliationAssertion> {
  const walletRows = await orm.em.execute<
    Array<{
      id: string;
      currency: string;
      balance: string;
      version: number;
    }>
  >(
    `SELECT id, currency, balance::text AS balance, version FROM wallets WHERE id = ?`,
    [walletId],
  );

  const walletRow = walletRows[0];
  expect(walletRow).toBeDefined();
  if (!walletRow) {
    throw new Error(
      `Wallet not found during ledger consistency check: ${walletId}`,
    );
  }

  const normalizedWalletBalance = new Decimal(walletRow.balance).toFixed(2);

  const aggregateRows = await orm.em.execute<
    Array<{
      computed_balance: string;
      entry_count: number;
    }>
  >(
    `
    SELECT
      COALESCE(
        SUM(
          CASE
            WHEN direction = 'CREDIT' THEN amount
            WHEN direction = 'DEBIT' THEN -amount
            ELSE 0
          END
        ),
        0
      )::numeric(19,2)::text AS computed_balance,
      COUNT(*)::integer AS entry_count
    FROM wallet_ledger_entries
    WHERE wallet_id = ?
    `,
    [walletId],
  );

  const aggregate = aggregateRows[0] ?? {
    computed_balance: "0.00",
    entry_count: 0,
  };
  const sqlReconstructedBalance = new Decimal(
    aggregate.computed_balance,
  ).toFixed(2);

  const entries = await orm.em.execute<
    Array<{
      id: string;
      direction: string;
      amount: string;
      balance_before: string;
      balance_after: string;
    }>
  >(
    `
    SELECT
      id,
      direction,
      amount::text AS amount,
      balance_before::text AS balance_before,
      balance_after::text AS balance_after
    FROM wallet_ledger_entries
    WHERE wallet_id = ?
    ORDER BY created_at ASC, id ASC
    `,
    [walletId],
  );

  expect(entries.length).toBe(Number(aggregate.entry_count));

  let runningBalance = new Decimal("0.00");
  for (const entry of entries) {
    const amount = new Decimal(entry.amount);
    const before = new Decimal(entry.balance_before);
    const after = new Decimal(entry.balance_after);

    expect(amount.gt(0)).toBe(true);
    expect(before.toFixed(2)).toBe(runningBalance.toFixed(2));

    const expectedAfter =
      entry.direction === LedgerDirection.CREDIT
        ? before.plus(amount)
        : before.minus(amount);

    expect(after.toFixed(2)).toBe(expectedAfter.toFixed(2));
    expect(after.gte(0)).toBe(true);
    runningBalance = after;
  }

  const sequentialReconstructedBalance = runningBalance.toFixed(2);

  expect(normalizedWalletBalance).toBe(sqlReconstructedBalance);
  expect(normalizedWalletBalance).toBe(sequentialReconstructedBalance);

  if (expectedBalance !== undefined) {
    expect(normalizedWalletBalance).toBe(
      new Decimal(expectedBalance).toFixed(2),
    );
  }

  return {
    walletId,
    currency: walletRow.currency,
    walletBalance: normalizedWalletBalance,
    sqlReconstructedBalance,
    sequentialReconstructedBalance,
    version: Number(walletRow.version),
    entryCount: entries.length,
  };
}

export interface WaitUntilOptions {
  readonly timeoutMs?: number | undefined;
  readonly intervalMs?: number | undefined;
  readonly description: string;
}

export async function waitUntil<T>(
  predicate: () => Promise<T | null | false | undefined>,
  options: WaitUntilOptions,
): Promise<T> {
  const timeoutMs = options.timeoutMs ?? 15_000;
  const intervalMs = options.intervalMs ?? 50;
  const deadline = Date.now() + timeoutMs;
  let lastError: unknown = null;

  while (Date.now() <= deadline) {
    try {
      const value = await predicate();
      if (value !== null && value !== undefined && value !== false) {
        return value;
      }
      lastError = null;
    } catch (error: unknown) {
      lastError = error;
    }

    if (Date.now() >= deadline) {
      break;
    }

    await new Promise<void>((resolve) => {
      setTimeout(resolve, intervalMs);
    });
  }

  const reason =
    lastError instanceof Error ? ` (last error: ${lastError.message})` : "";
  throw new Error(
    `Timed out after ${timeoutMs}ms waiting for: ${options.description}${reason}`,
  );
}

export async function findFreePort(): Promise<number> {
  return new Promise<number>((resolve, reject) => {
    const server = createServer();
    server.unref();
    server.on("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      if (!address || typeof address === "string") {
        server.close(() =>
          reject(new Error("Unable to resolve ephemeral port")),
        );
        return;
      }
      const assignedPort = address.port;
      server.close((err) => {
        if (err) {
          reject(err);
          return;
        }
        resolve(assignedPort);
      });
    });
  });
}

export async function ensureFifoQueues(
  sqs: SQSClient,
  suffix = "",
): Promise<{
  readonly wagerQueueUrl: string;
  readonly dlqQueueUrl: string;
  readonly eventsQueueUrl: string;
}> {
  const queueSuffix = suffix ? `-${suffix}` : "";

  const getOrCreate = async (
    queueName: string,
    extraAttributes: Record<string, string> = {},
  ): Promise<string> => {
    try {
      const existing = await sqs.send(
        new GetQueueUrlCommand({ QueueName: queueName }),
      );
      if (existing.QueueUrl) {
        return existing.QueueUrl;
      }
    } catch {}

    const created = await sqs.send(
      new CreateQueueCommand({
        QueueName: queueName,
        Attributes: {
          FifoQueue: "true",
          ContentBasedDeduplication: "false",
          ...extraAttributes,
        },
      }),
    );

    if (!created.QueueUrl) {
      throw new Error(`Failed to create queue ${queueName}`);
    }
    return created.QueueUrl;
  };

  const dlqQueueUrl = await getOrCreate(
    `wager-transactions-dlq${queueSuffix}.fifo`,
  );
  const dlqAttrs = await sqs.send(
    new GetQueueAttributesCommand({
      QueueUrl: dlqQueueUrl,
      AttributeNames: ["QueueArn"],
    }),
  );
  const dlqArn = dlqAttrs.Attributes?.QueueArn;

  const wagerQueueUrl = await getOrCreate(
    `wager-transactions${queueSuffix}.fifo`,
    dlqArn
      ? {
          RedrivePolicy: JSON.stringify({
            deadLetterTargetArn: dlqArn,
            maxReceiveCount: "5",
          }),
        }
      : {},
  );
  const eventsQueueUrl = await getOrCreate(`wager-events${queueSuffix}.fifo`);

  return { wagerQueueUrl, dlqQueueUrl, eventsQueueUrl };
}

export interface SpawnedAppInstance {
  readonly instanceId: string;
  readonly baseUrl: string | null;
  readonly port: number | null;
  readonly process: ReturnType<typeof Bun.spawn>;
  readonly getLogs: () => string;
}

export interface SpawnAppOptions {
  readonly instanceId: string;
  readonly httpServerEnabled: boolean;
  readonly sqsConsumerEnabled: boolean;
  readonly outboxPublisherEnabled: boolean;
  readonly pendingRefWorkerEnabled: boolean;
  readonly extraEnv?: Record<string, string> | undefined;
  readonly startupTimeoutMs?: number | undefined;
}

async function streamToBuffer(
  stream: ReadableStream<Uint8Array> | number | null | undefined,
  append: (chunk: string) => void,
): Promise<void> {
  if (!stream || typeof stream === "number") {
    return;
  }
  const reader = stream.getReader();
  const decoder = new TextDecoder();
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) {
        break;
      }
      if (value) {
        append(decoder.decode(value, { stream: true }));
      }
    }
  } catch {}
}

export async function spawnAppInstance(
  options: SpawnAppOptions,
): Promise<SpawnedAppInstance> {
  const port = options.httpServerEnabled ? await findFreePort() : null;
  const baseUrl = port !== null ? `http://127.0.0.1:${port}` : null;

  let logs = "";
  const appendLog = (chunk: string): void => {
    logs = (logs + chunk).slice(-32_000);
  };

  const env: Record<string, string> = {};
  for (const [k, v] of Object.entries(process.env)) {
    if (v !== undefined) {
      env[k] = v;
    }
  }

  Object.assign(env, {
    NODE_ENV: "production",
    INSTANCE_ID: options.instanceId,
    HTTP_SERVER_ENABLED: options.httpServerEnabled ? "true" : "false",
    SQS_CONSUMER_ENABLED: options.sqsConsumerEnabled ? "true" : "false",
    OUTBOX_PUBLISHER_ENABLED: options.outboxPublisherEnabled ? "true" : "false",
    PENDING_REF_WORKER_ENABLED: options.pendingRefWorkerEnabled
      ? "true"
      : "false",
    SHUTDOWN_GRACE_PERIOD_MS: "5000",
    ...(port !== null ? { PORT: String(port) } : {}),
    ...(options.extraEnv ?? {}),
  });

  const child = Bun.spawn(["bun", "run", "src/main.ts"], {
    cwd: process.cwd(),
    env,
    stdout: "pipe",
    stderr: "pipe",
  });

  void streamToBuffer(child.stdout, appendLog);
  void streamToBuffer(child.stderr, appendLog);

  const startupTimeoutMs = options.startupTimeoutMs ?? 20_000;

  try {
    if (baseUrl !== null) {
      await waitUntil(
        async () => {
          if (child.exitCode !== null) {
            throw new Error(
              `Child process ${options.instanceId} exited prematurely with code ${child.exitCode}. Logs:\n${logs}`,
            );
          }
          const res = await fetch(`${baseUrl}/health/ready`);
          return res.status === 200 ? true : false;
        },
        {
          timeoutMs: startupTimeoutMs,
          intervalMs: 100,
          description: `child instance ${options.instanceId} readiness at ${baseUrl}/health/ready`,
        },
      );
    } else {
      await waitUntil(
        async () => {
          if (child.exitCode !== null) {
            throw new Error(
              `Worker process ${options.instanceId} exited prematurely with code ${child.exitCode}. Logs:\n${logs}`,
            );
          }
          return logs.includes("app.bootstrap.started") ? true : false;
        },
        {
          timeoutMs: startupTimeoutMs,
          intervalMs: 50,
          description: `worker instance ${options.instanceId} bootstrap log`,
        },
      );
    }
  } catch (error: unknown) {
    await stopAppInstance({
      instanceId: options.instanceId,
      baseUrl,
      port,
      process: child,
      getLogs: () => logs,
    });
    throw error;
  }

  return {
    instanceId: options.instanceId,
    baseUrl,
    port,
    process: child,
    getLogs: () => logs,
  };
}

export async function stopAppInstance(
  instance: SpawnedAppInstance,
  timeoutMs = 8_000,
): Promise<number> {
  if (instance.process.exitCode !== null) {
    return instance.process.exitCode;
  }

  instance.process.kill("SIGTERM");

  const exited = await Promise.race([
    instance.process.exited.then((code) => code),
    new Promise<"timeout">((resolve) => {
      setTimeout(() => resolve("timeout"), timeoutMs);
    }),
  ]);

  if (exited === "timeout") {
    instance.process.kill("SIGKILL");
    return instance.process.exited;
  }

  return exited;
}

export async function httpJson<T>(
  url: string,
  init?: RequestInit,
): Promise<{ readonly status: number; readonly body: T }> {
  const response = await fetch(url, init);
  const body = (await response.json()) as T;
  return { status: response.status, body };
}
