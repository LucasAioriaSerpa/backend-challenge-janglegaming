import { afterAll, beforeAll, describe } from "bun:test";
import {
  DeleteQueueCommand,
  PurgeQueueCommand,
  type SQSClient,
} from "@aws-sdk/client-sqs";
import { MikroORM } from "@mikro-orm/postgresql";
import { randomUUID } from "node:crypto";
import config from "../../mikro-orm.config";
import { loadMessagingConfig } from "../../src/infrastructure/config/messaging.config";
import { createSqsClient } from "../../src/infrastructure/messaging/sqs/sqs-client.factory";
import { MikroOrmTransactionRunner } from "../../src/infrastructure/persistence/mikroorm/mikroorm-transaction-runner";
import {
  ensureFifoQueues,
  spawnAppInstance,
  type SpawnedAppInstance,
  stopAppInstance,
  waitUntil,
} from "../helpers/concurrency-test-helpers";
import { registerConcurrentWagerScenarios } from "./concurrency-and-failure/concurrent-wager-scenarios";
import { registerMessagingFailureScenarios } from "./concurrency-and-failure/messaging-failure-scenarios";
import type { ConcurrencyScenarioContext } from "./concurrency-and-failure/shared";

describe("Concurrency & Failure Mandatory Scenarios (Etapa 7)", () => {
  let orm: MikroORM;
  let txRunner: MikroOrmTransactionRunner;
  let sqsClient: SQSClient;
  let wagerQueueUrl: string;
  let dlqQueueUrl: string;
  let eventsQueueUrl: string;

  const externalTargetUrls = (process.env.CONCURRENCY_TARGET_URLS ?? "")
    .split(",")
    .map((u) => u.trim())
    .filter((u) => u.length > 0);

  const spawnedCluster: SpawnedAppInstance[] = [];
  let clusterUrls: string[] = [];

  const context: ConcurrencyScenarioContext = {
    get orm() {
      return orm;
    },
    get txRunner() {
      return txRunner;
    },
    get sqsClient() {
      return sqsClient;
    },
    get wagerQueueUrl() {
      return wagerQueueUrl;
    },
    get dlqQueueUrl() {
      return dlqQueueUrl;
    },
    get eventsQueueUrl() {
      return eventsQueueUrl;
    },
    get clusterUrls() {
      return clusterUrls;
    },
  };

  beforeAll(async () => {
    orm = await MikroORM.init({
      ...config,
      debug: false,
    });
    await orm.migrator.up();
    txRunner = new MikroOrmTransactionRunner(orm);

    const messagingConfig = loadMessagingConfig();
    sqsClient = createSqsClient(messagingConfig);

    const queues = await ensureFifoQueues(
      sqsClient,
      `concurrency-${randomUUID().replaceAll("-", "").slice(0, 8)}`,
    );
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
    } else {
      const spawned = await Promise.all([
        spawnAppInstance({
          instanceId: "app-proc-1",
          httpServerEnabled: true,
          sqsConsumerEnabled: false,
          outboxPublisherEnabled: false,
          pendingRefWorkerEnabled: false,
        }),
        spawnAppInstance({
          instanceId: "app-proc-2",
          httpServerEnabled: true,
          sqsConsumerEnabled: false,
          outboxPublisherEnabled: false,
          pendingRefWorkerEnabled: false,
        }),
        spawnAppInstance({
          instanceId: "app-proc-3",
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
    }
  }, 30_000);

  afterAll(async () => {
    await Promise.allSettled(
      spawnedCluster.map((instance) => stopAppInstance(instance)),
    );
    const client = sqsClient as SQSClient | undefined;
    if (client) {
      const queueUrls = [wagerQueueUrl, dlqQueueUrl, eventsQueueUrl].filter(
        (url): url is string => typeof url === "string",
      );
      await Promise.allSettled(
        queueUrls.map((url) =>
          client.send(new DeleteQueueCommand({ QueueUrl: url })),
        ),
      );
      client.destroy();
    }
    await (orm as MikroORM | undefined)?.close(true);
  }, 30_000);

  registerConcurrentWagerScenarios(context);
  registerMessagingFailureScenarios(context);
});
