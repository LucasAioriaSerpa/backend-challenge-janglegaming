export interface MessagingConfig {
  readonly instanceId: string;
  readonly httpServerEnabled: boolean;
  readonly sqsConsumerEnabled: boolean;
  readonly outboxPublisherEnabled: boolean;
  readonly pendingRefWorkerEnabled: boolean;
  readonly shutdownGracePeriodMs: number;
  readonly awsRegion: string;
  readonly awsEndpointUrl: string;
  readonly awsAccessKeyId: string;
  readonly awsSecretAccessKey: string;
  readonly wagerQueueUrl: string;
  readonly wagerDlqUrl: string;
  readonly eventsQueueUrl: string;
  readonly sqsWaitTimeSeconds: number;
  readonly sqsVisibilityTimeoutSeconds: number;
  readonly sqsMaxMessages: number;
  readonly sqsConsumerConcurrency: number;
  readonly sqsMaxReceiveCount: number;
  readonly sqsConsumerName: string;
  readonly outboxBatchSize: number;
  readonly outboxPollIntervalMs: number;
  readonly outboxMaxAttempts: number;
  readonly outboxPublishTimeoutMs: number;
  readonly pendingRefBatchSize: number;
  readonly pendingRefPollIntervalMs: number;
  readonly pendingRefMaxAttempts: number;
  readonly pendingRefTtlHours: number;
  readonly pendingRefBaseDelayMs: number;
}

function parseBooleanEnv(raw: string | undefined, defaultValue: boolean, name: string): boolean {
  if (raw === undefined || raw.trim() === '') {
    return defaultValue;
  }

  const normalized = raw.trim().toLowerCase();
  if (normalized === 'true' || normalized === '1' || normalized === 'yes') {
    return true;
  }
  if (normalized === 'false' || normalized === '0' || normalized === 'no') {
    return false;
  }

  throw new Error(`Invalid boolean value for ${name}: "${raw}"`);
}

function parseIntEnv(
  raw: string | undefined,
  defaultValue: number,
  min: number,
  max: number,
  name: string,
): number {
  if (raw === undefined || raw.trim() === '') {
    return defaultValue;
  }

  const parsed = Number(raw.trim());
  if (!Number.isInteger(parsed) || parsed < min || parsed > max) {
    throw new Error(`Invalid integer value for ${name}: "${raw}" (expected ${min}..${max})`);
  }

  return parsed;
}

export function loadMessagingConfig(
  env: Record<string, string | undefined> = process.env,
): MessagingConfig {
  return {
    instanceId: env.INSTANCE_ID?.trim() || 'local-1',
    httpServerEnabled: parseBooleanEnv(env.HTTP_SERVER_ENABLED, true, 'HTTP_SERVER_ENABLED'),
    sqsConsumerEnabled: parseBooleanEnv(env.SQS_CONSUMER_ENABLED, true, 'SQS_CONSUMER_ENABLED'),
    outboxPublisherEnabled: parseBooleanEnv(
      env.OUTBOX_PUBLISHER_ENABLED,
      true,
      'OUTBOX_PUBLISHER_ENABLED',
    ),
    pendingRefWorkerEnabled: parseBooleanEnv(
      env.PENDING_REF_WORKER_ENABLED,
      true,
      'PENDING_REF_WORKER_ENABLED',
    ),
    shutdownGracePeriodMs: parseIntEnv(
      env.SHUTDOWN_GRACE_PERIOD_MS,
      15_000,
      100,
      120_000,
      'SHUTDOWN_GRACE_PERIOD_MS',
    ),
    awsRegion: env.AWS_REGION?.trim() || 'us-east-1',
    awsEndpointUrl: env.AWS_ENDPOINT_URL?.trim() || 'http://localhost:4566',
    awsAccessKeyId: env.AWS_ACCESS_KEY_ID?.trim() || 'test',
    awsSecretAccessKey: env.AWS_SECRET_ACCESS_KEY?.trim() || 'test',
    wagerQueueUrl:
      env.SQS_WAGER_QUEUE_URL?.trim() ||
      'http://localhost:4566/000000000000/wager-transactions.fifo',
    wagerDlqUrl:
      env.SQS_WAGER_DLQ_URL?.trim() ||
      'http://localhost:4566/000000000000/wager-transactions-dlq.fifo',
    eventsQueueUrl:
      env.SQS_EVENTS_QUEUE_URL?.trim() ||
      'http://localhost:4566/000000000000/wager-events.fifo',
    sqsWaitTimeSeconds: parseIntEnv(env.SQS_WAIT_TIME_SECONDS, 20, 0, 20, 'SQS_WAIT_TIME_SECONDS'),
    sqsVisibilityTimeoutSeconds: parseIntEnv(
      env.SQS_VISIBILITY_TIMEOUT_SECONDS,
      30,
      1,
      43_200,
      'SQS_VISIBILITY_TIMEOUT_SECONDS',
    ),
    sqsMaxMessages: parseIntEnv(env.SQS_MAX_MESSAGES, 10, 1, 10, 'SQS_MAX_MESSAGES'),
    sqsConsumerConcurrency: parseIntEnv(
      env.SQS_CONSUMER_CONCURRENCY,
      10,
      1,
      100,
      'SQS_CONSUMER_CONCURRENCY',
    ),
    sqsMaxReceiveCount: parseIntEnv(env.SQS_MAX_RECEIVE_COUNT, 5, 1, 100, 'SQS_MAX_RECEIVE_COUNT'),
    sqsConsumerName: env.SQS_CONSUMER_NAME?.trim() || 'wager-transactions-worker',
    outboxBatchSize: parseIntEnv(env.OUTBOX_BATCH_SIZE, 50, 1, 500, 'OUTBOX_BATCH_SIZE'),
    outboxPollIntervalMs: parseIntEnv(
      env.OUTBOX_POLL_INTERVAL_MS,
      500,
      20,
      60_000,
      'OUTBOX_POLL_INTERVAL_MS',
    ),
    outboxMaxAttempts: parseIntEnv(env.OUTBOX_MAX_ATTEMPTS, 10, 1, 100, 'OUTBOX_MAX_ATTEMPTS'),
    outboxPublishTimeoutMs: parseIntEnv(
      env.OUTBOX_PUBLISH_TIMEOUT_MS,
      3_000,
      100,
      30_000,
      'OUTBOX_PUBLISH_TIMEOUT_MS',
    ),
    pendingRefBatchSize: parseIntEnv(
      env.PENDING_REF_BATCH_SIZE,
      50,
      1,
      500,
      'PENDING_REF_BATCH_SIZE',
    ),
    pendingRefPollIntervalMs: parseIntEnv(
      env.PENDING_REF_POLL_INTERVAL_MS,
      5_000,
      50,
      300_000,
      'PENDING_REF_POLL_INTERVAL_MS',
    ),
    pendingRefMaxAttempts: parseIntEnv(
      env.PENDING_REF_MAX_ATTEMPTS,
      8,
      1,
      100,
      'PENDING_REF_MAX_ATTEMPTS',
    ),
    pendingRefTtlHours: parseIntEnv(
      env.PENDING_REF_TTL_HOURS,
      24,
      1,
      720,
      'PENDING_REF_TTL_HOURS',
    ),
    pendingRefBaseDelayMs: parseIntEnv(
      env.PENDING_REF_BASE_DELAY_MS,
      5_000,
      10,
      60_000,
      'PENDING_REF_BASE_DELAY_MS',
    ),
  };
}
