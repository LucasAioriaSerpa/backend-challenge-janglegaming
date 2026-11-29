import {
  ChangeMessageVisibilityCommand,
  type ChangeMessageVisibilityCommandOutput,
  DeleteMessageCommand,
  type DeleteMessageCommandOutput,
  type Message,
  ReceiveMessageCommand,
  type ReceiveMessageCommandOutput,
  SendMessageCommand,
  type SendMessageCommandOutput,
} from '@aws-sdk/client-sqs';
import {
  Inject,
  Injectable,
  type OnApplicationShutdown,
  type OnModuleInit,
} from '@nestjs/common';
import {
  InvalidInputError,
  TransientInfrastructureError,
} from '../../../application/errors/application-errors';
import { ProcessWagerTransactionUseCase } from '../../../application/use-cases/process-wager-transaction.use-case';
import { DomainError } from '../../../domain/shared/domain-error';
import { DI_TOKENS } from '../../config/di-tokens';
import type { MessagingConfig } from '../../config/messaging.config';
import { isTransientPgError } from '../../persistence/mikroorm/pg-error';
import {
  computePollErrorBackoffMs,
  interruptibleSleep,
} from '../shared/interruptible-sleep';
import { parseSqsWagerMessage, PermanentMessageError } from './sqs-message-parser';

export interface SqsTransport {
  send(
    command: ReceiveMessageCommand,
    options?: { abortSignal?: AbortSignal },
  ): Promise<ReceiveMessageCommandOutput>;
  send(
    command: DeleteMessageCommand,
    options?: { abortSignal?: AbortSignal },
  ): Promise<DeleteMessageCommandOutput>;
  send(
    command: ChangeMessageVisibilityCommand,
    options?: { abortSignal?: AbortSignal },
  ): Promise<ChangeMessageVisibilityCommandOutput>;
  send(
    command: SendMessageCommand,
    options?: { abortSignal?: AbortSignal },
  ): Promise<SendMessageCommandOutput>;
}

export interface SqsWagerConsumerConfig {
  readonly enabled: boolean;
  readonly instanceId: string;
  readonly queueUrl: string;
  readonly dlqUrl: string;
  readonly consumerName: string;
  readonly waitTimeSeconds: number;
  readonly visibilityTimeoutSeconds: number;
  readonly maxMessages: number;
  readonly concurrency: number;
  readonly maxReceiveCount: number;
  readonly shutdownGracePeriodMs: number;
  readonly retryBaseDelaySeconds?: number | undefined;
  readonly retryMaxDelaySeconds?: number | undefined;
}

const TRANSIENT_SQS_ERROR_NAMES = new Set<string>([
  'TimeoutError',
  'RequestTimeout',
  'ServiceUnavailable',
  'ThrottlingException',
  'ProvisionedThroughputExceededException',
  'InternalError',
]);

const TRANSIENT_NODE_CODES = new Set<string>([
  'ECONNREFUSED',
  'ECONNRESET',
  'ETIMEDOUT',
  'EPIPE',
  'ENOTFOUND',
  'EAI_AGAIN',
]);

function isTransientError(error: unknown): boolean {
  if (error instanceof TransientInfrastructureError) {
    return true;
  }
  if (isTransientPgError(error)) {
    return true;
  }
  if (typeof error !== 'object' || error === null) {
    return false;
  }

  const candidate = error as {
    readonly name?: unknown;
    readonly code?: unknown;
    readonly $metadata?: { readonly httpStatusCode?: unknown };
  };

  if (typeof candidate.name === 'string' && TRANSIENT_SQS_ERROR_NAMES.has(candidate.name)) {
    return true;
  }
  if (typeof candidate.code === 'string' && TRANSIENT_NODE_CODES.has(candidate.code)) {
    return true;
  }
  if (
    typeof candidate.$metadata?.httpStatusCode === 'number' &&
    candidate.$metadata.httpStatusCode >= 500
  ) {
    return true;
  }

  return false;
}

export function computeVisibilityBackoffSeconds(
  receiveCount: number,
  baseSeconds = 2,
  maxSeconds = 60,
  randomFn: () => number = Math.random,
): number {
  const exponent = Math.max(0, Math.min(receiveCount - 1, 10));
  const cap = Math.min(maxSeconds, baseSeconds * 2 ** exponent);
  const clampedRandom = Math.max(0, Math.min(1, randomFn()));
  return Math.max(1, Math.floor(cap / 2 + clampedRandom * (cap / 2)));
}

function parseReceiveCount(message: Message): number {
  const raw = message.Attributes?.ApproximateReceiveCount;
  if (!raw) {
    return 1;
  }
  const parsed = Number(raw);
  return Number.isInteger(parsed) && parsed >= 1 ? parsed : 1;
}

@Injectable()
export class SqsWagerConsumerWorker implements OnModuleInit, OnApplicationShutdown {
  private readonly config: SqsWagerConsumerConfig;
  private readonly inFlight = new Map<Promise<void>, Message>();
  private loopAbortController: AbortController | null = null;
  private loopPromise: Promise<void> | null = null;
  private stopping = false;

  public constructor(
    @Inject(DI_TOKENS.SQS_CLIENT)
    private readonly sqsClient: SqsTransport,
    @Inject(ProcessWagerTransactionUseCase)
    private readonly processWagerTransaction: ProcessWagerTransactionUseCase,
    @Inject(DI_TOKENS.MESSAGING_CONFIG)
    messagingConfig: MessagingConfig | SqsWagerConsumerConfig,
  ) {
    if ('wagerQueueUrl' in messagingConfig) {
      this.config = {
        enabled: messagingConfig.sqsConsumerEnabled,
        instanceId: messagingConfig.instanceId,
        queueUrl: messagingConfig.wagerQueueUrl,
        dlqUrl: messagingConfig.wagerDlqUrl,
        consumerName: messagingConfig.sqsConsumerName,
        waitTimeSeconds: messagingConfig.sqsWaitTimeSeconds,
        visibilityTimeoutSeconds: messagingConfig.sqsVisibilityTimeoutSeconds,
        maxMessages: messagingConfig.sqsMaxMessages,
        concurrency: messagingConfig.sqsConsumerConcurrency,
        maxReceiveCount: messagingConfig.sqsMaxReceiveCount,
        shutdownGracePeriodMs: messagingConfig.shutdownGracePeriodMs,
      };
    } else {
      this.config = messagingConfig;
    }
  }

  public onModuleInit(): void {
    if (this.config.enabled) {
      this.start();
    }
  }

  public async onApplicationShutdown(): Promise<void> {
    await this.stop();
  }

  public start(): void {
    if (this.loopPromise !== null) {
      return;
    }

    this.stopping = false;
    this.loopAbortController = new AbortController();

    console.log(
      JSON.stringify({
        level: 'info',
        event: 'sqs.consumer.started',
        instanceId: this.config.instanceId,
        consumerName: this.config.consumerName,
        concurrency: this.config.concurrency,
        waitTimeSeconds: this.config.waitTimeSeconds,
        timestamp: new Date().toISOString(),
      }),
    );

    this.loopPromise = this.runPollLoop(this.loopAbortController.signal);
  }

  public async stop(): Promise<void> {
    if (this.loopPromise === null && this.inFlight.size === 0) {
      return;
    }

    this.stopping = true;
    this.loopAbortController?.abort();

    if (this.loopPromise !== null) {
      await this.loopPromise;
      this.loopPromise = null;
    }

    if (this.inFlight.size > 0) {
      const pendingTasks = [...this.inFlight.keys()];
      let timedOut = false;

      await Promise.race([
        Promise.allSettled(pendingTasks),
        new Promise<void>((resolve) => {
          const timer = setTimeout(() => {
            timedOut = true;
            resolve();
          }, this.config.shutdownGracePeriodMs);
          if (typeof timer === 'object' && 'unref' in timer) {
            timer.unref();
          }
        }),
      ]);

      if (timedOut && this.inFlight.size > 0) {
        const remainingMessages = [...this.inFlight.values()];
        await Promise.allSettled(
          remainingMessages.map((msg) => this.releaseVisibility(msg)),
        );
      }
    }

    console.log(
      JSON.stringify({
        level: 'info',
        event: 'sqs.consumer.stopped',
        instanceId: this.config.instanceId,
        consumerName: this.config.consumerName,
        timestamp: new Date().toISOString(),
      }),
    );
  }

  public getInFlightCount(): number {
    return this.inFlight.size;
  }

  public async pollOnce(signal?: AbortSignal): Promise<number> {
    const availableSlots = this.config.concurrency - this.inFlight.size;
    if (availableSlots <= 0) {
      if (this.inFlight.size > 0) {
        await Promise.race(this.inFlight.keys());
      }
      return 0;
    }

    const maxNumberOfMessages = Math.max(
      1,
      Math.min(10, this.config.maxMessages, availableSlots),
    );

    const receiveCmd = new ReceiveMessageCommand({
      QueueUrl: this.config.queueUrl,
      MaxNumberOfMessages: maxNumberOfMessages,
      WaitTimeSeconds: this.config.waitTimeSeconds,
      VisibilityTimeout: this.config.visibilityTimeoutSeconds,
      MessageSystemAttributeNames: ['ApproximateReceiveCount', 'MessageGroupId'],
      MessageAttributeNames: ['All'],
    });

    const response = await this.sqsClient.send(
      receiveCmd,
      signal ? { abortSignal: signal } : undefined,
    );

    const messages = response.Messages ?? [];
    for (const message of messages) {
      const task = this.handleMessage(message).finally(() => {
        this.inFlight.delete(task);
      });
      this.inFlight.set(task, message);
    }

    return messages.length;
  }

  public async handleMessage(message: Message): Promise<void> {
    const receiveCount = parseReceiveCount(message);
    const sqsMessageId = message.MessageId ?? 'unknown';

    let parsed;
    try {
      parsed = parseSqsWagerMessage(message.Body, message.MessageAttributes);
    } catch (error: unknown) {
      const reasonCode =
        error instanceof PermanentMessageError ? error.reasonCode : 'PERMANENT_PARSE_ERROR';
      const detail = error instanceof Error ? error.message : 'Invalid SQS message';

      await this.routeToDlqAndAck(message, {
        reasonCode,
        errorMessage: detail,
        receiveCount,
        correlationId: sqsMessageId,
      });
      return;
    }

    try {
      const result = await this.processWagerTransaction.execute({
        providerId: parsed.data.providerId,
        externalTransactionId: parsed.data.externalTransactionId,
        idempotencyKey: parsed.data.idempotencyKey,
        playerId: parsed.data.playerId,
        walletId: parsed.data.walletId,
        roundId: parsed.data.roundId,
        gameId: parsed.data.gameId,
        kind: parsed.data.kind,
        money: parsed.data.money,
        referenceExternalTransactionId: parsed.data.referenceExternalTransactionId,
        correlationId: parsed.correlationId,
        causationId: parsed.causationId,
        inboxContext: {
          consumerName: this.config.consumerName,
          messageId: parsed.messageId,
          payloadHash: parsed.inboxPayloadHash,
        },
      });

      if (result.outcome === 'conflict') {
        await this.routeToDlqAndAck(message, {
          reasonCode: 'IDEMPOTENCY_CONFLICT',
          errorMessage: result.message,
          receiveCount,
          correlationId: parsed.correlationId,
          messageId: parsed.messageId,
          transactionId: result.existingTransactionId ?? undefined,
          walletId: parsed.data.walletId,
          providerId: parsed.data.providerId,
        });
        return;
      }

      // Outcomes processed, rejected, pendingReference e replay são decisões
      // duráveis já persistidas no PostgreSQL; o ack ocorre somente após o commit.
      await this.ackMessage(message);
    } catch (error: unknown) {
      if (isTransientError(error)) {
        if (receiveCount >= this.config.maxReceiveCount) {
          await this.routeToDlqAndAck(message, {
            reasonCode: 'MAX_RECEIVE_COUNT_EXCEEDED',
            errorMessage: error instanceof Error ? error.message : 'Transient error limit reached',
            receiveCount,
            correlationId: parsed.correlationId,
            messageId: parsed.messageId,
            walletId: parsed.data.walletId,
            providerId: parsed.data.providerId,
          });
          return;
        }

        const backoffSeconds = computeVisibilityBackoffSeconds(
          receiveCount,
          this.config.retryBaseDelaySeconds ?? 2,
          this.config.retryMaxDelaySeconds ?? 60,
        );
        await this.scheduleVisibilityRetry(message, backoffSeconds, {
          correlationId: parsed.correlationId,
          messageId: parsed.messageId,
          walletId: parsed.data.walletId,
          providerId: parsed.data.providerId,
          receiveCount,
          errorMessage: error instanceof Error ? error.message : 'Transient error',
        });
        return;
      }

      const reasonCode =
        error instanceof DomainError || error instanceof InvalidInputError
          ? error.code
          : 'PERMANENT_PROCESSING_ERROR';

      await this.routeToDlqAndAck(message, {
        reasonCode,
        errorMessage: error instanceof Error ? error.message : 'Permanent processing error',
        receiveCount,
        correlationId: parsed.correlationId,
        messageId: parsed.messageId,
        walletId: parsed.data.walletId,
        providerId: parsed.data.providerId,
      });
    }
  }

  private async runPollLoop(signal: AbortSignal): Promise<void> {
    let consecutiveFailures = 0;

    while (!this.stopping && !signal.aborted) {
      try {
        await this.pollOnce(signal);
        consecutiveFailures = 0;
      } catch (error: unknown) {
        if (this.stopping || signal.aborted) {
          break;
        }

        consecutiveFailures += 1;
        const backoffMs = computePollErrorBackoffMs(consecutiveFailures);

        if (consecutiveFailures === 1 || consecutiveFailures % 10 === 0) {
          console.error(
            JSON.stringify({
              level: 'error',
              event: 'sqs.consumer.poll_error',
              instanceId: this.config.instanceId,
              consumerName: this.config.consumerName,
              consecutiveFailures,
              backoffMs,
              message: error instanceof Error ? error.message : 'SQS poll failed',
              timestamp: new Date().toISOString(),
            }),
          );
        }

        await interruptibleSleep(backoffMs, signal);
      }
    }
  }

  private async ackMessage(message: Message): Promise<void> {
    if (!message.ReceiptHandle) {
      return;
    }

    await this.sqsClient.send(
      new DeleteMessageCommand({
        QueueUrl: this.config.queueUrl,
        ReceiptHandle: message.ReceiptHandle,
      }),
    );
  }

  private async scheduleVisibilityRetry(
    message: Message,
    backoffSeconds: number,
    meta: {
      readonly correlationId: string;
      readonly messageId: string;
      readonly walletId: string;
      readonly providerId: string;
      readonly receiveCount: number;
      readonly errorMessage: string;
    },
  ): Promise<void> {
    console.warn(
      JSON.stringify({
        level: 'warn',
        event: 'sqs.message.retry_scheduled',
        instanceId: this.config.instanceId,
        correlationId: meta.correlationId,
        messageId: meta.messageId,
        walletId: meta.walletId,
        providerId: meta.providerId,
        receiveCount: meta.receiveCount,
        backoffSeconds,
        error: meta.errorMessage,
        timestamp: new Date().toISOString(),
      }),
    );

    if (!message.ReceiptHandle) {
      return;
    }

    try {
      await this.sqsClient.send(
        new ChangeMessageVisibilityCommand({
          QueueUrl: this.config.queueUrl,
          ReceiptHandle: message.ReceiptHandle,
          VisibilityTimeout: backoffSeconds,
        }),
      );
    } catch {
      // Se o ReceiptHandle já expirou ou o SQS oscilar, o VisibilityTimeout original expirará normalmente.
    }
  }

  private async releaseVisibility(message: Message): Promise<void> {
    if (!message.ReceiptHandle) {
      return;
    }

    try {
      await this.sqsClient.send(
        new ChangeMessageVisibilityCommand({
          QueueUrl: this.config.queueUrl,
          ReceiptHandle: message.ReceiptHandle,
          VisibilityTimeout: 0,
        }),
      );
    } catch {
      // Melhor esforço durante encerramento gracioso.
    }
  }

  private async routeToDlqAndAck(
    message: Message,
    meta: {
      readonly reasonCode: string;
      readonly errorMessage: string;
      readonly receiveCount: number;
      readonly correlationId: string;
      readonly messageId?: string | undefined;
      readonly transactionId?: string | undefined;
      readonly walletId?: string | undefined;
      readonly providerId?: string | undefined;
    },
  ): Promise<void> {
    const groupId =
      message.Attributes?.MessageGroupId ?? meta.walletId ?? meta.messageId ?? 'dlq-default';
    const dedupId = `${meta.messageId ?? message.MessageId ?? 'unknown'}:${meta.reasonCode}:${meta.receiveCount}`;

    const dlqPayload = {
      reasonCode: meta.reasonCode,
      errorMessage: meta.errorMessage,
      receiveCount: meta.receiveCount,
      consumerName: this.config.consumerName,
      correlationId: meta.correlationId,
      originalSqsMessageId: message.MessageId ?? null,
      domainMessageId: meta.messageId ?? null,
      transactionId: meta.transactionId ?? null,
      walletId: meta.walletId ?? null,
      providerId: meta.providerId ?? null,
      failedAt: new Date().toISOString(),
      rawBody: message.Body ?? null,
    };

    await this.sqsClient.send(
      new SendMessageCommand({
        QueueUrl: this.config.dlqUrl,
        MessageBody: JSON.stringify(dlqPayload),
        MessageGroupId: groupId,
        MessageDeduplicationId: dedupId.slice(0, 128),
      }),
    );

    await this.ackMessage(message);

    console.error(
      JSON.stringify({
        level: 'error',
        event: 'sqs.message.dlq',
        instanceId: this.config.instanceId,
        reasonCode: meta.reasonCode,
        correlationId: meta.correlationId,
        messageId: meta.messageId ?? message.MessageId,
        transactionId: meta.transactionId,
        walletId: meta.walletId,
        providerId: meta.providerId,
        receiveCount: meta.receiveCount,
        timestamp: new Date().toISOString(),
      }),
    );
  }
}
