import {
  Inject,
  Injectable,
  Optional,
  type OnApplicationShutdown,
  type OnModuleInit,
} from '@nestjs/common';
import type { PublishOutboxBatchResult } from '../../../application/dtos/outbox.dto';
import { PublishOutboxBatchUseCase } from '../../../application/use-cases/publish-outbox-batch.use-case';
import { DI_TOKENS } from '../../config/di-tokens';
import type { MessagingConfig } from '../../config/messaging.config';
import { runWithLogContext } from '../../observability/log-context';
import type { MetricsService } from '../../observability/metrics.service';
import type { StructuredLoggerService } from '../../observability/structured-logger.service';
import {
  computePollErrorBackoffMs,
  interruptibleSleep,
} from '../shared/interruptible-sleep';

export interface OutboxPublisherWorkerConfig {
  readonly enabled: boolean;
  readonly instanceId: string;
  readonly batchSize: number;
  readonly pollIntervalMs: number;
  readonly maxAttempts: number;
  readonly shutdownGracePeriodMs: number;
}

@Injectable()
export class OutboxPublisherWorker implements OnModuleInit, OnApplicationShutdown {
  private readonly config: OutboxPublisherWorkerConfig;
  private loopAbortController: AbortController | null = null;
  private loopPromise: Promise<void> | null = null;
  private inFlightTick: Promise<PublishOutboxBatchResult> | null = null;
  private stopping = false;

  public constructor(
    @Inject(PublishOutboxBatchUseCase)
    private readonly publishOutboxBatch: PublishOutboxBatchUseCase,
    @Inject(DI_TOKENS.MESSAGING_CONFIG)
    messagingConfig: MessagingConfig | OutboxPublisherWorkerConfig,
    @Optional()
    @Inject(DI_TOKENS.METRICS)
    private readonly metrics?: MetricsService,
    @Optional()
    @Inject(DI_TOKENS.LOGGER)
    private readonly logger?: StructuredLoggerService,
  ) {
    if ('outboxBatchSize' in messagingConfig) {
      this.config = {
        enabled: messagingConfig.outboxPublisherEnabled,
        instanceId: messagingConfig.instanceId,
        batchSize: messagingConfig.outboxBatchSize,
        pollIntervalMs: messagingConfig.outboxPollIntervalMs,
        maxAttempts: messagingConfig.outboxMaxAttempts,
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

    this.emitLog('info', 'outbox.publisher.started', {
      batchSize: this.config.batchSize,
      pollIntervalMs: this.config.pollIntervalMs,
      maxAttempts: this.config.maxAttempts,
    });

    this.loopPromise = this.runLoop(this.loopAbortController.signal);
  }

  public async stop(): Promise<void> {
    if (this.loopPromise === null && this.inFlightTick === null) {
      return;
    }

    this.stopping = true;
    this.loopAbortController?.abort();

    if (this.loopPromise !== null) {
      await Promise.race([
        this.loopPromise,
        new Promise<void>((resolve) => {
          const timer = setTimeout(resolve, this.config.shutdownGracePeriodMs);
          if (typeof timer === 'object' && 'unref' in timer) {
            timer.unref();
          }
        }),
      ]);
      this.loopPromise = null;
    }

    this.emitLog('info', 'outbox.publisher.stopped', {});
  }

  public async runOnce(): Promise<PublishOutboxBatchResult> {
    if (this.inFlightTick !== null) {
      return this.inFlightTick;
    }

    const tick = runWithLogContext(
      {
        instanceId: this.config.instanceId,
        component: 'outbox-publisher',
      },
      () =>
        this.publishOutboxBatch
          .execute({
            batchSize: this.config.batchSize,
            maxAttempts: this.config.maxAttempts,
          })
          .then((result) => {
            if (result.failed > 0) {
              this.metrics?.recordRetry('outbox_publisher', result.failed);
            }
            return result;
          })
          .finally(() => {
            if (this.inFlightTick === tick) {
              this.inFlightTick = null;
            }
          }),
    );

    this.inFlightTick = tick;
    return tick;
  }

  private async runLoop(signal: AbortSignal): Promise<void> {
    let consecutiveErrors = 0;

    while (!this.stopping && !signal.aborted) {
      try {
        const result = await this.runOnce();
        consecutiveErrors = 0;

        if (result.exhausted > 0) {
          this.emitLog('error', 'outbox.publisher.max_attempts_reached', {
            exhausted: result.exhausted,
            maxAttempts: this.config.maxAttempts,
          });
        }

        if (result.failed > 0) {
          await interruptibleSleep(Math.max(this.config.pollIntervalMs, 1_000), signal);
        } else if (result.claimed >= this.config.batchSize && result.published > 0) {
          // Lote cheio publicado com sucesso: busca imediatamente o proximo lote sem esperar.
          continue;
        } else {
          await interruptibleSleep(this.config.pollIntervalMs, signal);
        }
      } catch (error: unknown) {
        if (this.stopping || signal.aborted) {
          break;
        }

        consecutiveErrors += 1;
        const backoffMs = computePollErrorBackoffMs(
          consecutiveErrors,
          this.config.pollIntervalMs,
          10_000,
        );

        if (consecutiveErrors === 1 || consecutiveErrors % 20 === 0) {
          this.emitLog('error', 'outbox.publisher.error', {
            consecutiveErrors,
            backoffMs,
            message: error instanceof Error ? error.message : 'Outbox publish batch failed',
          });
        }

        await interruptibleSleep(backoffMs, signal);
      }
    }
  }

  private emitLog(
    level: 'info' | 'warn' | 'error',
    event: string,
    fields: Readonly<Record<string, unknown>>,
  ): void {
    if (this.logger) {
      this.logger.emit(level, event, fields);
      return;
    }

    const line = JSON.stringify({
      level,
      event,
      instanceId: this.config.instanceId,
      ...fields,
      timestamp: new Date().toISOString(),
    });
    if (level === 'error') {
      console.error(line);
    } else if (level === 'warn') {
      console.warn(line);
    } else {
      console.log(line);
    }
  }
}
