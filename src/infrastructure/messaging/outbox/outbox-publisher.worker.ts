import {
  Inject,
  Injectable,
  type OnApplicationShutdown,
  type OnModuleInit,
} from '@nestjs/common';
import type { PublishOutboxBatchResult } from '../../../application/dtos/outbox.dto';
import { PublishOutboxBatchUseCase } from '../../../application/use-cases/publish-outbox-batch.use-case';
import { DI_TOKENS } from '../../config/di-tokens';
import type { MessagingConfig } from '../../config/messaging.config';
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

    console.log(
      JSON.stringify({
        level: 'info',
        event: 'outbox.publisher.started',
        instanceId: this.config.instanceId,
        batchSize: this.config.batchSize,
        pollIntervalMs: this.config.pollIntervalMs,
        maxAttempts: this.config.maxAttempts,
        timestamp: new Date().toISOString(),
      }),
    );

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

    console.log(
      JSON.stringify({
        level: 'info',
        event: 'outbox.publisher.stopped',
        instanceId: this.config.instanceId,
        timestamp: new Date().toISOString(),
      }),
    );
  }

  public async runOnce(): Promise<PublishOutboxBatchResult> {
    if (this.inFlightTick !== null) {
      return this.inFlightTick;
    }

    const tick = this.publishOutboxBatch
      .execute({
        batchSize: this.config.batchSize,
        maxAttempts: this.config.maxAttempts,
      })
      .finally(() => {
        if (this.inFlightTick === tick) {
          this.inFlightTick = null;
        }
      });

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
          console.error(
            JSON.stringify({
              level: 'error',
              event: 'outbox.publisher.max_attempts_reached',
              instanceId: this.config.instanceId,
              exhausted: result.exhausted,
              maxAttempts: this.config.maxAttempts,
              timestamp: new Date().toISOString(),
            }),
          );
        }

        if (result.failed > 0) {
          await interruptibleSleep(Math.max(this.config.pollIntervalMs, 1_000), signal);
        } else if (result.claimed >= this.config.batchSize && result.published > 0) {
          // Lote cheio publicado com sucesso: busca imediatamente o próximo lote sem esperar.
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
          console.error(
            JSON.stringify({
              level: 'error',
              event: 'outbox.publisher.error',
              instanceId: this.config.instanceId,
              consecutiveErrors,
              backoffMs,
              message: error instanceof Error ? error.message : 'Outbox publish batch failed',
              timestamp: new Date().toISOString(),
            }),
          );
        }

        await interruptibleSleep(backoffMs, signal);
      }
    }
  }
}
