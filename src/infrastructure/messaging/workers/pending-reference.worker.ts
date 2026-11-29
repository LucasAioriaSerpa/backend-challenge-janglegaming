import {
  Inject,
  Injectable,
  type OnApplicationShutdown,
  type OnModuleInit,
} from '@nestjs/common';
import type { ReprocessPendingReferenceResult } from '../../../application/dtos/wager-transaction.dto';
import { ReprocessPendingReferenceUseCase } from '../../../application/use-cases/reprocess-pending-reference.use-case';
import { DI_TOKENS } from '../../config/di-tokens';
import type { MessagingConfig } from '../../config/messaging.config';
import {
  computePollErrorBackoffMs,
  interruptibleSleep,
} from '../shared/interruptible-sleep';

export interface PendingReferenceWorkerConfig {
  readonly enabled: boolean;
  readonly instanceId: string;
  readonly batchSize: number;
  readonly pollIntervalMs: number;
  readonly maxAttempts: number;
  readonly ttlHours: number;
  readonly baseDelayMs?: number | undefined;
  readonly shutdownGracePeriodMs: number;
}

@Injectable()
export class PendingReferenceWorker implements OnModuleInit, OnApplicationShutdown {
  private readonly config: PendingReferenceWorkerConfig;
  private loopAbortController: AbortController | null = null;
  private loopPromise: Promise<void> | null = null;
  private inFlightTick: Promise<ReprocessPendingReferenceResult> | null = null;
  private stopping = false;

  public constructor(
    @Inject(ReprocessPendingReferenceUseCase)
    private readonly reprocessPendingReference: ReprocessPendingReferenceUseCase,
    @Inject(DI_TOKENS.MESSAGING_CONFIG)
    messagingConfig: MessagingConfig | PendingReferenceWorkerConfig,
  ) {
    if ('pendingRefBatchSize' in messagingConfig) {
      this.config = {
        enabled: messagingConfig.pendingRefWorkerEnabled,
        instanceId: messagingConfig.instanceId,
        batchSize: messagingConfig.pendingRefBatchSize,
        pollIntervalMs: messagingConfig.pendingRefPollIntervalMs,
        maxAttempts: messagingConfig.pendingRefMaxAttempts,
        ttlHours: messagingConfig.pendingRefTtlHours,
        baseDelayMs: messagingConfig.pendingRefBaseDelayMs,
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
        event: 'pending_reference.worker.started',
        instanceId: this.config.instanceId,
        batchSize: this.config.batchSize,
        pollIntervalMs: this.config.pollIntervalMs,
        maxAttempts: this.config.maxAttempts,
        ttlHours: this.config.ttlHours,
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
        event: 'pending_reference.worker.stopped',
        instanceId: this.config.instanceId,
        timestamp: new Date().toISOString(),
      }),
    );
  }

  public async runOnce(): Promise<ReprocessPendingReferenceResult> {
    if (this.inFlightTick !== null) {
      return this.inFlightTick;
    }

    const tick = this.reprocessPendingReference
      .execute({
        batchSize: this.config.batchSize,
        maxAttempts: this.config.maxAttempts,
        ttlHours: this.config.ttlHours,
        ...(this.config.baseDelayMs !== undefined
          ? { baseDelayMs: this.config.baseDelayMs }
          : {}),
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

        if (result.scanned > 0) {
          console.log(
            JSON.stringify({
              level: 'info',
              event: 'pending_reference.worker.batch',
              instanceId: this.config.instanceId,
              scanned: result.scanned,
              processed: result.processed,
              rejected: result.rejected,
              rescheduled: result.rescheduled,
              skipped: result.skipped,
              timestamp: new Date().toISOString(),
            }),
          );
        }

        await interruptibleSleep(this.config.pollIntervalMs, signal);
      } catch (error: unknown) {
        if (this.stopping || signal.aborted) {
          break;
        }

        consecutiveErrors += 1;
        const backoffMs = computePollErrorBackoffMs(
          consecutiveErrors,
          this.config.pollIntervalMs,
          30_000,
        );

        if (consecutiveErrors === 1 || consecutiveErrors % 10 === 0) {
          console.error(
            JSON.stringify({
              level: 'error',
              event: 'pending_reference.worker.error',
              instanceId: this.config.instanceId,
              consecutiveErrors,
              backoffMs,
              message:
                error instanceof Error ? error.message : 'Pending reference worker tick failed',
              timestamp: new Date().toISOString(),
            }),
          );
        }

        await interruptibleSleep(backoffMs, signal);
      }
    }
  }
}
