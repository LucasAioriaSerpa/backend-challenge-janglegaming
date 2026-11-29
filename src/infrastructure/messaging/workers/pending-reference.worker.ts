import {
  Inject,
  Injectable,
  Optional,
  type OnApplicationShutdown,
  type OnModuleInit,
} from '@nestjs/common';
import type { ReprocessPendingReferenceResult } from '../../../application/dtos/wager-transaction.dto';
import { ReprocessPendingReferenceUseCase } from '../../../application/use-cases/reprocess-pending-reference.use-case';
import { DI_TOKENS } from '../../config/di-tokens';
import type { MessagingConfig } from '../../config/messaging.config';
import { runWithLogContext } from '../../observability/log-context';
import type { MetricsService } from '../../observability/metrics.service';
import type { StructuredLoggerService } from '../../observability/structured-logger.service';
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
    @Optional()
    @Inject(DI_TOKENS.METRICS)
    private readonly metrics?: MetricsService,
    @Optional()
    @Inject(DI_TOKENS.LOGGER)
    private readonly logger?: StructuredLoggerService,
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

    this.emitLog('info', 'pending_reference.worker.started', {
      batchSize: this.config.batchSize,
      pollIntervalMs: this.config.pollIntervalMs,
      maxAttempts: this.config.maxAttempts,
      ttlHours: this.config.ttlHours,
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

    this.emitLog('info', 'pending_reference.worker.stopped', {});
  }

  public async runOnce(): Promise<ReprocessPendingReferenceResult> {
    if (this.inFlightTick !== null) {
      return this.inFlightTick;
    }

    const tick = runWithLogContext(
      {
        instanceId: this.config.instanceId,
        component: 'pending-reference-worker',
      },
      () =>
        this.reprocessPendingReference
          .execute({
            batchSize: this.config.batchSize,
            maxAttempts: this.config.maxAttempts,
            ttlHours: this.config.ttlHours,
            ...(this.config.baseDelayMs !== undefined
              ? { baseDelayMs: this.config.baseDelayMs }
              : {}),
          })
          .then((result) => {
            if (result.rescheduled > 0) {
              this.metrics?.recordRetry('pending_reference_worker', result.rescheduled);
            }
            for (let i = 0; i < result.processed; i += 1) {
              this.metrics?.recordTransaction('pending_ref_worker', 'REVERSAL', 'PROCESSED');
            }
            for (let i = 0; i < result.rejected; i += 1) {
              this.metrics?.recordTransaction('pending_ref_worker', 'REVERSAL', 'REJECTED');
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

        if (result.scanned > 0) {
          this.emitLog('info', 'pending_reference.worker.batch', {
            scanned: result.scanned,
            processed: result.processed,
            rejected: result.rejected,
            rescheduled: result.rescheduled,
            skipped: result.skipped,
          });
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
          this.emitLog('error', 'pending_reference.worker.error', {
            consecutiveErrors,
            backoffMs,
            message:
              error instanceof Error ? error.message : 'Pending reference worker tick failed',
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
