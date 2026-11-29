import { GetQueueAttributesCommand, SQSClient } from '@aws-sdk/client-sqs';
import type { MikroORM } from '@mikro-orm/postgresql';

export interface DependencyHealthCheck {
  readonly status: 'up' | 'down';
  readonly latencyMs: number;
  readonly error?: string | undefined;
}

export interface ReadinessStatus {
  readonly ready: boolean;
  readonly checks: {
    readonly postgres: DependencyHealthCheck;
    readonly sqs: DependencyHealthCheck;
  };
}

export interface ReadinessProbeConfig {
  readonly region: string;
  readonly endpointUrl: string;
  readonly accessKeyId: string;
  readonly secretAccessKey: string;
  readonly queueUrl: string;
  readonly timeoutMs?: number | undefined;
}

export class ReadinessProbeService {
  private readonly sqsClient: SQSClient;
  private readonly queueUrl: string;
  private readonly timeoutMs: number;

  public constructor(
    private readonly orm: MikroORM,
    config: ReadinessProbeConfig = {
      region: process.env.AWS_REGION ?? 'us-east-1',
      endpointUrl: process.env.AWS_ENDPOINT_URL ?? 'http://localhost:4566',
      accessKeyId: process.env.AWS_ACCESS_KEY_ID ?? 'test',
      secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY ?? 'test',
      queueUrl:
        process.env.SQS_WAGER_QUEUE_URL ??
        'http://localhost:4566/000000000000/wager-transactions.fifo',
      timeoutMs: 2_500,
    },
  ) {
    this.queueUrl = config.queueUrl;
    this.timeoutMs = config.timeoutMs ?? 2_500;
    this.sqsClient = new SQSClient({
      region: config.region,
      endpoint: config.endpointUrl,
      credentials: {
        accessKeyId: config.accessKeyId,
        secretAccessKey: config.secretAccessKey,
      },
    });
  }

  public async check(): Promise<ReadinessStatus> {
    const [postgres, sqs] = await Promise.all([this.checkPostgres(), this.checkSqs()]);

    return {
      ready: postgres.status === 'up' && sqs.status === 'up',
      checks: {
        postgres,
        sqs,
      },
    };
  }

  public destroy(): void {
    this.sqsClient.destroy();
  }

  private async checkPostgres(): Promise<DependencyHealthCheck> {
    const startedAt = Date.now();
    try {
      await this.withTimeout(this.orm.em.getConnection().execute('SELECT 1'), 'PostgreSQL');
      return {
        status: 'up',
        latencyMs: Date.now() - startedAt,
      };
    } catch (error: unknown) {
      return {
        status: 'down',
        latencyMs: Date.now() - startedAt,
        error: error instanceof Error ? error.message : 'PostgreSQL health check failed',
      };
    }
  }

  private async checkSqs(): Promise<DependencyHealthCheck> {
    const startedAt = Date.now();
    try {
      const command = new GetQueueAttributesCommand({
        QueueUrl: this.queueUrl,
        AttributeNames: ['QueueArn'],
      });
      await this.sqsClient.send(command, {
        abortSignal: AbortSignal.timeout(this.timeoutMs),
      });
      return {
        status: 'up',
        latencyMs: Date.now() - startedAt,
      };
    } catch (error: unknown) {
      return {
        status: 'down',
        latencyMs: Date.now() - startedAt,
        error: error instanceof Error ? error.message : 'SQS health check failed',
      };
    }
  }

  private async withTimeout<T>(promise: Promise<T>, label: string): Promise<T> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeoutPromise = new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => {
        reject(new Error(`${label} health check timed out after ${this.timeoutMs}ms`));
      }, this.timeoutMs);
    });

    try {
      return await Promise.race([promise, timeoutPromise]);
    } finally {
      if (timer !== undefined) {
        clearTimeout(timer);
      }
    }
  }
}
