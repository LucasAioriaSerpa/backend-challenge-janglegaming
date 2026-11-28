import type { IntegrationEvent } from '../events/integration-event';
import { InvalidOutboxMessageError } from '../shared/domain-error';

export interface EnqueueOutboxMessageProps {
  readonly id?: string | undefined;
  readonly event: IntegrationEvent<unknown>;
  readonly now: Date;
}

export interface RehydrateOutboxMessageProps {
  readonly id: string;
  readonly aggregateId: string;
  readonly eventType: string;
  readonly payload: Record<string, unknown>;
  readonly occurredAt: Date;
  readonly attempts: number;
  readonly nextAttemptAt: Date;
  readonly publishedAt: Date | null;
}

const BASE_RETRY_DELAY_MS = 500;
const MAX_RETRY_DELAY_MS = 300_000;

export class OutboxMessage {
  private readonly _id: string;
  private readonly _aggregateId: string;
  private readonly _eventType: string;
  private readonly _payload: Record<string, unknown>;
  private readonly _occurredAt: Date;
  private _attempts: number;
  private _nextAttemptAt: Date;
  private _publishedAt: Date | null;

  private constructor(props: RehydrateOutboxMessageProps) {
    this._id = props.id;
    this._aggregateId = props.aggregateId;
    this._eventType = props.eventType;
    this._payload = props.payload;
    this._occurredAt = new Date(props.occurredAt.getTime());
    this._attempts = props.attempts;
    this._nextAttemptAt = new Date(props.nextAttemptAt.getTime());
    this._publishedAt = props.publishedAt ? new Date(props.publishedAt.getTime()) : null;
  }

  public static enqueue(props: EnqueueOutboxMessageProps): OutboxMessage {
    const serialized = props.event.toJSON();
    const id = props.id ?? props.event.eventId;

    if (!id || !props.event.aggregateId || !props.event.eventType) {
      throw new InvalidOutboxMessageError(
        'OutboxMessage requires id, aggregateId, and eventType',
      );
    }

    return new OutboxMessage({
      id,
      aggregateId: props.event.aggregateId,
      eventType: props.event.eventType,
      payload: serialized as unknown as Record<string, unknown>,
      occurredAt: props.event.occurredAt,
      attempts: 0,
      nextAttemptAt: props.now,
      publishedAt: null,
    });
  }

  public static rehydrate(props: RehydrateOutboxMessageProps): OutboxMessage {
    return new OutboxMessage(props);
  }

  public get id(): string {
    return this._id;
  }

  public get aggregateId(): string {
    return this._aggregateId;
  }

  public get eventType(): string {
    return this._eventType;
  }

  public get payload(): Record<string, unknown> {
    return this._payload;
  }

  public get occurredAt(): Date {
    return new Date(this._occurredAt.getTime());
  }

  public get attempts(): number {
    return this._attempts;
  }

  public get nextAttemptAt(): Date {
    return new Date(this._nextAttemptAt.getTime());
  }

  public get publishedAt(): Date | null {
    return this._publishedAt ? new Date(this._publishedAt.getTime()) : null;
  }

  public isPending(): boolean {
    return this._publishedAt === null;
  }

  public isDue(now: Date): boolean {
    return this.isPending() && this._nextAttemptAt.getTime() <= now.getTime();
  }

  public markPublished(now: Date): void {
    if (this._publishedAt !== null) {
      return;
    }
    this._publishedAt = new Date(now.getTime());
  }

  /**
   * Backoff exponencial com equal jitter para evitar thundering herd entre publishers concorrentes:
   * delay = (cap / 2) + random() * (cap / 2), onde cap = min(MAX_RETRY_DELAY_MS, BASE * 2^attempts)
   */
  public scheduleRetry(now: Date, randomFn: () => number = Math.random): void {
    if (!this.isPending()) {
      throw new InvalidOutboxMessageError(
        `Cannot schedule retry for already published outbox message ${this._id}`,
      );
    }

    const exponent = Math.min(this._attempts, 16);
    const exponentialCap = Math.min(MAX_RETRY_DELAY_MS, BASE_RETRY_DELAY_MS * 2 ** exponent);
    const clampedRandom = Math.max(0, Math.min(1, randomFn()));
    const delayMs = Math.floor(exponentialCap / 2 + clampedRandom * (exponentialCap / 2));

    this._attempts += 1;
    this._nextAttemptAt = new Date(now.getTime() + delayMs);
  }
}
