export interface IntegrationEventJSON<T> {
  readonly eventType: string;
  readonly version: number;
  readonly eventId: string;
  readonly aggregateId: string;
  readonly correlationId: string;
  readonly causationId?: string;
  readonly occurredAt: string;
  readonly data: T;
}

export interface IntegrationEventProps<T> {
  readonly eventId: string;
  readonly aggregateId: string;
  readonly correlationId: string;
  readonly causationId?: string | undefined;
  readonly occurredAt: Date;
  readonly data: T;
}

export abstract class IntegrationEvent<T> {
  public abstract readonly eventType: string;
  public abstract readonly version: number;
  public readonly eventId: string;
  public readonly aggregateId: string;
  public readonly correlationId: string;
  public readonly causationId?: string | undefined;
  public readonly occurredAt: Date;
  public readonly data: T;

  protected constructor(props: IntegrationEventProps<T>) {
    this.eventId = props.eventId;
    this.aggregateId = props.aggregateId;
    this.correlationId = props.correlationId;
    if (props.causationId !== undefined) {
      this.causationId = props.causationId;
    }
    this.occurredAt = new Date(props.occurredAt.getTime());
    this.data = props.data;
  }

  public toJSON(): IntegrationEventJSON<T> {
    const base: IntegrationEventJSON<T> = {
      eventType: this.eventType,
      version: this.version,
      eventId: this.eventId,
      aggregateId: this.aggregateId,
      correlationId: this.correlationId,
      occurredAt: this.occurredAt.toISOString(),
      data: this.data,
    };

    if (this.causationId !== undefined) {
      return { ...base, causationId: this.causationId };
    }

    return base;
  }
}
