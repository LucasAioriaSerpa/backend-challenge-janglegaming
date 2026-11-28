import { InvalidInboxMessageError } from '../shared/domain-error';

export interface ReceiveInboxMessageProps {
  readonly id: string;
  readonly consumerName: string;
  readonly messageId: string;
  readonly payloadHash: string;
  readonly receivedAt: Date;
}

export interface RehydrateInboxMessageProps {
  readonly id: string;
  readonly consumerName: string;
  readonly messageId: string;
  readonly payloadHash: string;
  readonly receivedAt: Date;
  readonly processedAt: Date | null;
}

export class InboxMessage {
  private readonly _id: string;
  private readonly _consumerName: string;
  private readonly _messageId: string;
  private readonly _payloadHash: string;
  private readonly _receivedAt: Date;
  private _processedAt: Date | null;

  private constructor(props: RehydrateInboxMessageProps) {
    this._id = props.id;
    this._consumerName = props.consumerName;
    this._messageId = props.messageId;
    this._payloadHash = props.payloadHash;
    this._receivedAt = new Date(props.receivedAt.getTime());
    this._processedAt = props.processedAt ? new Date(props.processedAt.getTime()) : null;
  }

  public static receive(props: ReceiveInboxMessageProps): InboxMessage {
    if (!props.id || !props.consumerName || !props.messageId || !props.payloadHash) {
      throw new InvalidInboxMessageError(
        'InboxMessage requires id, consumerName, messageId, and payloadHash',
      );
    }

    return new InboxMessage({
      id: props.id,
      consumerName: props.consumerName,
      messageId: props.messageId,
      payloadHash: props.payloadHash,
      receivedAt: props.receivedAt,
      processedAt: null,
    });
  }

  public static rehydrate(props: RehydrateInboxMessageProps): InboxMessage {
    return new InboxMessage(props);
  }

  public get id(): string {
    return this._id;
  }

  public get consumerName(): string {
    return this._consumerName;
  }

  public get messageId(): string {
    return this._messageId;
  }

  public get payloadHash(): string {
    return this._payloadHash;
  }

  public get receivedAt(): Date {
    return new Date(this._receivedAt.getTime());
  }

  public get processedAt(): Date | null {
    return this._processedAt ? new Date(this._processedAt.getTime()) : null;
  }

  public isProcessed(): boolean {
    return this._processedAt !== null;
  }

  public matchesPayload(otherPayloadHash: string): boolean {
    return this._payloadHash === otherPayloadHash;
  }

  public markProcessed(now: Date): void {
    if (this._processedAt !== null) {
      return;
    }
    this._processedAt = new Date(now.getTime());
  }
}
