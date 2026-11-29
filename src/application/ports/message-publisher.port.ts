import type { OutboxMessage } from '../../domain/messaging/outbox-message';

export interface PublishMessageReceipt {
  readonly externalMessageId?: string | undefined;
}

export interface MessagePublisher {
  publish(message: OutboxMessage): Promise<PublishMessageReceipt>;
}
