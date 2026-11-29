import { SendMessageCommand, type SQSClient } from '@aws-sdk/client-sqs';
import type {
  MessagePublisher,
  PublishMessageReceipt,
} from '../../../application/ports/message-publisher.port';
import type { OutboxMessage } from '../../../domain/messaging/outbox-message';

export interface SqsOutboxPublisherConfig {
  readonly eventsQueueUrl: string;
  readonly sendTimeoutMs: number;
}

export class SqsOutboxPublisherAdapter implements MessagePublisher {
  public constructor(
    private readonly sqsClient: SQSClient,
    private readonly config: SqsOutboxPublisherConfig,
  ) {}

  public async publish(message: OutboxMessage): Promise<PublishMessageReceipt> {
    const version =
      typeof message.payload.version === 'number' ? String(message.payload.version) : '1';
    const correlationId =
      typeof message.payload.correlationId === 'string' && message.payload.correlationId.length > 0
        ? message.payload.correlationId
        : message.aggregateId;

    const command = new SendMessageCommand({
      QueueUrl: this.config.eventsQueueUrl,
      MessageBody: JSON.stringify(message.payload),
      MessageGroupId: message.aggregateId,
      MessageDeduplicationId: message.id,
      MessageAttributes: {
        eventType: {
          DataType: 'String',
          StringValue: message.eventType,
        },
        eventVersion: {
          DataType: 'String',
          StringValue: version,
        },
        correlationId: {
          DataType: 'String',
          StringValue: correlationId,
        },
      },
    });

    const response = await this.sqsClient.send(command, {
      abortSignal: AbortSignal.timeout(this.config.sendTimeoutMs),
    });

    return {
      externalMessageId: response.MessageId,
    };
  }
}
