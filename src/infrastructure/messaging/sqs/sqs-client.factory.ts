import { SQSClient } from '@aws-sdk/client-sqs';
import type { MessagingConfig } from '../../config/messaging.config';

export function createSqsClient(config: MessagingConfig): SQSClient {
  return new SQSClient({
    region: config.awsRegion,
    endpoint: config.awsEndpointUrl,
    credentials: {
      accessKeyId: config.awsAccessKeyId,
      secretAccessKey: config.awsSecretAccessKey,
    },
  });
}
