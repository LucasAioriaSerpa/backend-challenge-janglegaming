import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { DI_TOKENS } from './infrastructure/config/di-tokens';
import { loadMessagingConfig } from './infrastructure/config/messaging.config';
import { StructuredLoggerService } from './infrastructure/observability/structured-logger.service';

async function bootstrap(): Promise<void> {
  const messagingConfig = loadMessagingConfig();

  if (messagingConfig.httpServerEnabled) {
    const app = await NestFactory.create(AppModule, {
      logger: ['error', 'warn'],
    });
    app.enableShutdownHooks([], { useProcessExit: true });

    const port = Number(process.env.PORT ?? 3000);
    await app.listen(port, '0.0.0.0');

    const logger = app.get<StructuredLoggerService>(DI_TOKENS.LOGGER);
    logger.info('app.bootstrap.started', {
      mode: 'http_and_workers',
      port,
      httpServerEnabled: true,
      sqsConsumerEnabled: messagingConfig.sqsConsumerEnabled,
      outboxPublisherEnabled: messagingConfig.outboxPublisherEnabled,
      pendingRefWorkerEnabled: messagingConfig.pendingRefWorkerEnabled,
    });
    return;
  }

  const appContext = await NestFactory.createApplicationContext(AppModule, {
    logger: ['error', 'warn'],
  });
  appContext.enableShutdownHooks([], { useProcessExit: true });
  await appContext.init();

  const logger = appContext.get<StructuredLoggerService>(DI_TOKENS.LOGGER);
  logger.info('app.bootstrap.started', {
    mode: 'workers_only',
    httpServerEnabled: false,
    sqsConsumerEnabled: messagingConfig.sqsConsumerEnabled,
    outboxPublisherEnabled: messagingConfig.outboxPublisherEnabled,
    pendingRefWorkerEnabled: messagingConfig.pendingRefWorkerEnabled,
  });

  const anyWorkerEnabled =
    messagingConfig.sqsConsumerEnabled ||
    messagingConfig.outboxPublisherEnabled ||
    messagingConfig.pendingRefWorkerEnabled;

  if (!anyWorkerEnabled) {
    logger.warn('app.bootstrap.no_active_subsystems', {});
    await appContext.close();
  }
}

void bootstrap();
