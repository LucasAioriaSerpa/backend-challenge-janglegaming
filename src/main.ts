import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { loadMessagingConfig } from './infrastructure/config/messaging.config';

async function bootstrap(): Promise<void> {
  const messagingConfig = loadMessagingConfig();

  if (messagingConfig.httpServerEnabled) {
    const app = await NestFactory.create(AppModule, {
      logger: ['error', 'warn'],
    });
    app.enableShutdownHooks();

    const port = Number(process.env.PORT ?? 3000);
    await app.listen(port, '0.0.0.0');

    console.log(
      JSON.stringify({
        level: 'info',
        event: 'app.bootstrap.started',
        mode: 'http_and_workers',
        port,
        instanceId: messagingConfig.instanceId,
        httpServerEnabled: true,
        sqsConsumerEnabled: messagingConfig.sqsConsumerEnabled,
        outboxPublisherEnabled: messagingConfig.outboxPublisherEnabled,
        pendingRefWorkerEnabled: messagingConfig.pendingRefWorkerEnabled,
        timestamp: new Date().toISOString(),
      }),
    );
    return;
  }

  const appContext = await NestFactory.createApplicationContext(AppModule, {
    logger: ['error', 'warn'],
  });
  appContext.enableShutdownHooks();
  await appContext.init();

  console.log(
    JSON.stringify({
      level: 'info',
      event: 'app.bootstrap.started',
      mode: 'workers_only',
      instanceId: messagingConfig.instanceId,
      httpServerEnabled: false,
      sqsConsumerEnabled: messagingConfig.sqsConsumerEnabled,
      outboxPublisherEnabled: messagingConfig.outboxPublisherEnabled,
      pendingRefWorkerEnabled: messagingConfig.pendingRefWorkerEnabled,
      timestamp: new Date().toISOString(),
    }),
  );

  const anyWorkerEnabled =
    messagingConfig.sqsConsumerEnabled ||
    messagingConfig.outboxPublisherEnabled ||
    messagingConfig.pendingRefWorkerEnabled;

  if (!anyWorkerEnabled) {
    console.warn(
      JSON.stringify({
        level: 'warn',
        event: 'app.bootstrap.no_active_subsystems',
        instanceId: messagingConfig.instanceId,
        timestamp: new Date().toISOString(),
      }),
    );
    await appContext.close();
  }
}

void bootstrap();
