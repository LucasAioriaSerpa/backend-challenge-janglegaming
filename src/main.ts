import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';

async function bootstrap(): Promise<void> {
  const app = await NestFactory.create(AppModule, {
    logger: ['error', 'warn'],
  });

  app.enableShutdownHooks();

  const port = Number(process.env.PORT ?? 3000);
  await app.listen(port, '0.0.0.0');

  console.log(
    JSON.stringify({
      level: 'info',
      event: 'http.server.started',
      port,
      instanceId: process.env.INSTANCE_ID ?? 'local-1',
      timestamp: new Date().toISOString(),
    }),
  );
}

void bootstrap();
