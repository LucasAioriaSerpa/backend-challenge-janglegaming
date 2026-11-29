import { Controller, Get, HttpStatus, Inject, Res } from '@nestjs/common';
import { DI_TOKENS } from '../../../infrastructure/config/di-tokens';
import type { ReadinessProbeService } from '../../../infrastructure/health/readiness-probe.service';
import { Public } from '../decorators/public.decorator';
import type { HttpResponseLike } from '../middleware/correlation-id.middleware';

@Public()
@Controller('health')
export class HealthController {
  public constructor(
    @Inject(DI_TOKENS.READINESS_PROBE)
    private readonly readinessProbe: ReadinessProbeService,
  ) {}

  @Get('live')
  public live(): Record<string, unknown> {
    return {
      status: 'ok',
      service: 'distributed-wagering-processor',
      instanceId: process.env.INSTANCE_ID ?? 'local-1',
      timestamp: new Date().toISOString(),
    };
  }

  @Get('ready')
  public async ready(
    @Res({ passthrough: true }) res: HttpResponseLike,
  ): Promise<Record<string, unknown>> {
    const readiness = await this.readinessProbe.check();
    res.status(readiness.ready ? HttpStatus.OK : HttpStatus.SERVICE_UNAVAILABLE);

    return {
      status: readiness.ready ? 'ready' : 'degraded',
      service: 'distributed-wagering-processor',
      instanceId: process.env.INSTANCE_ID ?? 'local-1',
      checks: readiness.checks,
      timestamp: new Date().toISOString(),
    };
  }
}
