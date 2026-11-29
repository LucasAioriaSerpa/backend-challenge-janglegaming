import { Controller, Get, Inject, Res } from '@nestjs/common';
import { DI_TOKENS } from '../../../infrastructure/config/di-tokens';
import type { MetricsService } from '../../../infrastructure/observability/metrics.service';
import { Public } from '../decorators/public.decorator';
import type { HttpResponseLike } from '../middleware/correlation-id.middleware';

@Public()
@Controller('metrics')
export class MetricsController {
  public constructor(
    @Inject(DI_TOKENS.METRICS)
    private readonly metricsService: MetricsService,
  ) {}

  @Get()
  public async getMetrics(
    @Res({ passthrough: true }) res: HttpResponseLike,
  ): Promise<string> {
    res.setHeader('Content-Type', this.metricsService.contentType);
    return this.metricsService.renderMetrics();
  }
}
