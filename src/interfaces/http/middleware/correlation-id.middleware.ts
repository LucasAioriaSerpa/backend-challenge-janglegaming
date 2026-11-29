import { Inject, Injectable, type NestMiddleware } from '@nestjs/common';
import type { IdGenerator } from '../../../application/ports/id-generator.port';
import type { ProviderIdentity } from '../../../application/ports/provider-identity.port';
import { DI_TOKENS } from '../../../infrastructure/config/di-tokens';

export interface HttpRequestWithContext {
  readonly headers: Record<string, string | string[] | undefined>;
  readonly method: string;
  readonly originalUrl?: string | undefined;
  readonly url: string;
  readonly params?: Record<string, string | undefined> | undefined;
  readonly body?: unknown;
  correlationId?: string | undefined;
  providerIdentity?: ProviderIdentity | undefined;
}

export interface HttpResponseLike {
  setHeader(name: string, value: string): unknown;
  status(code: number): HttpResponseLike;
  json(body: unknown): unknown;
}

const MAX_CORRELATION_ID_LENGTH = 128;

function extractHeaderValue(
  headers: Record<string, string | string[] | undefined>,
  name: string,
): string | undefined {
  const raw = headers[name.toLowerCase()] ?? headers[name];
  const first = Array.isArray(raw) ? raw[0] : raw;
  if (typeof first !== 'string') {
    return undefined;
  }
  const trimmed = first.trim();
  if (trimmed.length === 0 || trimmed.length > MAX_CORRELATION_ID_LENGTH) {
    return undefined;
  }
  return trimmed;
}

export function resolveRequestCorrelationId(req?: HttpRequestWithContext): string {
  if (!req) {
    return 'unknown';
  }
  if (req.correlationId) {
    return req.correlationId;
  }
  return (
    extractHeaderValue(req.headers, 'x-correlation-id') ??
    extractHeaderValue(req.headers, 'x-request-id') ??
    'unknown'
  );
}

@Injectable()
export class CorrelationIdMiddleware implements NestMiddleware {
  public constructor(
    @Inject(DI_TOKENS.ID_GENERATOR)
    private readonly idGenerator: IdGenerator,
  ) {}

  public use(req: HttpRequestWithContext, res: HttpResponseLike, next: () => void): void {
    const incoming =
      extractHeaderValue(req.headers, 'x-correlation-id') ??
      extractHeaderValue(req.headers, 'x-request-id');

    const correlationId = incoming ?? this.idGenerator.nextId();
    req.correlationId = correlationId;
    res.setHeader('X-Correlation-Id', correlationId);
    next();
  }
}
