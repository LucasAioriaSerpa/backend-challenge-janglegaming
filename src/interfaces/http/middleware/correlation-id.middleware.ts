import {
  Inject,
  Injectable,
  type NestMiddleware,
  Optional,
} from "@nestjs/common";
import type { IdGenerator } from "../../../application/ports/id-generator.port";
import type { ProviderIdentity } from "../../../application/ports/provider-identity.port";
import { DI_TOKENS } from "../../../infrastructure/config/di-tokens";
import type { MessagingConfig } from "../../../infrastructure/config/messaging.config";
import { runWithLogContext } from "../../../infrastructure/observability/log-context";
import type { MetricsService } from "../../../infrastructure/observability/metrics.service";
import type { StructuredLoggerService } from "../../../infrastructure/observability/structured-logger.service";

export interface HttpRequestWithContext {
  readonly headers: Record<string, string | string[] | undefined>;
  readonly method: string;
  readonly originalUrl?: string | undefined;
  readonly url: string;
  readonly params?: Record<string, string | undefined> | undefined;
  readonly route?: { readonly path?: string | undefined } | undefined;
  readonly body?: unknown;
  correlationId?: string | undefined;
  providerIdentity?: ProviderIdentity | undefined;
}

export interface HttpResponseLike {
  readonly statusCode?: number | undefined;
  setHeader(name: string, value: string): unknown;
  status(code: number): HttpResponseLike;
  json(body: unknown): unknown;
  on?(event: "finish", listener: () => void): unknown;
}

const MAX_CORRELATION_ID_LENGTH = 128;

function extractHeaderValue(
  headers: Record<string, string | string[] | undefined>,
  name: string,
): string | undefined {
  const raw = headers[name.toLowerCase()] ?? headers[name];
  const first = Array.isArray(raw) ? raw[0] : raw;
  if (typeof first !== "string") {
    return undefined;
  }
  const trimmed = first.trim();
  if (trimmed.length === 0 || trimmed.length > MAX_CORRELATION_ID_LENGTH) {
    return undefined;
  }
  return trimmed;
}

function normalizeHttpRoute(req: HttpRequestWithContext): string {
  if (req.route?.path) {
    return req.route.path;
  }

  const rawPath = (req.originalUrl ?? req.url).split("?")[0] ?? "/";
  if (/^\/wallets\/[^/]+\/ledger$/.test(rawPath)) {
    return "/wallets/:walletId/ledger";
  }
  if (/^\/wallets\/[^/]+\/reconciliation$/.test(rawPath)) {
    return "/wallets/:walletId/reconciliation";
  }
  if (/^\/wallets\/[^/]+$/.test(rawPath)) {
    return "/wallets/:walletId";
  }
  if (/^\/wagering\/transactions\/[^/]+$/.test(rawPath)) {
    return "/wagering/transactions/:transactionId";
  }
  if (/^\/providers\/[^/]+\/wagering\/transactions\/[^/]+$/.test(rawPath)) {
    return "/providers/:providerId/wagering/transactions/:externalTransactionId";
  }
  return rawPath;
}

export function resolveRequestCorrelationId(
  req?: HttpRequestWithContext,
): string {
  if (!req) {
    return "unknown";
  }
  if (req.correlationId) {
    return req.correlationId;
  }
  return (
    extractHeaderValue(req.headers, "x-correlation-id") ??
    extractHeaderValue(req.headers, "x-request-id") ??
    "unknown"
  );
}

@Injectable()
export class CorrelationIdMiddleware implements NestMiddleware {
  public constructor(
    @Inject(DI_TOKENS.ID_GENERATOR)
    private readonly idGenerator: IdGenerator,
    @Optional()
    @Inject(DI_TOKENS.MESSAGING_CONFIG)
    private readonly messagingConfig?: MessagingConfig,
    @Optional()
    @Inject(DI_TOKENS.METRICS)
    private readonly metrics?: MetricsService,
    @Optional()
    @Inject(DI_TOKENS.LOGGER)
    private readonly logger?: StructuredLoggerService,
  ) {}

  public use(
    req: HttpRequestWithContext,
    res: HttpResponseLike,
    next: () => void,
  ): void {
    const incoming =
      extractHeaderValue(req.headers, "x-correlation-id") ??
      extractHeaderValue(req.headers, "x-request-id");

    const correlationId = incoming ?? this.idGenerator.nextId();
    req.correlationId = correlationId;
    res.setHeader("X-Correlation-Id", correlationId);

    const startedAtMs = performance.now();
    const instanceId =
      this.messagingConfig?.instanceId ?? process.env.INSTANCE_ID ?? "local-1";

    runWithLogContext(
      {
        correlationId,
        instanceId,
        component: "http",
      },
      () => {
        if (typeof res.on === "function") {
          res.on("finish", () => {
            const durationMs = performance.now() - startedAtMs;
            const statusCode = res.statusCode ?? 200;
            const route = normalizeHttpRoute(req);

            this.metrics?.recordHttpRequest(
              req.method,
              route,
              statusCode,
              durationMs,
            );

            if (route !== "/health/live" && route !== "/metrics") {
              this.logger?.info("http.request.completed", {
                method: req.method,
                route,
                statusCode,
                durationMs: Number(durationMs.toFixed(2)),
              });
            }
          });
        }

        next();
      },
    );
  }
}
