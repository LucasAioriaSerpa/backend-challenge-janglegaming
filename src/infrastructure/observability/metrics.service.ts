import { Inject, Injectable, Optional } from "@nestjs/common";
import {
  collectDefaultMetrics,
  Counter,
  Gauge,
  Histogram,
  Registry,
} from "prom-client";
import type { OutboxLagMetrics } from "../../application/ports/outbox.repository";
import { DI_TOKENS } from "../config/di-tokens";

export type OutboxLagReader = (now: Date) => Promise<OutboxLagMetrics>;

export type TransactionMetricSource = "http" | "sqs" | "pending_ref_worker";
export type DuplicateMetricLayer =
  | "idempotency_replay"
  | "inbox"
  | "idempotency_conflict";
export type RetryMetricComponent =
  | "sqs_consumer"
  | "outbox_publisher"
  | "pending_reference_worker";

@Injectable()
export class MetricsService {
  private readonly registry: Registry;
  private readonly transactionsTotal: Counter<"source" | "kind" | "status">;
  private readonly transactionsRejectedTotal: Counter<
    "source" | "failure_code"
  >;
  private readonly duplicatesDetectedTotal: Counter<"source" | "layer">;
  private readonly retriesTotal: Counter<"component">;
  private readonly dlqMessagesTotal: Counter<"reason_code">;
  private readonly lockConflictsTotal: Counter<"sql_state">;
  private readonly reconciliationRunsTotal: Counter<"consistent">;
  private readonly reconciliationDivergencesTotal: Counter<string>;
  private readonly processingDurationSeconds: Histogram<"source" | "outcome">;
  private readonly outboxPendingMessages: Gauge<string>;
  private readonly outboxLagSeconds: Gauge<string>;
  private readonly sqsConsumerInFlight: Gauge<string>;
  private readonly httpRequestsTotal: Counter<
    "method" | "route" | "status_code"
  >;
  private readonly httpRequestDurationSeconds: Histogram<
    "method" | "route" | "status_code"
  >;

  public constructor(
    @Optional()
    @Inject(DI_TOKENS.OUTBOX_LAG_READER)
    private readonly outboxLagReader?: OutboxLagReader | null,
  ) {
    this.registry = new Registry();
    this.registry.setDefaultLabels({
      service: "distributed-wagering-processor",
    });

    collectDefaultMetrics({
      register: this.registry,
    });

    this.transactionsTotal = new Counter({
      name: "wagering_transactions_total",
      help: "Total de transacoes de aposta processadas por origem, tipo e status final",
      labelNames: ["source", "kind", "status"] as const,
      registers: [this.registry],
    });

    this.transactionsRejectedTotal = new Counter({
      name: "wagering_transactions_rejected_total",
      help: "Total de transacoes rejeitadas por regra de negocio agrupadas por failure_code",
      labelNames: ["source", "failure_code"] as const,
      registers: [this.registry],
    });

    this.duplicatesDetectedTotal = new Counter({
      name: "wagering_duplicates_detected_total",
      help: "Total de entregas duplicadas ou conflitos de idempotencia interceptados",
      labelNames: ["source", "layer"] as const,
      registers: [this.registry],
    });

    this.retriesTotal = new Counter({
      name: "wagering_retries_total",
      help: "Total de tentativas de retry agendadas por componente assincrono",
      labelNames: ["component"] as const,
      registers: [this.registry],
    });

    this.dlqMessagesTotal = new Counter({
      name: "wagering_dlq_messages_total",
      help: "Total de mensagens enviadas para a Dead Letter Queue do SQS",
      labelNames: ["reason_code"] as const,
      registers: [this.registry],
    });

    this.lockConflictsTotal = new Counter({
      name: "wagering_lock_conflicts_total",
      help: "Total de conflitos de lock/serializacao no PostgreSQL (55P03, 40P01, 40001)",
      labelNames: ["sql_state"] as const,
      registers: [this.registry],
    });

    this.reconciliationRunsTotal = new Counter({
      name: "wagering_reconciliation_runs_total",
      help: "Total de execucoes de reconciliacao saldo vs ledger",
      labelNames: ["consistent"] as const,
      registers: [this.registry],
    });

    this.reconciliationDivergencesTotal = new Counter({
      name: "wagering_reconciliation_divergences_total",
      help: "Total de divergencias detectadas entre saldo materializado e ledger",
      registers: [this.registry],
    });

    this.processingDurationSeconds = new Histogram({
      name: "wagering_transaction_processing_duration_seconds",
      help: "Latencia de processamento de transacoes de aposta em segundos",
      labelNames: ["source", "outcome"] as const,
      buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
      registers: [this.registry],
    });

    this.outboxPendingMessages = new Gauge({
      name: "wagering_outbox_pending_messages",
      help: "Quantidade atual de eventos pendentes na tabela outbox_messages",
      registers: [this.registry],
    });

    this.outboxLagSeconds = new Gauge({
      name: "wagering_outbox_lag_seconds",
      help: "Idade em segundos do evento pendente mais antigo na outbox_messages",
      registers: [this.registry],
    });

    this.sqsConsumerInFlight = new Gauge({
      name: "wagering_sqs_consumer_in_flight",
      help: "Quantidade de mensagens SQS em processamento simultaneo nesta instancia",
      registers: [this.registry],
    });

    this.httpRequestsTotal = new Counter({
      name: "wagering_http_requests_total",
      help: "Total de requisicoes HTTP atendidas por metodo, rota e status code",
      labelNames: ["method", "route", "status_code"] as const,
      registers: [this.registry],
    });

    this.httpRequestDurationSeconds = new Histogram({
      name: "wagering_http_request_duration_seconds",
      help: "Latencia de requisicoes HTTP em segundos",
      labelNames: ["method", "route", "status_code"] as const,
      buckets: [0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5],
      registers: [this.registry],
    });
  }

  public get contentType(): string {
    return this.registry.contentType;
  }

  public recordTransaction(
    source: TransactionMetricSource,
    kind: string,
    status: string,
  ): void {
    this.transactionsTotal.inc({ source, kind, status });
  }

  public recordRejection(
    source: TransactionMetricSource,
    failureCode: string,
  ): void {
    this.transactionsRejectedTotal.inc({ source, failure_code: failureCode });
  }

  public recordDuplicate(
    source: TransactionMetricSource,
    layer: DuplicateMetricLayer,
  ): void {
    this.duplicatesDetectedTotal.inc({ source, layer });
  }

  public recordRetry(component: RetryMetricComponent, count = 1): void {
    if (count > 0) {
      this.retriesTotal.inc({ component }, count);
    }
  }

  public recordDlq(reasonCode: string): void {
    this.dlqMessagesTotal.inc({ reason_code: reasonCode });
  }

  public recordLockConflict(sqlState: string): void {
    this.lockConflictsTotal.inc({ sql_state: sqlState });
  }

  public recordReconciliation(consistent: boolean): void {
    this.reconciliationRunsTotal.inc({
      consistent: consistent ? "true" : "false",
    });
    if (!consistent) {
      this.reconciliationDivergencesTotal.inc();
    }
  }

  public observeTransactionDuration(
    source: TransactionMetricSource,
    outcome: string,
    durationMs: number,
  ): void {
    this.processingDurationSeconds.observe(
      { source, outcome },
      Math.max(0, durationMs) / 1_000,
    );
  }

  public setOutboxLag(pendingCount: number, oldestLagSeconds: number): void {
    this.outboxPendingMessages.set(Math.max(0, pendingCount));
    this.outboxLagSeconds.set(Math.max(0, oldestLagSeconds));
  }

  public setSqsInFlight(count: number): void {
    this.sqsConsumerInFlight.set(Math.max(0, count));
  }

  public recordHttpRequest(
    method: string,
    route: string,
    statusCode: number,
    durationMs: number,
  ): void {
    const labels = {
      method: method.toUpperCase(),
      route,
      status_code: String(statusCode),
    };
    this.httpRequestsTotal.inc(labels);
    this.httpRequestDurationSeconds.observe(
      labels,
      Math.max(0, durationMs) / 1_000,
    );
  }

  public async renderMetrics(): Promise<string> {
    if (this.outboxLagReader) {
      try {
        const lag = await Promise.race([
          this.outboxLagReader(new Date()),
          new Promise<null>((resolve) => {
            const timer = setTimeout(() => resolve(null), 1_000);
            if (typeof timer === "object" && "unref" in timer) {
              timer.unref();
            }
          }),
        ]);

        if (lag !== null) {
          this.setOutboxLag(lag.pendingCount, lag.oldestLagSeconds);
        }
      } catch {}
    }

    return this.registry.metrics();
  }
}
