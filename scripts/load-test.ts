import { randomUUID } from 'node:crypto';
import os from 'node:os';

interface LoadConfig {
  readonly targetUrls: readonly string[];
  readonly walletCount: number;
  readonly distributedConcurrency: number;
  readonly distributedDurationSeconds: number;
  readonly hotConcurrency: number;
  readonly hotDurationSeconds: number;
  readonly duplicateRate: number;
}

interface WalletHandle {
  readonly walletId: string;
  readonly playerId: string;
}

interface PhaseStats {
  readonly name: string;
  readonly durationMs: number;
  readonly totalRequests: number;
  readonly throughputRps: number;
  readonly statusCounts: Record<string, number>;
  readonly networkErrors: number;
  readonly unexpectedErrors: number;
  readonly errorRatePct: number;
  readonly p50Ms: number;
  readonly p95Ms: number;
  readonly p99Ms: number;
  readonly maxMs: number;
}

interface MetricsSnapshot {
  readonly lockConflictsTotal: number;
  readonly outboxPendingMessages: number;
  readonly outboxLagSeconds: number;
  readonly duplicatesDetectedTotal: number;
  readonly processedTransactionsTotal: number;
  readonly rejectedTransactionsTotal: number;
}

function parseIntConfig(raw: string | undefined, fallback: number, min: number): number {
  if (!raw || raw.trim() === '') {
    return fallback;
  }
  const parsed = Number.parseInt(raw.trim(), 10);
  if (!Number.isInteger(parsed) || parsed < min) {
    throw new Error(`Invalid integer config value "${raw}" (min ${min})`);
  }
  return parsed;
}

function parseFloatConfig(raw: string | undefined, fallback: number, min: number, max: number): number {
  if (!raw || raw.trim() === '') {
    return fallback;
  }
  const parsed = Number.parseFloat(raw.trim());
  if (!Number.isFinite(parsed) || parsed < min || parsed > max) {
    throw new Error(`Invalid float config value "${raw}" (range ${min}..${max})`);
  }
  return parsed;
}

function loadConfig(): LoadConfig {
  const rawList = process.env.LOAD_TARGET_URLS?.trim();
  const single = process.env.LOAD_TARGET_URL?.trim() || 'http://127.0.0.1:3000';
  const targetUrls = (rawList ? rawList.split(',') : [single])
    .map((u) => u.trim().replace(/\/+$/, ''))
    .filter((u) => u.length > 0);

  if (targetUrls.length === 0) {
    throw new Error('At least one target URL must be configured via LOAD_TARGET_URL or LOAD_TARGET_URLS');
  }

  return {
    targetUrls,
    walletCount: parseIntConfig(process.env.LOAD_WALLETS, 20, 2),
    distributedConcurrency: parseIntConfig(process.env.LOAD_CONCURRENCY, 24, 1),
    distributedDurationSeconds: parseIntConfig(process.env.LOAD_DURATION_SECONDS, 10, 1),
    hotConcurrency: parseIntConfig(process.env.LOAD_HOT_CONCURRENCY, 16, 1),
    hotDurationSeconds: parseIntConfig(process.env.LOAD_HOT_DURATION_SECONDS, 5, 1),
    duplicateRate: parseFloatConfig(process.env.LOAD_DUPLICATE_RATE, 0.15, 0, 0.9),
  };
}

function percentile(sorted: readonly number[], p: number): number {
  if (sorted.length === 0) {
    return 0;
  }
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return Number((sorted[idx] ?? 0).toFixed(2));
}

function sumMetricValues(prometheusText: string, metricName: string): number {
  let sum = 0;
  const lines = prometheusText.split('\n');
  for (const line of lines) {
    if (!line || line.startsWith('#')) {
      continue;
    }
    if (
      line.startsWith(`${metricName} `) ||
      line.startsWith(`${metricName}{`)
    ) {
      const lastSpace = line.lastIndexOf(' ');
      if (lastSpace === -1) {
        continue;
      }
      const val = Number.parseFloat(line.slice(lastSpace + 1));
      if (Number.isFinite(val)) {
        sum += val;
      }
    }
  }
  return sum;
}

async function scrapeAggregatedMetrics(targetUrls: readonly string[]): Promise<MetricsSnapshot> {
  let lockConflictsTotal = 0;
  let outboxPendingMessages = 0;
  let outboxLagSeconds = 0;
  let duplicatesDetectedTotal = 0;
  let processedTransactionsTotal = 0;
  let rejectedTransactionsTotal = 0;

  for (const baseUrl of targetUrls) {
    const res = await fetch(`${baseUrl}/metrics`);
    if (!res.ok) {
      throw new Error(`Failed to scrape ${baseUrl}/metrics: HTTP ${res.status}`);
    }
    const text = await res.text();
    lockConflictsTotal += sumMetricValues(text, 'wagering_lock_conflicts_total');
    duplicatesDetectedTotal += sumMetricValues(text, 'wagering_duplicates_detected_total');
    processedTransactionsTotal += sumMetricValues(text, 'wagering_transactions_total');
    rejectedTransactionsTotal += sumMetricValues(text, 'wagering_transactions_rejected_total');
    outboxPendingMessages = Math.max(
      outboxPendingMessages,
      sumMetricValues(text, 'wagering_outbox_pending_messages'),
    );
    outboxLagSeconds = Math.max(
      outboxLagSeconds,
      sumMetricValues(text, 'wagering_outbox_lag_seconds'),
    );
  }

  return {
    lockConflictsTotal,
    outboxPendingMessages,
    outboxLagSeconds,
    duplicatesDetectedTotal,
    processedTransactionsTotal,
    rejectedTransactionsTotal,
  };
}

async function checkReadiness(targetUrls: readonly string[]): Promise<void> {
  for (const baseUrl of targetUrls) {
    const res = await fetch(`${baseUrl}/health/ready`).catch((err: unknown) => {
      throw new Error(
        `Target ${baseUrl} is unreachable (${err instanceof Error ? err.message : String(err)}). Start Postgres, LocalStack, and the app first.`,
      );
    });
    if (!res.ok) {
      const body = await res.text();
      throw new Error(`Target ${baseUrl}/health/ready returned HTTP ${res.status}: ${body}`);
    }
  }
}

async function createLoadWallets(
  targetUrls: readonly string[],
  count: number,
  runId: string,
): Promise<WalletHandle[]> {
  const wallets: WalletHandle[] = [];
  for (let i = 0; i < count; i += 1) {
    const baseUrl = targetUrls[i % targetUrls.length]!;
    const playerId = `load-${runId}-p-${i}`;
    const res = await fetch(`${baseUrl}/wallets`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        playerId,
        initialBalance: { amount: '100000.00', currency: 'BRL' },
      }),
    });

    if (!res.ok) {
      const errText = await res.text();
      throw new Error(`Failed creating load wallet ${i}: HTTP ${res.status} ${errText}`);
    }

    const parsed = (await res.json()) as { id: string; playerId: string };
    wallets.push({ walletId: parsed.id, playerId: parsed.playerId });
  }
  return wallets;
}

interface RecordedSubmission {
  readonly externalTransactionId: string;
  readonly idempotencyKey: string;
  readonly playerId: string;
  readonly walletId: string;
  readonly roundId: string;
  readonly kind: 'BET' | 'WIN' | 'LOSS';
  readonly amount: string;
}

async function runLoadPhase(params: {
  readonly name: string;
  readonly targetUrls: readonly string[];
  readonly wallets: readonly WalletHandle[];
  readonly concurrency: number;
  readonly durationSeconds: number;
  readonly duplicateRate: number;
  readonly runId: string;
}): Promise<PhaseStats> {
  const latencies: number[] = [];
  const statusCounts: Record<string, number> = {};
  const replayPool: RecordedSubmission[] = [];
  let networkErrors = 0;
  let unexpectedErrors = 0;
  let totalRequests = 0;
  let seq = 0;

  const deadline = performance.now() + params.durationSeconds * 1_000;
  const phaseStartedAt = performance.now();

  const worker = async (workerIdx: number): Promise<void> => {
    while (performance.now() < deadline) {
      const localSeq = seq;
      seq += 1;
      const targetUrl = params.targetUrls[localSeq % params.targetUrls.length]!;

      const shouldReplay =
        replayPool.length > 0 && Math.random() < params.duplicateRate;

      let payload: RecordedSubmission;
      if (shouldReplay) {
        const picked = replayPool[localSeq % replayPool.length]!;
        payload = picked;
      } else {
        const wallet = params.wallets[localSeq % params.wallets.length]!;
        const kindRoll = localSeq % 10;
        const kind: 'BET' | 'WIN' | 'LOSS' =
          kindRoll < 6 ? 'BET' : kindRoll < 9 ? 'WIN' : 'LOSS';
        const extId = `${params.runId}-${params.name}-w${workerIdx}-${localSeq}`;
        payload = {
          externalTransactionId: extId,
          idempotencyKey: `load-provider:${extId}`,
          playerId: wallet.playerId,
          walletId: wallet.walletId,
          roundId: `round-${params.runId}-${localSeq % 50}`,
          kind,
          amount: kind === 'WIN' ? '15.00' : '10.00',
        };
      }

      const reqStart = performance.now();
      try {
        const res = await fetch(`${targetUrl}/wagering/transactions`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'Idempotency-Key': payload.idempotencyKey,
            'X-Correlation-Id': `load-${params.runId}-${localSeq}`,
          },
          body: JSON.stringify({
            providerId: 'load-provider',
            externalTransactionId: payload.externalTransactionId,
            playerId: payload.playerId,
            walletId: payload.walletId,
            roundId: payload.roundId,
            gameId: 'load-slot',
            kind: payload.kind,
            money: { amount: payload.amount, currency: 'BRL' },
          }),
        });

        const elapsed = performance.now() - reqStart;
        latencies.push(elapsed);
        totalRequests += 1;

        const key = String(res.status);
        statusCounts[key] = (statusCounts[key] ?? 0) + 1;

        if (!shouldReplay && res.status === 200 && replayPool.length < 500) {
          replayPool.push(payload);
        }

        if (res.status >= 500 || res.status === 400 || res.status === 409) {
          unexpectedErrors += 1;
        }
        await res.arrayBuffer();
      } catch {
        const elapsed = performance.now() - reqStart;
        latencies.push(elapsed);
        totalRequests += 1;
        networkErrors += 1;
        statusCounts['NETWORK_ERR'] = (statusCounts['NETWORK_ERR'] ?? 0) + 1;
      }
    }
  };

  await Promise.all(Array.from({ length: params.concurrency }, (_v, idx) => worker(idx)));

  const durationMs = performance.now() - phaseStartedAt;
  const sorted = [...latencies].sort((a, b) => a - b);
  const throughputRps = durationMs > 0 ? Number(((totalRequests / durationMs) * 1_000).toFixed(2)) : 0;
  const totalFailures = networkErrors + unexpectedErrors;
  const errorRatePct =
    totalRequests > 0 ? Number(((totalFailures / totalRequests) * 100).toFixed(2)) : 0;

  return {
    name: params.name,
    durationMs: Number(durationMs.toFixed(1)),
    totalRequests,
    throughputRps,
    statusCounts,
    networkErrors,
    unexpectedErrors,
    errorRatePct,
    p50Ms: percentile(sorted, 50),
    p95Ms: percentile(sorted, 95),
    p99Ms: percentile(sorted, 99),
    maxMs: sorted.length > 0 ? Number((sorted[sorted.length - 1] ?? 0).toFixed(2)) : 0,
  };
}

async function verifyReconciliation(
  targetUrls: readonly string[],
  wallets: readonly WalletHandle[],
): Promise<{ checked: number; consistent: number; divergences: number }> {
  let consistent = 0;
  let divergences = 0;

  for (let i = 0; i < wallets.length; i += 1) {
    const wallet = wallets[i]!;
    const baseUrl = targetUrls[i % targetUrls.length]!;
    const res = await fetch(`${baseUrl}/wallets/${wallet.walletId}/reconciliation`, {
      method: 'POST',
    });
    if (!res.ok) {
      divergences += 1;
      continue;
    }
    const body = (await res.json()) as { consistent: boolean };
    if (body.consistent) {
      consistent += 1;
    } else {
      divergences += 1;
    }
  }

  return { checked: wallets.length, consistent, divergences };
}

async function main(): Promise<void> {
  const config = loadConfig();
  const runId = randomUUID().slice(0, 8);

  console.log(
    JSON.stringify({
      event: 'load_test.starting',
      environment: {
        runtime: `Bun ${Bun.version}`,
        platform: `${os.platform()} ${os.arch()}`,
        cpus: os.cpus().length,
        targets: config.targetUrls,
      },
      methodology: {
        walletCount: config.walletCount,
        distributedConcurrency: config.distributedConcurrency,
        distributedDurationSeconds: config.distributedDurationSeconds,
        hotConcurrency: config.hotConcurrency,
        hotDurationSeconds: config.hotDurationSeconds,
        duplicateRate: config.duplicateRate,
      },
    }),
  );

  await checkReadiness(config.targetUrls);
  const metricsBefore = await scrapeAggregatedMetrics(config.targetUrls);
  const wallets = await createLoadWallets(config.targetUrls, config.walletCount, runId);

  const distributedStats = await runLoadPhase({
    name: 'multi-wallet-distributed',
    targetUrls: config.targetUrls,
    wallets,
    concurrency: config.distributedConcurrency,
    durationSeconds: config.distributedDurationSeconds,
    duplicateRate: config.duplicateRate,
    runId,
  });

  const hotStats = await runLoadPhase({
    name: 'single-hot-wallet-contention',
    targetUrls: config.targetUrls,
    wallets: [wallets[0]!],
    concurrency: config.hotConcurrency,
    durationSeconds: config.hotDurationSeconds,
    duplicateRate: 0.05,
    runId,
  });

  const metricsAfter = await scrapeAggregatedMetrics(config.targetUrls);
  const reconciliation = await verifyReconciliation(config.targetUrls, wallets);

  const report = {
    runId,
    environment: {
      bunVersion: Bun.version,
      os: `${os.platform()}/${os.arch()}`,
      cpuCores: os.cpus().length,
      targets: config.targetUrls,
    },
    phases: [distributedStats, hotStats],
    observabilityDeltas: {
      lockConflictsDelta: Math.max(0, metricsAfter.lockConflictsTotal - metricsBefore.lockConflictsTotal),
      duplicatesDetectedDelta: Math.max(
        0,
        metricsAfter.duplicatesDetectedTotal - metricsBefore.duplicatesDetectedTotal,
      ),
      transactionsDelta: Math.max(
        0,
        metricsAfter.processedTransactionsTotal - metricsBefore.processedTransactionsTotal,
      ),
      rejectedDelta: Math.max(
        0,
        metricsAfter.rejectedTransactionsTotal - metricsBefore.rejectedTransactionsTotal,
      ),
      outboxPendingAfterLoad: metricsAfter.outboxPendingMessages,
      outboxLagSecondsAfterLoad: metricsAfter.outboxLagSeconds,
    },
    reconciliation,
  };

  console.log('\n=== LOAD TEST REPORT ===');
  console.log(JSON.stringify(report, null, 2));

  if (reconciliation.divergences > 0) {
    throw new Error(
      `Reconciliation divergence detected on ${reconciliation.divergences} wallets after load test!`,
    );
  }
}

main().catch((err: unknown) => {
  console.error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
