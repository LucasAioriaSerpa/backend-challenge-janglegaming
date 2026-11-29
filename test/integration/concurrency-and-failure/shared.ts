import { expect } from "bun:test";
import type { SQSClient } from "@aws-sdk/client-sqs";
import type { MikroORM } from "@mikro-orm/postgresql";
import type { FailureCode } from "../../../src/domain/shared/failure-code";
import type { WagerKind } from "../../../src/domain/wagering/wager-kind";
import type { WagerStatus } from "../../../src/domain/wagering/wager-status";
import type { MikroOrmTransactionRunner } from "../../../src/infrastructure/persistence/mikroorm/mikroorm-transaction-runner";
import { httpJson } from "../../helpers/concurrency-test-helpers";

export interface WalletHttpDto {
  readonly id: string;
  readonly playerId: string;
  readonly currency: string;
  readonly balance: { readonly amount: string; readonly currency: string };
  readonly version: number;
}

export interface WagerHttpResponseDto {
  readonly transactionId?: string;
  readonly existingTransactionId?: string | null;
  readonly status?: WagerStatus;
  readonly failureCode?: FailureCode | null;
  readonly balance?: {
    readonly amount: string;
    readonly currency: string;
  } | null;
  readonly idempotentReplay?: boolean;
  readonly code?: string;
}

export interface ConcurrencyScenarioContext {
  readonly orm: MikroORM;
  readonly txRunner: MikroOrmTransactionRunner;
  readonly sqsClient: SQSClient;
  readonly wagerQueueUrl: string;
  readonly dlqQueueUrl: string;
  readonly eventsQueueUrl: string;
  readonly clusterUrls: readonly string[];
}

export async function createWalletViaHttp(
  baseUrl: string,
  playerId: string,
  initialAmount: string,
): Promise<WalletHttpDto> {
  const res = await httpJson<WalletHttpDto>(`${baseUrl}/wallets`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      playerId,
      initialBalance: { amount: initialAmount, currency: "BRL" },
    }),
  });
  expect(res.status).toBe(201);
  return res.body;
}

export async function submitWagerViaHttp(
  baseUrl: string,
  params: {
    readonly providerId: string;
    readonly externalTransactionId: string;
    readonly idempotencyKey?: string;
    readonly playerId: string;
    readonly walletId: string;
    readonly roundId: string;
    readonly gameId: string;
    readonly kind: WagerKind;
    readonly amount: string;
    readonly referenceExternalTransactionId?: string;
  },
): Promise<{ readonly status: number; readonly body: WagerHttpResponseDto }> {
  return httpJson<WagerHttpResponseDto>(`${baseUrl}/wagering/transactions`, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "Idempotency-Key":
        params.idempotencyKey ??
        `${params.providerId}:${params.externalTransactionId}`,
    },
    body: JSON.stringify({
      providerId: params.providerId,
      externalTransactionId: params.externalTransactionId,
      playerId: params.playerId,
      walletId: params.walletId,
      roundId: params.roundId,
      gameId: params.gameId,
      kind: params.kind,
      money: { amount: params.amount, currency: "BRL" },
      ...(params.referenceExternalTransactionId !== undefined
        ? {
            referenceExternalTransactionId:
              params.referenceExternalTransactionId,
          }
        : {}),
    }),
  });
}
