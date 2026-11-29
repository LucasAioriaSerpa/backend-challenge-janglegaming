import { expect, it } from "bun:test";
import { randomUUID } from "node:crypto";
import { FailureCode } from "../../../src/domain/shared/failure-code";
import { WagerKind } from "../../../src/domain/wagering/wager-kind";
import { WagerStatus } from "../../../src/domain/wagering/wager-status";
import {
  assertWalletMatchesLedger,
  httpJson,
} from "../../helpers/concurrency-test-helpers";
import {
  createWalletViaHttp,
  submitWagerViaHttp,
  type ConcurrencyScenarioContext,
} from "./shared";

interface HealthLiveDto {
  readonly status: string;
  readonly instanceId: string;
}

export function registerConcurrentWagerScenarios(
  context: ConcurrencyScenarioContext,
): void {
  it("Scenario 1: sends the same BET 50 times in parallel across 3 instances and produces exactly one debit", async () => {
    const { clusterUrls, orm } = context;
    const playerId = `player-s1-${randomUUID()}`;
    const wallet = await createWalletViaHttp(
      clusterUrls[0]!,
      playerId,
      "500.00",
    );
    const extTxId = `bet-50x-${randomUUID()}`;
    const idempotencyKey = `prov-s1:${extTxId}`;

    const responses = await Promise.all(
      Array.from({ length: 50 }, (_, index) =>
        submitWagerViaHttp(clusterUrls[index % clusterUrls.length]!, {
          providerId: "prov-s1",
          externalTransactionId: extTxId,
          idempotencyKey,
          playerId,
          walletId: wallet.id,
          roundId: "round-s1",
          gameId: "fortune-chimp",
          kind: WagerKind.BET,
          amount: "25.00",
        }),
      ),
    );

    for (const res of responses) {
      expect(res.status).toBe(200);
      expect(res.body.status).toBe(WagerStatus.PROCESSED);
      expect(res.body.balance).toEqual({ amount: "475.00", currency: "BRL" });
    }

    const txIds = new Set(responses.map((r) => r.body.transactionId));
    expect(txIds.size).toBe(1);

    const freshExecutions = responses.filter(
      (r) => r.body.idempotentReplay === false,
    );
    const replays = responses.filter((r) => r.body.idempotentReplay === true);
    expect(freshExecutions.length).toBe(1);
    expect(replays.length).toBe(49);

    const recon = await assertWalletMatchesLedger(orm, wallet.id, "475.00");
    expect(recon.entryCount).toBe(2);
    expect(recon.version).toBe(2);
  }, 30_000);

  it("Scenario 2: handles 2x80.00 BRL BET race on 100.00 BRL balance across separate instances", async () => {
    const { clusterUrls, orm } = context;
    const playerId = `player-s2-${randomUUID()}`;
    const wallet = await createWalletViaHttp(
      clusterUrls[0]!,
      playerId,
      "100.00",
    );
    const betA = `bet-80a-${randomUUID()}`;
    const betB = `bet-80b-${randomUUID()}`;

    const [resA, resB] = await Promise.all([
      submitWagerViaHttp(clusterUrls[0]!, {
        providerId: "prov-s2",
        externalTransactionId: betA,
        playerId,
        walletId: wallet.id,
        roundId: "round-s2",
        gameId: "slot-s2",
        kind: WagerKind.BET,
        amount: "80.00",
      }),
      submitWagerViaHttp(clusterUrls[1]!, {
        providerId: "prov-s2",
        externalTransactionId: betB,
        playerId,
        walletId: wallet.id,
        roundId: "round-s2",
        gameId: "slot-s2",
        kind: WagerKind.BET,
        amount: "80.00",
      }),
    ]);

    const sortedStatuses = [resA.status, resB.status].sort();
    expect(sortedStatuses).toEqual([200, 422]);

    const winner =
      resA.status === 200 ? { ext: betA, res: resA } : { ext: betB, res: resB };
    const loser = resA.status === 422 ? resA : resB;

    expect(winner.res.body.status).toBe(WagerStatus.PROCESSED);
    expect(winner.res.body.balance).toEqual({
      amount: "20.00",
      currency: "BRL",
    });
    expect(loser.body.status).toBe(WagerStatus.REJECTED);
    expect(loser.body.failureCode).toBe(FailureCode.INSUFFICIENT_FUNDS);

    const retryWinner = await submitWagerViaHttp(clusterUrls[2]!, {
      providerId: "prov-s2",
      externalTransactionId: winner.ext,
      playerId,
      walletId: wallet.id,
      roundId: "round-s2",
      gameId: "slot-s2",
      kind: WagerKind.BET,
      amount: "80.00",
    });
    expect(retryWinner.status).toBe(200);
    expect(retryWinner.body.idempotentReplay).toBe(true);
    expect(retryWinner.body.balance).toEqual({
      amount: "20.00",
      currency: "BRL",
    });

    const recon = await assertWalletMatchesLedger(orm, wallet.id, "20.00");
    expect(recon.entryCount).toBe(2);
  }, 30_000);

  it("Scenario 3: processes distinct wallets in parallel without global lock contention", async () => {
    const { clusterUrls, orm } = context;
    const wallets = await Promise.all(
      Array.from({ length: 6 }, (_, i) =>
        createWalletViaHttp(
          clusterUrls[i % clusterUrls.length]!,
          `player-s3-${i}-${randomUUID()}`,
          "200.00",
        ),
      ),
    );

    const results = await Promise.all(
      wallets.flatMap((wallet, index) => {
        const roundId = `round-s3-${index}`;
        const betExt = `bet-s3-${index}-${randomUUID()}`;
        const winExt = `win-s3-${index}-${randomUUID()}`;

        return [
          submitWagerViaHttp(clusterUrls[index % clusterUrls.length]!, {
            providerId: "prov-s3",
            externalTransactionId: betExt,
            playerId: wallet.playerId,
            walletId: wallet.id,
            roundId,
            gameId: "slot-s3",
            kind: WagerKind.BET,
            amount: "50.00",
          }),
          submitWagerViaHttp(clusterUrls[(index + 1) % clusterUrls.length]!, {
            providerId: "prov-s3",
            externalTransactionId: winExt,
            playerId: wallet.playerId,
            walletId: wallet.id,
            roundId,
            gameId: "slot-s3",
            kind: WagerKind.WIN,
            amount: "20.00",
          }),
        ];
      }),
    );

    for (const res of results) {
      expect(res.status).toBe(200);
      expect(res.body.status).toBe(WagerStatus.PROCESSED);
    }

    for (const wallet of wallets) {
      const recon = await assertWalletMatchesLedger(orm, wallet.id, "170.00");
      expect(recon.entryCount).toBe(3);
    }
  }, 30_000);

  it("Scenario 4: executes mixed concurrent operations across >= 3 distinct instances and preserves ledger consistency", async () => {
    const { clusterUrls, orm } = context;
    expect(clusterUrls.length).toBeGreaterThanOrEqual(3);

    const liveChecks = await Promise.all(
      clusterUrls.map((url) => httpJson<HealthLiveDto>(`${url}/health/live`)),
    );
    const distinctInstances = new Set(
      liveChecks.map((check) => check.body.instanceId),
    );
    expect(distinctInstances.size).toBeGreaterThanOrEqual(3);

    const walletA = await createWalletViaHttp(
      clusterUrls[0]!,
      `player-s4a-${randomUUID()}`,
      "300.00",
    );
    const walletB = await createWalletViaHttp(
      clusterUrls[1]!,
      `player-s4b-${randomUUID()}`,
      "300.00",
    );

    const seedBetA = `seed-bet-a-${randomUUID()}`;
    const seedBetB = `seed-bet-b-${randomUUID()}`;
    await Promise.all([
      submitWagerViaHttp(clusterUrls[0]!, {
        providerId: "prov-s4",
        externalTransactionId: seedBetA,
        playerId: walletA.playerId,
        walletId: walletA.id,
        roundId: "round-seed-a",
        gameId: "game-s4",
        kind: WagerKind.BET,
        amount: "40.00",
      }),
      submitWagerViaHttp(clusterUrls[1]!, {
        providerId: "prov-s4",
        externalTransactionId: seedBetB,
        playerId: walletB.playerId,
        walletId: walletB.id,
        roundId: "round-seed-b",
        gameId: "game-s4",
        kind: WagerKind.BET,
        amount: "40.00",
      }),
    ]);

    const concurrentRequests = [
      ...Array.from({ length: 6 }, (_, i) =>
        submitWagerViaHttp(clusterUrls[i % clusterUrls.length]!, {
          providerId: "prov-s4",
          externalTransactionId: `a-bet-${i}-${randomUUID()}`,
          playerId: walletA.playerId,
          walletId: walletA.id,
          roundId: `round-a-${i}`,
          gameId: "game-s4",
          kind: WagerKind.BET,
          amount: "75.00",
        }),
      ),
      ...Array.from({ length: 6 }, (_, i) =>
        submitWagerViaHttp(clusterUrls[(i + 1) % clusterUrls.length]!, {
          providerId: "prov-s4",
          externalTransactionId: `b-win-${i}-${randomUUID()}`,
          playerId: walletB.playerId,
          walletId: walletB.id,
          roundId: `round-b-${i}`,
          gameId: "game-s4",
          kind: WagerKind.WIN,
          amount: "15.00",
        }),
      ),
      submitWagerViaHttp(clusterUrls[2]!, {
        providerId: "prov-s4",
        externalTransactionId: `a-refund-${randomUUID()}`,
        playerId: walletA.playerId,
        walletId: walletA.id,
        roundId: "round-seed-a",
        gameId: "game-s4",
        kind: WagerKind.REFUND,
        amount: "40.00",
        referenceExternalTransactionId: seedBetA,
      }),
      submitWagerViaHttp(clusterUrls[0]!, {
        providerId: "prov-s4",
        externalTransactionId: `b-loss-${randomUUID()}`,
        playerId: walletB.playerId,
        walletId: walletB.id,
        roundId: "round-seed-b",
        gameId: "game-s4",
        kind: WagerKind.LOSS,
        amount: "0.00",
      }),
    ];

    const responses = await Promise.all(concurrentRequests);
    for (const res of responses) {
      expect([200, 422]).toContain(res.status);
    }

    await assertWalletMatchesLedger(orm, walletA.id);
    const reconB = await assertWalletMatchesLedger(orm, walletB.id, "350.00");
    expect(reconB.entryCount).toBe(8);
  }, 30_000);
}
