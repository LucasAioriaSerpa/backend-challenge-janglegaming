import { describe, expect, it } from "bun:test";
import {
  canonicalizeJson,
  computePayloadHash,
} from "../../src/domain/shared/canonical-hash";
import {
  BusinessRuleViolationError,
  InvalidTransactionOperationError,
  InvalidTransactionStateError,
} from "../../src/domain/shared/domain-error";
import { FailureCode } from "../../src/domain/shared/failure-code";
import { Money } from "../../src/domain/shared/money";
import { WagerKind } from "../../src/domain/wagering/wager-kind";
import { WagerStatus } from "../../src/domain/wagering/wager-status";
import { WagerTransaction } from "../../src/domain/wagering/wager-transaction";
import { LedgerDirection } from "../../src/domain/wallet/ledger-direction";

function makeTransaction(overrides?: {
  id?: string;
  providerId?: string;
  externalTransactionId?: string;
  idempotencyKey?: string;
  walletId?: string;
  playerId?: string;
  roundId?: string;
  gameId?: string;
  kind?: WagerKind;
  money?: Money;
  referenceExternalTransactionId?: string | null;
}): WagerTransaction {
  const money = overrides?.money ?? Money.from("25.00", "BRL");
  const kind = overrides?.kind ?? WagerKind.BET;
  const providerId = overrides?.providerId ?? "provider-a";
  const externalTransactionId = overrides?.externalTransactionId ?? "ext-1";
  const walletId = overrides?.walletId ?? "wallet-1";
  const playerId = overrides?.playerId ?? "player-1";
  const roundId = overrides?.roundId ?? "round-1";
  const gameId = overrides?.gameId ?? "game-1";
  const referenceExternalTransactionId =
    overrides?.referenceExternalTransactionId ??
    (kind === WagerKind.REFUND || kind === WagerKind.ROLLBACK
      ? "ext-ref-1"
      : null);

  const payloadHash = computePayloadHash({
    providerId,
    externalTransactionId,
    playerId,
    walletId,
    roundId,
    gameId,
    kind,
    money: money.toJSON(),
    referenceExternalTransactionId,
  });

  return WagerTransaction.create({
    id: overrides?.id ?? "tx-1",
    providerId,
    externalTransactionId,
    idempotencyKey:
      overrides?.idempotencyKey ?? `${providerId}:${externalTransactionId}`,
    payloadHash,
    walletId,
    playerId,
    roundId,
    gameId,
    kind,
    money,
    referenceExternalTransactionId,
    now: new Date("2026-11-28T12:00:00.000Z"),
  });
}

describe("WagerTransaction State Machine, Kind Rules, and Canonical Hash", () => {
  const now = new Date("2026-11-28T12:01:00.000Z");

  it("forbids creating OPENING transaction via external factory", () => {
    expect(() =>
      makeTransaction({
        kind: WagerKind.OPENING,
      }),
    ).toThrow(InvalidTransactionOperationError);
  });

  it("requires referenceExternalTransactionId for REFUND and ROLLBACK", () => {
    expect(() =>
      WagerTransaction.create({
        id: "tx-refund",
        providerId: "prov",
        externalTransactionId: "ext-r",
        idempotencyKey: "prov:ext-r",
        payloadHash: "a".repeat(64),
        walletId: "wallet-1",
        playerId: "player-1",
        roundId: "round-1",
        gameId: "game-1",
        kind: WagerKind.REFUND,
        money: Money.from("10.00", "BRL"),
        now,
      }),
    ).toThrow(InvalidTransactionOperationError);
  });

  it("enforces state transitions and blocks transitions out of terminal states", () => {
    const tx1 = makeTransaction();
    expect(tx1.status).toBe(WagerStatus.PENDING);
    expect(tx1.isTerminal()).toBe(false);

    tx1.markProcessed({
      balanceAfterSnapshot: Money.from("75.00", "BRL"),
      now,
    });
    expect(tx1.status).toBe(WagerStatus.PROCESSED);
    expect(tx1.isTerminal()).toBe(true);
    expect(() =>
      tx1.reject({
        failureCode: FailureCode.INSUFFICIENT_FUNDS,
        balanceAfterSnapshot: null,
        now,
      }),
    ).toThrow(InvalidTransactionStateError);

    const tx2 = makeTransaction({
      id: "tx-2",
      externalTransactionId: "ext-2",
      kind: WagerKind.REFUND,
      referenceExternalTransactionId: "ext-1",
    });
    tx2.markPendingReference({
      now,
      nextAttemptAt: new Date(now.getTime() + 5000),
      expiresAt: new Date(now.getTime() + 86_400_000),
    });
    expect(tx2.status).toBe(WagerStatus.PENDING_REFERENCE);
    expect(tx2.isTerminal()).toBe(false);

    tx2.scheduleNextReferenceAttempt({
      nextAttemptAt: new Date(now.getTime() + 15000),
    });
    expect(tx2.attempts).toBe(1);

    tx2.reject({
      failureCode: FailureCode.REFERENCE_NOT_FOUND,
      balanceAfterSnapshot: null,
      now: new Date(now.getTime() + 20000),
    });
    expect(tx2.status).toBe(WagerStatus.REJECTED);
    expect(tx2.isTerminal()).toBe(true);
    expect(() =>
      tx2.markProcessed({
        balanceAfterSnapshot: Money.from("100.00", "BRL"),
        now,
        referenceTransactionId: "tx-1",
      }),
    ).toThrow(InvalidTransactionStateError);

    const tx3 = makeTransaction({ id: "tx-3", externalTransactionId: "ext-3" });
    tx3.fail({ failureCode: FailureCode.INFRASTRUCTURE_PERMANENT_ERROR, now });
    expect(tx3.status).toBe(WagerStatus.FAILED);
    expect(() =>
      tx3.fail({
        failureCode: FailureCode.INFRASTRUCTURE_PERMANENT_ERROR,
        now,
      }),
    ).toThrow(InvalidTransactionStateError);
  });

  it("computes ledger directions and affectsBalance per WagerKind", () => {
    const bet = makeTransaction({
      id: "tx-bet",
      externalTransactionId: "ext-bet",
      kind: WagerKind.BET,
    });
    bet.markProcessed({
      balanceAfterSnapshot: Money.from("75.00", "BRL"),
      now,
    });

    const win = makeTransaction({
      id: "tx-win",
      externalTransactionId: "ext-win",
      kind: WagerKind.WIN,
    });
    win.markProcessed({
      balanceAfterSnapshot: Money.from("100.00", "BRL"),
      now,
    });

    const loss = makeTransaction({
      id: "tx-loss",
      externalTransactionId: "ext-loss",
      kind: WagerKind.LOSS,
      money: Money.zero("BRL"),
    });

    const refund = makeTransaction({
      id: "tx-refund",
      externalTransactionId: "ext-refund",
      kind: WagerKind.REFUND,
      referenceExternalTransactionId: "ext-bet",
    });
    refund.markProcessed({
      balanceAfterSnapshot: Money.from("100.00", "BRL"),
      now,
      referenceTransactionId: bet.id,
    });

    const rollbackOfBet = makeTransaction({
      id: "tx-rb-bet",
      externalTransactionId: "ext-rb-bet",
      kind: WagerKind.ROLLBACK,
      referenceExternalTransactionId: "ext-bet",
    });
    const rollbackOfWin = makeTransaction({
      id: "tx-rb-win",
      externalTransactionId: "ext-rb-win",
      kind: WagerKind.ROLLBACK,
      referenceExternalTransactionId: "ext-win",
    });
    const rollbackOfRefund = makeTransaction({
      id: "tx-rb-ref",
      externalTransactionId: "ext-rb-ref",
      kind: WagerKind.ROLLBACK,
      referenceExternalTransactionId: "ext-refund",
    });

    expect(bet.affectsBalance()).toBe(true);
    expect(loss.affectsBalance()).toBe(false);
    expect(bet.ledgerDirectionFor()).toBe(LedgerDirection.DEBIT);
    expect(win.ledgerDirectionFor()).toBe(LedgerDirection.CREDIT);
    expect(loss.ledgerDirectionFor()).toBeNull();
    expect(refund.ledgerDirectionFor(bet)).toBe(LedgerDirection.CREDIT);
    expect(() => refund.ledgerDirectionFor(win)).toThrow(
      BusinessRuleViolationError,
    );

    expect(rollbackOfBet.ledgerDirectionFor(bet)).toBe(LedgerDirection.CREDIT);
    expect(rollbackOfWin.ledgerDirectionFor(win)).toBe(LedgerDirection.DEBIT);
    expect(rollbackOfRefund.ledgerDirectionFor(refund)).toBe(
      LedgerDirection.DEBIT,
    );
    expect(() => rollbackOfBet.ledgerDirectionFor(loss)).toThrow(
      BusinessRuleViolationError,
    );
  });

  it("validates reference matching rules across provider, player, wallet, currency, round, and amount", () => {
    const bet = makeTransaction({
      id: "tx-bet",
      externalTransactionId: "ext-bet",
      kind: WagerKind.BET,
    });
    bet.markProcessed({
      balanceAfterSnapshot: Money.from("75.00", "BRL"),
      now,
    });

    const matchingRefund = makeTransaction({
      id: "tx-ref-ok",
      externalTransactionId: "ext-ref-ok",
      kind: WagerKind.REFUND,
      referenceExternalTransactionId: "ext-bet",
    });
    expect(matchingRefund.validateReference(bet)).toBeNull();

    const wrongAmount = makeTransaction({
      id: "tx-ref-amt",
      externalTransactionId: "ext-ref-amt",
      kind: WagerKind.REFUND,
      money: Money.from("10.00", "BRL"),
      referenceExternalTransactionId: "ext-bet",
    });
    expect(wrongAmount.validateReference(bet)).toBe(
      FailureCode.AMOUNT_MISMATCH,
    );

    const wrongCurrency = makeTransaction({
      id: "tx-ref-cur",
      externalTransactionId: "ext-ref-cur",
      kind: WagerKind.REFUND,
      money: Money.from("25.00", "USD"),
      referenceExternalTransactionId: "ext-bet",
    });
    expect(wrongCurrency.validateReference(bet)).toBe(
      FailureCode.CURRENCY_MISMATCH,
    );

    const wrongPlayer = makeTransaction({
      id: "tx-ref-player",
      externalTransactionId: "ext-ref-player",
      kind: WagerKind.REFUND,
      playerId: "player-other",
      referenceExternalTransactionId: "ext-bet",
    });
    expect(wrongPlayer.validateReference(bet)).toBe(
      FailureCode.PLAYER_MISMATCH,
    );

    const wrongRound = makeTransaction({
      id: "tx-ref-round",
      externalTransactionId: "ext-ref-round",
      kind: WagerKind.REFUND,
      roundId: "round-other",
      referenceExternalTransactionId: "ext-bet",
    });
    expect(wrongRound.validateReference(bet)).toBe(
      FailureCode.REFERENCE_MISMATCH,
    );
  });

  it("produces deterministic canonical JSON and detects idempotency payload divergence", () => {
    const a = canonicalizeJson({
      b: 2,
      a: { y: 1, x: 0 },
      arr: [{ z: 1, a: 2 }],
    });
    const b = canonicalizeJson({
      arr: [{ a: 2, z: 1 }],
      a: { x: 0, y: 1 },
      b: 2,
    });
    expect(a).toBe(b);

    const hash1 = computePayloadHash({
      providerId: "prov-1",
      externalTransactionId: "ext-1",
      playerId: "p-1",
      walletId: "w-1",
      roundId: "r-1",
      gameId: "g-1",
      kind: WagerKind.BET,
      money: { amount: "10", currency: "BRL" },
    });

    const hash2 = computePayloadHash({
      providerId: "prov-1",
      externalTransactionId: "ext-1",
      playerId: "p-1",
      walletId: "w-1",
      roundId: "r-1",
      gameId: "g-1",
      kind: WagerKind.BET,
      money: { amount: "10.00", currency: "BRL" },
      referenceExternalTransactionId: null,
    });

    const hashDivergent = computePayloadHash({
      providerId: "prov-1",
      externalTransactionId: "ext-1",
      playerId: "p-1",
      walletId: "w-1",
      roundId: "r-1",
      gameId: "g-1",
      kind: WagerKind.BET,
      money: { amount: "10.01", currency: "BRL" },
    });

    expect(hash1).toBe(hash2);
    expect(hash1).not.toBe(hashDivergent);

    const tx = makeTransaction({ money: Money.from("10.00", "BRL") });
    expect(tx.matchesPayload(tx.payloadHash)).toBe(true);
    expect(tx.matchesPayload(hashDivergent)).toBe(false);
  });
});
