import { describe, expect, it } from "bun:test";
import {
  CurrencyMismatchError,
  InsufficientFundsError,
  InvalidLedgerEntryError,
  InvalidWalletOperationError,
} from "../../src/domain/shared/domain-error";
import { FailureCode } from "../../src/domain/shared/failure-code";
import { Money } from "../../src/domain/shared/money";
import { LedgerDirection } from "../../src/domain/wallet/ledger-direction";
import { Wallet } from "../../src/domain/wallet/wallet";
import { WalletLedgerEntry } from "../../src/domain/wallet/wallet-ledger-entry";

describe("Wallet & WalletLedgerEntry Invariants", () => {
  const now = new Date("2026-11-28T12:00:00.000Z");

  it("opens wallet with zero balance at version 1 and no ledger entry", () => {
    const { wallet, ledgerEntry } = Wallet.open({
      id: "wallet-1",
      playerId: "player-1",
      currency: "BRL",
      now,
    });

    expect(wallet.balance.amount).toBe("0.00");
    expect(wallet.currency).toBe("BRL");
    expect(wallet.version).toBe(1);
    expect(ledgerEntry).toBeNull();
  });

  it("opens wallet with positive balance at version 1 and balanced OPENING credit entry", () => {
    const { wallet, ledgerEntry } = Wallet.open({
      id: "wallet-1",
      playerId: "player-1",
      currency: "BRL",
      initialBalance: Money.from("100.00", "BRL"),
      openingTransactionId: "tx-open-1",
      openingLedgerEntryId: "entry-open-1",
      now,
    });

    expect(wallet.balance.amount).toBe("100.00");
    expect(wallet.version).toBe(1);
    expect(ledgerEntry).not.toBeNull();
    expect(ledgerEntry?.direction).toBe(LedgerDirection.CREDIT);
    expect(ledgerEntry?.balanceBefore.amount).toBe("0.00");
    expect(ledgerEntry?.balanceAfter.amount).toBe("100.00");
    expect(ledgerEntry?.isBalanced()).toBe(true);
  });

  it("debits and credits wallet updating balance, version, and returning balanced ledger entries", () => {
    const { wallet } = Wallet.open({
      id: "wallet-1",
      playerId: "player-1",
      currency: "BRL",
      initialBalance: Money.from("100.00", "BRL"),
      openingTransactionId: "tx-open-1",
      openingLedgerEntryId: "entry-open-1",
      now,
    });

    const debitEntry = wallet.debit({
      amount: Money.from("35.50", "BRL"),
      transactionId: "tx-bet-1",
      ledgerEntryId: "entry-1",
      now: new Date("2026-11-28T12:01:00.000Z"),
    });

    expect(wallet.balance.amount).toBe("64.50");
    expect(wallet.version).toBe(2);
    expect(debitEntry.direction).toBe(LedgerDirection.DEBIT);
    expect(debitEntry.balanceBefore.amount).toBe("100.00");
    expect(debitEntry.balanceAfter.amount).toBe("64.50");
    expect(debitEntry.isBalanced()).toBe(true);

    const creditEntry = wallet.credit({
      amount: Money.from("15.50", "BRL"),
      transactionId: "tx-win-1",
      ledgerEntryId: "entry-2",
      now: new Date("2026-11-28T12:02:00.000Z"),
    });

    expect(wallet.balance.amount).toBe("80.00");
    expect(wallet.version).toBe(3);
    expect(creditEntry.direction).toBe(LedgerDirection.CREDIT);
    expect(creditEntry.balanceBefore.amount).toBe("64.50");
    expect(creditEntry.balanceAfter.amount).toBe("80.00");
    expect(creditEntry.isBalanced()).toBe(true);
  });

  it("rejects debit when funds are insufficient without mutating balance or version", () => {
    const { wallet } = Wallet.open({
      id: "wallet-1",
      playerId: "player-1",
      currency: "BRL",
      initialBalance: Money.from("50.00", "BRL"),
      openingTransactionId: "tx-open-1",
      openingLedgerEntryId: "entry-open-1",
      now,
    });

    expect(() =>
      wallet.debit({
        amount: Money.from("80.00", "BRL"),
        transactionId: "tx-bet-over",
        ledgerEntryId: "entry-over",
        now,
      }),
    ).toThrow(InsufficientFundsError);

    try {
      wallet.debit({
        amount: Money.from("80.00", "BRL"),
        transactionId: "tx-rollback-over",
        ledgerEntryId: "entry-rollback-over",
        now,
        insufficientFundsCode: FailureCode.REVERSAL_WOULD_OVERDRAW,
      });
    } catch (err: unknown) {
      expect(err).toBeInstanceOf(InsufficientFundsError);
      expect((err as InsufficientFundsError).failureCode).toBe(
        FailureCode.REVERSAL_WOULD_OVERDRAW,
      );
    }

    expect(wallet.balance.amount).toBe("50.00");
    expect(wallet.version).toBe(1);
  });

  it("enforces currency matching and strictly positive debit/credit amounts", () => {
    const { wallet } = Wallet.open({
      id: "wallet-1",
      playerId: "player-1",
      currency: "BRL",
      now,
    });

    expect(() =>
      wallet.credit({
        amount: Money.from("10.00", "USD"),
        transactionId: "tx-usd",
        ledgerEntryId: "entry-usd",
        now,
      }),
    ).toThrow(CurrencyMismatchError);

    expect(() =>
      wallet.debit({
        amount: Money.from("10.00", "USD"),
        transactionId: "tx-usd-2",
        ledgerEntryId: "entry-usd-2",
        now,
      }),
    ).toThrow(CurrencyMismatchError);

    expect(() =>
      wallet.credit({
        amount: Money.zero("BRL"),
        transactionId: "tx-zero",
        ledgerEntryId: "entry-zero",
        now,
      }),
    ).toThrow(InvalidWalletOperationError);
  });

  it("rejects unbalanced or zero-amount WalletLedgerEntry and enforces structural immutability", () => {
    expect(() =>
      WalletLedgerEntry.create({
        id: "e-1",
        walletId: "w-1",
        transactionId: "t-1",
        direction: LedgerDirection.CREDIT,
        money: Money.from("10.00", "BRL"),
        balanceBefore: Money.from("50.00", "BRL"),
        balanceAfter: Money.from("55.00", "BRL"),
        createdAt: now,
      }),
    ).toThrow(InvalidLedgerEntryError);

    expect(() =>
      WalletLedgerEntry.create({
        id: "e-2",
        walletId: "w-1",
        transactionId: "t-1",
        direction: LedgerDirection.DEBIT,
        money: Money.zero("BRL"),
        balanceBefore: Money.from("50.00", "BRL"),
        balanceAfter: Money.from("50.00", "BRL"),
        createdAt: now,
      }),
    ).toThrow(InvalidLedgerEntryError);

    const valid = WalletLedgerEntry.create({
      id: "e-3",
      walletId: "w-1",
      transactionId: "t-1",
      direction: LedgerDirection.DEBIT,
      money: Money.from("10.00", "BRL"),
      balanceBefore: Money.from("50.00", "BRL"),
      balanceAfter: Money.from("40.00", "BRL"),
      createdAt: now,
    });
    expect(Object.isFrozen(valid)).toBe(true);
  });
});
