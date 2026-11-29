import { describe, expect, it } from "bun:test";
import {
  CurrencyMismatchError,
  InvalidMoneyError,
} from "../../src/domain/shared/domain-error";
import { Money } from "../../src/domain/shared/money";

describe("Money Value Object", () => {
  it("creates valid money with fixed 2-decimal scale", () => {
    const a = Money.from("10", "BRL");
    const b = Money.from("10.5", "BRL");
    const c = Money.from("10.50", "BRL");
    const zero = Money.zero("USD");

    expect(a.amount).toBe("10.00");
    expect(b.amount).toBe("10.50");
    expect(c.amount).toBe("10.50");
    expect(zero.amount).toBe("0.00");
    expect(zero.isZero()).toBe(true);
    expect(a.toJSON()).toEqual({ amount: "10.00", currency: "BRL" });
    expect(a.toString()).toBe("10.00 BRL");
    expect(Object.isFrozen(a)).toBe(true);
  });

  it("rejects NaN, Infinity, scientific notation, empty strings, >2 decimals, negatives, and invalid currencies", () => {
    const invalidAmounts = [
      "",
      "   ",
      " 10.00",
      "10.00 ",
      "NaN",
      "Infinity",
      "-Infinity",
      "1e2",
      "1E-2",
      "10.123",
      "0.001",
      "-0.01",
      "-10.00",
      "+10.00",
      ".50",
      "10.",
      "010.00",
      "1,000.00",
      "abc",
    ];

    for (const raw of invalidAmounts) {
      expect(() => Money.from(raw, "BRL")).toThrow(InvalidMoneyError);
    }

    expect(() => Money.from(10 as unknown as string, "BRL")).toThrow(
      InvalidMoneyError,
    );
    expect(() => Money.from("10.00", "")).toThrow(InvalidMoneyError);
    expect(() => Money.from("10.00", "brl")).toThrow(InvalidMoneyError);
    expect(() => Money.from("10.00", "BR")).toThrow(InvalidMoneyError);
    expect(() => Money.from("10.00", "BRLL")).toThrow(InvalidMoneyError);
    expect(() => Money.zero("123")).toThrow(InvalidMoneyError);
  });

  it("performs exact arithmetic without floating-point precision loss", () => {
    const a = Money.from("0.10", "BRL");
    const b = Money.from("0.20", "BRL");
    const sum = a.add(b);

    expect(sum.amount).toBe("0.30");
    expect(sum.equals(Money.from("0.30", "BRL"))).toBe(true);
    expect(a.amount).toBe("0.10");

    const diff = a.subtract(b);
    expect(diff.amount).toBe("-0.10");
    expect(diff.isNegative()).toBe(true);
    expect(diff.isPositive()).toBe(false);
    expect(diff.isLessThan(Money.zero("BRL"))).toBe(true);

    const negated = b.negate();
    expect(negated.amount).toBe("-0.20");
    expect(negated.negate().amount).toBe("0.20");
    expect(Money.zero("BRL").negate().amount).toBe("0.00");
    expect(Money.zero("BRL").negate().isZero()).toBe(true);
  });

  it("throws CurrencyMismatchError when operating across different currencies", () => {
    const brl = Money.from("10.00", "BRL");
    const usd = Money.from("10.00", "USD");

    expect(() => brl.add(usd)).toThrow(CurrencyMismatchError);
    expect(() => brl.subtract(usd)).toThrow(CurrencyMismatchError);
    expect(() => brl.isLessThan(usd)).toThrow(CurrencyMismatchError);
    expect(() => brl.equals(usd)).toThrow(CurrencyMismatchError);
  });
});
