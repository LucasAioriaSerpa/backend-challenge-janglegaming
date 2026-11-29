import { Money, type MoneyProps } from '../../../../domain/shared/money';

export function rehydrateMoneyFromColumns(amount: string, currency: string): Money {
  return Money.rehydrate(amount, currency);
}

export function extractMoneyColumns(money: Money): MoneyProps {
  return {
    amount: money.amount,
    currency: money.currency,
  };
}
