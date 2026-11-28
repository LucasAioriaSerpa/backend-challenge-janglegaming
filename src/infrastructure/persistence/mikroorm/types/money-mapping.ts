import { Money, type MoneyProps } from '../../../../domain/shared/money';

/**
 * Converte colunas PostgreSQL (amount numeric(19,2) como string + currency varchar(3))
 * para o Value Object Money via rehydrate, sem nunca passar por number/float/double.
 */
export function rehydrateMoneyFromColumns(amount: string, currency: string): Money {
  return Money.rehydrate(amount, currency);
}

export function extractMoneyColumns(money: Money): MoneyProps {
  return {
    amount: money.amount,
    currency: money.currency,
  };
}
