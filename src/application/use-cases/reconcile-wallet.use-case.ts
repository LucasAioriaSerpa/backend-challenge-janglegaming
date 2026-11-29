import { Money } from '../../domain/shared/money';
import type { ReconcileWalletCommand, WalletReconciliationDto } from '../dtos/wallet.dto';
import { ResourceNotFoundError } from '../errors/application-errors';
import type { TransactionRunner } from '../ports/transaction-runner.port';

export class ReconcileWalletUseCase {
  public constructor(private readonly transactionRunner: TransactionRunner) {}

  public async execute(command: ReconcileWalletCommand): Promise<WalletReconciliationDto> {
    return this.transactionRunner.runInTransaction(async (repos) => {
      // Lock da wallet serializa o snapshot entre saldo materializado e soma do ledger
      const wallet = await repos.wallets.findByIdForUpdate(command.walletId);
      if (!wallet) {
        throw new ResourceNotFoundError('Wallet', command.walletId);
      }

      const ledgerSummary = await repos.ledger.sumNetBalanceForWallet(command.walletId);
      const calculatedBalance = ledgerSummary
        ? Money.rehydrate(ledgerSummary.computedBalance, wallet.currency)
        : Money.zero(wallet.currency);
      const checkedEntries = ledgerSummary?.entryCount ?? 0;

      const difference = wallet.balance.subtract(calculatedBalance);
      const consistent = difference.isZero();

      return {
        walletId: wallet.id,
        storedBalance: wallet.balance.toJSON(),
        calculatedBalance: calculatedBalance.toJSON(),
        difference: difference.toJSON(),
        consistent,
        checkedEntries,
      };
    });
  }
}
