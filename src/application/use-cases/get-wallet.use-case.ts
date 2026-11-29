import type { WalletSummaryDto } from '../dtos/wallet.dto';
import { ResourceNotFoundError } from '../errors/application-errors';
import type { TransactionRunner } from '../ports/transaction-runner.port';

export class GetWalletUseCase {
  public constructor(private readonly transactionRunner: TransactionRunner) {}

  public async execute(walletId: string): Promise<WalletSummaryDto> {
    const wallet = await this.transactionRunner.runInTransaction(async (repos) => {
      return repos.wallets.findById(walletId);
    });

    if (!wallet) {
      throw new ResourceNotFoundError('Wallet', walletId);
    }

    return {
      id: wallet.id,
      playerId: wallet.playerId,
      currency: wallet.currency,
      balance: wallet.balance.toJSON(),
      version: wallet.version,
      createdAt: wallet.createdAt.toISOString(),
      updatedAt: wallet.updatedAt.toISOString(),
    };
  }
}
