import { WagerTransactionProcessed } from '../../domain/events/wager-transaction-processed.event';
import { WalletBalanceChanged } from '../../domain/events/wallet-balance-changed.event';
import { OutboxMessage } from '../../domain/messaging/outbox-message';
import { computePayloadHash } from '../../domain/shared/canonical-hash';
import { Money } from '../../domain/shared/money';
import { WagerKind } from '../../domain/wagering/wager-kind';
import { WagerTransaction } from '../../domain/wagering/wager-transaction';
import { Wallet } from '../../domain/wallet/wallet';
import type { CreateWalletCommand, WalletSummaryDto } from '../dtos/wallet.dto';
import type { Clock } from '../ports/clock.port';
import type { IdGenerator } from '../ports/id-generator.port';
import type { TransactionRunner } from '../ports/transaction-runner.port';

export class CreateWalletUseCase {
  public constructor(
    private readonly transactionRunner: TransactionRunner,
    private readonly clock: Clock,
    private readonly idGenerator: IdGenerator,
  ) {}

  public async execute(command: CreateWalletCommand): Promise<WalletSummaryDto> {
    const now = this.clock.now();
    const initialBalance =
      command.initialBalance !== undefined
        ? Money.from(command.initialBalance, command.currency)
        : Money.zero(command.currency);

    const walletId = this.idGenerator.nextId();
    const hasOpeningFunds = initialBalance.isPositive();
    const openingTransactionId = hasOpeningFunds ? this.idGenerator.nextId() : undefined;
    const openingLedgerEntryId = hasOpeningFunds ? this.idGenerator.nextId() : undefined;

    const { wallet, ledgerEntry } = Wallet.open({
      id: walletId,
      playerId: command.playerId,
      currency: initialBalance.currency,
      initialBalance,
      openingTransactionId,
      openingLedgerEntryId,
      now,
    });

    const correlationId = command.correlationId ?? wallet.id;

    await this.transactionRunner.runInTransaction(async (repos) => {
      await repos.wallets.insert(wallet);

      if (ledgerEntry && openingTransactionId) {
        const openingTx = WagerTransaction.createOpening({
          id: openingTransactionId,
          payloadHash: computePayloadHash({
            providerId: '__internal__',
            externalTransactionId: `opening:${wallet.id}`,
            playerId: wallet.playerId,
            walletId: wallet.id,
            roundId: `opening:${wallet.id}`,
            gameId: '__internal__',
            kind: WagerKind.OPENING,
            money: wallet.balance.toJSON(),
          }),
          walletId: wallet.id,
          playerId: wallet.playerId,
          money: wallet.balance,
          now,
        });

        await repos.wagerTransactions.insertIfAbsent(openingTx);
        await repos.ledger.append(ledgerEntry);

        const txProcessedEvent = WagerTransactionProcessed.from({
          eventId: this.idGenerator.nextId(),
          correlationId,
          causationId: openingTx.id,
          occurredAt: now,
          transaction: openingTx,
        });

        const balanceChangedEvent = WalletBalanceChanged.from({
          eventId: this.idGenerator.nextId(),
          correlationId,
          causationId: openingTx.id,
          occurredAt: now,
          wallet,
          ledgerEntry,
        });

        await repos.outbox.enqueue([
          OutboxMessage.enqueue({ event: txProcessedEvent, now }),
          OutboxMessage.enqueue({ event: balanceChangedEvent, now }),
        ]);
      }
    });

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
