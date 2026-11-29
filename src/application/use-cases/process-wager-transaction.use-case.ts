import { InboxMessage } from '../../domain/messaging/inbox-message';
import { computePayloadHash } from '../../domain/shared/canonical-hash';
import { FailureCode } from '../../domain/shared/failure-code';
import { Money } from '../../domain/shared/money';
import { WagerStatus } from '../../domain/wagering/wager-status';
import { WagerTransaction } from '../../domain/wagering/wager-transaction';
import type {
  ProcessWagerTransactionCommand,
  ProcessWagerTransactionResult,
} from '../dtos/wager-transaction.dto';
import { IdempotencyConflictError, ResourceNotFoundError } from '../errors/application-errors';
import type { Clock } from '../ports/clock.port';
import type { IdGenerator } from '../ports/id-generator.port';
import type { TransactionRunner } from '../ports/transaction-runner.port';
import { settleTransactionAgainstWallet } from './settle-transaction.helper';

function toReplayResult(
  existing: WagerTransaction,
): Extract<ProcessWagerTransactionResult, { readonly outcome: 'replay' }> {
  return {
    outcome: 'replay',
    transactionId: existing.id,
    status: existing.status,
    balance: existing.balanceAfterSnapshot ? existing.balanceAfterSnapshot.toJSON() : null,
    failureCode: existing.failureCode,
    referenceTransactionId: existing.referenceTransactionId,
    idempotentReplay: true,
  };
}

export class ProcessWagerTransactionUseCase {
  public constructor(
    private readonly transactionRunner: TransactionRunner,
    private readonly clock: Clock,
    private readonly idGenerator: IdGenerator,
    private readonly pendingRefBaseDelayMs?: number | undefined,
  ) {}

  public async execute(
    command: ProcessWagerTransactionCommand,
  ): Promise<ProcessWagerTransactionResult> {
    const now = this.clock.now();
    const money = Money.fromProps(command.money);

    const payloadHash = computePayloadHash({
      providerId: command.providerId,
      externalTransactionId: command.externalTransactionId,
      playerId: command.playerId,
      walletId: command.walletId,
      roundId: command.roundId,
      gameId: command.gameId,
      kind: command.kind,
      money: money.toJSON(),
      referenceExternalTransactionId: command.referenceExternalTransactionId ?? null,
    });

    const candidateTx = WagerTransaction.create({
      id: this.idGenerator.nextId(),
      providerId: command.providerId,
      externalTransactionId: command.externalTransactionId,
      idempotencyKey: command.idempotencyKey,
      payloadHash,
      walletId: command.walletId,
      playerId: command.playerId,
      roundId: command.roundId,
      gameId: command.gameId,
      kind: command.kind,
      money,
      referenceExternalTransactionId: command.referenceExternalTransactionId ?? null,
      now,
    });

    try {
      return await this.transactionRunner.runInTransaction<ProcessWagerTransactionResult>(
        async (repos) => {
          let inboxMessage: InboxMessage | null = null;

          if (command.inboxContext) {
            const candidateInbox = InboxMessage.receive({
              id: this.idGenerator.nextId(),
              consumerName: command.inboxContext.consumerName,
              messageId: command.inboxContext.messageId,
              payloadHash: command.inboxContext.payloadHash,
              receivedAt: now,
            });

            const inboxInsert = await repos.inbox.insertIfAbsent(candidateInbox);
            if (!inboxInsert.inserted) {
              const existingInbox = inboxInsert.existing;
              const existingByInbox =
                (await repos.wagerTransactions.findByIdempotencyKey(command.idempotencyKey)) ??
                (await repos.wagerTransactions.findByProviderExternalId(
                  command.providerId,
                  command.externalTransactionId,
                ));

              if (!existingInbox.matchesPayload(command.inboxContext.payloadHash)) {
                return {
                  outcome: 'conflict',
                  existingTransactionId: existingByInbox?.id ?? null,
                  idempotencyKey: command.idempotencyKey,
                  message: `Inbox message ${command.inboxContext.messageId} already exists with divergent payload`,
                };
              }

              if (existingInbox.isProcessed() && existingByInbox !== null) {
                if (!existingByInbox.matchesPayload(payloadHash)) {
                  return {
                    outcome: 'conflict',
                    existingTransactionId: existingByInbox.id,
                    idempotencyKey: existingByInbox.idempotencyKey,
                    message: `Idempotency key ${existingByInbox.idempotencyKey} already exists with divergent payload`,
                  };
                }
                return toReplayResult(existingByInbox);
              }

              inboxMessage = existingInbox;
            } else {
              inboxMessage = inboxInsert.message;
            }
          }

          // Pre-check sem lock evita contenção na wallet em replays já commitados e detecta conflitos antes do lock.
          const existingByKey = await repos.wagerTransactions.findByIdempotencyKey(
            command.idempotencyKey,
          );
          const existingByExt = await repos.wagerTransactions.findByProviderExternalId(
            command.providerId,
            command.externalTransactionId,
          );

          if (existingByKey !== null && existingByExt !== null && existingByKey.id !== existingByExt.id) {
            return {
              outcome: 'conflict',
              existingTransactionId: existingByKey.id,
              idempotencyKey: existingByKey.idempotencyKey,
              message: `Idempotency key ${existingByKey.idempotencyKey} collides across multiple existing transactions`,
            };
          }

          const existingPrecheck = existingByKey ?? existingByExt;
          if (existingPrecheck !== null) {
            const identityMatches =
              existingPrecheck.idempotencyKey === candidateTx.idempotencyKey &&
              existingPrecheck.providerId === candidateTx.providerId &&
              existingPrecheck.externalTransactionId === candidateTx.externalTransactionId;

            if (!identityMatches || !existingPrecheck.matchesPayload(payloadHash)) {
              return {
                outcome: 'conflict',
                existingTransactionId: existingPrecheck.id,
                idempotencyKey: existingPrecheck.idempotencyKey,
                message: `Transaction ${existingPrecheck.idempotencyKey} already exists with divergent payload`,
              };
            }

            if (inboxMessage !== null && !inboxMessage.isProcessed()) {
              inboxMessage.markProcessed(now);
              await repos.inbox.markProcessed(inboxMessage);
            }

            return toReplayResult(existingPrecheck);
          }

          // Ordem canônica global de lock: wallets (FOR UPDATE) ANTES de INSERT em wager_transactions.
          // Evita deadlock no PostgreSQL entre FOR KEY SHARE (FK de wager_transactions.wallet_id) e FOR UPDATE em wallets.
          const wallet = await repos.wallets.findByIdForUpdate(candidateTx.walletId);
          if (!wallet) {
            throw new ResourceNotFoundError('Wallet', candidateTx.walletId);
          }

          const insertResult = await repos.wagerTransactions.insertIfAbsent(candidateTx);

          if (!insertResult.inserted) {
            const existing = insertResult.existing;
            if (!existing.matchesPayload(payloadHash)) {
              return {
                outcome: 'conflict',
                existingTransactionId: existing.id,
                idempotencyKey: existing.idempotencyKey,
                message: `Transaction ${existing.idempotencyKey} already exists with divergent payload`,
              };
            }

            if (inboxMessage !== null && !inboxMessage.isProcessed()) {
              inboxMessage.markProcessed(now);
              await repos.inbox.markProcessed(inboxMessage);
            }

            return toReplayResult(existing);
          }

          const settlementResult = await settleTransactionAgainstWallet({
            repos,
            idGenerator: this.idGenerator,
            wallet,
            transaction: candidateTx,
            now,
            correlationId: command.correlationId,
            causationId: command.causationId ?? candidateTx.id,
            mode: 'initial',
            baseDelayMs: this.pendingRefBaseDelayMs,
          });

          if (inboxMessage !== null) {
            inboxMessage.markProcessed(now);
            await repos.inbox.markProcessed(inboxMessage);
          }

          if (settlementResult.outcome === 'rescheduled') {
            throw new Error('Unexpected rescheduled outcome during initial transaction settlement');
          }

          return settlementResult;
        },
      );
    } catch (error: unknown) {
      if (error instanceof ResourceNotFoundError) {
        return {
          outcome: 'rejected',
          transactionId: candidateTx.id,
          status: WagerStatus.REJECTED,
          failureCode: FailureCode.WALLET_NOT_FOUND,
          balance: null,
          referenceTransactionId: null,
          idempotentReplay: false,
        };
      }

      if (error instanceof IdempotencyConflictError) {
        return {
          outcome: 'conflict',
          existingTransactionId: null,
          idempotencyKey: command.idempotencyKey,
          message: error.message,
        };
      }

      throw error;
    }
  }
}
