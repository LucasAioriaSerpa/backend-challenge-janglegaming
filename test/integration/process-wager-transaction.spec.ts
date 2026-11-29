import { afterAll, beforeAll, describe, expect, it } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { MikroORM } from '@mikro-orm/postgresql';
import config from '../../mikro-orm.config';
import { DuplicateWalletError } from '../../src/application/errors/application-errors';
import type { Clock } from '../../src/application/ports/clock.port';
import { CreateWalletUseCase } from '../../src/application/use-cases/create-wallet.use-case';
import { ProcessWagerTransactionUseCase } from '../../src/application/use-cases/process-wager-transaction.use-case';
import { ReprocessPendingReferenceUseCase } from '../../src/application/use-cases/reprocess-pending-reference.use-case';
import { FailureCode } from '../../src/domain/shared/failure-code';
import { WagerKind } from '../../src/domain/wagering/wager-kind';
import { WagerStatus } from '../../src/domain/wagering/wager-status';
import { SystemClock } from '../../src/infrastructure/config/system-clock.adapter';
import { UuidIdGenerator } from '../../src/infrastructure/config/uuid-id-generator.adapter';
import { MikroOrmTransactionRunner } from '../../src/infrastructure/persistence/mikroorm/mikroorm-transaction-runner';

class ControllableClock implements Clock {
  private current: Date;

  public constructor(initial: Date = new Date()) {
    this.current = new Date(initial.getTime());
  }

  public now(): Date {
    return new Date(this.current.getTime());
  }

  public advanceMs(ms: number): void {
    this.current = new Date(this.current.getTime() + ms);
  }
}

describe('Etapa 4 Use Cases PostgreSQL Integration', () => {
  let orm: MikroORM;
  let txRunner: MikroOrmTransactionRunner;
  const idGenerator = new UuidIdGenerator();

  beforeAll(async () => {
    orm = await MikroORM.init({
      ...config,
      debug: false,
    });
    await orm.migrator.up();
    txRunner = new MikroOrmTransactionRunner(orm);
  });

  afterAll(async () => {
    await (orm as MikroORM | undefined)?.close(true);
  });

  it('CreateWallet persists OPENING transaction, CREDIT ledger entry, outbox events, and enforces uniqueness', async () => {
    const createWallet = new CreateWalletUseCase(txRunner, new SystemClock(), idGenerator);
    const playerId = `player-${randomUUID()}`;

    const created = await createWallet.execute({
      playerId,
      currency: 'BRL',
      initialBalance: '100.00',
    });

    expect(created.balance).toEqual({ amount: '100.00', currency: 'BRL' });
    expect(created.version).toBe(1);

    await txRunner.runInTransaction(async (repos) => {
      const openingTx = await repos.wagerTransactions.findByIdempotencyKey(`opening:${created.id}`);
      expect(openingTx?.kind).toBe(WagerKind.OPENING);
      expect(openingTx?.status).toBe(WagerStatus.PROCESSED);

      const ledgerSummary = await repos.ledger.sumNetBalanceForWallet(created.id);
      expect(ledgerSummary?.computedBalance).toBe('100.00');
      expect(ledgerSummary?.entryCount).toBe(1);

      const claimed = await repos.outbox.claimPendingBatch(new Date(Date.now() + 60_000), 100);
      const walletEvents = claimed.filter((msg) => msg.aggregateId === created.id);
      expect(walletEvents.map((e) => e.eventType).sort()).toEqual([
        'wagering.transaction.processed',
        'wallet.balance.changed',
      ]);
      for (const msg of walletEvents) {
        await repos.outbox.markPublished(msg.id, new Date());
      }
    });

    await expect(
      createWallet.execute({ playerId, currency: 'BRL', initialBalance: '0.00' }),
    ).rejects.toThrow(DuplicateWalletError);
  });

  it('handles concurrent 2x80.00 BRL BETs on 100.00 BRL balance: 1 processed, 1 rejected (INSUFFICIENT_FUNDS), ledger consistent', async () => {
    const createWallet = new CreateWalletUseCase(txRunner, new SystemClock(), idGenerator);
    const processTx = new ProcessWagerTransactionUseCase(txRunner, new SystemClock(), idGenerator);
    const playerId = `player-${randomUUID()}`;

    const wallet = await createWallet.execute({
      playerId,
      currency: 'BRL',
      initialBalance: '100.00',
    });

    const betAExt = `bet-a-${randomUUID()}`;
    const betBExt = `bet-b-${randomUUID()}`;

    const [resA, resB] = await Promise.all([
      processTx.execute({
        providerId: 'prov-race',
        externalTransactionId: betAExt,
        idempotencyKey: `prov-race:${betAExt}`,
        playerId,
        walletId: wallet.id,
        roundId: 'round-race',
        gameId: 'slot-race',
        kind: WagerKind.BET,
        money: { amount: '80.00', currency: 'BRL' },
        correlationId: randomUUID(),
      }),
      processTx.execute({
        providerId: 'prov-race',
        externalTransactionId: betBExt,
        idempotencyKey: `prov-race:${betBExt}`,
        playerId,
        walletId: wallet.id,
        roundId: 'round-race',
        gameId: 'slot-race',
        kind: WagerKind.BET,
        money: { amount: '80.00', currency: 'BRL' },
        correlationId: randomUUID(),
      }),
    ]);

    const outcomes = [resA, resB];
    const processed = outcomes.filter((r) => r.outcome === 'processed');
    const rejected = outcomes.filter((r) => r.outcome === 'rejected');

    expect(processed.length).toBe(1);
    expect(rejected.length).toBe(1);

    if (processed[0]?.outcome === 'processed') {
      expect(processed[0].balance).toEqual({ amount: '20.00', currency: 'BRL' });
    }
    if (rejected[0]?.outcome === 'rejected') {
      expect(rejected[0].failureCode).toBe(FailureCode.INSUFFICIENT_FUNDS);
      expect(rejected[0].balance).toEqual({ amount: '20.00', currency: 'BRL' });
    }

    await txRunner.runInTransaction(async (repos) => {
      const finalWallet = await repos.wallets.findById(wallet.id);
      expect(finalWallet?.balance.amount).toBe('20.00');
      expect(finalWallet?.version).toBe(2);

      const summary = await repos.ledger.sumNetBalanceForWallet(wallet.id);
      expect(summary?.computedBalance).toBe('20.00');
      expect(summary?.entryCount).toBe(2); // OPENING + 1 BET
    });
  });

  it('preserves original balanceAfterSnapshot on idempotent replay and returns conflict on divergent payload', async () => {
    const createWallet = new CreateWalletUseCase(txRunner, new SystemClock(), idGenerator);
    const processTx = new ProcessWagerTransactionUseCase(txRunner, new SystemClock(), idGenerator);
    const playerId = `player-${randomUUID()}`;

    const wallet = await createWallet.execute({
      playerId,
      currency: 'BRL',
      initialBalance: '100.00',
    });

    const betExtId = `bet-${randomUUID()}`;
    const betRes = await processTx.execute({
      providerId: 'prov-replay',
      externalTransactionId: betExtId,
      idempotencyKey: `prov-replay:${betExtId}`,
      playerId,
      walletId: wallet.id,
      roundId: 'round-1',
      gameId: 'slot-1',
      kind: WagerKind.BET,
      money: { amount: '30.00', currency: 'BRL' },
      correlationId: randomUUID(),
    });
    expect(betRes.outcome).toBe('processed');

    // Altera o saldo com um WIN posterior (70.00 -> 120.00)
    const winExtId = `win-${randomUUID()}`;
    const winRes = await processTx.execute({
      providerId: 'prov-replay',
      externalTransactionId: winExtId,
      idempotencyKey: `prov-replay:${winExtId}`,
      playerId,
      walletId: wallet.id,
      roundId: 'round-1',
      gameId: 'slot-1',
      kind: WagerKind.WIN,
      money: { amount: '50.00', currency: 'BRL' },
      referenceExternalTransactionId: betExtId,
      correlationId: randomUUID(),
    });
    expect(winRes.outcome).toBe('processed');

    // Replay do BET deve retornar 70.00 (snapshot original), não 120.00
    const replayRes = await processTx.execute({
      providerId: 'prov-replay',
      externalTransactionId: betExtId,
      idempotencyKey: `prov-replay:${betExtId}`,
      playerId,
      walletId: wallet.id,
      roundId: 'round-1',
      gameId: 'slot-1',
      kind: WagerKind.BET,
      money: { amount: '30.00', currency: 'BRL' },
      correlationId: randomUUID(),
    });
    expect(replayRes.outcome).toBe('replay');
    if (replayRes.outcome === 'replay') {
      expect(replayRes.idempotentReplay).toBe(true);
      expect(replayRes.status).toBe(WagerStatus.PROCESSED);
      expect(replayRes.balance).toEqual({ amount: '70.00', currency: 'BRL' });
    }

    // Payload divergente na mesma chave -> conflict
    const conflictRes = await processTx.execute({
      providerId: 'prov-replay',
      externalTransactionId: betExtId,
      idempotencyKey: `prov-replay:${betExtId}`,
      playerId,
      walletId: wallet.id,
      roundId: 'round-1',
      gameId: 'slot-1',
      kind: WagerKind.BET,
      money: { amount: '31.00', currency: 'BRL' },
      correlationId: randomUUID(),
    });
    expect(conflictRes.outcome).toBe('conflict');
  });

  it('handles out-of-order REFUND -> PENDING_REFERENCE -> ReprocessPendingReference, duplicate reversal, overdraw ROLLBACK, LOSS, and TTL expiration', async () => {
    const clock = new ControllableClock(new Date('2026-11-28T17:00:00.000Z'));
    const createWallet = new CreateWalletUseCase(txRunner, clock, idGenerator);
    const processTx = new ProcessWagerTransactionUseCase(txRunner, clock, idGenerator);
    const reprocess = new ReprocessPendingReferenceUseCase(txRunner, clock, idGenerator);

    const playerId = `player-${randomUUID()}`;
    const wallet = await createWallet.execute({
      playerId,
      currency: 'BRL',
      initialBalance: '100.00',
    });

    const betExtId = `bet-oo-${randomUUID()}`;
    const refund1ExtId = `refund-oo-1-${randomUUID()}`;

    // 1) REFUND chega antes do BET
    const pendingRes = await processTx.execute({
      providerId: 'prov-oo',
      externalTransactionId: refund1ExtId,
      idempotencyKey: `prov-oo:${refund1ExtId}`,
      playerId,
      walletId: wallet.id,
      roundId: 'round-oo',
      gameId: 'slot-1',
      kind: WagerKind.REFUND,
      money: { amount: '40.00', currency: 'BRL' },
      referenceExternalTransactionId: betExtId,
      correlationId: randomUUID(),
    });
    expect(pendingRes.outcome).toBe('pendingReference');

    // 2) BET chega depois (100 -> 60)
    clock.advanceMs(1_000);
    const betRes = await processTx.execute({
      providerId: 'prov-oo',
      externalTransactionId: betExtId,
      idempotencyKey: `prov-oo:${betExtId}`,
      playerId,
      walletId: wallet.id,
      roundId: 'round-oo',
      gameId: 'slot-1',
      kind: WagerKind.BET,
      money: { amount: '40.00', currency: 'BRL' },
      correlationId: randomUUID(),
    });
    expect(betRes.outcome).toBe('processed');

    // 3) Reprocessamento concorrente entre múltiplas instâncias resolve exatamente uma vez (60 -> 100)
    clock.advanceMs(6_000);
    const [worker1, worker2] = await Promise.all([reprocess.execute(), reprocess.execute()]);
    expect(worker1.processed + worker2.processed).toBe(1);

    await txRunner.runInTransaction(async (repos) => {
      const w = await repos.wallets.findById(wallet.id);
      expect(w?.balance.amount).toBe('100.00');
      if (pendingRes.outcome === 'pendingReference' && betRes.outcome === 'processed') {
        const refundTx = await repos.wagerTransactions.findById(pendingRes.transactionId);
        expect(refundTx?.status).toBe(WagerStatus.PROCESSED);
        expect(refundTx?.referenceTransactionId).toBe(betRes.transactionId);
      }
    });

    // 4) Segundo REFUND para o mesmo BET -> REJECTED (ALREADY_REVERSED)
    const refund2ExtId = `refund-dup-${randomUUID()}`;
    const dupRefundRes = await processTx.execute({
      providerId: 'prov-oo',
      externalTransactionId: refund2ExtId,
      idempotencyKey: `prov-oo:${refund2ExtId}`,
      playerId,
      walletId: wallet.id,
      roundId: 'round-oo',
      gameId: 'slot-1',
      kind: WagerKind.REFUND,
      money: { amount: '40.00', currency: 'BRL' },
      referenceExternalTransactionId: betExtId,
      correlationId: randomUUID(),
    });
    expect(dupRefundRes.outcome).toBe('rejected');
    if (dupRefundRes.outcome === 'rejected') {
      expect(dupRefundRes.failureCode).toBe(FailureCode.ALREADY_REVERSED);
    }

    // 5) ROLLBACK de WIN que deixaria saldo negativo -> REVERSAL_WOULD_OVERDRAW
    const winExtId = `win-big-${randomUUID()}`;
    await processTx.execute({
      providerId: 'prov-oo',
      externalTransactionId: winExtId,
      idempotencyKey: `prov-oo:${winExtId}`,
      playerId,
      walletId: wallet.id,
      roundId: 'round-win',
      gameId: 'slot-1',
      kind: WagerKind.WIN,
      money: { amount: '50.00', currency: 'BRL' },
      correlationId: randomUUID(),
    }); // saldo = 150.00

    const spendExtId = `bet-spend-${randomUUID()}`;
    await processTx.execute({
      providerId: 'prov-oo',
      externalTransactionId: spendExtId,
      idempotencyKey: `prov-oo:${spendExtId}`,
      playerId,
      walletId: wallet.id,
      roundId: 'round-spend',
      gameId: 'slot-1',
      kind: WagerKind.BET,
      money: { amount: '120.00', currency: 'BRL' },
      correlationId: randomUUID(),
    }); // saldo = 30.00

    const rollbackWinExtId = `rb-win-${randomUUID()}`;
    const overdrawRes = await processTx.execute({
      providerId: 'prov-oo',
      externalTransactionId: rollbackWinExtId,
      idempotencyKey: `prov-oo:${rollbackWinExtId}`,
      playerId,
      walletId: wallet.id,
      roundId: 'round-win',
      gameId: 'slot-1',
      kind: WagerKind.ROLLBACK,
      money: { amount: '50.00', currency: 'BRL' },
      referenceExternalTransactionId: winExtId,
      correlationId: randomUUID(),
    });
    expect(overdrawRes.outcome).toBe('rejected');
    if (overdrawRes.outcome === 'rejected') {
      expect(overdrawRes.failureCode).toBe(FailureCode.REVERSAL_WOULD_OVERDRAW);
    }

    // 6) LOSS não altera version nem gera ledger nem WalletBalanceChanged
    const versionBeforeLoss = await txRunner.runInTransaction(
      async (repos) => (await repos.wallets.findById(wallet.id))?.version ?? 0,
    );
    const ledgerCountBeforeLoss = await txRunner.runInTransaction(
      async (repos) => (await repos.ledger.sumNetBalanceForWallet(wallet.id))?.entryCount ?? 0,
    );

    const lossExtId = `loss-${randomUUID()}`;
    const lossRes = await processTx.execute({
      providerId: 'prov-oo',
      externalTransactionId: lossExtId,
      idempotencyKey: `prov-oo:${lossExtId}`,
      playerId,
      walletId: wallet.id,
      roundId: 'round-loss',
      gameId: 'slot-1',
      kind: WagerKind.LOSS,
      money: { amount: '0.00', currency: 'BRL' },
      correlationId: randomUUID(),
    });
    expect(lossRes.outcome).toBe('processed');

    await txRunner.runInTransaction(async (repos) => {
      const w = await repos.wallets.findById(wallet.id);
      const summary = await repos.ledger.sumNetBalanceForWallet(wallet.id);
      expect(w?.version).toBe(versionBeforeLoss);
      expect(summary?.entryCount).toBe(ledgerCountBeforeLoss);
    });

    // 7) Expiração por maxAttempts / TTL -> REJECTED (REFERENCE_NOT_FOUND)
    const missingRefTx = await processTx.execute({
      providerId: 'prov-oo',
      externalTransactionId: `rb-never-${randomUUID()}`,
      idempotencyKey: `prov-oo:rb-never-${randomUUID()}`,
      playerId,
      walletId: wallet.id,
      roundId: 'round-missing',
      gameId: 'slot-1',
      kind: WagerKind.ROLLBACK,
      money: { amount: '10.00', currency: 'BRL' },
      referenceExternalTransactionId: `never-arrives-${randomUUID()}`,
      correlationId: randomUUID(),
    });
    expect(missingRefTx.outcome).toBe('pendingReference');

    clock.advanceMs(25 * 60 * 60 * 1_000);
    await reprocess.execute();

    await txRunner.runInTransaction(async (repos) => {
      if (missingRefTx.outcome === 'pendingReference') {
        const tx = await repos.wagerTransactions.findById(missingRefTx.transactionId);
        expect(tx?.status).toBe(WagerStatus.REJECTED);
        expect(tx?.failureCode).toBe(FailureCode.REFERENCE_NOT_FOUND);
      }
    });
  });
});
