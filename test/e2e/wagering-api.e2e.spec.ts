import { afterAll, beforeAll, describe, expect, it } from 'bun:test';
import { randomUUID } from 'node:crypto';
import type { INestApplication } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule } from '../../src/app.module';
import { FailureCode } from '../../src/domain/shared/failure-code';

describe('Distributed Wagering Processor HTTP API E2E (PostgreSQL + LocalStack)', () => {
  let app: INestApplication;
  let baseUrl: string;

  beforeAll(async () => {
    app = await NestFactory.create(AppModule, { logger: ['error', 'warn'] });
    app.enableShutdownHooks();
    await app.listen(0, '127.0.0.1');
    baseUrl = await app.getUrl();
  }, 30_000);

  afterAll(async () => {
    await (app as INestApplication | undefined)?.close();
  }, 30_000);

  it('GET /health/live and /health/ready confirm Postgres and SQS reachability', async () => {
    const liveRes = await fetch(`${baseUrl}/health/live`);
    expect(liveRes.status).toBe(200);
    expect(liveRes.headers.get('x-correlation-id')).toBeTruthy();

    const readyRes = await fetch(`${baseUrl}/health/ready`, {
      headers: { 'X-Correlation-Id': `e2e-ready-${randomUUID()}` },
    });
    expect(readyRes.status).toBe(200);
    const readyBody = (await readyRes.json()) as {
      status: string;
      checks: { postgres: { status: string }; sqs: { status: string } };
    };
    expect(readyBody.status).toBe('ready');
    expect(readyBody.checks.postgres.status).toBe('up');
    expect(readyBody.checks.sqs.status).toBe('up');
  });

  it('executes full HTTP flow: create wallet (OPENING), concurrent 2x80 BETs over 100, idempotent replay, conflict, cursor pagination, and reconciliation', async () => {
    const playerId = `player-e2e-${randomUUID()}`;
    const createRes = await fetch(`${baseUrl}/wallets`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Correlation-Id': `e2e-create-${randomUUID()}`,
      },
      body: JSON.stringify({
        playerId,
        initialBalance: { amount: '100.00', currency: 'BRL' },
      }),
    });
    expect(createRes.status).toBe(201);
    const createdWallet = (await createRes.json()) as {
      id: string;
      playerId: string;
      balance: { amount: string; currency: string };
      version: number;
    };
    expect(createdWallet.balance).toEqual({ amount: '100.00', currency: 'BRL' });

    // 2 apostas concorrentes de 80.00 BRL sobre saldo de 100.00 BRL via HTTP real
    const extA = `e2e-bet-a-${randomUUID()}`;
    const extB = `e2e-bet-b-${randomUUID()}`;

    const [betResA, betResB] = await Promise.all([
      fetch(`${baseUrl}/wagering/transactions`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Idempotency-Key': `prov-e2e:${extA}`,
        },
        body: JSON.stringify({
          providerId: 'prov-e2e',
          externalTransactionId: extA,
          playerId,
          walletId: createdWallet.id,
          roundId: 'round-e2e-race',
          gameId: 'fortune-chimp',
          kind: 'BET',
          money: { amount: '80.00', currency: 'BRL' },
        }),
      }),
      fetch(`${baseUrl}/wagering/transactions`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Idempotency-Key': `prov-e2e:${extB}`,
        },
        body: JSON.stringify({
          providerId: 'prov-e2e',
          externalTransactionId: extB,
          playerId,
          walletId: createdWallet.id,
          roundId: 'round-e2e-race',
          gameId: 'fortune-chimp',
          kind: 'BET',
          money: { amount: '80.00', currency: 'BRL' },
        }),
      }),
    ]);

    const statuses = [betResA.status, betResB.status].sort();
    expect(statuses).toEqual([200, 422]);

    const bodyA = (await betResA.json()) as {
      transactionId: string;
      status: string;
      failureCode?: string;
      balance: { amount: string; currency: string };
    };
    const bodyB = (await betResB.json()) as {
      transactionId: string;
      status: string;
      failureCode?: string;
      balance: { amount: string; currency: string };
    };

    const winner = betResA.status === 200 ? { ext: extA, body: bodyA } : { ext: extB, body: bodyB };
    const loser = betResA.status === 422 ? { ext: extA, body: bodyA } : { ext: extB, body: bodyB };

    expect(winner.body.status).toBe('PROCESSED');
    expect(winner.body.balance).toEqual({ amount: '20.00', currency: 'BRL' });
    expect(loser.body.status).toBe('REJECTED');
    expect(loser.body.failureCode).toBe(FailureCode.INSUFFICIENT_FUNDS);

    // WIN posterior aumenta saldo para 45.00 BRL
    const winExt = `e2e-win-${randomUUID()}`;
    const winRes = await fetch(`${baseUrl}/wagering/transactions`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': `prov-e2e:${winExt}`,
      },
      body: JSON.stringify({
        providerId: 'prov-e2e',
        externalTransactionId: winExt,
        playerId,
        walletId: createdWallet.id,
        roundId: 'round-e2e-race',
        gameId: 'fortune-chimp',
        kind: 'WIN',
        money: { amount: '25.00', currency: 'BRL' },
        referenceExternalTransactionId: winner.ext,
      }),
    });
    expect(winRes.status).toBe(200);

    // Replay da aposta vencedora DEVE retornar o saldo original (20.00 BRL)
    const replayRes = await fetch(`${baseUrl}/wagering/transactions`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': `prov-e2e:${winner.ext}`,
      },
      body: JSON.stringify({
        providerId: 'prov-e2e',
        externalTransactionId: winner.ext,
        playerId,
        walletId: createdWallet.id,
        roundId: 'round-e2e-race',
        gameId: 'fortune-chimp',
        kind: 'BET',
        money: { amount: '80.00', currency: 'BRL' },
      }),
    });
    expect(replayRes.status).toBe(200);
    const replayBody = (await replayRes.json()) as {
      idempotentReplay: boolean;
      balance: { amount: string; currency: string };
    };
    expect(replayBody.idempotentReplay).toBe(true);
    expect(replayBody.balance).toEqual({ amount: '20.00', currency: 'BRL' });

    // Conflito com mesma Idempotency-Key e payload divergente -> 409
    const conflictRes = await fetch(`${baseUrl}/wagering/transactions`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': `prov-e2e:${winner.ext}`,
      },
      body: JSON.stringify({
        providerId: 'prov-e2e',
        externalTransactionId: winner.ext,
        playerId,
        walletId: createdWallet.id,
        roundId: 'round-e2e-race',
        gameId: 'fortune-chimp',
        kind: 'BET',
        money: { amount: '81.00', currency: 'BRL' },
      }),
    });
    expect(conflictRes.status).toBe(409);

    // Paginação por cursor opaco (OPENING + BET + WIN = 3 entradas)
    const ledgerPage1Res = await fetch(
      `${baseUrl}/wallets/${createdWallet.id}/ledger?limit=2`,
    );
    expect(ledgerPage1Res.status).toBe(200);
    const ledgerPage1 = (await ledgerPage1Res.json()) as {
      entries: Array<{ id: string }>;
      nextCursor: string | null;
      hasMore: boolean;
    };
    expect(ledgerPage1.entries.length).toBe(2);
    expect(ledgerPage1.hasMore).toBe(true);
    expect(ledgerPage1.nextCursor).not.toBeNull();

    const ledgerPage2Res = await fetch(
      `${baseUrl}/wallets/${createdWallet.id}/ledger?limit=2&cursor=${encodeURIComponent(ledgerPage1.nextCursor!)}`,
    );
    expect(ledgerPage2Res.status).toBe(200);
    const ledgerPage2 = (await ledgerPage2Res.json()) as {
      entries: Array<{ id: string }>;
      nextCursor: string | null;
      hasMore: boolean;
    };
    expect(ledgerPage2.entries.length).toBe(1);
    expect(ledgerPage2.hasMore).toBe(false);

    // Consultas de transação
    const txByIdRes = await fetch(
      `${baseUrl}/wagering/transactions/${winner.body.transactionId}`,
    );
    expect(txByIdRes.status).toBe(200);

    const txByExtRes = await fetch(
      `${baseUrl}/providers/prov-e2e/wagering/transactions/${winner.ext}`,
    );
    expect(txByExtRes.status).toBe(200);

    // Reconciliação final: saldo 45.00 === ledger (100 - 80 + 25 = 45.00)
    const reconcileRes = await fetch(
      `${baseUrl}/wallets/${createdWallet.id}/reconciliation`,
      { method: 'POST' },
    );
    expect(reconcileRes.status).toBe(200);
    const reconcileBody = (await reconcileRes.json()) as {
      consistent: boolean;
      storedBalance: { amount: string; currency: string };
      calculatedBalance: { amount: string; currency: string };
      difference: { amount: string; currency: string };
      checkedEntries: number;
    };
    expect(reconcileBody.consistent).toBe(true);
    expect(reconcileBody.storedBalance).toEqual({ amount: '45.00', currency: 'BRL' });
    expect(reconcileBody.calculatedBalance).toEqual({ amount: '45.00', currency: 'BRL' });
    expect(reconcileBody.difference).toEqual({ amount: '0.00', currency: 'BRL' });
    expect(reconcileBody.checkedEntries).toBe(3);
  }, 30_000);
});
