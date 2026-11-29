import type { GetWalletLedgerCommand, WalletLedgerPageDto } from '../dtos/wallet.dto';
import { InvalidInputError, ResourceNotFoundError } from '../errors/application-errors';
import type { LedgerCursor } from '../ports/ledger.repository';
import type { TransactionRunner } from '../ports/transaction-runner.port';

const DEFAULT_LEDGER_PAGE_LIMIT = 50;
const MAX_LEDGER_PAGE_LIMIT = 100;
const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const BASE64URL_REGEX = /^[A-Za-z0-9_-]+$/;

interface EncodedCursorPayload {
  readonly c: unknown;
  readonly i: unknown;
}

function encodeOpaqueCursor(cursor: LedgerCursor): string {
  const payload = JSON.stringify({
    c: cursor.createdAt.toISOString(),
    i: cursor.id,
  });
  return Buffer.from(payload, 'utf8').toString('base64url');
}

function decodeOpaqueCursor(rawCursor: string): LedgerCursor {
  if (!rawCursor || !BASE64URL_REGEX.test(rawCursor)) {
    throw new InvalidInputError('Invalid ledger pagination cursor format');
  }

  let parsed: unknown;
  try {
    const decodedJson = Buffer.from(rawCursor, 'base64url').toString('utf8');
    parsed = JSON.parse(decodedJson) as unknown;
  } catch {
    throw new InvalidInputError('Invalid ledger pagination cursor encoding');
  }

  if (typeof parsed !== 'object' || parsed === null) {
    throw new InvalidInputError('Invalid ledger pagination cursor payload');
  }

  const candidate = parsed as EncodedCursorPayload;
  if (typeof candidate.c !== 'string' || typeof candidate.i !== 'string') {
    throw new InvalidInputError('Invalid ledger pagination cursor fields');
  }

  const createdAt = new Date(candidate.c);
  if (Number.isNaN(createdAt.getTime()) || !UUID_REGEX.test(candidate.i)) {
    throw new InvalidInputError('Invalid ledger pagination cursor values');
  }

  return {
    createdAt,
    id: candidate.i,
  };
}

export class GetWalletLedgerUseCase {
  public constructor(private readonly transactionRunner: TransactionRunner) {}

  public async execute(command: GetWalletLedgerCommand): Promise<WalletLedgerPageDto> {
    const limit = command.limit ?? DEFAULT_LEDGER_PAGE_LIMIT;
    if (!Number.isInteger(limit) || limit < 1 || limit > MAX_LEDGER_PAGE_LIMIT) {
      throw new InvalidInputError(
        `Ledger query limit must be an integer between 1 and ${MAX_LEDGER_PAGE_LIMIT}`,
      );
    }

    const decodedCursor =
      command.cursor !== undefined ? decodeOpaqueCursor(command.cursor) : undefined;

    const result = await this.transactionRunner.runInTransaction(async (repos) => {
      const wallet = await repos.wallets.findById(command.walletId);
      if (!wallet) {
        throw new ResourceNotFoundError('Wallet', command.walletId);
      }

      return repos.ledger.findByWalletIdPaginated({
        walletId: command.walletId,
        cursor: decodedCursor,
        limit,
      });
    });

    const nextCursor = result.nextCursor ? encodeOpaqueCursor(result.nextCursor) : null;

    return {
      walletId: command.walletId,
      entries: result.entries.map((entry) => ({
        id: entry.id,
        walletId: entry.walletId,
        transactionId: entry.transactionId,
        direction: entry.direction,
        money: entry.money.toJSON(),
        balanceBefore: entry.balanceBefore.toJSON(),
        balanceAfter: entry.balanceAfter.toJSON(),
        createdAt: entry.createdAt.toISOString(),
      })),
      nextCursor,
      hasMore: nextCursor !== null,
    };
  }
}
