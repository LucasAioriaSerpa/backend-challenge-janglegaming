import { LockMode } from '@mikro-orm/core';
import type { EntityManager } from '@mikro-orm/postgresql';
import { DuplicateWalletError } from '../../../../application/errors/application-errors';
import type { WalletRepository } from '../../../../application/ports/wallet.repository';
import type { Wallet } from '../../../../domain/wallet/wallet';
import { WalletMapper } from '../mappers/wallet.mapper';
import { isUniqueViolation } from '../pg-error';
import { WalletSchema } from '../schemas/wallet.schema';

export class MikroOrmWalletRepository implements WalletRepository {
  public constructor(private readonly em: EntityManager) {}

  public async insert(wallet: Wallet): Promise<void> {
    try {
      await this.em.insert(WalletSchema, WalletMapper.toOrmRecord(wallet));
    } catch (error: unknown) {
      if (isUniqueViolation(error, 'uq_wallets_player_currency')) {
        throw new DuplicateWalletError(wallet.playerId, wallet.currency);
      }
      throw error;
    }
  }

  public async findById(id: string): Promise<Wallet | null> {
    const row = await this.em.findOne(WalletSchema, { id });
    return row ? WalletMapper.toDomain(row) : null;
  }

  public async findByIdForUpdate(id: string): Promise<Wallet | null> {
    const row = await this.em.findOne(
      WalletSchema,
      { id },
      { lockMode: LockMode.PESSIMISTIC_WRITE },
    );
    return row ? WalletMapper.toDomain(row) : null;
  }

  public async findByPlayerAndCurrency(
    playerId: string,
    currency: string,
  ): Promise<Wallet | null> {
    const row = await this.em.findOne(WalletSchema, {
      player_id: playerId,
      currency,
    });
    return row ? WalletMapper.toDomain(row) : null;
  }

  public async save(wallet: Wallet): Promise<void> {
    await this.em.nativeUpdate(
      WalletSchema,
      { id: wallet.id },
      {
        balance: wallet.balance.amount,
        version: wallet.version,
        updated_at: wallet.updatedAt,
      },
    );
  }
}
