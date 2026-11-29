import {
  Body,
  Controller,
  Get,
  HttpCode,
  HttpStatus,
  Inject,
  Param,
  Post,
  Query,
  Req,
} from '@nestjs/common';
import type {
  WalletLedgerPageDto,
  WalletReconciliationDto,
  WalletSummaryDto,
} from '../../../application/dtos/wallet.dto';
import { CreateWalletUseCase } from '../../../application/use-cases/create-wallet.use-case';
import { GetWalletLedgerUseCase } from '../../../application/use-cases/get-wallet-ledger.use-case';
import { GetWalletUseCase } from '../../../application/use-cases/get-wallet.use-case';
import { ReconcileWalletUseCase } from '../../../application/use-cases/reconcile-wallet.use-case';
import {
  CreateWalletValidationPipe,
  LedgerQueryValidationPipe,
  UuidParamPipe,
  type ValidatedCreateWalletBody,
  type ValidatedLedgerQuery,
} from '../dtos/http-contracts';
import {
  type HttpRequestWithContext,
  resolveRequestCorrelationId,
} from '../middleware/correlation-id.middleware';

@Controller('wallets')
export class WalletsController {
  public constructor(
    @Inject(CreateWalletUseCase)
    private readonly createWalletUseCase: CreateWalletUseCase,
    @Inject(GetWalletUseCase)
    private readonly getWalletUseCase: GetWalletUseCase,
    @Inject(GetWalletLedgerUseCase)
    private readonly getWalletLedgerUseCase: GetWalletLedgerUseCase,
    @Inject(ReconcileWalletUseCase)
    private readonly reconcileWalletUseCase: ReconcileWalletUseCase,
  ) {}

  @Post()
  @HttpCode(HttpStatus.CREATED)
  public async createWallet(
    @Body(new CreateWalletValidationPipe()) body: ValidatedCreateWalletBody,
    @Req() req: HttpRequestWithContext,
  ): Promise<WalletSummaryDto> {
    const correlationId = resolveRequestCorrelationId(req);
    return this.createWalletUseCase.execute({
      playerId: body.playerId,
      currency: body.currency,
      ...(body.initialBalance !== undefined ? { initialBalance: body.initialBalance } : {}),
      correlationId,
    });
  }

  @Get(':walletId')
  public async getWallet(
    @Param('walletId', new UuidParamPipe('walletId')) walletId: string,
  ): Promise<WalletSummaryDto> {
    return this.getWalletUseCase.execute(walletId);
  }

  @Get(':walletId/ledger')
  public async getWalletLedger(
    @Param('walletId', new UuidParamPipe('walletId')) walletId: string,
    @Query(new LedgerQueryValidationPipe()) query: ValidatedLedgerQuery,
  ): Promise<WalletLedgerPageDto> {
    return this.getWalletLedgerUseCase.execute({
      walletId,
      cursor: query.cursor,
      limit: query.limit,
    });
  }

  @Post(':walletId/reconciliation')
  @HttpCode(HttpStatus.OK)
  public async reconcileWallet(
    @Param('walletId', new UuidParamPipe('walletId')) walletId: string,
    @Req() req: HttpRequestWithContext,
  ): Promise<WalletReconciliationDto> {
    const correlationId = resolveRequestCorrelationId(req);
    const result = await this.reconcileWalletUseCase.execute({ walletId });

    if (!result.consistent) {
      console.error(
        JSON.stringify({
          level: 'error',
          event: 'wallet.reconciliation.divergence',
          correlationId,
          walletId: result.walletId,
          storedBalance: result.storedBalance,
          calculatedBalance: result.calculatedBalance,
          difference: result.difference,
          checkedEntries: result.checkedEntries,
          timestamp: new Date().toISOString(),
        }),
      );
    }

    return result;
  }
}
