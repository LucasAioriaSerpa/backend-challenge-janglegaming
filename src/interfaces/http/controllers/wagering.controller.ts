import {
  Body,
  Controller,
  Get,
  Headers,
  HttpStatus,
  Inject,
  Param,
  Post,
  Req,
  Res,
} from '@nestjs/common';
import type { WagerTransactionDto } from '../../../application/dtos/wager-transaction.dto';
import { InvalidInputError } from '../../../application/errors/application-errors';
import { GetWagerTransactionUseCase } from '../../../application/use-cases/get-wager-transaction.use-case';
import { ProcessWagerTransactionUseCase } from '../../../application/use-cases/process-wager-transaction.use-case';
import { WagerStatus } from '../../../domain/wagering/wager-status';
import {
  NonEmptyStringParamPipe,
  SubmitWagerTransactionValidationPipe,
  UuidParamPipe,
  type ValidatedSubmitWagerTransactionBody,
} from '../dtos/http-contracts';
import {
  type HttpRequestWithContext,
  type HttpResponseLike,
  resolveRequestCorrelationId,
} from '../middleware/correlation-id.middleware';

@Controller()
export class WageringController {
  public constructor(
    @Inject(ProcessWagerTransactionUseCase)
    private readonly processWagerTransactionUseCase: ProcessWagerTransactionUseCase,
    @Inject(GetWagerTransactionUseCase)
    private readonly getWagerTransactionUseCase: GetWagerTransactionUseCase,
  ) {}

  @Post('wagering/transactions')
  public async submitTransaction(
    @Headers('idempotency-key') rawIdempotencyKey: string | string[] | undefined,
    @Body(new SubmitWagerTransactionValidationPipe())
    body: ValidatedSubmitWagerTransactionBody,
    @Req() req: HttpRequestWithContext,
    @Res({ passthrough: true }) res: HttpResponseLike,
  ): Promise<Record<string, unknown>> {
    const headerValue = Array.isArray(rawIdempotencyKey)
      ? rawIdempotencyKey[0]
      : rawIdempotencyKey;

    if (typeof headerValue !== 'string' || headerValue.trim().length === 0) {
      throw new InvalidInputError('Header Idempotency-Key is required and must be non-empty');
    }

    const idempotencyKey = headerValue.trim();
    if (idempotencyKey.length > 255) {
      throw new InvalidInputError('Header Idempotency-Key must not exceed 255 characters');
    }

    const correlationId = resolveRequestCorrelationId(req);

    const result = await this.processWagerTransactionUseCase.execute({
      providerId: body.providerId,
      externalTransactionId: body.externalTransactionId,
      idempotencyKey,
      playerId: body.playerId,
      walletId: body.walletId,
      roundId: body.roundId,
      gameId: body.gameId,
      kind: body.kind,
      money: body.money,
      referenceExternalTransactionId: body.referenceExternalTransactionId,
      correlationId,
    });

    switch (result.outcome) {
      case 'processed':
        res.status(HttpStatus.OK);
        return {
          transactionId: result.transactionId,
          status: result.status,
          balance: result.balance,
          referenceTransactionId: result.referenceTransactionId,
          idempotentReplay: result.idempotentReplay,
        };

      case 'pendingReference':
        res.status(HttpStatus.ACCEPTED);
        return {
          transactionId: result.transactionId,
          status: result.status,
          referenceExternalTransactionId: result.referenceExternalTransactionId,
          idempotentReplay: result.idempotentReplay,
        };

      case 'rejected':
        res.status(HttpStatus.UNPROCESSABLE_ENTITY);
        return {
          transactionId: result.transactionId,
          status: result.status,
          failureCode: result.failureCode,
          balance: result.balance,
          referenceTransactionId: result.referenceTransactionId,
          idempotentReplay: result.idempotentReplay,
        };

      case 'conflict':
        res.status(HttpStatus.CONFLICT);
        return {
          code: 'IDEMPOTENCY_CONFLICT',
          existingTransactionId: result.existingTransactionId,
          idempotencyKey: result.idempotencyKey,
          message: result.message,
          correlationId,
        };

      case 'replay': {
        res.status(this.statusCodeForReplayStatus(result.status));
        return {
          transactionId: result.transactionId,
          status: result.status,
          balance: result.balance,
          ...(result.failureCode !== null ? { failureCode: result.failureCode } : {}),
          referenceTransactionId: result.referenceTransactionId,
          idempotentReplay: result.idempotentReplay,
        };
      }
    }
  }

  @Get('wagering/transactions/:transactionId')
  public async getById(
    @Param('transactionId', new UuidParamPipe('transactionId')) transactionId: string,
  ): Promise<WagerTransactionDto> {
    return this.getWagerTransactionUseCase.execute({
      by: 'id',
      transactionId,
    });
  }

  @Get('providers/:providerId/wagering/transactions/:externalTransactionId')
  public async getByProviderExternalId(
    @Param('providerId', new NonEmptyStringParamPipe('providerId')) providerId: string,
    @Param('externalTransactionId', new NonEmptyStringParamPipe('externalTransactionId'))
    externalTransactionId: string,
  ): Promise<WagerTransactionDto> {
    return this.getWagerTransactionUseCase.execute({
      by: 'providerExternalId',
      providerId,
      externalTransactionId,
    });
  }

  private statusCodeForReplayStatus(status: WagerStatus): number {
    switch (status) {
      case WagerStatus.PROCESSED:
        return HttpStatus.OK;
      case WagerStatus.PENDING_REFERENCE:
      case WagerStatus.PENDING:
        return HttpStatus.ACCEPTED;
      case WagerStatus.REJECTED:
        return HttpStatus.UNPROCESSABLE_ENTITY;
      case WagerStatus.FAILED:
        return HttpStatus.INTERNAL_SERVER_ERROR;
    }
  }
}
