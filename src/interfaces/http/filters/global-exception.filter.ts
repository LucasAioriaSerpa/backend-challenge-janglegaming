import {
  type ArgumentsHost,
  Catch,
  type ExceptionFilter,
  HttpException,
  HttpStatus,
  Inject,
  Optional,
} from '@nestjs/common';
import {
  DuplicateWalletError,
  IdempotencyConflictError,
  InvalidInputError,
  ResourceNotFoundError,
  TransientInfrastructureError,
} from '../../../application/errors/application-errors';
import {
  BusinessRuleViolationError,
  CurrencyMismatchError,
  InsufficientFundsError,
  InvalidMoneyError,
  InvalidTransactionOperationError,
  InvalidWalletOperationError,
} from '../../../domain/shared/domain-error';
import type { FailureCode } from '../../../domain/shared/failure-code';
import { DI_TOKENS } from '../../../infrastructure/config/di-tokens';
import type { StructuredLoggerService } from '../../../infrastructure/observability/structured-logger.service';
import {
  type HttpRequestWithContext,
  type HttpResponseLike,
  resolveRequestCorrelationId,
} from '../middleware/correlation-id.middleware';

export interface HttpErrorResponse {
  readonly code: string;
  readonly message: string;
  readonly failureCode?: FailureCode | undefined;
  readonly details?: readonly string[] | undefined;
  readonly correlationId: string;
  readonly path: string;
  readonly timestamp: string;
}

@Catch()
export class GlobalExceptionFilter implements ExceptionFilter {
  public constructor(
    @Optional()
    @Inject(DI_TOKENS.LOGGER)
    private readonly logger?: StructuredLoggerService,
  ) {}

  public catch(exception: unknown, host: ArgumentsHost): void {
    const http = host.switchToHttp();
    const request = http.getRequest<HttpRequestWithContext>();
    const response = http.getResponse<HttpResponseLike>();

    const correlationId = resolveRequestCorrelationId(request);
    const path = request?.originalUrl ?? request?.url ?? '/';
    const timestamp = new Date().toISOString();

    const mapped = this.mapException(exception);

    if (mapped.status >= 500) {
      if (this.logger) {
        this.logger.error('http.unhandled_exception', {
          correlationId,
          path,
          status: mapped.status,
          code: mapped.code,
          errorMessage: exception instanceof Error ? exception.message : String(exception),
        });
      } else {
        console.error(
          JSON.stringify({
            level: 'error',
            event: 'http.unhandled_exception',
            correlationId,
            path,
            status: mapped.status,
            code: mapped.code,
            errorMessage: exception instanceof Error ? exception.message : String(exception),
            timestamp,
          }),
        );
      }
    }

    const body: HttpErrorResponse = {
      code: mapped.code,
      message: mapped.message,
      ...(mapped.failureCode !== undefined ? { failureCode: mapped.failureCode } : {}),
      ...(mapped.details !== undefined ? { details: mapped.details } : {}),
      correlationId,
      path,
      timestamp,
    };

    response.setHeader('X-Correlation-Id', correlationId);
    response.status(mapped.status).json(body);
  }

  private mapException(exception: unknown): {
    readonly status: number;
    readonly code: string;
    readonly message: string;
    readonly failureCode?: FailureCode | undefined;
    readonly details?: readonly string[] | undefined;
  } {
    if (
      exception instanceof InvalidMoneyError ||
      exception instanceof InvalidTransactionOperationError ||
      exception instanceof InvalidWalletOperationError ||
      exception instanceof InvalidInputError
    ) {
      return {
        status: HttpStatus.BAD_REQUEST,
        code: exception.code,
        message: exception.message,
      };
    }

    if (exception instanceof ResourceNotFoundError) {
      return {
        status: HttpStatus.NOT_FOUND,
        code: exception.code,
        message: exception.message,
      };
    }

    if (
      exception instanceof DuplicateWalletError ||
      exception instanceof IdempotencyConflictError
    ) {
      return {
        status: HttpStatus.CONFLICT,
        code: exception.code,
        message: exception.message,
      };
    }

    if (
      exception instanceof BusinessRuleViolationError ||
      exception instanceof InsufficientFundsError ||
      exception instanceof CurrencyMismatchError
    ) {
      return {
        status: HttpStatus.UNPROCESSABLE_ENTITY,
        code: exception.code,
        message: exception.message,
        failureCode: exception.failureCode,
      };
    }

    if (exception instanceof TransientInfrastructureError) {
      return {
        status: HttpStatus.SERVICE_UNAVAILABLE,
        code: exception.code,
        message: exception.message,
      };
    }

    if (exception instanceof HttpException) {
      const status = exception.getStatus();
      const rawResponse = exception.getResponse();

      if (typeof rawResponse === 'object' && rawResponse !== null) {
        const record = rawResponse as Record<string, unknown>;
        const code = typeof record.code === 'string' ? record.code : this.defaultCodeForStatus(status);
        const rawMessage = record.message;
        const message = Array.isArray(rawMessage)
          ? 'Request validation failed'
          : typeof rawMessage === 'string'
            ? rawMessage
            : exception.message;
        const details = Array.isArray(rawMessage)
          ? rawMessage.filter((item): item is string => typeof item === 'string')
          : Array.isArray(record.details)
            ? record.details.filter((item): item is string => typeof item === 'string')
            : undefined;

        return {
          status,
          code,
          message,
          details,
        };
      }

      return {
        status,
        code: this.defaultCodeForStatus(status),
        message: typeof rawResponse === 'string' ? rawResponse : exception.message,
      };
    }

    return {
      status: HttpStatus.INTERNAL_SERVER_ERROR,
      code: 'INTERNAL_SERVER_ERROR',
      message: 'An unexpected internal error occurred',
    };
  }

  private defaultCodeForStatus(status: number): string {
    switch (status) {
      case HttpStatus.BAD_REQUEST:
        return 'VALIDATION_ERROR';
      case HttpStatus.UNAUTHORIZED:
        return 'UNAUTHORIZED';
      case HttpStatus.FORBIDDEN:
        return 'FORBIDDEN';
      case HttpStatus.NOT_FOUND:
        return 'NOT_FOUND';
      case HttpStatus.CONFLICT:
        return 'CONFLICT';
      case HttpStatus.UNPROCESSABLE_ENTITY:
        return 'BUSINESS_RULE_VIOLATION';
      case HttpStatus.SERVICE_UNAVAILABLE:
        return 'SERVICE_UNAVAILABLE';
      default:
        return 'HTTP_ERROR';
    }
  }
}
