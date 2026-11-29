export abstract class ApplicationError extends Error {
  public readonly code: string;

  protected constructor(message: string, code: string) {
    super(message);
    this.name = new.target.name;
    this.code = code;
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

export class DuplicateWalletError extends ApplicationError {
  public constructor(playerId: string, currency: string) {
    super(
      `Wallet already exists for player ${playerId} and currency ${currency}`,
      'WALLET_ALREADY_EXISTS',
    );
  }
}

export class IdempotencyConflictError extends ApplicationError {
  public constructor(message: string) {
    super(message, 'IDEMPOTENCY_CONFLICT');
  }
}

export class ResourceNotFoundError extends ApplicationError {
  public constructor(resource: string, identifier: string) {
    super(`${resource} not found: ${identifier}`, 'RESOURCE_NOT_FOUND');
  }
}

export class TransientInfrastructureError extends ApplicationError {
  public constructor(message: string) {
    super(message, 'TRANSIENT_INFRASTRUCTURE_ERROR');
  }
}

export class InvalidInputError extends ApplicationError {
  public constructor(message: string) {
    super(message, 'INVALID_INPUT');
  }
}
