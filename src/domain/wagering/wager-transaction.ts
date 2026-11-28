import {
  BusinessRuleViolationError,
  InvalidTransactionOperationError,
  InvalidTransactionStateError,
} from '../shared/domain-error';
import { FailureCode } from '../shared/failure-code';
import type { Money } from '../shared/money';
import { LedgerDirection } from '../wallet/ledger-direction';
import { WagerKind } from './wager-kind';
import { WagerStatus } from './wager-status';

/**
 * Máquina de estados da WagerTransaction:
 *
 *   PENDING ──────────────┬──► PROCESSED          (terminal)
 *                         ├──► REJECTED           (terminal)
 *                         ├──► PENDING_REFERENCE  (aguardando referência via worker)
 *                         └──► FAILED             (terminal - erro permanente)
 *
 *   PENDING_REFERENCE ────┬──► PROCESSED          (terminal)
 *                         ├──► REJECTED           (terminal - regra ou TTL/tentativas esgotados)
 *                         └──► FAILED             (terminal - erro permanente)
 *
 * Qualquer transição partindo de um estado terminal (PROCESSED, REJECTED, FAILED)
 * lança InvalidTransactionStateError.
 */
const ALLOWED_TRANSITIONS: Readonly<Record<WagerStatus, ReadonlySet<WagerStatus>>> = {
  [WagerStatus.PENDING]: new Set([
    WagerStatus.PROCESSED,
    WagerStatus.REJECTED,
    WagerStatus.PENDING_REFERENCE,
    WagerStatus.FAILED,
  ]),
  [WagerStatus.PENDING_REFERENCE]: new Set([
    WagerStatus.PROCESSED,
    WagerStatus.REJECTED,
    WagerStatus.FAILED,
  ]),
  [WagerStatus.PROCESSED]: new Set(),
  [WagerStatus.REJECTED]: new Set(),
  [WagerStatus.FAILED]: new Set(),
};

const TERMINAL_STATUSES = new Set<WagerStatus>([
  WagerStatus.PROCESSED,
  WagerStatus.REJECTED,
  WagerStatus.FAILED,
]);

export interface CreateWagerTransactionProps {
  readonly id: string;
  readonly providerId: string;
  readonly externalTransactionId: string;
  readonly idempotencyKey: string;
  readonly payloadHash: string;
  readonly walletId: string;
  readonly playerId: string;
  readonly roundId: string;
  readonly gameId: string;
  readonly kind: WagerKind;
  readonly money: Money;
  readonly referenceExternalTransactionId?: string | null | undefined;
  readonly now: Date;
}

export interface CreateOpeningTransactionProps {
  readonly id: string;
  readonly payloadHash: string;
  readonly walletId: string;
  readonly playerId: string;
  readonly money: Money;
  readonly now: Date;
}

export interface RehydrateWagerTransactionProps {
  readonly id: string;
  readonly providerId: string;
  readonly externalTransactionId: string;
  readonly idempotencyKey: string;
  readonly payloadHash: string;
  readonly walletId: string;
  readonly playerId: string;
  readonly roundId: string;
  readonly gameId: string;
  readonly kind: WagerKind;
  readonly status: WagerStatus;
  readonly money: Money;
  readonly referenceExternalTransactionId: string | null;
  readonly referenceTransactionId: string | null;
  readonly failureCode: FailureCode | null;
  readonly balanceAfterSnapshot: Money | null;
  readonly attempts: number;
  readonly nextAttemptAt: Date | null;
  readonly expiresAt: Date | null;
  readonly createdAt: Date;
  readonly processedAt: Date | null;
}

export class WagerTransaction {
  private readonly _id: string;
  private readonly _providerId: string;
  private readonly _externalTransactionId: string;
  private readonly _idempotencyKey: string;
  private readonly _payloadHash: string;
  private readonly _walletId: string;
  private readonly _playerId: string;
  private readonly _roundId: string;
  private readonly _gameId: string;
  private readonly _kind: WagerKind;
  private _status: WagerStatus;
  private readonly _money: Money;
  private readonly _referenceExternalTransactionId: string | null;
  private _referenceTransactionId: string | null;
  private _failureCode: FailureCode | null;
  private _balanceAfterSnapshot: Money | null;
  private _attempts: number;
  private _nextAttemptAt: Date | null;
  private _expiresAt: Date | null;
  private readonly _createdAt: Date;
  private _processedAt: Date | null;

  private constructor(props: RehydrateWagerTransactionProps) {
    this._id = props.id;
    this._providerId = props.providerId;
    this._externalTransactionId = props.externalTransactionId;
    this._idempotencyKey = props.idempotencyKey;
    this._payloadHash = props.payloadHash;
    this._walletId = props.walletId;
    this._playerId = props.playerId;
    this._roundId = props.roundId;
    this._gameId = props.gameId;
    this._kind = props.kind;
    this._status = props.status;
    this._money = props.money;
    this._referenceExternalTransactionId = props.referenceExternalTransactionId;
    this._referenceTransactionId = props.referenceTransactionId;
    this._failureCode = props.failureCode;
    this._balanceAfterSnapshot = props.balanceAfterSnapshot;
    this._attempts = props.attempts;
    this._nextAttemptAt = props.nextAttemptAt ? new Date(props.nextAttemptAt.getTime()) : null;
    this._expiresAt = props.expiresAt ? new Date(props.expiresAt.getTime()) : null;
    this._createdAt = new Date(props.createdAt.getTime());
    this._processedAt = props.processedAt ? new Date(props.processedAt.getTime()) : null;
  }

  public static create(props: CreateWagerTransactionProps): WagerTransaction {
    if (props.kind === WagerKind.OPENING) {
      throw new InvalidTransactionOperationError(
        'OPENING transactions are internal and cannot be created via external contracts',
      );
    }

    if (
      !props.id ||
      !props.providerId ||
      !props.externalTransactionId ||
      !props.idempotencyKey ||
      !props.payloadHash ||
      !props.walletId ||
      !props.playerId ||
      !props.roundId ||
      !props.gameId
    ) {
      throw new InvalidTransactionOperationError('Missing required WagerTransaction identifiers');
    }

    if (props.kind !== WagerKind.LOSS && !props.money.isPositive()) {
      throw new InvalidTransactionOperationError(
        `Transaction kind ${props.kind} requires strictly positive amount`,
      );
    }

    const referenceExternalTransactionId = props.referenceExternalTransactionId ?? null;
    if (
      (props.kind === WagerKind.REFUND || props.kind === WagerKind.ROLLBACK) &&
      (!referenceExternalTransactionId || referenceExternalTransactionId.trim().length === 0)
    ) {
      throw new InvalidTransactionOperationError(
        `Transaction kind ${props.kind} requires referenceExternalTransactionId`,
      );
    }

    return new WagerTransaction({
      id: props.id,
      providerId: props.providerId,
      externalTransactionId: props.externalTransactionId,
      idempotencyKey: props.idempotencyKey,
      payloadHash: props.payloadHash,
      walletId: props.walletId,
      playerId: props.playerId,
      roundId: props.roundId,
      gameId: props.gameId,
      kind: props.kind,
      status: WagerStatus.PENDING,
      money: props.money,
      referenceExternalTransactionId,
      referenceTransactionId: null,
      failureCode: null,
      balanceAfterSnapshot: null,
      attempts: 0,
      nextAttemptAt: null,
      expiresAt: null,
      createdAt: props.now,
      processedAt: null,
    });
  }

  public static createOpening(props: CreateOpeningTransactionProps): WagerTransaction {
    if (!props.money.isPositive()) {
      throw new InvalidTransactionOperationError('OPENING transaction requires positive amount');
    }

    return new WagerTransaction({
      id: props.id,
      providerId: '__internal__',
      externalTransactionId: `opening:${props.walletId}`,
      idempotencyKey: `opening:${props.walletId}`,
      payloadHash: props.payloadHash,
      walletId: props.walletId,
      playerId: props.playerId,
      roundId: `opening:${props.walletId}`,
      gameId: '__internal__',
      kind: WagerKind.OPENING,
      status: WagerStatus.PROCESSED,
      money: props.money,
      referenceExternalTransactionId: null,
      referenceTransactionId: null,
      failureCode: null,
      balanceAfterSnapshot: props.money,
      attempts: 0,
      nextAttemptAt: null,
      expiresAt: null,
      createdAt: props.now,
      processedAt: props.now,
    });
  }

  public static rehydrate(props: RehydrateWagerTransactionProps): WagerTransaction {
    return new WagerTransaction(props);
  }

  public get id(): string {
    return this._id;
  }

  public get providerId(): string {
    return this._providerId;
  }

  public get externalTransactionId(): string {
    return this._externalTransactionId;
  }

  public get idempotencyKey(): string {
    return this._idempotencyKey;
  }

  public get payloadHash(): string {
    return this._payloadHash;
  }

  public get walletId(): string {
    return this._walletId;
  }

  public get playerId(): string {
    return this._playerId;
  }

  public get roundId(): string {
    return this._roundId;
  }

  public get gameId(): string {
    return this._gameId;
  }

  public get kind(): WagerKind {
    return this._kind;
  }

  public get status(): WagerStatus {
    return this._status;
  }

  public get money(): Money {
    return this._money;
  }

  public get referenceExternalTransactionId(): string | null {
    return this._referenceExternalTransactionId;
  }

  public get referenceTransactionId(): string | null {
    return this._referenceTransactionId;
  }

  public get failureCode(): FailureCode | null {
    return this._failureCode;
  }

  public get balanceAfterSnapshot(): Money | null {
    return this._balanceAfterSnapshot;
  }

  public get attempts(): number {
    return this._attempts;
  }

  public get nextAttemptAt(): Date | null {
    return this._nextAttemptAt ? new Date(this._nextAttemptAt.getTime()) : null;
  }

  public get expiresAt(): Date | null {
    return this._expiresAt ? new Date(this._expiresAt.getTime()) : null;
  }

  public get createdAt(): Date {
    return new Date(this._createdAt.getTime());
  }

  public get processedAt(): Date | null {
    return this._processedAt ? new Date(this._processedAt.getTime()) : null;
  }

  public isTerminal(): boolean {
    return TERMINAL_STATUSES.has(this._status);
  }

  public affectsBalance(): boolean {
    return this._kind !== WagerKind.LOSS;
  }

  public requiresReference(): boolean {
    return this._kind === WagerKind.REFUND || this._kind === WagerKind.ROLLBACK;
  }

  public matchesPayload(otherPayloadHash: string): boolean {
    return this._payloadHash === otherPayloadHash;
  }

  public markProcessed(params: {
    readonly balanceAfterSnapshot: Money;
    readonly now: Date;
    readonly referenceTransactionId?: string | undefined;
  }): void {
    this.assertTransitionAllowed(WagerStatus.PROCESSED);

    if (this.requiresReference() && !params.referenceTransactionId) {
      throw new InvalidTransactionOperationError(
        `Cannot mark ${this._kind} as PROCESSED without resolved referenceTransactionId`,
      );
    }

    this._status = WagerStatus.PROCESSED;
    this._balanceAfterSnapshot = params.balanceAfterSnapshot;
    if (params.referenceTransactionId !== undefined) {
      this._referenceTransactionId = params.referenceTransactionId;
    }
    this._failureCode = null;
    this._nextAttemptAt = null;
    this._processedAt = new Date(params.now.getTime());
  }

  public markPendingReference(params: {
    readonly now: Date;
    readonly nextAttemptAt: Date;
    readonly expiresAt: Date;
  }): void {
    this.assertTransitionAllowed(WagerStatus.PENDING_REFERENCE);

    if (!this.requiresReference() && this._kind !== WagerKind.WIN) {
      throw new InvalidTransactionOperationError(
        `Transaction kind ${this._kind} cannot enter PENDING_REFERENCE`,
      );
    }

    this._status = WagerStatus.PENDING_REFERENCE;
    this._attempts = 0;
    this._nextAttemptAt = new Date(params.nextAttemptAt.getTime());
    this._expiresAt = new Date(params.expiresAt.getTime());
    this._processedAt = null;
  }

  public scheduleNextReferenceAttempt(params: { readonly nextAttemptAt: Date }): void {
    if (this._status !== WagerStatus.PENDING_REFERENCE) {
      throw new InvalidTransactionStateError(
        `Cannot schedule retry when status is ${this._status}`,
      );
    }
    this._attempts += 1;
    this._nextAttemptAt = new Date(params.nextAttemptAt.getTime());
  }

  public reject(params: {
    readonly failureCode: FailureCode;
    readonly balanceAfterSnapshot: Money | null;
    readonly now: Date;
    readonly referenceTransactionId?: string | undefined;
  }): void {
    this.assertTransitionAllowed(WagerStatus.REJECTED);

    this._status = WagerStatus.REJECTED;
    this._failureCode = params.failureCode;
    this._balanceAfterSnapshot = params.balanceAfterSnapshot;
    if (params.referenceTransactionId !== undefined) {
      this._referenceTransactionId = params.referenceTransactionId;
    }
    this._nextAttemptAt = null;
    this._processedAt = new Date(params.now.getTime());
  }

  public fail(params: { readonly failureCode: FailureCode; readonly now: Date }): void {
    this.assertTransitionAllowed(WagerStatus.FAILED);

    this._status = WagerStatus.FAILED;
    this._failureCode = params.failureCode;
    this._nextAttemptAt = null;
    this._processedAt = new Date(params.now.getTime());
  }

  public validateReference(reference: WagerTransaction): FailureCode | null {
    if (reference.providerId !== this._providerId) {
      return FailureCode.REFERENCE_MISMATCH;
    }

    if (reference.playerId !== this._playerId) {
      return FailureCode.PLAYER_MISMATCH;
    }

    if (reference.walletId !== this._walletId) {
      return FailureCode.REFERENCE_MISMATCH;
    }

    if (reference.money.currency !== this._money.currency) {
      return FailureCode.CURRENCY_MISMATCH;
    }

    if (reference.roundId !== this._roundId) {
      return FailureCode.REFERENCE_MISMATCH;
    }

    if (reference.status !== WagerStatus.PROCESSED) {
      return FailureCode.REFERENCE_KIND_INVALID;
    }

    if (this._kind === WagerKind.REFUND && reference.kind !== WagerKind.BET) {
      return FailureCode.REFERENCE_KIND_INVALID;
    }

    if (
      this._kind === WagerKind.ROLLBACK &&
      reference.kind !== WagerKind.BET &&
      reference.kind !== WagerKind.WIN &&
      reference.kind !== WagerKind.REFUND
    ) {
      return FailureCode.REFERENCE_KIND_INVALID;
    }

    if (this._kind === WagerKind.WIN && reference.kind !== WagerKind.BET) {
      return FailureCode.REFERENCE_KIND_INVALID;
    }

    if (this.requiresReference() && !this._money.equals(reference.money)) {
      return FailureCode.AMOUNT_MISMATCH;
    }

    return null;
  }

  public ledgerDirectionFor(reference?: WagerTransaction): LedgerDirection | null {
    switch (this._kind) {
      case WagerKind.OPENING:
        return LedgerDirection.CREDIT;
      case WagerKind.BET:
        return LedgerDirection.DEBIT;
      case WagerKind.WIN:
        return LedgerDirection.CREDIT;
      case WagerKind.LOSS:
        return null;
      case WagerKind.REFUND: {
        if (!reference) {
          throw new BusinessRuleViolationError(
            FailureCode.REFERENCE_NOT_FOUND,
            'REFUND requires a resolved reference transaction',
          );
        }
        if (reference.status !== WagerStatus.PROCESSED || reference.kind !== WagerKind.BET) {
          throw new BusinessRuleViolationError(
            FailureCode.REFERENCE_KIND_INVALID,
            `REFUND only accepts PROCESSED BET reference, got ${reference.kind} (${reference.status})`,
          );
        }
        return LedgerDirection.CREDIT;
      }
      case WagerKind.ROLLBACK: {
        if (!reference) {
          throw new BusinessRuleViolationError(
            FailureCode.REFERENCE_NOT_FOUND,
            'ROLLBACK requires a resolved reference transaction',
          );
        }
        if (reference.status !== WagerStatus.PROCESSED) {
          throw new BusinessRuleViolationError(
            FailureCode.REFERENCE_KIND_INVALID,
            `ROLLBACK requires PROCESSED reference, got ${reference.status}`,
          );
        }
        if (reference.kind === WagerKind.BET) {
          return LedgerDirection.CREDIT;
        }
        if (reference.kind === WagerKind.WIN || reference.kind === WagerKind.REFUND) {
          return LedgerDirection.DEBIT;
        }
        throw new BusinessRuleViolationError(
          FailureCode.REFERENCE_KIND_INVALID,
          `ROLLBACK cannot reverse transaction kind ${reference.kind}`,
        );
      }
    }
  }

  private assertTransitionAllowed(target: WagerStatus): void {
    const allowed = ALLOWED_TRANSITIONS[this._status];
    if (!allowed.has(target)) {
      throw new InvalidTransactionStateError(
        `Invalid state transition for transaction ${this._id}: ${this._status} -> ${target}`,
      );
    }
  }
}
