interface PgErrorLike {
  readonly code?: unknown;
  readonly constraint?: unknown;
  readonly cause?: unknown;
  readonly message?: unknown;
}

const TRANSIENT_SQL_STATES = new Set<string>([
  '40001', // serialization_failure
  '40P01', // deadlock_detected
  '55P03', // lock_not_available / lock_timeout
  '57014', // query_canceled / statement_timeout
  '53300', // too_many_connections
  '57P01', // admin_shutdown
  '57P02', // crash_shutdown
  '57P03', // cannot_connect_now
]);

const TRANSIENT_NODE_CODES = new Set<string>([
  'ECONNREFUSED',
  'ECONNRESET',
  'ETIMEDOUT',
  'EPIPE',
  'ENOTFOUND',
  'EAI_AGAIN',
]);

export function extractPgErrorCode(error: unknown): {
  readonly code: string | null;
  readonly constraint: string | null;
} {
  if (typeof error !== 'object' || error === null) {
    return { code: null, constraint: null };
  }

  const candidate = error as PgErrorLike;
  if (typeof candidate.code === 'string') {
    return {
      code: candidate.code,
      constraint: typeof candidate.constraint === 'string' ? candidate.constraint : null,
    };
  }

  if (candidate.cause !== undefined && candidate.cause !== error) {
    return extractPgErrorCode(candidate.cause);
  }

  return { code: null, constraint: null };
}

export function isUniqueViolation(error: unknown, constraintName?: string): boolean {
  const { code, constraint } = extractPgErrorCode(error);
  if (code !== '23505') {
    return false;
  }
  if (constraintName !== undefined) {
    return constraint === constraintName;
  }
  return true;
}

export function isForeignKeyViolation(error: unknown, constraintName?: string): boolean {
  const { code, constraint } = extractPgErrorCode(error);
  if (code !== '23503') {
    return false;
  }
  if (constraintName !== undefined) {
    return constraint === constraintName;
  }
  return true;
}

export function isTransientPgError(error: unknown): boolean {
  const { code } = extractPgErrorCode(error);
  if (code === null) {
    return false;
  }

  if (TRANSIENT_SQL_STATES.has(code) || TRANSIENT_NODE_CODES.has(code)) {
    return true;
  }

  return code.startsWith('08');
}

const LOCK_CONFLICT_SQL_STATES = new Set<string>([
  '40001', // serialization_failure
  '40P01', // deadlock_detected
  '55P03', // lock_not_available / lock_timeout
]);

export function extractLockConflictSqlState(error: unknown): string | null {
  const { code } = extractPgErrorCode(error);
  if (code !== null && LOCK_CONFLICT_SQL_STATES.has(code)) {
    return code;
  }
  return null;
}
