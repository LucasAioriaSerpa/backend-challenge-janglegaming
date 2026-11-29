import { Inject, Injectable, Optional } from '@nestjs/common';
import { DI_TOKENS } from '../config/di-tokens';
import type { MessagingConfig } from '../config/messaging.config';
import { getLogContext } from './log-context';

export type LogLevel = 'debug' | 'info' | 'warn' | 'error';

const LOG_LEVEL_PRIORITY: Record<LogLevel | 'silent', number> = {
  debug: 10,
  info: 20,
  warn: 30,
  error: 40,
  silent: 100,
};

/**
 * Campos sensíveis ou financeiros completos que jamais devem vazar nos logs estruturados.
 */
const REDACTED_KEYS = new Set<string>([
  'amount',
  'balance',
  'initialbalance',
  'storedbalance',
  'calculatedbalance',
  'difference',
  'balancebefore',
  'balanceafter',
  'balanceaftersnapshot',
  'money',
  'payload',
  'rawbody',
  'body',
  'authorization',
  'password',
  'secret',
  'secretaccesskey',
  'accesskeyid',
  'token',
  'credentials',
]);

function sanitizeValue(value: unknown, depth = 0): unknown {
  if (value === null || value === undefined) {
    return value;
  }

  if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') {
    return value;
  }

  if (value instanceof Date) {
    return value.toISOString();
  }

  if (depth >= 4) {
    return '[TRUNCATED]';
  }

  if (Array.isArray(value)) {
    return value.map((item) => sanitizeValue(item, depth + 1));
  }

  if (typeof value === 'object') {
    const record = value as Record<string, unknown>;
    const sanitized: Record<string, unknown> = {};
    for (const [key, entry] of Object.entries(record)) {
      if (entry === undefined) {
        continue;
      }
      if (REDACTED_KEYS.has(key.toLowerCase())) {
        sanitized[key] = '[REDACTED]';
      } else {
        sanitized[key] = sanitizeValue(entry, depth + 1);
      }
    }
    return sanitized;
  }

  return String(value);
}

export function sanitizeLogFields(
  fields?: Readonly<Record<string, unknown>>,
): Record<string, unknown> {
  if (!fields) {
    return {};
  }

  const sanitized: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(fields)) {
    if (value === undefined) {
      continue;
    }
    if (REDACTED_KEYS.has(key.toLowerCase())) {
      sanitized[key] = '[REDACTED]';
    } else {
      sanitized[key] = sanitizeValue(value, 0);
    }
  }
  return sanitized;
}

function resolveConfiguredMinLevel(): LogLevel | 'silent' {
  const raw = process.env.LOG_LEVEL?.trim().toLowerCase();
  if (raw === 'debug' || raw === 'info' || raw === 'warn' || raw === 'error' || raw === 'silent') {
    return raw;
  }
  return 'info';
}

export interface StructuredLoggerOptions {
  readonly instanceId?: string | undefined;
  readonly minLevel?: LogLevel | 'silent' | undefined;
  readonly sink?: ((level: LogLevel, serialized: string) => void) | undefined;
}

@Injectable()
export class StructuredLoggerService {
  private readonly instanceId: string;
  private readonly minLevel: LogLevel | 'silent';
  private readonly sink: (level: LogLevel, serialized: string) => void;

  public constructor(
    @Optional()
    @Inject(DI_TOKENS.MESSAGING_CONFIG)
    messagingConfig?: MessagingConfig,
    options?: StructuredLoggerOptions,
  ) {
    this.instanceId =
      options?.instanceId ??
      messagingConfig?.instanceId ??
      process.env.INSTANCE_ID?.trim() ??
      'local-1';
    this.minLevel = options?.minLevel ?? resolveConfiguredMinLevel();
    this.sink =
      options?.sink ??
      ((level, serialized) => {
        if (level === 'error') {
          console.error(serialized);
        } else if (level === 'warn') {
          console.warn(serialized);
        } else {
          console.log(serialized);
        }
      });
  }

  public debug(event: string, fields?: Readonly<Record<string, unknown>>): void {
    this.emit('debug', event, fields);
  }

  public info(event: string, fields?: Readonly<Record<string, unknown>>): void {
    this.emit('info', event, fields);
  }

  public warn(event: string, fields?: Readonly<Record<string, unknown>>): void {
    this.emit('warn', event, fields);
  }

  public error(event: string, fields?: Readonly<Record<string, unknown>>): void {
    this.emit('error', event, fields);
  }

  public emit(
    level: LogLevel,
    event: string,
    fields?: Readonly<Record<string, unknown>>,
  ): void {
    if (LOG_LEVEL_PRIORITY[level] < LOG_LEVEL_PRIORITY[this.minLevel]) {
      return;
    }

    const ctx = getLogContext();
    const safeFields = sanitizeLogFields(fields);

    const record: Record<string, unknown> = {
      level,
      event,
      instanceId: ctx.instanceId ?? this.instanceId,
      ...(ctx.component !== undefined ? { component: ctx.component } : {}),
      ...(ctx.correlationId !== undefined ? { correlationId: ctx.correlationId } : {}),
      ...(ctx.messageId !== undefined ? { messageId: ctx.messageId } : {}),
      ...(ctx.transactionId !== undefined ? { transactionId: ctx.transactionId } : {}),
      ...(ctx.walletId !== undefined ? { walletId: ctx.walletId } : {}),
      ...(ctx.providerId !== undefined ? { providerId: ctx.providerId } : {}),
      ...safeFields,
      timestamp: new Date().toISOString(),
    };

    this.sink(level, JSON.stringify(record));
  }
}
