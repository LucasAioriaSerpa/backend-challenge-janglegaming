import { AsyncLocalStorage } from 'node:async_hooks';

export interface LogContextData {
  correlationId?: string | undefined;
  messageId?: string | undefined;
  transactionId?: string | undefined;
  walletId?: string | undefined;
  providerId?: string | undefined;
  instanceId?: string | undefined;
  component?: string | undefined;
}

const logContextStorage = new AsyncLocalStorage<LogContextData>();

export function runWithLogContext<T>(initial: LogContextData, fn: () => T): T {
  const parent = logContextStorage.getStore();
  const scoped: LogContextData = {
    ...(parent ?? {}),
    ...initial,
  };
  return logContextStorage.run(scoped, fn);
}

export function getLogContext(): LogContextData {
  return logContextStorage.getStore() ?? {};
}

export function updateLogContext(partial: Partial<LogContextData>): void {
  const store = logContextStorage.getStore();
  if (!store) {
    return;
  }

  if (partial.correlationId !== undefined) {
    store.correlationId = partial.correlationId;
  }
  if (partial.messageId !== undefined) {
    store.messageId = partial.messageId;
  }
  if (partial.transactionId !== undefined) {
    store.transactionId = partial.transactionId;
  }
  if (partial.walletId !== undefined) {
    store.walletId = partial.walletId;
  }
  if (partial.providerId !== undefined) {
    store.providerId = partial.providerId;
  }
  if (partial.instanceId !== undefined) {
    store.instanceId = partial.instanceId;
  }
  if (partial.component !== undefined) {
    store.component = partial.component;
  }
}
