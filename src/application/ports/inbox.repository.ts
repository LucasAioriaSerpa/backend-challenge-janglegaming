import type { InboxMessage } from '../../domain/messaging/inbox-message';

export type InsertInboxResult =
  | { readonly inserted: true; readonly message: InboxMessage }
  | { readonly inserted: false; readonly existing: InboxMessage };

export interface InboxRepository {
  insertIfAbsent(message: InboxMessage): Promise<InsertInboxResult>;
  markProcessed(message: InboxMessage): Promise<void>;
}
