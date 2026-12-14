import { DataSource } from 'typeorm';

export interface OutboxCipher {
  encrypt(text: string): string;
  decrypt(stored: string): string;
}

export interface OutboxLogger {
  error(message: string, meta?: Record<string, unknown>): unknown;
}

export interface OutboxOptions {
  // Resolved on every use, so the outbox can be built before the database is initialized.
  dataSource: () => DataSource;
  cipher?: OutboxCipher;
  logger?: OutboxLogger;
  // How often owed messages are looked for, besides the pass that follows each commit.
  pollIntervalMs?: number;
  // The wait after the first failed attempt; it doubles with every further failure, up to maxBackoffMs.
  firstRetryMs?: number;
  maxBackoffMs?: number;
  batchSize?: number;
}
