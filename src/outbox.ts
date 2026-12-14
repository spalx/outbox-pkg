import path from 'node:path';
import { DataSource, EntityManager } from 'typeorm';
import { AppRunPriority, IAppPkg } from '@spalx/app-life-cycle-pkg';
import { CorrelatedMessage, transportService } from '@spalx/transport-pkg';
import { logger as defaultLogger } from '@spalx/common-loggers-pkg';

import {
  DEFAULT_BATCH_SIZE,
  DEFAULT_FIRST_RETRY_MS,
  DEFAULT_MAX_BACKOFF_MS,
  DEFAULT_POLL_INTERVAL_MS,
  OUTBOX_TABLE,
} from './constants/outbox.constants';
import { OutboxMessage } from './entities/outbox-message.entity';
import { OutboxActionError } from './errors/outbox-action.error';
import { OutboxLogger, OutboxOptions } from './interfaces/outbox-options.interface';

interface DueRow {
  id: string;
  correlation_id: string;
  action: string;
  message: string;
  attempts: number;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

// Records broadcast messages in the caller's transaction and broadcasts them once that transaction has
// committed. A message is broadcast only after every earlier message with its correlation id, retried with a
// growing delay while the transport refuses it, and deleted once the transport accepts it.
export class Outbox implements IAppPkg {
  private readonly log: OutboxLogger;
  private readonly pollIntervalMs: number;
  private readonly firstRetryMs: number;
  private readonly maxBackoffMs: number;
  private readonly batchSize: number;

  private timer: NodeJS.Timeout | null = null;
  private running: Promise<void> | null = null;
  private rerun = false;
  private stopped = false;

  constructor(private readonly options: OutboxOptions) {
    this.log = options.logger ?? defaultLogger;
    this.pollIntervalMs = options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
    this.firstRetryMs = options.firstRetryMs ?? DEFAULT_FIRST_RETRY_MS;
    this.maxBackoffMs = options.maxBackoffMs ?? DEFAULT_MAX_BACKOFF_MS;
    this.batchSize = options.batchSize ?? DEFAULT_BATCH_SIZE;
  }

  getName(): string {
    return 'outbox';
  }

  // After every other package, the transports included, so the first pass finds them connected.
  getPriority(): number {
    return AppRunPriority.Lowest + 1;
  }

  getDependencies(): IAppPkg[] {
    return [transportService];
  }

  getExtraEntities(): string[] {
    return [path.join(__dirname, 'entities', 'outbox-message.entity.js')];
  }

  getExtraMigrations(): string[] {
    return [path.join(__dirname, 'migrations', '1797258195315-CreateOutbox.js')];
  }

  async init(): Promise<void> {
    this.stopped = false;
    if (!this.timer) {
      this.timer = setInterval(() => void this.publishDue(), this.pollIntervalMs);
      this.timer.unref();
    }
    await this.publishDue();
  }

  // Stops polling and waits for the pass in progress. Messages still owed stay for the next start.
  async shutdown(): Promise<void> {
    this.stopped = true;
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
    await this.running;
  }

  // Records messages through the caller's entity manager, so they commit or roll back with its transaction.
  async insert(manager: EntityManager, messages: CorrelatedMessage[]): Promise<void> {
    if (!messages.length) return;

    const broadcastable = transportService.getBroadcastableActions();
    const refused = messages.find((message) => !broadcastable.includes(message.action));
    if (refused) {
      throw new OutboxActionError(refused.action);
    }

    await manager.getRepository(OutboxMessage).insert(
      messages.map((message) => ({
        id: message.id,
        correlation_id: message.correlation_id,
        action: message.action,
        message: this.seal(JSON.stringify(message)),
      }))
    );
  }

  // Broadcasts every message that is due, until none is left. Never throws: a message that fails stays owed.
  // A call during a pass makes that pass run once more, and resolves with it.
  publishDue(): Promise<void> {
    if (this.running) {
      this.rerun = true;
      return this.running;
    }
    this.running = this.drain().finally(() => {
      this.running = null;
    });
    return this.running;
  }

  private async drain(): Promise<void> {
    do {
      this.rerun = false;
      while (!this.stopped && (await this.pass()) > 0) {
        // Each pass broadcasts the first owed message of every correlation id; the next ones follow.
      }
    } while (this.rerun && !this.stopped);
  }

  // One batch in one transaction. Returns how many messages the transport accepted.
  private async pass(): Promise<number> {
    let dataSource: DataSource;
    try {
      dataSource = this.options.dataSource();
    } catch (error) {
      this.log.error('outbox: database unavailable', { error: errorMessage(error) });
      return 0;
    }

    try {
      return await dataSource.transaction(async (manager) => {
        const rows: DueRow[] = await manager.query(
          `SELECT o."id", o."correlation_id", o."action", o."message", o."attempts"
             FROM "${OUTBOX_TABLE}" o
            WHERE o."next_attempt_at" <= now()
              AND NOT EXISTS (
                SELECT 1 FROM "${OUTBOX_TABLE}" p
                 WHERE p."correlation_id" = o."correlation_id" AND p."sequence" < o."sequence"
              )
            ORDER BY o."sequence"
            LIMIT $1
            FOR UPDATE SKIP LOCKED`,
          [this.batchSize]
        );

        // Stops at the first message the transport refuses: a transport that is down would otherwise hold the pass,
        // and every caller waiting on it, for one timeout per message. The rest are tried on the next pass.
        let published = 0;
        for (const row of rows) {
          if (!(await this.publish(manager, row))) break;
          published++;
        }
        return published;
      });
    } catch (error) {
      this.log.error('outbox: pass failed', { error: errorMessage(error) });
      return 0;
    }
  }

  private async publish(manager: EntityManager, row: DueRow): Promise<boolean> {
    try {
      const message = CorrelatedMessage.fromObject(JSON.parse(this.open(row.message)));
      await transportService.broadcast(message);
    } catch (error) {
      const attempt = row.attempts + 1;
      const delayMs = Math.min(this.firstRetryMs * 2 ** row.attempts, this.maxBackoffMs);
      await manager.query(
        `UPDATE "${OUTBOX_TABLE}"
            SET "attempts" = $2, "last_error" = $3, "next_attempt_at" = now() + make_interval(secs => $4)
          WHERE "id" = $1`,
        [row.id, attempt, errorMessage(error), delayMs / 1_000]
      );
      this.log.error('outbox: broadcast failed', {
        action: row.action,
        correlation_id: row.correlation_id,
        attempt,
        retry_in_ms: delayMs,
        error: errorMessage(error),
      });
      return false;
    }

    await manager.query(`DELETE FROM "${OUTBOX_TABLE}" WHERE "id" = $1`, [row.id]);
    return true;
  }

  private seal(text: string): string {
    return this.options.cipher ? this.options.cipher.encrypt(text) : text;
  }

  private open(stored: string): string {
    return this.options.cipher ? this.options.cipher.decrypt(stored) : stored;
  }
}
