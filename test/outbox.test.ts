import 'reflect-metadata';
import { describe, it, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { CorrelatedMessage, TransportAdapterName, transportService } from '@spalx/transport-pkg';

import { Outbox, OutboxActionError, OutboxMessage } from '../dist/index.js';

interface Row {
  id: string;
  sequence: number;
  correlation_id: string;
  action: string;
  message: string;
  attempts: number;
  next_attempt_at: number;
  last_error: string | null;
}

interface LogLine {
  message: string;
  meta?: Record<string, unknown>;
}

const ACTION = 'example.did_happen';
const OTHER_ACTION = 'example.did_fail_once';

// The table, the clock and the transport the outbox works against.
class World {
  rows: Row[] = [];
  now = 1_000_000;
  sequence = 0;
  broadcasts: CorrelatedMessage[] = [];
  failures: Map<string, number> = new Map();
  failAll = false;
  logs: LogLine[] = [];
  transactions = 0;
  onBroadcast: (() => Promise<void>) | null = null;

  manager(rolledBack: Row[] = this.rows) {
    return {
      getRepository: (target: unknown) => {
        assert.equal(target, OutboxMessage);
        return {
          insert: async (values: Omit<Row, 'sequence' | 'attempts' | 'next_attempt_at' | 'last_error'>[]) => {
            for (const value of values) {
              rolledBack.push({
                ...value,
                sequence: ++this.sequence,
                attempts: 0,
                next_attempt_at: this.now,
                last_error: null,
              });
            }
          },
        };
      },
      query: async (sql: string, params: unknown[]) => this.query(sql, params),
    };
  }

  dataSource() {
    return {
      transaction: async <T>(work: (manager: unknown) => Promise<T>): Promise<T> => {
        this.transactions++;
        return work(this.manager());
      },
    };
  }

  private async query(sql: string, params: unknown[]): Promise<unknown> {
    if (sql.trimStart().startsWith('SELECT')) {
      const [limit] = params as [number];
      return this.rows
        .filter((row) => row.next_attempt_at <= this.now)
        .filter((row) => !this.rows.some((p) => p.correlation_id === row.correlation_id && p.sequence < row.sequence))
        .sort((a, b) => a.sequence - b.sequence)
        .slice(0, limit)
        .map(({ id, correlation_id, action, message, attempts }) => ({ id, correlation_id, action, message, attempts }));
    }
    if (sql.trimStart().startsWith('UPDATE')) {
      const [id, attempts, error, seconds] = params as [string, number, string, number];
      const row = this.rows.find((r) => r.id === id)!;
      row.attempts = attempts;
      row.last_error = error;
      row.next_attempt_at = this.now + seconds * 1_000;
      return [];
    }
    if (sql.trimStart().startsWith('DELETE')) {
      const [id] = params as [string];
      this.rows = this.rows.filter((r) => r.id !== id);
      return [];
    }
    throw new Error(`unexpected query: ${sql}`);
  }

  async broadcast(message: CorrelatedMessage): Promise<void> {
    await this.onBroadcast?.();
    const left = this.failures.get(message.correlation_id) ?? 0;
    if (this.failAll || left > 0) {
      this.failures.set(message.correlation_id, left - 1);
      throw new Error('broker unavailable');
    }
    this.broadcasts.push(message);
  }
}

let world: World;

function outbox(options: Record<string, unknown> = {}): Outbox {
  return new Outbox({
    dataSource: () => world.dataSource() as never,
    logger: { error: (message: string, meta?: Record<string, unknown>) => world.logs.push({ message, meta }) },
    ...options,
  });
}

function message(correlationId: string, action = ACTION, data: object = { value: 1 }): CorrelatedMessage {
  return CorrelatedMessage.create(correlationId, action, TransportAdapterName.Kafka, data);
}

async function record(box: Outbox, ...messages: CorrelatedMessage[]): Promise<void> {
  await box.insert(world.manager() as never, messages);
}

transportService.setActionsToBroadcast([ACTION, OTHER_ACTION]);
transportService.registerTransport(TransportAdapterName.Kafka, {
  send: async () => {
    throw new Error('not used');
  },
  broadcast: (req: CorrelatedMessage) => world.broadcast(req),
  getName: () => 'fake-kafka',
} as never);

describe('Outbox', () => {
  beforeEach(() => {
    world = new World();
  });

  it('records a message in the caller manager and broadcasts it unchanged once published', async () => {
    const box = outbox();
    const sent = message('c-1', ACTION, { amount: 88 });

    await record(box, sent);
    assert.equal(world.rows.length, 1);
    await box.publishDue();

    assert.equal(world.broadcasts.length, 1);
    assert.deepEqual({ ...world.broadcasts[0] }, { ...sent });
    assert.equal(world.rows.length, 0);
  });

  it('keeps an error message as an error message', async () => {
    const box = outbox();
    const failed = CorrelatedMessage.create('c-1', ACTION, TransportAdapterName.Kafka, { a: 1 }, new Error('declined'));

    await record(box, failed);
    await box.publishDue();

    assert.equal(world.broadcasts[0].isError(), true);
    assert.equal((world.broadcasts[0] as unknown as { message: string }).message, 'declined');
    assert.equal((world.broadcasts[0] as unknown as { code: number }).code, 500);
  });

  it('refuses an action the transport may not broadcast and records nothing', async () => {
    const box = outbox();

    await assert.rejects(record(box, message('c-1'), message('c-2', 'example.unknown')), (error: unknown) => {
      assert.ok(error instanceof OutboxActionError);
      assert.match((error as Error).message, /example\.unknown/);
      return true;
    });
    assert.equal(world.rows.length, 0);
  });

  it('stores the message only through the cipher and opens it to broadcast', async () => {
    const cipher = {
      encrypt: (text: string) => Buffer.from(text).toString('base64'),
      decrypt: (stored: string) => Buffer.from(stored, 'base64').toString(),
    };
    const box = outbox({ cipher });

    await record(box, message('c-1', ACTION, { phone: '0500000000' }));
    assert.doesNotMatch(world.rows[0].message, /0500000000/);
    await box.publishDue();

    assert.deepEqual(world.broadcasts[0].data, { phone: '0500000000' });
  });

  it('keeps a message the transport refuses, retries it later with a doubling delay, and logs no body', async () => {
    const box = outbox({ firstRetryMs: 1_000, maxBackoffMs: 300_000 });
    world.failures.set('c-1', 3);

    await record(box, message('c-1', ACTION, { secret: 'do-not-log' }));
    const delays: number[] = [];
    for (let attempt = 0; attempt < 3; attempt++) {
      await box.publishDue();
      delays.push(world.rows[0].next_attempt_at - world.now);
      world.now = world.rows[0].next_attempt_at;
    }
    await box.publishDue();

    assert.deepEqual(delays, [1_000, 2_000, 4_000]);
    assert.equal(world.broadcasts.length, 1);
    assert.equal(world.rows.length, 0);
    assert.equal(world.logs.length, 3);
    assert.deepEqual(world.logs[2], {
      message: 'outbox: broadcast failed',
      meta: { action: ACTION, correlation_id: 'c-1', attempt: 3, retry_in_ms: 4_000, error: 'broker unavailable' },
    });
    assert.doesNotMatch(JSON.stringify(world.logs), /do-not-log/);
  });

  it('never waits more than the longest backoff between attempts', async () => {
    const box = outbox({ firstRetryMs: 1_000, maxBackoffMs: 5_000 });
    world.failAll = true;

    await record(box, message('c-1'));
    for (let attempt = 0; attempt < 6; attempt++) {
      await box.publishDue();
      world.now = world.rows[0].next_attempt_at;
    }

    assert.equal(world.rows[0].attempts, 6);
    assert.equal(world.rows[0].last_error, 'broker unavailable');
    assert.ok(world.logs.every((line) => (line.meta?.retry_in_ms as number) <= 5_000));
  });

  it('does not broadcast a message before an earlier one with its correlation id, and does not hold others back', async () => {
    const box = outbox();
    world.failures.set('c-1', 1);

    await record(box, message('c-1', OTHER_ACTION), message('c-1', ACTION), message('c-2', ACTION));
    await box.publishDue();
    // The next poll, while c-1's first message still waits for its retry.
    await box.publishDue();

    assert.deepEqual(
      world.broadcasts.map((m) => [m.correlation_id, m.action]),
      [['c-2', ACTION]]
    );
    assert.equal(world.rows.length, 2);

    world.now = world.rows[0].next_attempt_at;
    await box.publishDue();

    assert.deepEqual(
      world.broadcasts.map((m) => [m.correlation_id, m.action]),
      [
        ['c-2', ACTION],
        ['c-1', OTHER_ACTION],
        ['c-1', ACTION],
      ]
    );
  });

  it('stops at the first message the transport refuses, so a broken transport costs one attempt per pass', async () => {
    const box = outbox();
    world.failAll = true;
    let attempts = 0;
    world.onBroadcast = async () => {
      attempts++;
    };

    await record(box, message('c-1'), message('c-2'), message('c-3'));
    await box.publishDue();

    assert.equal(attempts, 1);
    assert.deepEqual(
      world.rows.map((row) => row.attempts),
      [1, 0, 0]
    );

    world.failAll = false;
    await box.publishDue();

    assert.deepEqual(
      world.broadcasts.map((m) => m.correlation_id),
      ['c-2', 'c-3']
    );
  });

  it('runs one more pass for a call made during a pass instead of a parallel one', async () => {
    const box = outbox();
    world.failures.set('c-1', 1);
    await record(box, message('c-1'));
    let release!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    world.onBroadcast = async () => {
      world.onBroadcast = null;
      await gate;
    };

    // The first pass sends nothing: its only message fails. A message committed meanwhile still goes out.
    const first = box.publishDue();
    await new Promise((resolve) => setImmediate(resolve));
    await record(box, message('c-2'));
    const second = box.publishDue();
    release();
    await Promise.all([first, second]);

    assert.deepEqual(
      world.broadcasts.map((m) => m.correlation_id),
      ['c-2']
    );
  });

  it('never throws when the database fails', async () => {
    const box = new Outbox({
      dataSource: () => {
        throw new Error('Database has not been initialized yet');
      },
      logger: { error: (m: string, meta?: Record<string, unknown>) => world.logs.push({ message: m, meta }) },
    });

    await box.publishDue();

    assert.equal(world.logs[0].message, 'outbox: database unavailable');
  });

  it('starts no pass after shutdown, and waits for the one in progress', async () => {
    const box = outbox({ pollIntervalMs: 5 });
    await box.init();
    await record(box, message('c-1'));
    let finished = false;
    world.onBroadcast = async () => {
      await new Promise((resolve) => setTimeout(resolve, 20));
      finished = true;
    };
    const pass = box.publishDue();
    await box.shutdown();
    assert.equal(finished, true);
    await pass;

    const transactions = world.transactions;
    await record(box, message('c-2'));
    await new Promise((resolve) => setTimeout(resolve, 30));
    await box.publishDue();

    assert.equal(world.transactions, transactions);
    assert.equal(world.rows.length, 1);
    await box.shutdown();
  });

  it('sends what was owed before a restart as soon as it starts', async () => {
    await record(outbox(), message('c-1'), message('c-2'));

    const restarted = outbox();
    await restarted.init();
    await restarted.shutdown();

    assert.equal(world.broadcasts.length, 2);
  });

  it('supplies its entity and migration from files that exist, after the transports', () => {
    const box = outbox();

    for (const file of [...box.getExtraEntities(), ...box.getExtraMigrations()]) {
      assert.ok(existsSync(file), file);
    }
    assert.ok(box.getPriority() > 1024);
    assert.deepEqual(box.getDependencies(), [transportService]);
  });
});

describe('the outbox migration', () => {
  it('creates the table only when it is missing, with its order and due indexes', async () => {
    const { CreateOutbox1797258195315 } = await import('../dist/index.js');
    const statements: string[] = [];

    await new CreateOutbox1797258195315().up({ query: async (sql: string) => statements.push(sql) } as never);

    assert.match(statements[0], /CREATE TABLE IF NOT EXISTS "outbox"/);
    assert.match(statements[0], /"sequence" BIGSERIAL NOT NULL/);
    assert.match(statements[0], /UNIQUE \("sequence"\)/);
    assert.match(statements[1], /IF NOT EXISTS "IDX_outbox_due" ON "outbox" \("next_attempt_at", "sequence"\)/);
    assert.match(statements[2], /IF NOT EXISTS "IDX_outbox_correlation" ON "outbox" \("correlation_id", "sequence"\)/);
    assert.equal(new CreateOutbox1797258195315().name, 'CreateOutbox1797258195315');
  });
});
