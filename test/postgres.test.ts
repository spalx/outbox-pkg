import 'reflect-metadata';
import { describe, it, before, after, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { DataSource } from 'typeorm';
import { CorrelatedMessage, TransportAdapterName, transportService } from '@spalx/transport-pkg';

import { Outbox } from '../dist/index.js';

// Runs the outbox against a real PostgreSQL when OUTBOX_TEST_DATABASE_URL names an empty database, e.g.
// postgres://postgres:test@127.0.0.1:55432/outbox
const url = process.env.OUTBOX_TEST_DATABASE_URL;
const ACTION = 'example.did_happen';

const sent: CorrelatedMessage[] = [];
const failing = new Set<string>();

transportService.setActionsToBroadcast([ACTION]);
transportService.registerTransport(TransportAdapterName.Kafka, {
  send: async () => {
    throw new Error('not used');
  },
  broadcast: async (req: CorrelatedMessage) => {
    if (failing.has(req.correlation_id)) throw new Error('broker unavailable');
    sent.push(req);
  },
  getName: () => 'fake-kafka',
} as never);

function message(correlationId: string, data: object = {}): CorrelatedMessage {
  return CorrelatedMessage.create(correlationId, ACTION, TransportAdapterName.Kafka, data);
}

describe('the outbox on PostgreSQL', { skip: !url && 'OUTBOX_TEST_DATABASE_URL is not set' }, () => {
  let dataSource: DataSource;
  let box: Outbox;

  before(async () => {
    const probe = new Outbox({ dataSource: () => dataSource });
    dataSource = new DataSource({
      type: 'postgres',
      url,
      entities: probe.getExtraEntities(),
      migrations: probe.getExtraMigrations(),
    });
    await dataSource.initialize();
    await dataSource.query('DROP TABLE IF EXISTS "outbox"');
    await dataSource.query('DROP TABLE IF EXISTS "migrations"');
    await dataSource.runMigrations();
  });

  after(async () => {
    await dataSource?.destroy();
  });

  beforeEach(async () => {
    sent.length = 0;
    failing.clear();
    await dataSource.query('DELETE FROM "outbox"');
    box = new Outbox({ dataSource: () => dataSource, logger: { error: () => undefined } });
  });

  it('applies its migration once and leaves an existing table alone', async () => {
    const [{ count }] = await dataSource.query(`SELECT count(*)::int AS count FROM "migrations" WHERE "name" = $1`, [
      'CreateOutbox1797258195315',
    ]);
    assert.equal(count, 1);

    await dataSource.query('DELETE FROM "migrations"');
    await dataSource.runMigrations();
  });

  it('stores nothing when the transaction rolls back', async () => {
    await assert.rejects(
      dataSource.transaction(async (manager) => {
        await box.insert(manager, [message('c-1')]);
        throw new Error('the change failed');
      })
    );
    await box.publishDue();

    assert.equal(sent.length, 0);
    const [{ count }] = await dataSource.query('SELECT count(*)::int AS count FROM "outbox"');
    assert.equal(count, 0);
  });

  it('broadcasts a committed message and deletes its row', async () => {
    await dataSource.transaction((manager) => box.insert(manager, [message('c-1', { amount: 88 })]));
    await box.publishDue();

    assert.deepEqual(sent[0].data, { amount: 88 });
    const [{ count }] = await dataSource.query('SELECT count(*)::int AS count FROM "outbox"');
    assert.equal(count, 0);
  });

  it('holds a correlation behind its failed message, schedules the retry, and lets others through', async () => {
    failing.add('c-1');
    await dataSource.transaction((manager) =>
      box.insert(manager, [message('c-1', { n: 1 }), message('c-1', { n: 2 }), message('c-2')])
    );
    await box.publishDue();
    // The next poll, while c-1's first message still waits for its retry.
    await box.publishDue();

    assert.deepEqual(
      sent.map((m) => m.correlation_id),
      ['c-2']
    );
    const rows = await dataSource.query(
      `SELECT "attempts", "last_error", "next_attempt_at" > now() AS later FROM "outbox" ORDER BY "sequence"`
    );
    assert.deepEqual(rows, [
      { attempts: 1, last_error: 'broker unavailable', later: true },
      { attempts: 0, last_error: null, later: false },
    ]);

    failing.clear();
    await dataSource.query(`UPDATE "outbox" SET "next_attempt_at" = now()`);
    await box.publishDue();

    assert.deepEqual(
      sent.map((m) => [m.correlation_id, m.data]),
      [
        ['c-2', {}],
        ['c-1', { n: 1 }],
        ['c-1', { n: 2 }],
      ]
    );
  });

  it('skips the rows another pass holds', async () => {
    await dataSource.transaction((manager) => box.insert(manager, [message('c-1')]));
    const runner = dataSource.createQueryRunner();
    await runner.connect();
    await runner.startTransaction();
    try {
      await runner.query(`SELECT "id" FROM "outbox" FOR UPDATE`);
      await box.publishDue();
      assert.equal(sent.length, 0);
    } finally {
      await runner.rollbackTransaction();
      await runner.release();
    }

    await box.publishDue();
    assert.equal(sent.length, 1);
  });
});
