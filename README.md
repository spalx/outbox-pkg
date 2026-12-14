# outbox-pkg

A transactional outbox for services built on `@spalx/transport-pkg` and TypeORM (PostgreSQL).

A service that saves its state and then broadcasts an event in a separate step loses the event whenever the
broadcast fails after the commit. With the outbox, the event is recorded as a row in the same transaction as the
state change. A relay inside the service then broadcasts it through `transportService.broadcast`, retries it while
the transport refuses it, and deletes the row once the transport accepts it.

- **Atomic:** a rolled-back transaction records nothing. A committed one is always broadcast.
- **Ordered:** messages sharing a correlation id go out in the order they were recorded. A message waits while an
  earlier one with its correlation id is still owed; other correlation ids do not wait.
- **Prompt:** call `publishDue()` after commit and the message is broadcast at once. A poll, every second by
  default, picks up anything left over, including what was owed when the service last stopped.
- **Retried:** a failed broadcast is retried after 1s, 2s, 4s… up to 5 minutes between attempts, and never dropped.
  Each failure is logged with the action, correlation id and attempt, never with the body. A failure ends the pass:
  the other owed messages are tried on the next poll, so a transport that is down costs one send timeout per pass,
  not one per message.
- **At least once:** if the process stops after the transport accepted a message but before its row was deleted,
  the message is broadcast again with the same `id`.
- **Private:** pass a cipher and bodies are stored encrypted. Rows are deleted once broadcast.
- **Several replicas** can run the relay: a pass skips rows another pass holds (`FOR UPDATE SKIP LOCKED`).

---

## Usage

### 1. Create the outbox

```ts
import { Outbox } from '@spalx/outbox-pkg';

export const outbox = new Outbox({
  dataSource: () => appDataSource.instance, // resolved on use, so it may be built before the DB starts
  cipher: { encrypt: (text) => encrypt(text), decrypt: (stored) => decrypt(stored) }, // optional
});
```

| option | default | |
|---|---|---|
| `dataSource` | required | a function returning the initialized TypeORM `DataSource` |
| `cipher` | none | `{ encrypt(text): string; decrypt(stored): string }` applied to the stored message |
| `logger` | `@spalx/common-loggers-pkg` | anything with `error(message, meta)` |
| `pollIntervalMs` | `1000` | how often owed messages are looked for |
| `firstRetryMs` | `1000` | the wait after the first failure; it doubles with each further one |
| `maxBackoffMs` | `300000` | the longest wait between attempts |
| `batchSize` | `100` | rows per pass |

### 2. Register it and give its table to TypeORM

`Outbox` is an `IAppPkg`. List it among the app's dependencies. Its priority puts it after every transport, so the
first pass finds them connected. It supplies its entity and migration through `getExtraEntities()` and
`getExtraMigrations()`:

```ts
import { appService } from '@spalx/app-life-cycle-pkg';

class App implements IAppPkg {
  getDependencies(): IAppPkg[] {
    return [transportService, this.kafkaTransportAdapter, outbox];
  }

  async init(): Promise<void> {
    await appDataSource.initialize({
      extraEntities: appService.getExtraEntities(),
      extraMigrations: appService.getExtraMigrations(),
    });
    await appDataSource.runMigrations();
  }

  async shutdown(): Promise<void> {
    await outbox.shutdown(); // before the DataSource goes away
    await appDataSource.destroy();
  }
}
```

A separate migration command that builds its own `DataSource` adds `outbox.getExtraMigrations()` to its
`migrations`. The migration creates an `outbox` table, only when the table does not exist yet.

### 3. Record messages in a transaction

```ts
await appDataSource.transaction(async (manager) => {
  await manager.save(order);
  await outbox.insert(manager, [CorrelatedMessage.create(correlationId, 'orders.did_place', 'Kafka', data)]);
});
await outbox.publishDue();
```

`insert` throws `OutboxActionError` for an action missing from `transportService.setActionsToBroadcast()`, which
rolls the transaction back, just as `transportService.broadcast` would refuse it. `publishDue()` never throws. A
message that fails stays owed and is retried.

Most services wrap these two steps in a small helper of their own, so call sites only hand over messages.

---

## Tests

```sh
pnpm test
```

To run the PostgreSQL suite too, point it at an empty database:

```sh
OUTBOX_TEST_DATABASE_URL=postgres://postgres:test@127.0.0.1:5432/outbox pnpm test
```
