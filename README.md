# p-shooter

A TypeScript JSON object database for React Native, backed by SQLite, designed to mirror onto a remote
Postgres/RDS store with the same layout: a universal `json` column per row plus a small set of promoted,
indexed columns derived from that JSON.

Those promoted columns are SQLite *generated* columns — SQLite computes them from `json` via
`json_extract`, so they can't drift from the document they came from, and declaring a new index
retroactively indexes rows that already exist. See
[ADR 001](docs/adr/001-realized-index-columns.md).

## Install

```sh
pnpm add p-shooter
```

Then install a SQLite driver — p-shooter doesn't bundle one, so you pick:

```sh
pnpm add react-native-sqlite-2          # unencrypted
```

```sh
pnpm add @op-engineering/op-sqlite      # encrypted (SQLCipher) -- see below
```

```sh
pnpm add better-sqlite3-multiple-ciphers  # Node or Electron, optionally encrypted -- see below
```

All three are optional peer dependencies and none is statically imported, so the ones you don't install
are never loaded. `react` is a peer dependency too, and so is `react-native` when you run there.

## Usage

```ts
import { PSHDatabase } from 'p-shooter'

const db = await PSHDatabase.connect({
  name: 'my-app',
  config: {
    indices: {
      users: [{ path: 'email', unique: true }],
    },
  },
})

const users = db.col('users')
await users.save({ id: 'u1', collection: 'users', email: 'a@b.com' })
const user = await users.get('u1')
```

See `src/index.ts` for the full public API.

## Encrypted storage

`react-native-sqlite-2` cannot encrypt anything — on iOS it links the system `libsqlite3`, which has no
encryption hooks. Encryption therefore runs through `PSHOpSQLiteDriver`, backed by
[op-sqlite](https://github.com/OP-Engineering/op-sqlite) compiled against SQLCipher:

```ts
import { PSHDatabase, PSHOpSQLiteDriver, type PSHKeyProvider } from 'p-shooter'

// Where the key lives is your decision -- see docs/adr/002-at-rest-encryption.md.
// The intended shape is a 256-bit random DEK in the Keychain (iOS, under
// kSecAccessControlBiometryCurrentSet) or Keystore (Android), released behind
// a biometric prompt. `x'<64 hex>'` is SQLCipher's raw-key form, used directly
// rather than stretched with PBKDF2.
const keyProvider: PSHKeyProvider = {
  key: async () => `x'${await loadDekFromKeychain()}'`,
}

const db = await PSHDatabase.connect({
  name: 'my-app',
  driver: () => PSHOpSQLiteDriver.connect({ name: 'my-app.db', keyProvider }),
})
```

**You must enable SQLCipher as op-sqlite's compilation target in your app's configuration.** If you
don't, op-sqlite silently ignores `encryptionKey` and writes the database in plaintext — the key-setting
call is compiled out entirely. `PSHOpSQLiteDriver.connect()` guards against exactly this: given a
`keyProvider` on a build without SQLCipher, it refuses to open rather than hand you an unencrypted
database you believe is encrypted.

### Node and Electron

`PSHBetterSQLiteDriver` does the same job outside React Native, over
[better-sqlite3-multiple-ciphers](https://github.com/m4heshd/better-sqlite3-multiple-ciphers). It has its
own entry point, so that a React Native bundler never has to resolve a Node native module:

```ts
import { PSHDatabase } from 'p-shooter'
import { PSHBetterSQLiteDriver } from 'p-shooter/node'

const db = await PSHDatabase.connect({
  name: 'my-app',
  driver: () => PSHBetterSQLiteDriver.connect({ path: '/path/to/my-app.db', keyProvider }),
})
```

It writes the SQLCipher 4 format, and refuses to open on a wrong key, an empty key, a plaintext file given
a key, or a build without the cipher. In Electron, open the database in the main process, and rebuild the
native module for Electron's ABI.

Two things to be clear about:

- This is AES-256 but **not** a FIPS 140-2/3 validated module, on either platform. If your compliance
  regime requires one, you need a commercial SQLCipher FIPS build — see
  [ADR 002](docs/adr/002-at-rest-encryption.md).
- Encryption is **at rest only**. Anything leaving the device is outside this boundary.

## Sync

Sync is remote-agnostic: you own the transport, the library owns durability,
ordering and conflict resolution. The entire network surface is two methods.

```ts
import { PSHDatabase, PSHSyncEngine, type PSHSyncTransport } from 'p-shooter'

const transport: PSHSyncTransport = {
  push: async (changes) => { await api.post('/sync', changes) },
  pull: async (cursor) => api.get('/sync', { cursor }),   // -> { changes, cursor, hasMore? }
}

const db = await PSHDatabase.connect({
  name: 'my-app',
  config: {
    sync: { nodeId: deviceId },        // stable per install, no "-", unique per device
    indices: { users: [{ path: 'email', unique: true }] },
  },
})

const engine = new PSHSyncEngine(db, transport)
const { pushed, applied, skipped } = await engine.sync()
```

`sync()` is explicitly driven — no internal timer. When it runs is your call
(foreground, user action, connectivity change); a storage library doing its own
network work on a schedule you can't see is a bad citizen on a mobile device.

What you get for enabling it (`config.sync`, off by default):

- An **outbox** row written in the *same transaction* as every document change,
  so a crash can't leave a committed write with no record that it still needs
  to sync.
- **Tombstones**, so a document deleted offline doesn't come back when a remote
  update arrives.
- **Hybrid logical clocks** instead of wall-clock last-write-wins, which on
  skewed device clocks silently discards real writes.
- Last-write-wins by default, overridable per conflict via
  `sync.resolve`.

`pull()` fetches pages until the remote is drained. Return `hasMore` if the remote knows whether another
page follows; without it, pulling stops at the first empty page.

Deletes sync whether made by id or by query (`deleteOne`), and so do batched writes
(`db.transaction()`). `wipe()` doesn't: it clears a collection on this device only.

A **unique index** can collide during a pull, when two devices create different documents with the same
value. `pull()` then throws and keeps its cursor, so sync stops at that change until one of the documents is
changed. Only declare an index unique if the remote enforces the same rule.

`push()` failures leave the batch queued, so the remote must treat
`(collection, id, hlc)` as **idempotent** — re-delivery is the designed failure
mode, because the alternative is losing writes.

`PSHPostgresSchema.schemaFor(collection, indices)` emits the matching Postgres
DDL (jsonb + `STORED` generated columns), so both sides come from one set of
index declarations. It emits; it doesn't apply.

See [ADR 003](docs/adr/003-sync-layer.md) for the full design, including what's
still open (tombstone GC, retry backoff, nodeId provenance).

## Development

```sh
pnpm install
pnpm test       # jest, against an in-memory fake SQLite driver (see tests/support/FakeSQLite.ts)
pnpm lint
pnpm build
```

`PSHBetterSQLiteDriver` is the exception: its tests run the real cipher against real files.

The real `react-native-sqlite-2` driver only runs inside a React Native runtime, so unit tests exercise
`PSHDatabase`/`PSHCollection` against `tests/support/FakeSQLite.ts`, a minimal in-memory driver that
implements the same transaction/executeSql shape. This means test coverage runs entirely under plain
Jest/Node, no device or simulator required.

## Status

The local storage layer is implemented and tested (enforced coverage, CI on Node 22/24).

On mobile, encryption has its driver and key seam in place, but has not been verified on a device — the
unit tests mock op-sqlite and stop at the adapter boundary. The Node driver is tested on Linux against the
real cipher; it has not been run inside Electron.

Sync is implemented -- outbox, tombstones, hybrid logical clocks, conflict resolution and Postgres
schema generation -- but has not been run against a real remote. Tombstone garbage collection and retry
backoff are not done; see [ADR 003](docs/adr/003-sync-layer.md).

Design decisions live in [docs/adr](docs/adr): [realized index columns](docs/adr/001-realized-index-columns.md),
[at-rest encryption](docs/adr/002-at-rest-encryption.md), [sync](docs/adr/003-sync-layer.md).
`CODE_REVIEW_AND_PLAN.md` has the original review and roadmap.

## License

MIT
