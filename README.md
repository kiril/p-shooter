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
native module for Electron's ABI. The library publishes no prebuilt binary for the newest Electron versions, so
that rebuild may compile it, which needs a C++ toolchain.

Two things to be clear about:

- This is AES-256 but **not** a FIPS 140-2/3 validated module, on either platform. If your compliance
  regime requires one, you need a commercial SQLCipher FIPS build — see
  [ADR 002](docs/adr/002-at-rest-encryption.md).
- Encryption is **at rest only**. Anything leaving the device is outside this boundary.

## Batches

`db.transaction()` saves and deletes across collections in one SQLite transaction: all of it commits, or none
of it does.

```ts
const tx = db.transaction()
tx.add(db.col('users'), { id: 'u2', collection: 'users', email: 'b@c.com' })
tx.remove(db.col('users'), 'u1')
await tx.execute()
```

A batch emits no events, so live queries (`useFresh`, `onDoc`, `onQuery`) don't see it until something else
changes.

## Sync

p-shooter doesn't sync by itself. To put it under a sync client, store what the client hands you with
`db.transaction()`, so that documents, queue and cursor commit together. A sync engine is designed but not
built: see [ADR 004](docs/adr/004-server-authoritative-sync.md).

`PSHPostgresSchema.schemaFor(collection, indices)` emits the Postgres DDL matching a collection (jsonb +
`STORED` generated columns), so both sides can come from one set of index declarations. It emits; it doesn't
apply.

## Development

```sh
pnpm install
pnpm test       # jest, against an in-memory fake SQLite driver (see tests/support/FakeSQLite.ts)
pnpm lint
pnpm build
```

`PSHBetterSQLiteDriver` is the exception: its tests run the real cipher against real files.
`pnpm test:electron` (after `pnpm build`) also installs the packed package in an empty Electron app and runs
the driver there; CI does this on Windows.

The real `react-native-sqlite-2` driver only runs inside a React Native runtime, so unit tests exercise
`PSHDatabase`/`PSHCollection` against `tests/support/FakeSQLite.ts`, a minimal in-memory driver that
implements the same transaction/executeSql shape. This means test coverage runs entirely under plain
Jest/Node, no device or simulator required.

## Status

The local storage layer is implemented and tested (enforced coverage, CI on Node 22/24).

On mobile, encryption has its driver and key seam in place, but has not been verified on a device — the
unit tests mock op-sqlite and stop at the adapter boundary. The Node driver is tested against the real
cipher, in Node on Linux and inside Electron 44 on Windows.

There is no sync engine yet; [ADR 004](docs/adr/004-server-authoritative-sync.md) has the design.

Design decisions live in [docs/adr](docs/adr): [realized index columns](docs/adr/001-realized-index-columns.md),
[at-rest encryption](docs/adr/002-at-rest-encryption.md),
[the removed sync layer](docs/adr/003-sync-layer.md), [the planned one](docs/adr/004-server-authoritative-sync.md).
`CODE_REVIEW_AND_PLAN.md` has the original review and roadmap.

## License

MIT
