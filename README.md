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

`react` and `react-native` are peer dependencies — install matching versions in your app.
`@op-engineering/op-sqlite` is an *optional* peer, needed only for the encrypted driver below.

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

Two things to be clear about:

- This is AES-256 but **not** a FIPS 140-2/3 validated module, so it does not satisfy CJIS. Reaching a
  validated posture needs a commercial SQLCipher FIPS build — see
  [ADR 002](docs/adr/002-at-rest-encryption.md).
- Encryption is **at rest only**. Anything leaving the device is outside this boundary.

## Development

```sh
pnpm install
pnpm test       # jest, against an in-memory fake SQLite driver (see tests/support/FakeSQLite.ts)
pnpm lint
pnpm build
```

The real `react-native-sqlite-2` driver only runs inside a React Native runtime, so unit tests exercise
`PSHDatabase`/`PSHCollection` against `tests/support/FakeSQLite.ts`, a minimal in-memory driver that
implements the same transaction/executeSql shape. This means test coverage runs entirely under plain
Jest/Node, no device or simulator required.

## Status

The local storage layer is implemented and tested (120 tests, enforced coverage, CI on Node 22/24).

Encryption has its driver and key seam in place, but has not been verified on a device — the unit tests
mock op-sqlite and stop at the adapter boundary.

The remote sync half (mirroring to Postgres/RDS) is designed but not implemented. Design decisions live
in [docs/adr](docs/adr): [realized index columns](docs/adr/001-realized-index-columns.md),
[at-rest encryption](docs/adr/002-at-rest-encryption.md), [sync](docs/adr/003-sync-layer.md).
`CODE_REVIEW_AND_PLAN.md` has the original review and roadmap.

## License

MIT
