# Changelog

## Unreleased

### Added

- **`PSHBetterSQLiteDriver`**, an encrypted driver for Node and Electron over
  `better-sqlite3-multiple-ciphers` (SQLCipher 4 format), exported from the new
  `p-shooter/node` entry point. Like the op-sqlite driver, it refuses to open
  rather than fall back to plaintext.
- `PSHSyncTransport.pull` may return `hasMore`.

### Fixed

- **Batched writes never synced.** `PSHTransaction` stored documents without an
  outbox entry or a version. It now writes exactly what `save()` does.
- **`deleteOne` never synced.** It deleted locally without a tombstone or an
  outbox entry, so the documents came back on the next pull. `wipe()` is still
  local only, now by documented design.
- **A unique index collision overwrote another document.** Saving a document
  whose unique value another one already held replaced that one's content, and
  the saved document didn't exist. The save now fails with a UNIQUE constraint
  error. A pulled change that collides fails too, and stops the pull there.
- **`sync()` pulled only one page** and reported success with changes still
  waiting. It now pulls until the remote is drained.

- **Collections indexing the same field shared one index.** Index names didn't
  include the collection, so only the first was created. The others ran without
  an index, and a `unique` one was never enforced. Names are now
  `"users(email)"` or `"users(email) unique"`, in the Postgres DDL too, so
  switching `unique` on an existing index takes effect as well.

  Existing SQLite databases are migrated on first open. If a collection already
  holds duplicates that its unique index should have refused, `connect()` now
  fails with a UNIQUE error. To repair it, connect with that index declared not
  unique, remove the duplicates with `db.dedupe()`, and connect again. An existing
  Postgres schema gets the new indexes and keeps the old ones, which you can
  drop.
- **`wipe()` reported success when its delete failed.** It now throws.
- **A write could be lost with op-sqlite.** One made while a transaction was
  open could run inside it, and be rolled back with it after `save()` had
  already resolved. The driver now holds it back until the transaction ends.
- The error for a row with no id no longer contains the document.

### Changed

- package.json has an `exports` map. `p-shooter`, `p-shooter/node` and
  `p-shooter/dist/*` resolve; other deep imports don't.
- `react-native` is an optional peer dependency, so that Node and Electron apps
  aren't made to install it.
- `PSHTransaction`'s constructor takes the `PSHDatabase`, not its driver, and
  its `sqlDb` property is gone. Code using `db.transaction()` isn't affected.

## 0.2.0

First release since 0.1.30. Everything below was unreleased until now — the
published 0.1.30 still contains all ten bugs listed under *Fixed*.

### Breaking

- **The SQLite driver is no longer a direct dependency.** `react-native-sqlite-2`
  and `@op-engineering/op-sqlite` are both *optional* peer dependencies now, and
  you install whichever you use:

  ```sh
  pnpm add react-native-sqlite-2            # unencrypted (previous behaviour)
  pnpm add @op-engineering/op-sqlite        # encrypted, SQLCipher
  ```

  No code change is needed — `PSHDatabase.connect({ name })` still opens
  react-native-sqlite-2 exactly as before. Only the install step changes.

  This is what takes the production dependency tree from 28 known advisories
  (1 critical, 18 high — `react-native-sqlite-2` → `websql` → `sqlite3` →
  `node-gyp` → `tar`) to **zero**. Neither driver is statically imported any
  more, so the one you don't install is never loaded.

- **Index columns are now SQLite generated columns.** Databases written by an
  earlier version are migrated automatically on first open: the old plain
  columns are dropped and rebuilt as generated ones. No action required, but it
  is a schema change and it is not reversible by downgrading.

### Added

- **At-rest encryption** via `PSHOpSQLiteDriver` (op-sqlite + SQLCipher), with
  `PSHKeyProvider` as the key-custody hook — intended for a 256-bit DEK held in
  the Keychain/Keystore behind a biometric prompt. `PSHDatabase.connect()` takes
  an optional `driver` factory.

  It **refuses to open** when given a key on a build without SQLCipher, because
  op-sqlite silently ignores `encryptionKey` there and writes plaintext.

  This is AES-256 but **not** a FIPS-validated module, so it does not satisfy
  CJIS. Not verified on a device.

- **Sync** (`config.sync`, off by default): an outbox written in the same
  transaction as every document change, tombstones for offline deletes, hybrid
  logical clocks instead of wall-clock LWW, conflict resolution with a
  `resolve` hook, and `PSHPostgresSchema` to emit the matching Postgres DDL.
  Transport is yours — `PSHSyncEngine` takes a two-method `PSHSyncTransport`.
  Not yet run against a real remote.

- A test seam (`PSHDatabase.forTesting`, `PSHSQLDriver`) that makes the library
  testable without a React Native runtime. 195 tests, enforced coverage, CI on
  Node 22/24. There were none before.

- `README`, `LICENSE`, ESLint flat config, Prettier config, and ADRs in
  `docs/adr/`.

### Fixed

- **Live queries disagreed with `find()`.** `onQuery`/`useFresh` decide
  membership in JS while `find()` goes to SQL, and the two engines diverged in
  two ways: a query on a nested promoted column (`address__geo__lat`) did a flat
  property lookup that could never match, so such live queries silently never
  fired; and strict `===` ignored the column affinity SQLite applies, so a
  document SQL matched was rejected in memory. Both now agree.
- Index columns were created with no SQL type, so every one had BLOB affinity
  and numeric range queries and ordering were not guaranteed.
- Nested index paths used `String.replace`, which substitutes only the first
  match — any path deeper than one level produced a column name containing a
  literal dot.
- Declaring an index on an already-populated collection indexed none of the
  existing rows, because an added column is NULL on existing rows and nothing
  backfilled it. Generated columns compute from `json`, so they are correct
  immediately.
- `PSHCollection.initialize()` could return without settling, hanging every
  awaiting caller.
- `PSHDatabase.connect()` cached a rejected promise forever, so one failure
  poisoned that database name for the life of the process.
- `PSHTransaction.execute()` didn't await table creation, so a batch touching an
  untouched collection could fail with "no such table".
- `findOne()` deleted rows as a side effect of a read; that repair behaviour is
  now an explicit, logged `dedupe()`.
- `unwrap()` fabricated the literal id `'WTAF'` for a row with no id instead of
  throwing.
- `toWrite()` baked the locally-derived `saved` timestamp into the JSON blob
  destined for the remote.
- `useFresh`'s `error` channel never fired; `onDoc`/`onQuery` now take an
  `onError` callback instead of swallowing listener errors.
- `toSQLQueryable` interpolated caller-supplied keys and operators into SQL with
  no validation; both are now checked against an allowlist.
- `PSHTransaction.add()` discarded the caller's id and wrote a new row under a
  fresh uuid, making the batch API unusable for updates.
- `in`/`not in` compared against the `[operator, operand]` tuple rather than the
  operand list, so they never matched as intended.
- Rollup externals listed only react/react-native, so every other dependency —
  including both native-module wrappers — was inlined into the published bundle.
  Bundle: 275KB → 48KB.

### Known gaps

- Encryption is unverified on a device; sync is unverified against a real remote.
- Tombstones accumulate forever (GC needs an acknowledged watermark from the
  remote). `attempts` is recorded but nothing acts on it, so an unsendable
  change retries indefinitely. `nodeId` is supplied by the caller and unvalidated.
