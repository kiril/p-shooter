# p-shooter: Code Review & Development Plan

> **Status (2026-08-21).** Phases 0–4 are done and on `main`. Findings #1–#10
> are fixed, each with a regression test; the suite is at 102 tests with
> coverage enforced in CI (lint, typecheck, test, build on Node 22/24).
>
> Two things changed shape after this document was written, and the decisions
> live in ADRs rather than here:
>
> - **Index columns are now computed by SQLite** as `VIRTUAL` generated columns
>   rather than destructured in application code on every write — see
>   [ADR 001](docs/adr/001-realized-index-columns.md). This also fixed a bug
>   this review missed: a promoted column added by `ALTER TABLE` is `NULL` on
>   every pre-existing row and was never backfilled, so an index declared
>   against a populated collection silently indexed none of it.
> - **At-rest encryption** is planned via SQLCipher, which requires replacing
>   `react-native-sqlite-2` (it links the system `libsqlite3` on iOS and cannot
>   be given encryption hooks) — see
>   [ADR 002](docs/adr/002-at-rest-encryption.md). Note this is deliberately
>   *not* FIPS-validated, so not CJIS-audit compliant; that trade-off is
>   recorded in the ADR.
>
> - **Phase 5 (sync) is implemented** -- outbox, tombstones, hybrid logical
>   clocks, conflict resolution, and Postgres schema generation, per
>   [ADR 003](docs/adr/003-sync-layer.md). Not yet run against a real remote;
>   tombstone GC and retry backoff remain open.
>
> The "Development plan" section below is kept as written for historical
> context.

Scope: full `src/` (17 files, ~30KB), `package.json`, `tsconfig.json`, `jest.config.js`, `rollup.config.js`. `tests/` is empty — zero test files exist despite Jest being wired up. `src/sync/` is an empty directory — the remote-sync layer that's the actual stated purpose of the project (mirroring to RDS/Postgres) isn't implemented in this repo yet. No ESLint config file exists anywhere despite `eslint` being a devDependency and `package.json` defining a `lint` script — running `pnpm lint` today fails outright (ESLint 9 requires flat config).

## Architecture

`PSHDatabase` owns a `PSHSQLiteWrapper` (thin promise wrapper over `react-native-sqlite-2`'s callback-based WebSQL-style API) and a map of `PSHCollection`s. Every collection is a single SQLite table with three fixed columns (`id`, `json`, `date`) plus dynamically-added columns for declared indexes, extracted from the JSON at write time via dot-path lookup. `PSHEventsLight` (an `eventemitter3` wrapper) gives write/delete notifications per collection and per document, which `useFresh` and `PSHCollection.onQuery`/`onDoc` build on for live-query semantics. This "universal json column + promoted index columns" layout is clearly designed to mirror onto a Postgres table with a `jsonb` column plus generated/indexed columns — sound design, but the sync half doesn't exist here yet.

## Correctness bugs (confirmed by reading, not yet reproduced with a test — see Phase 2)

1. **Indexed columns are created with no type.** `PSHDatabase.create()` computes `indexColumns` with both `name` and a SQL `type` (via `PSHIndexing.toColumns` → `dataTypeToColumnType`), but the actual DDL only uses the name:
   `this.sqlDb.try(\`ALTER TABLE ${colName} ADD COLUMN ${colDef.name}\`)` (PSHDatabase.ts:117). `colDef.type` is computed and then discarded. Every promoted index column ends up untyped (BLOB affinity), defeating the whole point of declaring `INT`/`REAL`/`V32` on an index — numeric range queries and correct sort order on those columns are not guaranteed. Trivial fix, but worth a regression test since it's silent (no error, just wrong affinity).

2. **Nested index paths break.** `indexPathToField`/`fieldToIndexPath` in `PSHIndexing.ts:5-6` use `String.prototype.replace(str, str)`, which only replaces the *first* match: `"a.b.c".replace('.', '__')` → `"a__b.c"`, not `"a__b__c"`. Any index on a path more than one level deep (e.g. `address.geo.lat`) produces a column name containing a literal dot, which is either invalid SQL or silently wrong once round-tripped back through `fieldToIndexPath`. Needs `.replaceAll` (or a split/join), plus a test with a 3+ level path.

3. **`PSHCollection.initialize()` can hang forever.** When `outdated` is true and the guard `this._initialized > this.db.initialized` is also true, the executor returns without calling `resolve`/`reject` (PSHCollection.ts:46-51). Any caller doing `await col.initialize()` (i.e. every public method on the collection) hangs indefinitely on that path. Low-frequency trigger (requires a `db.reset()` race), but a hang is worse than a thrown error — should resolve immediately in that branch.

4. **`PSHDatabase.connect()` permanently caches a rejected promise.** The static `_promises[name]` cache (PSHDatabase.ts:20-33) is never cleared on failure. If `PSHSQLiteWrapper.connect` or `initialize()` rejects once, every subsequent `PSHDatabase.connect({name})` call for that name returns the same dead rejected promise for the lifetime of the process — no retry is possible short of an app restart.

5. **`PSHTransaction` doesn't wait for table creation.** `add()` calls `col.initialize()` but doesn't await it (PSHTransaction.ts:24); `execute()` never awaits it either, it just runs `sqlDb.transaction(writeAll)` directly. If a collection hasn't been touched elsewhere first, a batched write can throw "no such table" mid-transaction. `execute()` should `await Promise.all(this.toAdd.map(a => a.ref.collection.initialize()))` (or equivalent) before building the batch.

6. **`findOne` deletes rows as a side effect of what looks like a read.** `PSHDatabase.findOne` (PSHDatabase.ts:143-155), on finding more than one match, deletes all but the first *before returning*. A plain lookup silently destroying data because a query unexpectedly matched N rows (e.g. from a bug elsewhere, or an index the caller assumed unique) is a dangerous implicit behavior for a method named `findOne`. At minimum this needs to be pulled out into an explicit `repairDuplicates()`/`dedupe()` call so it's opt-in and logged, not a hidden side effect of every read.

7. **`unwrap()` fabricates a fake id on missing data.** `id: wrapper.id || 'WTAF'` (PSHDatabase.ts:224) — looks like a leftover debug placeholder. If a row ever has a null/empty id, this silently returns an object with the literal id `"WTAF"` instead of throwing, which will then get written back downstream and pollute the store. Should throw.

8. **`toWrite` bakes the local `saved` timestamp into the JSON blob it plans to sync.** `JSON.stringify({ ...ob, id })` includes `ob.saved` if present (PSHDatabase.ts:194); on every read, `unwrap()` overwrites it anyway (`saved: wrapper.date`), so it's inert locally — but since this same `json` column is meant to mirror into Postgres, a stale, locally-computed `saved` value is now sitting inside the canonical JSON payload on the remote side too, which is actively misleading for anything reading the Postgres `json` column directly. Strip `saved` (and any other locally-derived fields) before serializing: `const { saved, ...rest } = ob`.

9. **`useFresh`'s `error` return value is dead.** The hook (`hooks/useFresh.ts`) declares `[error, setError]`, resets it to `null` on every effect run, and never calls `setError` again. `PSHCollection.onDoc`'s callback errors are swallowed into `maybeError`, which is a no-op unless `setDebug(true)` was called — so by default, listener callback exceptions are invisible, and `useFresh`'s advertised error channel never fires. Anyone consuming `{ data, error }` and branching on `error` has a false sense of error handling.

10. **SQL is built by raw string interpolation of caller-provided keys, not just values.** `toSQLQueryable` (shared.ts:28-35) interpolates the query's *keys* and, for tuple conditions, the *operator* directly into the SQL string — only the value is parameterized. `PSHDatabaseQueryOperator` constrains this at the TypeScript layer, but nothing stops a runtime string built from untyped/parsed data (e.g. any query built from data that ultimately originated on the sync side) from carrying an arbitrary operator or key straight into the SQL text. Given this library's whole reason for being is bridging to a remote system, this needs an allowlist check (operator ∈ known set, column name matches `^[a-zA-Z_][a-zA-Z0-9_]*$`) before interpolation, not just a compile-time type.

## Fragility / design smells (lower severity, worth fixing but not urgent)

- `PSHDatabase.dbName` reaches into `this.sqlDb.sqlDb._db._name` (PSHDatabase.ts:49) — an undocumented private field of `react-native-sqlite-2`'s internal object, not part of its typed API. A minor version bump of that dependency can silently break this. Track the name explicitly in `PSHSQLiteWrapper` instead of reaching through it.
- Column/field names with dots collide with the encoding scheme (`indexPathToField`/`fieldToIndexPath` use `__`/`___` as separators with no escaping), and reserved SQL keywords used as JSON field names (`order`, `group`, etc.) will produce invalid `ALTER TABLE ... ADD COLUMN` statements since identifiers are never quoted.
- `PSHDatabase.reset()`'s drop-then-retry-in-reverse-order loop (PSHDatabase.ts:77-92) reads like a workaround for FK-ordering issues, but the schema here has no foreign keys — worth a comment explaining why it exists, or removing it if it's dead defensive code.
- `react` and `react-native` are listed in `dependencies` *and* `peerDependencies` *and* `devDependencies` in `package.json`. For a library, they belong only in `peerDependencies` + `devDependencies` — leaving them in `dependencies` means consumers can end up with a second copy installed, which is a classic source of "invalid hook call" / duplicate-React-instance bugs in RN apps.
- Stray `tsconfig.json~` editor backup file is committed to the repo.

## Testability gap (the reason there are zero tests)

`PSHDatabase`'s constructor is `private`; the only entry point is `PSHDatabase.connect()`, which goes straight to `PSHSQLiteWrapper.connect()` → `SQLite.openDatabase(...)` from `react-native-sqlite-2`, a native module. `jest.config.js` runs with `testEnvironment: 'node'` — there is no RN bridge in that environment, so the real driver cannot run there at all. Before any unit test of `PSHCollection`/`PSHDatabase` logic can exist, the code needs a seam to inject a fake SQL backend. `PSHSQLiteWrapper`'s own constructor already accepts any `WebsqlDatabase`-shaped object, so the fix is narrow: expose a way to construct a `PSHDatabase` from an already-built `PSHSQLiteWrapper` (bypassing the static `connect()`/native-module path), and write a small in-memory fake implementing just the `transaction(callback, errorCb, successCb)` / `executeSql(sql, args, onSuccess, onError)` shape — either hand-rolled over an in-memory SQL engine, or backed by `better-sqlite3` (fast, synchronous, real SQL semantics, trivial to adapt to the callback shape) for tests only. This unlocks real assertions on the actual SQL being generated, not just mocked-out behavior.

## Development plan

**Phase 0 — Hygiene (small, do first)**
Remove `tsconfig.json~`; move `react`/`react-native` out of `dependencies`; add a root `.eslintrc`/`eslint.config.js` (flat config, since `eslint@9` + `@typescript-eslint@8` are already the pinned versions) so `pnpm lint` runs at all; add `.prettierrc` matching whatever style the existing code implies (single quotes, no semicolons); add a minimal `README.md` and confirm `LICENSE` matches the `MIT` claim in `package.json`.

**Phase 1 — Testability seam**
Add `PSHDatabase.forTesting(sqlDb: PSHSQLiteWrapper, config?)` (or loosen the constructor) so tests can construct a database without going through the native driver. Build a `tests/support/FakeSQLite.ts` in-memory driver (either hand-rolled or `better-sqlite3`-backed) implementing the same transaction/executeSql surface `PSHSQLiteWrapper` expects. This is the prerequisite for everything in Phase 2 — budget real time here, it's the highest-leverage piece of work in this plan.

**Phase 2 — Unit tests, by module**
`PSHIndexing`: path↔field round-tripping including 2+ level nesting (this will fail today — bug #2), compound index field-name generation, `make()` for all three input shapes (string, basic, compound). `shared.ts`: `toSQLQueryable` for every operator including `in`/`not in`/`like`, `matchesQuery` for every operator against edge values (`null`, `0`, missing key), and an explicit test asserting rejected/escaped behavior for a malformed key or operator once bug #10 is fixed. `PSHDatabase`: `create()` asserts column types actually applied (bug #1) via `PRAGMA table_info`; `toWrite()`/`save()`/`get()` round-trip; `save()` doesn't leak `saved` into the stored JSON (bug #8) — assert on the raw stored `json` string, not just the unwrapped object; `findOne()` dedup behavior explicitly, once it's split out per bug #6; `connect()` failure doesn't permanently poison the cache (bug #4). `PSHCollection`: `initialize()` never hangs on the outdated/skip path (bug #3), `onDoc`/`onQuery` fire on relevant writes and don't fire on irrelevant ones, `onQuery` correctly evicts a doc that's written out of the query's match set (this is exactly what commit `711f362` claims to fix — good candidate for a regression test that pins the behavior). `PSHTransaction`: `execute()` succeeds against a collection that hasn't been touched yet (bug #5), `executeBatch`/`executeAsyncBatch` batch-size boundaries (exactly `batchSize`, `batchSize - 1`, `batchSize + 1`). `useFresh`: use `@testing-library/react-hooks` (already have `@testing-library/react-native`) to assert `data` updates on write events and — once wired up — that `error` actually populates on a listener failure.

Target: every file in `src/` has a corresponding spec; `collectCoverageFrom` in `jest.config.js` already scopes coverage correctly, so add a coverage threshold (`coverageThreshold` in Jest config) once the above lands, e.g. 80% lines/branches, enforced in CI so it can't silently regress back to zero.

**Phase 3 — Fix the confirmed bugs**
Work through findings #1–#10 above, each with the regression test from Phase 2 landing in the same PR as the fix, not after.

**Phase 4 — Lint depth**
Beyond just having a working config: enable `@typescript-eslint/no-floating-promises` (this codebase has several fire-and-forget async calls — `col.initialize()` in `PSHTransaction.add()` is exactly the shape this rule catches) and `@typescript-eslint/switch-exhaustiveness-check` (would have caught the missing `default` cases in `matchesQuery`'s operator switch and `dataTypeToColumnType`). Wire `pnpm lint` and `pnpm test` into a required CI check (no `.github/workflows` exist today).

**Phase 5 — Sync layer design**
This is the part that doesn't exist yet and is the actual point of the project per your description. Before writing code, this needs its own short design doc covering: transport (poll vs. push, batch size), conflict resolution (the `date`/`saved` column suggests last-write-wins by timestamp is the intended default — make that explicit and decide what happens on clock skew between local device and RDS), how index-column DDL on the Postgres side stays in lockstep with `PSHDatabase.create()`'s dynamic `ALTER TABLE`s on the SQLite side (today that logic exists only for SQLite), what happens to a row deleted locally while offline vs. a row updated remotely in the same window, and how the JSON-blob pollution issue in finding #8 gets resolved before it round-trips to Postgres. I'd treat this as a separate spec/ADR before Phase 5 code starts — happy to draft that next if useful.

## Suggested immediate next step

Given the size of this codebase (~30KB), Phases 0–3 are a few days of focused work, not a big lift, and they unblock everything else — recommend doing them before starting any new feature work (including the sync layer), since right now there is no safety net for the bugs already found or ones a sync layer would introduce.
