# ADR 001 — Index columns are computed by SQLite, not by application code

**Status:** Accepted, implemented (`18e520a`)

## Context

Every declared index promoted a JSON field to its own SQL column. The write
path did the promotion itself: `toWrite()` walked each declared index path
with `_.get(ob, path)` and spliced the values into both the `INSERT` column
list and the `ON CONFLICT ... SET` clause.

Two problems with that. The promoted column and the `json` blob it came from
were separate facts that had to be kept in agreement by code that ran on
every single write — and more concretely, `ALTER TABLE ... ADD COLUMN` leaves
every *pre-existing* row `NULL`, and nothing ever backfilled it. Declaring an
index on an already-populated collection silently indexed none of the rows
already in it.

## Decision

Index columns are SQLite `VIRTUAL` generated columns derived from `json`:

```sql
ALTER TABLE users ADD COLUMN address__geo__lat REAL
  GENERATED ALWAYS AS (json_extract(json, '$.address.geo.lat')) VIRTUAL
```

`toWrite()` writes only `(id, json, date)`. There is one source of truth for a
promoted value, and it is the document.

## Constraints (each verified against SQLite, not assumed)

| Constraint | Why it matters here |
|---|---|
| `VIRTUAL` only — `ADD COLUMN ... STORED` fails on a non-empty table (*"cannot add a STORED column"*) | Columns are added lazily, long after rows exist. No cost: the index b-tree is materialized either way, so reads still hit an index. |
| `PRAGMA table_info` does not report generated columns; only `table_xinfo` does (`hidden`: 0 ordinary, 2 virtual, 3 stored) | Both `columns()` and `describe()` must use `table_xinfo`. Otherwise `create()` re-adds every index column on every call — silently, since `try()` swallows the error — and `describe()` hides index columns from callers. |
| Generated columns reject `INSERT` | Dropping them from `toWrite()` is mandatory, not just tidier. |
| `DROP INDEX` must precede `DROP COLUMN` | Otherwise: *"error in index … after drop column"*. Matters when an index declaration changes. |
| Declared type sets column affinity | This is what makes an `INT`/`REAL` index sort and range-compare numerically. The type is now load-bearing rather than decorative. |

## Platform availability

Generated columns need SQLite 3.31+. Both targets clear it comfortably:

- **Android** — 3.49.0, *bundled* via `com.github.requery:sqlite-android`, so it is independent of OS version.
- **iOS** — links the system `libsqlite3`; RN 0.80.3 floors the deployment target at iOS 15.1, which ships SQLite 3.36+.

Note the iOS version is an OS-dependent floor rather than something we
control. ADR 002 removes that dependency as a side effect of bundling
SQLCipher.

## Consequences

- Index names carry the collection: `"users(email)"`. SQLite has one namespace
  for all indexes in a database, so naming them by field alone meant only the
  first collection to index a field got one.
- Declaring an index retroactively indexes existing rows correctly. This is
  the main win and it is not achievable with application-side extraction.
- Migration required, and implemented: a database written by the previous
  layout has these as ordinary columns (`hidden === 0`) that the old write
  path populated by hand. Left in place they would still exist — so `create()`
  would skip them — but no longer be written, freezing at a stale value while
  the document moved on. An index quietly returning wrong rows is worse than a
  hard failure, so `create()` detects and rebuilds them.
- **Affinity coerces, and the two query engines can now disagree.** A document
  `{"age": "5"}` lands as integer `5` in an `INT` column, so SQL `WHERE age = 5`
  matches it. The JS `matchesQuery` that drives `onQuery` live subscriptions
  compares `"5" !== 5` and does not. The same document can match in SQL and
  not in memory. **Unresolved** — see Open questions.
- Field paths are validated per segment as bare identifiers before being
  interpolated into the `json_extract` path, consistent with the
  `assertSafeIdentifier` check applied to column names.

## Open questions

1. ~~Which engine is authoritative when SQL affinity and JS strict equality
   disagree?~~ **Resolved in 0.2.0: SQL is authoritative**, and `matchesQuery`
   mirrors it. It now applies the declared column type's affinity to both sides
   of a comparison (passed down as `fieldTypes` from the collection's index
   declarations), matching SQLite's rule that text converts to a number only
   when the conversion is lossless.

   Investigating this turned up a second, worse divergence that this ADR
   missed: queries are keyed by *column* name, so a nested index reads as
   `address__geo__lat`, and `matchesQuery` did a flat property lookup for that
   name on a document that has `address.geo.lat` nested. It could never match,
   so **every live query on a nested index silently fired nothing** while the
   identical `find()` worked. `matchesQuery` now decodes the column name back
   to a document path, preferring a literal property of that name when one
   exists, since the encoding cannot distinguish the two.
2. Should a changed index *declaration* (same path, different declared type)
   trigger the same rebuild path as the plain→generated migration? Today only
   `hidden === 0` triggers it, so a type change is silently ignored.

## Alternatives considered

**Expression indexes** (`CREATE INDEX ... ON users (json_extract(json, '$.a'))`)
with no column at all. Rejected: the planner only uses them when a query
repeats the indexing expression verbatim, so `toSQLQueryable` would have to
emit `json_extract(...)` instead of column names, and callers could no longer
`SELECT` or sort by a readable column name.

**Keeping application-side extraction.** Rejected: it cannot backfill
pre-existing rows, which is the bug that motivated this.
