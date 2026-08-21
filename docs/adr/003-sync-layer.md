# ADR 003 — Remote-agnostic sync

**Status:** Proposed — not implemented

## Context

The point of the JSON-blob-plus-promoted-columns layout is that it mirrors
cleanly onto a Postgres table with a `jsonb` column and generated columns. None
of that mirroring exists yet.

The design constraint is that **the consumer owns the transport.** p-shooter
does not know the endpoint, the auth scheme, the retry policy, or whether the
remote is push- or poll-driven. Baking any of that in would make the library
untestable and wrong for most consumers.

So the split is: the consumer owns the network; the library owns durability,
ordering, and conflict resolution. The network is the easy half.

## Decision

### Consumer-facing interface

```ts
interface PSHSyncTransport {
  // Hand off a batch of local changes. Resolves when the remote has durably
  // accepted them; throws to retry with backoff (the library keeps the batch).
  push(changes: PSHChange[]): Promise<void>

  // Fetch remote changes after `cursor`. The cursor is opaque to the library
  // and defined entirely by the remote.
  pull(cursor: string | null): Promise<{ changes: PSHChange[], cursor: string }>
}
```

That is the whole surface. Everything below it is the library's job.

### Outbox

An append-only table inside the same database, so a local write and its sync
intent commit in one transaction. Anything else can lose writes on crash.

```sql
CREATE TABLE _psh_outbox (
  seq        INTEGER PRIMARY KEY AUTOINCREMENT,
  collection TEXT    NOT NULL,
  doc_id     TEXT    NOT NULL,
  op         TEXT    NOT NULL,   -- 'upsert' | 'delete'
  hlc        TEXT    NOT NULL,
  json       TEXT,               -- NULL for deletes
  attempts   INTEGER NOT NULL DEFAULT 0
)
```

`seq` gives a total local order for replay. Rows are deleted only after `push`
resolves, so the failure mode is re-delivery, not loss — which means the remote
must treat `(collection, doc_id, hlc)` as idempotent.

### Tombstones

A delete has to be a fact that survives, or an offline delete loses to any
remote update and the row silently comes back. Deletes therefore write a
tombstone (the outbox row is the record; a separate retention table keeps them
past outbox drain) and are garbage-collected only once acknowledged past a
watermark.

### Clocks: HLC, not `Date.now()`

The existing `date` column implies last-write-wins on wall clock. On unsynchronized
device clocks that silently loses real writes — a device 30s fast wins every
conflict until it drifts back. Use a hybrid logical clock, `(wallMs, counter,
nodeId)`, which is comparable, monotonic per node, and degrades to wall-clock
ordering when clocks agree.

This is additive: `date` stays as the local "when was this row written" value
that `unwrap()` already surfaces as `saved`. `hlc` is the ordering fact. Keeping
them separate is deliberate — finding #8 of the original review (a local
`saved` value baked into the blob destined for Postgres) was the first symptom
of conflating "local write time" with "canonical version".

### Conflict resolution

Default last-write-wins by HLC, with an override:

```ts
type PSHConflictResolver = (local: PSHChange, remote: PSHChange) => PSHChange
```

LWW is the right default and the wrong answer often enough that the hook is
not optional.

### Schema lockstep with Postgres

Both sides derive promoted columns from the same JSON, so both sides can be
generated from the same index declarations — this is the payoff of ADR 001:

```sql
-- SQLite (ADR 001)
ALTER TABLE users ADD COLUMN address__geo__lat REAL
  GENERATED ALWAYS AS (json_extract(json, '$.address.geo.lat')) VIRTUAL;

-- Postgres equivalent (json column typed jsonb)
ALTER TABLE users ADD COLUMN address__geo__lat DOUBLE PRECISION
  GENERATED ALWAYS AS ((json #>> '{address,geo,lat}')::double precision) STORED;
```

Two version/type details worth pinning down before writing the generator:

- `STORED`, not `VIRTUAL`. Virtual generated columns only arrived in
  PostgreSQL 18, so `STORED` is the portable choice. The asymmetry with
  SQLite's `VIRTUAL` is harmless — both derive from the same source of truth.
- **The column must be `jsonb`, not `json`.** Postgres requires a generated
  column's expression to be `IMMUTABLE`, and the extraction operators are
  immutable for `jsonb`. This wants verifying against the target server
  version before we commit to generating this DDL, since a non-immutable
  expression fails at `ALTER TABLE` time rather than silently.

Emitting the Postgres DDL from `PSHIndexSpec` is in scope for this work;
*applying* it is not — that's a migration the consumer runs.

## Interaction with encryption (ADR 002)

The outbox lives inside the encrypted database, so queued changes are
protected at rest for free. But **sync is a plaintext egress point**: whatever
`push()` hands the transport has left the SQLCipher boundary. Encryption in
transit is the consumer's responsibility (TLS at minimum), and this needs to be
stated plainly in the docs rather than left for someone to assume.

## Consequences

- Sync becomes fully unit-testable: a fake `PSHSyncTransport` needs no network,
  and the interesting logic (ordering, tombstones, conflicts, retry) is all
  local.
- Three new tables, so a real schema-versioning story is now needed — currently
  `create()` reconciles schema ad hoc per collection.
- The library gains a background scheduler. It should be explicitly driven
  (`sync()` returning a promise) rather than a hidden timer, so consumers keep
  control of when work happens.

## Open questions

1. Per-document or per-field conflict resolution? Per-field merges more
   gracefully but requires per-field HLCs, which multiplies metadata size.
2. Does `pull()` deliver whole documents or diffs? Whole documents are far
   simpler and match the blob layout; diffs matter only if documents get large.
3. Where does `nodeId` come from, and does it survive reinstall? If it doesn't,
   HLC comparability across a reinstall is weakened.
4. Batch sizing: `PSHTransaction` already has a `batchSize` notion — reuse it or
   let the transport advertise its own limit?
