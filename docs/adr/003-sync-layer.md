# ADR 003 — Remote-agnostic sync

**Status:** Superseded by [ADR 004](004-server-authoritative-sync.md), and the
code removed before it was ever published. Kept for its reasoning. Two problems
were built into the design:

- It sent whole documents and let the latest clock win, so when two writers
  changed different fields of one document, one of the edits was lost.
- `push` accepted or failed a whole batch, so one change the remote would never
  take blocked every change after it.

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
  // and defined entirely by the remote. Called until a page comes back empty,
  // or for as long as the remote says `hasMore`.
  pull(cursor: string | null): Promise<{ changes: PSHChange[], cursor: string, hasMore?: boolean }>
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

## Decided during implementation

**Push before pull.** If we pulled first, a remote version of a document just
edited locally would be resolved against state the remote hasn't seen yet, and
a perfectly good local write could lose to a version that predates it. Pushing
first means the remote's view is current before we ask what it thinks.

**Applying a remote change must not re-queue it.** Otherwise every pull
re-queues what it just received and pushes it straight back — two synced
devices echoing the same document at each other forever. The single exception
is a resolver-produced *merge*: a version that exists nowhere else yet, so it
does have to go out, or the merge stays invisible to every other device.
`applyRemote` distinguishes these by reference identity — returning `local`
unchanged is how a resolver says "keep ours".

**Pull is at-least-once, not exactly-once.** The cursor advances only after a
whole page is applied, so an interruption re-fetches rather than skips. Safe
because applying a change is idempotent: resolution compares versions, so a
redelivered change is a no-op the second time. There's a test for that
specifically, since "idempotent" is easy to claim and easy to get wrong.

**Concurrent `sync()` calls share one run.** Two overlapping drains would hand
the same outbox rows to the transport twice.

**Pull drains the remote.** One `pull()` fetches page after page, saving the
cursor after each, so a failure partway keeps the pages already applied. A
transport that reports `hasMore` without moving the cursor is an error: the
alternatives are looping forever or reporting a partial pull as complete.

**Every local write goes through the outbox.** `save`, `delete`, `deleteOne` and
`PSHTransaction` all queue in the same transaction as the write. `wipe` is the
one exception: it clears a local cache, and must not become a remote delete.

**A unique index collision stops the pull.** A remote document whose unique
value a different local document holds can't be stored, and overwriting the
local one would lose data silently. The change fails and the cursor stays put.
Letting `resolve` settle collisions between documents is open.

**Pulled changes emit events.** A pulled change is as real as a local one, so
`useFresh`/`onDoc`/`onQuery` subscribers see it; otherwise the UI silently goes
stale on remote updates.

**Sync is opt-in** (`config.sync`). It costs a transaction per write and three
tables, which isn't worth paying for a purely local store.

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

## Resolved

- **Whole documents, not diffs.** Simpler, matches the blob layout, and diffs
  would have to be reconstructed on both sides for no gain at these sizes.
- **Batch size** is `config.sync.batchSize` (default 100), independent of
  `PSHTransaction`'s — they're unrelated concerns and coupling them would mean
  a transport limit silently changing local write batching.

## Open questions

1. Per-document or per-field conflict resolution? Currently per-document.
   Per-field merges more gracefully but needs per-field HLCs, which multiplies
   metadata size. The `PSHConflictResolver` hook lets a consumer implement
   field-level merging today without the library taking on that cost.
2. Where does `nodeId` come from, and does it survive reinstall? Currently the
   consumer's problem, which is a real gap: two devices sharing a nodeId can
   mint identical timestamps and the tiebreaker stops working. The library
   should probably mint and store one rather than trusting the caller.
3. Tombstone garbage collection is not implemented — they accumulate forever.
   Needs an acknowledged-past watermark before they can be safely dropped, and
   that watermark has to come from the remote.
4. `attempts` is recorded but nothing acts on it. No backoff, no dead-letter
   handling, no cap. A change that can never succeed retries indefinitely.
