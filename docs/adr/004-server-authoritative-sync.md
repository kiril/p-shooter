# ADR 004 — Server-authoritative sync

**Status:** Accepted, not implemented. Supersedes [ADR 003](003-sync-layer.md).
A throwaway prototype of the core rules passed randomized tests against
simulated remotes (see *Evidence*).

## Context

ADR 003 versioned whole documents with a hybrid logical clock on each device.
That loses one of two edits to different fields of a document, and it only earns
its complexity when no server decides the order. The backends this library is
meant to sit in front of can all decide it.

What doesn't change: the consumer owns the network, the library owns durability,
and the back-end stays swappable.

## Decision

Keep a confirmed copy from the server and a queue of local changes. The document
an app sees is the second applied over the first.

| Layer | Owns | Never knows about |
|---|---|---|
| Store | Documents, indexes, queries, encryption, atomic batches | Versions, queues, networks |
| Sync engine | Queue, confirmed copies, cursor, rebuilding the visible document | Endpoints, auth, when to run |
| Transport (the consumer's) | Requests, auth, mapping to the back-end | Local state |

The collection table always holds the visible document, so `find()`, indexes and
live queries include unsent edits. A confirmed copy is kept beside it only while
the document has queued changes.

### Transport

```ts
interface PSHSyncTransport {
  push(changes: PSHMutation[]): Promise<PSHPushResult[]>
  pull(cursor: string | null): Promise<PSHPullPage>
  subscribe?(onChange: () => void): () => void   // a nudge to pull
}

interface PSHMutation {
  mutationId: string            // the same on every retry
  collection: string
  id: string
  baseVersion: string | null    // opaque: a revision, an ETag, a timestamp
  ops: PSHFieldOp[]             // for a back-end that merges fields
  doc: object | null            // for a back-end that stores whole documents
}

type PSHPushResult = { mutationId: string } & (
  | { status: 'accepted' }
  | { status: 'conflict' }                     // pull, reapply, send again
  | { status: 'rejected', reason: string })    // drop it and tell the app

interface PSHPullPage {
  changes: { collection: string, id: string, version: string, doc: object | null }[]
  cursor: string
  hasMore: boolean
  reset?: boolean               // the cursor is too old: this is a full reload
}
```

Sending both `ops` and `doc` is what keeps the back-end swappable. One that can
merge applies the ops. A plain one stores `doc` if `baseVersion` still matches,
and the engine reapplies the edit when it doesn't.

### Rules

1. **The server's order is the truth.** A pulled document replaces the confirmed
   copy. The device compares no clocks and no versions.
2. **Changes are field ops.** A save is diffed against the visible document, and
   unsent ops for one document fold together. An array is one value.
3. **A sent change is never edited,** so a retry is identical. Later edits start
   a new change.
4. **An accepted change stays queued until a pull that began after its
   acceptance has finished.** The transport must return the device's own accepted
   writes in that pull. This is what stops an edit from flickering away, without
   the device having to order versions.
5. **A thrown error means retry, with backoff.** Only `rejected` drops a change,
   and it doesn't hold up the others.
6. **A delete is a queued change.** No tombstones, so none to expire.
7. **The last edit to a field to reach the server wins.** A hook can decide
   otherwise.

## Evidence

The prototype ran 800 random scenarios on SQLite: three devices, a quarter of
requests failing, lost responses, restarts, paging and server-side edits. Every
edit to a field with one writer survived, and every device matched the server,
against a remote that merges ops and against one that only compares and sets.
Breaking rule 3, or the rebuild from the queue, made the test fail.

Not covered: a real remote, a device, `reset`, the hook in rule 7, or changes
that span documents.

## Consequences

- `PSHSQLDriver.transaction` can't read, so the engine has to serialize its own
  read-then-write steps.
- Each save reads the current document to diff against it.
- A remote has to offer some version per document and an ordered way to list
  what changed.

## Open questions

1. Changes that must land together across documents.
2. Addressing array elements by id, so two devices can edit one list.
3. A pulled document that collides with a local unique index. ADR 003 stopped
   the pull there.
