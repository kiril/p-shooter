/**
 * One document-level change, in the form it crosses the wire.
 *
 * This is the only shape a transport ever sees. It carries the whole document
 * rather than a diff: the storage layout is a JSON blob per row, so a diff
 * would have to be reconstructed on both sides for no gain at these sizes.
 */
export interface PSHChange {
  collection: string
  id: string
  op: 'upsert' | 'delete'
  /** Hybrid logical clock timestamp -- the version, and the basis for conflict resolution. */
  hlc: string
  /** Serialized document. Absent for a delete. */
  json?: string
}

/**
 * The consumer's half of sync: how changes actually travel.
 *
 * Deliberately just two methods. p-shooter does not know the endpoint, the
 * auth scheme, the retry policy, or whether the remote is push- or
 * poll-driven, and baking any of that in would make it both untestable and
 * wrong for most consumers. The library keeps durability, ordering and
 * conflict resolution -- the hard half. The network is the easy half and it's
 * yours.
 */
export interface PSHSyncTransport {
  /**
   * Hands off a batch of local changes, oldest first.
   *
   * Resolve only once the remote has *durably* accepted them: the local outbox
   * rows are deleted on resolution. Throwing leaves the batch queued for a
   * later attempt, so the remote must treat `(collection, id, hlc)` as
   * idempotent -- re-delivery is the designed failure mode, since the
   * alternative is losing writes.
   */
  push(changes: PSHChange[]): Promise<void>

  /**
   * Fetches remote changes after `cursor` (null on first ever call).
   *
   * The cursor is opaque to p-shooter and defined entirely by the remote --
   * a sequence number, a timestamp, a page token, whatever the backend uses.
   * It is persisted locally and handed back unchanged.
   *
   * Pages are fetched until the remote is drained. Set `hasMore` if the remote
   * knows whether another page follows. Without it, pulling continues until a
   * page comes back empty or the cursor stops moving, which costs one extra
   * request.
   */
  pull(cursor: string | null): Promise<{ changes: PSHChange[], cursor: string, hasMore?: boolean }>
}

/**
 * Decides which side wins when both have changed a document.
 *
 * The default is last-write-wins by HLC, which is the right default and the
 * wrong answer often enough that this hook isn't optional -- "the remote is
 * authoritative for orders, the device is authoritative for drafts" is an
 * ordinary requirement that no generic rule expresses.
 *
 * `local` is null when the document doesn't exist locally (or only as a
 * tombstone, in which case `localHlc` is the delete's timestamp).
 */
export type PSHConflictResolver = (conflict: {
  collection: string
  id: string
  local: PSHChange | null
  remote: PSHChange
  localHlc: string | null
}) => PSHChange

/** A queued local change awaiting push, as stored in `_psh_outbox`. */
export interface PSHOutboxEntry extends PSHChange {
  seq: number
  attempts: number
}

export interface PSHSyncConfig {
  /**
   * Identifies this device in HLC timestamps. Must be stable for the life of
   * the installation and unique across devices -- two devices sharing a nodeId
   * can mint identical timestamps and the tiebreaker stops working.
   *
   * May not contain `-` (the HLC field separator).
   */
  nodeId: string
  /** Max changes handed to a single transport.push(). Defaults to 100. */
  batchSize?: number
  /** Overrides last-write-wins conflict resolution. */
  resolve?: PSHConflictResolver
}
