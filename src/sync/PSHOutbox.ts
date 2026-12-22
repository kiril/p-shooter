import PSHSQLDriver from '../PSHSQLDriver'
import PSHDeferredWrite from '../PSHDeferredWrite'
import { PSHChange, PSHOutboxEntry } from './PSHSyncTypes'
import { assertSafeIdentifier, maybeLog } from '../shared'

export const OUTBOX_TABLE = '_psh_outbox'
export const TOMBSTONE_TABLE = '_psh_tombstones'
export const META_TABLE = '_psh_sync_meta'

/**
 * Durable local record of what still needs sending, plus the tombstones and
 * cursor that make sync correct across restarts and offline periods.
 *
 * The critical property is that an outbox row is written in the *same
 * transaction* as the document change it describes. Anything else has a window
 * where the document is committed and the intent to sync it is not -- a crash
 * there loses the change silently and forever, because nothing afterwards
 * knows it was ever meant to go out. That's why the enqueue methods return
 * deferred writes rather than executing: the caller folds them into its own
 * transaction.
 */
export default class PSHOutbox {
  private readonly sqlDb: PSHSQLDriver

  constructor(sqlDb: PSHSQLDriver) {
    this.sqlDb = sqlDb
  }

  async initialize(): Promise<void> {
    // seq is INTEGER PRIMARY KEY AUTOINCREMENT: a monotonic local order for
    // replay. AUTOINCREMENT specifically (not just rowid) so a seq is never
    // reused after deletion -- reuse would let an acknowledged change's number
    // reappear on a different change.
    await this.sqlDb.run(`CREATE TABLE IF NOT EXISTS ${OUTBOX_TABLE} (
      seq INTEGER PRIMARY KEY AUTOINCREMENT,
      collection TEXT NOT NULL,
      doc_id TEXT NOT NULL,
      op TEXT NOT NULL,
      hlc TEXT NOT NULL,
      json TEXT,
      attempts INTEGER NOT NULL DEFAULT 0
    )`)

    // A delete has to be a fact that outlives the row, or an offline delete
    // loses to any remote update and the document quietly comes back. Keyed by
    // (collection, doc_id) with the delete's hlc, so pull() can compare a
    // remote upsert against it.
    await this.sqlDb.run(`CREATE TABLE IF NOT EXISTS ${TOMBSTONE_TABLE} (
      collection TEXT NOT NULL,
      doc_id TEXT NOT NULL,
      hlc TEXT NOT NULL,
      PRIMARY KEY (collection, doc_id)
    )`)

    await this.sqlDb.run(`CREATE TABLE IF NOT EXISTS ${META_TABLE} (
      key TEXT PRIMARY KEY,
      value TEXT
    )`)
  }

  /** Deferred insert of a queued change, for folding into the caller's transaction. */
  toEnqueue(change: PSHChange): PSHDeferredWrite {
    return {
      sql: `INSERT INTO ${OUTBOX_TABLE} (collection, doc_id, op, hlc, json) VALUES (?, ?, ?, ?, ?)`,
      args: [change.collection, change.id, change.op, change.hlc, change.json ?? null],
    }
  }

  /** Deferred upsert of a tombstone. Later deletes of the same id win. */
  toTombstone(collection: string, id: string, hlc: string): PSHDeferredWrite {
    return {
      sql: `INSERT INTO ${TOMBSTONE_TABLE} (collection, doc_id, hlc) VALUES (?, ?, ?)
            ON CONFLICT (collection, doc_id) DO UPDATE SET hlc = ?`,
      args: [collection, id, hlc, hlc],
    }
  }

  /**
   * Deferred removal of a tombstone, used when a *newer* remote upsert
   * legitimately revives a locally-deleted document. Without this the
   * tombstone would keep beating every future update to that id.
   */
  toClearTombstone(collection: string, id: string): PSHDeferredWrite {
    return {
      sql: `DELETE FROM ${TOMBSTONE_TABLE} WHERE collection = ? AND doc_id = ?`,
      args: [collection, id],
    }
  }

  /**
   * Deferred tombstones and outbox entries for every document matching a WHERE
   * clause, to run in the same transaction as, and before, the delete they
   * describe. The documents share one hlc: a version only has to be unique per
   * document.
   */
  toDeleteMatching(collection: string, whereSql: string, whereArgs: Array<unknown>, hlc: string): PSHDeferredWrite[] {
    assertSafeIdentifier(collection)
    return [
      {
        sql: `INSERT INTO ${TOMBSTONE_TABLE} (collection, doc_id, hlc)
              SELECT ?, id, ? FROM ${collection} WHERE ${whereSql}
              ON CONFLICT (collection, doc_id) DO UPDATE SET hlc = excluded.hlc`,
        args: [collection, hlc, ...whereArgs],
      },
      {
        sql: `INSERT INTO ${OUTBOX_TABLE} (collection, doc_id, op, hlc, json)
              SELECT ?, id, 'delete', ?, NULL FROM ${collection} WHERE ${whereSql}`,
        args: [collection, hlc, ...whereArgs],
      },
    ]
  }

  /** Oldest-first batch of changes awaiting push. */
  async pending(limit: number): Promise<PSHOutboxEntry[]> {
    const rows = await this.sqlDb.query<{
      seq: number, collection: string, doc_id: string, op: string, hlc: string, json: string | null, attempts: number
    }>(`SELECT seq, collection, doc_id, op, hlc, json, attempts FROM ${OUTBOX_TABLE} ORDER BY seq ASC LIMIT ?`, [limit])
    return rows.map(r => ({
      seq: r.seq,
      collection: r.collection,
      id: r.doc_id,
      op: r.op === 'delete' ? 'delete' : 'upsert',
      hlc: r.hlc,
      json: r.json ?? undefined,
      attempts: r.attempts,
    }))
  }

  async count(): Promise<number> {
    return this.sqlDb.count(`SELECT count(*) as count FROM ${OUTBOX_TABLE}`)
  }

  /** Drops rows the remote has durably accepted. Called only after push() resolves. */
  async ack(seqs: number[]): Promise<void> {
    if (!seqs.length) return
    const placeholders = seqs.map(() => '?').join(', ')
    await this.sqlDb.run(`DELETE FROM ${OUTBOX_TABLE} WHERE seq IN (${placeholders})`, seqs)
  }

  /**
   * Records a failed delivery attempt. Nothing here acts on the count yet --
   * it's kept so a consumer can see a change that keeps failing rather than
   * having it retry invisibly forever.
   */
  async recordFailure(seqs: number[]): Promise<void> {
    if (!seqs.length) return
    const placeholders = seqs.map(() => '?').join(', ')
    await this.sqlDb.run(
      `UPDATE ${OUTBOX_TABLE} SET attempts = attempts + 1 WHERE seq IN (${placeholders})`, seqs)
  }

  async tombstoneHlc(collection: string, id: string): Promise<string | null> {
    const row = await this.sqlDb.get<{ hlc: string }>(
      `SELECT hlc FROM ${TOMBSTONE_TABLE} WHERE collection = ? AND doc_id = ?`, [collection, id])
    return row ? row.hlc : null
  }

  /**
   * The hlc currently stored on a live row, or null if there isn't one.
   *
   * Reads the collection table directly rather than tracking versions
   * separately -- one fact, in one place, written in the same statement as the
   * document.
   */
  async documentHlc(collection: string, id: string): Promise<string | null> {
    assertSafeIdentifier(collection)
    try {
      const row = await this.sqlDb.get<{ hlc: string | null }>(
        `SELECT hlc FROM ${collection} WHERE id = ?`, [id])
      return row && row.hlc ? row.hlc : null
    } catch (e) {
      // Collection table not created yet -- nothing local can conflict.
      maybeLog('PSHOutbox.documentHlc: no such collection yet', collection, e)
      return null
    }
  }

  async getCursor(): Promise<string | null> {
    const row = await this.sqlDb.get<{ value: string }>(
      `SELECT value FROM ${META_TABLE} WHERE key = ?`, ['cursor'])
    return row ? row.value : null
  }

  async setCursor(cursor: string): Promise<void> {
    await this.sqlDb.run(
      `INSERT INTO ${META_TABLE} (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = ?`,
      ['cursor', cursor, cursor])
  }

  /** Persisted HLC state, so a restart can't re-issue a timestamp it already used. */
  async getClockState(): Promise<{ wall: number, counter: number } | null> {
    const row = await this.sqlDb.get<{ value: string }>(
      `SELECT value FROM ${META_TABLE} WHERE key = ?`, ['clock'])
    if (!row) return null
    try {
      const parsed = JSON.parse(row.value)
      return { wall: Number(parsed.wall), counter: Number(parsed.counter) }
    } catch {
      return null
    }
  }

  async setClockState(state: { wall: number, counter: number }): Promise<void> {
    const value = JSON.stringify(state)
    await this.sqlDb.run(
      `INSERT INTO ${META_TABLE} (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = ?`,
      ['clock', value, value])
  }
}
