import { union, uniq } from 'underscore'

import SQLColumnInfo from './types/sqlite/SQLColumnInfo'

import PSHSQLDriver from './PSHSQLDriver'
import PSHTransaction from './PSHTransaction'
import PSHCollection from './PSHCollection'
import PSHIndexing, { PSHIndexSpec } from './PSHIndexing'
import PSHDeferredWrite from './PSHDeferredWrite'
import PSHDatabaseQuery from './PSHDatabaseQuery'
import PSHColumnDef from './PSHColumnDef'
import Pea from './Pea'
import { maybeLog, maybeError, maybeWarn, toSQLQueryable, toSQLWhereClause, assertSafeIdentifier, PSHQueryFieldTypes } from './shared'
import PSHEventsLight from './events/PSHEventsLight'
import PSHOutbox from './sync/PSHOutbox'
import PSHHybridClock from './sync/PSHHybridClock'
import { PSHSyncConfig, PSHChange } from './sync/PSHSyncTypes'


export default class PSHDatabase {
  private static _promises: Record<string,Promise<PSHDatabase>> = {}

  /**
   * `driver` overrides how the backing store is opened. Omitted, it defaults
   * to react-native-sqlite-2 via PSHSQLiteWrapper, which is what every
   * existing caller gets.
   *
   * Supply it to open an *encrypted* database, which react-native-sqlite-2
   * cannot do at all (it links the system libsqlite3 on iOS, which has no
   * encryption hooks):
   *
   *     PSHDatabase.connect({
   *       name: 'app',
   *       driver: () => PSHOpSQLiteDriver.connect({ name: 'app.db', keyProvider }),
   *     })
   *
   * See docs/adr/002-at-rest-encryption.md.
   */
  static async connect({ name, config, driver }: { name: string, config?: PSHDatabaseConfig, driver?: () => Promise<PSHSQLDriver> }) {
    let promise = this._promises[name]
    if (!promise) {
      this._promises[name] = promise = new Promise<PSHDatabase>((resolve, reject) => {
        maybeLog('PSHDatabase.connect', name)
        const description = `P-Shooter Backing Store ${name}`
        const params = { name: `${name}.db`, version: '1.0', description }
        // Loaded lazily, not as a top-level import: PSHSQLiteWrapper pulls in
        // the real react-native-sqlite-2 native module as soon as it's
        // loaded, which only runs inside a React Native runtime. A top-level
        // import here would mean simply importing PSHDatabase.ts -- which
        // forTesting() and everything else in this file needs to be able to
        // do under plain Jest/Node -- transitively fails.
        const openDriver = driver
          ? driver()
          : import('./PSHSQLiteWrapper').then(({ default: PSHSQLiteWrapper }) => PSHSQLiteWrapper.connect(params))
        openDriver
          .then(sqlDb => new PSHDatabase(sqlDb, config).initialize().then(resolve))
          .catch(e => {
            // Don't leave a rejected promise cached forever -- otherwise every
            // future connect() call for this name fails immediately with no
            // way to retry short of restarting the process.
            delete this._promises[name]
            reject(e)
          })
      })
    }
    return promise
  }

  /**
   * Build a PSHDatabase against an already-constructed PSHSQLDriver,
   * bypassing the static connection cache and the native `SQLite.openDatabase`
   * call. This is the seam tests use to run PSHDatabase/PSHCollection logic
   * against an in-memory fake driver (see tests/support/FakeSQLite.ts) instead
   * of the real react-native-sqlite-2 native module, which only runs inside a
   * React Native runtime.
   */
  static async forTesting(sqlDb: PSHSQLDriver, config?: PSHDatabaseConfig): Promise<PSHDatabase> {
    return new PSHDatabase(sqlDb, config).initialize()
  }

  private readonly config: PSHDatabaseConfig
  private _initialized = 0
  private collections: Record<string,PSHCollection> = {}
  events = new PSHEventsLight()

  /**
   * Both null unless `config.sync` is set. Their presence is what every write
   * path checks to decide whether to do sync bookkeeping, so a purely local
   * database pays nothing for this.
   */
  readonly outbox: PSHOutbox | null = null
  readonly clock: PSHHybridClock | null = null

  get initialized() {
    return this._initialized
  }

  private constructor(readonly sqlDb: PSHSQLDriver, config?: PSHDatabaseConfig) {
    this.config = { ...config }
    if (this.config.sync) {
      this.clock = new PSHHybridClock(this.config.sync.nodeId)
      this.outbox = new PSHOutbox(sqlDb)
    }
  }

  get dbName() {
    return this.sqlDb.name
  }

  /** Sync options this database was opened with, or undefined if sync is off. */
  get syncConfig(): PSHSyncConfig | undefined {
    return this.config.sync
  }

  col(name: string) {
    // Collection names become SQL table names throughout this class, so
    // validate once here rather than at every call site.
    assertSafeIdentifier(name)
    if (!this.collections[name]) {
      // debug('PSHDatabase.col', name, `@${this.dbName}`)
      this.collections[name] = new PSHCollection(this, name)
    }
    return this.collections[name]
  }

  async count(colName: string) {
    return this.sqlDb.count(`SELECT count(*) FROM ${colName}`)
  }

  async describe(colName: string) {
    return this.sqlDb.describe(colName)
  }

  private async initialize(force?: boolean) {
    if (this._initialized === 0 || force) {
      maybeLog('PSHDatabase.initialize', this.dbName)
      if (this.outbox && this.clock) {
        // Before any collection is touched: the first write must already have
        // somewhere to queue its outbox row, and a clock that can't re-issue a
        // timestamp it used before the last restart.
        await this.outbox.initialize()
        const state = await this.outbox.getClockState()
        if (state) this.clock.restore(state)
      }
      await Promise.all(this.collectionsToInitialize().map(c => this.create(c)))
      this._initialized = Date.now()
    }
    return this
  }

  /**
   * Persists the clock after each write that consumed a timestamp.
   *
   * Without this, a restart would resume from the physical clock and could
   * re-issue timestamps that already identify committed writes -- so a stale
   * version could compare as newer than the one that superseded it.
   */
  async persistClock(): Promise<void> {
    if (this.outbox && this.clock) {
      await this.outbox.setClockState(this.clock.state)
    }
  }

  async reset() {
    const tables = await this.tables()
    let failedTables: string[] = []
    for (const table of tables.filter(t => t !== 'sqlite_sequence')) {
      await this.sqlDb.run(`DROP TABLE IF EXISTS ${table}`).catch(() => { if (!failedTables.includes(table)) { failedTables.push(table) }})
    }

    for (const table of failedTables.reverse()) {
      maybeLog('PSHDatabase.reset/retry drop', table)
      await this.sqlDb.run(`DROP TABLE IF EXISTS ${table}`)
        .then(() => failedTables = failedTables.filter(t => t !== table))
        .catch(() => maybeWarn('PSHDatabase.reset/failed drop', table))
    }
    this.collections = {}
    await this.initialize(true)
  }

  private collectionsToInitialize(): string[] {
    return this.config && this.config.indices ? Object.keys(this.config.indices) : []
  }

  /**
   * Declared SQL type for each promoted column of a collection, keyed by
   * column name. Lets the in-memory query engine (matchesQuery, behind
   * onQuery/useFresh) apply the same affinity SQLite gives those columns, so
   * live queries and find() agree about the same document.
   */
  fieldTypes(colName: string): PSHQueryFieldTypes {
    const types: PSHQueryFieldTypes = {}
    for (const spec of this.indicesForCollection(colName)) {
      for (const field of spec.fields) {
        types[PSHIndexing.indexPathToField(field.path)] = field.type
      }
    }
    return types
  }

  private indicesForCollection(name: string) {
    return this.config && this.config.indices && this.config.indices[name] || []
  }

  /**
   * `table_xinfo`, not `table_info`: generated columns are invisible to
   * PRAGMA table_info. Since every index column here is a generated column,
   * table_info would report them as missing and create() would try to re-add
   * them on every single call -- silently, because `try()` swallows the
   * resulting error.
   *
   * table_xinfo's `hidden` discriminates what kind of column it is:
   *   0 = ordinary stored column
   *   2 = VIRTUAL generated
   *   3 = STORED generated
   */
  private async columns(name: string): Promise<Array<PSHColumnDef & { hidden: number }>> {
    return this.sqlDb.query<SQLColumnInfo & { hidden?: number }>(`PRAGMA table_xinfo(${name})`)
      .then(cols => cols.map(c => ({ name: c.name, type: c.type, hidden: Number(c.hidden ?? 0) })))
  }

  async create(colName: string) {
    // const qName = this.qualified(colName)
    // log('PSHDatabase.create', qName)
    const createSQL = `CREATE TABLE IF NOT EXISTS ${colName} (id VARCHAR(32) PRIMARY KEY, json TEXT NOT NULL, date INTEGER NOT NULL)`
    await this.sqlDb.run(createSQL)

    if (this.config.sync) {
      // The document's version column. A plain nullable column, not generated:
      // it is not derived from the document, and rows written before sync was
      // enabled legitimately have no version yet.
      await this.sqlDb.try(`ALTER TABLE ${colName} ADD COLUMN hlc TEXT`)
    }

    const indices = this.indicesForCollection(colName)
    const existingColumns = await this.columns(colName)
    const indexColumns = uniq(union(...indices.map(PSHIndexing.toColumns)), false, col => col.name)
    maybeLog('PSHDatabase.create', this.dbName, colName, 'existing columns', existingColumns.map(c => c.name))
    maybeLog('PSHDatabase.create', this.dbName, colName, 'to-index columns', indexColumns.map(c => c.name))

    const addColumn = async (colDef: PSHColumnDef) =>
      this.sqlDb.try(`ALTER TABLE ${colName} ADD COLUMN ${PSHIndexing.toGeneratedColumnSQL(colDef)}`)

    // Upgrade path. Before index columns were generated, they were ordinary
    // stored columns that the write path populated by hand. On a database
    // created by that version the column already exists, so the "is it
    // missing?" check below would skip it -- but the write path no longer
    // writes to it, so it would sit frozen at whatever it last held while the
    // document kept changing underneath. The index would then quietly return
    // wrong rows, which is worse than failing outright.
    //
    // So: find columns that exist as ordinary columns (hidden === 0) where a
    // generated one is now expected, and replace them. The index has to go
    // first -- SQLite refuses to drop a column an index still references
    // ("error in index ... after drop column"). create() rebuilds the indexes
    // at the end, so dropping them here is safe.
    const stale = indexColumns.filter(colDef => {
      const existing = existingColumns.find(c => c.name === colDef.name)
      return existing && existing.hidden === 0
    })
    if (stale.length) {
      maybeWarn('PSHDatabase.create', this.dbName, colName, 'migrating plain index columns to generated', stale.map(c => c.name))
      await this.dropSupersededIndexes(colName, indices)
      for (const colDef of stale) {
        await this.sqlDb.try(`ALTER TABLE ${colName} DROP COLUMN ${colDef.name}`)
      }
    }
    const present = stale.length
      ? existingColumns.filter(c => !stale.find(s2 => s2.name === c.name))
      : existingColumns

    await Promise.all(indexColumns.filter(colDef => !present.find(c => c.name === colDef.name)).map(addColumn))
    const UNQ = (ix: PSHIndexSpec) => ix.unique ? 'UNIQUE' : ''
    await Promise.all(indices.map(ix => this.sqlDb.run(`CREATE ${UNQ(ix)} INDEX IF NOT EXISTS ${PSHIndexing.toIndex(ix, colName)}`)))
    // Only now that the replacements exist: if one can't be built, the
    // database keeps the indexes it had.
    await this.dropSupersededIndexes(colName, indices)
  }

  /**
   * Drops indexes that the declared ones replace: those an earlier version
   * named by field alone (see PSHIndexing.toIndexName), and those whose
   * `unique` has since been switched. Only on this collection's own table: an
   * old name may belong to another collection, which drops it itself once it
   * has its replacement.
   */
  private async dropSupersededIndexes(colName: string, indices: PSHIndexSpec[]) {
    if (!indices.length) return
    const unquoted = (ix: PSHIndexSpec) => PSHIndexing.toIndexName(ix, colName).slice(1, -1)
    const superseded = new Set(indices.flatMap(ix => [PSHIndexing.toFieldName(ix), unquoted({ ...ix, unique: !ix.unique })]))
    indices.forEach(ix => superseded.delete(unquoted(ix))) // declared both ways: keep both
    const existing = await this.sqlDb.query<{ name: string }>(
      `SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = ? COLLATE NOCASE`, [colName])
    for (const { name } of existing.filter(ix => superseded.has(ix.name))) {
      await this.sqlDb.run(`DROP INDEX IF EXISTS "${name}"`)
    }
  }

  async drop(colName: string) {
    await this.sqlDb.run(`DROP TABLE IF EXISTS ${colName}`)
  }

  async all<Data extends Pea>(colName: string): Promise<Data[]> {
    const allJson = await this.sqlDb.query<Wrapped>(`SELECT id, json, date FROM ${colName}`)
    return allJson.map(row => unwrap<Data>(colName, row)).filter(x => !!x)
  }
  
  async get<Data extends Pea>(colName: string, id: string): Promise<Data|null> {
    return this.sqlDb.get<Wrapped>(`SELECT id, json, date FROM ${colName} WHERE id = ?`, [id]).then(x => x ? unwrap<Data>(colName, x) : null)
  }

  async explain(colName: string, query: PSHDatabaseQuery) {
    const [querySql, args] = toSQLQueryable(colName, query)
    const explainQuery = `explain query plan ${querySql}`
    const ret = await this.sqlDb.query<object>(explainQuery, args)
    maybeLog('explain', colName, query, ret)
  }

  /**
   * Pure read: throws if the query matches more than one row rather than
   * silently deleting the extras. findOne() used to double as a "de-dupe on
   * read" maintenance operation, which meant a lookup could destroy data as
   * a side effect of a query someone expected to just be a query. If you
   * actually want that repair behavior, call dedupe() explicitly.
   */
  async findOne<Data extends Pea>(colName: string, query: PSHDatabaseQuery): Promise<Data|null> {
    const [sql, args] = toSQLQueryable(colName, query)
    return this.sqlDb.get<Wrapped>(sql, args).then(x => x ? unwrap<Data>(colName, x) : null).catch(e => { maybeError('PSHDatabase.findOne/error', sql, e); throw e })
  }

  /**
   * Explicit maintenance operation: if `query` matches more than one row,
   * deletes all but the first and returns the survivor. This is what
   * findOne() used to do implicitly on every call.
   */
  async dedupe<Data extends Pea>(colName: string, query: PSHDatabaseQuery): Promise<Data|null> {
    const [sql, args] = toSQLQueryable(colName, query)
    const matches = await this.sqlDb.query<Wrapped>(sql, args)
      .then(rs => rs.map(row => unwrap<Data>(colName, row)))
      .catch(e => { maybeError('PSHDatabase.dedupe/error(query)', sql, e); throw e })
    if (matches.length > 1) {
      maybeWarn('PSHDatabase.dedupe removing', matches.length - 1, 'dupes for', colName, query)
      await Promise.all(matches.slice(1).map(t => this.delete(colName, t.id!)))
    }
    return matches.length > 0 ? matches[0] : null
  }

  async find<Data extends Pea>(colName: string, query: PSHDatabaseQuery): Promise<Data[]> {
    const [sql, args] = toSQLQueryable(colName, query)
    // log('PSHDatabase.find', sql, args)
    return this.sqlDb.query<Wrapped>(sql, args).then(res => res.map(row => unwrap<Data>(colName, row))).catch(e => { maybeError('PSHDatabase.find/error', sql, e); throw e })
  }

  async dateSaved(colName: string, id: string) {
    const record = await this.sqlDb.get<{ date: number }>(`SELECT date FROM ${colName} WHERE id = ?`, [id])
    return record ? record.date : null
  }

  async save<Data extends Pea>(colName: string, ob: Data): Promise<Data> {
    const writes = this.toSaveWrites(colName, ob.id, ob)
    if (this.outbox) {
      // One transaction, deliberately. If the row committed and the outbox
      // entry didn't, the change would exist locally with nothing recording
      // that it still needs to go out -- lost silently, and unrecoverably,
      // because nothing afterwards knows it was ever meant to sync.
      await this.sqlDb.transaction(tx => writes.forEach(({ sql, args }) => tx.executeSql(sql, args)))
      await this.persistClock()
    } else {
      await this.sqlDb.run(writes[0].sql, writes[0].args)
    }

    this.events.emit({ col: colName, id: ob.id, type: 'write', date: Date.now(), data: ob })
    return ob
  }

  /**
   * Every statement that saving `ob` takes: the row itself and, when sync is
   * on, its outbox entry. They must run in one transaction, and the caller
   * must call persistClock() afterwards.
   *
   * The single source for both save() and PSHTransaction. They used to build
   * their writes separately, and the batch path left the outbox out, so
   * batched documents were stored locally and never synced.
   */
  toSaveWrites<Data extends Pea>(colName: string, id: string, ob: Data): PSHDeferredWrite[] {
    if (!this.outbox || !this.clock) return [this.toWrite(colName, id, ob)]
    const hlc = this.clock.now()
    return [
      this.toWrite(colName, id, ob, hlc),
      // A previous delete of this id must not keep beating later writes.
      this.outbox.toClearTombstone(colName, id),
      this.outbox.toEnqueue({ collection: colName, id, op: 'upsert', hlc, json: toJson(ob, id) }),
    ]
  }

  async delete(colName: string, id: string) {
    maybeLog('PSHDB: delete', { colName, id })
    assertSafeIdentifier(colName)
    const hlc = this.clock?.now()
    const sql = `DELETE FROM ${colName} WHERE id = ?`

    if (this.outbox && hlc) {
      // The tombstone is the part that matters. Without a durable record that
      // this id was deleted -- and when -- a remote update written while we
      // were offline would look strictly newer than nothing at all, and the
      // document would quietly come back.
      const tombstone = this.outbox.toTombstone(colName, id, hlc)
      const enqueue = this.outbox.toEnqueue({ collection: colName, id, op: 'delete', hlc })
      await this.sqlDb.transaction(tx => {
        tx.executeSql(sql, [id])
        tx.executeSql(tombstone.sql, tombstone.args)
        tx.executeSql(enqueue.sql, enqueue.args)
      })
      await this.persistClock()
    } else {
      await this.sqlDb.run(sql, [id])
    }

    this.events.emit({ col: colName, id, type: 'delete', date: Date.now() })
  }

  async deleteOne(colName: string, query: PSHDatabaseQuery) {
    assertSafeIdentifier(colName)
    // Previously hand-rolled its own WHERE clause: always emitted `=`
    // regardless of any operator in a [operator, value] condition (so a
    // tuple condition would bind an array as the parameter and either throw
    // or silently do the wrong thing), and validated nothing. Reusing the
    // same builder as findOne/find fixes both.
    const [whereSql, args] = toSQLWhereClause(query)
    const sql = `DELETE FROM ${colName} WHERE ${whereSql}`
    // debug('PSHDatabase.deleteOne/sql', sql, args)
    const hlc = this.clock?.now()
    if (this.outbox && hlc) {
      // Same guarantee as delete(): the tombstones and outbox entries commit
      // with the delete, or not at all. They are selected by the same WHERE
      // clause, inside the transaction, so they cover exactly the rows it
      // removes. This has to run before the DELETE, while those rows exist.
      const bookkeeping = this.outbox.toDeleteMatching(colName, whereSql, args, hlc)
      await this.sqlDb.transaction(tx => {
        bookkeeping.forEach(write => tx.executeSql(write.sql, write.args))
        tx.executeSql(sql, args)
      })
      await this.persistClock()
    } else {
      await this.sqlDb.run(sql, args)
    }
  }

  /**
   * Empties a collection on this device only. Unlike delete()/deleteOne(),
   * this is never synced, even with sync on: it is for clearing a local cache,
   * and must not become a remote delete of every document in it.
   *
   * Throws if the delete fails: a caller clearing data has to know it is still
   * there.
   */
  async wipe(colName: string) {
    await this.sqlDb.run(`DELETE FROM ${colName}`)
  }

  /**
   * `hlc` is written only when sync is enabled -- it's the document's version,
   * and the basis for conflict resolution on pull.
   */
  toWrite<Data extends Pea>(colName: string, id: string, ob: Data, hlc?: string): PSHDeferredWrite {
    const json = toJson(ob, id)
    const now = Date.now()

    // Only real columns are ever written. Index columns are SQLite generated
    // columns computed from `json`, so there is nothing to extract here and
    // nothing that can fall out of sync with the document -- and SQLite would
    // reject the attempt anyway ("cannot INSERT into generated column"). This
    // used to walk every declared index path with _.get and splice the values
    // into both the INSERT and the ON CONFLICT clause.
    const allColumns = ['id', 'json', 'date']
    const allValues: unknown[] = [id, json, now]
    const onConflictKeys = ['json', 'date']
    const onConflictValues: unknown[] = [json, now]
    if (hlc) {
      allColumns.push('hlc')
      allValues.push(hlc)
      onConflictKeys.push('hlc')
      onConflictValues.push(hlc)
    }

    // The conflict target is load-bearing. A bare ON CONFLICT also catches a
    // collision on a *unique index*, and then updates whichever other document
    // holds that value: its content is silently replaced by this one's. Only
    // the same id is an upsert; a unique collision has to fail.
    const sql = `INSERT INTO ${colName} (${allColumns.join(', ')}) VALUES (${new Array(allColumns.length).fill('?').join(', ')}) ON CONFLICT (id) DO UPDATE SET ${onConflictKeys.map(k => `${k} = ?`).join(', ')}`
    const args = allValues.concat(onConflictValues)
    return { sql, args }
  }

  /**
   * Applies a change that came from the remote, resolving it against local
   * state. Returns true if it was applied, false if local state won.
   *
   * Crucially this does *not* enqueue the change back into the outbox. If it
   * did, every pull would re-queue what it just received and push it straight
   * back, and two synced devices would echo the same document at each other
   * forever.
   *
   * The one exception is a resolver-produced merge: a change that is neither
   * the remote's nor ours is a new version that exists nowhere else yet, so it
   * does get queued -- otherwise the merge would be invisible to every other
   * device.
   */
  async applyRemote(change: PSHChange): Promise<boolean> {
    if (!this.outbox || !this.clock) {
      throw new Error('PSHDatabase.applyRemote: sync is not enabled (set config.sync)')
    }
    assertSafeIdentifier(change.collection)
    // Make sure the table (and its generated index columns) exist before
    // writing into a collection this device has never touched locally.
    await this.col(change.collection).initialize()

    // Observe the remote clock first, so anything we mint afterwards sorts
    // after what we've now seen -- this is what makes ordering causal rather
    // than merely wall-clock.
    this.clock.receive(change.hlc)
    await this.persistClock()

    const localRow = await this.sqlDb.get<{ json: string, hlc: string | null }>(
      `SELECT json, hlc FROM ${change.collection} WHERE id = ?`, [change.id])
    const tombstone = await this.outbox.tombstoneHlc(change.collection, change.id)

    // Local state as a change, so the resolver sees both sides in one shape.
    // A tombstone counts as local state -- that's what stops a stale remote
    // upsert from resurrecting a document deleted here while offline.
    const local: PSHChange | null = localRow
      ? { collection: change.collection, id: change.id, op: 'upsert', hlc: localRow.hlc || '', json: localRow.json }
      : tombstone
        ? { collection: change.collection, id: change.id, op: 'delete', hlc: tombstone }
        : null

    const resolve = this.config.sync?.resolve
    const winner = resolve
      ? resolve({ collection: change.collection, id: change.id, local, remote: change, localHlc: local?.hlc ?? null })
      : (PSHHybridClock.isNewer(change.hlc, local?.hlc) ? change : local!)

    // Reference identity, deliberately: returning `local` unchanged is how a
    // resolver says "keep what we have", and is the default when the remote
    // version is older.
    if (winner === local) {
      maybeLog('PSHDatabase.applyRemote: local wins', change.collection, change.id)
      return false
    }

    const isMerge = winner !== change
    const statements: PSHDeferredWrite[] = []

    if (winner.op === 'delete') {
      statements.push({ sql: `DELETE FROM ${change.collection} WHERE id = ?`, args: [change.id] })
      statements.push(this.outbox.toTombstone(change.collection, change.id, winner.hlc))
    } else {
      statements.push({
        sql: `INSERT INTO ${change.collection} (id, json, date, hlc) VALUES (?, ?, ?, ?) ` +
             `ON CONFLICT (id) DO UPDATE SET json = ?, date = ?, hlc = ?`,
        args: [change.id, winner.json, Date.now(), winner.hlc, winner.json, Date.now(), winner.hlc],
      })
      statements.push(this.outbox.toClearTombstone(change.collection, change.id))
    }
    if (isMerge) {
      statements.push(this.outbox.toEnqueue(winner))
    }

    await this.sqlDb.transaction(tx => statements.forEach(({ sql, args }) => tx.executeSql(sql, args)))

    // Notify live queries. A pulled change is just as real as a local one, so
    // useFresh/onDoc/onQuery subscribers have to see it or the UI goes stale.
    if (winner.op === 'delete') {
      this.events.emit({ col: change.collection, id: change.id, type: 'delete', date: Date.now() })
    } else {
      this.events.emit({
        col: change.collection, id: change.id, type: 'write', date: Date.now(),
        data: winner.json ? JSON.parse(winner.json) : undefined,
      })
    }
    return true
  }

  async tables(): Promise<string[]> {
    // Single-quoted literal -- see the matching comment in PSHSQLiteWrapper.tables().
    const res = await this.sqlDb.query<{ name: string }>("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
    return res.map(r => r.name)
  }

  transaction() {
    return new PSHTransaction(this)
  }
}

export interface PSHDatabaseConfig {
  indices?: Record<string, PSHIndexSpec[]>
  /**
   * Enables the sync bookkeeping: an outbox row written in the same
   * transaction as every document change, tombstones for deletes, and an `hlc`
   * version column on each collection table.
   *
   * Off by default -- it costs a transaction per write and three extra tables,
   * which is not worth paying for a purely local store. See
   * docs/adr/003-sync-layer.md.
   */
  sync?: PSHSyncConfig
}

/**
 * The canonical serialization of a document.
 *
 * Extracted so the row write and the outbox entry describing it are byte-for-byte
 * the same JSON -- if they could diverge, the remote would receive something
 * subtly different from what was stored locally.
 *
 * `saved` is stripped: it's a locally-computed read-time annotation (unwrap()
 * always overwrites it from the `date` column), not part of the document.
 * Baking a stale local timestamp into the blob is particularly bad here, since
 * this exact string is what mirrors into the remote `json` column.
 */
const toJson = <Data extends Pea>(ob: Data, id: string): string => {
  const { saved: _saved, ...rest } = ob
  return JSON.stringify({ ...rest, id })
}

const unwrap = <Data extends Pea>(colName: string, wrapper: Wrapped): Data => {
  if (!wrapper.id) {
    // A row with no id is a corrupt row, not something to paper over with a
    // placeholder value -- silently returning a fabricated id would let bad
    // data flow back out and get re-saved/re-synced downstream.
    // The message leaves out the document: errors end up in logs and crash
    // reports, where its content doesn't belong.
    throw new Error(`PSHDatabase.unwrap: row has no id in ${colName}`)
  }
  return { ...JSON.parse(wrapper.json), saved: wrapper.date, id: wrapper.id } as Data
}

interface Wrapped {
  id: string
  json: string
  date: number
}