import SQLColumnInfo from './types/sqlite/SQLColumnInfo'
import PSHSQLDriver, { PSHSQLTransactionHandle } from './PSHSQLDriver'
import PSHKeyProvider from './PSHKeyProvider'
import { maybeError, maybeLog } from './shared'

/**
 * op-sqlite's surface, described structurally rather than imported.
 *
 * `@op-engineering/op-sqlite` is an *optional* peer dependency -- a consumer
 * still on react-native-sqlite-2 shouldn't be forced to install it. Importing
 * its types here would put them in the generated dist/index.d.ts and make it
 * a hard requirement for anyone type-checking against this package. These
 * mirror the parts of its API this driver actually touches.
 */
interface OpQueryResult {
  rows: Array<Record<string, unknown>>
  rowsAffected: number
  insertId?: number
}

interface OpTransaction {
  execute(sql: string, params?: Array<unknown>): Promise<OpQueryResult>
}

interface OpDB {
  execute(sql: string, params?: Array<unknown>): Promise<OpQueryResult>
  transaction(fn: (tx: OpTransaction) => Promise<void>): Promise<void>
  close(): void
}

interface OpSQLiteModule {
  open(params: { name: string, location?: string, encryptionKey?: string }): OpDB
  isSQLCipher(): boolean
}

export interface PSHOpSQLiteOptions {
  name: string
  /** Directory prefix for the database file. `:memory:` opens in memory. */
  location?: string
  /**
   * Supplies the encryption key. Omit for an unencrypted database -- which is
   * a deliberate choice a caller has to make explicitly, not a fallback this
   * driver will quietly take on its own (see connect()).
   */
  keyProvider?: PSHKeyProvider
}

/**
 * PSHSQLDriver over @op-engineering/op-sqlite, which is the path to an
 * encrypted database: it can be compiled against SQLCipher, whereas
 * react-native-sqlite-2 links the system libsqlite3 on iOS and has no
 * encryption hooks at all.
 *
 * It also bundles SQLite on both platforms, which incidentally removes the
 * OS-dependent iOS version floor that the generated index columns in
 * docs/adr/001-realized-index-columns.md otherwise depend on.
 */
export default class PSHOpSQLiteDriver implements PSHSQLDriver {
  readonly name: string
  private readonly db: OpDB
  readonly encrypted: boolean
  /** Settles when everything asked of the connection so far is done. */
  private idle: Promise<unknown> = Promise.resolve()

  private constructor(db: OpDB, name: string, encrypted: boolean) {
    this.db = db
    this.name = name
    this.encrypted = encrypted
  }

  static async connect({ name, location, keyProvider }: PSHOpSQLiteOptions): Promise<PSHOpSQLiteDriver> {
    // Lazily imported for the same reason PSHDatabase.connect() defers
    // PSHSQLiteWrapper: op-sqlite is a native module that only loads inside a
    // React Native runtime, and it's an optional dependency besides. A
    // top-level import would break both plain-Node consumers and anyone who
    // hasn't installed it.
    const op = (await import('@op-engineering/op-sqlite')) as unknown as OpSQLiteModule

    let encryptionKey: string | undefined
    if (keyProvider) {
      // The check that matters. op-sqlite only applies `encryptionKey` when
      // it was *compiled* against SQLCipher -- the call to sqlite3_key_v2 sits
      // behind `#ifdef OP_SQLITE_USE_SQLCIPHER`. In a build without it the key
      // is silently ignored and the database opens in plaintext, with no error
      // anywhere. Enabling SQLCipher is a build-time flag in the consuming
      // app, so it is entirely possible to ship a release believing the store
      // is encrypted when it is not.
      //
      // Refusing to open is the only safe response: a security guarantee that
      // fails open is worse than no guarantee, because nobody goes looking.
      if (!op.isSQLCipher()) {
        throw new Error(
          'PSHOpSQLiteDriver: a keyProvider was given but op-sqlite is not built against SQLCipher, ' +
          'so the key would be ignored and the database written in plaintext. Enable the SQLCipher ' +
          'compilation target in the app\'s op-sqlite configuration, or drop the keyProvider to ' +
          'open an unencrypted database deliberately.')
      }
      encryptionKey = await keyProvider.key()
      if (!encryptionKey) {
        throw new Error('PSHOpSQLiteDriver: keyProvider returned an empty key')
      }
    }

    maybeLog('PSHOpSQLiteDriver.connect', name, encryptionKey ? '(encrypted)' : '(unencrypted)')
    const db = op.open({ name, location, encryptionKey })
    return new PSHOpSQLiteDriver(db, name, Boolean(encryptionKey))
  }

  /**
   * Runs `work` once everything before it has settled. op-sqlite queues its
   * transactions behind each other, but not plain execute() calls, which can
   * therefore land inside an open transaction (see PSHSQLDriver).
   */
  private enqueue<T>(work: () => Promise<T>): Promise<T> {
    const result = this.idle.then(work)
    this.idle = result.catch(() => undefined) // the caller handles it; the queue moves on
    return result
  }

  async query<T>(sql: string, args?: Array<unknown>): Promise<T[]> {
    try {
      const res = await this.enqueue(() => this.db.execute(sql, args || []))
      return (res.rows || []) as T[]
    } catch (e) {
      maybeError('PSHOpSQLiteDriver.query/error', sql, e)
      throw e
    }
  }

  async get<T>(sql: string, args?: Array<unknown>): Promise<T | null> {
    const all = await this.query<T>(sql, args)
    if (all.length === 1) return all[0]
    if (all.length === 0) return null
    throw Error(`Expected 0 or 1 result, got ${all.length} ${sql}`)
  }

  async run(sql: string, args?: Array<unknown>): Promise<OpQueryResult> {
    try {
      return await this.enqueue(() => this.db.execute(sql, args || []))
    } catch (e) {
      maybeError('PSHOpSQLiteDriver.run/error', sql, e)
      throw e
    }
  }

  /**
   * Runs `sql`, reporting success as a boolean instead of throwing. Used for
   * DDL that is expected to fail benignly on repeat -- notably ADD COLUMN on a
   * column that already exists.
   */
  async try(sql: string): Promise<boolean> {
    try {
      await this.enqueue(() => this.db.execute(sql))
      return true
    } catch (e) {
      const message = `${e}`
      if (!message.includes('duplicate column name')) {
        maybeLog('PSHOpSQLiteDriver.try: failure', sql, e)
      } else {
        maybeLog('PSHOpSQLiteDriver.try: duplicate column name')
      }
      return false
    }
  }

  async count(sql: string): Promise<number> {
    const res = await this.query<{ count?: number, 'count(*)'?: number }>(sql)
    if (res.length !== 1) {
      return 0
    }
    return res[0].count || res[0]['count(*)'] || 0
  }

  async countTable(table: string): Promise<number> {
    const res = await this.query<{ count?: number }>(`SELECT count(*) as count FROM ${table}`)
    return res[0].count!
  }

  async tables(): Promise<string[]> {
    const res = await this.query<{ name: string }>("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
    return res.map(r => r.name)
  }

  async describe(tableName: string) {
    // table_xinfo, matching PSHSQLiteWrapper: index columns are generated
    // columns and PRAGMA table_info does not report them at all.
    const columns = await this.query<SQLColumnInfo>(`PRAGMA table_xinfo(${tableName})`)
    return { name: tableName, columns }
  }

  async transaction(callback: (tx: PSHSQLTransactionHandle) => void): Promise<void> {
    await this.enqueue(() => this.db.transaction(async (tx: OpTransaction) => {
      // PSHSQLTransactionHandle.executeSql is synchronous and returns nothing
      // (it follows the WebSQL shape react-native-sqlite-2 exposes), while
      // op-sqlite's tx.execute is async. So collect the statements the
      // callback queues, then run them in order.
      //
      // Sequentially, not Promise.all: these statements are order-dependent
      // (PSHTransaction batches writes that can touch the same row), and
      // Promise.all would let them interleave.
      const statements: Array<{ sql: string, args: Array<unknown> }> = []
      const handle: PSHSQLTransactionHandle = {
        executeSql: (sql: string, args?: Array<unknown>) => {
          statements.push({ sql, args: args || [] })
        },
      }
      callback(handle)
      for (const { sql, args } of statements) {
        await tx.execute(sql, args)
      }
    }))
  }

  close() {
    this.db.close()
  }
}
