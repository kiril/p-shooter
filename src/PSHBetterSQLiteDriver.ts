import SQLColumnInfo from './types/sqlite/SQLColumnInfo'
import type PSHSQLDriver from './PSHSQLDriver'
import type { PSHSQLTransactionHandle } from './PSHSQLDriver'
import type PSHKeyProvider from './PSHKeyProvider'

/**
 * The parts of better-sqlite3's API this driver touches, described
 * structurally so the package stays an optional peer dependency (see the same
 * note in PSHOpSQLiteDriver).
 */
interface BetterStatement {
  /** True if the statement returns rows. run() throws on those, all() on the rest. */
  readonly reader: boolean
  all(...params: unknown[]): unknown[]
  run(...params: unknown[]): unknown
}

interface BetterDatabase {
  prepare(sql: string): BetterStatement
  pragma(source: string, options?: { simple?: boolean }): unknown
  key(key: Buffer): unknown
  transaction(fn: () => void): () => void
  close(): unknown
}

type BetterDatabaseConstructor = new (path: string) => BetterDatabase

export interface PSHBetterSQLiteOptions {
  /** Path of the database file. `:memory:` opens in memory. */
  path: string
  /** Defaults to `path`. */
  name?: string
  /**
   * Supplies the encryption key. Omit for an unencrypted database: a choice
   * the caller makes explicitly, never a fallback this driver takes.
   */
  keyProvider?: PSHKeyProvider
}

/**
 * PSHSQLDriver for Node and Electron's main process, over
 * better-sqlite3-multiple-ciphers.
 *
 * Encrypted databases use the SQLCipher 4 file format, the same one
 * PSHOpSQLiteDriver writes on mobile. The cipher library is not a FIPS
 * validated module; see docs/adr/002-at-rest-encryption.md.
 *
 * Exported from `p-shooter/node`, not from the main entry: a React Native
 * bundler must never have to resolve a Node native module.
 */
export default class PSHBetterSQLiteDriver implements PSHSQLDriver {
  readonly name: string
  readonly encrypted: boolean
  private readonly db: BetterDatabase

  private constructor(db: BetterDatabase, name: string, encrypted: boolean) {
    this.db = db
    this.name = name
    this.encrypted = encrypted
  }

  static async connect({ path, name = path, keyProvider }: PSHBetterSQLiteOptions): Promise<PSHBetterSQLiteDriver> {
    const module = await import('better-sqlite3-multiple-ciphers') as unknown as { default: BetterDatabaseConstructor }
    const Database = module.default

    // Before the file is touched, so a declined or failed key leaves nothing behind.
    const key = keyProvider ? await keyProvider.key() : undefined
    if (keyProvider && !key) {
      throw new Error('PSHBetterSQLiteDriver: keyProvider returned an empty key')
    }

    const db = new Database(path)
    try {
      if (key) {
        db.pragma("cipher='sqlcipher'")
        db.pragma('legacy=4')
        // Fail closed. SQLite ignores pragmas it doesn't know, so a build
        // without the cipher would carry on and write plaintext.
        if (db.pragma('cipher', { simple: true }) !== 'sqlcipher') {
          throw new Error('PSHBetterSQLiteDriver: a keyProvider was given but this SQLite build has no SQLCipher support')
        }
        // As a buffer, not `PRAGMA key = '...'`, so the key is never SQL text.
        db.key(Buffer.from(key, 'utf8'))
      }
      // Keying never fails by itself. The first read is what proves the key
      // opens this file, and what refuses a plaintext file given a key.
      db.prepare('SELECT count(*) FROM sqlite_master').all()
    } catch (e) {
      db.close()
      throw e
    }
    return new PSHBetterSQLiteDriver(db, name, Boolean(key))
  }

  async query<T>(sql: string, args?: Array<unknown>): Promise<T[]> {
    return this.db.prepare(sql).all(...toParams(args)) as T[]
  }

  async get<T>(sql: string, args?: Array<unknown>): Promise<T | null> {
    const all = await this.query<T>(sql, args)
    if (all.length > 1) throw Error(`Expected 0 or 1 result, got ${all.length} ${sql}`)
    return all.length === 1 ? all[0] : null
  }

  async run(sql: string, args?: Array<unknown>): Promise<unknown> {
    return this.execute(sql, args)
  }

  /** Reports success as a boolean, for DDL that fails benignly on repeat. */
  async try(sql: string): Promise<boolean> {
    try {
      this.execute(sql)
      return true
    } catch {
      return false
    }
  }

  async count(sql: string): Promise<number> {
    const rows = await this.query<{ count?: number, 'count(*)'?: number }>(sql)
    return rows.length === 1 ? rows[0].count ?? rows[0]['count(*)'] ?? 0 : 0
  }

  async describe(tableName: string) {
    // table_xinfo: table_info doesn't report generated columns.
    return { name: tableName, columns: await this.query<SQLColumnInfo>(`PRAGMA table_xinfo(${tableName})`) }
  }

  async transaction(callback: (tx: PSHSQLTransactionHandle) => void): Promise<void> {
    this.db.transaction(() => callback({ executeSql: (sql, args) => { this.execute(sql, args) } }))()
  }

  close() {
    this.db.close()
  }

  private execute(sql: string, args?: Array<unknown>): unknown {
    const statement = this.db.prepare(sql)
    return statement.reader ? statement.all(...toParams(args)) : statement.run(...toParams(args))
  }
}

// better-sqlite3 refuses to bind booleans and undefined. SQLite has no boolean
// type, so queries like `{ active: true }` need the 1/0 a BOOLEAN column holds.
const toParams = (args: Array<unknown> = []): unknown[] =>
  args.map(a => typeof a === 'boolean' ? Number(a) : a === undefined ? null : a)
