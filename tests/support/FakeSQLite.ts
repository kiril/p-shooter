import { DatabaseSync } from 'node:sqlite'
import PSHSQLDriver, { PSHSQLTransactionHandle } from '../../src/PSHSQLDriver'

/**
 * An in-memory, real-SQL test double for PSHSQLDriver, the interface
 * PSHDatabase/PSHTransaction actually depend on.
 *
 * The real driver (PSHSQLiteWrapper, wrapping react-native-sqlite-2) only
 * runs inside a React Native runtime -- it's a native module -- so it can't
 * run under plain Jest/Node. This fake backs onto Node's built-in
 * `node:sqlite` (real SQLite, not a hand-rolled approximation), so tests
 * built on it exercise real SQL: real syntax errors, real constraint
 * violations, real PRAGMA output.
 *
 * It implements PSHSQLDriver directly rather than wrapping a fake
 * WebsqlDatabase and going through PSHSQLiteWrapper -- that would require
 * importing PSHSQLiteWrapper.ts, which has a hard top-level dependency on
 * the (real, native) react-native-sqlite-2 module and fails to load outside
 * a React Native runtime regardless of whether its native code actually
 * runs.
 */
export default class FakeSQLite implements PSHSQLDriver {
  readonly name: string
  private readonly db: DatabaseSync

  constructor(name = ':memory:') {
    this.name = name
    this.db = new DatabaseSync(':memory:')
  }

  close() {
    this.db.close()
  }

  async query<T>(sql: string, args?: Array<unknown>): Promise<T[]> {
    const stmt = this.db.prepare(sql)
    return stmt.all(...toParams(args)) as T[]
  }

  async get<T>(sql: string, args?: Array<unknown>): Promise<T | null> {
    const all = await this.query<T>(sql, args)
    if (all.length === 1) return all[0]
    if (all.length === 0) return null
    throw new Error(`Expected 0 or 1 result, got ${all.length} ${sql}`)
  }

  async run(sql: string, args?: Array<unknown>): Promise<{ changes: number, lastInsertRowid: number }> {
    const stmt = this.db.prepare(sql)
    const info = stmt.run(...toParams(args))
    return {
      changes: Number(info.changes ?? 0),
      lastInsertRowid: typeof info.lastInsertRowid === 'bigint' ? Number(info.lastInsertRowid) : (info.lastInsertRowid ?? 0),
    }
  }

  async try(sql: string): Promise<boolean> {
    try {
      await this.run(sql)
      return true
    } catch {
      return false
    }
  }

  async count(sql: string): Promise<number> {
    const res = await this.query<Record<string, number>>(sql)
    if (res.length !== 1) return 0
    const row = res[0]
    return row.count ?? row['count(*)'] ?? 0
  }

  async describe(tableName: string) {
    // Mirrors PSHSQLiteWrapper.describe -- table_xinfo, so generated index
    // columns are visible here exactly as they are in the real driver.
    const columns = await this.query<unknown>(`PRAGMA table_xinfo(${tableName})`)
    return { name: tableName, columns }
  }

  async transaction(callback: (tx: PSHSQLTransactionHandle) => void): Promise<void> {
    const tx: PSHSQLTransactionHandle = {
      executeSql: (sql: string, args?: Array<unknown>) => {
        this.db.prepare(sql).run(...toParams(args))
      },
    }
    this.db.exec('BEGIN')
    try {
      callback(tx)
    } catch (e) {
      this.db.exec('ROLLBACK')
      throw e
    }
    this.db.exec('COMMIT')
  }
}

function toParams(args?: Array<unknown>): never[] {
  return (args ?? []) as never[]
}
