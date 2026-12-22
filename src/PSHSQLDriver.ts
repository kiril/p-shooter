/**
 * The exact surface PSHDatabase/PSHTransaction need from a SQL backend --
 * `PSHSQLiteWrapper` (the real react-native-sqlite-2-backed driver) is one
 * implementation of this. It's also, deliberately, the seam tests use: a
 * test double can implement this interface directly (see
 * tests/support/FakeSQLite.ts) without ever importing PSHSQLiteWrapper.ts,
 * which has a hard top-level dependency on the react-native-sqlite-2 native
 * module and can't load outside a React Native runtime.
 *
 * It's exported from the package (see index.ts) so a consumer wiring this
 * library's storage layer up to something else entirely -- most relevantly
 * here, a remote Postgres/RDS mirror -- has a documented interface to
 * implement rather than needing to reverse-engineer one from
 * PSHSQLiteWrapper's source.
 */
export interface PSHSQLTransactionHandle {
  executeSql(sql: string, args?: Array<unknown>): void
}

/**
 * Statements must not interleave with an open transaction. Callers don't
 * coordinate: a save() can start while another one's transaction() is still
 * running. All of them share one connection, so a statement that slipped in
 * between would join that transaction, and be rolled back with it after its
 * own promise had already resolved. A driver whose transaction() yields
 * between statements has to hold back query(), run() and the rest until it
 * settles.
 */
export default interface PSHSQLDriver {
  readonly name: string
  query<T>(sql: string, args?: Array<unknown>): Promise<T[]>
  get<T>(sql: string, args?: Array<unknown>): Promise<T | null>
  run(sql: string, args?: Array<unknown>): Promise<unknown>
  try(sql: string): Promise<boolean>
  count(sql: string): Promise<number>
  describe(tableName: string): Promise<{ name: string, columns: unknown[] }>
  transaction(callback: (tx: PSHSQLTransactionHandle) => void): Promise<void>
}
