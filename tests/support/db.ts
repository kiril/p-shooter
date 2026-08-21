import FakeSQLite from './FakeSQLite'
import PSHDatabase, { PSHDatabaseConfig } from '../../src/PSHDatabase'

let counter = 0

/** Fresh, isolated in-memory database per call -- no shared static cache, no native driver. */
export async function freshDb(config?: PSHDatabaseConfig): Promise<PSHDatabase> {
  return (await freshPair(config)).db
}

/**
 * Same as freshDb, but also hands back the underlying driver so a test can
 * assert on raw SQL / actual stored column values rather than only on what
 * the unwrapped document looks like. Needed for generated columns, where the
 * whole question is what SQLite computed, not what the app passed in.
 */
export async function freshPair(config?: PSHDatabaseConfig): Promise<{ db: PSHDatabase, driver: FakeSQLite }> {
  const name = `test-${++counter}.db`
  const driver = new FakeSQLite(name)
  return { db: await PSHDatabase.forTesting(driver, config), driver }
}
