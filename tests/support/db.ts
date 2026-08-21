import FakeSQLite from './FakeSQLite'
import PSHDatabase, { PSHDatabaseConfig } from '../../src/PSHDatabase'

let counter = 0

/** Fresh, isolated in-memory database per call -- no shared static cache, no native driver. */
export async function freshDb(config?: PSHDatabaseConfig): Promise<PSHDatabase> {
  const name = `test-${++counter}.db`
  const fake = new FakeSQLite(name)
  return PSHDatabase.forTesting(fake, config)
}
