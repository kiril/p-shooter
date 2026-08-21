import { freshDb, freshPair } from './support/db'
import FakeSQLite from './support/FakeSQLite'
import PSHDatabase from '../src/PSHDatabase'
import PSHIndexing from '../src/PSHIndexing'
import Pea from '../src/Pea'

interface User extends Pea {
  email?: string
  age?: number
  address?: { geo?: { lat?: number } }
}

const usersIndexed = {
  indices: {
    users: [
      PSHIndexing.make({ path: 'age', type: 'INT' }),
      PSHIndexing.make({ path: 'address.geo.lat', type: 'REAL' }),
    ],
  },
}

// PRAGMA table_xinfo.hidden: 0 = ordinary column, 2 = VIRTUAL generated,
// 3 = STORED generated.
const xinfo = async (db: PSHDatabase, table: string) => {
  const desc = await db.describe(table)
  return Object.fromEntries((desc.columns as Array<{ name: string, hidden: number, type: string }>)
    .map(c => [c.name, { hidden: Number(c.hidden), type: c.type }]))
}

describe('index columns are SQLite generated columns', () => {
  it('declares them VIRTUAL generated, not as ordinary stored columns', async () => {
    const db = await freshDb(usersIndexed)
    const cols = await xinfo(db, 'users')
    expect(cols.age).toEqual({ hidden: 2, type: 'INTEGER' })
    expect(cols.address__geo__lat).toEqual({ hidden: 2, type: 'REAL' })
    // the three real columns stay ordinary stored columns
    expect(cols.id.hidden).toBe(0)
    expect(cols.json.hidden).toBe(0)
    expect(cols.date.hidden).toBe(0)
  })

  it('populates them from json with no application-level extraction', async () => {
    const { db, driver } = await freshPair(usersIndexed)
    await db.col('users').save<User>({ id: 'u1', collection: 'users', age: 42, address: { geo: { lat: 37.77 } } })
    const row = await driver.query<{ age: number, lat: number }>(
      'SELECT age, address__geo__lat AS lat FROM users WHERE id = ?', ['u1'])
    expect(row[0]).toEqual({ age: 42, lat: 37.77 })
  })

  it('keeps generated values in step with the document across an update', async () => {
    const { db, driver } = await freshPair(usersIndexed)
    const users = db.col('users')
    await users.save<User>({ id: 'u1', collection: 'users', age: 42 })
    await users.save<User>({ id: 'u1', collection: 'users', age: 43 })
    const row = await driver.query<{ age: number }>('SELECT age FROM users WHERE id = ?', ['u1'])
    expect(row[0].age).toBe(43)
  })

  it('never lists a generated column in the write SQL (SQLite rejects it outright)', async () => {
    const db = await freshDb(usersIndexed)
    const { sql, args } = db.toWrite<User>('users', 'u1', { id: 'u1', collection: 'users', age: 42 })
    expect(sql).toContain('INSERT INTO users (id, json, date)')
    expect(sql).not.toContain('age')
    expect(args).toHaveLength(5) // id, json, date + json, date for ON CONFLICT
  })

  it('surfaces a nested generated column to queries', async () => {
    const db = await freshDb(usersIndexed)
    const users = db.col('users')
    await users.save<User>({ id: 'near', collection: 'users', address: { geo: { lat: 10 } } })
    await users.save<User>({ id: 'far', collection: 'users', address: { geo: { lat: 80 } } })
    const found = await users.find<User>({ 'address__geo__lat': ['<', 50] })
    expect(found.map(f => f.id)).toEqual(['near'])
  })

  it('leaves the generated column NULL when the path is absent from the document', async () => {
    const { db, driver } = await freshPair(usersIndexed)
    await db.col('users').save<User>({ id: 'u1', collection: 'users', email: 'a@b.com' })
    const row = await driver.query<{ age: number | null }>('SELECT age FROM users WHERE id = ?', ['u1'])
    expect(row[0].age).toBeNull()
  })
})

describe('generated columns backfill retroactively', () => {
  // The reason to prefer generated columns over app-side extraction. A plain
  // column added by ALTER TABLE is NULL on every row that already exists and
  // nothing backfills it, so an index declared against a populated collection
  // silently missed everything already in it.
  it('indexes rows written before the index was ever declared', async () => {
    const name = 'backfill.db'
    const fake = new FakeSQLite(name)

    const before = await PSHDatabase.forTesting(fake, {})
    await before.col('users').save<User>({ id: 'old', collection: 'users', age: 42 })

    // Same underlying storage, now with an index declared over it.
    const after = await PSHDatabase.forTesting(fake, usersIndexed)
    await after.col('users').initialize()

    const row = await fake.query<{ age: number }>('SELECT age FROM users WHERE id = ?', ['old'])
    expect(row[0].age).toBe(42)

    const found = await after.col('users').find<User>({ age: 42 })
    expect(found.map((f: User) => f.id)).toEqual(['old'])
  })
})

describe('migration from plain index columns', () => {
  // Databases created before index columns were generated have them as
  // ordinary stored columns that the old write path populated by hand. The
  // current write path doesn't touch them, so left in place they would freeze
  // at a stale value while the document moved on -- an index returning wrong
  // rows. create() has to detect and replace them.
  it('replaces a pre-existing ordinary column with a generated one', async () => {
    const fake = new FakeSQLite('migrate.db')

    // Simulate the old layout: plain column, populated by hand, plus its index.
    await fake.run('CREATE TABLE users (id VARCHAR(32) PRIMARY KEY, json TEXT NOT NULL, date INTEGER NOT NULL)')
    await fake.run('ALTER TABLE users ADD COLUMN age INTEGER')
    await fake.run('CREATE INDEX age ON users (age)')
    await fake.run('INSERT INTO users (id, json, date, age) VALUES (?, ?, ?, ?)',
      ['u1', JSON.stringify({ id: 'u1', age: 42 }), 1, 42])

    const db = await PSHDatabase.forTesting(fake, { indices: { users: [PSHIndexing.make({ path: 'age', type: 'INT' })] } })
    await db.col('users').initialize()

    const cols = await xinfo(db, 'users')
    expect(cols.age.hidden).toBe(2) // now generated, was 0

    // The pre-existing row survives and its generated value is correct.
    const row = await fake.query<{ age: number }>('SELECT age FROM users WHERE id = ?', ['u1'])
    expect(row[0].age).toBe(42)

    // And it now tracks the document instead of sitting at a stale value.
    await db.col('users').save<User>({ id: 'u1', collection: 'users', age: 99 })
    const after = await fake.query<{ age: number }>('SELECT age FROM users WHERE id = ?', ['u1'])
    expect(after[0].age).toBe(99)
  })

  it('is idempotent -- a second create() leaves the generated column alone', async () => {
    const db = await freshDb(usersIndexed)
    await db.col('users').initialize()
    await db.create('users')
    await db.create('users')
    const cols = await xinfo(db, 'users')
    expect(cols.age).toEqual({ hidden: 2, type: 'INTEGER' })
  })
})

describe('PSHIndexing.toJsonPath / toGeneratedColumnSQL', () => {
  it('builds a json path from a dot path', () => {
    expect(PSHIndexing.toJsonPath('email')).toBe('$.email')
    expect(PSHIndexing.toJsonPath('address.geo.lat')).toBe('$.address.geo.lat')
  })

  it('rejects a path segment that is not a plain identifier', () => {
    expect(() => PSHIndexing.toJsonPath("a'; DROP TABLE users; --")).toThrow(/not a plain identifier/)
    expect(() => PSHIndexing.toJsonPath('a.$b')).toThrow(/not a plain identifier/)
    expect(() => PSHIndexing.toJsonPath('')).toThrow(/not a plain identifier/)
  })

  it('emits VIRTUAL generated DDL carrying the declared type', () => {
    const [col] = PSHIndexing.toColumns(PSHIndexing.make({ path: 'address.geo.lat', type: 'REAL' }))
    expect(PSHIndexing.toGeneratedColumnSQL(col)).toBe(
      "address__geo__lat REAL GENERATED ALWAYS AS (json_extract(json, '$.address.geo.lat')) VIRTUAL")
  })
})
