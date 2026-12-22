import { freshDb, freshPair } from './support/db'
import FakeSQLite from './support/FakeSQLite'
import PSHDatabase from '../src/PSHDatabase'
import PSHIndexing from '../src/PSHIndexing'
import Pea from '../src/Pea'

interface User extends Pea {
  email: string
  age?: number
  address?: { geo?: { lat?: number } }
}

describe('PSHDatabase.create', () => {
  it('creates promoted index columns with their declared SQL type (regression: ADD COLUMN used to omit the type entirely)', async () => {
    const db = await freshDb({
      indices: {
        users: [PSHIndexing.make({ path: 'age', type: 'INT' }), PSHIndexing.make({ path: 'email', type: 'V16' })],
      },
    })
    await db.col('users').describe()
    const desc = await db.describe('users')
    const byName = Object.fromEntries((desc.columns as any[]).map((c) => [c.name, c.type]))
    expect(byName.age).toBe('INTEGER')
    expect(byName.email).toBe('VARCHAR(16)')
  })

  it('creates nested-path index columns correctly (regression: only the first "." was replaced)', async () => {
    const db = await freshDb({ indices: { users: [PSHIndexing.make({ path: 'address.geo.lat', type: 'REAL' })] } })
    const desc = await db.describe('users')
    const names = (desc.columns as any[]).map((c) => c.name)
    expect(names).toContain('address__geo__lat')
  })
})

describe('PSHDatabase read/write', () => {
  it('round-trips a document through save/get', async () => {
    const db = await freshDb()
    const users = db.col('users')
    await users.save<User>({ id: 'u1', collection: 'users', email: 'a@b.com' })
    const got = await users.get<User>('u1')
    expect(got?.email).toBe('a@b.com')
    expect(got?.saved).toEqual(expect.any(Number))
  })

  it('does not bake a stale "saved" value into the stored JSON blob (regression: toWrite() spread the whole object, saved field included)', async () => {
    const db = await freshDb()
    await db.create('users')
    await db.save<User>('users', { id: 'u1', collection: 'users', email: 'a@b.com', saved: 999 })
    const raw = await db.sqlDb.get<{ json: string }>('SELECT json FROM users WHERE id = ?', ['u1'])
    const stored = JSON.parse(raw!.json)
    expect(stored.saved).toBeUndefined()
  })

  it('throws rather than fabricating a placeholder id for a corrupt row (regression: unwrap() used to fall back to the literal id "WTAF")', async () => {
    const db = await freshDb()
    await db.create('users')
    await db.sqlDb.run('INSERT INTO users (id, json, date) VALUES (?, ?, ?)', ['', '{}', Date.now()])
    await expect(db.all('users')).rejects.toThrow()
  })

  it('deletes a document', async () => {
    const db = await freshDb()
    const users = db.col('users')
    await users.save<User>({ id: 'u1', collection: 'users', email: 'a@b.com' })
    await users.delete('u1')
    expect(await users.get('u1')).toBeNull()
  })
})

describe('PSHDatabase.findOne / dedupe', () => {
  // Both docs get distinct ids but the same (non-unique, intentionally --
  // that's what makes this a "duplicate") value in a promoted column, so a
  // query against that column returns more than one physical row.
  const dupeConfig = { indices: { users: [PSHIndexing.make('email')] } }

  it('findOne is a pure read: it throws rather than silently deleting extra matches (regression: findOne used to delete duplicates as a side effect)', async () => {
    const db = await freshDb(dupeConfig)
    await db.save<User>('users', { id: 'u1', collection: 'users', email: 'dup@b.com' })
    await db.save<User>('users', { id: 'u2', collection: 'users', email: 'dup@b.com' })

    await expect(db.findOne<User>('users', { email: 'dup@b.com' })).rejects.toThrow()
    // Both rows must still exist -- findOne must not have deleted anything.
    expect(await db.get('users', 'u1')).not.toBeNull()
    expect(await db.get('users', 'u2')).not.toBeNull()
  })

  it('dedupe() explicitly removes all but one matching row and returns the survivor', async () => {
    const db = await freshDb(dupeConfig)
    await db.save<User>('users', { id: 'u1', collection: 'users', email: 'dup@b.com' })
    await db.save<User>('users', { id: 'u2', collection: 'users', email: 'dup@b.com' })

    const survivor = await db.dedupe<User>('users', { email: 'dup@b.com' })
    expect(survivor).not.toBeNull()
    const remaining = await db.find<User>('users', { email: 'dup@b.com' })
    expect(remaining).toHaveLength(1)
  })
})

describe('PSHDatabase.tables', () => {
  it('lists created tables (regression: WHERE type="table" relied on a legacy double-quoted-string misfeature)', async () => {
    const db = await freshDb()
    await db.create('users')
    await db.create('posts')
    const tables = await db.tables()
    expect(tables).toEqual(expect.arrayContaining(['users', 'posts']))
  })
})

describe('PSHDatabase.drop / explain / count / describe', () => {
  it('drop removes a table', async () => {
    const db = await freshDb()
    await db.create('users')
    await db.drop('users')
    expect(await db.tables()).not.toContain('users')
  })

  it('count reflects the number of rows', async () => {
    const db = await freshDb()
    await db.create('users')
    await db.save<User>('users', { id: 'u1', collection: 'users', email: 'a@b.com' })
    expect(await db.count('users')).toBe(1)
  })

  it('explain runs without throwing (diagnostic helper, no return value)', async () => {
    const db = await freshDb()
    await db.create('users')
    await expect(db.explain('users', { id: 'u1' })).resolves.toBeUndefined()
  })

  it('describe reports the physical columns', async () => {
    const db = await freshDb()
    await db.create('users')
    const desc = await db.describe('users')
    expect(desc.name).toBe('users')
  })
})

describe('PSHDatabase.reset', () => {
  it('drops all tables and re-creates configured collections', async () => {
    const db = await freshDb({ indices: { users: [PSHIndexing.make('email')] } })
    await db.col('users').save<User>({ id: 'u1', collection: 'users', email: 'a@b.com' })
    await db.reset()
    expect(await db.get('users', 'u1')).toBeNull()
    const desc = await db.describe('users')
    expect((desc.columns as any[]).map((c) => c.name)).toContain('email')
  })
})

describe('PSHDatabase.deleteOne', () => {
  it('deletes rows matching a query, including operator conditions', async () => {
    const db = await freshDb({ indices: { users: [PSHIndexing.make({ path: 'age', type: 'INT' })] } })
    await db.save<User>('users', { id: 'u1', collection: 'users', email: 'a@b.com', age: 10 })
    await db.save<User>('users', { id: 'u2', collection: 'users', email: 'b@b.com', age: 40 })
    await db.deleteOne('users', { age: ['>', 20] })
    expect(await db.get('users', 'u2')).toBeNull()
    expect(await db.get('users', 'u1')).not.toBeNull()
  })

  it('rejects an unsafe column name (regression: deleteOne built its WHERE clause with no validation at all)', async () => {
    const db = await freshDb()
    await expect(db.deleteOne('users', { 'x; DROP TABLE users --': 1 })).rejects.toThrow()
  })
})

describe('PSHDatabase.connect failure caching', () => {
  it('forTesting() does not share state across independent databases', async () => {
    const dbA = await freshDb()
    const dbB = await freshDb()
    await dbA.col('users').save<User>({ id: 'u1', collection: 'users', email: 'a@b.com' })
    expect(await dbB.col('users').get('u1')).toBeNull()
  })
})

describe('PSHDatabase.connect driver option', () => {
  it('opens through a supplied driver factory instead of the native path', async () => {
    // Without this hook the only way in is react-native-sqlite-2 via
    // PSHSQLiteWrapper, which can't load outside a React Native runtime and
    // can't be encrypted. Reaching the native import here would throw.
    const driver = new FakeSQLite('injected.db')
    const db = await PSHDatabase.connect({
      name: 'injected-driver',
      config: { indices: { users: [PSHIndexing.make({ path: 'age', type: 'INT' })] } },
      driver: () => Promise.resolve(driver),
    })
    await db.col('users').save<User>({ id: 'u1', collection: 'users', email: 'a@b.com', age: 42 })
    expect((await db.col('users').get<User>('u1'))?.age).toBe(42)

    // and the generated index column is live on the injected driver
    const rows = await driver.query<{ age: number }>('SELECT age FROM users WHERE id = ?', ['u1'])
    expect(rows[0].age).toBe(42)
  })

  it('does not cache a failed connection, so a retry is possible', async () => {
    let attempts = 0
    const failing = () => {
      attempts++
      return Promise.reject(new Error('driver boom'))
    }
    await expect(PSHDatabase.connect({ name: 'retryable', driver: failing })).rejects.toThrow(/driver boom/)
    await expect(PSHDatabase.connect({ name: 'retryable', driver: failing })).rejects.toThrow(/driver boom/)
    expect(attempts).toBe(2)
  })
})

describe('sync bookkeeping for deletes by query', () => {
  const syncedUsers = async () => {
    const db = await freshDb({ sync: { nodeId: 'deviceA' }, indices: { users: [PSHIndexing.make({ path: 'age', type: 'INT' })] } })
    for (const [id, age] of [['u1', 10], ['u2', 30], ['u3', 40]] as const) {
      await db.save('users', { id, collection: 'users', age } as Pea)
    }
    await db.outbox!.ack((await db.outbox!.pending(10)).map(e => e.seq))
    return db
  }

  it('deleteOne queues a delete and a tombstone for each document it removes (regression: it queued nothing, so the documents came back on the next pull)', async () => {
    const db = await syncedUsers()
    await db.deleteOne('users', { age: ['>', 20] })

    const queued = await db.outbox!.pending(10)
    expect(queued.map(e => [e.id, e.op])).toEqual([['u2', 'delete'], ['u3', 'delete']])
    expect(await db.outbox!.tombstoneHlc('users', 'u2')).toBe(queued[0].hlc)
    expect(await db.outbox!.tombstoneHlc('users', 'u1')).toBeNull()
    expect((await db.all('users')).map(u => u.id)).toEqual(['u1'])
  })

  it('wipe stays local, so clearing a cache cannot delete it everywhere', async () => {
    const db = await syncedUsers()
    await db.wipe('users')
    expect(await db.count('users')).toBe(0)
    expect(await db.outbox!.count()).toBe(0)
  })
})

describe('unique index collisions', () => {
  const config = { sync: { nodeId: 'deviceA' }, indices: { users: [PSHIndexing.make({ path: 'email', unique: true })] } }
  const user = (id: string, name: string) => ({ id, collection: 'users', email: 'same@x.com', name }) as Pea

  it('rejects the save and keeps the other document (regression: a bare ON CONFLICT overwrote it)', async () => {
    const db = await freshDb(config)
    await db.save('users', user('u1', 'first'))
    await expect(db.save('users', user('u2', 'second'))).rejects.toThrow(/UNIQUE/)

    expect(await db.get('users', 'u1')).toMatchObject({ id: 'u1', name: 'first' })
    expect(await db.get('users', 'u2')).toBeNull()
    expect(await db.outbox!.count()).toBe(1) // the failed save queued nothing
    await db.save('users', user('u1', 'edited')) // the same id is still an upsert
    expect(await db.get('users', 'u1')).toMatchObject({ name: 'edited' })
  })

  it('rejects a colliding remote change too', async () => {
    const db = await freshDb(config)
    await db.save('users', user('u1', 'local'))
    const remote = { collection: 'users', id: 'u2', op: 'upsert' as const, hlc: db.clock!.now(), json: JSON.stringify(user('u2', 'remote')) }
    await expect(db.applyRemote(remote)).rejects.toThrow(/UNIQUE/)
    expect(await db.get('users', 'u1')).toMatchObject({ name: 'local' })
  })
})

describe('failures that must surface', () => {
  it('wipe rejects when the delete fails (regression: it reported success)', async () => {
    const db = await freshDb()
    await db.create('users')
    await db.save('users', { id: 'u1', collection: 'users' } as Pea)
    await db.sqlDb.run("CREATE TRIGGER keep BEFORE DELETE ON users BEGIN SELECT RAISE(ABORT, 'locked'); END")
    await expect(db.wipe('users')).rejects.toThrow(/locked/)
    expect(await db.count('users')).toBe(1)
  })

  it('leaves the document out of the error about a row with no id', async () => {
    const db = await freshDb()
    await db.create('users')
    await db.sqlDb.run('INSERT INTO users (id, json, date) VALUES (?, ?, ?)', ['', '{"name":"PRIVATE"}', 1])
    const error = await db.all('users').catch(e => e as Error)
    expect(`${error}`).toMatch(/no id in users$/)
  })
})

describe('index names', () => {
  const email = (unique: boolean) => PSHIndexing.make({ path: 'email', unique })
  const doc = (collection: string, id: string) => ({ id, collection, email: 'same@x.com' }) as Pea
  const indexes = (db: PSHDatabase) =>
    db.sqlDb.query<{ name: string, tbl_name: string }>("SELECT name, tbl_name FROM sqlite_master WHERE type = 'index' AND sql IS NOT NULL ORDER BY name")

  it('gives each collection its own index on the same field (regression: they shared one name, so the second was never created and its unique rule never enforced)', async () => {
    const db = await freshDb({ indices: { contacts: [email(false)], users: [email(true)] } })
    expect((await indexes(db)).map(ix => ix.name)).toEqual(['contacts(email)', 'users(email) unique'])

    await db.save('contacts', doc('contacts', 'c1'))
    await db.save('contacts', doc('contacts', 'c2'))
    await db.save('users', doc('users', 'u1'))
    await expect(db.save('users', doc('users', 'u2'))).rejects.toThrow(/UNIQUE/)
  })

  // A database from before the rename: `email` belongs to contacts, and users
  // has no index at all.
  const legacyDb = async () => {
    const fake = new FakeSQLite('legacy.db')
    for (const table of ['contacts', 'users']) {
      await fake.run(`CREATE TABLE ${table} (id VARCHAR(32) PRIMARY KEY, json TEXT NOT NULL, date INTEGER NOT NULL)`)
      await fake.run(`ALTER TABLE ${table} ADD COLUMN email VARCHAR(32) GENERATED ALWAYS AS (json_extract(json, '$.email')) VIRTUAL`)
    }
    await fake.run('CREATE INDEX email ON contacts (email)')
    return fake
  }

  it('replaces an old index only when its own collection is opened', async () => {
    const fake = await legacyDb()
    const db = await PSHDatabase.forTesting(fake, { indices: { users: [email(true)] } })
    expect((await indexes(db)).map(ix => ix.name)).toEqual(['email', 'users(email) unique'])

    const both = await PSHDatabase.forTesting(fake, { indices: { contacts: [email(false)], users: [email(true)] } })
    expect((await indexes(both)).map(ix => ix.name)).toEqual(['contacts(email)', 'users(email) unique'])
  })

  it('refuses to open when stored documents already break a unique index, until they are deduped', async () => {
    const fake = await legacyDb()
    for (const id of ['u1', 'u2']) {
      await fake.run('INSERT INTO users (id, json, date) VALUES (?, ?, ?)', [id, JSON.stringify(doc('users', id)), 1])
    }
    const strict = { indices: { users: [email(true)] } }
    await expect(PSHDatabase.forTesting(fake, strict)).rejects.toThrow(/UNIQUE/)

    // The way out: open with the index not unique, dedupe, and reopen.
    const lenient = await PSHDatabase.forTesting(fake, { indices: { users: [email(false)] } })
    await lenient.dedupe('users', { email: 'same@x.com' })
    const db = await PSHDatabase.forTesting(fake, strict)
    await expect(db.save('users', doc('users', 'u3'))).rejects.toThrow(/UNIQUE/)
  })

  it('applies a change of `unique` to an index that already exists, both ways', async () => {
    const { db, driver } = await freshPair({ indices: { users: [email(true)] } })
    expect((await indexes(db)).map(ix => ix.name)).toEqual(['users(email) unique'])
    const relaxed = await PSHDatabase.forTesting(driver, { indices: { users: [email(false)] } })
    expect((await indexes(relaxed)).map(ix => ix.name)).toEqual(['users(email)'])
    await relaxed.save('users', doc('users', 'u1'))
    await relaxed.save('users', doc('users', 'u2')) // no longer refused
  })
})
