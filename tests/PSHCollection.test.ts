import { freshDb } from './support/db'
import Pea from '../src/Pea'

interface User extends Pea {
  email: string
}

describe('PSHCollection basic CRUD', () => {
  it('creates its backing table lazily on first use', async () => {
    const db = await freshDb()
    const users = db.col('users')
    expect(await users.count()).toBe(0)
  })

  it('save/get/find/delete round-trip through a collection', async () => {
    const db = await freshDb()
    const users = db.col('users')
    await users.save<User>({ id: 'u1', collection: 'users', email: 'a@b.com' })
    expect((await users.get<User>('u1'))?.email).toBe('a@b.com')
    expect(await users.count()).toBe(1)
    await users.delete('u1')
    expect(await users.get('u1')).toBeNull()
  })

  it('update() merges into the existing document', async () => {
    const db = await freshDb()
    const users = db.col('users')
    await users.save<User>({ id: 'u1', collection: 'users', email: 'a@b.com' })
    await users.update('u1', { email: 'new@b.com' })
    expect((await users.get<User>('u1'))?.email).toBe('new@b.com')
  })

  it('update() throws for a missing id rather than silently creating one', async () => {
    const db = await freshDb()
    const users = db.col('users')
    await expect(users.update('missing', { email: 'x' })).rejects.toThrow()
  })

  it('ref() without an id generates one, and toWrite()/get() work off it', async () => {
    const db = await freshDb()
    const users = db.col('users')
    const ref = users.ref()
    expect(ref.id).toEqual(expect.any(String))
    await ref.set({ id: ref.id, collection: 'users', email: 'a@b.com' } as User)
    expect((await ref.get<User>())?.email).toBe('a@b.com')
  })

  it('qualifiedName combines the db name and collection name', async () => {
    const db = await freshDb()
    const users = db.col('users')
    expect(users.qualifiedName).toBe(`${db.dbName.split('.')[0]}.users`)
  })

  it('describe/drop/dateSaved/deleteOne/wipe delegate to the database', async () => {
    const db = await freshDb()
    const users = db.col('users')
    await users.save<User>({ id: 'u1', collection: 'users', email: 'a@b.com' })

    const desc = await users.describe()
    expect((desc.columns as any[]).map((c) => c.name)).toEqual(expect.arrayContaining(['id', 'json', 'date']))

    expect(await users.dateSaved('u1')).toEqual(expect.any(Number))
    expect(await users.dateSaved('missing')).toBeNull()

    await users.deleteOne({ id: 'u1' })
    expect(await users.get('u1')).toBeNull()

    await users.save<User>({ id: 'u2', collection: 'users', email: 'b@b.com' })
    await users.wipe()
    expect(await users.count()).toBe(0)

    await users.drop()
    await expect(users.count()).rejects.toThrow()
  })

  it('toWrite() produces the same deferred write as PSHRef.toWrite()', async () => {
    const db = await freshDb()
    const users = db.col('users')
    const write = users.toWrite('u1', { id: 'u1', collection: 'users', email: 'a@b.com' } as User)
    expect(write.sql).toContain('INSERT INTO users')
    expect(write.args).toContain('u1')
  })
})

describe('PSHCollection.initialize', () => {
  it('does not hang when re-initializing after the db has already moved past this collection (regression: the SKIP branch never resolved its promise)', async () => {
    const db = await freshDb()
    const users = db.col('users')
    await users.initialize()
    // Simulate the "this collection's stamp is already ahead of the db's"
    // branch that used to leave the returned promise pending forever.
    ;(users as any)._initialized = Number.MAX_SAFE_INTEGER
    ;(users as any)._initializePromise = null
    await expect(users.initialize()).resolves.toBeUndefined()
  })
})

describe('PSHCollection.onDoc', () => {
  it('delivers the initial value and then updates on write', async () => {
    const db = await freshDb()
    const users = db.col('users')
    await users.save<User>({ id: 'u1', collection: 'users', email: 'a@b.com' })

    const seen: Array<User | undefined> = []
    const unsubscribe = users.onDoc<User>('u1', (doc) => seen.push(doc))
    await new Promise((r) => setTimeout(r, 0))
    expect(seen).toHaveLength(1)
    expect(seen[0]?.email).toBe('a@b.com')

    await users.save<User>({ id: 'u1', collection: 'users', email: 'b@b.com' })
    expect(seen).toHaveLength(2)
    expect(seen[1]?.email).toBe('b@b.com')
    unsubscribe()
  })

  it('reports errors from the initial fetch via onError instead of an unhandled rejection (regression: no .catch() existed at all)', async () => {
    const db = await freshDb()
    const users = db.col('users')
    await users.initialize()
    // Force get() to fail so the initial fetch inside onDoc() rejects.
    jest.spyOn(users, 'get').mockRejectedValueOnce(new Error('boom'))

    const errors: unknown[] = []
    users.onDoc('u1', () => {}, (error) => errors.push(error))
    await new Promise((r) => setTimeout(r, 0))
    expect(errors).toHaveLength(1)
    expect((errors[0] as Error).message).toBe('boom')
  })

  it('reports errors thrown by the callback on a write event via onError', async () => {
    const db = await freshDb()
    const users = db.col('users')
    await users.save<User>({ id: 'u1', collection: 'users', email: 'a@b.com' })
    await new Promise((r) => setTimeout(r, 0))

    const errors: unknown[] = []
    users.onDoc<User>(
      'u1',
      () => { throw new Error('callback exploded') },
      (error) => errors.push(error)
    )
    await new Promise((r) => setTimeout(r, 0))
    await users.save<User>({ id: 'u1', collection: 'users', email: 'c@b.com' })
    expect(errors.some((e) => (e as Error).message === 'callback exploded')).toBe(true)
  })
})

describe('PSHCollection.onQuery', () => {
  it('delivers matching results and updates as writes move documents in and out of the match set', async () => {
    const db = await freshDb({ indices: { users: [{ fields: [{ path: 'age', type: 'INT' }], unique: false }] } })
    const users = db.col('users')
    await users.save<User & { age: number }>({ id: 'u1', collection: 'users', email: 'a@b.com', age: 30 })

    const snapshots: string[][] = []
    const unsubscribe = users.onQuery<User & { age: number }>({ age: ['>', 20] }, (results) => {
      snapshots.push(results.map((r) => r.id).sort())
    })
    await new Promise((r) => setTimeout(r, 0))
    expect(snapshots[0]).toEqual(['u1'])

    // u2 enters the match set. onQuery's write listener is async (it awaits
    // a re-query before delivering), so give it a tick to complete rather
    // than asserting immediately after save() resolves.
    await users.save<User & { age: number }>({ id: 'u2', collection: 'users', email: 'b@b.com', age: 40 })
    await new Promise((r) => setTimeout(r, 0))
    expect(snapshots[snapshots.length - 1].sort()).toEqual(['u1', 'u2'])

    // u1 is edited out of the match set.
    await users.save<User & { age: number }>({ id: 'u1', collection: 'users', email: 'a@b.com', age: 5 })
    await new Promise((r) => setTimeout(r, 0))
    expect(snapshots[snapshots.length - 1]).toEqual(['u2'])

    unsubscribe()
  })
})
