import { freshDb } from './support/db'
import Pea from '../src/Pea'
import PSHIndexing from '../src/PSHIndexing'

interface User extends Pea {
  email: string
}

describe('PSHTransaction', () => {
  it('preserves the id on the document being added (regression: add() called col.ref() with no id, so every write silently landed under a fresh random uuid instead of the caller\'s id)', async () => {
    const db = await freshDb()
    const users = db.col('users')
    const tx = db.transaction()
    tx.add(users, { id: 'u1', collection: 'users', email: 'a@b.com' } as User)
    await tx.execute()
    expect(await users.get<User>('u1')).not.toBeNull()
    expect(await users.count()).toBe(1)
  })

  it('waits for a not-yet-created collection\'s table before executing (regression: execute() ran the batched INSERTs without awaiting collection init, racing the collection\'s own lazy table creation)', async () => {
    const db = await freshDb()
    // Force table creation to take a tick, so the race is deterministic
    // instead of depending on incidental same-microtask timing (which, in
    // practice, made this bug pass or fail depending on unrelated code
    // nearby -- not something a regression test can rely on).
    const realCreate = db.create.bind(db)
    jest.spyOn(db, 'create').mockImplementation(async (name: string) => {
      await new Promise((r) => setTimeout(r, 20))
      return realCreate(name)
    })

    const users = db.col('users') // constructor kicks off initialize() -> the (now delayed) create()
    const tx = db.transaction()
    tx.add(users, { id: 'u1', collection: 'users', email: 'a@b.com' } as User)
    await expect(tx.execute()).resolves.toBeUndefined()
    expect(await users.get<User>('u1')).not.toBeNull()
  })

  it('writes everything added before execute() is called', async () => {
    const db = await freshDb()
    const users = db.col('users')
    const tx = db.transaction()
    tx.add(users, { id: 'u1', collection: 'users', email: 'a@b.com' } as User)
    tx.add(users, { id: 'u2', collection: 'users', email: 'b@b.com' } as User)
    expect(tx.count).toBe(2)
    await tx.execute()
    expect(tx.count).toBe(0)
    expect(await users.count()).toBe(2)
  })

  it('executeBatch flushes at the given batch size and returns the total processed', async () => {
    const db = await freshDb()
    const users = db.col('users')
    const tx = db.transaction()
    const items = [1, 2, 3, 4, 5]
    const total = await tx.executeBatch(
      items,
      (i) => tx.add(users, { id: `u${i}`, collection: 'users', email: `${i}@b.com` } as User),
      2
    )
    expect(total).toBe(5)
    expect(await users.count()).toBe(5)
  })

  it('executeAsyncBatch does the same for an async generator source', async () => {
    const db = await freshDb()
    const users = db.col('users')
    const tx = db.transaction()

    async function* source() {
      for (let i = 1; i <= 3; i++) yield i
    }

    const total = await tx.executeAsyncBatch(
      source(),
      async (i) => { tx.add(users, { id: `u${i}`, collection: 'users', email: `${i}@b.com` } as User) },
      10
    )
    expect(total).toBe(3)
    expect(await users.count()).toBe(3)
  })

  describe('remove', () => {
    const user = (id: string, email: string): User => ({ id, collection: 'users', email })

    it('saves and deletes together, across collections', async () => {
      const db = await freshDb()
      await db.col('users').save(user('u1', 'a@b.com'))
      const tx = db.transaction()
      tx.add(db.col('users'), user('u2', 'b@b.com'))
      tx.remove(db.col('users'), 'u1')
      tx.add(db.col('meta'), { id: 'cursor', collection: 'meta' })
      expect(tx.count).toBe(3)
      await tx.execute()

      expect(tx.count).toBe(0)
      expect((await db.col('users').all()).map(u => u.id)).toEqual(['u2'])
      expect(await db.col('meta').count()).toBe(1)
    })

    it('stores nothing if any write fails, and keeps the batch queued', async () => {
      const db = await freshDb({ indices: { users: [PSHIndexing.make({ path: 'email', unique: true })] } })
      const users = db.col('users')
      await users.save(user('u1', 'a@b.com'))
      await users.save(user('u2', 'taken@b.com'))
      const tx = db.transaction()
      tx.remove(users, 'u1')
      tx.add(users, user('u3', 'taken@b.com'))
      await expect(tx.execute()).rejects.toThrow(/UNIQUE/)

      expect((await users.all()).map(u => u.id).sort()).toEqual(['u1', 'u2'])
      expect(tx.count).toBe(2)
    })

    it('runs in call order, so the last call for an id wins', async () => {
      const db = await freshDb()
      const users = db.col('users')
      const tx = db.transaction()
      tx.add(users, user('gone', 'a@b.com'))
      tx.remove(users, 'gone')
      tx.remove(users, 'kept')
      tx.add(users, user('kept', 'b@b.com'))
      await tx.execute()
      expect((await users.all()).map(u => u.id)).toEqual(['kept'])
    })

    it('accepts a collection that does not exist yet', async () => {
      const db = await freshDb()
      const tx = db.transaction()
      tx.remove(db.col('users'), 'u1')
      await tx.execute()
      expect(await db.col('users').count()).toBe(0)
    })
  })
})
