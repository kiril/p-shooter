import { freshDb } from './support/db'
import Pea from '../src/Pea'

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

  it('queues every batched document for sync (regression: the batch path left the outbox out, so batched documents never synced)', async () => {
    const db = await freshDb({ sync: { nodeId: 'deviceA' } })
    const users = db.col('users')
    await users.save<User>({ id: 'u1', collection: 'users', email: 'old@b.com' })
    await users.delete('u1')
    await db.outbox!.ack((await db.outbox!.pending(10)).map(e => e.seq))

    const tx = db.transaction()
    tx.add(users, { id: 'u1', collection: 'users', email: 'a@b.com' } as User)
    tx.add(users, { id: 'u2', collection: 'users', email: 'b@b.com' } as User)
    await tx.execute()

    const queued = await db.outbox!.pending(10)
    expect(queued.map(e => [e.id, e.op, JSON.parse(e.json!).email])).toEqual([['u1', 'upsert', 'a@b.com'], ['u2', 'upsert', 'b@b.com']])
    // The queued version is the stored one, and the earlier delete no longer applies.
    expect(await db.outbox!.documentHlc('users', 'u1')).toBe(queued[0].hlc)
    expect(await db.outbox!.tombstoneHlc('users', 'u1')).toBeNull()
    // The clock is persisted, so a restart can't reissue these timestamps.
    expect(await db.outbox!.getClockState()).toEqual(db.clock!.state)
  })
})
