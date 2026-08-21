import { freshPair } from './support/db'
import FakeSQLite from './support/FakeSQLite'
import PSHDatabase from '../src/PSHDatabase'
import PSHIndexing from '../src/PSHIndexing'
import { OUTBOX_TABLE, TOMBSTONE_TABLE } from '../src/sync/PSHOutbox'
import Pea from '../src/Pea'

interface User extends Pea {
  email?: string
  age?: number
}

const syncing = (nodeId = 'deviceA') => ({
  sync: { nodeId },
  indices: { users: [PSHIndexing.make({ path: 'age', type: 'INT' })] },
})

describe('sync bookkeeping is opt-in', () => {
  it('creates no sync tables and no outbox when sync is not configured', async () => {
    const { db } = await freshPair({ indices: { users: [] } })
    expect(db.outbox).toBeNull()
    expect(db.clock).toBeNull()
    await db.col('users').save<User>({ id: 'u1', collection: 'users', email: 'a@b.com' })
    expect(await db.tables()).not.toContain(OUTBOX_TABLE)
  })

  it('writes no hlc column when sync is off', async () => {
    const { db } = await freshPair({ indices: { users: [] } })
    const names = (await db.describe('users')).columns.map((c: any) => c.name)
    expect(names).not.toContain('hlc')
  })
})

describe('outbox enqueues on write', () => {
  it('queues an upsert carrying the document json and a version', async () => {
    const { db, driver } = await freshPair(syncing())
    await db.col('users').save<User>({ id: 'u1', collection: 'users', email: 'a@b.com', age: 42 })

    const pending = await db.outbox!.pending(10)
    expect(pending).toHaveLength(1)
    expect(pending[0]).toMatchObject({ collection: 'users', id: 'u1', op: 'upsert', attempts: 0 })
    expect(JSON.parse(pending[0].json!)).toEqual({ id: 'u1', collection: 'users', email: 'a@b.com', age: 42 })

    // The queued json is byte-identical to what was stored -- if these could
    // diverge, the remote would receive something other than what is local.
    const row = await driver.query<{ json: string, hlc: string }>('SELECT json, hlc FROM users WHERE id = ?', ['u1'])
    expect(pending[0].json).toBe(row[0].json)
    expect(pending[0].hlc).toBe(row[0].hlc)
  })

  it('stamps each write with an increasing version', async () => {
    const { db } = await freshPair(syncing())
    const users = db.col('users')
    await users.save<User>({ id: 'u1', collection: 'users', age: 1 })
    await users.save<User>({ id: 'u2', collection: 'users', age: 2 })
    await users.save<User>({ id: 'u1', collection: 'users', age: 3 })

    const hlcs = (await db.outbox!.pending(10)).map(e => e.hlc)
    expect(hlcs).toHaveLength(3)
    expect(hlcs).toEqual([...hlcs].sort()) // oldest first, strictly increasing
    expect(new Set(hlcs).size).toBe(3)
  })

  it('does not leak `saved` into the queued json', async () => {
    const { db } = await freshPair(syncing())
    await db.col('users').save<User>({ id: 'u1', collection: 'users', email: 'a@b.com', saved: 123456 })
    const [entry] = await db.outbox!.pending(10)
    expect(JSON.parse(entry.json!)).not.toHaveProperty('saved')
  })

  it('writes the document and its outbox row in one transaction', async () => {
    // If these could commit separately, a crash between them loses the change
    // silently -- it exists locally with nothing recording that it must sync.
    const { db, driver } = await freshPair(syncing())
    let transactions = 0
    const original = driver.transaction.bind(driver)
    driver.transaction = (cb) => { transactions++; return original(cb) }

    await db.col('users').save<User>({ id: 'u1', collection: 'users', age: 1 })
    expect(transactions).toBe(1)
    expect(await db.outbox!.count()).toBe(1)
    expect(await db.col('users').get<User>('u1')).not.toBeNull()
  })
})

describe('outbox and tombstones on delete', () => {
  it('queues a delete and records a tombstone', async () => {
    const { db } = await freshPair(syncing())
    await db.col('users').save<User>({ id: 'u1', collection: 'users', age: 1 })
    await db.outbox!.ack((await db.outbox!.pending(10)).map(e => e.seq))

    await db.col('users').delete('u1')

    const pending = await db.outbox!.pending(10)
    expect(pending).toHaveLength(1)
    expect(pending[0]).toMatchObject({ collection: 'users', id: 'u1', op: 'delete' })
    expect(pending[0].json).toBeUndefined()

    // The tombstone is what stops a remote update from resurrecting the doc.
    expect(await db.outbox!.tombstoneHlc('users', 'u1')).toBe(pending[0].hlc)
    expect(await db.col('users').get<User>('u1')).toBeNull()
  })

  it('clears the tombstone when the document is written again', async () => {
    // Otherwise a delete would keep beating every later write to that id.
    const { db, driver } = await freshPair(syncing())
    const users = db.col('users')
    await users.save<User>({ id: 'u1', collection: 'users', age: 1 })
    await users.delete('u1')
    expect(await db.outbox!.tombstoneHlc('users', 'u1')).not.toBeNull()

    await users.save<User>({ id: 'u1', collection: 'users', age: 2 })
    expect(await db.outbox!.tombstoneHlc('users', 'u1')).toBeNull()
    const rows = await driver.query<{ n: number }>(`SELECT count(*) as n FROM ${TOMBSTONE_TABLE}`)
    expect(rows[0].n).toBe(0)
  })

  it('keeps the newest hlc when an id is deleted twice', async () => {
    const { db } = await freshPair(syncing())
    const users = db.col('users')
    await users.save<User>({ id: 'u1', collection: 'users', age: 1 })
    await users.delete('u1')
    const first = await db.outbox!.tombstoneHlc('users', 'u1')
    await users.save<User>({ id: 'u1', collection: 'users', age: 2 })
    await users.delete('u1')
    const second = await db.outbox!.tombstoneHlc('users', 'u1')
    expect(second! > first!).toBe(true)
  })
})

describe('outbox queue management', () => {
  it('returns oldest first and respects the limit', async () => {
    const { db } = await freshPair(syncing())
    for (let i = 0; i < 5; i++) {
      await db.col('users').save<User>({ id: `u${i}`, collection: 'users', age: i })
    }
    const first = await db.outbox!.pending(2)
    expect(first.map(e => e.id)).toEqual(['u0', 'u1'])
    expect(first[0].seq).toBeLessThan(first[1].seq)
    expect(await db.outbox!.count()).toBe(5)
  })

  it('ack drops only the acknowledged rows', async () => {
    const { db } = await freshPair(syncing())
    for (let i = 0; i < 3; i++) {
      await db.col('users').save<User>({ id: `u${i}`, collection: 'users', age: i })
    }
    const batch = await db.outbox!.pending(2)
    await db.outbox!.ack(batch.map(e => e.seq))
    const left = await db.outbox!.pending(10)
    expect(left.map(e => e.id)).toEqual(['u2'])
  })

  it('ack of nothing is a no-op', async () => {
    const { db } = await freshPair(syncing())
    await db.col('users').save<User>({ id: 'u1', collection: 'users', age: 1 })
    await db.outbox!.ack([])
    expect(await db.outbox!.count()).toBe(1)
  })

  it('recordFailure increments attempts so a stuck change is visible', async () => {
    const { db } = await freshPair(syncing())
    await db.col('users').save<User>({ id: 'u1', collection: 'users', age: 1 })
    const [entry] = await db.outbox!.pending(1)
    await db.outbox!.recordFailure([entry.seq])
    await db.outbox!.recordFailure([entry.seq])
    expect((await db.outbox!.pending(1))[0].attempts).toBe(2)
  })

  it('does not reuse a seq after the row is acknowledged', async () => {
    // AUTOINCREMENT, not bare rowid: a reused number could make an
    // acknowledged change's seq reappear on a different change.
    const { db } = await freshPair(syncing())
    await db.col('users').save<User>({ id: 'u1', collection: 'users', age: 1 })
    const [first] = await db.outbox!.pending(1)
    await db.outbox!.ack([first.seq])
    await db.col('users').save<User>({ id: 'u2', collection: 'users', age: 2 })
    const [second] = await db.outbox!.pending(1)
    expect(second.seq).toBeGreaterThan(first.seq)
  })
})

describe('outbox persistence across restarts', () => {
  it('keeps queued changes and the cursor', async () => {
    const driver = new FakeSQLite('restart.db')
    const before = await PSHDatabase.forTesting(driver, syncing())
    await before.col('users').save<User>({ id: 'u1', collection: 'users', age: 1 })
    await before.outbox!.setCursor('remote-cursor-7')

    const after = await PSHDatabase.forTesting(driver, syncing())
    expect(await after.outbox!.count()).toBe(1)
    expect(await after.outbox!.getCursor()).toBe('remote-cursor-7')
  })

  it('resumes the clock so a restart cannot re-issue a used version', async () => {
    const driver = new FakeSQLite('clock.db')
    const before = await PSHDatabase.forTesting(driver, syncing())
    await before.col('users').save<User>({ id: 'u1', collection: 'users', age: 1 })
    const lastHlc = (await before.outbox!.pending(10)).pop()!.hlc

    const after = await PSHDatabase.forTesting(driver, syncing())
    await after.col('users').save<User>({ id: 'u2', collection: 'users', age: 2 })
    const resumed = (await after.outbox!.pending(10)).pop()!.hlc
    expect(resumed > lastHlc).toBe(true)
  })

  it('reports no cursor before the first pull', async () => {
    const { db } = await freshPair(syncing())
    expect(await db.outbox!.getCursor()).toBeNull()
  })
})

describe('PSHOutbox.documentHlc', () => {
  it('reads the live version of a document, and null when absent', async () => {
    const { db } = await freshPair(syncing())
    await db.col('users').save<User>({ id: 'u1', collection: 'users', age: 1 })
    const [entry] = await db.outbox!.pending(1)
    expect(await db.outbox!.documentHlc('users', 'u1')).toBe(entry.hlc)
    expect(await db.outbox!.documentHlc('users', 'nope')).toBeNull()
  })

  it('returns null rather than throwing for a collection that does not exist yet', async () => {
    const { db } = await freshPair(syncing())
    expect(await db.outbox!.documentHlc('never_created', 'x')).toBeNull()
  })
})
