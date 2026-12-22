import { freshPair } from './support/db'
import FakeSQLite from './support/FakeSQLite'
import FakeTransport from './support/FakeTransport'
import PSHDatabase, { PSHDatabaseConfig } from '../src/PSHDatabase'
import PSHSyncEngine from '../src/sync/PSHSyncEngine'
import PSHIndexing from '../src/PSHIndexing'
import PSHHybridClock from '../src/sync/PSHHybridClock'
import { PSHChange, PSHConflictResolver, PSHSyncTransport } from '../src/sync/PSHSyncTypes'
import Pea from '../src/Pea'

interface User extends Pea {
  email?: string
  age?: number
}

const config = (nodeId: string, extra: Partial<PSHDatabaseConfig['sync']> = {}): PSHDatabaseConfig => ({
  sync: { nodeId, ...extra } as PSHDatabaseConfig['sync'],
  indices: { users: [PSHIndexing.make({ path: 'age', type: 'INT' })] },
})

const change = (over: Partial<PSHChange> & { hlc: string }): PSHChange => ({
  collection: 'users', id: 'u1', op: 'upsert',
  json: JSON.stringify({ id: 'u1', collection: 'users', age: 1 }),
  ...over,
})

/** A timestamp from a notional other device, at a chosen wall time. */
const remoteHlc = (wall: number, node = 'deviceB') =>
  new PSHHybridClock(node, () => wall).now()

describe('PSHSyncEngine setup', () => {
  it('refuses to attach to a database without sync enabled', async () => {
    const { db } = await freshPair({ indices: { users: [] } })
    expect(() => new PSHSyncEngine(db, new FakeTransport()))
      .toThrow(/was not opened with config.sync/)
  })
})

describe('PSHSyncEngine.push', () => {
  it('sends queued changes oldest-first and clears the outbox', async () => {
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    const engine = new PSHSyncEngine(db, transport)

    await db.col('users').save<User>({ id: 'u1', collection: 'users', age: 1 })
    await db.col('users').save<User>({ id: 'u2', collection: 'users', age: 2 })

    expect(await engine.push()).toBe(2)
    expect(transport.received.map(c => c.id)).toEqual(['u1', 'u2'])
    expect(await engine.pendingCount()).toBe(0)
  })

  it('does not send local bookkeeping columns', async () => {
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    await db.col('users').save<User>({ id: 'u1', collection: 'users', age: 1 })
    await new PSHSyncEngine(db, transport).push()
    expect(Object.keys(transport.received[0]).sort()).toEqual(['collection', 'hlc', 'id', 'json', 'op'])
  })

  it('leaves the batch queued when the transport fails, and retries it later', async () => {
    // The entire reason for an outbox: a failed send must not lose the change.
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    const engine = new PSHSyncEngine(db, transport)
    await db.col('users').save<User>({ id: 'u1', collection: 'users', age: 1 })

    transport.failPushWith = new Error('network down')
    await expect(engine.push()).rejects.toThrow(/network down/)
    expect(await engine.pendingCount()).toBe(1)
    expect((await db.outbox!.pending(1))[0].attempts).toBe(1)

    transport.failPushWith = null
    expect(await engine.push()).toBe(1)
    expect(await engine.pendingCount()).toBe(0)
    expect(transport.received).toHaveLength(1)
  })

  it('drains in batches of the configured size', async () => {
    const { db } = await freshPair(config('deviceA', { batchSize: 2 }))
    const transport = new FakeTransport()
    const engine = new PSHSyncEngine(db, transport)
    for (let i = 0; i < 5; i++) {
      await db.col('users').save<User>({ id: `u${i}`, collection: 'users', age: i })
    }
    expect(await engine.push()).toBe(5)
    expect(transport.batches).toEqual([2, 2, 1])
  })

  it('is a no-op with an empty outbox', async () => {
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    expect(await new PSHSyncEngine(db, transport).push()).toBe(0)
    expect(transport.batches).toEqual([])
  })
})

describe('PSHSyncEngine.pull', () => {
  it('applies a remote change and makes it readable locally', async () => {
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    transport.queue([change({
      hlc: remoteHlc(9_000_000_000_000),
      json: JSON.stringify({ id: 'u1', collection: 'users', email: 'remote@x.com', age: 7 }),
    })])

    expect(await new PSHSyncEngine(db, transport).pull()).toEqual({ applied: 1, skipped: 0 })
    expect((await db.col('users').get<User>('u1'))?.email).toBe('remote@x.com')
  })

  it('populates generated index columns for a pulled document', async () => {
    // Applying a remote change goes through a different write path than save(),
    // so the promoted columns have to work there too.
    const { db, driver } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    transport.queue([change({ hlc: remoteHlc(9_000_000_000_000), json: JSON.stringify({ id: 'u1', collection: 'users', age: 33 }) })])
    await new PSHSyncEngine(db, transport).pull()

    const rows = await driver.query<{ age: number }>('SELECT age FROM users WHERE id = ?', ['u1'])
    expect(rows[0].age).toBe(33)
    expect((await db.col('users').find<User>({ age: 33 })).map(u => u.id)).toEqual(['u1'])
  })

  it('does not re-queue what it just pulled', async () => {
    // Otherwise two synced devices echo the same document at each other forever.
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    transport.queue([change({ hlc: remoteHlc(9_000_000_000_000) })])
    await new PSHSyncEngine(db, transport).pull()
    expect(await db.outbox!.count()).toBe(0)
  })

  it('applies a remote delete', async () => {
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    await db.col('users').save<User>({ id: 'u1', collection: 'users', age: 1 })
    transport.queue([change({ op: 'delete', json: undefined, hlc: remoteHlc(9_000_000_000_000) })])

    await new PSHSyncEngine(db, transport).pull()
    expect(await db.col('users').get<User>('u1')).toBeNull()
  })

  it('persists the cursor and hands it back on the next pull', async () => {
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    const engine = new PSHSyncEngine(db, transport)
    transport.queue([]); transport.queue([])
    await engine.pull()
    await engine.pull()
    expect(transport.cursors).toEqual([null, 'cursor-1'])
    expect(await db.outbox!.getCursor()).toBe('cursor-2')
  })

  it('pulls every page (regression: it stopped after the first, so sync() reported success with changes still waiting)', async () => {
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    for (const id of ['u1', 'u2', 'u3']) {
      transport.queue([change({ id, hlc: remoteHlc(9_000_000_000_000), json: JSON.stringify({ id, collection: 'users' }) })])
    }
    expect(await new PSHSyncEngine(db, transport).pull()).toEqual({ applied: 3, skipped: 0 })
    expect(transport.cursors).toEqual([null, 'cursor-1', 'cursor-2', 'cursor-3'])
  })

  it('follows hasMore when the transport reports it', async () => {
    // An empty page in the middle (everything filtered out, say) isn't the end,
    // and the last page needs no extra request to confirm it.
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    const pages = [{ changes: [], cursor: 'a', hasMore: true }, { changes: [change({ hlc: remoteHlc(9_000_000_000_000) })], cursor: 'b', hasMore: false }]
    const pull = jest.spyOn(transport, 'pull').mockImplementation(async () => pages.shift()!)
    expect(await new PSHSyncEngine(db, transport).pull()).toEqual({ applied: 1, skipped: 0 })
    expect(pull).toHaveBeenCalledTimes(2)
  })

  it('stops when the cursor stops moving, and fails if hasMore says otherwise', async () => {
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    const page = { changes: [change({ hlc: remoteHlc(9_000_000_000_000) })], cursor: 'same' }
    const pull = jest.spyOn(transport, 'pull').mockResolvedValue(page)
    expect(await new PSHSyncEngine(db, transport).pull()).toEqual({ applied: 1, skipped: 1 })
    expect(pull).toHaveBeenCalledTimes(2)
    pull.mockResolvedValue({ ...page, hasMore: true } as Awaited<ReturnType<PSHSyncTransport['pull']>>)
    await expect(new PSHSyncEngine(db, transport).pull()).rejects.toThrow(/without advancing the cursor/)
  })

  it('keeps the cursor of the last applied page when a later page fails', async () => {
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    transport.queue([change({ hlc: remoteHlc(9_000_000_000_000) })])
    const first = transport.pull.bind(transport)
    transport.pull = async (cursor) => { if (cursor) throw new Error('offline'); return first(cursor) }
    await expect(new PSHSyncEngine(db, transport).pull()).rejects.toThrow(/offline/)
    expect(await db.outbox!.getCursor()).toBe('cursor-1')
  })

  it('notifies live subscribers about a pulled change', async () => {
    // A pulled change is as real as a local one -- useFresh/onDoc must see it.
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    const seen: Array<User | undefined> = []
    db.col('users').onDoc<User>('u1', doc => seen.push(doc))

    transport.queue([change({ hlc: remoteHlc(9_000_000_000_000), json: JSON.stringify({ id: 'u1', collection: 'users', age: 5 }) })])
    await new PSHSyncEngine(db, transport).pull()
    await new Promise(r => setTimeout(r, 0))
    expect(seen.some(d => d?.age === 5)).toBe(true)
  })
})

describe('conflict resolution', () => {
  it('keeps the local version when the remote change is older', async () => {
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    await db.col('users').save<User>({ id: 'u1', collection: 'users', age: 99 }) // "now"

    // Remote wrote at wall time 1 -- ancient.
    transport.queue([change({ hlc: remoteHlc(1), json: JSON.stringify({ id: 'u1', collection: 'users', age: 1 }) })])
    expect(await new PSHSyncEngine(db, transport).pull()).toEqual({ applied: 0, skipped: 1 })
    expect((await db.col('users').get<User>('u1'))?.age).toBe(99)
  })

  it('does not resurrect a document deleted locally while offline', async () => {
    // The tombstone's whole purpose. Without it the remote upsert would look
    // newer than nothing at all and the document would silently come back.
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    const users = db.col('users')
    await users.save<User>({ id: 'u1', collection: 'users', age: 1 })
    await users.delete('u1')

    transport.queue([change({ hlc: remoteHlc(1), json: JSON.stringify({ id: 'u1', collection: 'users', age: 1 }) })])
    expect(await new PSHSyncEngine(db, transport).pull()).toEqual({ applied: 0, skipped: 1 })
    expect(await users.get<User>('u1')).toBeNull()
  })

  it('does revive a locally-deleted document when the remote write is genuinely newer', async () => {
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    const users = db.col('users')
    await users.save<User>({ id: 'u1', collection: 'users', age: 1 })
    await users.delete('u1')

    transport.queue([change({ hlc: remoteHlc(9_000_000_000_000), json: JSON.stringify({ id: 'u1', collection: 'users', age: 2 }) })])
    expect(await new PSHSyncEngine(db, transport).pull()).toEqual({ applied: 1, skipped: 0 })
    expect((await users.get<User>('u1'))?.age).toBe(2)
    // and the tombstone is gone, so it can't beat later writes
    expect(await db.outbox!.tombstoneHlc('users', 'u1')).toBeNull()
  })

  it('applying the same change twice is idempotent', async () => {
    // pull() advances the cursor only after applying a whole page, so a page
    // can legitimately be re-delivered.
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    const engine = new PSHSyncEngine(db, transport)
    const c = change({ hlc: remoteHlc(9_000_000_000_000) })
    transport.queue([c])
    expect(await engine.pull()).toEqual({ applied: 1, skipped: 0 })
    transport.queue([c]) // delivered again, on a later pull
    expect(await engine.pull()).toEqual({ applied: 0, skipped: 1 })
  })

  it('honours a custom resolver that keeps local', async () => {
    const resolve: PSHConflictResolver = ({ local }) => local!
    const { db } = await freshPair(config('deviceA', { resolve }))
    const transport = new FakeTransport()
    await db.col('users').save<User>({ id: 'u1', collection: 'users', age: 1 })

    // Remote is much newer, but the resolver overrides last-write-wins.
    transport.queue([change({ hlc: remoteHlc(9_000_000_000_000), json: JSON.stringify({ id: 'u1', collection: 'users', age: 2 }) })])
    expect(await new PSHSyncEngine(db, transport).pull()).toEqual({ applied: 0, skipped: 1 })
    expect((await db.col('users').get<User>('u1'))?.age).toBe(1)
  })

  it('queues a resolver-produced merge so other devices see it', async () => {
    // A merge exists nowhere else yet, so unlike a plain applied remote change
    // it does have to go out.
    const merged = JSON.stringify({ id: 'u1', collection: 'users', age: 42, email: 'merged@x.com' })
    const resolve: PSHConflictResolver = ({ remote }) => ({ ...remote, json: merged })
    const { db } = await freshPair(config('deviceA', { resolve }))
    const transport = new FakeTransport()
    await db.col('users').save<User>({ id: 'u1', collection: 'users', age: 1 })
    await db.outbox!.ack((await db.outbox!.pending(10)).map(e => e.seq))

    transport.queue([change({ hlc: remoteHlc(9_000_000_000_000) })])
    expect(await new PSHSyncEngine(db, transport).pull()).toEqual({ applied: 1, skipped: 0 })
    expect((await db.col('users').get<User>('u1'))?.email).toBe('merged@x.com')
    const queued = await db.outbox!.pending(10)
    expect(queued).toHaveLength(1)
    expect(JSON.parse(queued[0].json!).email).toBe('merged@x.com')
  })
})

describe('PSHSyncEngine.sync', () => {
  it('pushes before pulling', async () => {
    // Pulling first would resolve a remote version against local state the
    // remote has not seen, so a good local write could lose to an older one.
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    const order: string[] = []
    const origPush = transport.push.bind(transport)
    const origPull = transport.pull.bind(transport)
    transport.push = async (c) => { order.push('push'); return origPush(c) }
    transport.pull = async (c) => { order.push('pull'); return origPull(c) }

    await db.col('users').save<User>({ id: 'u1', collection: 'users', age: 1 })
    transport.queue([])
    const result = await new PSHSyncEngine(db, transport).sync()
    expect(order).toEqual(['push', 'pull'])
    expect(result).toEqual({ pushed: 1, applied: 0, skipped: 0, remaining: 0 })
  })

  it('shares one run between overlapping callers', async () => {
    // Two concurrent drains would hand the same outbox rows to the transport twice.
    const { db } = await freshPair(config('deviceA'))
    const transport = new FakeTransport()
    const engine = new PSHSyncEngine(db, transport)
    await db.col('users').save<User>({ id: 'u1', collection: 'users', age: 1 })
    transport.queue([])

    const [a, b] = await Promise.all([engine.sync(), engine.sync()])
    expect(a).toBe(b)
    expect(transport.received).toHaveLength(1)
  })
})

describe('two devices converge', () => {
  const relay = async (from: PSHDatabase, to: PSHDatabase) => {
    // Hand everything `from` has queued directly to `to`, as a remote would.
    const pending = await from.outbox!.pending(100)
    await from.outbox!.ack(pending.map(p => p.seq))
    for (const p of pending) {
      await to.applyRemote({ collection: p.collection, id: p.id, op: p.op, hlc: p.hlc, json: p.json })
    }
  }

  it('reaches the same state regardless of local clock skew', async () => {
    const a = await PSHDatabase.forTesting(new FakeSQLite('a.db'), config('deviceA'))
    const b = await PSHDatabase.forTesting(new FakeSQLite('b.db'), config('deviceB'))

    await a.col('users').save<User>({ id: 'u1', collection: 'users', age: 1, email: 'from-a@x.com' })
    await relay(a, b)
    expect((await b.col('users').get<User>('u1'))?.email).toBe('from-a@x.com')

    // b now edits it and relays back.
    await b.col('users').save<User>({ id: 'u1', collection: 'users', age: 2, email: 'from-b@x.com' })
    await relay(b, a)
    expect((await a.col('users').get<User>('u1'))?.email).toBe('from-b@x.com')

    // and a delete on a propagates to b
    await a.col('users').delete('u1')
    await relay(a, b)
    expect(await b.col('users').get<User>('u1')).toBeNull()
  })

  it('does not let a stale echo undo a newer write', async () => {
    const a = await PSHDatabase.forTesting(new FakeSQLite('a2.db'), config('deviceA'))
    const b = await PSHDatabase.forTesting(new FakeSQLite('b2.db'), config('deviceB'))

    await a.col('users').save<User>({ id: 'u1', collection: 'users', age: 1 })
    const stale = (await a.outbox!.pending(10))[0]
    await relay(a, b)

    // b makes a newer write...
    await b.col('users').save<User>({ id: 'u1', collection: 'users', age: 2 })
    // ...and then a's original change is redelivered late.
    await b.applyRemote({ collection: 'users', id: 'u1', op: 'upsert', hlc: stale.hlc, json: stale.json })
    expect((await b.col('users').get<User>('u1'))?.age).toBe(2)
  })
})
