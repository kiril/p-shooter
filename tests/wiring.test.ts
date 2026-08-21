import { freshDb } from './support/db'
import PSHIndexing from '../src/PSHIndexing'
import Pea from '../src/Pea'

interface User extends Pea {
  email: string
  address?: { geo?: { lat?: number } }
}

describe('wiring sanity', () => {
  it('creates a collection, writes, reads, and indexes a nested path', async () => {
    const db = await freshDb({
      indices: {
        users: [
          PSHIndexing.make({ path: 'email', unique: true }),
          PSHIndexing.make({ path: 'address.geo.lat', type: 'REAL' }),
        ],
      },
    })
    const users = db.col('users')
    await users.save<User>({ id: 'u1', collection: 'users', email: 'a@b.com', address: { geo: { lat: 1.5 } } })
    const u = await users.get<User>('u1')
    expect(u?.email).toBe('a@b.com')

    const desc = await users.describe()
    const cols = desc.columns.map((c: any) => c.name)
    expect(cols).toEqual(expect.arrayContaining(['id', 'json', 'date', 'email', 'address__geo__lat']))

    const found = await users.find<User>({ email: ['in', ['a@b.com', 'x@y.com']] })
    expect(found.map(f => f.id)).toEqual(['u1'])

    // re-save (upsert path) should not throw
    await users.save<User>({ id: 'u1', collection: 'users', email: 'a@b.com', address: { geo: { lat: 2 } } })
    const u2 = await users.get<User>('u1')
    expect(u2?.address?.geo?.lat).toBe(2)
  })
})
