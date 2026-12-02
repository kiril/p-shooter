import { freshDb } from './support/db'
import PSHIndexing from '../src/PSHIndexing'
import Pea from '../src/Pea'

interface User extends Pea {
  email?: string
  age?: number | string
  address?: { geo?: { lat?: number } }
}

/**
 * Live queries run a *different* query engine than find() does: find() goes to
 * SQL, while onQuery decides whether a written document belongs in the result
 * set using matchesQuery in JS. These tests pin the places those two engines
 * have to agree -- where they don't, a subscriber silently never sees a
 * document that find() would happily return.
 */

/** Waits for the event loop to drain the async onQuery handler and its requery. */
const settle = async () => {
  for (let i = 0; i < 5; i++) await new Promise(r => setTimeout(r, 0))
}

const indexed = {
  indices: {
    users: [
      PSHIndexing.make({ path: 'age', type: 'INT' }),
      PSHIndexing.make({ path: 'address.geo.lat', type: 'REAL' }),
    ],
  },
}

describe('onQuery agrees with find() on nested index columns', () => {
  it('delivers a newly-written document that enters a nested-column query', async () => {
    const db = await freshDb(indexed)
    const users = db.col('users')
    const delivered: string[][] = []
    users.onQuery<User>({ 'address__geo__lat': ['<', 50] }, rows => { delivered.push(rows.map(r => r.id)) })
    await settle()

    await users.save<User>({ id: 'near', collection: 'users', address: { geo: { lat: 10 } } })
    await settle()

    // find() returns it, so the live subscriber must see it too.
    expect((await users.find<User>({ 'address__geo__lat': ['<', 50] })).map(r => r.id)).toEqual(['near'])
    expect(delivered[delivered.length - 1]).toEqual(['near'])
  })

  it('ignores a written document that does not enter the query', async () => {
    const db = await freshDb(indexed)
    const users = db.col('users')
    const delivered: string[][] = []
    users.onQuery<User>({ 'address__geo__lat': ['<', 50] }, rows => { delivered.push(rows.map(r => r.id)) })
    await settle()
    const before = delivered.length

    await users.save<User>({ id: 'far', collection: 'users', address: { geo: { lat: 80 } } })
    await settle()

    expect(delivered.length).toBe(before) // no spurious delivery
  })

  it('still evicts a document that leaves a nested-column query', async () => {
    const db = await freshDb(indexed)
    const users = db.col('users')
    await users.save<User>({ id: 'u1', collection: 'users', address: { geo: { lat: 10 } } })

    const delivered: string[][] = []
    users.onQuery<User>({ 'address__geo__lat': ['<', 50] }, rows => { delivered.push(rows.map(r => r.id)) })
    await settle()
    expect(delivered[0]).toEqual(['u1'])

    await users.save<User>({ id: 'u1', collection: 'users', address: { geo: { lat: 80 } } })
    await settle()
    expect(delivered[delivered.length - 1]).toEqual([])
  })

  it('handles a single-level promoted column too', async () => {
    const db = await freshDb(indexed)
    const users = db.col('users')
    const delivered: string[][] = []
    users.onQuery<User>({ age: ['>', 18] }, rows => { delivered.push(rows.map(r => r.id)) })
    await settle()

    await users.save<User>({ id: 'adult', collection: 'users', age: 42 })
    await settle()
    expect(delivered[delivered.length - 1]).toEqual(['adult'])
  })
})

describe('onQuery agrees with find() on SQLite column affinity', () => {
  it('admits a document whose value SQLite coerces to the declared type', async () => {
    // SQLite gives the generated column INTEGER affinity, so a JSON string
    // "5" is stored as integer 5 and matches `age = 5`. The live query has to
    // reach the same verdict or the subscriber never sees the document.
    const db = await freshDb(indexed)
    const users = db.col('users')
    const delivered: string[][] = []
    users.onQuery<User>({ age: 5 }, rows => { delivered.push(rows.map(r => r.id)) })
    await settle()

    await users.save<User>({ id: 'strnum', collection: 'users', age: '5' })
    await settle()

    expect((await users.find<User>({ age: 5 })).map(r => r.id)).toEqual(['strnum'])
    expect(delivered[delivered.length - 1]).toEqual(['strnum'])
  })

  it('does not coerce a non-numeric string into a numeric match', async () => {
    // SQLite only converts text to a number when the conversion is lossless;
    // 'abc' stays text and does not equal 0.
    const db = await freshDb(indexed)
    const users = db.col('users')
    const delivered: string[][] = []
    users.onQuery<User>({ age: 0 }, rows => { delivered.push(rows.map(r => r.id)) })
    await settle()
    const before = delivered.length

    await users.save<User>({ id: 'notanumber', collection: 'users', age: 'abc' })
    await settle()

    expect((await users.find<User>({ age: 0 })).map(r => r.id)).toEqual([])
    expect(delivered.length).toBe(before)
  })
})
