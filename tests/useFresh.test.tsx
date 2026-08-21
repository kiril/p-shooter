// @testing-library/react-native itself imports the real `react-native`
// package at module scope, which (like PSHSQLiteWrapper -- see the comment
// in PSHDatabase.connect()) can't load outside a real RN/Metro babel
// pipeline; that's why this repo doesn't use the `react-native` jest preset
// (see jest.config.js). useFresh is a plain hook with no RN components in
// it, so react-test-renderer alone is enough here without pulling in the
// rest of that library. react-test-renderer itself is deprecated as of
// React 19 in favor of @testing-library/react (web-only) -- there isn't yet
// an RN-compatible non-deprecated replacement that doesn't have the same
// module-loading problem, so this is the pragmatic choice for now.
import React from 'react'
import { act, create } from 'react-test-renderer'
import useFresh from '../src/hooks/useFresh'
import { freshDb } from './support/db'
import Pea from '../src/Pea'
import PSHCollection from '../src/PSHCollection'

// React 19 warns via console.error if act() is used without this flag set,
// since it can't otherwise tell it's running in a test environment.
;(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

interface User extends Pea {
  email: string
}

function Harness({ collection, id, onRender }: { collection: PSHCollection, id?: string, onRender: (r: { data?: User, error: Error | null }) => void }) {
  const result = useFresh<User>(collection, id)
  onRender(result)
  return null
}

const tick = () => new Promise((r) => setTimeout(r, 0))

describe('useFresh', () => {
  it('resolves the initial document and updates on subsequent writes', async () => {
    const db = await freshDb()
    const users = db.col('users')
    await users.save<User>({ id: 'u1', collection: 'users', email: 'a@b.com' })

    const renders: Array<{ data?: User, error: Error | null }> = []
    let root: ReturnType<typeof create> | undefined
    await act(async () => {
      root = create(<Harness collection={users} id="u1" onRender={(r) => renders.push(r)} />)
      await tick()
    })

    const latest = renders[renders.length - 1]
    expect(latest.data?.email).toBe('a@b.com')
    expect(latest.error).toBeNull()

    await act(async () => {
      await users.save<User>({ id: 'u1', collection: 'users', email: 'b@b.com' })
      await tick()
    })
    expect(renders[renders.length - 1].data?.email).toBe('b@b.com')

    await act(async () => {
      root?.unmount()
      await tick()
    })
  })

  it('surfaces an error from a failed initial fetch (regression: onDoc()\'s initial get() had no .catch() at all, so useFresh\'s `error` state could never be set)', async () => {
    const db = await freshDb()
    const users = db.col('users')
    await users.initialize()
    jest.spyOn(users, 'get').mockRejectedValueOnce(new Error('boom'))

    const renders: Array<{ data?: User, error: Error | null }> = []
    await act(async () => {
      create(<Harness collection={users} id="u1" onRender={(r) => renders.push(r)} />)
      await tick()
    })

    const latest = renders[renders.length - 1]
    expect(latest.error).toBeInstanceOf(Error)
    expect(latest.error?.message).toBe('boom')
    expect(latest.data).toBeUndefined()
  })

  it('resets data/error and does nothing when no id is given', async () => {
    const db = await freshDb()
    const users = db.col('users')

    const renders: Array<{ data?: User, error: Error | null }> = []
    await act(async () => {
      create(<Harness collection={users} onRender={(r) => renders.push(r)} />)
      await tick()
    })

    expect(renders[renders.length - 1]).toEqual({ data: undefined, error: null })
  })
})
