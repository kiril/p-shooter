import PSHOpSQLiteDriver from '../src/PSHOpSQLiteDriver'
import PSHKeyProvider from '../src/PSHKeyProvider'

/**
 * op-sqlite is a native module that can't load under Jest, so it's mocked.
 * That's the right boundary anyway: what's under test is this driver's
 * adaptation logic -- the fail-closed encryption guard, statement ordering
 * inside a transaction, result mapping -- not SQLite itself, which
 * FakeSQLite/node:sqlite already covers for every other suite.
 */
const state: {
  isSQLCipher: boolean
  opened: Array<{ name: string, location?: string, encryptionKey?: string }>
  executed: Array<{ sql: string, args: Array<unknown> }>
  rows: Array<Record<string, unknown>>
  failWith: string | null
  closed: number
} = { isSQLCipher: true, opened: [], executed: [], rows: [], failWith: null, closed: 0 }

const execute = async (sql: string, args: Array<unknown> = []) => {
  state.executed.push({ sql, args })
  if (state.failWith) throw new Error(state.failWith)
  return { rows: state.rows, rowsAffected: state.rows.length }
}

jest.mock('@op-engineering/op-sqlite', () => ({
  isSQLCipher: () => state.isSQLCipher,
  open: (params: { name: string, location?: string, encryptionKey?: string }) => {
    state.opened.push(params)
    return {
      execute,
      transaction: async (fn: (tx: { execute: typeof execute }) => Promise<void>) => {
        await fn({ execute })
      },
      close: () => { state.closed++ },
    }
  },
}))

const keyProvider = (key: string): PSHKeyProvider => ({ key: async () => key })

beforeEach(() => {
  state.isSQLCipher = true
  state.opened = []
  state.executed = []
  state.rows = []
  state.failWith = null
  state.closed = 0
})

describe('PSHOpSQLiteDriver encryption guard', () => {
  const RAW_KEY = "x'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'"

  it('passes the key from the provider through to open()', async () => {
    const driver = await PSHOpSQLiteDriver.connect({ name: 'app.db', keyProvider: keyProvider(RAW_KEY) })
    expect(state.opened).toEqual([{ name: 'app.db', location: undefined, encryptionKey: RAW_KEY }])
    expect(driver.encrypted).toBe(true)
  })

  it('refuses to open when a key is supplied but the build has no SQLCipher', async () => {
    // The dangerous case: op-sqlite only applies encryptionKey behind
    // #ifdef OP_SQLITE_USE_SQLCIPHER. In a build without it the key is
    // silently dropped and the database is written in plaintext. Failing
    // closed is the whole point.
    state.isSQLCipher = false
    await expect(PSHOpSQLiteDriver.connect({ name: 'app.db', keyProvider: keyProvider(RAW_KEY) }))
      .rejects.toThrow(/not built against SQLCipher/)
    expect(state.opened).toEqual([]) // never opened at all
  })

  it('refuses to open when the provider yields an empty key', async () => {
    await expect(PSHOpSQLiteDriver.connect({ name: 'app.db', keyProvider: keyProvider('') }))
      .rejects.toThrow(/empty key/)
    expect(state.opened).toEqual([])
  })

  it('propagates a rejected key provider (declined biometrics) instead of opening unencrypted', async () => {
    const declined: PSHKeyProvider = { key: async () => { throw new Error('user cancelled Face ID') } }
    await expect(PSHOpSQLiteDriver.connect({ name: 'app.db', keyProvider: declined }))
      .rejects.toThrow(/user cancelled Face ID/)
    expect(state.opened).toEqual([])
  })

  it('opens unencrypted only when no keyProvider is given at all', async () => {
    const driver = await PSHOpSQLiteDriver.connect({ name: 'app.db' })
    expect(driver.encrypted).toBe(false)
    expect(state.opened[0].encryptionKey).toBeUndefined()
  })

  it('does not consult isSQLCipher when opening unencrypted', async () => {
    state.isSQLCipher = false
    await expect(PSHOpSQLiteDriver.connect({ name: 'plain.db' })).resolves.toBeDefined()
  })
})

describe('PSHOpSQLiteDriver query surface', () => {
  const connect = () => PSHOpSQLiteDriver.connect({ name: 'app.db' })

  it('holds other statements back while a transaction is open (regression: they ran inside it, and a rollback undid them after they had resolved)', async () => {
    const driver = await connect()
    await Promise.all([
      driver.transaction(tx => { tx.executeSql('tx 1'); tx.executeSql('tx 2'); tx.executeSql('tx 3') }),
      driver.run('run'),
      driver.query('query'),
      driver.try('try'),
      driver.transaction(tx => tx.executeSql('tx 4')),
    ])
    expect(state.executed.map(e => e.sql)).toEqual(['tx 1', 'tx 2', 'tx 3', 'run', 'query', 'try', 'tx 4'])
  })

  it('carries on after a failure, and reports it only to the caller it belongs to', async () => {
    const driver = await connect()
    state.failWith = 'disk full'
    const failed = expect(driver.transaction(tx => tx.executeSql('a'))).rejects.toThrow('disk full')
    await failed
    state.failWith = null
    await expect(driver.run('b')).resolves.toBeDefined()
  })

  it('maps rows out of the op-sqlite result shape', async () => {
    state.rows = [{ id: 'a' }, { id: 'b' }]
    expect(await (await connect()).query('SELECT 1')).toEqual([{ id: 'a' }, { id: 'b' }])
  })

  it('get() returns the single row, null for none, and throws for more than one', async () => {
    const driver = await connect()
    state.rows = [{ id: 'a' }]
    expect(await driver.get('SELECT 1')).toEqual({ id: 'a' })
    state.rows = []
    expect(await driver.get('SELECT 1')).toBeNull()
    state.rows = [{ id: 'a' }, { id: 'b' }]
    await expect(driver.get('SELECT 1')).rejects.toThrow(/Expected 0 or 1 result, got 2/)
  })

  it('try() reports failure as false rather than throwing', async () => {
    const driver = await connect()
    state.failWith = 'duplicate column name: age'
    expect(await driver.try('ALTER TABLE t ADD COLUMN age')).toBe(false)
    state.failWith = null
    expect(await driver.try('ALTER TABLE t ADD COLUMN age2')).toBe(true)
  })

  it('query() propagates errors (unlike try)', async () => {
    const driver = await connect()
    state.failWith = 'no such table: nope'
    await expect(driver.query('SELECT * FROM nope')).rejects.toThrow(/no such table/)
  })

  it('count() reads either count alias and returns 0 for a non-single result', async () => {
    const driver = await connect()
    state.rows = [{ count: 7 }]
    expect(await driver.count('SELECT count(*) as count FROM t')).toBe(7)
    state.rows = [{ 'count(*)': 4 }]
    expect(await driver.count('SELECT count(*) FROM t')).toBe(4)
    state.rows = []
    expect(await driver.count('SELECT count(*) FROM t')).toBe(0)
  })

  it('describe() uses table_xinfo so generated index columns stay visible', async () => {
    const driver = await connect()
    await driver.describe('users')
    expect(state.executed.map(e => e.sql)).toEqual(['PRAGMA table_xinfo(users)'])
  })
})

describe('PSHOpSQLiteDriver transactions', () => {
  it('runs queued statements in the order the callback queued them', async () => {
    // PSHSQLTransactionHandle.executeSql is sync and returns void, while
    // op-sqlite's tx.execute is async -- so statements are collected and then
    // run sequentially. Order matters: PSHTransaction batches writes that can
    // touch the same row, and Promise.all would let them interleave.
    const driver = await PSHOpSQLiteDriver.connect({ name: 'app.db' })
    await driver.transaction(tx => {
      tx.executeSql('INSERT INTO t VALUES (?)', ['first'])
      tx.executeSql('INSERT INTO t VALUES (?)', ['second'])
      tx.executeSql('UPDATE t SET x = ?', ['third'])
    })
    expect(state.executed).toEqual([
      { sql: 'INSERT INTO t VALUES (?)', args: ['first'] },
      { sql: 'INSERT INTO t VALUES (?)', args: ['second'] },
      { sql: 'UPDATE t SET x = ?', args: ['third'] },
    ])
  })

  it('surfaces a failing statement to the caller', async () => {
    const driver = await PSHOpSQLiteDriver.connect({ name: 'app.db' })
    state.failWith = 'constraint failed'
    await expect(driver.transaction(tx => { tx.executeSql('INSERT INTO t VALUES (1)') }))
      .rejects.toThrow(/constraint failed/)
  })

  it('defaults missing args to an empty list', async () => {
    const driver = await PSHOpSQLiteDriver.connect({ name: 'app.db' })
    await driver.transaction(tx => { tx.executeSql('VACUUM') })
    expect(state.executed).toEqual([{ sql: 'VACUUM', args: [] }])
  })
})

describe('PSHOpSQLiteDriver satisfies PSHSQLDriver', () => {
  it('implements every method PSHDatabase depends on', async () => {
    const driver = await PSHOpSQLiteDriver.connect({ name: 'app.db' })
    for (const method of ['query', 'get', 'run', 'try', 'count', 'describe', 'transaction']) {
      expect(typeof (driver as unknown as Record<string, unknown>)[method]).toBe('function')
    }
    expect(driver.name).toBe('app.db')
  })
})
