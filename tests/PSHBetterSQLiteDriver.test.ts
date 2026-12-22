import { mkdtempSync, readFileSync, readdirSync, rmSync } from 'fs'
import { tmpdir } from 'os'
import { join } from 'path'
import { DatabaseSync } from 'node:sqlite'
import Database from 'better-sqlite3-multiple-ciphers'
import PSHBetterSQLiteDriver from '../src/PSHBetterSQLiteDriver'
import PSHDatabase from '../src/PSHDatabase'
import PSHIndexing from '../src/PSHIndexing'
import PSHKeyProvider from '../src/PSHKeyProvider'
import Pea from '../src/Pea'

/**
 * Unlike op-sqlite, this native module loads in plain Node, so nothing here is
 * mocked: these run the real cipher against real files.
 */
interface Note extends Pea {
  owner?: string
  active?: boolean
  text?: string
}

const HEX = '0123456789abcdef'.repeat(4)
const provide = (key: string): PSHKeyProvider => ({ key: async () => key })
const keyProvider = provide(`x'${HEX}'`)

let dir: string
let path: string
const open: PSHBetterSQLiteDriver[] = []

const connect = async (options: { keyProvider?: PSHKeyProvider } = {}) => {
  const driver = await PSHBetterSQLiteDriver.connect({ path, ...options })
  open.push(driver)
  return driver
}

const database = (driver: PSHBetterSQLiteDriver) => PSHDatabase.forTesting(driver, {
  sync: { nodeId: 'deviceA' },
  indices: { notes: [PSHIndexing.make('owner'), PSHIndexing.make({ path: 'active', type: 'BOOLEAN' })] },
})

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), 'psh-'))
  path = join(dir, 'app.db')
})

afterEach(() => {
  open.splice(0).forEach(driver => driver.close())
  rmSync(dir, { recursive: true, force: true })
})

describe('PSHBetterSQLiteDriver encryption', () => {
  it('leaves no plaintext on disk: documents, indexes, outbox or WAL', async () => {
    const driver = await connect({ keyProvider })
    await driver.run('PRAGMA journal_mode = WAL')
    const db = await database(driver)
    await db.col('notes').save<Note>({ id: 'n1', collection: 'notes', owner: 'SECRET-OWNER', text: 'SECRET-TEXT' })

    const files = readdirSync(dir)
    expect(files).toContain('app.db-wal')
    for (const file of files) {
      const bytes = readFileSync(join(dir, file))
      expect(bytes.includes('SECRET')).toBe(false)
      expect(bytes.includes('SQLite format 3')).toBe(false)
    }
    expect(driver.encrypted).toBe(true)
  })

  it('reopens with the same key and refuses a different one', async () => {
    const db = await database(await connect({ keyProvider }))
    await db.col('notes').save<Note>({ id: 'n1', collection: 'notes', text: 'kept' })
    open.pop()!.close()

    await expect(connect({ keyProvider: provide(`x'${'f'.repeat(64)}'`) })).rejects.toThrow(/not a database/)
    await expect(connect()).rejects.toThrow(/not a database/)
    const again = await database(await connect({ keyProvider }))
    expect((await again.col('notes').get<Note>('n1'))?.text).toBe('kept')
  })

  it('writes the SQLCipher 4 format, with the key taken as raw bytes', async () => {
    // Opened independently, the way another SQLCipher 4 client would. If the
    // x'..' form were stretched as a passphrase, this would not open.
    await (await connect({ keyProvider })).run('CREATE TABLE t (x)')
    open.pop()!.close()
    const other = new Database(path)
    other.pragma("cipher='sqlcipher'")
    other.pragma('legacy=4')
    other.pragma(`key="x'${HEX}'"`)
    expect(other.prepare('SELECT name FROM sqlite_master').all()).toEqual([{ name: 't' }])
    other.close()
  })

  it('accepts a passphrase', async () => {
    await (await connect({ keyProvider: provide("it's a passphrase") })).run('CREATE TABLE t (x)')
    open.pop()!.close()
    await expect(connect({ keyProvider: provide("it's a passphrase") })).resolves.toBeDefined()
  })

  it('refuses an existing plaintext database when given a key', async () => {
    const plain = new DatabaseSync(path)
    plain.exec('CREATE TABLE t (x)')
    plain.close()
    await expect(connect({ keyProvider })).rejects.toThrow(/not a database/)
  })

  it('creates no file when the key is empty or refused', async () => {
    await expect(connect({ keyProvider: provide('') })).rejects.toThrow(/empty key/)
    await expect(connect({ keyProvider: { key: async () => { throw new Error('declined') } } })).rejects.toThrow(/declined/)
    expect(readdirSync(dir)).toEqual([])
  })

  it('refuses to continue on a build without the cipher', async () => {
    const pragma = jest.spyOn(Database.prototype, 'pragma').mockReturnValue(undefined as never)
    try {
      await expect(connect({ keyProvider })).rejects.toThrow(/no SQLCipher support/)
    } finally {
      pragma.mockRestore()
    }
  })

  it('opens unencrypted only when no keyProvider is given', async () => {
    const driver = await connect()
    await driver.run('CREATE TABLE t (x)')
    expect(driver.encrypted).toBe(false)
    expect(readFileSync(path).includes('SQLite format 3')).toBe(true)
  })
})

describe('PSHBetterSQLiteDriver as a PSHSQLDriver', () => {
  it('queries by a boolean, which better-sqlite3 cannot bind itself', async () => {
    const db = await database(await connect())
    await db.col('notes').save<Note>({ id: 'n1', collection: 'notes', active: true })
    await db.col('notes').save<Note>({ id: 'n2', collection: 'notes', active: false })
    expect((await db.col('notes').find<Note>({ active: true })).map(n => n.id)).toEqual(['n1'])
  })

  it('rolls the whole transaction back when a statement fails', async () => {
    const driver = await connect()
    await driver.run('CREATE TABLE t (x UNIQUE)')
    await expect(driver.transaction(tx => {
      tx.executeSql('INSERT INTO t VALUES (?)', [1])
      tx.executeSql('INSERT INTO t VALUES (?)', [1])
    })).rejects.toThrow(/UNIQUE/)
    expect(await driver.count('SELECT count(*) FROM t')).toBe(0)
  })

  it('reports counts, columns, single rows and expected failures like the other drivers', async () => {
    const driver = await connect()
    await driver.run('CREATE TABLE t (x, y GENERATED ALWAYS AS (x) VIRTUAL)')
    await driver.run('INSERT INTO t (x) VALUES (?), (?)', [1, undefined])
    expect(await driver.count('SELECT count(*) as count FROM t')).toBe(2)
    expect((await driver.describe('t')).columns.map(c => c.name)).toEqual(['x', 'y'])
    expect(await driver.get('SELECT x FROM t WHERE x = 1')).toEqual({ x: 1 })
    expect(await driver.get('SELECT x FROM t WHERE x = 9')).toBeNull()
    await expect(driver.get('SELECT x FROM t')).rejects.toThrow(/Expected 0 or 1 result, got 2/)
    expect(await driver.try('ALTER TABLE t ADD COLUMN x')).toBe(false)
    expect(await driver.try('ALTER TABLE t ADD COLUMN z')).toBe(true)
  })
})
