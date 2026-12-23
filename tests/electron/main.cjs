// The Electron app that run.mjs launches, once per phase.
const { app, safeStorage } = require('electron')
const assert = require('node:assert/strict')
const { randomBytes } = require('node:crypto')
const fs = require('node:fs')
const path = require('node:path')

const flag = name => process.argv.find(a => a.startsWith(`--${name}=`)).slice(name.length + 3)
const data = flag('data')
const file = path.join(data, 'app.db')
const wrappedKey = path.join(data, 'key')

// Keeps the OS key store's state for this app out of the real profile.
app.setPath('userData', path.join(data, 'profile'))

const tests = {
  async write({ PSHBetterSQLiteDriver, open }) {
    fs.writeFileSync(wrappedKey, safeStorage.encryptString(`x'${randomBytes(32).toString('hex')}'`))
    const db = await open()
    const notes = db.col('notes')
    await notes.save({ id: 'n1', collection: 'notes', owner: 'SECRET-OWNER', active: true })
    await notes.save({ id: 'n2', collection: 'notes', owner: 'other', active: false })

    const tx = db.transaction()
    tx.add(notes, { id: 'n3', collection: 'notes', owner: 'SECRET-OWNER', active: true })
    tx.remove(notes, 'n2')
    await tx.execute()
    await assert.rejects(notes.save({ id: 'n4', collection: 'notes', owner: 'x', code: 'same' }).then(
      () => notes.save({ id: 'n5', collection: 'notes', owner: 'x', code: 'same' })), /UNIQUE/)

    // While open, so that the WAL is there to look at.
    const files = fs.readdirSync(data).filter(f => f.startsWith('app.db'))
    assert.ok(files.includes('app.db-wal'), `expected a WAL, found ${files}`)
    for (const name of files) {
      const bytes = fs.readFileSync(path.join(data, name))
      assert.ok(!bytes.includes('SECRET'), `${name} holds plaintext`)
      assert.ok(!bytes.includes('SQLite format 3'), `${name} has a plaintext header`)
    }
    db.sqlDb.close()

    // A refused open must let go of the file. Windows won't delete an open one.
    const copy = path.join(data, 'copy.db')
    fs.copyFileSync(file, copy)
    for (const keyProvider of [{ key: async () => `x'${'f'.repeat(64)}'` }, undefined]) {
      await assert.rejects(PSHBetterSQLiteDriver.connect({ path: copy, keyProvider }), /not a database/)
    }
    fs.rmSync(copy)
  },

  async read({ open }) {
    const db = await open()
    const found = await db.col('notes').find({ owner: 'SECRET-OWNER' })
    assert.deepEqual(found.map(n => n.id).sort(), ['n1', 'n3'])
    assert.equal(await db.col('notes').get('n2'), null)
    assert.equal(await db.col('notes').get('n5'), null)
    db.sqlDb.close()
    fs.rmSync(file)
  },
}

app.whenReady().then(async () => {
  const phase = flag('phase')
  // Linux CI has no keyring. Windows and macOS use the real key store.
  if (process.platform === 'linux') safeStorage.setUsePlainTextEncryption(true)
  const { PSHDatabase, PSHIndexing } = require('p-shooter')
  const { PSHBetterSQLiteDriver } = require('p-shooter/node')
  const open = async () => {
    const keyProvider = { key: async () => safeStorage.decryptString(fs.readFileSync(wrappedKey)) }
    const db = await PSHDatabase.connect({
      name: 'app',
      driver: () => PSHBetterSQLiteDriver.connect({ path: file, keyProvider }),
      config: { indices: { notes: [PSHIndexing.make('owner'), PSHIndexing.make({ path: 'code', unique: true })] } },
    })
    assert.equal(db.sqlDb.encrypted, true)
    await db.sqlDb.query('PRAGMA journal_mode = WAL')
    return db
  }
  await tests[phase]({ PSHBetterSQLiteDriver, open })
  console.log(`${phase}: ok (Electron ${process.versions.electron}, ABI ${process.versions.modules}, ${process.platform}-${process.arch})`)
  // quit(), not exit(). On Windows safeStorage's own key lives in the profile's
  // Local State file, which Electron writes a while after first use. exit()
  // skips that write, and what was encrypted can then never be decrypted.
  app.quit()
}).catch(e => {
  console.error(e)
  app.exit(1)
})
