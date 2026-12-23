// Runs PSHBetterSQLiteDriver inside a real Electron main process, the way an
// app would get it: the packed tarball installed in an empty project, next to
// the cipher library rebuilt for Electron's ABI. Jest covers the driver in
// plain Node; this covers what that can't: the packaging, the ABI, Electron's
// own Node and crypto, and file handling across a real relaunch.
//
// Needs `pnpm build` first. On Linux it also needs a display (xvfb-run).

import { execFileSync, spawnSync } from 'node:child_process'
import { cpSync, mkdirSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

// Override to try another Electron or cipher library release.
const ELECTRON = process.env.ELECTRON_VERSION ?? '44.11.5'
const CIPHERS = process.env.CIPHERS_VERSION ?? '12.11.1'
const REBUILD = '4.2.1'

const here = dirname(fileURLToPath(import.meta.url))
const root = resolve(here, '..', '..')
const app = mkdtempSync(join(tmpdir(), 'psh-electron-'))
const run = (command, args, cwd) =>
  execFileSync(command, args, { cwd, stdio: 'inherit', shell: process.platform === 'win32' })

try {
  run('pnpm', ['pack', '--pack-destination', app], root)
  const tarball = readdirSync(app).find(f => f.endsWith('.tgz'))
  writeFileSync(join(app, 'package.json'), JSON.stringify({
    name: 'psh-electron-test',
    version: '1.0.0',
    main: 'main.cjs',
    dependencies: { 'p-shooter': `file:${tarball}`, 'better-sqlite3-multiple-ciphers': CIPHERS },
    devDependencies: { electron: ELECTRON, '@electron/rebuild': REBUILD },
  }))
  cpSync(join(here, 'main.cjs'), join(app, 'main.cjs'))
  run('npm', ['install', '--no-audit', '--no-fund'], app)
  run('npx', ['electron-rebuild', '--force', '--only', 'better-sqlite3-multiple-ciphers'], app)

  // A space and non-ASCII characters, as in a real Windows profile path.
  const data = join(app, 'Zoë data')
  mkdirSync(data)
  const electron = createRequire(join(app, 'package.json'))('electron')
  // Two launches: the second proves the key and the database survive a restart.
  for (const phase of ['write', 'read']) {
    const args = [...(process.platform === 'linux' ? ['--no-sandbox'] : []), app, `--phase=${phase}`, `--data=${data}`]
    const { status, signal, error } = spawnSync(electron, args, { stdio: 'inherit', timeout: 120_000 })
    if (error) throw error
    if (status !== 0) throw new Error(`Electron ${phase} phase failed (status ${status}, signal ${signal})`)
  }
} finally {
  rmSync(app, { recursive: true, force: true, maxRetries: 5, retryDelay: 500 })
}
