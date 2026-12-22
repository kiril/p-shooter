import PSHPostgresSchema from '../src/sync/PSHPostgresSchema'
import PSHIndexing from '../src/PSHIndexing'

describe('PSHPostgresSchema type mapping', () => {
  it('maps every PSHDataType to a Postgres type', () => {
    const map = Object.fromEntries((['V8', 'V16', 'V32', 'REAL', 'INT', 'BOOLEAN', 'BLOB', 'TEXT'] as const)
      .map(t => [t, PSHPostgresSchema.dataTypeToPostgresType(t)]))
    expect(map).toEqual({
      V8: 'VARCHAR(8)', V16: 'VARCHAR(16)', V32: 'VARCHAR(32)',
      // BIGINT, not INTEGER: SQLite INTEGER holds up to 8 bytes, so a value
      // that is fine locally would overflow a 4-byte Postgres INTEGER.
      REAL: 'DOUBLE PRECISION', INT: 'BIGINT', BOOLEAN: 'BOOLEAN',
      BLOB: 'BYTEA', TEXT: 'TEXT',
    })
  })

  it('converts a dot path to a Postgres path array', () => {
    expect(PSHPostgresSchema.toPostgresPath('email')).toBe('{email}')
    expect(PSHPostgresSchema.toPostgresPath('address.geo.lat')).toBe('{address,geo,lat}')
  })

  it('rejects an unindexable path, like the SQLite side does', () => {
    expect(() => PSHPostgresSchema.toPostgresPath("a'; DROP TABLE users; --")).toThrow(/not a plain identifier/)
  })
})

describe('PSHPostgresSchema.toGeneratedColumnSQL', () => {
  it('mirrors a nested REAL index with the cast Postgres needs', () => {
    // #>> always yields text, unlike SQLite's json_extract which yields the
    // JSON value's own type -- so the cast is mandatory here, not stylistic.
    expect(PSHPostgresSchema.toGeneratedColumnSQL('address.geo.lat', 'REAL')).toBe(
      "address__geo__lat DOUBLE PRECISION GENERATED ALWAYS AS ((json #>> '{address,geo,lat}')::double precision) STORED")
  })

  it('emits STORED, since virtual generated columns only exist in Postgres 18+', () => {
    const sql = PSHPostgresSchema.toGeneratedColumnSQL('age', 'INT')
    expect(sql).toContain('STORED')
    expect(sql).not.toContain('VIRTUAL')
  })

  it('uses the same column-name encoding as the SQLite side', () => {
    // Both schemas must agree on the name or the mirror is useless.
    const path = 'address.geo.lat'
    const [sqliteCol] = PSHIndexing.toColumns(PSHIndexing.make({ path, type: 'REAL' }))
    expect(PSHPostgresSchema.toGeneratedColumnSQL(path, 'REAL')).toContain(sqliteCol.name)
  })

  it('refuses BLOB rather than emitting DDL that cannot work', () => {
    // JSON has no binary type, so there is nothing well-defined to extract.
    expect(() => PSHPostgresSchema.toGeneratedColumnSQL('blob', 'BLOB'))
      .toThrow(/BLOB index columns cannot be mirrored/)
  })
})

describe('PSHPostgresSchema.createTableSQL', () => {
  it('uses jsonb and carries the sync version column', () => {
    const sql = PSHPostgresSchema.createTableSQL('users')
    // jsonb, not json: a generated column expression must be IMMUTABLE.
    expect(sql).toContain('json JSONB NOT NULL')
    expect(sql).toContain('id VARCHAR(32) PRIMARY KEY')
    expect(sql).toContain('date BIGINT NOT NULL')
    expect(sql).toContain('hlc TEXT')
  })

  it('validates the collection name', () => {
    expect(() => PSHPostgresSchema.createTableSQL('users; DROP TABLE x')).toThrow()
  })
})

describe('PSHPostgresSchema.schemaFor', () => {
  it('emits table, then columns, then indexes -- in dependency order', () => {
    const statements = PSHPostgresSchema.schemaFor('users', [
      PSHIndexing.make({ path: 'email', unique: true, type: 'V16' }),
      PSHIndexing.make({ path: 'address.geo.lat', type: 'REAL' }),
    ])
    expect(statements[0]).toContain('CREATE TABLE IF NOT EXISTS users')
    expect(statements[1]).toContain('ADD COLUMN IF NOT EXISTS email')
    expect(statements[2]).toContain('ADD COLUMN IF NOT EXISTS address__geo__lat')
    expect(statements[3]).toBe('CREATE UNIQUE INDEX IF NOT EXISTS "users(email) unique" ON users (email)')
    expect(statements[4]).toBe('CREATE INDEX IF NOT EXISTS "users(address__geo__lat)" ON users (address__geo__lat)')
  })

  it('does not add the same column twice when two indexes share a field', () => {
    const statements = PSHPostgresSchema.schemaFor('users', [
      PSHIndexing.make({ path: 'age', type: 'INT' }),
      PSHIndexing.make({ fields: [{ path: 'age', type: 'INT' }, { path: 'email', type: 'V16' }] }),
    ])
    const added = statements.filter(s => s.includes('ADD COLUMN'))
    expect(added).toHaveLength(2)
    expect(added.filter(s => s.includes(' age ')).length).toBe(1)
  })

  it('emits a compound index over both promoted columns', () => {
    const statements = PSHPostgresSchema.schemaFor('users', [
      PSHIndexing.make({ fields: [{ path: 'a.b' }, { path: 'c', type: 'INT' }], unique: true }),
    ])
    expect(statements[statements.length - 1]).toBe(
      'CREATE UNIQUE INDEX IF NOT EXISTS "users(a__b,c) unique" ON users (a__b, c)')
  })

  it('emits just the table when no indexes are declared', () => {
    expect(PSHPostgresSchema.schemaFor('users')).toHaveLength(1)
  })
})
