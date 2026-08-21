import PSHIndexing, { PSHIndexSpec } from '../PSHIndexing'
import { PSHDataType, assertNever, assertSafeIdentifier } from '../shared'

/**
 * Emits the Postgres DDL mirroring a collection's local SQLite schema.
 *
 * The reason this can exist at all is that both sides derive their promoted
 * columns from the same JSON document (see
 * docs/adr/001-realized-index-columns.md). Neither side is the authority on a
 * promoted value -- the document is -- so one set of index declarations
 * generates both schemas and they cannot drift apart by hand.
 *
 * This *emits* DDL; it does not apply it. Running a migration against a remote
 * database is the consumer's call, not a storage library's.
 */

/** SQLite VIRTUAL has no portable Postgres equivalent -- see toGeneratedColumnSQL. */
const dataTypeToPostgresType = (dt: PSHDataType): string => {
  switch (dt) {
    case 'V8': return 'VARCHAR(8)'
    case 'V16': return 'VARCHAR(16)'
    case 'V32': return 'VARCHAR(32)'
    case 'REAL': return 'DOUBLE PRECISION'
    // BIGINT rather than INTEGER: SQLite's INTEGER is up to 8 bytes, so a
    // value that fits locally would overflow a 4-byte Postgres INTEGER.
    case 'INT': return 'BIGINT'
    case 'BOOLEAN': return 'BOOLEAN'
    case 'BLOB': return 'BYTEA'
    case 'TEXT': return 'TEXT'
    default: return assertNever(dt, 'dataTypeToPostgresType')
  }
}

/**
 * The cast applied to the extracted value.
 *
 * `#>>` always yields text, whereas SQLite's json_extract yields the JSON
 * value's own type. So Postgres needs an explicit cast where SQLite needed
 * none -- and it isn't optional: a generated column's expression must be
 * assignable to the column's declared type.
 */
const castFor = (dt: PSHDataType): string => {
  switch (dt) {
    case 'V8': return '::varchar(8)'
    case 'V16': return '::varchar(16)'
    case 'V32': return '::varchar(32)'
    case 'REAL': return '::double precision'
    case 'INT': return '::bigint'
    case 'BOOLEAN': return '::boolean'
    case 'TEXT': return '::text'
    case 'BLOB': throw new Error(
      'PSHPostgresSchema: BLOB index columns cannot be mirrored to Postgres -- JSON has no binary ' +
      'type, so there is nothing well-defined to extract. Store binary as an encoded TEXT field instead.')
    default: return assertNever(dt, 'castFor')
  }
}

/** Dot path to a Postgres path array literal: `address.geo.lat` -> `{address,geo,lat}`. */
const toPostgresPath = (dotPath: string): string => {
  // Validated per segment for the same reason as the SQLite side: the column
  // name derived from this path has to be a legal identifier anyway, so
  // anything else is a broken index declaration and should say so here.
  PSHIndexing.toJsonPath(dotPath)
  return `{${dotPath.split('.').join(',')}}`
}

/**
 * `STORED`, not `VIRTUAL`. Postgres only gained virtual generated columns in
 * version 18, so STORED is the portable choice; SQLite, conversely, cannot ADD
 * a STORED column to a populated table. The asymmetry costs nothing because
 * both sides compute from the same source of truth -- only the storage
 * strategy differs.
 */
const toGeneratedColumnSQL = (path: string, type: PSHDataType): string => {
  const name = PSHIndexing.indexPathToField(path)
  return `${name} ${dataTypeToPostgresType(type)} GENERATED ALWAYS AS ((json #>> '${toPostgresPath(path)}')${castFor(type)}) STORED`
}

const createTableSQL = (collection: string): string => {
  assertSafeIdentifier(collection)
  // jsonb, not json: a generated column's expression must be IMMUTABLE, which
  // the jsonb extraction operators are. `hlc` is the sync version column (see
  // docs/adr/003-sync-layer.md) and is nullable so rows written before sync
  // was enabled remain legal.
  return [
    `CREATE TABLE IF NOT EXISTS ${collection} (`,
    `  id VARCHAR(32) PRIMARY KEY,`,
    `  json JSONB NOT NULL,`,
    `  date BIGINT NOT NULL,`,
    `  hlc TEXT`,
    `)`,
  ].join('\n')
}

const addColumnSQL = (collection: string, path: string, type: PSHDataType): string => {
  assertSafeIdentifier(collection)
  return `ALTER TABLE ${collection} ADD COLUMN IF NOT EXISTS ${toGeneratedColumnSQL(path, type)}`
}

const indexSQL = (spec: PSHIndexSpec, collection: string): string => {
  assertSafeIdentifier(collection)
  const name = PSHIndexing.toFieldName(spec)
  const columns = spec.fields.map(f => PSHIndexing.indexPathToField(f.path)).join(', ')
  const unique = spec.unique ? 'UNIQUE ' : ''
  return `CREATE ${unique}INDEX IF NOT EXISTS ${name} ON ${collection} (${columns})`
}

/**
 * Full statement list for one collection, in dependency order: table, then
 * generated columns, then indexes over them.
 */
const schemaFor = (collection: string, indices: PSHIndexSpec[] = []): string[] => {
  const statements = [createTableSQL(collection)]
  const seen = new Set<string>()
  for (const spec of indices) {
    for (const field of spec.fields) {
      const name = PSHIndexing.indexPathToField(field.path)
      if (seen.has(name)) continue
      seen.add(name)
      statements.push(addColumnSQL(collection, field.path, field.type))
    }
  }
  for (const spec of indices) {
    statements.push(indexSQL(spec, collection))
  }
  return statements
}

export default {
  dataTypeToPostgresType,
  toPostgresPath,
  toGeneratedColumnSQL,
  createTableSQL,
  addColumnSQL,
  indexSQL,
  schemaFor,
}
