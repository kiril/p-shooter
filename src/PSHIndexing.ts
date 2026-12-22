import PSHColumnDef from './PSHColumnDef'
import { dataTypeToColumnType, PSHDataType } from './shared'


// .replaceAll, not .replace: a plain .replace() only swaps the FIRST dot/
// double-underscore, so a nested path like "address.geo.lat" became the
// column name "address__geo.lat" (a literal dot in a SQL identifier) instead
// of "address__geo__lat". Anything more than one level deep was broken.
const indexPathToField = (path: string) => path.replaceAll('.', '__')
const fieldToIndexPath = (field: string) => field.replaceAll('__', '.')
const toFieldName = (ix: PSHIndexSpec): string => ix.fields.map(({ path }) => indexPathToField(path)).join('___')

// An index's name, quoted: "users(email)", or "users(email) unique". It has to carry the collection,
// because SQLite (per database) and Postgres (per schema) keep one namespace
// for all indexes. Named by field alone, as they used to be, two collections
// indexing the same field asked for the same name, and CREATE INDEX IF NOT
// EXISTS silently skipped the second -- leaving a `unique` one unenforced.
// Parentheses and commas can't occur in an identifier, so no two distinct
// (collection, fields) pairs share a name, and none can match a table's.
// Uniqueness is part of the name for the same reason: otherwise turning it on
// for an index that already exists would be skipped too.
const toIndexName = (ix: PSHIndexSpec, colName: string): string => `"${colName}(${ix.fields.map(({ path }) => indexPathToField(path)).join(',')})${ix.unique ? ' unique' : ''}"`
const toIndex = (ix: PSHIndexSpec, colName: string): string => `${toIndexName(ix, colName)} ON ${colName} (${ix.fields.map(ip => indexPathToField(ip.path)).join(', ')})`
const toColumns = (ix: PSHIndexSpec): PSHColumnDef[] => ix.fields.map(({ path, type }) => ({ name: indexPathToField(path), type: dataTypeToColumnType(type), path }))

// SQLite JSON path for a dot path: "address.geo.lat" -> "$.address.geo.lat".
//
// Every segment is validated as a bare identifier rather than escaped. That
// looks strict, but it's already implied by the column-name encoding: the
// generated column is named `address__geo__lat`, and that has to pass
// assertSafeIdentifier to be legal SQL at all. Rejecting the path here means
// the failure names the actual problem (the index declaration) instead of
// surfacing later as a confusing SQL syntax error.
const toJsonPath = (dotPath: string): string => {
  const segments = dotPath.split('.')
  segments.forEach(segment => {
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(segment)) {
      throw new Error(`PSHIndexing: unindexable field path ${JSON.stringify(dotPath)} -- segment ${JSON.stringify(segment)} is not a plain identifier`)
    }
  })
  return `$.${segments.join('.')}`
}

/**
 * DDL body for an index column, as a SQLite *generated* column rather than a
 * plain one the write path has to remember to populate.
 *
 * This is the whole point of the design: the value is computed by SQLite from
 * `json`, so it cannot drift from the document. Three concrete consequences,
 * all verified against SQLite:
 *
 *  - VIRTUAL, not STORED. `ALTER TABLE ... ADD COLUMN` refuses to add a STORED
 *    generated column to a non-empty table ("cannot add a STORED column"), and
 *    columns get added lazily here, long after rows exist. Nothing is lost:
 *    the index b-tree is materialized either way, so reads still hit an index.
 *  - Values backfill retroactively. A plain column added by ALTER TABLE is
 *    NULL on every pre-existing row and nothing ever backfills it, so an index
 *    declared against an existing collection silently missed all the rows
 *    already in it. A generated column is computed from `json` on read, so
 *    those rows are correct immediately.
 *  - The declared type is load-bearing. It sets the column's affinity, which
 *    is what makes an INT/REAL index sort and range-compare numerically.
 */
const toGeneratedColumnSQL = (colDef: PSHColumnDef): string => {
  if (!colDef.path) {
    throw new Error(`PSHIndexing: index column ${colDef.name} has no source path`)
  }
  return `${colDef.name} ${colDef.type} GENERATED ALWAYS AS (json_extract(json, '${toJsonPath(colDef.path)}')) VIRTUAL`
}

export interface BasicIndexParams {
  path: string
  type?: PSHDataType
  unique?: boolean
}

export interface CompoundIndexParams {
  fields: PSHIndexFieldSpec[],
  unique?: boolean
}

export interface PSHIndexSpec {
  fields: PSHIndexField[]
  unique: boolean
}

export interface PSHIndexFieldSpec {
  path: string
  type?: PSHDataType
}

export interface PSHIndexField {
  path: string
  type: PSHDataType
}

const make = (params: BasicIndexParams|CompoundIndexParams|string): PSHIndexSpec => {
  if (typeof params === 'string') {
    const path = params as string
    return {
      fields: [{ path, type: 'V32' }],
      unique: false
    }
  }

  const basic = params as BasicIndexParams
  if (basic.path) {
    return {
      fields: [{ path: basic.path, type: basic.type || 'V32' }],
      unique: basic.unique || false
    }
  }

  const compound = params as CompoundIndexParams
  return {
    fields: compound.fields.map(({ path, type }) => ({ path, type: type || 'V32' })),
    unique: compound.unique || false
  }
}

export default {
  indexPathToField,
  fieldToIndexPath,
  toFieldName,
  toIndexName,
  toIndex,
  toColumns,
  toJsonPath,
  toGeneratedColumnSQL,
  make,
}