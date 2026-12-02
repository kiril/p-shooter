import { isArray } from "underscore"
import PSHDatabaseQuery, { PSHDatabaseQueryCondition, PSHDatabaseQueryOperand, PSHDatabaseQueryOperator, PSHDatabaseQueryValue } from "./PSHDatabaseQuery"
import Pea from "./Pea"

export type PSHDataType = 'V8'|'V16'|'V32'|'REAL'|'INT'|'BOOLEAN'|'BLOB'|'TEXT'

let _debug = false
export const setDebug = (debug: boolean) => _debug = debug
export const maybeLog = (...args: any[]) => { if (_debug) console.log(...args) }
export const maybeError = (...args: any[]) => { if (_debug) console.error(...args) }
export const maybeWarn = (...args: any[]) => { if (_debug) console.warn(...args) }

// Throws instead of silently returning `undefined` when a switch statement
// over a union type doesn't cover every case. Combined with
// @typescript-eslint/switch-exhaustiveness-check (see eslint.config.js),
// adding a new union member without adding a matching case now fails to
// *compile*, not just lint.
export const assertNever = (x: never, context: string): never => {
  throw new Error(`${context}: unhandled case ${JSON.stringify(x)}`)
}

export const dataTypeToColumnType = (dt: PSHDataType) => {
  switch (dt) {
    case 'V8': return 'VARCHAR(8)'
    case 'V16': return 'VARCHAR(16)'
    case 'V32': return 'VARCHAR(32)'
    case 'REAL': return 'REAL'
    case 'INT': return 'INTEGER'
    case 'BOOLEAN': return 'INTEGER'
    case 'BLOB': return 'BLOB'
    case 'TEXT': return 'TEXT'
    default: return assertNever(dt, 'dataTypeToColumnType')
  }
}

const SAFE_IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]*$/
const QUERY_OPERATORS: readonly PSHDatabaseQueryOperator[] = ['=', '>', '<', '>=', '<=', '!=', 'in', 'not in', 'like']

// Column/table names and operators used to be interpolated straight into
// SQL text with no validation beyond TypeScript's compile-time types --
// fine as long as every caller is trusted, but this library's whole job is
// bridging to data that ultimately comes from outside the process (a synced
// remote store). These are cheap allowlist checks, not a general sanitizer:
// they reject anything that isn't a plain identifier or a known operator
// rather than trying to escape arbitrary input.
export const assertSafeIdentifier = (name: string): string => {
  if (!SAFE_IDENTIFIER.test(name)) {
    throw new Error(`Unsafe SQL identifier: ${JSON.stringify(name)}`)
  }
  return name
}

const assertKnownOperator = (op: string): PSHDatabaseQueryOperator => {
  if (!(QUERY_OPERATORS as string[]).includes(op)) {
    throw new Error(`Unknown query operator: ${JSON.stringify(op)}`)
  }
  return op as PSHDatabaseQueryOperator
}

const asOperandList = (operand: PSHDatabaseQueryOperand): PSHDatabaseQueryValue[] => isArray(operand) ? operand : [operand]

export type PSHSQLQueryable = [string, Array<PSHDatabaseQueryValue>]
export type PSHSQLWhereClause = [string, Array<PSHDatabaseQueryValue>]

/**
 * Builds the `WHERE ...` fragment (no leading "WHERE") and its bound args
 * for a PSHDatabaseQuery. Shared by toSQLQueryable() (SELECT) and
 * PSHDatabase.deleteOne() (DELETE) so both statement types get the same
 * identifier/operator validation and the same "in"/"not in" list handling,
 * instead of deleteOne hand-rolling its own (weaker) WHERE-clause builder.
 */
export function toSQLWhereClause(query: PSHDatabaseQuery): PSHSQLWhereClause {
  const pairs = Object.entries(query).map(([k, v]) => ({ k: assertSafeIdentifier(k), v }))

  const clause = ({ k, v }: { k: string, v: PSHDatabaseQueryCondition }): string => {
    if (!isArray(v)) return `${k} = ?`
    const [rawOperator, operand] = v as [string, PSHDatabaseQueryOperand]
    const operator = assertKnownOperator(rawOperator)
    if (operator === 'in' || operator === 'not in') {
      // Previously this bound the whole array to a single `?` placeholder,
      // which SQLite can't do -- "in"/"not in" queries never actually
      // worked. A list needs one placeholder per element.
      const list = asOperandList(operand)
      if (list.length === 0) {
        // "col IN ()" is invalid SQL. An empty list means "matches nothing"
        // for `in`, and "matches everything" for `not in`.
        return operator === 'in' ? '0 = 1' : '1 = 1'
      }
      return `${k} ${operator} (${list.map(() => '?').join(', ')})`
    }
    return `${k} ${operator} ?`
  }

  const arg = ({ v }: { k: string, v: PSHDatabaseQueryCondition }): PSHDatabaseQueryValue[] => {
    if (!isArray(v)) return [v as PSHDatabaseQueryValue]
    const [rawOperator, operand] = v as [string, PSHDatabaseQueryOperand]
    if (rawOperator === 'in' || rawOperator === 'not in') {
      return asOperandList(operand)
    }
    return [operand as PSHDatabaseQueryValue]
  }

  const args = pairs.flatMap(arg)
  return [pairs.map(clause).join(' AND '), args]
}

export function toSQLQueryable(colName: string, query: PSHDatabaseQuery): PSHSQLQueryable {
  assertSafeIdentifier(colName)
  const [whereSql, args] = toSQLWhereClause(query)
  const sql = `SELECT id, json, date FROM ${colName} WHERE ${whereSql}`
  return [sql, args]
}


/**
 * Declared SQL type per promoted column, so the in-memory query engine can
 * apply the same affinity SQLite does. Built from the collection's index
 * declarations -- see PSHDatabase.fieldTypes().
 */
export interface PSHQueryFieldTypes { [column: string]: PSHDataType }

/**
 * Reads the value a query key refers to out of a document.
 *
 * Queries are keyed by *column* name, so a nested index reads as
 * `address__geo__lat` -- but the document has `address.geo.lat` nested. A
 * plain property lookup therefore finds nothing, and before this every live
 * query on a nested index silently matched nothing at all while the identical
 * find() worked, because find() goes to SQL where the column does exist.
 *
 * The direct property wins when present: a document is entitled to a field
 * literally named `a__b`, and the encoding can't tell the two apart.
 *
 * Decoded inline rather than via PSHIndexing.fieldToIndexPath to avoid an
 * import cycle (PSHIndexing imports this module).
 */
const resolveField = (object: Record<string, unknown>, key: string): unknown => {
  if (Object.prototype.hasOwnProperty.call(object, key)) return object[key]
  if (!key.includes('__')) return undefined
  let current: unknown = object
  for (const segment of key.split('__')) {
    if (current === null || typeof current !== 'object') return undefined
    current = (current as Record<string, unknown>)[segment]
  }
  return current
}

/**
 * Mirrors SQLite column affinity in JS.
 *
 * A promoted column carries its declared type's affinity, so SQLite stores a
 * JSON `"5"` in an INT column as the integer 5 and matches `age = 5`. Strict
 * `===` in JS says otherwise, and the two engines then disagree about the same
 * document. Applied to both sides of a comparison, as SQLite applies affinity
 * to the column and its operand.
 */
const applyAffinity = (value: unknown, type?: PSHDataType): unknown => {
  if (value === null || value === undefined || !type) return value
  switch (type) {
    case 'INT':
    case 'BOOLEAN':
    case 'REAL': {
      if (typeof value === 'boolean') return value ? 1 : 0
      if (typeof value === 'string') {
        // SQLite converts text to a number only when the conversion is
        // lossless; 'abc' stays text and does not compare equal to 0.
        const numeric = Number(value)
        return value.trim() !== '' && Number.isFinite(numeric) ? numeric : value
      }
      return value
    }
    case 'V8':
    case 'V16':
    case 'V32':
    case 'TEXT': {
      if (typeof value === 'number') return String(value)
      if (typeof value === 'boolean') return value ? '1' : '0'
      return value
    }
    case 'BLOB':
      return value
    default:
      return assertNever(type, 'applyAffinity')
  }
}

/**
 * The in-memory half of querying, used by onQuery/useFresh to decide whether a
 * written document belongs in a live result set.
 *
 * It has to agree with the SQL that find() runs, because a document find()
 * returns but this rejects is a document the subscriber silently never sees.
 * `fieldTypes` is what lets it agree: without the declared types it cannot
 * apply SQLite's column affinity and the two engines diverge on any value
 * whose JSON type differs from its column's.
 */
export const matchesQuery = <Object extends Pea=Pea>(object: Object|undefined, query: PSHDatabaseQuery, fieldTypes?: PSHQueryFieldTypes): boolean => {
  if (!object) return false
  return Object.entries(query).every(([queryKey, queryValue]) => {
    const type = fieldTypes?.[queryKey]
    const raw = resolveField(object as unknown as Record<string, unknown>, queryKey)
    const objectValue = applyAffinity(raw, type) as PSHDatabaseQueryValue|undefined
    const coerce = (v: unknown) => applyAffinity(v, type)
    if (!isArray(queryValue)) {
      return objectValue === coerce(queryValue)
    }
    const [operator, rawOperand] = queryValue as [PSHDatabaseQueryOperator, PSHDatabaseQueryOperand]
    const queryOperand = (isArray(rawOperand)
      ? (rawOperand as unknown[]).map(coerce)
      : coerce(rawOperand)) as PSHDatabaseQueryOperand
    switch (operator) {
      case '=': return objectValue === queryOperand
      case '>': return (objectValue as number) > (queryOperand as number)
      case '<': return (objectValue as number) < (queryOperand as number)
      case '>=': return (objectValue as number) >= (queryOperand as number)
      case '<=': return (objectValue as number) <= (queryOperand as number)
      case '!=': return objectValue !== queryOperand
      // Previously used `queryValue` here (the whole [operator, operand]
      // tuple) instead of the operand list, so `in`/`not in` checked
      // whether objectValue was one of the two tuple elements -- never
      // whether it appeared in the intended list.
      case 'in': return objectValue != null && asOperandList(queryOperand).includes(objectValue)
      case 'not in': return objectValue == null || !asOperandList(queryOperand).includes(objectValue)
      case 'like': return typeof objectValue === 'string' && objectValue.includes(queryOperand as string)
      default: return assertNever(operator, 'matchesQuery')
    }
  })
}
