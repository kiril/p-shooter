import { dataTypeToColumnType, matchesQuery, toSQLQueryable, toSQLWhereClause, assertSafeIdentifier } from '../src/shared'
import Pea from '../src/Pea'

describe('dataTypeToColumnType', () => {
  it.each([
    ['V8', 'VARCHAR(8)'],
    ['V16', 'VARCHAR(16)'],
    ['V32', 'VARCHAR(32)'],
    ['REAL', 'REAL'],
    ['INT', 'INTEGER'],
    ['BOOLEAN', 'INTEGER'],
    ['BLOB', 'BLOB'],
    ['TEXT', 'TEXT'],
  ] as const)('%s -> %s', (dt, sql) => {
    expect(dataTypeToColumnType(dt)).toBe(sql)
  })
})

describe('assertSafeIdentifier', () => {
  it('accepts plain identifiers', () => {
    expect(assertSafeIdentifier('users')).toBe('users')
    expect(assertSafeIdentifier('address__geo__lat')).toBe('address__geo__lat')
  })

  it.each(['users; DROP TABLE users --', 'users"', "users' OR '1'='1", '', 'a-b', '1abc'])(
    'rejects %j',
    (name) => {
      expect(() => assertSafeIdentifier(name)).toThrow()
    }
  )
})

describe('toSQLQueryable', () => {
  it('builds a plain equality query', () => {
    const [sql, args] = toSQLQueryable('users', { email: 'a@b.com' })
    expect(sql).toBe('SELECT id, json, date FROM users WHERE email = ?')
    expect(args).toEqual(['a@b.com'])
  })

  it.each([
    ['>', 5],
    ['<', 5],
    ['>=', 5],
    ['<=', 5],
    ['!=', 5],
    ['like', '%x%'],
  ] as const)('supports the %s operator', (op, val) => {
    const [sql, args] = toSQLQueryable('users', { age: [op, val] })
    expect(sql).toBe(`SELECT id, json, date FROM users WHERE age ${op} ?`)
    expect(args).toEqual([val])
  })

  it('expands "in" into one placeholder per list element (regression: used to bind the whole array to a single ?)', () => {
    const [sql, args] = toSQLQueryable('users', { email: ['in', ['a@b.com', 'c@d.com', 'e@f.com']] })
    expect(sql).toBe('SELECT id, json, date FROM users WHERE email in (?, ?, ?)')
    expect(args).toEqual(['a@b.com', 'c@d.com', 'e@f.com'])
  })

  it('expands "not in" the same way', () => {
    const [sql, args] = toSQLQueryable('users', { email: ['not in', ['a@b.com', 'c@d.com']] })
    expect(sql).toBe('SELECT id, json, date FROM users WHERE email not in (?, ?)')
    expect(args).toEqual(['a@b.com', 'c@d.com'])
  })

  it('treats an empty "in" list as unsatisfiable rather than emitting invalid SQL', () => {
    const [sql, args] = toSQLQueryable('users', { email: ['in', []] })
    expect(sql).toBe('SELECT id, json, date FROM users WHERE 0 = 1')
    expect(args).toEqual([])
  })

  it('treats an empty "not in" list as always-true', () => {
    const [sql] = toSQLQueryable('users', { email: ['not in', []] })
    expect(sql).toBe('SELECT id, json, date FROM users WHERE 1 = 1')
  })

  it('rejects an unsafe column name instead of interpolating it', () => {
    expect(() => toSQLQueryable('users', { 'email; DROP TABLE users --': 'x' })).toThrow()
  })

  it('rejects an unknown operator instead of interpolating it', () => {
    expect(() => toSQLQueryable('users', { email: ['; DROP TABLE users --' as any, 'x'] })).toThrow()
  })

  it('combines multiple conditions with AND', () => {
    const [sql, args] = toSQLQueryable('users', { email: 'a@b.com', age: ['>', 18] })
    expect(sql).toBe('SELECT id, json, date FROM users WHERE email = ? AND age > ?')
    expect(args).toEqual(['a@b.com', 18])
  })
})

describe('toSQLWhereClause', () => {
  it('builds just the WHERE fragment, reusable for non-SELECT statements', () => {
    const [whereSql, args] = toSQLWhereClause({ id: 'u1' })
    expect(whereSql).toBe('id = ?')
    expect(args).toEqual(['u1'])
  })
})

interface TestDoc extends Pea {
  age?: number
  email?: string
  tag?: string
}

describe('matchesQuery', () => {
  const doc: TestDoc = { collection: 'users', id: 'u1', age: 30, email: 'a@b.com', tag: 'vip-customer' }

  it('returns false for undefined objects', () => {
    expect(matchesQuery(undefined, { age: 30 })).toBe(false)
  })

  it('matches plain equality', () => {
    expect(matchesQuery(doc, { age: 30 })).toBe(true)
    expect(matchesQuery(doc, { age: 31 })).toBe(false)
  })

  it.each([
    ['>', 20, true],
    ['>', 30, false],
    ['<', 40, true],
    ['>=', 30, true],
    ['<=', 30, true],
    ['!=', 31, true],
    ['!=', 30, false],
  ] as const)('supports the %s operator', (op, val, expected) => {
    expect(matchesQuery(doc, { age: [op, val] })).toBe(expected)
  })

  it('supports "like" as substring containment', () => {
    expect(matchesQuery(doc, { tag: ['like', 'vip'] })).toBe(true)
    expect(matchesQuery(doc, { tag: ['like', 'nope'] })).toBe(false)
  })

  it('supports "in" against a list (regression: used to check membership in the [operator, operand] tuple itself)', () => {
    expect(matchesQuery(doc, { email: ['in', ['a@b.com', 'x@y.com']] })).toBe(true)
    expect(matchesQuery(doc, { email: ['in', ['x@y.com']] })).toBe(false)
  })

  it('supports "not in" against a list', () => {
    expect(matchesQuery(doc, { email: ['not in', ['x@y.com']] })).toBe(true)
    expect(matchesQuery(doc, { email: ['not in', ['a@b.com']] })).toBe(false)
  })

  it('treats a missing field as not present for "in"/"not in"', () => {
    const sparse: TestDoc = { collection: 'users', id: 'u2' }
    expect(matchesQuery(sparse, { email: ['in', ['a@b.com']] })).toBe(false)
    expect(matchesQuery(sparse, { email: ['not in', ['a@b.com']] })).toBe(true)
  })

  it('requires every condition to match', () => {
    expect(matchesQuery(doc, { age: 30, email: 'a@b.com' })).toBe(true)
    expect(matchesQuery(doc, { age: 30, email: 'wrong' })).toBe(false)
  })
})
