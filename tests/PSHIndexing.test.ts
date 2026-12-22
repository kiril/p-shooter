import PSHIndexing from '../src/PSHIndexing'

describe('PSHIndexing path/field round-tripping', () => {
  it('round-trips a single-level path', () => {
    const field = PSHIndexing.indexPathToField('email')
    expect(field).toBe('email')
    expect(PSHIndexing.fieldToIndexPath(field)).toBe('email')
  })

  it('round-trips a two-level nested path', () => {
    const field = PSHIndexing.indexPathToField('address.city')
    expect(field).toBe('address__city')
    expect(PSHIndexing.fieldToIndexPath(field)).toBe('address.city')
  })

  it('round-trips a three-level nested path (regression: .replace() only touched the first dot)', () => {
    const field = PSHIndexing.indexPathToField('address.geo.lat')
    expect(field).toBe('address__geo__lat')
    expect(field).not.toContain('.')
    expect(PSHIndexing.fieldToIndexPath(field)).toBe('address.geo.lat')
  })
})

describe('PSHIndexing.toColumns / toIndex / toFieldName', () => {
  it('maps a basic index spec to a single typed column', () => {
    const spec = PSHIndexing.make({ path: 'email', unique: true, type: 'V16' })
    expect(spec.unique).toBe(true)
    expect(spec.fields).toEqual([{ path: 'email', type: 'V16' }])
    expect(PSHIndexing.toColumns(spec)).toEqual([{ name: 'email', type: 'VARCHAR(16)', path: 'email' }])
  })

  it('defaults type to V32 when not given', () => {
    const spec = PSHIndexing.make('email')
    expect(spec).toEqual({ fields: [{ path: 'email', type: 'V32' }], unique: false })
  })

  it('builds a compound index name and column list from multiple fields', () => {
    const spec = PSHIndexing.make({ fields: [{ path: 'a.b' }, { path: 'c', type: 'INT' }], unique: true })
    expect(PSHIndexing.toFieldName(spec)).toBe('a__b___c')
    expect(PSHIndexing.toColumns(spec)).toEqual([
      { name: 'a__b', type: 'VARCHAR(32)', path: 'a.b' },
      { name: 'c', type: 'INTEGER', path: 'c' },
    ])
    expect(PSHIndexing.toIndex(spec, 'users')).toBe('"users(a__b,c) unique" ON users (a__b, c)')
  })
})
