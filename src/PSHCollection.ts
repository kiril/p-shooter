import uuid from 'react-native-uuid'
import type PSHDatabase from './PSHDatabase'
import PSHRef from './PSHRef'
import PSHDeferredWrite from './PSHDeferredWrite'
import PSHEvent, { PSHEventType } from './events/PSHEvent'
import PSHDatabaseQuery from './PSHDatabaseQuery'
import Pea from './Pea'
import { maybeLog, maybeError, matchesQuery } from './shared'


export default class PSHCollection {
  db: PSHDatabase
  name: string
  private _initialized = 0
  private _initializePromise: Promise<void>|null = null

  constructor(db: PSHDatabase, name: string) {
    // debug('PSHCollection.constructor', db.dbName, name)
    this.db = db
    this.name = name
    // Intentionally not awaited -- a constructor can't be async. This just
    // optimistically kicks off table creation early; every public method on
    // this class awaits initialize() itself before doing anything, so a
    // failure here surfaces there instead of being silently lost.
    void this.initialize()
  }

  get qualifiedName() {
    return `${this.db.dbName.split('.')[0]}.${this.name}`
  }

  get initialized() {
    return this._initialized > 0
  }

  ref(id?: string): PSHRef {
    id = id || uuid.v4() as string
    return new PSHRef(this, id)
  }

  async initialize() {
    let promise = this._initializePromise
    let outdated = false
    if (promise) {
      await promise
      if (this._initialized < this.db.initialized) {
        outdated = true
      }
    }
    if (!promise || outdated) {
      this._initializePromise = promise = new Promise<void>((resolve, reject) => {
        if (this._initialized > this.db.initialized) {
          // debug('PSHCollection.initialize/SKIP', this.name, `@${this.db.dbName}`)
          // This promise must still settle -- returning bare here used to
          // leave it pending forever, so every caller of `await
          // col.initialize()` (i.e. every public method on this class) would
          // hang indefinitely whenever this SKIP branch was hit.
          resolve()
          return
        }
        this.db.create(this.name)
          .then(() => {
            const d = Date.now()
            maybeLog('PSHCollection.initialize/success', this.qualifiedName, `db:${this.db.initialized}`, `this:${this._initialized}`, `now:${d}`)
            this._initialized = d
          })
          .then(resolve)
          .catch(e => { 
            maybeError('PSHCollection.initialize/fail', this.qualifiedName, e)
            reject(e) 
          })

      })
    }
    return promise
  }

  async describe() {
    await this.initialize()
    return this.db.describe(this.name)
  }

  async count() {
    await this.initialize()
    return this.db.count(this.name)
  }

  async drop() {
    await this.initialize()
    await this.db.drop(this.name)
  }

  async all<Data extends Pea>(): Promise<Data[]> {
    await this.initialize()
    return this.db.all(this.name)
  }

  async get<Data extends Pea>(id: string): Promise<Data|null> {
    await this.initialize()
    return this.db.get(this.name, id)
  }

  async findOne<T extends Pea>(query: PSHDatabaseQuery): Promise<T|null> {
    await this.initialize()
    return this.db.findOne(this.name, query)
  }

  async find<Data extends Pea>(query: PSHDatabaseQuery): Promise<Data[]> {
    await this.initialize()
    return this.db.find(this.name, query)
  }

  async dateSaved(id: string) {
    await this.initialize()
    return this.db.dateSaved(this.name, id)
  }

  toWrite<Data extends Pea>(id: string, ob: Data): PSHDeferredWrite {
    return this.db.toWrite(this.name, id, ob)
  }

  async save<Data extends Pea>(ob: Data): Promise<Data> {
    maybeLog('PSHCollection.save', this.qualifiedName, ob.id, ob)
    await this.initialize()
    return this.db.save(this.name, ob)
  }

  async update(id: string, updates: Record<string,unknown>) {
    maybeLog('PSHCollection.update', this.qualifiedName, id, updates)
    await this.initialize()
    const existing = await this.get(id)
    if (!existing) {
      throw Error(`PSHCollection.update: ${this.qualifiedName} missing value for id ${id}`)
    }
    return this.save({ ...existing, ...updates })
  }

  async delete(id: string) {
    await this.initialize()
    await this.db.delete(this.name, id)
  }

  async deleteOne(query: PSHDatabaseQuery) {
    await this.initialize()
    await this.db.deleteOne(this.name, query)
  }

  async wipe() {
    await this.initialize()
    await this.db.wipe(this.name)
  }

  on<DataType extends Pea=Pea, Event extends PSHEvent<DataType>=PSHEvent<DataType>>(type: PSHEventType, call: (event: Event) => void): () => void {
    maybeLog('PSHCollection.on', this.qualifiedName, type)
    const ret = this.db.events.on(this.name, type, call)
    maybeLog('PSHCollection.on/registered', this.qualifiedName, type, ret)
    return ret
  }

  // `onError` reports failures from the initial fetch (e.g. a DB error) and
  // from `call` throwing on a later write event. Previously the initial
  // fetch's promise had no .catch() at all -- a rejection became an
  // unhandled promise rejection and callers had no way to find out.
  onDoc<Data extends Pea=Pea>(id: string, call: (object: Data|undefined) => void, onError?: (error: unknown) => void): () => void {
    this.get<Data>(id)
      .then(initialDoc => {
        if (initialDoc) {
          call(initialDoc)
        }
      })
      .catch(error => {
        maybeError('PSHCollection.onDoc initial fetch error:', error)
        onError?.(error)
      })
    return this.db.events.onDocument<Data>(this.name, id, 'write', (event) => {
      try {
        call(event.data)
      } catch (error) {
        maybeError('PSHCollection.onDoc callback error:', error)
        onError?.(error)
      }
    })
  }

  // `onError` mirrors onDoc's: it reports failures from the initial fetch
  // and from `call` (which may itself be async, per its return type). Both
  // used to be floating promises with no error handling at all -- a
  // rejection from the initial find(), or a rejected promise returned by
  // `call`, became an unhandled promise rejection with no way for the
  // caller to find out.
  onQuery<Object extends Pea=Pea>(query: PSHDatabaseQuery, call: (results: Object[]) => void|Promise<void>, onError?: (error: unknown) => void): () => void {
    maybeLog('PSHCollection.onQuery', this.qualifiedName, query)
    const includedKeys = new Set<string>()
    // Declared types for this collection's promoted columns, so the in-memory
    // match below reaches the same verdict as the SQL in find().
    const fieldTypes = this.db.fieldTypes(this.name)
    const deliver = (results: Object[]) => {
      Promise.resolve(call(results)).catch(error => {
        maybeError('PSHCollection.onQuery callback error:', error)
        onError?.(error)
      })
    }
    this.find<Object>(query).then(initialData => {
      maybeLog('PSHCollection.onQuery/initialData', initialData.length)
      initialData.forEach(item => includedKeys.add(item.id))
      deliver(initialData)
    }).catch(error => {
      maybeError('PSHCollection.onQuery initial fetch error:', error)
      onError?.(error)
    })
    return this.on<Object>('write', async (event) => {
      try {
        let requery = false
        if (event.data) {
          if (includedKeys.has(event.data.id)) {
            requery = true
            if (!matchesQuery(event.data, query, fieldTypes)) {
              includedKeys.delete(event.data.id)
            }
          } else {
            if (matchesQuery(event.data, query, fieldTypes)) {
              requery = true
              includedKeys.add(event.data.id)
            }
          }
        }
        if (requery) {
          const results = await this.find<Object>(query)
          deliver(results)
        }
      } catch (error) {
        maybeError('PSHCollection.onQuery requery error:', error)
        onError?.(error)
      }
    })
  }
}