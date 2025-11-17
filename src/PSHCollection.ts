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
    this.initialize()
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

  onDoc<Data extends Pea=Pea>(id: string, call: (object: Data|undefined) => void): () => void {
    this.get<Data>(id).then(initialDoc => {
      if (initialDoc) {
        try {
          call(initialDoc)
        } catch (error) {
          maybeError('PSHCollection.onDoc callback error:', error)
        }
      }
    })
    return this.db.events.onDocument<Data>(this.name, id, 'write', (event) => call(event.data))
  }

  onQuery<Object extends Pea=Pea>(query: PSHDatabaseQuery, call: (results: Object[]) => void|Promise<void>): () => void {
    maybeLog('PSHCollection.onQuery', this.qualifiedName, query)
    const includedKeys = new Set<string>()
    this.find<Object>(query).then(initialData => {
      maybeLog('PSHCollection.onQuery/initialData', initialData.length)
      initialData.forEach(item => includedKeys.add(item.id))
      call(initialData)
    })
    return this.on<Object>('write', async (event) => {
      let requery = false
      if (event.data) {
        if (includedKeys.has(event.data.id)) {
          requery = true
          if (!matchesQuery(event.data, query)) {
            includedKeys.delete(event.data.id)
          }
        } else {
          if (matchesQuery(event.data, query)) {
            requery = true
            includedKeys.add(event.data.id)
          }
        }
      }
      if (requery) {
        const results = await this.find<Object>(query)
        call(results)
      }
    })
  }
}