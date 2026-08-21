import PSHRef from './PSHRef'
import PSHCollection from './PSHCollection'
import PSHDeferredWrite from './PSHDeferredWrite'
import PSHSQLDriver, { PSHSQLTransactionHandle } from './PSHSQLDriver'
import Pea from './Pea'
import { maybeLog } from './shared'


export default class PSHTransaction {
  sqlDb: PSHSQLDriver
  toAdd: PSHAdd[] = []
  // Collections referenced by pending adds whose table creation hasn't been
  // waited on yet. execute() previously ran the batched INSERTs without
  // awaiting any of this, so a transaction touching a collection for the
  // first time raced its own table creation -- sometimes a clean "no such
  // table" error, sometimes (confirmed empirically) the INSERT silently
  // losing to a CREATE TABLE that hadn't landed yet, with no error at all.
  private pendingCollections = new Set<PSHCollection>()

  constructor(sqlDb: PSHSQLDriver) {
    this.sqlDb = sqlDb
  }

  get count() {
    return this.toAdd.length
  }

  add<T extends Pea>(col: PSHCollection, doc: T) {
    this.pendingCollections.add(col)
    this.toAdd.push(new PSHAdd(col, doc))
  }

  async executeBatch<T>(items: Iterable<T>, callback: (x: T) => void, batchSize: number) {
    let count = 0
    for (const item of items) {
      callback(item)
      if (this.toAdd.length >= batchSize) {
        count += this.toAdd.length
        await this.execute()
      }
    }
    if (this.toAdd.length > 0) {
      count += this.toAdd.length
      await this.execute()
    }
    return count
  }

  async executeAsyncBatch<T>(items: AsyncGenerator<T>, callback: (x: T) => Promise<void>, batchSize: number) {
    let count = 0
    for await (const item of items) {
      await callback(item)
      if (this.toAdd.length >= batchSize) {
        count += this.toAdd.length
        await this.execute()
      }
    }
    if (this.toAdd.length > 0) {
      count += this.toAdd.length
      await this.execute()
    }
    return count
  }

  async execute() {
    maybeLog('PSHTransaction.execute...')
    await Promise.all([...this.pendingCollections].map(col => col.initialize()))
    this.pendingCollections.clear()
    const writeAll = (tx: PSHSQLTransactionHandle) => this.toAdd.map(a => a.toWrite()).forEach(({ sql, args }) => tx.executeSql(sql, args))
    await this.sqlDb.transaction(writeAll).then(() => this.toAdd = [])
  }
}

interface PSHCommand {
  toWrite: () => PSHDeferredWrite
}

class PSHAdd implements PSHCommand {
  ref: PSHRef
  obj: Pea

  constructor(col: PSHCollection, obj: Pea) {
    // col.ref() with no argument mints a brand-new random id -- passing
    // obj.id keeps this write targeting the document the caller actually
    // gave us. Without this, every PSHTransaction.add() silently discarded
    // the caller's id and wrote a new row under a fresh random uuid instead,
    // making the batch API unusable for updating (as opposed to only ever
    // inserting brand-new) documents.
    this.ref = col.ref(obj.id)
    this.obj = obj
  }

  toWrite() {
    return this.ref.toWrite(this.obj)
  }
}